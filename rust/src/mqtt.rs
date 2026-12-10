// Copyright (c) 2016 Tony Kuzub. All rights reserved. Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca). Distribution and reuse, in part or in any form, is strictly frowned upon; usage and permissions: 1@like.audio
//! The IS-07 MQTT transport (urn:x-nmos:transport:mqtt): a small MQTT 3.1.1 client (QoS 0) to the broker named by
//! WBS_IS07_MQTT=host[:port] or heard on Bonjour (_nmos-mqtt._tcp). Every state is published RETAINED on
//! x-nmos/events/1.0/{source_id}/{event_type}, so a late joiner has it at once; connection_status {active: true} on
//! connecting, and the broker publishes the Last Will {active: false} if the TAP drops off. While it is connected each
//! tally has an MQTT sender beside its WebSocket one.

use serde_json::{json, Value};
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::Tally;

static CONNECTED: AtomicBool = AtomicBool::new(false);
static PUBLISHED: AtomicU64 = AtomicU64::new(0);
/// when it last connected or dropped (the MQTT senders' version)
static SINCE: Mutex<f64> = Mutex::new(0.0);
static HEARD: Mutex<Option<(String, u16)>> = Mutex::new(None);
static ERROR: Mutex<Option<String>> = Mutex::new(None);

pub fn connected() -> bool {
    CONNECTED.load(Ordering::Relaxed)
}

pub fn since() -> f64 {
    *SINCE.lock().unwrap()
}

/// The broker: WBS_IS07_MQTT, else the one heard on Bonjour.
pub fn broker() -> Option<(String, u16)> {
    if let Ok(v) = std::env::var("WBS_IS07_MQTT") {
        let v = v.trim().trim_start_matches("mqtt://");
        if !v.is_empty() {
            let (h, p) = v.rsplit_once(':').map(|(h, p)| (h.to_string(), p.parse().unwrap_or(1883))).unwrap_or((v.to_string(), 1883));
            return Some((h, p));
        }
    }
    HEARD.lock().unwrap().clone()
}

pub fn topic(t: &Tally) -> String {
    format!("x-nmos/events/1.0/{}/{}", t.ids().0, crate::event_type(&t.value))
}

/// The topic of a source by its id.
pub fn topic_of(src: &str) -> String {
    crate::find_source(src).map(|t| topic(&t)).unwrap_or_else(|| format!("x-nmos/events/1.0/{src}/boolean"))
}

pub fn status_topic() -> String {
    format!("x-nmos/events/1.0/{}/connection_status", crate::node::node_id())
}

pub fn status() -> Value {
    json!({"broker": broker().map(|(h, p)| format!("{h}:{p}")), "connected": connected(), "published": PUBLISHED.load(Ordering::Relaxed),
           "error": ERROR.lock().unwrap().clone()})
}

fn utf8(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

/// A control packet: its type byte, the remaining length (variable), the rest.
fn packet(first: u8, rest: &[u8]) -> Vec<u8> {
    let mut out = vec![first];
    let mut n = rest.len();
    loop {
        let mut b = (n % 128) as u8;
        n /= 128;
        if n > 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(rest);
    out
}

pub fn connect_packet(client: &str, will_topic: &str, will: &str, keepalive: u16) -> Vec<u8> {
    let mut v = Vec::new();
    utf8(&mut v, "MQTT");
    v.push(4); // 3.1.1
    v.push(0x02 | 0x04 | 0x20); // clean session, will, will retain (QoS 0)
    v.extend_from_slice(&keepalive.to_be_bytes());
    utf8(&mut v, client);
    utf8(&mut v, will_topic);
    utf8(&mut v, will);
    packet(0x10, &v)
}

pub fn publish_packet(topic: &str, payload: &str, retain: bool) -> Vec<u8> {
    let mut v = Vec::new();
    utf8(&mut v, topic);
    v.extend_from_slice(payload.as_bytes());
    packet(0x30 | if retain { 1 } else { 0 }, &v)
}

fn status_msg(active: bool) -> String {
    json!({"message_type": "connection_status", "active": active}).to_string()
}

fn browse() {
    let Some(d) = crate::node::mdns() else { return };
    let Ok(rx) = d.browse("_nmos-mqtt._tcp.local.") else { return };
    while let Ok(ev) = rx.recv() {
        if let mdns_sd::ServiceEvent::ServiceResolved(info) = ev {
            if let Some(ip) = info.get_addresses_v4().into_iter().find(|a| !a.is_loopback()) {
                let b = (ip.to_string(), info.get_port());
                wbs_log::info("IS-07", &format!("MQTT broker heard: {}:{}", b.0, b.1));
                *HEARD.lock().unwrap() = Some(b);
            }
        }
    }
}

fn set_connected(on: bool) {
    if CONNECTED.swap(on, Ordering::Relaxed) != on {
        *SINCE.lock().unwrap() = wbs_common::now_f64();
    }
}

/// Connected to a broker: publish until it drops.
fn session(host: &str, port: u16) -> Result<(), String> {
    let mut c = TcpStream::connect_timeout(
        &std::net::ToSocketAddrs::to_socket_addrs(&(host, port)).map_err(|e| e.to_string())?.next().ok_or("no address")?,
        Duration::from_secs(3),
    )
    .map_err(|e| e.to_string())?;
    c.set_read_timeout(Some(Duration::from_secs(3))).ok();
    let client = format!("wbs-is07-{}", crate::host_name());
    c.write_all(&connect_packet(&client, &status_topic(), &status_msg(false), 60)).map_err(|e| e.to_string())?;
    let mut ack = [0u8; 4];
    c.read_exact(&mut ack).map_err(|e| format!("CONNACK: {e}"))?;
    if ack[0] != 0x20 || ack[3] != 0 {
        return Err(format!("refused (code {})", ack[3]));
    }
    c.set_read_timeout(Some(Duration::from_millis(50))).ok();
    let changes = crate::listen();
    c.write_all(&publish_packet(&status_topic(), &status_msg(true), true)).map_err(|e| e.to_string())?;
    for t in crate::all() {
        c.write_all(&publish_packet(&topic(&t), &t.state().to_string(), true)).map_err(|e| e.to_string())?;
        PUBLISHED.fetch_add(1, Ordering::Relaxed);
    }
    set_connected(true);
    *ERROR.lock().unwrap() = None;
    wbs_log::info("IS-07", &format!("MQTT broker {host}:{port} connected"));
    let mut ping = Instant::now();
    let mut sink = [0u8; 512];
    loop {
        if wbs_common::is_shutting_down() {
            let _ = c.write_all(&publish_packet(&status_topic(), &status_msg(false), true));
            let _ = c.write_all(&[0xe0, 0]); // DISCONNECT
            return Ok(());
        }
        match changes.recv_timeout(Duration::from_millis(500)) {
            Ok((src, msg)) => {
                if crate::node::sender_on(&src, true) {
                    if let Some(t) = crate::find_source(&src) {
                        c.write_all(&publish_packet(&topic(&t), &msg, true)).map_err(|e| e.to_string())?;
                        PUBLISHED.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(_) => return Err("closed".into()),
        }
        if ping.elapsed() > Duration::from_secs(30) {
            ping = Instant::now();
            c.write_all(&[0xc0, 0]).map_err(|e| e.to_string())?; // PINGREQ
        }
        // PINGRESPs and anything else the broker says: read and let go
        match c.read(&mut sink) {
            Ok(0) => return Err("the broker closed".into()),
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted) => {}
            Err(e) => return Err(e.to_string()),
        }
    }
}

/// The MQTT thread: a broker when there is one, again 5 s after it drops.
pub fn run() {
    static B: OnceLock<()> = OnceLock::new();
    B.get_or_init(|| {
        std::thread::Builder::new().name("is07-mqtt-browse".into()).spawn(browse).ok();
    });
    loop {
        if wbs_common::is_shutting_down() {
            return;
        }
        if let Some((h, p)) = broker() {
            if let Err(e) = session(&h, p) {
                if ERROR.lock().unwrap().as_deref() != Some(e.as_str()) {
                    wbs_log::warn("IS-07", &format!("MQTT {h}:{p}: {e}"));
                }
                *ERROR.lock().unwrap() = Some(e);
            }
            set_connected(false);
        }
        std::thread::sleep(Duration::from_secs(5));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remaining_length_is_variable() {
        let p = publish_packet("t", &"x".repeat(200), true);
        assert_eq!(p[0], 0x31);
        // 2 + 1 + 200 = 203 = 0xcb 0x01
        assert_eq!(&p[1..3], &[0xcb, 0x01]);
        let c = connect_packet("c", "w", "{}", 60);
        assert_eq!(c[0], 0x10);
        assert_eq!(&c[2..8], b"\x00\x04MQTT");
        assert_eq!(c[9], 0x26);
    }
}
