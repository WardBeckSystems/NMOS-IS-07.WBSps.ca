// Copyright (c) 2016 Tony Kuzub, contributor and maintainer (i@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca).
//! The IS-07 WebSocket (urn:x-nmos:transport:websocket), the emitter side. A receiver connects to the senders'
//! connection_uri and sends {"command": "subscription", "sources": [ids]}: it gets each source's state at once, then
//! every change. {"command": "health", "timestamp": t} every 5 s is answered with a health message; with no health
//! for 12 s the connection is closed. A source switched off over IS-05 (master_enable false) sends nothing.

use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::ErrorKind;
use std::net::TcpStream;
use std::time::{Duration, Instant};
use tungstenite::{Error, Message};

const HEALTH_GONE: Duration = Duration::from_secs(12);

/// WebSocket receivers connected now
pub static CONNECTED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Answer one command (None: nothing to send back). The sources asked for go into `subs`.
pub fn command(text: &str, subs: &mut HashSet<String>) -> Vec<String> {
    let Ok(d) = serde_json::from_str::<Value>(text) else { return vec![] };
    match d["command"].as_str() {
        Some("subscription") => {
            *subs = d["sources"].as_array().map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect()).unwrap_or_default();
            // each source's state at once, so the receiver is in step from the start
            subs.iter().filter_map(|s| crate::find_source(s)).filter(|t| crate::node::sender_on(&t.ids().0, false)).map(|t| t.state().to_string()).collect()
        }
        Some("health") => {
            let ts = d["timestamp"].clone();
            vec![json!({"message_type": "health", "timing": {"origin_timestamp": ts, "creation_timestamp": crate::tai(wbs_common::now_f64())}}).to_string()]
        }
        _ => vec![],
    }
}

/// One WebSocket connection, until it closes or falls silent.
pub fn serve(c: TcpStream) {
    let _ = c.set_read_timeout(Some(Duration::from_secs(5)));
    let peer = c.peer_addr().map(|a| a.to_string()).unwrap_or_default();
    let mut ws = match tungstenite::accept(c) {
        Ok(ws) => ws,
        Err(e) => {
            wbs_log::warn("IS-07", &format!("WebSocket handshake from {peer}: {e}"));
            return;
        }
    };
    let _ = ws.get_ref().set_read_timeout(Some(Duration::from_millis(100)));
    wbs_log::info("IS-07", &format!("WebSocket receiver {peer} connected"));
    let changes = crate::listen();
    CONNECTED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut subs: HashSet<String> = HashSet::new();
    let mut health = Instant::now();
    'conn: loop {
        match ws.read() {
            Ok(Message::Text(t)) => {
                if t.contains("\"health\"") {
                    health = Instant::now();
                }
                for out in command(t.as_str(), &mut subs) {
                    if ws.send(Message::text(out)).is_err() {
                        break 'conn;
                    }
                }
            }
            Ok(Message::Close(_)) => break,
            Ok(_) => {}
            Err(Error::Io(e)) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(_) => break,
        }
        while let Ok((src, msg)) = changes.try_recv() {
            if subs.contains(&src) && crate::node::sender_on(&src, false) && ws.send(Message::text(msg.as_str())).is_err() {
                break 'conn;
            }
        }
        if health.elapsed() > HEALTH_GONE || wbs_common::is_shutting_down() {
            // a shutdown message went down `changes` first (lib.rs shutdown)
            let _ = ws.close(None);
            let _ = ws.flush();
            break;
        }
    }
    CONNECTED.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    wbs_log::info("IS-07", &format!("WebSocket receiver {peer} gone"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_sends_the_state_and_health_is_answered() {
        crate::set("test/ws/SIG", "SIG", "TEST", json!(true), "tap");
        let src = crate::ids_of("test/ws/SIG").0;
        let mut subs = HashSet::new();
        let out = command(&json!({"command": "subscription", "sources": [src]}).to_string(), &mut subs);
        assert!(subs.contains(&src));
        let m: Value = serde_json::from_str(&out[0]).unwrap();
        assert_eq!(m["message_type"], "state");
        assert_eq!(m["payload"]["value"], true);
        let h = command(r#"{"command": "health", "timestamp": "1:2"}"#, &mut subs);
        let h: Value = serde_json::from_str(&h[0]).unwrap();
        assert_eq!(h["message_type"], "health");
        assert_eq!(h["timing"]["origin_timestamp"], "1:2");
    }
}
