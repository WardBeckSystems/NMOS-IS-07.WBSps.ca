// Copyright (c) 2016 Tony Kuzub, contributor and maintainer (i@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca).
//! The IS-07 module's own NMOS node on :9013 (WBS_IS07_PORT), every interface: IS-04 Node API v1.3, IS-05 Connection
//! API v1.1, IS-07 Events API v1.0 and its WebSocket, one small HTTP/1.1 listener (a WebSocket upgrade is handed to
//! wsock.rs on the raw socket, so it can read with a time-out and write in between).
//!
//! Every tally is one source + one flow (urn:x-nmos:format:data, application/json, its event_type) + one WebSocket
//! sender (and one MQTT sender while a broker is connected). TALLY IN is the node's one IS-07 receiver.
//! Registered with the best registry heard (_nmos-register._tcp: resources in order, heartbeats every 5 s, a 404
//! registers again); no registry: advertised peer to peer (_nmos-node._tcp).

use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::{version, Tally};

pub const NODE_TYPE: &str = "_nmos-node._tcp.local.";
const REGISTRY_TYPES: [&str; 2] = ["_nmos-register._tcp.local.", "_nmos-registration._tcp.local."];
const HEARTBEAT: Duration = Duration::from_secs(5);
pub const WS_PATH: &str = "/x-nmos/events/v1.0/ws";

pub fn port() -> u16 {
    std::env::var("WBS_IS07_PORT").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(9013)
}

pub fn host() -> Ipv4Addr {
    wbs_net::host_v4()
}

pub fn base() -> String {
    format!("http://{}:{}", host(), port())
}

pub fn ws_uri() -> String {
    format!("ws://{}:{}{WS_PATH}", host(), port())
}

pub fn node_id() -> String {
    crate::uuid(&format!("wbs-is07-node:{}", crate::host_name()))
}

fn device_id() -> String {
    crate::uuid(&format!("wbs-is07-device:{}", crate::host_name()))
}

pub fn receiver_id() -> String {
    crate::uuid(&format!("wbs-is07-receiver:{}", crate::host_name()))
}

fn started() -> f64 {
    static T: OnceLock<f64> = OnceLock::new();
    *T.get_or_init(wbs_common::now_f64)
}

/// Senders switched off over IS-05 (master_enable false): no WebSocket / MQTT state from them.
pub fn disabled() -> &'static Mutex<HashSet<String>> {
    static D: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    D.get_or_init(|| Mutex::new(HashSet::new()))
}

fn enabled(sender: &str) -> bool {
    !disabled().lock().unwrap().contains(sender)
}

/// Does this source's state go out on WebSocket (mqtt false) or MQTT (its sender enabled)?
pub fn sender_on(source_id: &str, mqtt: bool) -> bool {
    let Some(t) = crate::find_source(source_id) else { return true };
    let (_, _, ws, mq) = t.ids();
    enabled(if mqtt { &mq } else { &ws })
}

fn iface() -> Option<(String, Option<String>)> {
    static I: OnceLock<Option<(String, Option<String>)>> = OnceLock::new();
    I.get_or_init(|| {
        let out = wbs_common::run_cmd(&["ip", "-o", "-4", "addr", "show"], Duration::from_secs(3))?;
        let want = host().to_string();
        let name = out.lines().find_map(|l| {
            let w: Vec<&str> = l.split_whitespace().collect();
            let i = w.iter().position(|x| *x == "inet")?;
            (w.get(i + 1)?.split('/').next()? == want).then(|| w.get(1).map(|n| n.trim_end_matches(':').to_string()))?
        })?;
        let mac = std::fs::read_to_string(format!("/sys/class/net/{name}/address")).ok().map(|m| m.trim().replace(':', "-").to_lowercase());
        Some((name, mac))
    })
    .clone()
}

fn bindings() -> Vec<String> {
    iface().map(|(n, _)| vec![n]).unwrap_or_else(|| vec!["eth0".into()])
}

fn node() -> Value {
    json!({
        "id": node_id(), "version": version(started()), "label": format!("Ward-Beck Tap IS-07 {}", crate::host_name()),
        "description": "Ward-Beck console tallies: every lamp and key as an IS-07 event", "tags": {},
        "href": format!("{}/", base()), "hostname": crate::host_name(),
        "api": {"versions": ["v1.3"], "endpoints": [{"host": host().to_string(), "port": port(), "protocol": "http", "authorization": false}]},
        "caps": {}, "services": [], "clocks": [{"name": "clk0", "ref_type": "internal"}],
        "interfaces": [{"chassis_id": null, "port_id": iface().and_then(|(_, m)| m).unwrap_or_else(|| "00-00-00-00-00-00".into()), "name": bindings()[0]}],
    })
}

fn senders_of(t: &Tally, mqtt: bool) -> Vec<String> {
    let (_, _, ws, mq) = t.ids();
    if mqtt { vec![ws, mq] } else { vec![ws] }
}

fn device(all: &[Tally], mqtt: bool) -> Value {
    json!({
        "id": device_id(), "version": version(crate::resources_at().max(started()).max(crate::mqtt::since())), "label": "Tallies",
        "description": "Every lamp and key of the Ward-Beck console (IS-07)", "tags": {}, "type": "urn:x-nmos:device:generic",
        "node_id": node_id(), "senders": all.iter().flat_map(|t| senders_of(t, mqtt)).collect::<Vec<_>>(), "receivers": [receiver_id()],
        "controls": [
            {"type": "urn:x-nmos:control:sr-ctrl/v1.1", "href": format!("{}/x-nmos/connection/v1.1/", base()), "authorization": false},
            {"type": "urn:x-nmos:control:events/v1.0", "href": format!("{}/x-nmos/events/v1.0/", base()), "authorization": false},
        ],
    })
}

fn desc(t: &Tally) -> String {
    format!("{} · {}", if t.group.is_empty() { "TAP" } else { &t.group }, if t.from == "tap" { "the TAP" } else { "the XTM" })
}

fn source(t: &Tally) -> Value {
    json!({
        "id": t.ids().0, "version": version(t.born), "label": t.label, "description": desc(t), "tags": {"urn:x-wbs:path": [t.path]},
        "caps": {}, "device_id": device_id(), "parents": [], "clock_name": null,
        "format": "urn:x-nmos:format:data", "event_type": t.event_type(),
    })
}

fn flow(t: &Tally) -> Value {
    let (src, fl, ..) = t.ids();
    json!({
        "id": fl, "version": version(t.born), "label": t.label, "description": desc(t), "tags": {},
        "source_id": src, "device_id": device_id(), "parents": [],
        "format": "urn:x-nmos:format:data", "media_type": "application/json", "event_type": t.event_type(),
    })
}

fn sender(t: &Tally, mqtt: bool) -> Value {
    let (_, fl, ws, mq) = t.ids();
    let id = if mqtt { mq } else { ws };
    json!({
        "id": id, "version": version(t.born.max(if mqtt { crate::mqtt::since() } else { 0.0 })), "label": t.label, "description": desc(t),
        "tags": {}, "flow_id": fl, "device_id": device_id(), "manifest_href": null,
        "transport": if mqtt { "urn:x-nmos:transport:mqtt" } else { "urn:x-nmos:transport:websocket" },
        "interface_bindings": bindings(),
        "subscription": {"receiver_id": crate::conn::peek_active(&id).map(|a| a["receiver_id"].clone()).unwrap_or(Value::Null), "active": enabled(&id)},
    })
}

fn receiver() -> Value {
    let rx = crate::rx::status();
    json!({
        "id": receiver_id(), "version": version(crate::rx::since().max(started())), "label": "TALLY IN",
        "description": "Another IS-07 source, shown on the face", "tags": {}, "device_id": device_id(),
        "format": "urn:x-nmos:format:data", "transport": "urn:x-nmos:transport:websocket",
        "interface_bindings": bindings(),
        "caps": {"media_types": ["application/json"], "event_types": ["boolean", "number", "string"]},
        "subscription": {"sender_id": rx["sender_id"].clone(), "active": rx["active"].as_bool().unwrap_or(false)},
    })
}

/// The Events REST API's url of a source (ext_is_07_rest_api_url).
pub fn rest_url(src: &str) -> String {
    format!("{}/x-nmos/events/v1.0/sources/{src}/", base())
}

/// The IS-05 endpoint of a sender or receiver id: (kind, its source).
pub fn endpoint_of(id: &str) -> Option<(crate::conn::Kind, String)> {
    use crate::conn::Kind;
    if id == receiver_id() {
        return Some((Kind::Rx, String::new()));
    }
    let mq = crate::mqtt::connected();
    crate::all().iter().find_map(|t| {
        let (s, _, w, m) = t.ids();
        if w == id { Some((Kind::Ws, s)) } else if mq && m == id { Some((Kind::Mqtt, s)) } else { None }
    })
}

/// An HTTP answer: (status, content type, body).
pub type Answer = (u16, &'static str, String);

fn ok(v: Value) -> Option<Answer> {
    Some((200, "application/json", v.to_string()))
}

fn list(v: &[&str]) -> Option<Answer> {
    ok(json!(v.iter().map(|s| format!("{s}/")).collect::<Vec<_>>()))
}

/// GET answers (None: 404).
pub fn get(path: &str) -> Option<Answer> {
    let p = path.split('?').next().unwrap_or("").trim_end_matches('/');
    let all = crate::all();
    let mq = crate::mqtt::connected();
    let by = |kind: &str, id: &str| -> Option<(Tally, bool)> {
        all.iter().find_map(|t| {
            let (s, f, w, m) = t.ids();
            match kind {
                "sources" if s == id => Some((t.clone(), false)),
                "flows" if f == id => Some((t.clone(), false)),
                "senders" if w == id => Some((t.clone(), false)),
                "senders" if mq && m == id => Some((t.clone(), true)),
                _ => None,
            }
        })
    };
    match p {
        "" => list(&["x-nmos"]),
        "/x-nmos" => list(&["node", "connection", "events"]),
        "/x-nmos/node" => list(&["v1.3"]),
        "/x-nmos/node/v1.3" => list(&["self", "sources", "flows", "devices", "senders", "receivers"]),
        "/x-nmos/node/v1.3/self" => ok(node()),
        "/x-nmos/node/v1.3/devices" => ok(json!([device(&all, mq)])),
        "/x-nmos/node/v1.3/sources" => ok(json!(all.iter().map(source).collect::<Vec<_>>())),
        "/x-nmos/node/v1.3/flows" => ok(json!(all.iter().map(flow).collect::<Vec<_>>())),
        "/x-nmos/node/v1.3/senders" => ok(json!(all.iter().flat_map(|t| {
            let mut v = vec![sender(t, false)];
            if mq { v.push(sender(t, true)); }
            v
        }).collect::<Vec<_>>())),
        "/x-nmos/node/v1.3/receivers" => ok(json!([receiver()])),
        "/x-nmos/connection" => list(&["v1.1"]),
        "/x-nmos/connection/v1.1" => list(&["single", "bulk"]),
        "/x-nmos/connection/v1.1/bulk" => list(&["senders", "receivers"]),
        "/x-nmos/connection/v1.1/bulk/senders" | "/x-nmos/connection/v1.1/bulk/receivers" => answer(405, json!({"code": 405, "error": "POST only", "debug": null})),
        "/x-nmos/connection/v1.1/single" => list(&["senders", "receivers"]),
        "/x-nmos/connection/v1.1/single/senders" => ok(json!(all.iter().flat_map(|t| senders_of(t, mq)).map(|s| format!("{s}/")).collect::<Vec<_>>())),
        "/x-nmos/connection/v1.1/single/receivers" => ok(json!([format!("{}/", receiver_id())])),
        "/x-nmos/events" => list(&["v1.0"]),
        "/x-nmos/events/v1.0" => list(&["sources"]),
        "/x-nmos/events/v1.0/sources" => ok(json!(all.iter().map(|t| format!("{}/", t.ids().0)).collect::<Vec<_>>())),
        _ => {
            if let Some(rest) = p.strip_prefix("/x-nmos/node/v1.3/") {
                let (kind, id) = rest.split_once('/')?;
                return match kind {
                    "devices" if id == device_id() => ok(device(&all, mq)),
                    "receivers" if id == receiver_id() => ok(receiver()),
                    "sources" => by(kind, id).map(|(t, _)| source(&t)).and_then(ok),
                    "flows" => by(kind, id).map(|(t, _)| flow(&t)).and_then(ok),
                    "senders" => by(kind, id).map(|(t, m)| sender(&t, m)).and_then(ok),
                    _ => None,
                };
            }
            if let Some(rest) = p.strip_prefix("/x-nmos/events/v1.0/sources/") {
                let (id, what) = rest.split_once('/').unwrap_or((rest, ""));
                let t = by("sources", id)?.0;
                return match what {
                    "" => list(&["state", "type"]),
                    "type" => ok(t.type_json()),
                    "state" => ok(t.rest_state()),
                    _ => None,
                };
            }
            let (kind_path, rest) = if let Some(r) = p.strip_prefix("/x-nmos/connection/v1.1/single/receivers/") {
                ("receivers", r)
            } else {
                ("senders", p.strip_prefix("/x-nmos/connection/v1.1/single/senders/")?)
            };
            let (id, what) = rest.split_once('/').unwrap_or((rest, ""));
            let (kind, src) = endpoint_of(id)?;
            if (kind_path == "receivers") != (kind == crate::conn::Kind::Rx) {
                return None;
            }
            let tt = match kind { crate::conn::Kind::Mqtt => "urn:x-nmos:transport:mqtt", _ => "urn:x-nmos:transport:websocket" };
            match what {
                "" if kind == crate::conn::Kind::Rx => list(&["constraints", "staged", "active", "transporttype"]),
                "" => list(&["constraints", "staged", "active", "transportfile", "transporttype"]),
                "transporttype" => ok(json!(tt)),
                // no transport file for IS-07 senders
                "transportfile" if kind != crate::conn::Kind::Rx => Some((404, "application/json", json!({"code": 404, "error": "IS-07 senders have no transport file", "debug": null}).to_string())),
                "constraints" => ok(crate::conn::constraints(kind)),
                "staged" => ok(crate::conn::staged(id, kind, &src)),
                "active" => ok(crate::conn::active(id, kind, &src)),
                _ => None,
            }
        }
    }
}

fn answer(code: u16, v: Value) -> Option<Answer> {
    Some((code, "application/json", v.to_string()))
}

/// PATCH .../staged (IS-05, conn.rs).
pub fn patch(path: &str, body: &str) -> Option<Answer> {
    let p = path.split('?').next().unwrap_or("").trim_end_matches('/');
    let rest = p.strip_prefix("/x-nmos/connection/v1.1/single/receivers/").or_else(|| p.strip_prefix("/x-nmos/connection/v1.1/single/senders/"))?;
    let id = rest.strip_suffix("/staged")?;
    let (kind, src) = endpoint_of(id)?;
    if p.contains("/receivers/") != (kind == crate::conn::Kind::Rx) {
        return None;
    }
    let d: Value = match serde_json::from_str(body) {
        Ok(v) => v,
        Err(_) => return answer(400, json!({"code": 400, "error": "not JSON", "debug": null})),
    };
    let (code, v) = crate::conn::patch(id, kind, &src, &d);
    answer(code, v)
}

/// POST bulk/senders or bulk/receivers (IS-05).
pub fn post(path: &str, body: &str) -> Option<Answer> {
    let p = path.split('?').next().unwrap_or("").trim_end_matches('/');
    let rx = match p {
        "/x-nmos/connection/v1.1/bulk/senders" => false,
        "/x-nmos/connection/v1.1/bulk/receivers" => true,
        _ => return None,
    };
    let d: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let look = |id: &str| endpoint_of(id).filter(|(k, _)| (*k == crate::conn::Kind::Rx) == rx);
    match crate::conn::bulk(&d, &look) {
        Ok(v) => answer(200, v),
        Err(e) => answer(400, json!({"code": 400, "error": e, "debug": null})),
    }
}

// ---- the listener ----

/// Serve the node (and start its registrar) once.
pub fn serve() -> Option<u16> {
    static S: OnceLock<Option<u16>> = OnceLock::new();
    *S.get_or_init(|| {
        let p = port();
        match TcpListener::bind(("0.0.0.0", p)) {
            Ok(l) => {
                std::thread::Builder::new().name("is07-node".into()).spawn(move || {
                    for c in l.incoming().flatten() {
                        std::thread::Builder::new().name("is07-conn".into()).spawn(move || connection(c)).ok();
                    }
                }).ok();
                wbs_log::info("IS-07", &format!("NMOS node on :{p} (IS-04 v1.3, IS-05 v1.1, IS-07 v1.0 WebSocket {WS_PATH})"));
                std::thread::Builder::new().name("is07-registrar".into()).spawn(registrar).ok();
                for ty in REGISTRY_TYPES {
                    std::thread::Builder::new().name("is07-registries".into()).spawn(move || browse_registries(ty)).ok();
                }
                Some(p)
            }
            Err(e) => {
                wbs_log::warn("IS-07", &format!("node off: :{p}: {e}"));
                None
            }
        }
    })
}

/// One HTTP connection: requests until it closes; a WebSocket upgrade becomes an IS-07 WebSocket.
fn connection(mut c: TcpStream) {
    let _ = c.set_read_timeout(Some(Duration::from_secs(30)));
    // peek the head: a WebSocket's handshake is left for tungstenite to read
    let mut buf = vec![0u8; 16384];
    let head = loop {
        let n = match c.peek(&mut buf) {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        if let Some(i) = buf[..n].windows(4).position(|w| w == b"\r\n\r\n") {
            break String::from_utf8_lossy(&buf[..i]).to_string();
        }
        if n == buf.len() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let lower = head.to_ascii_lowercase();
    if lower.contains("upgrade: websocket") {
        crate::wsock::serve(c);
        return;
    }
    let mut r = std::io::BufReader::new(match c.try_clone() { Ok(x) => x, Err(_) => return });
    loop {
        // the head
        let mut head = String::new();
        loop {
            let mut line = String::new();
            match std::io::BufRead::read_line(&mut r, &mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            if line == "\r\n" || line == "\n" {
                break;
            }
            head.push_str(&line);
            if head.len() > 32768 {
                return;
            }
        }
        let mut lines = head.lines();
        let first = lines.next().unwrap_or("");
        let mut w = first.split_whitespace();
        let (method, url) = (w.next().unwrap_or("").to_string(), w.next().unwrap_or("/").to_string());
        let hdr = |name: &str| lines.clone().find_map(|l| l.split_once(':').filter(|(k, _)| k.trim().eq_ignore_ascii_case(name)).map(|(_, v)| v.trim().to_string()));
        let len: usize = hdr("content-length").and_then(|v| v.parse().ok()).unwrap_or(0).min(1 << 20);
        let close = hdr("connection").map(|v| v.eq_ignore_ascii_case("close")).unwrap_or(first.ends_with("HTTP/1.0"));
        let mut body = vec![0u8; len];
        if len > 0 && r.read_exact(&mut body).is_err() {
            return;
        }
        let body = String::from_utf8_lossy(&body).to_string();
        let err = |code: u16, msg: &str| (code, "application/json", json!({"code": code, "error": msg, "debug": null}).to_string());
        let (status, ctype, text) = match method.as_str() {
            "OPTIONS" => (200, "text/plain", String::new()),
            "GET" | "HEAD" => get(&url).unwrap_or_else(|| err(404, "not found")),
            "PATCH" => patch(&url, &body).unwrap_or_else(|| err(if get(&url).is_some() { 405 } else { 404 }, "not found")),
            "POST" => post(&url, &body).unwrap_or_else(|| err(if get(&url).is_some() { 405 } else { 404 }, "method not allowed")),
            "PUT" | "DELETE" => err(if get(&url).is_some() { 405 } else { 404 }, "method not allowed"),
            _ => err(400, "bad request"),
        };
        let reason = match status { 200 => "OK", 202 => "Accepted", 400 => "Bad Request", 404 => "Not Found", 405 => "Method Not Allowed", 423 => "Locked", _ => "" };
        let out = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, PUT, POST, PATCH, HEAD, OPTIONS, DELETE\r\nAccess-Control-Allow-Headers: Content-Type\r\n{}\r\n",
            text.len(),
            if close { "Connection: close\r\n" } else { "" }
        );
        if c.write_all(out.as_bytes()).is_err() || (method != "HEAD" && c.write_all(text.as_bytes()).is_err()) {
            return;
        }
        if close {
            return;
        }
    }
}

// ---- registration ----

pub fn mdns() -> Option<&'static mdns_sd::ServiceDaemon> {
    static D: OnceLock<Option<mdns_sd::ServiceDaemon>> = OnceLock::new();
    D.get_or_init(|| mdns_sd::ServiceDaemon::new().map_err(|e| wbs_log::warn("IS-07", &format!("Bonjour off: {e}"))).ok()).as_ref()
}

#[derive(Clone, Debug)]
struct Registry {
    url: String,
    pri: i64,
}

fn registries() -> &'static Mutex<HashMap<String, Registry>> {
    static R: OnceLock<Mutex<HashMap<String, Registry>>> = OnceLock::new();
    R.get_or_init(|| Mutex::new(HashMap::new()))
}

static REGISTERED: Mutex<Option<String>> = Mutex::new(None);
static ADVERTISED: Mutex<Option<String>> = Mutex::new(None);

/// On NMOS now: registered with a registry or advertised peer to peer (no address lookup).
pub fn on_air() -> (bool, Option<String>) {
    let reg = REGISTERED.lock().ok().and_then(|r| r.clone());
    let peer = ADVERTISED.lock().map(|m| m.is_some()).unwrap_or(false);
    (reg.is_some() || peer, reg)
}

/// {port, ws, node_id, mode, registry}
pub fn status() -> Value {
    let reg = REGISTERED.lock().ok().and_then(|r| r.clone());
    let peer = ADVERTISED.lock().map(|m| m.is_some()).unwrap_or(false);
    json!({"port": port(), "url": base(), "ws": ws_uri(), "node_id": node_id(), "receiver_id": receiver_id(), "live": crate::live(),
           "mode": if reg.is_some() { Some("registered") } else if peer { Some("peer-to-peer") } else { None }, "registry": reg})
}

fn browse_registries(ty: &'static str) {
    let Some(d) = mdns() else { return };
    let Ok(rx) = d.browse(ty) else { return };
    while let Ok(ev) = rx.recv() {
        match ev {
            mdns_sd::ServiceEvent::ServiceResolved(info) => {
                let get = |k: &str| info.get_property_val_str(k).map(|v| v.to_string());
                let v13 = get("api_ver").map(|v| v.split(',').any(|x| x.trim() == "v1.3")).unwrap_or(false);
                let http = get("api_proto").map(|v| v == "http").unwrap_or(true);
                let Some(ip) = info.get_addresses_v4().into_iter().find(|a| !a.is_loopback()).or_else(|| info.get_addresses_v4().into_iter().next()) else { continue };
                if !(v13 && http) {
                    continue;
                }
                let pri = get("pri").and_then(|p| p.parse().ok()).unwrap_or(100);
                let url = format!("http://{ip}:{}", info.get_port());
                registries().lock().unwrap().insert(info.get_fullname().to_string(), Registry { url, pri });
            }
            mdns_sd::ServiceEvent::ServiceRemoved(_, full) => {
                registries().lock().unwrap().remove(&full);
            }
            _ => {}
        }
    }
}

/// Every resource in registration order: (type, id, version, data).
fn resources() -> Vec<(&'static str, String, String, Value)> {
    let all = crate::all();
    let mq = crate::mqtt::connected();
    let mut v = Vec::new();
    let mut push = |t: &'static str, d: Value| v.push((t, d["id"].as_str().unwrap_or("").to_string(), d["version"].as_str().unwrap_or("").to_string(), d));
    push("node", node());
    push("device", device(&all, mq));
    for t in &all {
        push("source", source(t));
        push("flow", flow(t));
        push("sender", sender(t, false));
        if mq {
            push("sender", sender(t, true));
        }
    }
    push("receiver", receiver());
    v
}

fn advertise(on: bool) {
    let Some(d) = mdns() else { return };
    let mut m = ADVERTISED.lock().unwrap();
    if on && m.is_none() {
        let props = [("api_proto", "http"), ("api_ver", "v1.3"), ("api_auth", "false"), ("pri", "100")];
        let name = format!("Ward-Beck Tap IS-07 {}", crate::host_name());
        if let Ok(info) = mdns_sd::ServiceInfo::new(NODE_TYPE, &name, &wbs_sdp::mdns_host(), host().to_string(), port(), &props[..]) {
            let full = info.get_fullname().to_string();
            if d.register(info).is_ok() {
                *m = Some(full);
            }
        }
    } else if !on {
        if let Some(full) = m.take() {
            if let Ok(rx) = d.unregister(&full) {
                let _ = rx.recv_timeout(Duration::from_millis(500));
            }
        }
    }
}

/// Registered with the best registry heard, kept in step, heartbeats; none: peer to peer.
fn registrar() {
    let agent = ureq::AgentBuilder::new().timeout(Duration::from_secs(3)).build();
    let mut sent: HashMap<String, (&'static str, String)> = HashMap::new();
    let mut current: Option<String> = None;
    let mut failed: HashMap<String, Instant> = HashMap::new();
    let mut last_hb = Instant::now() - HEARTBEAT;
    let mut no_registry_since: Option<Instant> = None;
    let order = |t: &str| ["receiver", "sender", "flow", "source", "device", "node"].iter().position(|x| *x == t).unwrap_or(9);
    let mut retry_now = false;
    loop {
        if !std::mem::take(&mut retry_now) {
            std::thread::sleep(Duration::from_millis(500));
        }
        if wbs_common::is_shutting_down() {
            crate::shutdown();
            if let Some(url) = current.take() {
                let _ = agent.delete(&format!("{url}/x-nmos/registration/v1.3/resource/nodes/{}", node_id())).call();
            }
            *REGISTERED.lock().unwrap() = None;
            advertise(false);
            return;
        }
        // quiet now (the install profile switched live): leave the registry, stop advertising, wait
        if !crate::live() {
            if let Some(url) = current.take() {
                let _ = agent.delete(&format!("{url}/x-nmos/registration/v1.3/resource/nodes/{}", node_id())).call();
                wbs_log::info("IS-07", &format!("node left {url}: the profile announces nothing"));
            }
            sent.clear();
            *REGISTERED.lock().unwrap() = None;
            advertise(false);
            continue;
        }
        if current.is_none() {
            let mut regs: Vec<Registry> = registries().lock().unwrap().values().cloned().collect();
            if !regs.is_empty() && regs.iter().all(|r| failed.contains_key(&r.url)) {
                failed.clear();
            }
            regs.retain(|r| !failed.contains_key(&r.url));
            regs.sort_by_key(|r| r.pri);
            if let Some(r) = regs.first() {
                current = Some(r.url.clone());
                last_hb = Instant::now() - HEARTBEAT;
            }
        }
        let Some(url) = current.clone() else {
            *REGISTERED.lock().unwrap() = None;
            let since = *no_registry_since.get_or_insert_with(Instant::now);
            if since.elapsed() >= Duration::from_secs(5) {
                advertise(true);
            }
            continue;
        };
        no_registry_since = None;
        advertise(false);
        let base = format!("{url}/x-nmos/registration/v1.3");
        let mut ok = true;
        if !sent.is_empty() && last_hb.elapsed() >= HEARTBEAT {
            last_hb = Instant::now();
            match agent.post(&format!("{base}/health/nodes/{}", node_id())).send_bytes(&[]) {
                Ok(_) => {}
                Err(ureq::Error::Status(404, _)) => sent.clear(),
                Err(_) => ok = false,
            }
        }
        let want = resources();
        for (t, id, ver, data) in want.iter().filter(|_| ok) {
            if sent.get(id).map(|(_, v)| v == ver).unwrap_or(false) {
                continue;
            }
            let fresh = *t == "node" && sent.is_empty();
            #[allow(clippy::result_large_err)] // ureq's own Error
            let post = || agent.post(&format!("{base}/resource")).set("Content-Type", "application/json").send_string(&json!({"type": t, "data": data}).to_string());
            let mut r = post();
            if fresh && matches!(&r, Ok(resp) if resp.status() == 200) {
                let _ = agent.delete(&format!("{base}/resource/nodes/{id}")).call();
                r = post();
            }
            match r {
                Ok(_) => {
                    sent.insert(id.clone(), (*t, ver.clone()));
                }
                Err(e) => {
                    wbs_log::warn("IS-07", &format!("register {t} at {url}: {e}"));
                    ok = false;
                    break;
                }
            }
        }
        if ok {
            let mut gone: Vec<(String, &'static str)> =
                sent.iter().filter(|(id, _)| !want.iter().any(|w| &w.1 == *id)).map(|(id, (t, _))| (id.clone(), *t)).collect();
            gone.sort_by_key(|(_, t)| order(t));
            for (id, t) in gone {
                let _ = agent.delete(&format!("{base}/resource/{t}s/{id}")).call();
                sent.remove(&id);
            }
        }
        if ok && last_hb.elapsed() >= HEARTBEAT {
            last_hb = Instant::now();
            match agent.post(&format!("{base}/health/nodes/{}", node_id())).send_bytes(&[]) {
                Ok(_) => {}
                Err(ureq::Error::Status(404, _)) => sent.clear(),
                Err(_) => ok = false,
            }
        }
        if ok {
            failed.clear();
            if REGISTERED.lock().unwrap().as_deref() != Some(url.as_str()) {
                wbs_log::info("IS-07", &format!("node registered with {url}"));
            }
            *REGISTERED.lock().unwrap() = Some(url.clone());
        } else {
            failed.insert(url.clone(), Instant::now());
            current = None;
            *REGISTERED.lock().unwrap() = None;
            retry_now = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids_of;

    #[test]
    fn a_tally_is_a_data_source_flow_and_websocket_sender() {
        crate::set("test/node/ON", "NODE ON", "TEST", json!(true), "xtm");
        let (src, fl, snd, _) = ids_of("test/node/ON");
        let (_, _, s) = get(&format!("/x-nmos/node/v1.3/sources/{src}")).unwrap();
        let s: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(s["format"], "urn:x-nmos:format:data");
        assert_eq!(s["event_type"], "boolean");
        let (_, _, f) = get(&format!("/x-nmos/node/v1.3/flows/{fl}/")).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&f).unwrap()["media_type"], "application/json");
        let (_, _, x) = get(&format!("/x-nmos/node/v1.3/senders/{snd}")).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&x).unwrap()["transport"], "urn:x-nmos:transport:websocket");
        let (_, _, a) = get(&format!("/x-nmos/connection/v1.1/single/senders/{snd}/active")).unwrap();
        let a: Value = serde_json::from_str(&a).unwrap();
        assert!(a["transport_params"][0]["connection_uri"].as_str().unwrap().ends_with(WS_PATH));
        assert_eq!(a["transport_params"][0]["ext_is_07_source_id"], src.as_str());
        let (_, _, st) = get(&format!("/x-nmos/events/v1.0/sources/{src}/state")).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&st).unwrap()["payload"]["value"], true);
        let (_, _, ty) = get(&format!("/x-nmos/events/v1.0/sources/{src}/type")).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&ty).unwrap()["type"], "boolean");
        assert_eq!(get(&format!("/x-nmos/connection/v1.1/single/senders/{snd}/transportfile")).unwrap().0, 404);
    }

    /// over a real socket: the Events API by HTTP, then a WebSocket subscription that gets the state and a change
    #[test]
    fn http_and_websocket_on_the_wire() {
        use tungstenite::Message;
        crate::set("test/wire/ON", "WIRE ON", "TEST", json!(false), "xtm");
        let src = ids_of("test/wire/ON").0;
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for c in l.incoming().flatten() {
                std::thread::spawn(move || connection(c));
            }
        });
        let a = ureq::AgentBuilder::new().timeout(Duration::from_secs(2)).build();
        let t = a.get(&format!("http://127.0.0.1:{port}/x-nmos/events/v1.0/sources/{src}/type")).call().unwrap().into_string().unwrap();
        assert_eq!(serde_json::from_str::<Value>(&t).unwrap()["type"], "boolean");
        // keep-alive: a second request on the same agent
        let s = a.get(&format!("http://127.0.0.1:{port}/x-nmos/events/v1.0/sources/")).call().unwrap().into_string().unwrap();
        assert!(s.contains(&src));
        let (mut ws, _) = tungstenite::connect(format!("ws://127.0.0.1:{port}{WS_PATH}")).unwrap();
        ws.send(Message::text(json!({"command": "subscription", "sources": [src]}).to_string())).unwrap();
        let first: Value = serde_json::from_str(ws.read().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(first["payload"]["value"], false);
        std::thread::sleep(Duration::from_millis(150));
        crate::set("test/wire/ON", "WIRE ON", "TEST", json!(true), "xtm");
        let next: Value = serde_json::from_str(ws.read().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(next["message_type"], "state");
        assert_eq!(next["identity"]["source_id"], src.as_str());
        assert_eq!(next["payload"]["value"], true);
        ws.send(Message::text(r#"{"command": "health", "timestamp": "5:0"}"#)).unwrap();
        let h: Value = serde_json::from_str(ws.read().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(h["message_type"], "health");
    }

    #[test]
    fn master_enable_off_and_on() {
        crate::set("test/node/EN", "EN", "TEST", json!(false), "xtm");
        let (_, _, snd, _) = ids_of("test/node/EN");
        patch(&format!("/x-nmos/connection/v1.1/single/senders/{snd}/staged"), r#"{"master_enable": false, "activation": {"mode": "activate_immediate"}}"#).unwrap();
        let src = ids_of("test/node/EN").0;
        assert!(!sender_on(&src, false));
        patch(&format!("/x-nmos/connection/v1.1/single/senders/{snd}/staged"), r#"{"master_enable": true, "activation": {"mode": "activate_immediate"}}"#).unwrap();
        assert!(sender_on(&src, false));
    }
}
