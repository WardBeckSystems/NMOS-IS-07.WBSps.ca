// Copyright (c) 2016 Tony Kuzub. All rights reserved. Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca). Distribution and reuse, in part or in any form, is strictly frowned upon; usage and permissions: 1@like.audio
//! The other way round: IS-07 sources out there.
//!
//! WILD: every IS-07 sender heard (WebSocket and MQTT), from the NMOS nodes on Bonjour (_nmos-node._tcp) and the
//! registries' Query API (_nmos-query._tcp), each with its current state from its Events API (ext_is_07_rest_api_url).
//! Lazy: looked for only while the face shows (every 3 s).
//!
//! TALLY IN: the node's one IS-07 receiver. Connected by IS-05 (PATCH staged, activate_immediate) or by a pick on the
//! face; it subscribes over the sender's WebSocket, says health every 5 s and shows the state as it comes.

use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tungstenite::{Error, Message};

#[derive(Default, Clone)]
struct Rx {
    staged: Value,
    active: Value,
    connected: bool,
    label: String,
    value: Value,
    event_type: String,
    at: f64,
    error: Option<String>,
    since: f64,
    received: u64,
}

fn rx() -> &'static Mutex<Rx> {
    static R: OnceLock<Mutex<Rx>> = OnceLock::new();
    R.get_or_init(|| {
        let empty = endpoint(None, false, &Value::Null);
        Mutex::new(Rx { staged: empty.clone(), active: empty, ..Default::default() })
    })
}

/// the connection now; a new one makes the old thread stop
static GEN: AtomicU64 = AtomicU64::new(0);

fn endpoint(sender: Option<&str>, on: bool, tp: &Value) -> Value {
    let tp = if tp.is_object() { tp.clone() } else { json!({"connection_uri": null, "connection_authorization": false, "ext_is_07_source_id": null, "ext_is_07_rest_api_url": null}) };
    json!({"sender_id": sender, "master_enable": on, "activation": {"mode": null, "requested_time": null, "activation_time": null}, "transport_params": [tp]})
}

pub fn staged() -> Value {
    rx().lock().unwrap().staged.clone()
}

pub fn active() -> Value {
    rx().lock().unwrap().active.clone()
}

pub fn since() -> f64 {
    rx().lock().unwrap().since
}

pub fn status() -> Value {
    let r = rx().lock().unwrap();
    let tp = &r.active["transport_params"][0];
    json!({"sender_id": r.active["sender_id"], "active": r.active["master_enable"], "connection_uri": tp["connection_uri"],
           "source_id": tp["ext_is_07_source_id"], "connected": r.connected, "label": r.label, "value": r.value,
           "event_type": r.event_type, "at": r.at, "error": r.error, "received": r.received})
}

/// IS-05 PATCH staged (or the face's pick): staged, and live at once with activate_immediate.
pub fn patch(d: &Value) -> Result<Value, String> {
    let mut r = rx().lock().unwrap();
    let mut st = r.staged.clone();
    if let Some(s) = d.get("sender_id") {
        st["sender_id"] = s.clone();
    }
    if let Some(on) = d.get("master_enable") {
        st["master_enable"] = json!(on.as_bool().ok_or("master_enable: true or false")?);
    }
    if let Some(tp) = d["transport_params"].as_array().and_then(|a| a.first()).and_then(|t| t.as_object()) {
        for (k, v) in tp {
            if !["connection_uri", "connection_authorization", "ext_is_07_source_id", "ext_is_07_rest_api_url"].contains(&k.as_str()) {
                return Err(format!("{k}: not a transport parameter of this receiver"));
            }
            st["transport_params"][0][k] = v.clone();
        }
    }
    let mode = d["activation"]["mode"].as_str().unwrap_or("");
    if mode.is_empty() || mode == "activate_immediate" {
        let now = crate::tai(wbs_common::now_f64());
        let mut act = st.clone();
        act["activation"] = json!({"mode": if mode.is_empty() { Value::Null } else { json!(mode) }, "requested_time": null, "activation_time": if mode.is_empty() { Value::Null } else { json!(now) }});
        if !mode.is_empty() {
            st["activation"] = act["activation"].clone();
            r.active = act.clone();
            r.since = wbs_common::now_f64();
            let g = GEN.fetch_add(1, Ordering::SeqCst) + 1;
            r.connected = false;
            r.error = None;
            r.value = Value::Null;
            let tp = act["transport_params"][0].clone();
            if act["master_enable"].as_bool().unwrap_or(false) {
                std::thread::Builder::new().name("is07-tally-in".into()).spawn(move || receive(g, tp)).ok();
            }
        }
    } else {
        return Err(format!("activation mode {mode}: only activate_immediate"));
    }
    r.staged = st.clone();
    Ok(st)
}

/// The face's pick: {sender_id, connection_uri, source_id, rest} (null: off).
pub fn pick(d: &Value) -> Result<Value, String> {
    if d.is_null() {
        return patch(&json!({"sender_id": null, "master_enable": false, "activation": {"mode": "activate_immediate"}}));
    }
    patch(&json!({"sender_id": d["sender_id"], "master_enable": true, "activation": {"mode": "activate_immediate"},
                  "transport_params": [{"connection_uri": d["connection_uri"], "ext_is_07_source_id": d["source_id"], "ext_is_07_rest_api_url": d["rest"]}]}))
}

fn note(g: u64, f: impl FnOnce(&mut Rx)) {
    if GEN.load(Ordering::SeqCst) == g {
        f(&mut rx().lock().unwrap());
    }
}

fn agent() -> ureq::Agent {
    ureq::AgentBuilder::new().timeout(Duration::from_secs(2)).build()
}

/// TALLY IN, connected: subscribe, health every 5 s, take each state; again after 5 s if it drops.
fn receive(g: u64, tp: Value) {
    let uri = tp["connection_uri"].as_str().unwrap_or("").to_string();
    let src = tp["ext_is_07_source_id"].as_str().unwrap_or("").to_string();
    // the label and the state from the Events API first (in step from the start)
    if let Some(rest) = tp["ext_is_07_rest_api_url"].as_str() {
        let rest = rest.trim_end_matches('/');
        if let Ok(s) = get_json(&agent(), &format!("{rest}/state")).ok_or(()) {
            note(g, |r| {
                r.value = crate::value_of(&s["payload"]);
                r.event_type = s["event_type"].as_str().unwrap_or("").into();
                r.at = wbs_common::now_f64();
            });
        }
    }
    while GEN.load(Ordering::SeqCst) == g && !wbs_common::is_shutting_down() {
        if uri.is_empty() || src.is_empty() {
            note(g, |r| r.error = Some("no connection_uri / ext_is_07_source_id".into()));
            return;
        }
        match tungstenite::connect(uri.as_str()) {
            Ok((mut ws, _)) => {
                if let tungstenite::stream::MaybeTlsStream::Plain(s) = ws.get_mut() {
                    let _ = s.set_read_timeout(Some(Duration::from_millis(200)));
                }
                note(g, |r| { r.connected = true; r.error = None; });
                let sub = json!({"command": "subscription", "sources": [src]}).to_string();
                let mut ok = ws.send(Message::text(sub)).is_ok();
                let mut health = Instant::now() - Duration::from_secs(5);
                while ok && GEN.load(Ordering::SeqCst) == g && !wbs_common::is_shutting_down() {
                    if health.elapsed() >= Duration::from_secs(5) {
                        health = Instant::now();
                        let h = json!({"command": "health", "timestamp": crate::tai(wbs_common::now_f64())}).to_string();
                        ok = ws.send(Message::text(h)).is_ok();
                    }
                    match ws.read() {
                        Ok(Message::Text(t)) => {
                            let Ok(m) = serde_json::from_str::<Value>(t.as_str()) else { continue };
                            match m["message_type"].as_str() {
                                Some("state") if m["identity"]["source_id"] == src.as_str() => note(g, |r| {
                                    r.value = crate::value_of(&m["payload"]);
                                    r.event_type = m["event_type"].as_str().unwrap_or("").into();
                                    r.at = wbs_common::now_f64();
                                    r.received += 1;
                                }),
                                Some("shutdown") | Some("reboot") => note(g, |r| r.error = Some(format!("the sender said {}", m["message_type"].as_str().unwrap_or("")))),
                                _ => {}
                            }
                        }
                        Ok(Message::Close(_)) => ok = false,
                        Ok(_) => {}
                        Err(Error::Io(e)) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                        Err(_) => ok = false,
                    }
                }
                let _ = ws.close(None);
                note(g, |r| r.connected = false);
            }
            Err(e) => note(g, |r| { r.connected = false; r.error = Some(e.to_string()); }),
        }
        std::thread::sleep(Duration::from_secs(5));
    }
}

// ---- WILD ----

static WILD: Mutex<Vec<Value>> = Mutex::new(Vec::new());

pub fn wild() -> Value {
    json!(*WILD.lock().unwrap())
}

/// Bonjour: (fullname → base url) of nodes and of query APIs
fn heard() -> &'static Mutex<(HashMap<String, String>, HashMap<String, String>)> {
    static H: OnceLock<Mutex<(HashMap<String, String>, HashMap<String, String>)>> = OnceLock::new();
    H.get_or_init(|| Mutex::new((HashMap::new(), HashMap::new())))
}

fn browse(ty: &'static str, query: bool) {
    let Some(d) = crate::node::mdns() else { return };
    let Ok(rx) = d.browse(ty) else { return };
    while let Ok(ev) = rx.recv() {
        match ev {
            mdns_sd::ServiceEvent::ServiceResolved(info) => {
                let Some(ip) = info.get_addresses_v4().into_iter().find(|a| !a.is_loopback()).or_else(|| info.get_addresses_v4().into_iter().next()) else { continue };
                let url = format!("http://{ip}:{}", info.get_port());
                let mut h = heard().lock().unwrap();
                if query { &mut h.1 } else { &mut h.0 }.insert(info.get_fullname().to_string(), url);
            }
            mdns_sd::ServiceEvent::ServiceRemoved(_, full) => {
                let mut h = heard().lock().unwrap();
                h.0.remove(&full);
                h.1.remove(&full);
            }
            _ => {}
        }
    }
}

fn get_json(a: &ureq::Agent, url: &str) -> Option<Value> {
    serde_json::from_str(&a.get(url).call().ok()?.into_string().ok()?).ok()
}

/// IS-07 senders of one node or query API: (sender, its flow, its device).
fn senders_at(a: &ureq::Agent, base: &str, query: bool) -> Vec<(Value, Option<Value>, Option<Value>)> {
    let root = if query { format!("{base}/x-nmos/query/v1.3") } else { format!("{base}/x-nmos/node/v1.3") };
    let Some(Value::Array(senders)) = get_json(a, &format!("{root}/senders")) else { return vec![] };
    let senders: Vec<Value> = senders.into_iter().filter(|s| s["transport"].as_str().is_some_and(|t| t.starts_with("urn:x-nmos:transport:websocket") || t.starts_with("urn:x-nmos:transport:mqtt"))).collect();
    if senders.is_empty() {
        return vec![];
    }
    let flows: Vec<Value> = get_json(a, &format!("{root}/flows")).and_then(|v| v.as_array().cloned()).unwrap_or_default();
    let devices: Vec<Value> = get_json(a, &format!("{root}/devices")).and_then(|v| v.as_array().cloned()).unwrap_or_default();
    senders
        .into_iter()
        .map(|s| {
            let f = flows.iter().find(|f| f["id"] == s["flow_id"]).cloned();
            let d = devices.iter().find(|d| d["id"] == s["device_id"]).cloned();
            (s, f, d)
        })
        .collect()
}

/// Looks while the face shows: every IS-07 sender out there, with its state.
pub fn run_wild() {
    for (ty, q) in [("_nmos-node._tcp.local.", false), ("_nmos-query._tcp.local.", true)] {
        std::thread::Builder::new().name("is07-browse".into()).spawn(move || browse(ty, q)).ok();
    }
    let a = agent();
    // sender id → its transport params (they do not change often)
    let mut params: HashMap<String, (Value, Instant)> = HashMap::new();
    let me = crate::node::node_id();
    loop {
        std::thread::sleep(Duration::from_secs(3));
        if wbs_common::is_shutting_down() {
            return;
        }
        if wbs_common::now_f64() - crate::state().lock().unwrap().watched_at > 10.0 {
            continue;
        }
        let (nodes, queries) = {
            let h = heard().lock().unwrap();
            (h.0.values().cloned().collect::<Vec<_>>(), h.1.values().cloned().collect::<Vec<_>>())
        };
        let mut found: Map<String, Value> = Map::new();
        let list = queries.iter().map(|q| (q, true)).chain(nodes.iter().map(|n| (n, false)));
        for (base, q) in list {
            for (s, f, d) in senders_at(&a, base, q) {
                let id = s["id"].as_str().unwrap_or("").to_string();
                if id.is_empty() || found.contains_key(&id) || d.as_ref().is_some_and(|d| d["node_id"] == me.as_str()) || found.len() >= 200 {
                    continue;
                }
                let ctrl = d.as_ref().and_then(|d| d["controls"].as_array().and_then(|c| c.iter().find(|c| c["type"].as_str().is_some_and(|t| t.starts_with("urn:x-nmos:control:sr-ctrl"))).and_then(|c| c["href"].as_str().map(String::from))));
                let fresh = params.get(&id).is_some_and(|(_, t)| t.elapsed() < Duration::from_secs(60));
                if !fresh {
                    if let Some(href) = &ctrl {
                        let url = format!("{}/single/senders/{id}/active", href.trim_end_matches('/'));
                        if let Some(act) = get_json(&a, &url) {
                            params.insert(id.clone(), (act["transport_params"][0].clone(), Instant::now()));
                        }
                    }
                }
                let tp = params.get(&id).map(|(t, _)| t.clone()).unwrap_or(Value::Null);
                let rest = tp["ext_is_07_rest_api_url"].as_str().map(|r| r.trim_end_matches('/').to_string());
                let st = rest.as_ref().and_then(|r| get_json(&a, &format!("{r}/state")));
                found.insert(id.clone(), json!({
                    "sender_id": id, "label": s["label"], "description": s["description"],
                    "transport": s["transport"].as_str().unwrap_or("").rsplit(':').next(),
                    "event_type": f.as_ref().map(|f| f["event_type"].clone()).unwrap_or(Value::Null),
                    "connection_uri": tp["connection_uri"], "broker": tp["broker_host"], "topic": tp["broker_topic"],
                    "source_id": tp["ext_is_07_source_id"], "rest": rest,
                    "value": st.as_ref().map(|s| crate::value_of(&s["payload"])).unwrap_or(Value::Null),
                    "from": base,
                }));
            }
        }
        *WILD.lock().unwrap() = found.into_iter().map(|(_, v)| v).collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_without_activation_waits_and_immediate_goes_live() {
        let tp = json!([{"connection_uri": "ws://127.0.0.1:1/x", "ext_is_07_source_id": "abc"}]);
        patch(&json!({"sender_id": "s1", "master_enable": true, "transport_params": tp})).unwrap();
        assert_eq!(staged()["sender_id"], "s1");
        assert_ne!(active()["sender_id"], "s1");
        patch(&json!({"activation": {"mode": "activate_immediate"}})).unwrap();
        assert_eq!(active()["sender_id"], "s1");
        assert_eq!(active()["transport_params"][0]["ext_is_07_source_id"], "abc");
        assert!(patch(&json!({"transport_params": [{"bogus": 1}]})).is_err());
        pick(&Value::Null).unwrap();
        assert_eq!(active()["master_enable"], false);
    }
}
