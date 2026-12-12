// Copyright (c) 2016 Tony Kuzub, contributor and maintainer (i@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca).
//! NMOS IS-07: every lamp and key of the console as an AMWA IS-07 tally event (user, 2026-12-09: "all channel on
//! lights on light and truth selection switches to become IS-07 tally events. The mic is on yes. there is signal... yes").
//!
//! A TALLY is one boolean (or number / string) state with a path ("faders/FADERS 3/ON"): the XTM reports every lamp and
//! latching key it draws (POST /api/is07), the TAP adds what only it knows for sure (SIG: signal on each MXL flow). Each
//! tally is one IS-07 event source, with its flow and its sender, on this module's own NMOS node:
//!
//!   :9013 (WBS_IS07_PORT, every interface)
//!     /x-nmos/node/v1.3/        IS-04 node: node, device, sources + flows (urn:x-nmos:format:data, application/json,
//!                               event_type), senders (urn:x-nmos:transport:websocket, and :mqtt with a broker), receivers
//!     /x-nmos/connection/v1.1/  IS-05: senders' and the TALLY IN receiver's staged / active (PATCH), constraints
//!     /x-nmos/events/v1.0/      IS-07 Events API: sources/{id}/type and sources/{id}/state
//!     /x-nmos/events/v1.0/ws    IS-07 WebSocket: subscription, state, health, reboot / shutdown
//!   MQTT (a broker on _nmos-mqtt._tcp or WBS_IS07_MQTT=host:port): retained state on x-nmos/events/1.0/{source}/{type},
//!     connection_status with a Last Will
//!
//! Registered with an NMOS registry when one is heard (_nmos-register._tcp), else advertised peer to peer
//! (_nmos-node._tcp). The other way round: TALLY IN (an IS-04 receiver, IS-05 PATCH, or a pick on the face) subscribes to
//! someone else's IS-07 source over WebSocket, and WILD lists every IS-07 sender heard on the network with its state.
//!
//! The Tap's parameter registry (wbs_plugin::params, /api/params) is published here too, with no page open: every
//! parameter a tally of its own (from "tap"), at its clean path ("faders/3/level"), typed: a number as a number with
//! its range and unit, an enum as string/enum with its values, a word as a string (params.rs).
//!
//!   GET  /api/is07[?since=rev]  {node, rev, tallies, events, wild, rx}   (?since: only the tallies changed after rev)
//!   POST /api/is07              {lamps: {path: {label, group, value}}} | {rx: {connection_uri, source_id} | null}

mod conn;
mod mqtt;
mod node;
mod params;
mod plugin;
mod rx;
mod sig;
mod wsock;

pub use plugin::plug;

use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// TAI = UTC + 37 s (the leap seconds since 1972)
const TAI_UTC: f64 = 37.0;

/// An NMOS / IS-07 timestamp "<seconds>:<nanoseconds>" (TAI) of a UTC time.
pub fn tai(t: f64) -> String {
    let t = t + TAI_UTC;
    format!("{}:{}", t.trunc() as u64, ((t.fract()) * 1e9) as u64)
}

/// An NMOS version "<seconds>:<nanoseconds>".
pub fn version(t: f64) -> String {
    format!("{}:{}", t.trunc() as u64, ((t.fract()) * 1e9) as u64)
}

/// A stable UUID (version 5 layout) from a name.
pub fn uuid(name: &str) -> String {
    let h = |seed: u64| name.bytes().fold(seed, |h, b| (h ^ b as u64).wrapping_mul(0x0100_0000_01b3));
    let (a, b) = (h(0x6c62_272e_07bb_0142), h(0x8422_2325_cbf2_9ce4 ^ 0x1507_1507));
    let mut x = [0u8; 16];
    x[..8].copy_from_slice(&a.to_be_bytes());
    x[8..].copy_from_slice(&b.to_be_bytes());
    x[6] = (x[6] & 0x0f) | 0x50;
    x[8] = (x[8] & 0x3f) | 0x80;
    let s: String = x.iter().map(|b| format!("{b:02x}")).collect();
    format!("{}-{}-{}-{}-{}", &s[0..8], &s[8..12], &s[12..16], &s[16..20], &s[20..32])
}

pub fn host_name() -> String {
    wbs_sdp::host_name()
}

/// The IS-07 event type of a value: boolean, number or string.
pub fn event_type(v: &Value) -> &'static str {
    match v {
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        _ => "string",
    }
}

/// One tally: an IS-07 event source.
#[derive(Clone, Debug)]
pub struct Tally {
    pub path: String,
    pub label: String,
    /// the view / rack it is on ("FADERS", "SIG")
    pub group: String,
    pub value: Value,
    /// when the value last changed (UTC)
    pub at: f64,
    /// when the tally first came (its IS-04 resources' version)
    pub born: f64,
    /// "xtm" (a lamp or key on the face) or "tap" (what the TAP knows)
    pub from: &'static str,
    /// the revision that last changed it
    pub rev: u64,
    /// its IS-07 event type and /type when the registry declares one (a number's range and unit, an enum's values);
    /// None: from the value
    pub typed: Option<Arc<(String, Value)>>,
}

impl Tally {
    /// (source, flow, websocket sender, mqtt sender) ids, stable: from the host and the path
    pub fn ids(&self) -> (String, String, String, String) {
        ids_of(&self.path)
    }
    /// The IS-07 state message (WebSocket, MQTT and the Events API's /state are the same).
    pub fn state(&self) -> Value {
        let (src, flow, ..) = self.ids();
        json!({
            "identity": {"source_id": src, "flow_id": flow},
            "event_type": self.event_type(),
            "timing": {"creation_timestamp": tai(wbs_common::now_f64()), "origin_timestamp": tai(self.at)},
            "payload": payload(&self.value),
            "message_type": "state",
        })
    }
    /// The Events API's /state: the same without the flow (its identity is the source alone)
    pub fn rest_state(&self) -> Value {
        let mut m = self.state();
        m["identity"].as_object_mut().map(|o| o.remove("flow_id"));
        m
    }
    /// The Events API's /type
    /// Its IS-07 event type: the registry's, else from the value.
    pub fn event_type(&self) -> String {
        match &self.typed {
            Some(t) => t.0.clone(),
            None => event_type(&self.value).into(),
        }
    }
    pub fn type_json(&self) -> Value {
        if let Some(t) = &self.typed {
            return t.1.clone();
        }
        match event_type(&self.value) {
            // a level, a fader, a count: any value, to a hundredth
            "number" => json!({"type": "number", "min": {"value": -100_000_000, "scale": 100}, "max": {"value": 100_000_000, "scale": 100}, "step": {"value": 1, "scale": 100}}),
            t => json!({"type": t}),
        }
    }
}

/// The state's payload: a number in hundredths ({value, scale: 100}, as its /type says), the rest as it is.
pub fn payload(v: &Value) -> Value {
    match v.as_f64() {
        Some(n) if v.is_number() => json!({"value": (n * 100.0).round() as i64, "scale": 100}),
        _ => json!({"value": v}),
    }
}

/// A payload's value, its scale applied (a number {value, scale} is value / scale).
pub fn value_of(p: &Value) -> Value {
    match (p["value"].as_f64(), p["scale"].as_f64()) {
        (Some(v), Some(sc)) if sc != 0.0 => json!(v / sc),
        _ => p["value"].clone(),
    }
}

pub fn ids_of(path: &str) -> (String, String, String, String) {
    let k = format!("{}:{}", host_name(), path);
    (uuid(&format!("is07-source:{k}")), uuid(&format!("is07-flow:{k}")), uuid(&format!("is07-sender:{k}")), uuid(&format!("is07-sender-mqtt:{k}")))
}

/// One change, for the face's pipe and the log.
#[derive(Clone, Debug)]
pub struct Event {
    pub at: f64,
    pub path: String,
    pub label: String,
    pub value: Value,
}

/// A change going out: (source id, the state message).
pub type Out = (String, Arc<String>);

#[derive(Default)]
pub struct State {
    pub rev: u64,
    pub tallies: BTreeMap<String, Tally>,
    pub events: VecDeque<Event>,
    /// the WebSocket connections and the MQTT client: each gets every change
    pub outs: Vec<Sender<Out>>,
    /// when the IS-04 resources last changed (a tally came)
    pub resources_at: f64,
    /// last time the face asked (lazy: SIG and WILD only while someone is looking or listening)
    pub watched_at: f64,
    /// source id → path (a lookup by id hashed every tally: thousands of senders × thousands of tallies)
    pub by_source: std::collections::HashMap<String, String>,
    /// path → (event type, /type) for the registry's parameters
    pub types: std::collections::HashMap<String, Arc<(String, Value)>>,
}

const EVENTS_MAX: usize = 64;
/// the most tallies one TAP keeps (a runaway page must not grow it without end); the registry's parameters (about
/// 3,600) and the face's lamps (about 6,000) both fit
const TALLIES_MAX: usize = 16000;

pub fn state() -> &'static Mutex<State> {
    static S: OnceLock<Mutex<State>> = OnceLock::new();
    S.get_or_init(|| Mutex::new(State { resources_at: wbs_common::now_f64(), ..Default::default() }))
}

/// When this TAP started (UTC seconds).
pub fn boot() -> f64 {
    static B: OnceLock<f64> = OnceLock::new();
    *B.get_or_init(wbs_common::now_f64)
}

/// Somebody hears the tallies: a WebSocket subscriber, the MQTT broker, or the face shown in the last 10 s.
pub fn listened() -> bool {
    let s = state().lock().unwrap();
    !s.outs.is_empty() || wbs_common::now_f64() - s.watched_at < 10.0
}

/// Set one tally (new or changed): sent at once to every subscriber. True when it changed.
pub fn set(path: &str, label: &str, group: &str, value: Value, from: &'static str) -> bool {
    if path.is_empty() || path.len() > 240 || value.is_null() || value.is_object() || value.is_array() {
        return false;
    }
    let now = wbs_common::now_f64();
    let mut s = state().lock().unwrap();
    let same = s.tallies.get(path).is_some_and(|t| t.value == value && t.label == label);
    if same {
        return false;
    }
    if !s.tallies.contains_key(path) {
        if s.tallies.len() >= TALLIES_MAX {
            return false;
        }
        s.resources_at = now;
        let src = ids_of(path).0;
        s.by_source.insert(src, path.into());
    }
    s.rev += 1;
    let rev = s.rev;
    let born = s.tallies.get(path).map(|t| t.born).unwrap_or(now);
    let changed_value = s.tallies.get(path).map(|t| t.value != value).unwrap_or(true);
    let typed = s.types.get(path).cloned();
    let t = Tally { path: path.into(), label: label.into(), group: group.into(), value: value.clone(), at: if changed_value { now } else { s.tallies[path].at }, born, from, rev, typed };
    if changed_value {
        // the message made only for someone listening (ids and JSON per change were most of a big POST's time)
        if !s.outs.is_empty() {
            let msg: Out = (t.ids().0, Arc::new(t.state().to_string()));
            s.outs.retain(|o| o.send(msg.clone()).is_ok());
        }
        s.events.push_front(Event { at: now, path: path.into(), label: label.into(), value });
        s.events.truncate(EVENTS_MAX);
    }
    s.tallies.insert(path.into(), t);
    true
}

/// Give `path` an event type and /type of its own (before its first set).
pub fn typed(path: &str, event_type: String, type_json: Value) {
    state().lock().unwrap().types.insert(path.into(), Arc::new((event_type, type_json)));
}

/// Lamps from the face: {path: {label, group, value}}; the count changed.
pub fn lamps(d: &Map<String, Value>) -> usize {
    d.iter()
        .filter(|(path, v)| {
            let label = v["label"].as_str().unwrap_or(path);
            let group = v["group"].as_str().unwrap_or("");
            set(path, label, group, v["value"].clone(), "xtm")
        })
        .count()
}

/// A subscriber: every change from now on.
pub fn listen() -> std::sync::mpsc::Receiver<Out> {
    let (tx, rx) = std::sync::mpsc::channel();
    state().lock().unwrap().outs.push(tx);
    rx
}

/// What the face draws.
pub fn status(since: u64) -> Value {
    let now = wbs_common::now_f64();
    let mut s = state().lock().unwrap();
    s.watched_at = now;
    let tallies: Vec<Value> = s
        .tallies
        .values()
        .filter(|t| t.rev > since)
        .map(|t| {
            let (src, _, snd, _) = t.ids();
            json!({"path": t.path, "label": t.label, "group": t.group, "value": t.value, "type": t.event_type(),
                   "from": t.from, "at": t.at, "rev": t.rev, "source_id": src, "sender_id": snd})
        })
        .collect();
    let events: Vec<Value> = s.events.iter().map(|e| json!({"at": e.at, "path": e.path, "label": e.label, "value": e.value})).collect();
    let (rev, count, subs) = (s.rev, s.tallies.len(), wsock::CONNECTED.load(std::sync::atomic::Ordering::Relaxed));
    drop(s);
    json!({
        "node": node::status(), "mqtt": mqtt::status(), "rev": rev, "count": count, "subscribers": subs,
        "since": since, "tallies": tallies, "events": events, "wild": rx::wild(), "rx": rx::status(),
    })
}

/// IS-07's devices (GET /api/plugins): its NMOS node (:9013, IS-04 + IS-05 + IS-07 WebSocket, every tally a source
/// of it), the TALLY IN receiver and the MQTT client. The tallies themselves are the node's sources (counted, not
/// listed: thousands). Cheap: counters and flags under their locks (no address lookup, no browse).
pub fn devices() -> Vec<wbs_plugin::Device> {
    let (tallies, rev) = { let s = state().lock().unwrap(); (s.tallies.len(), s.rev) };
    let (on_air, registry) = node::on_air();
    let r = rx::status();
    devices_of(tallies, rev, on_air, registry, &r, mqtt::broker().map(|(h, p)| format!("{h}:{p}")), mqtt::connected())
}

fn devices_of(tallies: usize, rev: u64, on_air: bool, registry: Option<String>, r: &Value, broker: Option<String>, mqtt_on: bool) -> Vec<wbs_plugin::Device> {
    use wbs_plugin::Device;
    let subs = wsock::CONNECTED.load(std::sync::atomic::Ordering::Relaxed);
    vec![
        Device {
            id: "node".into(),
            label: "IS-07 NODE".into(),
            kind: "nmos-node".into(),
            on: on_air,
            writes: Vec::new(),
            reads: Vec::new(),
            endpoints: vec!["/api/is07#node".into()],
            extra: json!({"port": node::port(), "apis": ["IS-04 v1.3", "IS-05 v1.1", "IS-07 v1.0"], "ws": node::WS_PATH,
                          "sources": tallies, "rev": rev, "subscribers": subs, "registry": registry, "live": live()}),
        },
        Device {
            id: "tally-in".into(),
            label: "TALLY IN".into(),
            kind: "nmos-receiver".into(),
            on: r["active"].as_bool().unwrap_or(false),
            writes: Vec::new(),
            reads: r["source_id"].as_str().map(|s| vec![s.to_string()]).unwrap_or_default(),
            endpoints: vec!["/api/is07#rx".into()],
            extra: json!({"connection_uri": r["connection_uri"], "connected": r["connected"], "value": r["value"], "label": r["label"]}),
        },
        Device {
            id: "mqtt".into(),
            label: "IS-07 MQTT".into(),
            kind: "mqtt-client".into(),
            on: mqtt_on,
            writes: Vec::new(),
            reads: Vec::new(),
            endpoints: Vec::new(),
            extra: json!({"broker": broker}),
        },
    ]
}

/// Every tally, for the node.
pub fn all() -> Vec<Tally> {
    state().lock().unwrap().tallies.values().cloned().collect()
}

pub fn find_source(id: &str) -> Option<Tally> {
    let s = state().lock().unwrap();
    s.by_source.get(id).and_then(|p| s.tallies.get(p)).cloned()
}

pub fn resources_at() -> f64 {
    state().lock().unwrap().resources_at
}

/// Serve the node unless the install profile announces nothing (listen, local) or a dry run (WBS_IS07_LIVE=1 serves
/// anyway). A live switch to quiet leaves the registry and stops advertising (node.rs registrar).
pub fn live() -> bool {
    wbs_common::profile::announce_with(Some("WBS_IS07_LIVE"))
}

/// The module's threads: the node (and its registrar), MQTT, SIG, WILD.
pub fn start() {
    boot();
    // the parameter registry's tallies: kept even in a dry run (GET /api/is07 shows them)
    std::thread::Builder::new().name("is07-params".into()).spawn(params::run).ok();
    if !live() {
        // listening stays on: the wild tallies of other nodes are still heard (not in a dry run, as before)
        if wbs_common::profile::gates().receive && !wbs_common::dry_run() {
            std::thread::Builder::new().name("is07-wild".into()).spawn(rx::run_wild).ok();
        }
        wbs_log::info("IS-07", &format!("{}: no node (WBS_IS07_LIVE=1 serves it)", wbs_common::profile::quiet_reason().unwrap_or_else(|| "quiet".into())));
        return;
    }
    node::serve();
    std::thread::Builder::new().name("is07-mqtt".into()).spawn(mqtt::run).ok();
    std::thread::Builder::new().name("is07-sig".into()).spawn(sig::run).ok();
    std::thread::Builder::new().name("is07-wild".into()).spawn(rx::run_wild).ok();
}

/// Going away: every subscriber told (IS-07 "shutdown"), so nobody raises a false alarm.
pub fn shutdown() {
    let s = state().lock().unwrap();
    for t in s.tallies.values() {
        let (src, flow, ..) = t.ids();
        let m = json!({"identity": {"source_id": src, "flow_id": flow}, "timing": {"creation_timestamp": tai(wbs_common::now_f64())}, "message_type": "shutdown"});
        let out: Out = (src, Arc::new(m.to_string()));
        for o in &s.outs {
            let _ = o.send(out.clone());
        }
    }
    drop(s);
    std::thread::sleep(Duration::from_millis(100));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn devices_node_tally_in_and_mqtt() {
        let r = json!({"active": true, "source_id": "src-1", "connection_uri": "ws://x/ws", "connected": true});
        let d = devices_of(12, 40, true, None, &r, None, false);
        assert_eq!(d.iter().map(|x| x.id.as_str()).collect::<Vec<_>>(), ["node", "tally-in", "mqtt"]);
        assert!(d[0].on && d[1].on && !d[2].on);
        assert_eq!((d[0].extra["sources"].as_u64(), d[0].extra["port"].as_u64()), (Some(12), Some(node::port() as u64)));
        assert_eq!(d[1].reads, ["src-1"]);
        assert_eq!(d[0].endpoints, ["/api/is07#node"]);
    }

    #[test]
    fn a_change_is_one_event_and_a_repeat_none() {
        assert!(set("t/ON", "T ON", "T", json!(true), "xtm"));
        assert!(!set("t/ON", "T ON", "T", json!(true), "xtm"));
        assert!(set("t/ON", "T ON", "T", json!(false), "xtm"));
        let s = state().lock().unwrap();
        assert_eq!(s.events.iter().filter(|e| e.path == "t/ON").count(), 2);
    }

    #[test]
    fn state_message_is_is07() {
        let t = Tally { path: "x".into(), label: "X".into(), group: "".into(), value: json!(true), at: 1.5, born: 1.0, from: "xtm", rev: 1, typed: None };
        let m = t.state();
        assert_eq!(m["message_type"], "state");
        assert_eq!(m["event_type"], "boolean");
        assert_eq!(m["payload"]["value"], true);
        assert_eq!(m["timing"]["origin_timestamp"], "38:500000000");
        assert_eq!(m["identity"]["source_id"].as_str().unwrap().len(), 36);
    }

    #[test]
    fn numbers_go_in_hundredths() {
        assert_eq!(payload(&json!(-12.5)), json!({"value": -1250, "scale": 100}));
        assert_eq!(payload(&json!(true)), json!({"value": true}));
        assert_eq!(payload(&json!("CAM 1")), json!({"value": "CAM 1"}));
        assert_eq!(value_of(&payload(&json!(-12.5))), json!(-12.5));
    }

    #[test]
    fn objects_are_not_tallies() {
        assert!(!set("o", "O", "", json!({"a": 1}), "xtm"));
        assert!(!set("", "O", "", json!(true), "xtm"));
    }
}
