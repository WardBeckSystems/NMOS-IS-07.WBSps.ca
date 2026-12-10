// Copyright (c) 2016 Tony Kuzub, contributor and maintainer (1@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca).
//! IS-05 Connection API v1.1 for the IS-07 node: every sender (WebSocket, MQTT) and TALLY IN.
//!
//! Each endpoint has `staged` and `active`. A PATCH to staged is checked against the stage schema (400), merged, and
//! with an activation: activate_immediate makes it active at once (200, the staged activation back to null);
//! activate_scheduled_absolute / _relative answer 202 and make it active at its time; mode null cancels. While an
//! activation is pending other PATCHes get 423. "auto" values are resolved on active. Bulk: POST bulk/senders and
//! bulk/receivers with [{id, params}].

use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    Ws,
    Mqtt,
    Rx,
}

struct Endpoint {
    kind: Kind,
    staged: Value,
    active: Value,
    /// a scheduled activation pending: its token (a newer PATCH or a cancel makes it stale)
    pending: Option<u64>,
}

fn table() -> &'static Mutex<HashMap<String, Endpoint>> {
    static T: OnceLock<Mutex<HashMap<String, Endpoint>>> = OnceLock::new();
    T.get_or_init(|| Mutex::new(HashMap::new()))
}

static TOKEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn null_activation() -> Value {
    json!({"mode": null, "requested_time": null, "activation_time": null})
}

/// The parameters an endpoint may have (besides ext_…), and their JSON types.
fn params(kind: Kind) -> &'static [(&'static str, &'static [&'static str])] {
    match kind {
        Kind::Ws | Kind::Rx => &[("connection_uri", &["string", "null"]), ("connection_authorization", &["string", "boolean"])],
        Kind::Mqtt => &[
            ("destination_host", &["string", "null"]),
            ("destination_port", &["integer", "string"]),
            ("broker_protocol", &["string"]),
            ("broker_authorization", &["string", "boolean"]),
            ("broker_topic", &["string", "null"]),
            ("connection_status_broker_topic", &["string", "null"]),
        ],
    }
}

/// A new endpoint's staged: senders to "auto" (their own server / the broker heard), TALLY IN not configured.
fn initial(kind: Kind, src: &str) -> Value {
    let ext = |tp: &mut Value| {
        if !src.is_empty() {
            tp["ext_is_07_source_id"] = json!(src);
            tp["ext_is_07_rest_api_url"] = json!(crate::node::rest_url(src));
        }
    };
    match kind {
        Kind::Ws => {
            let mut tp = json!({"connection_uri": "auto", "connection_authorization": "auto"});
            ext(&mut tp);
            json!({"receiver_id": null, "master_enable": true, "activation": null_activation(), "transport_params": [tp]})
        }
        Kind::Mqtt => {
            let mut tp = json!({"destination_host": "auto", "destination_port": "auto", "broker_protocol": "auto", "broker_authorization": "auto",
                                "broker_topic": crate::mqtt::topic_of(src), "connection_status_broker_topic": crate::mqtt::status_topic()});
            ext(&mut tp);
            json!({"receiver_id": null, "master_enable": true, "activation": null_activation(), "transport_params": [tp]})
        }
        Kind::Rx => json!({
            "sender_id": null, "master_enable": false, "activation": null_activation(),
            "transport_file": {"data": null, "type": null},
            "transport_params": [{"connection_uri": null, "connection_authorization": "auto", "ext_is_07_source_id": null, "ext_is_07_rest_api_url": null}],
        }),
    }
}

/// "auto" resolved, as it is on active.
fn resolve(kind: Kind, v: &Value) -> Value {
    let mut v = v.clone();
    if let Some(tp) = v["transport_params"].get_mut(0).and_then(|t| t.as_object_mut()) {
        for (k, x) in tp.iter_mut() {
            if x != "auto" {
                continue;
            }
            *x = match (kind, k.as_str()) {
                (_, "connection_authorization") | (_, "broker_authorization") => json!(false),
                (Kind::Ws, "connection_uri") => json!(crate::node::ws_uri()),
                (Kind::Mqtt, "destination_host") => json!(crate::mqtt::broker().map(|b| b.0)),
                (Kind::Mqtt, "destination_port") => json!(crate::mqtt::broker().map(|b| b.1).unwrap_or(1883)),
                (Kind::Mqtt, "broker_protocol") => json!("mqtt"),
                _ => Value::Null,
            };
        }
    }
    v
}

fn with<R>(id: &str, kind: Kind, src: &str, f: impl FnOnce(&mut Endpoint) -> R) -> R {
    let mut t = table().lock().unwrap();
    let e = t.entry(id.to_string()).or_insert_with(|| {
        let s = initial(kind, src);
        let a = resolve(kind, &s);
        Endpoint { kind, staged: s, active: a, pending: None }
    });
    f(e)
}

pub fn staged(id: &str, kind: Kind, src: &str) -> Value {
    with(id, kind, src, |e| e.staged.clone())
}

/// What is active, if the endpoint was ever touched (the senders' list asks thousands: none made for it).
pub fn peek_active(id: &str) -> Option<Value> {
    table().lock().unwrap().get(id).map(|e| e.active.clone())
}

pub fn active(id: &str, kind: Kind, src: &str) -> Value {
    with(id, kind, src, |e| e.active.clone())
}

/// The constraints: one object per leg, every parameter unconstrained (an empty constraint).
pub fn constraints(kind: Kind) -> Value {
    let mut m = Map::new();
    for (k, _) in params(kind) {
        m.insert((*k).into(), json!({}));
    }
    m.insert("ext_is_07_source_id".into(), json!({}));
    m.insert("ext_is_07_rest_api_url".into(), json!({}));
    json!([m])
}

fn type_ok(v: &Value, types: &[&str]) -> bool {
    types.iter().any(|t| match *t {
        "string" => v.is_string(),
        "null" => v.is_null(),
        "boolean" => v.is_boolean(),
        "integer" => v.is_i64() || v.is_u64(),
        _ => false,
    })
}

fn is_uuid(v: &Value) -> bool {
    v.is_null()
        || v.as_str().is_some_and(|s| {
            let b = s.as_bytes();
            s.len() == 36 && [8, 13, 18, 23].iter().all(|&i| b[i] == b'-') && s.chars().enumerate().all(|(i, c)| [8, 13, 18, 23].contains(&i) || c.is_ascii_digit() || ('a'..='f').contains(&c))
        })
}

fn is_tai(s: &str) -> bool {
    s.split_once(':').is_some_and(|(a, b)| !a.is_empty() && !b.is_empty() && a.chars().all(|c| c.is_ascii_digit()) && b.chars().all(|c| c.is_ascii_digit()) && b.len() <= 9)
}

/// Checked against the stage schema: Err = the 400's reason.
pub fn check(kind: Kind, d: &Value) -> Result<(), String> {
    let o = d.as_object().ok_or("a JSON object, please")?;
    let peer = if kind == Kind::Rx { "sender_id" } else { "receiver_id" };
    for (k, v) in o {
        match k.as_str() {
            k2 if k2 == peer => {
                if !is_uuid(v) {
                    return Err(format!("{k}: a UUID or null"));
                }
            }
            "master_enable" => {
                if !v.is_boolean() {
                    return Err("master_enable: true or false".into());
                }
            }
            "transport_file" if kind == Kind::Rx => {
                let f = v.as_object().ok_or("transport_file: an object")?;
                for (fk, fv) in f {
                    if !["data", "type"].contains(&fk.as_str()) || !(fv.is_string() || fv.is_null()) {
                        return Err(format!("transport_file.{fk}: not allowed"));
                    }
                }
            }
            "activation" => {
                let a = v.as_object().ok_or("activation: an object")?;
                for (ak, av) in a {
                    match ak.as_str() {
                        "mode" => {
                            if !(av.is_null() || ["activate_immediate", "activate_scheduled_absolute", "activate_scheduled_relative"].contains(&av.as_str().unwrap_or(""))) {
                                return Err("activation.mode: not a mode".into());
                            }
                        }
                        "requested_time" => {
                            if !(av.is_null() || av.as_str().is_some_and(is_tai)) {
                                return Err("activation.requested_time: <seconds>:<nanoseconds> or null".into());
                            }
                        }
                        _ => return Err(format!("activation.{ak}: not allowed")),
                    }
                }
                if !a.contains_key("mode") {
                    return Err("activation.mode is required".into());
                }
                let m = a["mode"].as_str().unwrap_or("");
                if m.starts_with("activate_scheduled") && !a.get("requested_time").is_some_and(|t| t.is_string()) {
                    return Err("a scheduled activation needs requested_time".into());
                }
            }
            "transport_params" => {
                let legs = v.as_array().ok_or("transport_params: an array")?;
                if legs.len() != 1 {
                    return Err("transport_params: one leg".into());
                }
                let leg = legs[0].as_object().ok_or("transport_params[0]: an object")?;
                for (pk, pv) in leg {
                    if pk.starts_with("ext_") {
                        continue;
                    }
                    let Some((_, types)) = params(kind).iter().find(|(n, _)| n == pk) else {
                        return Err(format!("transport_params[0].{pk}: not a parameter of this endpoint"));
                    };
                    if !type_ok(pv, types) {
                        return Err(format!("transport_params[0].{pk}: wrong type"));
                    }
                    if pk == "connection_uri" && pv.as_str().is_some_and(|s| s != "auto" && !(s.starts_with("ws://") || s.starts_with("wss://"))) {
                        return Err("connection_uri: ws:// or wss://".into());
                    }
                }
            }
            _ => return Err(format!("{k}: not allowed")),
        }
    }
    Ok(())
}

/// What the activation leaves behind: TALLY IN (re)connected, a sender on or off.
fn applied(id: &str, kind: Kind, active: &Value) {
    match kind {
        Kind::Rx => crate::rx::follow(active),
        _ => {
            let mut d = crate::node::disabled().lock().unwrap();
            if active["master_enable"].as_bool().unwrap_or(true) { d.remove(id); } else { d.insert(id.to_string()); }
        }
    }
}

fn activate(id: &str, e: &mut Endpoint, mode: &str, when: f64) -> Value {
    let act = json!({"mode": mode, "requested_time": e.staged["activation"]["requested_time"], "activation_time": crate::tai(when)});
    let mut a = resolve(e.kind, &e.staged);
    a["activation"] = act.clone();
    e.active = a;
    e.pending = None;
    let resp = { let mut r = e.staged.clone(); r["activation"] = act; r };
    e.staged["activation"] = null_activation();
    applied(id, e.kind, &e.active);
    resp
}

/// PATCH staged: (status, body).
pub fn patch(id: &str, kind: Kind, src: &str, d: &Value) -> (u16, Value) {
    if let Err(e) = check(kind, d) {
        return (400, json!({"code": 400, "error": e, "debug": null}));
    }
    let mode = d["activation"]["mode"].clone();
    let cancel = d.get("activation").is_some() && mode.is_null();
    let mut t = table().lock().unwrap();
    let e = t.entry(id.to_string()).or_insert_with(|| {
        let s = initial(kind, src);
        Endpoint { kind, active: resolve(kind, &s), staged: s, pending: None }
    });
    if e.pending.is_some() && !cancel {
        return (423, json!({"code": 423, "error": "an activation is pending: cancel it first (activation.mode null)", "debug": null}));
    }
    for (k, v) in d.as_object().unwrap() {
        match k.as_str() {
            "transport_params" => {
                for (pk, pv) in v[0].as_object().unwrap() {
                    e.staged["transport_params"][0][pk] = pv.clone();
                }
            }
            "transport_file" => {
                for (fk, fv) in v.as_object().unwrap() {
                    e.staged["transport_file"][fk] = fv.clone();
                }
            }
            "activation" => {}
            _ => e.staged[k] = v.clone(),
        }
    }
    let now = wbs_common::now_f64();
    match mode.as_str() {
        Some("activate_immediate") => {
            e.staged["activation"]["requested_time"] = Value::Null;
            (200, activate(id, e, "activate_immediate", now))
        }
        Some(m @ ("activate_scheduled_absolute" | "activate_scheduled_relative")) => {
            let req = d["activation"]["requested_time"].as_str().unwrap_or("0:0");
            let (s, n) = req.split_once(':').unwrap_or(("0", "0"));
            let rt = s.parse::<f64>().unwrap_or(0.0) + n.parse::<f64>().unwrap_or(0.0) / 1e9;
            // absolute times are TAI
            let when = if m.ends_with("absolute") { rt - 37.0 } else { now + rt };
            let tok = TOKEN.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            e.pending = Some(tok);
            e.staged["activation"] = json!({"mode": m, "requested_time": req, "activation_time": crate::tai(when.max(now))});
            let (id2, m2) = (id.to_string(), m.to_string());
            std::thread::Builder::new().name("is07-activate".into()).spawn(move || {
                let wait = (when - wbs_common::now_f64()).max(0.0);
                std::thread::sleep(Duration::from_secs_f64(wait.min(86_400.0)));
                let mut t = table().lock().unwrap();
                if let Some(e) = t.get_mut(&id2) {
                    if e.pending == Some(tok) {
                        activate(&id2, e, &m2, wbs_common::now_f64());
                    }
                }
            }).ok();
            (202, e.staged.clone())
        }
        _ => {
            if cancel {
                e.pending = None;
                e.staged["activation"] = null_activation();
            }
            (200, e.staged.clone())
        }
    }
}

/// POST bulk/senders or bulk/receivers: [{id, params}] → [{id, code, error?}].
pub fn bulk(items: &Value, lookup: &dyn Fn(&str) -> Option<(Kind, String)>) -> Result<Value, String> {
    let a = items.as_array().ok_or("an array of {id, params}")?;
    Ok(json!(a.iter().map(|it| {
        let id = it["id"].as_str().unwrap_or("");
        match lookup(id) {
            None => json!({"id": id, "code": 404, "error": "not found", "debug": null}),
            Some((k, src)) => {
                let (code, body) = patch(id, k, &src, &it["params"]);
                if code < 300 { json!({"id": id, "code": code}) } else { json!({"id": id, "code": code, "error": body["error"], "debug": null}) }
            }
        }
    }).collect::<Vec<_>>()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: &str = "11111111-2222-5333-8444-555555555555";

    #[test]
    fn immediate_activation_resolves_auto_and_resets_staged() {
        let (c, r) = patch("t-ws-1", Kind::Ws, S, &json!({"master_enable": true, "transport_params": [{"connection_authorization": "auto"}], "activation": {"mode": "activate_immediate"}}));
        assert_eq!(c, 200);
        assert_eq!(r["activation"]["mode"], "activate_immediate");
        assert_eq!(staged("t-ws-1", Kind::Ws, S)["activation"]["mode"], Value::Null);
        let a = active("t-ws-1", Kind::Ws, S);
        assert_eq!(a["transport_params"][0]["connection_authorization"], false);
        assert!(a["transport_params"][0]["connection_uri"].as_str().unwrap().starts_with("ws://"));
    }

    #[test]
    fn bad_patches_are_400_and_scheduled_is_202_then_423() {
        assert_eq!(patch("t-ws-2", Kind::Ws, S, &json!({"bogus": 1})).0, 400);
        assert_eq!(patch("t-ws-2", Kind::Ws, S, &json!({"transport_params": [{"connection_uri": 5}]})).0, 400);
        assert_eq!(patch("t-ws-2", Kind::Ws, S, &json!({"receiver_id": "nope"})).0, 400);
        assert_eq!(patch("t-ws-2", Kind::Ws, S, &json!({"receiver_id": S})).0, 200);
        assert_eq!(staged("t-ws-2", Kind::Ws, S)["receiver_id"], S);
        let (c, _) = patch("t-rx-2", Kind::Rx, "", &json!({"activation": {"mode": "activate_scheduled_relative", "requested_time": "100:0"}}));
        assert_eq!(c, 202);
        assert_eq!(patch("t-rx-2", Kind::Rx, "", &json!({"master_enable": true})).0, 423);
        assert_eq!(patch("t-rx-2", Kind::Rx, "", &json!({"activation": {"mode": null}})).0, 200);
        assert_eq!(patch("t-rx-2", Kind::Rx, "", &json!({"master_enable": true})).0, 200);
        assert!(staged("t-rx-2", Kind::Rx, "")["transport_file"].is_object());
    }
}
