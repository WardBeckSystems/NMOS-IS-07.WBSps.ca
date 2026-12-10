// Copyright (c) 2016 Tony Kuzub, contributor and maintainer (i@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca).
//! The Tap's parameter registry (wbs_plugin::params) as IS-07 tallies, with no page open: every parameter with a
//! value is one tally at its own path ("faders/3/level"), its label ("FADERS 3 · LEVEL"), its module the group
//! ("FADERS"), typed as IS-07 says: boolean; number (its /type min, max, step in hundredths and its unit); an enum as
//! string/enum/<name> with its values; text as string. Actions (keys with no value) are not tallies.
//! Every change in the registry is a change here within 100 ms; while someone hears the tallies the registry reads
//! its modules at its quick rate.

use serde_json::{json, Value};
use std::time::Duration;
use wbs_plugin::params::{Kind, Param};

/// (event type, /type) of a parameter, None for an action.
pub fn type_of(p: &Param) -> Option<(String, Value)> {
    let h = |v: f64| json!({"value": (v * 100.0).round() as i64, "scale": 100});
    Some(match &p.kind {
        Kind::Bool => ("boolean".into(), json!({"type": "boolean"})),
        Kind::Number { min, max, unit, step } => {
            let mut t = json!({"type": "number", "min": h(*min), "max": h(*max), "step": h(step.max(0.01))});
            if !unit.is_empty() {
                t["unit"] = json!(unit);
            }
            ("number".into(), t)
        }
        Kind::Enum(opts) => {
            let name: String = p.path.split('/').filter(|s| s.parse::<u32>().is_err()).collect::<Vec<_>>().join("-");
            let values: Vec<Value> = opts.iter().map(|o| json!({"value": o, "label": if o.is_empty() { "(none)" } else { o.as_str() }, "description": ""})).collect();
            (format!("string/enum/{name}"), json!({"type": "string", "values": values}))
        }
        Kind::Text => ("string".into(), json!({"type": "string"})),
        Kind::Action => return None,
    })
}

pub fn run() {
    let mut rev = 0;
    let mut known = std::collections::HashSet::new();
    while !wbs_common::is_shutting_down() {
        if crate::listened() {
            wbs_plugin::params::want();
        }
        let (now, changed) = wbs_plugin::params::since(rev);
        for e in changed {
            if e.value.is_null() {
                continue;
            }
            let Some((ty, tj)) = type_of(&e.param) else { continue };
            if known.insert(e.param.path.clone()) {
                crate::typed(&e.param.path, ty, tj);
            }
            crate::set(&e.param.path, &e.param.label, &e.param.module.to_uppercase(), e.value, "tap");
        }
        rev = now;
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_carry_range_and_unit_and_enums_their_values() {
        let n = Param::number("faders", "faders/3/level", "FADERS 3 · LEVEL", -80.0, 0.0, "dB", 0.1);
        let (t, j) = type_of(&n).unwrap();
        assert_eq!(t, "number");
        assert_eq!(j["min"], json!({"value": -8000, "scale": 100}));
        assert_eq!(j["unit"], "dB");
        let e = Param::options("coms", "coms/ifb/2/order/1", "IFB 2 · ORDER 1", &["", "TB1"]);
        let (t, j) = type_of(&e).unwrap();
        assert_eq!(t, "string/enum/coms-ifb-order");
        assert_eq!(j["values"][1]["value"], "TB1");
        assert!(type_of(&Param::action("x", "x/go", "GO")).is_none());
    }

    #[test]
    fn a_number_parameter_is_a_number_tally() {
        let p = Param::number("t", "t7/3/level", "T 3 · LEVEL", -80.0, 0.0, "dB", 0.1);
        let (ty, tj) = type_of(&p).unwrap();
        crate::typed(&p.path, ty, tj);
        assert!(crate::set(&p.path, &p.label, "T", json!(-12.5), "tap"));
        let t = crate::state().lock().unwrap().tallies["t7/3/level"].clone();
        assert_eq!(t.event_type(), "number");
        assert_eq!(t.state()["payload"], json!({"value": -1250, "scale": 100}));
        assert_eq!(t.type_json()["unit"], "dB");
    }
}
