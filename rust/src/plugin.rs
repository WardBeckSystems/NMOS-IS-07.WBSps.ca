// Copyright (c) 2016 Tony Kuzub, contributor and maintainer (i@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca).
//! IS-07 plugs in /api/is07: GET what the face draws (?since=rev: only the tallies changed after it), POST the lamps
//! and keys from the face ({lamps}) or a TALLY IN pick ({rx}).

use serde_json::json;
use wbs_plugin::reply::{loads_obj, qs_int};
use wbs_plugin::{json_reply, Plugin, RouteResult};

struct Is07;

impl Plugin for Is07 {
    wbs_plugin::endpoints!();
    fn name(&self) -> &'static str {
        "is07"
    }
    fn devices(&self) -> Vec<wbs_plugin::Device> {
        crate::devices()
    }
    fn start(&self) {
        crate::start();
    }
    /// The pages' lamps are a report, not a change: kept out of the host's log (a TALLY IN pick, "rx", is logged).
    fn quiet_post(&self, path: &str, body: &str) -> bool {
        path == "/api/is07" && !body.contains("\"rx\"")
    }
    fn get(&self, path: &str, query: &str) -> Option<RouteResult> {
        (path == "/api/is07").then(|| {
            let since = qs_int(query, "since", 0)?.max(0) as u64;
            Ok(json_reply(&crate::status(since)))
        })
    }
    fn post(&self, path: &str, body: &str) -> Option<RouteResult> {
        (path == "/api/is07").then(|| {
            let d = loads_obj(body)?;
            let mut out = json!({});
            if let Some(l) = d.get("lamps").and_then(|l| l.as_object()) {
                out["changed"] = json!(crate::lamps(l));
            }
            if let Some(r) = d.get("rx") {
                out["rx"] = crate::rx::pick(r).unwrap_or_else(|e| json!({"error": e}));
            }
            out["rev"] = json!(crate::state().lock().unwrap().rev);
            // when this TAP started: a page that sees it change sends all its lamps again
            out["boot"] = json!(crate::boot());
            Ok(json_reply(&out))
        })
    }
}

/// Plug IS-07 into the host.
pub fn plug() {
    wbs_plugin::register(&Is07);
}
