// Copyright (c) 2016 Tony Kuzub, contributor and maintainer (i@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca).
//! SIG: "there is signal... yes" from the TAP itself, the truth (the face's signal lamps sleep while off screen). Every
//! MXL flow is one boolean tally "SIG · <flow>": true the moment any channel peaks over −50 dBFS, false after 1 s
//! under it. Lazy: measured only while someone hears the tallies (a WebSocket subscriber, the MQTT broker, the face).

use serde_json::json;
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// −50 dBFS
pub const ON: f32 = 0.003_162;
const HOLD: Duration = Duration::from_secs(1);
const WINDOW: usize = 2400;

/// Is there signal in these channels?
pub fn present(chans: &[Vec<f32>]) -> bool {
    chans.iter().any(|c| c.iter().any(|s| s.abs() > ON))
}

pub fn run() {
    let mut heard: HashMap<String, Instant> = HashMap::new();
    loop {
        std::thread::sleep(Duration::from_millis(250));
        if wbs_common::is_shutting_down() {
            return;
        }
        if !crate::listened() {
            continue;
        }
        let mxl = wbs_plugin::services::mxl();
        for id in mxl.flow_ids() {
            let Some(info) = mxl.flow_info(&id) else { continue };
            let Some(head) = mxl.write_head(&id) else { continue };
            let n = WINDOW.min(info.buffer_length);
            if n == 0 {
                continue;
            }
            let start = (head + info.buffer_length - n) % info.buffer_length;
            if present(&mxl.read_planar(&id, start, n)) {
                heard.insert(id.clone(), Instant::now());
            }
            let on = heard.get(&id).is_some_and(|t| t.elapsed() < HOLD);
            let label = if info.label.is_empty() { id.clone() } else { info.label.clone() };
            crate::set(&format!("tap/sig/{id}"), &format!("SIG · {label}"), "SIG", json!(on), "tap");
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn minus_fifty_is_the_line() {
        assert!(!super::present(&[vec![0.0, 0.003, -0.003]]));
        assert!(super::present(&[vec![0.0], vec![0.0, -0.004]]));
    }
}
