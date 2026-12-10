# NMOS-IS-07.WBSps.ca

NMOS IS-07: every channel-on lamp, lit lamp and selection key of the Ward-Beck console as an
[AMWA IS-07](https://specs.amwa.tv/is-07/) tally event. The mic is on: `true`. There is signal: `true`.

| What lights | Its tally |
|---|---|
| a lamp on the face (`data-…-lamp`, `…-led`, lit / on / active / live) | true while lit |
| a latching key (`aria-pressed`, a switch) | true while pressed |
| a selection key (a button that lights when picked) | true while picked |
| **SIG** on every MXL flow, from the TAP itself | true while any channel peaks over −50 dBFS (1 s hold) |
| **every parameter** of the Tap's registry (`/api/params`, from the TAP itself, no page needed) | its value, typed: `faders/3/level` a `number` (/type: min, max, step in hundredths, unit `dB`), a bool `boolean`, an enum `string/enum/<name>` with its values, text `string` |

Each tally is one IS-07 event source, flow and sender on this module's own NMOS node:

| :9013 (`WBS_IS07_PORT`) | |
|---|---|
| `/x-nmos/node/v1.3/` | IS-04: sources and flows `urn:x-nmos:format:data`, `application/json`, `event_type`; senders `urn:x-nmos:transport:websocket` (and `:mqtt` with a broker); receiver TALLY IN |
X
| `/x-nmos/events/v1.0/sources/{id}/type`, `/state` | IS-07 Events API |
| `ws://…:9013/x-nmos/events/v1.0/ws` | IS-07 WebSocket: `subscription`, `state`, `health` (closed after 12 s without), `shutdown` |
| MQTT | `WBS_IS07_MQTT=host:port` or `_nmos-mqtt._tcp`: state retained on `x-nmos/events/1.0/{source_id}/{event_type}`, `connection_status` with a Last Will |

Registered with an NMOS registry when one is heard (`_nmos-register._tcp`), else advertised peer to peer
(`_nmos-node._tcp`). WILD lists the IS-07 senders out there with their state; RX takes one into TALLY IN.
AMWA nmos-testing (in a network namespace of its own, so no other node on the LAN answers its registry): IS-04-01 47 pass, IS-05-01 57 pass, IS-07-01 17 pass, none failing.
Under `WBS_DRY_RUN` no node is served (`WBS_IS07_LIVE=1` serves it anyway).

| The TAP's API (:8467) | |
|---|---|
| `GET /api/is07[?since=rev]` | `{node, mqtt, rev, count, subscribers, tallies, events, wild, rx}` |
| `POST /api/is07` | `{lamps: {path: {label, group, value}}}` from the face; `{rx: {sender_id, connection_uri, source_id, rest} \| null}` |

| Folder | |
|---|---|
| `rust/` | the Tap plugin (crate `wbs-is07`), mounted in the Ward-Beck Audio Tap as `modules/NMOS-IS-07.WBSps.ca` |
| `web/` | `tally.ts` (every lamp and key reported) and the NMOS IS-07 tab of DISCOVERY (`index.ts`, `is07.css`), mounted in the XTM as `NMOS-IS-07.WBSps.ca/` |

© 2016 Tony Kuzub. Ward-Beck Systems is a trademark. Licensed under the Apache License 2.0; maintainer: 1@like.audio
