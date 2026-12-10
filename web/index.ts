/*! Copyright (c) 2016 Tony Kuzub, contributor and maintainer (1@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca). */
/**
 * NMOS IS-07, a tab of its own in DISCOVERY (user, 2026-12-09: "this should be it's own repo and a tab under discovery
 * by itself"). Its own modules, the IS-07 (user, 2026-12-09: "these modules are called IS-07", "their own Module with all
 * the nmos IS-07 stuff needed", "not M498"): IS-07 top right, the view's name in green over its events, each event a
 * line (its source, sender, type in its title), the transports at the foot (WS lit while a receiver subscribes, MQTT
 * lit while the broker takes the states):
 *
 *   IS-07     the node: REG / P2P lit as it is on NMOS, WS lit while a receiver subscribes, MQTT lit while the broker
 *             takes the states; how many tallies, how many on
 *   <VIEW>    one module (or more) per view: its tallies that are on now, lit (if it glows it goes)
 *   PIPE      the latest IS-07 state messages, newest on top
 *   WILD      IS-07 senders out there (WebSocket, MQTT) with their state; RX takes one into TALLY IN
 *   TALLY IN  the node's receiver: what it hears, lit while true
 *
 * Polled (GET /api/is07?since=rev) only while it shows. The face itself is never a tally ([data-is07-skip]).
 */

import { shownEvery } from '../../src/modules/visible-loop';
import { mountToolkit } from '../../NMOS-IS-04.WBSps.ca/web/toolkit';

export { startTally } from './tally';

const DAEMON = 'http://localhost:8467';
const POLL_MS = 1000;
const esc = (v: unknown) => String(v ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]!));

interface Tally { path: string; label: string; group: string; value: unknown; type: string; from: string; at: number; rev: number; source_id: string; sender_id: string }

const isOn = (v: unknown) => v === true || (typeof v === 'number' && v !== 0) || (typeof v === 'string' && v !== '');
const shown = (v: unknown) => (typeof v === 'boolean' ? '' : esc(typeof v === 'number' ? +v.toFixed(2) : v));

export class Is07View {
  private tallies = new Map<string, Tally>();
  private rev = 0;
  private d: any = null;
  private key = '';

  constructor(private el: HTMLElement) {}

  build(): this {
    this.el.setAttribute('data-is07-skip', '');
    this.el.addEventListener('click', (e) => this.click(e));
    // its first module at once (the rack makes the tab from it), then the TAP's answer; later only while it shows
    this.draw();
    void this.poll();
    shownEvery(this.el, POLL_MS, () => this.poll());
    return this;
  }

  private async post(body: unknown): Promise<void> {
    await fetch(`${DAEMON}/api/is07`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }).catch(() => {});
    this.poll();
  }

  private click(e: Event): void {
    const b = (e.target as HTMLElement).closest<HTMLElement>('[data-is07-rx]');
    if (!b) return;
    const id = b.dataset.is07Rx!;
    if (!id || this.d?.rx?.sender_id === id) { void this.post({ rx: null }); return; }
    const w = (this.d?.wild ?? []).find((x: any) => x.sender_id === id);
    if (w) void this.post({ rx: { sender_id: w.sender_id, connection_uri: w.connection_uri, source_id: w.source_id, rest: w.rest } });
  }

  private async poll(): Promise<void> {
    let d: any;
    try {
      const r = await fetch(`${DAEMON}/api/is07?since=${this.rev}`);
      if (!r.ok) throw new Error(String(r.status));
      d = await r.json();
    } catch {
      d = null;
    }
    if (d) {
      // the TAP started again: everything from the start
      if (d.rev < this.rev) { this.rev = 0; this.tallies.clear(); return this.poll(); }
      for (const t of d.tallies as Tally[]) this.tallies.set(t.path, t);
      this.rev = d.rev;
    }
    this.d = d;
    this.draw();
  }

  private draw(): void {
    const d = this.d;
    const on = [...this.tallies.values()].filter((t) => isOn(t.value));
    const key = JSON.stringify([d ? [d.node, d.mqtt, d.subscribers, d.rev, d.wild, d.rx, d.events?.[0]?.at] : null, on.length]);
    if (d && key === this.key) return;
    this.key = key;
    // a line of the IS-07's scribble card, its square key lit green while true (if it glows it goes)
    const row = (lit: boolean, name: string, sub = '', extra = '', title = '') =>
      `<div class="dv-row is07-row${lit ? ' dv-live' : ''}"${title ? ` title="${esc(title)}"` : ''}><span class="dv-strip"><span class="dv-name">${esc(name)}</span>${sub ? `<span class="dv-sub">${sub}</span>` : ''}${extra}</span><span class="dv-sq" aria-hidden="true"></span></div>`;
    const n0 = d?.node ?? {}, mq0 = d?.mqtt ?? {};
    // the transports an IS-07 sends on, lit while they carry (if it glows it goes)
    const tx = `<div class="is07-tx"><span class="is07-lamp${n0.live && d?.subscribers > 0 ? ' on' : ''}" title="${esc(`WebSocket ${n0.ws ?? ''}: ${d?.subscribers ?? 0} receiver(s)`)}">WS</span><span class="is07-lamp${mq0.connected ? ' on' : ''}" title="${esc(mq0.connected ? `MQTT ${mq0.broker}: ${mq0.published} published` : 'MQTT: no broker')}">MQTT</span></div>`;
    const mod = (label: string, rows: string[], empty = '', first = '', cards?: string[][]) => {
      const chunks: string[][] = cards ?? [];
      if (!cards) for (let i = 0; i < Math.max(1, rows.length); i += 16) chunks.push(rows.slice(i, i + 16));
      return chunks.map((c, i) => `<div class="dv-m498 is07-m is07-mod"${i ? '' : first}>
        <div class="dv-m498-top"><span>WBS</span><i class="dv-screw"></i><span>IS-07</span></div><div class="wbs-mod-does">${esc(label)}${chunks.length > 1 ? ` ${i + 1}` : ''}</div>
        <div class="dv-m498-body">${c.length ? c.join('') : `<div class="dv-empty">${esc(empty)}</div>`}</div>${cards ? tx : ''}
        <i class="dv-screw dv-screw-bottom"></i>
      </div>`).join('');
    };
    const tab = ' data-rack-break="page" data-rack-group="NMOS IS-07"';
    if (!d) {
      this.el.innerHTML = mod('NODE', [row(false, 'NO TAP', 'the tallies need the Audio Tap')], '', tab);
      this.key = 'none';
      return;
    }
    const n = d.node ?? {}, mq = d.mqtt ?? {};
    const node = [
      row(!!n.mode, n.mode === 'registered' ? 'REG' : n.mode === 'peer-to-peer' ? 'P2P' : 'NODE', esc(n.mode === 'registered' ? n.registry : `:${n.port}`), '', `IS-04 node ${n.node_id} on ${n.url}`),
      row(d.subscribers > 0, 'WS', `${d.subscribers} RX`, '', `${n.ws}: ${d.subscribers} receiver(s) subscribed`),
      row(!!mq.connected, 'MQTT', esc(mq.broker ?? 'no broker'), '', mq.error ?? (mq.connected ? `${mq.published} published` : 'WBS_IS07_MQTT=host:port or _nmos-mqtt._tcp')),
      row(on.length > 0, `${on.length} ON`, `of ${this.tallies.size} tallies`),
    ];
    // the views' tallies that are on now, a module per view
    const groups = new Map<string, Tally[]>();
    for (const t of on) groups.set(t.group || 'TAP', [...(groups.get(t.group || 'TAP') ?? []), t]);
    // the module's name once, a green title over its controls, not on every line (user, 2026-12-09: "a Green Title of
    // the module can replace a lot of the repeating text"): "M470R ASSIGNMENT CHAIR · MASTER 1" → title + MASTER 1;
    // a module running onto the next card has its title again at the top
    const head = (name: string) => `<div class="is07-head" title="${esc(name)}">${esc(name)}</div>`;
    const titled = (ts: Tally[]): string[][] => {
      const cards: string[][] = [];
      let card: string[] = [], last = '';
      const split = (l: string) => { const k = l.indexOf(' · '); return k > 0 ? [l.slice(0, k), l.slice(k + 3)] : ['', l]; };
      let parts = ts.sort((a, b) => a.label.localeCompare(b.label)).map((t) => split(t.label));
      // one control a module (the faders' CH ON): one title for them all, the words they share and that control
      // ("M470F FADER · CH ON"), each line only what is its own (CHAIR, COFFEE …)
      const mods = parts.map(([m]) => m);
      const one = parts.length > 1 && mods.every((m) => m) && new Set(mods).size === mods.length;
      let common = '';
      if (one) {
        const ws = mods.map((m) => m.split(' '));
        let n = 0;
        while (n < ws[0].length - 1 && ws.every((w) => w.length > n + 1 && w[n] === ws[0][n])) n++;
        common = ws[0].slice(0, n).join(' ');
        const same = parts.every(([, c]) => c === parts[0][1]);
        if (common || same) {
          parts = parts.map(([m, c]) => [common + (same ? ` · ${c}` : ''), (common ? m.slice(common.length + 1) : m) + (same ? '' : ` · ${c}`)]);
        }
      }
      for (const [i, t] of ts.entries()) {
        const [mod, ctl] = parts[i];
        const line = row(true, ctl, shown(t.value), '', `${t.label} · ${t.path} · ${t.type} · source ${t.source_id} · sender ${t.sender_id}`);
        // a title never alone at a card's foot
        if (card.length >= 16 || (mod !== last && card.length >= 15)) { cards.push(card); card = []; }
        if (mod && (mod !== last || !card.length)) card.push(head(mod));
        card.push(line);
        last = mod;
      }
      cards.push(card);
      return cards;
    };
    const views = [...groups.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([g, ts]) => mod(g, [], '', '', titled(ts))).join('');
    const pipe = (d.events ?? []).slice(0, 8).map((e: any) =>
      row(isOn(e.value), e.label, `${new Date(e.at * 1000).toLocaleTimeString([], { hour12: false })} ${shown(e.value)}`, '', e.path));
    const wild = (d.wild ?? []).map((w: any) => {
      const mine = d.rx?.sender_id === w.sender_id && d.rx?.active;
      const rx = w.transport === 'websocket' ? `<button type="button" class="dv-key${mine ? ' dv-on' : ''}" data-is07-rx="${esc(w.sender_id)}" aria-pressed="${!!mine}" title="Into TALLY IN">RX</button>` : '';
      return row(isOn(w.value), w.label || w.sender_id, `${esc(w.transport)} ${shown(w.value)}`, rx, `${w.description ?? ''} · ${w.connection_uri ?? w.topic ?? ''} · from ${w.from}`);
    });
    const rx = d.rx ?? {};
    const tin = rx.active ? [
      row(isOn(rx.value), rx.label || (d.wild ?? []).find((w: any) => w.sender_id === rx.sender_id)?.label || 'SOURCE', shown(rx.value)),
      row(!!rx.connected, rx.connected ? 'CONNECTED' : 'WAITING', esc(rx.error ?? `${rx.received} heard`), `<button type="button" class="dv-x" data-is07-rx="" aria-label="Let go">×</button>`, rx.connection_uri),
    ] : [];
    // the NMOS TOOLKIT key under the node's lines (NMOS-IS-04.WBSps.ca/web/toolkit.ts; user, 2026-12-09: "a button an an
    // IS-12 and IS-07 module"), mounted again with each drawing
    this.el.innerHTML = mod('NODE', [...node, '<div class="is07-kit" data-nmos-kit></div>'], '', tab) + views + mod('PIPE', pipe, 'No change yet')
      + mod('WILD', wild, 'No IS-07 senders heard') + mod('TALLY IN', tin, 'RX a WILD sender, or IS-05');
    const kit = this.el.querySelector<HTMLElement>('[data-nmos-kit]');
    if (kit) mountToolkit(kit);
  }
}
