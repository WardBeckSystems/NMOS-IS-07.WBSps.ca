/*! Copyright (c) 2016 Tony Kuzub, contributor and maintainer (1@like.audio). Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0). Ward-Beck Systems is a trademark (Ward-Beck.com - Ward-Beck.ca). */
/**
 * Every lamp and latching key of the console as an IS-07 tally (user, 2026-12-09: "all channel on lights on light and
 * truth selection switches to become IS-07 tally events. The mic is on yes. there is signal... yes").
 *
 * What counts, anywhere in a view (an element under a `…Stage`), never in Settings or the IS-07 face itself
 * ([data-is07-skip]):
 *   a LAMP   an element with a data-…-lamp / data-…-led attribute, or a class …lamp / …led / …led-dot: true while
 *            it is lit (lit, lit-green, on, active, live, dv-on, dm-lit)
 *   a KEY    a button[aria-pressed], or [role=switch|checkbox][aria-checked]: true while pressed / checked
 *   a PICK   any other button the first time it lights (a selection switch: on, active, lit, selected): true while
 *            it stays lit
 *
 * Each becomes one tally in the TAP (this repo's rust/, /api/is07) with a path from its view, its module and its own
 * name ("faders/FADER 3/ON"), and the TAP sends every change as an IS-07 state message (WebSocket, MQTT). Only changes
 * go: one MutationObserver, batched every 100 ms; everything once when the TAP comes.
 */

const DAEMON = 'http://localhost:8467';
const LIT = ['lit', 'lit-green', 'on', 'active', 'live', 'dv-on', 'dm-lit', 'selected', 'is-on'];
const LAMP_CLASS = /(^|[-_])(lamp|led|led-dot)$/;
const LAMP_ATTR = /^data-[a-z0-9-]*-(lamp|led)$|^data-ir-lamp$/;
const KEY_SEL = 'button[aria-pressed], [role="switch"][aria-checked], [role="checkbox"][aria-checked]';
/** what may be a lamp or a key, for a new subtree */
const CANDIDATES = `${KEY_SEL}, [data-ir-lamp], [class*="lamp"], [class*="led"], [data-tcr-lamp], [data-sk-lamp]`;
const OUT = '#settingsStage, [data-is07-skip]';

type Kind = 'lamp' | 'key' | 'pick';
interface Seen { path: string; label: string; group: string; value: boolean }

const seen = new WeakMap<Element, Seen>();
/** the pick buttons met lit once (they stay tallies) */
const picks = new WeakSet<Element>();
const dirty = new Set<Element>();
let batch: Record<string, { label: string; group: string; value: boolean }> = {};
let online = false;
/** when the TAP we report to started: another start means it holds none of our tallies */
let boot = 0;
let timer = 0;

const classLit = (el: Element) => LIT.some((c) => el.classList.contains(c));

function kind(el: Element): Kind | null {
  if (el.matches(KEY_SEL)) return 'key';
  if ([...el.classList].some((c) => LAMP_CLASS.test(c)) || el.getAttributeNames().some((n) => LAMP_ATTR.test(n))) return 'lamp';
  if (el.tagName === 'BUTTON' && (picks.has(el) || classLit(el))) return 'pick';
  return null;
}

function lit(el: Element, k: Kind): boolean {
  if (k === 'key') return el.getAttribute('aria-pressed') === 'true' || el.getAttribute('aria-checked') === 'true';
  return classLit(el);
}

const clean = (t: string | null | undefined) => (t ?? '').replace(/\s+/g, ' ').trim().slice(0, 40);

/** the view an element is on ("faders"), or null: not in a view */
function stageOf(el: Element): string | null {
  const s = el.closest('[id$="Stage"]');
  return s ? s.id.replace(/Stage$/, '') : null;
}

/** its module: the nearest labelled module, and which one of that name */
function moduleOf(el: Element, stage: Element): [string, Element] {
  const m = el.closest('.wbs-mod, .dv-m498, section, [aria-label]:not(button):not([role="switch"])');
  if (!m || !stage.contains(m) || m === stage) return ['', stage];
  const top = m.querySelector(':scope > .wbs-mod-top span:last-child, :scope > .dv-m498-top span:last-child');
  const name = short(m.getAttribute('aria-label')) || clean(top?.textContent) || clean(m.className.split(' ')[0]);
  const same = [...stage.querySelectorAll(m.tagName)].filter((x) => x.getAttribute('aria-label') === m.getAttribute('aria-label') && x.className === m.className);
  const i = same.indexOf(m);
  return [same.length > 1 ? `${name} ${i + 1}` : name, m];
}

const names = new WeakMap<Element, string>();
/** its own name: its label, its lamp name, its words, its title */
function nameOf(el: Element): string {
  let n = names.get(el);
  if (n === undefined) names.set(el, (n = nameRaw(el)));
  return n;
}
function nameRaw(el: Element): string {
  // short first (less is more): the words on the key, its lamp's name, then its label cut short
  const words = clean(el.textContent);
  if (words && words.length <= 14) return words.toUpperCase();
  const attr = el.getAttributeNames().find((n) => LAMP_ATTR.test(n));
  if (attr) return clean(el.getAttribute(attr) || attr.replace(/^data-|-(lamp|led)$/g, '')).toUpperCase();
  return (short(el.getAttribute('aria-label')) || short(el.getAttribute('title')) || words.slice(0, 14) || clean((el as HTMLElement).dataset?.key) || el.tagName.toLowerCase()).toUpperCase();
}

/** a label cut at its explanation (":", "(", " - ") and to 24 characters */
const short = (t: string | null | undefined) => clean((t ?? '').split(/[:(]| - | — /)[0]).slice(0, 24).trim();

function describe(el: Element): Seen | null {
  if (el.closest(OUT)) return null;
  const stageId = stageOf(el);
  if (!stageId) return null;
  const stage = el.closest('[id$="Stage"]')!;
  const [mod, root] = moduleOf(el, stage);
  const name = nameOf(el);
  // which one of that name in its module (two ON keys: ON, ON 2)
  const twins = [...root.querySelectorAll(CANDIDATES)].filter((x) => x === el || nameOf(x) === name);
  const n = twins.indexOf(el);
  const nm = n > 0 ? `${name} ${n + 1}` : name;
  const group = stageId.toUpperCase();
  return { path: `${stageId}/${mod || '-'}/${nm}`, label: mod ? `${mod.toUpperCase()} · ${nm}` : `${group} · ${nm}`, group, value: false };
}

function check(el: Element): void {
  const k = kind(el);
  if (!k) return;
  const v = lit(el, k);
  if (k === 'pick' && v) picks.add(el);
  let s = seen.get(el);
  if (!s) {
    const d = describe(el);
    if (!d) return;
    s = { ...d, value: !v };
    seen.set(el, s);
  }
  if (s.value === v) return;
  s.value = v;
  batch[s.path] = { label: s.label, group: s.group, value: v };
}

/** a POST out: the next waits for it (user, 2026-12-09, a HAR: fourteen at once held the page's connections to the TAP) */
let sending = false;

function flush(): void {
  timer = 0;
  dirty.forEach(check);
  dirty.clear();
  if (!online || sending) return;
  // a thousand at a time, one after another; the rest stays in the batch for the next
  const keys = Object.keys(batch).slice(0, 1000);
  if (!keys.length) return;
  const lamps = Object.fromEntries(keys.map((k) => [k, batch[k]]));
  keys.forEach((k) => delete batch[k]);
  sending = true;
  void fetch(`${DAEMON}/api/is07`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ lamps }) })
    .then((r) => r.json()).then(heard).catch(() => { online = false; })
    .finally(() => { sending = false; if (Object.keys(batch).length) later(); });
}

/** a reply from the TAP: started again since we last heard? everything once more */
function heard(d: { boot?: number }): void {
  const b = d?.boot ?? 0;
  const restarted = !!boot && b !== boot;
  boot = b;
  if (restarted) everything();
}

const later = () => { if (!timer) timer = window.setTimeout(flush, 100); };

/** everything there is, once (the TAP just came) */
function everything(): void {
  document.querySelectorAll(CANDIDATES).forEach((el) => {
    const s = seen.get(el);
    if (s) batch[s.path] = { label: s.label, group: s.group, value: s.value };
    else dirty.add(el);
  });
  // the pick buttons lit now
  LIT.forEach((c) => document.querySelectorAll(`button.${c}`).forEach((el) => dirty.add(el)));
  later();
}

/** Start reporting: lamps and keys as they change, everything when the TAP comes (looked for every 5 s). */
export function startTally(): void {
  new MutationObserver((recs) => {
    for (const r of recs) {
      if (r.type === 'attributes') dirty.add(r.target as Element);
      else r.addedNodes.forEach((n) => {
        if (!(n instanceof Element)) return;
        if (n.matches(CANDIDATES)) dirty.add(n);
        n.querySelectorAll(CANDIDATES).forEach((x) => dirty.add(x));
      });
    }
    later();
  }).observe(document.body, { subtree: true, childList: true, attributes: true, attributeFilter: ['class', 'aria-pressed', 'aria-checked'] });
  const look = () => {
    if (online) {
      // still there, and still the same TAP? (a restart between two changes would leave it without our tallies)
      void fetch(`${DAEMON}/api/is07`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' })
        .then((r) => r.json()).then(heard).catch(() => { online = false; });
      return;
    }
    // a POST: a GET would join the page's lazy flow and keep the TAP's SIG awake
    void fetch(`${DAEMON}/api/is07`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' }).then((r) => {
      if (!r.ok) return;
      online = true;
      void r.json().then((d) => { boot = d?.boot ?? 0; }).catch(() => {});
      everything();
    }).catch(() => {});
  };
  window.setTimeout(look, 1500);
  window.setInterval(look, 15000);
}
