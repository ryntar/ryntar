// What the page of the dashboard needs of a browser, for its tests: no more than it uses. `tests.js` runs after the page,
// in its block.
'use strict';
const TEXT = 3;
const kept = (s) => s.replace(/-([a-z])/g, (_, c) => c.toUpperCase());
let made = 0;
class Word {
  constructor(t) { this.nodeType = TEXT; this.nodeName = '#text'; this.data = String(t); this.parentNode = null; }
  get textContent() { return this.data; }
  remove() { if (this.parentNode) this.parentNode.childNodes.splice(this.parentNode.childNodes.indexOf(this), 1); this.parentNode = null; }
  replaceWith(o) { const p = this.parentNode, i = p.childNodes.indexOf(this); o.remove?.(); p.childNodes[i] = o; o.parentNode = p; this.parentNode = null; }
}
class Thing extends Word {
  constructor(tag) {
    super('');
    made++;
    Object.assign(this, { nodeType: 1, nodeName: tag.toUpperCase(), childNodes: [], map: new Map(), heard: {}, style: {}, clientWidth: 600, value: '' });
    this.dataset = new Proxy({}, {
      get: (_, k) => this.map.get(DATA(k)),
      set: (_, k, v) => { this.map.set(DATA(k), String(v)); return true; },
    });
    this.classList = { toggle: (c, on) => { const l = new Set((this.className || '').split(' ').filter(Boolean)); if (on ?? !l.has(c)) l.add(c); else l.delete(c); this.className = [...l].join(' '); } };
  }
  get attributes() { return [...this.map].map(([name, value]) => ({ name, value })); }
  setAttribute(k, v) { this.map.set(k, String(v)); if (k === 'value') this.value = String(v); }
  getAttribute(k) { return this.map.get(k) ?? null; }
  hasAttribute(k) { return this.map.has(k); }
  removeAttribute(k) { this.map.delete(k); }
  get className() { return this.map.get('class') || ''; }
  set className(v) { this.map.set('class', v); }
  get hidden() { return this.map.has('hidden'); }
  set hidden(v) { if (v) this.map.set('hidden', ''); else this.map.delete('hidden'); }
  get title() { return this.map.get('title') || ''; }
  set title(v) { this.map.set('title', v); }
  get parentElement() { return this.parentNode; }
  get isConnected() { let e = this; while (e.parentNode) e = e.parentNode; return e === document.body; }
  get textContent() { return this.childNodes.map((c) => c.textContent).join(''); }
  set textContent(t) { this.replaceChildren(t); }
  append(...l) { for (const x of l) { const n = x instanceof Word ? x : new Word(x); n.remove(); n.parentNode = this; this.childNodes.push(n); } }
  replaceChildren(...l) { for (const c of this.childNodes) c.parentNode = null; this.childNodes = []; this.append(...l); }
  addEventListener(k, f) { (this.heard[k] ||= []).push(f); }
  fire(type, more = {}) { for (let e = this; e; e = e.parentNode) for (const f of e.heard[type] || []) f({ type, target: this, currentTarget: e, preventDefault() {}, ...more }); }
  focus() { document.activeElement = this; }
  closest(s) { for (let e = this; e; e = e.parentNode) if (fits(e, s)) return e; return null; }
  *all() { for (const c of this.childNodes) if (c.nodeType !== TEXT) { yield c; yield* c.all(); } }
  querySelectorAll(s) {
    const [last, ...up] = s.split(' ').reverse();
    return [...this.all()].filter((e) => fits(e, last) && up.every((u) => e.parentNode.closest(u)));
  }
  querySelector(s) { return this.querySelectorAll(s)[0] || null; }
  getBoundingClientRect() { return { left: 0, top: 0, width: 600, height: 132 }; }
}
const DATA = (k) => 'data-' + k.replace(/[A-Z]/g, (c) => '-' + c.toLowerCase());
function fits(e, s) {
  const [, tag, rest] = s.match(/^([a-z0-9]*)(.*)$/);
  if (tag && e.nodeName !== tag.toUpperCase()) return false;
  return [...rest.matchAll(/\.([a-z]+)|\[([a-z-]+)(?:="([^"]*)")?\]/g)].every(([, c, a, v]) => (c ? e.className.split(' ').includes(c) : e.hasAttribute(a) && (v === undefined || e.getAttribute(a) === v)));
}
const byId = new Map();
globalThis.document = {
  documentElement: new Thing('html'), body: new Thing('body'), hidden: false, title: '', heard: {},
  createElement: (t) => new Thing(t), createElementNS: (_, t) => new Thing(t),
  getElementById: (id) => byId.get(id), querySelectorAll: () => [],
  addEventListener(k, f) { (this.heard[k] ||= []).push(f); },
};
document.activeElement = document.body;
// (the parts of index.html that have a name; the table is in the part that scrolls)
for (const [, tag, id] of PAGE.matchAll(/<([a-z0-9]+)[^>]*? id="([a-z-]+)"/g)) {
  const e = new Thing(tag);
  byId.set(id, e);
  const box = id === 'table' ? new Thing('div') : document.body;
  if (id === 'table') document.body.append(box);
  box.append(e);
}
globalThis.matchMedia = () => ({ matches: false, addEventListener() {} });
globalThis.localStorage = { getItem: () => null, setItem() {} };
globalThis.ResizeObserver = class { observe() {} };
globalThis.AbortSignal = { timeout() {} };
globalThis.innerWidth = 1200;
globalThis.setTimeout = (f, ms) => { later.push([f, ms]); return later.length; };
globalThis.clearTimeout = (n) => { if (later[n - 1]) later[n - 1] = null; };
const later = [];
Number.prototype.toLocaleString = function (_, o) {
  const d = o?.maximumFractionDigits ?? 3;
  const [a, b = ''] = this.toFixed(d).split('.');
  const end = b.replace(/0+$/, '');
  return a.replace(/\B(?=(\d{3})+$)/g, ',') + (end && '.' + end);
};
Date.prototype.toLocaleTimeString = function (_, o) { return this.toISOString().slice(11, o.second ? 19 : 16); };
// The answers of the server: what the tests put here, or an error.
const answers = { nodes: null, indices: null };
const asked_for = [];
globalThis.fetch = async (url) => {
  asked_for.push(url);
  const [, what] = url.match(/_dashboard\/([a-z]+)/);
  const a = typeof answers[what] === 'function' ? answers[what](url) : answers[what];
  if (typeof a === 'number') return { ok: false, status: a, json: async () => ({ error: { reason: 'refused' } }) };
  return { ok: true, status: 200, json: async () => JSON.parse(JSON.stringify(a)) };
};
let time = Date.UTC(2026, 11, 27, 12, 0, 0);
Date.now = () => time;
