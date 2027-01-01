// The page of /_dashboard (ADR-0047). Names of indices and nodes come from clients: they are put in as text, never as HTML.
'use strict';
{

const root = document.documentElement;
const recall = (k, or) => { try { return localStorage.getItem('ryntar.' + k) || or; } catch { return or; } };
const remember = (k, v) => { try { localStorage.setItem('ryntar.' + k, v); } catch { /* a private window */ } };
const dark = matchMedia('(prefers-color-scheme: dark)');
let theme = recall('theme', 'auto');
const paint = () => { root.dataset.theme = theme === 'auto' ? (dark.matches ? 'dark' : 'light') : theme; };
paint(); // before the first pixel
dark.addEventListener('change', paint);

const $ = (id) => document.getElementById(id);
const SVG = 'http://www.w3.org/2000/svg';
function fill(e, attrs, kids) {
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === false) continue;
    if (k.startsWith('on')) e.addEventListener(k.slice(2), v); else e.setAttribute(k, v === true ? '' : v);
  }
  e.append(...kids.flat().filter((x) => x !== null && x !== undefined && x !== false));
  return e;
}
const el = (tag, attrs, ...kids) => fill(document.createElement(tag), attrs, kids);
const sv = (tag, attrs, ...kids) => fill(document.createElementNS(SVG, tag), attrs, kids);
const icon = (d) => sv('svg', { viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', 'stroke-width': 2.4, 'stroke-linecap': 'round', 'stroke-linejoin': 'round', 'aria-hidden': 'true' }, sv('path', { d }));
const ICONS = {
  green: 'M5 12.5l4.5 4.5L19 7.5', yellow: 'M12 6.5v7M12 17.5v.01', red: 'M7 7l10 10M17 7L7 17',
  alert: 'M12 9v4.5M12 17v.01M10.3 4.2L2.7 17.5A2 2 0 0 0 4.4 20.500h15.200a2 2 0 0 0 1.700-3L13.700 4.200a2 2 0 0 0-3.400 0z',
  light: 'M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8zM12 2.500v1.500M12 20v1.500M2.500 12H4M20 12h1.500M5.300 5.300l1 1M17.700 17.700l1 1M18.700 5.300l-1 1M6.300 17.700l-1 1',
  dark: 'M20 14.500A8.500 8.500 0 0 1 9.500 4a8.500 8.500 0 1 0 10.500 10.500z', auto: 'M3.500 5h17v11h-17zM9 20h6M12 16v4',
};

// ---- numbers

const plain = (x, d = 0) => x.toLocaleString('en', { maximumFractionDigits: d });
function rate(x) {
  if (x === null || x === undefined) return '–';
  if (x > 0 && x < 0.1) return '<0.1';
  if (x >= 1e6) return plain(x / 1e6, 1) + 'M';
  if (x >= 1e5) return plain(x / 1e3) + 'K';
  return plain(x, x < 10 ? 1 : 0);
}
function count(x) {
  if (x === null || x === undefined) return '–';
  for (const [n, s] of [[1e9, 'B'], [1e6, 'M'], [1e4, 'K']]) if (x >= n) return plain(x / (s === 'K' ? 1e3 : n), 1) + s;
  return plain(x);
}
function bytes(x) {
  if (x === null || x === undefined) return '–';
  let i = 0;
  while (x >= 1000 && i < 5) { x /= 1024; i++; }
  return plain(x, x < 10 && i ? 1 : 0) + ' ' + ['B', 'KB', 'MB', 'GB', 'TB', 'PB'][i];
}
const millis = (x) => (x === null || x === undefined ? '–' : x >= 1000 ? plain(x / 1000, 1) + ' s' : plain(x, x < 1 ? 2 : x < 10 ? 1 : 0) + ' ms');
const percent = (x) => (x === null || x === undefined ? '–' : plain(x, x < 10 ? 1 : 0) + '%');
const many = (n, one, more = one + 's') => plain(n) + ' ' + (n === 1 ? one : more);
function lasting(s) {
  for (const [n, u] of [[86400, 'day'], [3600, 'hour'], [60, 'minute']]) if (s >= n) return many(Math.floor(s / n), u);
  return 'under a minute';
}
const clock = (t, s) => new Date(t).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: s ? '2-digit' : undefined });

// ---- what is known

const COLUMNS = ['searches', 'busy', 'p95', 'written', 'refused', 'failed', 'kv', 'cpu', 'memory'];
let told = null; // the last answer of /_dashboard/nodes
let data = null; // the last answer of /_dashboard/indices
const past = new Map(); // node -> its samples of the last hour
let load = []; // the counters of the shards over the last minute
let lost = null; // since when the server does not answer, and why
let asked = 0;

function keep(n) {
  const h = n.history;
  if (!h) return;
  const all = past.get(n.id) || [];
  const last = all.length ? all[all.length - 1].at : 0;
  h.at.forEach((at, i) => {
    if (at <= last) return;
    const s = { at };
    for (const c of COLUMNS) s[c] = h[c][i];
    all.push(s);
  });
  while (all.length && all[0].at < n.now - 3600e3) all.shift();
  past.set(n.id, all);
}

async function get(path) {
  const r = await fetch('_dashboard/' + path, { signal: AbortSignal.timeout(20000), cache: 'no-store' });
  if (r.ok) return r.json();
  if (r.status === 429) throw new Error('The server is refusing requests: its queue is full.');
  if (r.status === 401 || r.status === 403) throw new Error('This page needs a user with the monitor role.');
  throw new Error((await r.json().catch(() => null))?.error?.reason || 'The server answered with status ' + r.status + '.');
}

async function askNodes() {
  const known = told ? told.nodes.filter((n) => !n.error).map((n) => past.get(n.id)?.at(-1)?.at || 0) : [];
  const t = await get('nodes?since=' + (known.length ? Math.min(...known) : 0));
  // a node that has come: all it remembers
  const fresh = told && t.nodes.some((n) => n.history && (!past.has(n.id) || !told.nodes.some((o) => o.id === n.id && !o.error)));
  told = fresh ? await get('nodes?since=0') : t;
  told.nodes.forEach(keep);
}

async function askData() {
  data = await get('indices');
  const at = { t: data.now, written: new Map(), searches: new Map() };
  for (const i of data.indices) i.shards.forEach((s, n) => at.written.set(i.name + '\n' + n, s.written || 0));
  for (const n of told?.nodes || []) for (const [i, s, times, seconds] of n.searches || []) at.searches.set(n.id + '\n' + i + '\n' + s, [times, seconds]);
  if (load.length && load.at(-1).t === at.t) load.pop();
  load.push(at);
  while (load.length > 1 && load[0].t < at.t - 65e3) load.shift();
}

// index\nshard -> what it did a second over the last minute; null: not known yet
function loads() {
  if (load.length < 2) return null;
  const [a, b] = [load[0], load.at(-1)];
  const time = (b.t - a.t) / 1000;
  const out = new Map();
  const of = (k) => out.get(k) || out.set(k, { written: 0, searches: 0, busy: 0 }).get(k);
  // (an index that was not there has begun since)
  // a counter that is less than it was begins anew: its node or index was started again
  const more = (x, y) => (y >= x ? y - x : y);
  for (const [k, w] of b.written) of(k).written = more(a.written.get(k) || 0, w) / time;
  for (const [k, [times, seconds]] of b.searches) {
    const before = a.searches.get(k) || [0, 0];
    const o = of(k.slice(k.indexOf('\n') + 1));
    o.searches += more(before[0], times) / time;
    o.busy += more(before[1], seconds) / time;
  }
  return out;
}

// ---- the charts

const RANGES = { 5: ['5 min', 10], 15: ['15 min', 10], 60: ['1 hour', 30] };
let range = RANGES[recall('range')] ? recall('range') : '15';
let chosen = '';
let form = recall('form', 'charts');
let at = null; // the time under the pointer, in all charts

const mean = (l, f) => l.reduce((s, x) => s + f(x), 0) / l.length;
const CHARTS = [
  { id: 'searches', name: 'Searches', unit: 'a second', show: rate, sum: true, lines: [(l) => mean(l, (s) => s.searches)] },
  { id: 'time', name: 'Search time', unit: '', show: millis, key: ['average', '95% are faster'],
    all: [(s) => { const n = s.reduce((x, l) => x + mean(l, (y) => y.searches), 0); return n ? (s.reduce((x, l) => x + mean(l, (y) => y.busy), 0) / n) * 1000 : null; },
      (s) => { const p = s.flat().map((x) => x.p95).filter((x) => x !== null); return p.length ? Math.max(...p) : null; }] },
  { id: 'written', name: 'Documents written', unit: 'a second', show: rate, sum: true, lines: [(l) => mean(l, (s) => s.written)] },
  { id: 'cpu', name: 'Processor', unit: '', show: percent, most: 100, lines: [(l) => mean(l, (s) => s.cpu)] },
  { id: 'memory', name: 'Memory', unit: '', show: bytes, sum: true, binary: true, lines: [(l) => mean(l, (s) => s.memory)] },
  { id: 'trouble', name: 'Refused or failed requests', unit: 'a second', show: rate, sum: true, lines: [(l) => mean(l, (s) => s.refused + s.failed)] },
  { id: 'kv', wide: true, name: 'Redis commands', unit: 'a second', show: rate, sum: true, when: () => told.nodes.some((n) => n.kv), lines: [(l) => mean(l, (s) => s.kv)] },
];

// the samples of the chosen nodes in steps: [{t, nodes: [samples of a node]}]
function steps() {
  const step = RANGES[range][1] * 1000;
  const ids = [...past.keys()].filter((id) => !chosen || id === chosen);
  const by = new Map();
  let end = 0;
  for (const id of ids) {
    const mine = past.get(id) || [];
    // (the step that is not over is left out)
    if (mine.length) end = Math.max(end, Math.floor(mine.at(-1).at / step) * step);
    for (const s of mine) {
      const t = Math.floor(s.at / step) * step;
      const o = by.get(t) || by.set(t, new Map()).get(t);
      (o.get(id) || o.set(id, []).get(id)).push(s);
    }
  }
  // (a server that has just started has written nothing down yet)
  end ||= Math.floor(told.now / step) * step;
  const out = [];
  for (let t = end - range * 60e3; t < end; t += step) out.push({ t: t + step, nodes: [...(by.get(t)?.values() || [])] });
  return out;
}

const values = (c, st) => (c.all || c.lines.map((f) => (nodes) => nodes.reduce((s, l) => s + f(l), 0) / (c.sum ? 1 : nodes.length)))
  .map((f) => st.map((x) => (x.nodes.length ? f(x.nodes) : null)));

// the end of the axis: round, and two steps to it
function top(most, binary) {
  if (!(most > 0)) return 1;
  const unit = binary ? 1024 ** Math.floor(Math.log(most) / Math.log(1024)) : 1;
  const x = (most * 1.08) / unit;
  const p = 10 ** Math.floor(Math.log10(x));
  return [1, 2, 4, 5, 10].find((m) => m * p >= x) * p * unit;
}

const H = 132, FOOT = 20, SIDE = 46;
function draw(c, card, st) {
  const lines = values(c, st);
  const last = (l) => l.findLast((x) => x !== null) ?? null;
  const now = card.querySelector('.now');
  const [n, unit] = (() => { const t = c.show(last(lines[0])).split(' '); return [t[0], [t[1], c.unit].filter(Boolean).join(' ')]; })();
  now.replaceChildren(n, el('small', {}, unit));
  const box = card.querySelector('svg');
  const W = Math.max(box.clientWidth, 200), w = W - SIDE, h = H - FOOT;
  box.setAttribute('viewBox', `0 0 ${W} ${H}`);
  const most = c.most || top(Math.max(0, ...lines.flat().filter((x) => x !== null)), c.binary);
  const x = (i) => (i / Math.max(st.length - 1, 1)) * w;
  const y = (v) => 6 + (1 - Math.min(v / most, 1)) * (h - 6);
  const kids = [sv('defs', {}, sv('linearGradient', { id: 'fade-' + c.id, x1: 0, x2: 0, y1: 0, y2: 1 }, sv('stop', { class: 'from', offset: 0 }), sv('stop', { class: 'to', offset: 1 })))];
  for (const v of [0, most / 2, most]) {
    kids.push(sv('line', { class: 'grid', x1: 0, x2: w, y1: y(v), y2: y(v) }));
    if (v || most !== 1 || c.most) kids.push(sv('text', { x: w + 8, y: y(v) + 4 }, v ? c.show(v) : '0'));
  }
  kids.push(sv('text', { x: 0, y: H - 3 }, clock(st[0].t)), sv('text', { x: w, y: H - 3, 'text-anchor': 'end' }, clock(st.at(-1).t)));
  lines.forEach((l, k) => {
    const runs = [];
    l.forEach((v, i) => { if (v === null) return; if (i && l[i - 1] !== null) runs.at(-1).push(i); else runs.push([i]); });
    for (const r of runs) {
      const p = r.map((i) => `${x(i).toFixed(1)},${y(l[i]).toFixed(1)}`);
      if (lines.length === 1 && r.length > 1) kids.push(sv('path', { fill: `url(#fade-${c.id})`, d: `M${x(r[0])},${h}L${p.join('L')}L${x(r.at(-1))},${h}Z` }));
      kids.push(r.length > 1 ? sv('path', { class: k ? 'line b' : 'line', d: 'M' + p.join('L') }) : sv('circle', { class: k ? 'dot b' : 'dot', cx: x(r[0]), cy: y(l[r[0]]), r: 3.5 }));
    }
  });
  const i = at === null ? -1 : st.findIndex((s) => s.t === at);
  if (i >= 0) {
    kids.push(sv('line', { class: 'cross', x1: x(i), x2: x(i), y1: 0, y2: h }));
    lines.forEach((l, k) => l[i] !== null && kids.push(sv('circle', { class: k ? 'dot b' : 'dot', cx: x(i), cy: y(l[i]), r: 5 })));
  }
  box.replaceChildren(...kids);
  box.setAttribute('aria-label', `${c.name}: ${now.textContent}. The arrow keys go through the values.`);
  card.lines = lines;
  card.x = (i) => x(i);
  card.i = (px) => Math.max(0, Math.min(st.length - 1, Math.round((px / w) * (st.length - 1))));
}

let shown = []; // the steps on the charts
function point(c, card, i, box) {
  at = shown[i]?.t ?? null;
  charts(shown);
  const tip = $('tip');
  if (at === null) { tip.hidden = true; return; }
  tip.replaceChildren(...card.lines.map((l, k) => el('div', {}, el('strong', {}, c.show(l[i])), ' ', el('span', { class: 'soft' }, c.key ? c.key[k] : c.unit))),
    el('div', { class: 'soft' }, clock(at, true)));
  tip.hidden = false;
  const b = box.getBoundingClientRect(), t = tip.getBoundingClientRect();
  const left = b.left + card.x(i) + 14;
  tip.style.left = Math.max(8, left + t.width > innerWidth - 8 ? left - t.width - 28 : left) + 'px';
  tip.style.top = Math.max(60, b.top - 6) + 'px';
}
const leave = () => { if (at !== null) { at = null; $('tip').hidden = true; charts(shown); } };

const cards = new Map();
function charts(st = steps()) {
  shown = st;
  const want = CHARTS.filter((c) => !c.when || c.when());
  $('charts').hidden = form !== 'charts';
  $('numbers').hidden = form === 'charts';
  if (form !== 'charts') return numbers(want, st);
  for (const c of CHARTS) {
    let card = cards.get(c.id);
    if (!want.includes(c)) { card?.remove(); continue; }
    if (!card) {
      const move = (e) => { const b = e.currentTarget.getBoundingClientRect(); point(c, card, card.i(e.clientX - b.left), e.currentTarget); };
      const keys = (e) => {
        const by = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
        if (e.key === 'Escape') leave();
        if (!by) return;
        e.preventDefault();
        const i = at === null ? shown.length - 1 : shown.findIndex((s) => s.t === at) + by;
        point(c, card, Math.max(0, Math.min(shown.length - 1, i)), e.currentTarget);
      };
      card = el('article', { class: 'card chart' + (c.wide ? ' wide' : '') },
        el('div', { class: 'title' }, el('h3', {}, c.name), c.key && el('p', { class: 'key' }, c.key.map((k) => el('span', {}, k)))), el('p', { class: 'now' }),
        sv('svg', { role: 'img', tabindex: 0, onpointermove: move, onpointerdown: move, onpointerleave: leave, onblur: leave, onkeydown: keys }));
      cards.set(c.id, card);
    }
    if (!card.isConnected) $('charts').append(card);
    draw(c, card, st);
  }
}

function numbers(want, st) {
  const cols = want.flatMap((c) => values(c, st).map((l, k) => [c.name + (c.key ? ', ' + c.key[k] : ''), c.show, l]));
  // (a row a minute)
  const each = Math.max(1, Math.round(60 / RANGES[range][1]));
  const rows = st.map((s, i) => [s, i]).reverse().filter(([, k]) => k % each === each - 1);
  $('numbers').replaceChildren(el('table', {},
    el('thead', {}, el('tr', {}, el('th', { scope: 'col' }, 'Time'), cols.map((c) => el('th', { scope: 'col' }, c[0])))),
    el('tbody', {}, rows.map(([s, i]) => el('tr', {}, el('th', { scope: 'row' }, clock(s.t)), cols.map(([, show, l]) => el('td', {}, show(l[i]))))))));
}

// ---- the nodes

const recent = (n) => (past.get(n.id) || []).at(-1);
const used = (n) => ({
  cpu: recent(n)?.cpu ?? null,
  memory: n.memory?.all ? (n.memory.used / n.memory.all) * 100 : null,
  disk: n.disk?.all ? (1 - n.disk.free / n.disk.all) * 100 : null,
});
const LIMITS = { cpu: [101, 101], memory: [90, 96], disk: [85, 95] };
const level = (what, x) => (x === null ? '' : x >= LIMITS[what][1] ? 'red' : x >= LIMITS[what][0] ? 'yellow' : '');

function ring(card, what, title, x, note) {
  const R = 38, round = 2 * Math.PI * R;
  let r = card.querySelector(`[data-ring="${what}"]`);
  if (!r) {
    r = el('div', { 'data-ring': what }, el('div', { class: 'ring' }, sv('svg', { viewBox: '0 0 84 84', 'aria-hidden': 'true' }, sv('circle', { cx: 42, cy: 42, r: R }), sv('circle', { class: 'fill', cx: 42, cy: 42, r: R, 'stroke-dasharray': round })), el('b')), el('h4', {}, title), el('p'));
    card.querySelector('.rings').append(r);
  }
  const f = r.querySelector('.fill');
  f.setAttribute('class', 'fill ' + level(what, x));
  f.style.strokeDashoffset = round * (1 - Math.min(x || 0, 100) / 100);
  f.style.visibility = x > 0.5 ? '' : 'hidden';
  r.querySelector('b').textContent = x === null ? '–' : Math.round(x) + '%';
  r.querySelector('p').textContent = note;
}

const nodeCards = new Map();
function nodes() {
  const holds = (id) => {
    const at = data ? data.nodes.indexOf(id) : -1;
    return at < 0 ? null : data.indices.reduce((s, i) => s + i.shards.reduce((t, x) => t + x.copies.filter((c) => c[0] === at).length, 0), 0);
  };
  $('nodes').classList.toggle('only', told.nodes.length === 1);
  for (const [id, c] of nodeCards) if (!told.nodes.some((n) => n.id === id)) { c.remove(); nodeCards.delete(id); }
  for (const n of told.nodes) {
    let card = nodeCards.get(n.id);
    if (!card) {
      card = el('article', { class: 'card node' }, el('div', { class: 'top' }, el('h3'), el('span')), el('div', { class: 'rings' }), el('dl', { class: 'facts' }), el('p', { class: 'error' }));
      nodeCards.set(n.id, card);
      $('nodes').append(card);
    }
    card.querySelector('h3').textContent = n.name;
    const roles = n.roles.filter((r) => r !== 'ingest').join(', ') || 'coordinator';
    card.querySelector('.top span').textContent = [n.leaving && 'leaving', told.clustered && (n.elected ? 'elected master' : roles), n.zone].filter(Boolean).join(' · ');
    for (const q of ['.rings', '.facts']) card.querySelector(q).hidden = !!n.error;
    card.querySelector('.error').hidden = !n.error;
    card.querySelector('.error').textContent = n.error ? 'No numbers: ' + n.error : '';
    if (n.error) continue;
    const u = used(n), s = recent(n);
    ring(card, 'cpu', 'Processor', u.cpu, many(n.cores, 'core'));
    ring(card, 'memory', 'Memory', u.memory, `${bytes(n.memory.used)} of ${bytes(n.memory.all)}`);
    ring(card, 'disk', 'Disk', u.disk, n.disk ? `${bytes(n.disk.free)} free` : '');
    const facts = [
      ['Searches', rate(s?.searches) + ' /s'], ['Documents', rate(s?.written) + ' /s'],
      ['Running', plain(Math.max(n.running, 0)) + (n.waiting ? `, ${plain(n.waiting)} waiting` : '')], ['Shards', holds(n.id) === null ? '–' : plain(holds(n.id))],
      ['Data', bytes(n.data)], ['Up', lasting(n.up)],
    ];
    if (n.kv) facts.push(['Redis', bytes(n.kv.memory) + (told.clustered ? (n.kv.replica ? ', replica' : ', primary') : '')], ['Clients', plain(n.kv.clients)]);
    if (n.tasks.length) facts.push(['Tasks', n.tasks.length === 1 ? n.tasks[0].action.split('/').pop() : plain(n.tasks.length)]);
    card.querySelector('.facts').replaceChildren(...facts.map(([k, v]) => el('div', {}, el('dt', {}, k), el('dd', {}, v))));
  }
}

// ---- what is wrong

function issues() {
  const out = [];
  const say = (how, what, why) => out.push([how, what, why]);
  const single = !told.clustered;
  if (!told.joined) {
    say('red', 'This node has not joined its cluster yet', 'It waits until more than half of the masters can be reached. If that lasts, check the addresses in --masters and that all nodes have the same cluster secret.');
    return out;
  }
  if (!single && !told.nodes.some((n) => n.elected)) say('red', 'The cluster has no elected master', 'Searches go on. Indices, settings and the places of shards cannot change until more than half of the masters reach each other.');
  if (data) {
    const bad = data.indices.filter((i) => i.health === 'red'), thin = data.indices.filter((i) => i.health === 'yellow' && !i.closed);
    const names = (l) => l.slice(0, 3).map((i) => i.name).join(', ') + (l.length > 3 ? ` and ${l.length - 3} more` : '');
    if (bad.length) say('red', `${many(bad.length, 'index has', 'indices have')} shards that cannot be read`, names(bad) + '. Searches there fail or miss documents until a node with the data is back.');
    if (thin.length) {
      say('yellow', `${many(thin.length, 'index has', 'indices have')} fewer copies than asked for`, names(thin) + (single
        ? '. Copies need more nodes, and there is one. Nothing is lost; set number_of_replicas to 0 to end this.'
        : '. Nothing is lost, but one more node that fails may take data out of reach.'));
    }
  }
  // (that its shards cannot be read is told above)
  for (const id of told.away) say('yellow', `Node ${id} is away`, 'The cluster knows it, and it does not answer. The other nodes take over its shards.');
  for (const n of told.nodes) {
    const name = single ? 'The server' : `Node ${n.name}`;
    if (n.error) { say('yellow', `${name} tells no numbers`, n.error); continue; }
    const u = used(n);
    if (level('disk', u.disk)) say(level('disk', u.disk), `${name} is running out of disk`, `${bytes(n.disk.free)} of ${bytes(n.disk.all)} are free. When the disk is full, writes are refused.`);
    if (level('memory', u.memory)) say(level('memory', u.memory), `${name} is short of memory`, `${bytes(n.memory.used)} of ${bytes(n.memory.all)} are in use. Writes get slower and heavy searches are refused before it runs out.`);
    if (!n.storage_ok) say('red', `${name} cannot reach the object store`, 'Writes wait or fail until it is there again.');
    if (n.kv?.journal_failed) say('red', `${name} cannot write the journal of its Redis keys`, 'Changes of keys are not safe on the disk. Look at the free space and at the log.');
    const late = (past.get(n.id) || []).filter((s) => s.at > n.now - 300e3);
    const sum = (f) => Math.round(late.reduce((s, x) => s + f(x) * told.every / 1000, 0));
    const refused = sum((s) => s.refused), failed = sum((s) => s.failed);
    if (refused) say('yellow', `${name} refused ${many(refused, 'request')} in the last 5 minutes`, 'It had too much to do or too little memory. Clients may send them again.');
    if (failed) say('yellow', `${many(failed, 'request')} failed on ${single ? 'the server' : 'node ' + n.name} in the last 5 minutes`, 'The log of the server says why.');
  }
  return out;
}

function headline() {
  const list = lost ? [] : issues();
  document.querySelectorAll('main > section:not(.hero)').forEach((s) => { s.hidden = !told.joined; });
  const how = lost || !told.joined || told.status === 'red' || list.some((x) => x[0] === 'red') ? 'red' : list.length || told.status === 'yellow' ? 'yellow' : 'green';
  const mark = $('mark');
  if (mark.dataset.how !== how) {
    mark.dataset.how = how;
    mark.className = 'mark ' + how;
    mark.replaceChildren(icon(ICONS[how]));
  }
  $('headline').textContent = lost ? 'There are no new numbers' : { green: 'Everything is running well', yellow: 'Running, with something to look at', red: 'Something needs you' }[how];
  $('summary').textContent = lost ? `${lost} Everything below is from ${clock(asked, true)}. This page goes on asking.` : [
    told.clustered && told.joined && many(told.nodes.length, 'node'), data && many(data.count, 'index', 'indices'), data && count(data.docs) + (data.docs === 1 ? ' document' : ' documents'), data && bytes(data.bytes),
  ].filter(Boolean).join(' · ');
  const text = JSON.stringify(list);
  if ($('issues').dataset.text !== text) {
    $('issues').dataset.text = text;
    $('issues').replaceChildren(...list.map(([h, what, why]) => el('li', { class: h }, icon(ICONS.alert), el('div', {}, el('strong', {}, what), el('p', {}, why)))));
  }
  $('cluster').textContent = `${told.cluster} · ${told.version}`;
  document.title = (how === 'green' ? '' : '● ') + told.cluster + ' · ryntar';
}

// ---- indices and shards

let view = recall('view') === 'shards' ? 'shards' : 'indices';
let sort = { indices: ['bytes', -1], shards: ['searches', -1] };
let limit = 50;
const WORDS = { green: 'whole', yellow: 'fewer copies', red: 'cannot be read' };

const meter = (x, most) => { const i = el('i'); i.style.width = (most > 0 && x ? Math.max(4, (x / most) * 100) : 0) + '%'; return el('span', { class: 'meter', 'aria-hidden': 'true' }, i); };
const VIEWS = {
  indices: [
    ['name', 'Index', (r) => el('button', { type: 'button', 'data-key': 'i' + r.name, title: 'Show the shards of ' + r.name, onclick: () => { $('find').value = r.name; pick('shards'); } }, r.name)],
    ['trouble', 'State', (r) => el('span', { class: 'state ' + r.health }, r.closed ? 'closed' : WORDS[r.health]), 'left'],
    ['docs', 'Documents', (r) => count(r.docs)], ['bytes', 'Size', (r) => bytes(r.bytes)], ['shards', 'Shards', (r) => plain(r.shards)],
    ['searches', 'Searches /s', (r, m) => [rate(r.searches), meter(r.searches, m.searches)]], ['time', 'Search time', (r) => millis(r.time)],
    ['written', 'Written /s', (r, m) => [rate(r.written), meter(r.written, m.written)]],
  ],
  shards: [
    ['name', 'Index', (r) => r.name], ['shard', 'Shard', (r) => plain(r.shard)],
    ['searches', 'Searches /s', (r, m) => [rate(r.searches), meter(r.searches, m.searches)]], ['time', 'Search time', (r) => millis(r.time)],
    ['written', 'Written /s', (r, m) => [rate(r.written), meter(r.written, m.written)]],
    ['docs', 'Documents', (r) => count(r.docs)], ['bytes', 'Size', (r) => bytes(r.bytes)], ['segments', 'Segments', (r) => count(r.segments)],
    ['place', 'Copies', (r) => r.where, 'left'],
  ],
};

function rows() {
  const l = loads();
  const none = { searches: null, written: null, busy: 0 };
  const idle = { searches: 0, written: 0, busy: 0 };
  const time = (o) => (o.searches ? (o.busy / o.searches) * 1000 : null);
  const what = $('find').value.trim().toLowerCase();
  const names = data.nodes.map((id) => told.nodes.find((n) => n.id === id)?.name || id);
  const list = data.indices.filter((i) => i.name.toLowerCase().includes(what));
  const of = (i, n) => (l ? l.get(i.name + '\n' + n) || idle : none);
  if (view === 'indices') {
    return list.map((i) => {
      const o = i.shards.map((_, n) => of(i, n)).reduce((a, b) => ({ searches: l ? a.searches + b.searches : null, written: l ? a.written + b.written : null, busy: a.busy + b.busy }), l ? idle : none);
      const sum = (f) => i.shards.reduce((s, x) => s + (x[f] || 0), 0);
      // (each search goes to all shards: how many there were is what the busiest one had)
      const most = l ? Math.max(0, ...i.shards.map((_, n) => of(i, n).searches)) : null;
      return { key: i.name, name: i.name, health: i.health, closed: i.closed, trouble: ['green', 'yellow', 'red'].indexOf(i.health), docs: sum('docs'), bytes: i.bytes, shards: i.shards.length, searches: most, time: time(o), written: o.written };
    });
  }
  return list.flatMap((i) => i.shards.map((s, n) => {
    const o = of(i, n);
    const where = s.copies.map(([at, main, started]) => el('span', { class: 'chip' + (main ? ' main' : '') + (started ? '' : ' off'), title: (main ? 'primary' : 'replica') + (started ? '' : ', starting') }, (names[at] ?? '?') + (started ? '' : ' …')));
    if (!s.copies.some((c) => c[1])) where.unshift(el('span', { class: 'chip off' }, 'no primary'));
    if (s.missing) where.push(el('span', { class: 'chip off' }, `${plain(s.missing)} missing`));
    return { key: i.name + '\n' + n, name: i.name, shard: n, searches: o.searches, time: time(o), written: o.written, docs: s.docs, bytes: s.bytes, segments: s.segments, place: s.copies.length, where };
  }));
}

function table() {
  if (!data) return;
  const cols = VIEWS[view], [by, way] = sort[view];
  const all = rows();
  all.sort((a, b) => {
    const [x, y] = [a[by], b[by]];
    const c = typeof x === 'string' ? x.localeCompare(y) : (x ?? -1) - (y ?? -1);
    return c * way || a.name.localeCompare(b.name) || (a.shard || 0) - (b.shard || 0);
  });
  const most = Object.fromEntries(['searches', 'written'].map((k) => [k, all.reduce((m, r) => Math.max(m, r[k] || 0), 0)]));
  const had = document.activeElement?.dataset?.key;
  const order = (id) => { sort[view] = [id, by === id ? -way : id === 'name' ? 1 : -1]; table(); };
  $('table').replaceChildren(
    el('thead', {}, el('tr', {}, cols.map(([id, name, , c]) => el('th', { scope: 'col', class: c, 'aria-sort': id === by && (way > 0 ? 'ascending' : 'descending') }, el('button', { type: 'button', 'data-key': 'h' + id, onclick: () => order(id) }, name + (id === by ? (way > 0 ? ' ↑' : ' ↓') : '')))))),
    el('tbody', {}, all.slice(0, limit).map((r) => el('tr', {}, cols.map(([, , f, c], k) => el(k ? 'td' : 'th', { scope: k ? undefined : 'row', class: c, title: k ? undefined : r.name }, f(r, most)))))));
  if (had) [...$('table').querySelectorAll('[data-key]')].find((b) => b.dataset.key === had)?.focus({ preventScroll: true });
  const notes = [];
  if (!data.count) notes.push('There are no indices yet.');
  else if (!all.length) notes.push('No index has this in its name.');
  else notes.push('Searches and writes are averages over the last minute.');
  if (data.indices.length < data.count) notes.push(`The list has the ${plain(data.indices.length)} largest of ${plain(data.count)} indices.`);
  $('more').replaceChildren(notes.join(' ') + ' ', all.length > limit ? el('button', { type: 'button', onclick: () => { limit += 200; table(); } }, `Show more (${plain(all.length - limit)})`) : '');
}

// ---- controls

function segments(id, options, now, choose) {
  const box = $(id);
  const set = (v) => box.querySelectorAll('button').forEach((b) => b.setAttribute('aria-pressed', b.value === v));
  box.replaceChildren(...options.map(([v, name, d]) => el('button', { type: 'button', value: v, title: d && name, 'aria-label': d && name, onclick: () => { set(v); choose(v); } }, d ? icon(d) : name)));
  set(now);
  return set;
}
let showView;
function pick(v) { view = v; limit = 50; remember('view', v); showView(v); table(); }

function chooser() {
  const s = $('node');
  s.hidden = told.nodes.length < 2;
  const want = [['', 'All nodes'], ...told.nodes.map((n) => [n.id, n.name])];
  if (chosen && !want.some((w) => w[0] === chosen)) chosen = '';
  const text = JSON.stringify(want);
  if (s.dataset.text === text) return;
  s.dataset.text = text;
  s.replaceChildren(...want.map(([v, n]) => el('option', { value: v }, n)));
  s.value = chosen;
}

function status() {
  const l = $('live');
  l.className = 'live' + (lost ? ' lost' : document.hidden || !told ? ' still' : '');
  l.textContent = lost ? (told ? 'No answer since ' + clock(asked, true) : 'No answer') : !told ? 'Connecting' : document.hidden ? 'Paused' : 'Live';
  l.title = lost || '';
  $('main').classList.toggle('stale', !!lost);
  $('main').hidden = !told;
  $('wait').hidden = !!told;
  if (!told && lost) $('waiting').textContent = lost;
}

function render() {
  if (told) { headline(); if (told.joined) { chooser(); nodes(); if (at === null) charts(); table(); } }
  status();
}

let timer = 0, running = false;
async function round() {
  if (running || document.hidden) return;
  running = true;
  clearTimeout(timer);
  try {
    await askNodes();
    lost = null;
    asked = Date.now();
    render();
    // (it waits for the nodes that have the shards, and what is above does not wait for it)
    if (told.joined) await askData();
  } catch (e) {
    lost = e.name === 'TimeoutError' ? 'The server does not answer.' : e instanceof TypeError ? 'The server cannot be reached.' : e.message;
  }
  running = false;
  // (the second look comes soon: the load of the shards is the difference of two)
  timer = setTimeout(round, load.length < 2 && !lost ? 2000 : 5000);
  render();
}

document.addEventListener('DOMContentLoaded', () => {
  segments('theme', [['auto', 'As the system', ICONS.auto], ['light', 'Light', ICONS.light], ['dark', 'Dark', ICONS.dark]], theme, (v) => { theme = v; remember('theme', v); paint(); });
  segments('range', Object.entries(RANGES).map(([k, v]) => [k, v[0]]), range, (v) => { range = v; remember('range', v); at = null; if (told) charts(); });
  segments('form', [['charts', 'Charts'], ['numbers', 'Numbers']], form, (v) => { form = v; remember('form', v); if (told) charts(); });
  showView = segments('view', [['indices', 'Indices'], ['shards', 'Shards']], view, pick);
  $('node').addEventListener('change', (e) => { chosen = e.target.value; charts(); });
  $('find').addEventListener('input', () => { limit = 50; table(); });
  new ResizeObserver(() => { if (told?.joined && at === null) charts(); }).observe($('charts'));
  document.addEventListener('visibilitychange', () => { status(); round(); });
  round();
});
}
