// The tests of the page: run by `dashboard.rs` in an interpreter, after the page and in its block.
const check = (is, what, want) => { const [a, b] = [JSON.stringify(is), JSON.stringify(want)]; if (a !== b) throw new Error(`${what}: ${a}, not ${b}`); };
const sure = (x, what) => { if (!x) throw new Error(what); };
const shows = (id) => $(id).textContent;

// A node with samples every 5 seconds until `now` on a clock that is `ahead` of the browser's.
function aNode(id, { ahead = 0, each = {}, from = 120, more = {} } = {}) {
  const now = time + ahead, h = { at: [] };
  for (const c of COLUMNS) h[c] = [];
  for (let s = from; s >= 0; s -= 5) {
    h.at.push(now - s * 1000 - 1000);
    for (const c of COLUMNS) h[c].push(typeof each[c] === 'function' ? each[c](now - s * 1000 - 1000) : each[c] ?? 0);
  }
  return { id, name: id.toUpperCase(), version: '1.7.0', address: id + ':9200', roles: ['data'], elected: false, up: 5000, now, cores: 4, tasks: [], running: 0, waiting: 0,
    memory: { used: 1e9, all: 8e9 }, disk: { free: 5e9, all: 9e9 }, data: 1e6, storage_ok: true, kv: null, journals_failed: 0, searches: [], searches_cut: false, history: h, ...more };
}
const cluster = (...l) => ({ cluster: 'c', clustered: l.length > 1, joined: true, version: '1.7.0', every: 5000, now: time, status: 'green', nodes: l.map((n, i) => ({ ...n, elected: i === 0 })), away: [] });
const aShard = (o = {}) => ({ docs: 5, bytes: 1000, segments: 1, written: 0, copies: [[0, true, true]], missing: 0, ...o });
function list(indices, o = {}) {
  const of = (h) => { const l = indices.filter((i) => i.health === h); return { count: l.length, names: l.slice(0, 3).map((i) => i.name), why: null }; };
  return { now: time, nodes: ['a', 'b'], copies: [indices.length, 0], count: indices.length, docs: 5, bytes: 1000, unknown: 0, trouble: { red: of('red'), yellow: of('yellow') }, indices, ...o };
}
const anIndex = (name, o = {}, ...shards) => ({ name, health: 'green', closed: false, bytes: 1000, shards: shards.length ? shards : [aShard()], ...o });
function anew() {
  told = data = lost = dataLost = only = at = null;
  cut = false;
  load = [];
  past.clear();
  view = 'indices';
  limit = 50;
  chosen = '';
  range = '15';
  form = 'charts';
  $('find').value = '';
}
async function look(nodes, indices, after = 5) {
  time += after * 1000;
  answers.nodes = typeof nodes === 'function' ? nodes() : nodes;
  answers.indices = typeof indices === 'function' ? indices() : indices;
  await round();
}
const rowsShown = () => $('table').querySelectorAll('tbody tr').map((r) => r.childNodes.map((c) => c.textContent));
const nowOf = (id) => cards.get(id).querySelector('.now').childNodes[0].textContent;

const TESTS = {
  async 'a counter that was not told is not 0'() {
    const silent = () => cluster(aNode('a'), { id: 'b', name: 'B', roles: [], error: 'it is silent' });
    const back = () => cluster(aNode('a'), aNode('b', { more: { searches: [['i', '0', 1e6, 5]] } }));
    await look(silent, () => list([anIndex('i', {}, aShard({ written: null }))]));
    await look(back, () => list([anIndex('i', {}, aShard({ written: 5e6 }))]), 60);
    check([loads().get('i\n0')?.searches ?? 0, loads().get('i\n0').written], 'after a silence', [0, null]);
    // (an index that was made since has begun at 0)
    await look(back, () => list([anIndex('i', {}, aShard({ written: 5e6 })), anIndex('j', {}, aShard({ written: 650 }))]), 5);
    check(loads().get('j\n0').written, 'a new index', 10);
  },

  async 'the samples of nodes whose clocks differ are added up'() {
    const both = () => cluster(aNode('a', { each: { searches: 10 } }), aNode('b', { ahead: 30e3, each: { searches: 10 } }));
    await look(both, list([]));
    check(nowOf('searches'), 'searches now', '20');
    await look(both, list([]));
    check(past.get('b').length, 'no sample twice', past.get('a').length);
  },

  async 'a clock that is set back does not stop the charts'() {
    await look(() => cluster(aNode('a', { each: { searches: 10 } })), list([]));
    asked_for.length = 0;
    await look(() => cluster(aNode('a', { ahead: -600e3, each: { searches: 30 } })), list([]), 10);
    check(asked_for.filter((u) => u.includes('since=0')).length, 'asked for all', 1);
    check(nowOf('searches'), 'searches now', '30');
  },

  async 'only what is shown is made'() {
    const copies = [[0, true, true], [1, false, true]];
    const many = Array.from({ length: 1000 }, (_, n) => anIndex('i' + n, {}, ...Array.from({ length: 10 }, () => aShard({ copies }))));
    await look(() => cluster(aNode('a'), aNode('b')), list(many, { copies: [10000, 10000] }));
    pick('shards');
    made = 0;
    $('find').value = 'i';
    $('find').fire('input');
    sure(made < 3000, `${made} elements for a letter`);
    check(rowsShown().length, 'rows', 50);
    check(nodeCards.get('b').textContent.includes('Shards10,000'), 'the shards of a node', true);
  },

  async 'why an index cannot be read is told'() {
    const l = list([anIndex('bad', { health: 'red' })]);
    l.trouble.red.why = 'its manifest is broken';
    await look(() => ({ ...cluster(aNode('a')), status: 'red' }), l);
    sure(shows('issues').includes('its manifest is broken') && !shows('issues').includes('until a node'), shows('issues'));
    sure(shows('issues').startsWith('Critical: '), 'the weight is told in a word');
  },

  async 'what nobody told is not 0'() {
    const none = { docs: null, bytes: null, segments: null, written: null };
    await look(() => cluster(aNode('a'), aNode('b')), list([anIndex('x', { bytes: 0 }, aShard(none)), anIndex('y', {}, aShard(), aShard(none))], { unknown: 2 }));
    const by = Object.fromEntries(rowsShown().map((r) => [r[0], r.slice(2, 4)]));
    check([by.x, by.y], 'documents and size', [['–', '–'], ['≥ 5', '≥ 1 KB']]);
    sure(shows('summary').includes('at least 5 documents'), shows('summary'));
  },

  async 'the keyboard and the selected text stay where they are'() {
    const l = () => list(Array.from({ length: 400 }, (_, n) => anIndex('i' + String(n).padStart(3, '0'))));
    const c = () => cluster(aNode('a'));
    await look(c, l);
    const cell = $('table').querySelectorAll('tbody th button')[3], word = cell.childNodes[0], fact = nodeCards.get('a').querySelectorAll('dd')[0].childNodes[0];
    $('grow').focus();
    await look(c, l);
    check([document.activeElement === $('grow'), $('grow').hidden], 'the button', [true, false]);
    sure(cell.isConnected && word.parentNode === cell && fact.parentNode, 'the words are the same');
    $('grow').fire('click');
    $('grow').fire('click');
    check([rowsShown().length, $('grow').hidden, document.activeElement === $('table').parentElement], 'all shown', [400, true, true]);
    $('table').querySelector('[data-key="ii007"]').focus();
    $('table').querySelector('[data-key="ii007"]').fire('click');
    check(document.activeElement === $('table').parentElement, 'after a press', true);
  },

  async 'a press on an index shows its shards and no others'() {
    await look(() => cluster(aNode('a')), list([anIndex('a'), anIndex('ab')]));
    $('table').querySelector('[data-key="ia"]').fire('click');
    check([view, rowsShown().map((r) => r[0])], 'shards', ['shards', ['a']]);
    $('find').fire('input');
    check(rowsShown().map((r) => r[0]).sort(), 'after typing', ['a', 'ab']);
  },

  async 'a journal that cannot be written is told'() {
    await look(() => cluster(aNode('a', { more: { journals_failed: 2 }, each: { refused: 1 } })), list([]));
    sure(shows('issues').includes('cannot write the journal of 2 indices') && shows('issues').includes('a disk that takes no writes'), shows('issues'));
  },

  async 'a colour has a reason'() {
    const c = () => ({ ...cluster(aNode('a')), status: 'yellow' });
    await look(c, () => 503);
    sure(shows('issues').includes('Which ones cannot be told'), shows('issues'));
    await look(c, list([anIndex('shut', { health: 'yellow', closed: true })]));
    sure(shows('issues').includes('shut'), shows('issues'));
    check(rowsShown()[0][1], 'state', 'closed, fewer copies');
    await look(c, list([]));
    sure(shows('issues').includes('does not show which'), shows('issues'));
  },

  async 'the charts go on under the pointer'() {
    let n = 20;
    const c = () => cluster(aNode('a', { each: { searches: (t) => (t > time - 30e3 ? n : 20) } }));
    await look(c, list([]));
    const box = cards.get('searches').querySelector('svg');
    box.fire('keydown', { key: 'ArrowLeft' });
    const point = at;
    sure(shows('said').endsWith('20 a second') && box.getAttribute('aria-label').includes(shows('said')), shows('said') + ' | ' + box.getAttribute('aria-label'));
    n = 1000;
    await look(c, list([]), 30);
    check([nowOf('searches'), at === point, $('tip').hidden], 'searches now', ['1,000', true, false]);
    await look(c, list([]), 3600);
    check([at, $('tip').hidden], 'its time is over', [null, true]);
  },

  async 'how many there are comes from the server'() {
    const l = list([anIndex('i', { health: 'red' })], { count: 1500, trouble: { red: { count: 1500, names: ['i', 'j', 'k'], why: null }, yellow: { count: 0, names: [], why: null } } });
    await look(() => cluster(aNode('a'), aNode('b')), l);
    sure(shows('issues').includes('1,500 indices have shards') && shows('issues').includes('and 1,497 more'), shows('issues'));
  },

  async 'a minute in the table has all that was in it'() {
    const c = () => cluster(aNode('a', { from: 600, each: { refused: (t) => (t % 60e3 >= 20e3 && t % 60e3 < 25e3 ? 12 : 0) } }));
    form = 'numbers';
    await look(c, list([]));
    const rows = $('numbers').querySelectorAll('tbody tr').map((r) => r.childNodes[6 + 1].textContent);
    check([rows.length, rows[1], rows[2]], 'refused', [15, '1', '1']);
  },

  async 'an error about the indices is none of the server'() {
    await look(() => cluster(aNode('a')), list([anIndex('i')]));
    await look(() => cluster(aNode('a')), 503);
    check([shows('headline'), shows('live'), rowsShown().length], 'the page', ['Everything is running well', 'Live', 1]);
    sure(shows('notes').startsWith('No new numbers of the indices: refused These are from'), shows('notes'));
    await look(500, 503);
    check(shows('headline'), 'and of the server', 'There are no new numbers');
  },

  async 'the numbers at an axis differ'() {
    const labels = (id) => cards.get(id).querySelectorAll('text').slice(0, 3).map((t) => t.textContent);
    await look(() => cluster(aNode('a', { from: 3600, each: { searches: 0.015, written: 0.45 } })), list([]));
    check(labels('searches'), 'searches', ['0', '0.01', '0.02']);
    check(labels('written'), 'written', ['0', '0.25', '0.5']);
    check(labels('memory').slice(0, 1), 'without numbers', ['0']);
    sure(!cards.get('memory').textContent.includes('1 B'), 'no scale without numbers');
    check([rateAxis(1250, 1250), rateAxis(250000, 125000), millisAxis(1250, 1250), millisAxis(0.005, 0.005)], 'steps', ['1,250', '250K', '1.25 s', '0.005 ms']);
  },

  async 'a name is looked for by the server where the list is cut'() {
    const all = list([anIndex('big')], { count: 1100 });
    answers.find = null;
    const indices = (url) => (url.includes('find=small') ? list([anIndex('small-one')], { count: 1100, find: 'small', found: 1 }) : all);
    await look(() => cluster(aNode('a')), () => indices);
    $('find').value = 'small';
    $('find').fire('input');
    sure(shows('notes').includes('None of those in the list') && shows('notes').includes('1 of 1,100'), shows('notes'));
    await later.filter(Boolean).at(-1)[0]();
    check(rowsShown().map((r) => r[0]), 'found', ['small-one']);
    $('find').value = '';
    $('find').fire('input');
    await later.filter(Boolean).at(-1)[0]();
    check(rowsShown().map((r) => r[0]), 'all again', ['big']);
  },

  async 'versions that differ and a full Redis are shown'() {
    const kv = (o) => ({ kv: { memory: 99, limit: 100, clients: 1, replica: false, journal_failed: false, evicts: false, ...o } });
    await look(() => cluster(aNode('a', { more: kv() }), aNode('b', { more: { version: '1.6.0', ...kv({ evicts: true }) } })), list([]));
    const top = (id) => nodeCards.get(id).querySelector('.top span').textContent;
    sure(top('a').endsWith('1.7.0') && top('b').endsWith('1.6.0'), top('a') + top('b'));
    sure(nodeCards.get('a').textContent.includes('Redis99 B of 100 B') && shows('issues').includes('Node A has no more room for Redis keys') && !shows('issues').includes('Node B'), shows('issues'));
  },

  async 'the sign of a state is told when it changes, not every time'() {
    await look(() => cluster(aNode('a')), list([]));
    const word = $('live').childNodes[0];
    await look(() => cluster(aNode('a')), list([]));
    sure($('live').childNodes[0] === word, 'the same word');
  },
};

globalThis.results = (async () => {
  for (const f of document.heard.DOMContentLoaded) f();
  await null;
  running = false;
  const out = [];
  for (const [name, test] of Object.entries(TESTS)) {
    anew();
    try { await test(); } catch (e) { out.push(`${name}: ${e.message}\n${e.stack}`); }
  }
  return out.join('\n');
})();
