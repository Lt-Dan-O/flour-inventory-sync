/**
 * Offline test: which orders does the sync deduct from Square?
 * Runs the real server against a fake BigCommerce and Square. Nothing leaves this computer.
 * Usage: node test-unpaid-orders.js [server file]     (default server.js)
 */
const { spawn } = require('child_process');
const http = require('http');
const path = require('path');

if (process.env.FAKE_STORE) {
  // ── Inside the server process: fake network, clock 60x faster ──
  const Module = require('module');
  const t0 = Date.now(), realNow = Date.now.bind(Date), realInterval = setInterval;
  Date.now = () => t0 + (realNow() - t0) * 60;
  global.setInterval = (f, ms, ...a) => realInterval(f, Math.max(ms / 60, 20), ...a);
  const fake = async (url, opt = {}) => {
    const r = await new Promise((ok, no) => {
      const q = http.request(process.env.FAKE_STORE, { method: 'POST' }, res => {
        let b = ''; res.on('data', d => b += d); res.on('end', () => ok({ code: res.statusCode, b }));
      });
      q.on('error', no); q.end(JSON.stringify({ url: String(url), method: opt.method || 'GET', body: opt.body }));
    });
    return { ok: r.code < 400 && r.code !== 204, status: r.code, headers: { get: () => null },
             text: async () => r.b, json: async () => JSON.parse(r.b) };
  };
  const load = Module._load;
  Module._load = function (n, ...a) {
    if (n === 'node-fetch') return fake;
    if (n === 'nodemailer') return { createTransport: () => ({ sendMail: async () => { throw new Error('no mail in tests'); } }) };
    return load.call(this, n, ...a);
  };
  global.fetch = fake;
} else {
  main().then(bad => process.exit(bad ? 1 : 0));
}

const sleep = ms => new Promise(r => setTimeout(r, ms));
const recent = () => new Date(Date.now() - 3600e3).toUTCString();

/** steps: the order's [status_id, payment_status] on each successive read; the last one repeats. */
async function run(file, port, { steps, items, notices = 1, listed = false, failFirst = 0, wait = 2500, reconcile = false, created }) {
  const sent = []; let reads = 0, fails = failFirst, log = '';
  const at = () => steps[Math.min(reads, steps.length - 1)];
  const order = s => ({ id: 1, status_id: s[0], status: 'S' + s[0], payment_status: s[1], is_deleted: !!s[2], date_created: created || recent() });
  const store = http.createServer((req, res) => {
    let b = ''; req.on('data', d => b += d); req.on('end', () => {
      const { url, method, body } = JSON.parse(b); let code = 200, out = { data: [], meta: { pagination: { links: {} } } };
      if (url.includes('squareup.com') && url.includes('batch-create')) {
        const j = JSON.parse(body);
        for (const c of j.changes) if (c.adjustment) sent.push([c.adjustment.catalog_object_id, Number(c.adjustment.quantity), j.idempotency_key]);
        out = {};
      } else if (url.includes('squareup.com')) out = { counts: [] };
      else if (/\/v2\/orders\/1\/products/.test(url)) out = items;
      else if (/\/v2\/orders\/1$/.test(url)) { if (fails > 0) { fails--; code = 500; } else { out = order(at()); reads++; } }
      else if (url.includes('/v2/orders?')) {
        const st = /[?&]status_id=(\d+)/.exec(url), now = at();
        const show = listed && /page=1\b/.test(url) && (!st || Number(st[1]) === now[0]);
        if (show) out = [order(now)]; else code = 204;
      }
      res.writeHead(code); res.end(code === 204 ? '' : JSON.stringify(out));
    });
  }).listen(0, '127.0.0.1');
  await new Promise(r => store.once('listening', r));
  const child = spawn(process.execPath, ['-r', __filename, path.join(__dirname, file)], {
    env: { PATH: process.env.PATH, PORT: String(port), BC_ACCESS_TOKEN: 'fake', SQ_ACCESS_TOKEN: 'fake', RECONCILE_MINS: '0',
           BC_PUT_DELAY_MS: '0', FAKE_STORE: `http://127.0.0.1:${store.address().port}` } });
  child.stdout.on('data', d => log += d); child.stderr.on('data', d => log += d);
  for (let i = 0; i < 200 && !/hops variant lookups/i.test(log.split('Endpoints')[1] || ''); i++) await sleep(50);
  const post = (p, body) => new Promise((ok, no) => {
    const q = http.request({ host: '127.0.0.1', port, path: p, method: 'POST', headers: { 'Content-Type': 'application/json' } }, r => { r.resume(); r.on('end', ok); });
    q.on('error', no); q.end(JSON.stringify(body)); });
  await Promise.all(Array.from({ length: notices }, () => post('/webhooks/order-created', { data: { id: 1 } })));
  if (reconcile) await post('/reconcile', {});
  await sleep(wait);
  child.kill(); store.close();
  return { sent, log, reads };
}

async function main() {
  const file = process.argv[2] || 'server.js';
  const mill = Object.values(require('./mill-mapping.json'))[0], coffee = Object.values(require('./coffee-mapping.json'))[0];
  const grain = Object.values(require('./grain-mapping.json'))[0];
  const items = [{ id: 11, variant_id: mill.bc_variant_id, quantity: 2, sku: 'MILL' }, { id: 12, variant_id: coffee.bc_per_oz.variant_id, quantity: 16, sku: 'COFFEE' },
                 { id: 13, variant_id: grain.bc_grain.variants['5'].variant_id, quantity: 3, sku: 'GRAIN' }, { id: 14, variant_id: 999999, quantity: 1, sku: 'OTHER' }];
  const all = '15,16,2', none = '';
  const T = [
    ['declined card', { steps: [[0, 'declined']] }, none],
    ['declined, then hidden by BC', { steps: [[0, 'declined'], [0, 'declined', true]] }, none],
    ['declined, held by the old fraud script', { steps: [[0, 'declined'], [12, 'declined']] }, none],
    ['declined, then cancelled', { steps: [[0, 'declined'], [5, 'declined']] }, none],
    ['checkout never finished', { steps: [[0, '']] }, none],
    ['paid before the notice', { steps: [[11, 'captured']] }, all],
    ['paid a few seconds later', { steps: [[0, ''], [0, ''], [11, 'captured']] }, all],
    ['card declined, then a second card works', { steps: [[0, 'declined'], [0, 'declined'], [0, 'declined'], [11, 'captured']] }, all],
    ['declined online, paid by phone, moved by staff', { steps: [[0, 'declined'], [0, 'declined'], [11, 'declined']] }, all],
    ['paid but held for fraud review', { steps: [[0, ''], [12, 'captured']] }, all],
    ['money taken, status still Incomplete', { steps: [[0, 'captured']] }, all],
    ['check or offline payment', { steps: [[7, '']] }, all],
    ['staff-made order with no payment record', { steps: [[11, '']] }, all],
    ['same notice delivered 3 times at once', { steps: [[0, ''], [11, 'captured']], notices: 3 }, all],
    ['BigCommerce errors on the first 2 reads', { steps: [[11, 'captured']], failFirst: 2 }, all],
    ['paid after a server restart (no notice)', { steps: [[0, 'declined'], [0, 'declined'], [11, 'captured']], notices: 0, listed: true }, all],
    ['restart and notice at the same moment', { steps: [[0, ''], [0, ''], [11, 'captured']], notices: 2, listed: true }, all],
    ['paid, cancelled, un-cancelled after a restart', { steps: [[5, 'captured'], [5, 'captured'], [11, 'captured']], notices: 0, listed: true }, none],
    ['unpaid for over 7 days, then paid', { steps: [[0, 'declined'], [11, 'captured']], notices: 0, listed: true, created: new Date(Date.now() - 7.01 * 864e5).toUTCString() }, none],
  ];
  let bad = 0; const base = 20000 + (process.pid % 20000);
  const show = async ([name, opt, want], i) => {
    const r = await run(file, base + i, { items, ...opt });
    const got = r.sent.map(x => x[1]).sort((a, b) => a - b).sort().join(','), ok = got === want;
    if (!ok) bad++;
    return `${ok ? 'ok  ' : 'FAIL'} ${name}: deducted [${got || 'nothing'}]${ok ? '' : ` expected [${want || 'nothing'}]`}`;
  };
  for (let i = 0; i < T.length; i += 6) (await Promise.all(T.slice(i, i + 6).map((t, k) => show(t, i + k)))).forEach(l => console.log(l));
  // Stock set aside for open orders
  const held = async (s, i) => /pending mill orders: \{\s*\}/.test((await run(file, base + 50 + i, { items, steps: [s], notices: 0, listed: true, reconcile: true, wait: 1500 })).log);
  const [declinedFree, paidFree] = await Promise.all([held([12, 'declined'], 0), held([12, 'captured'], 1)]);
  for (const [n, ok] of [['declined order on hold sets no stock aside', declinedFree], ['paid order on hold still sets stock aside', !paidFree]]) { if (!ok) bad++; console.log((ok ? 'ok   ' : 'FAIL ') + n); }
  console.log(bad ? `${bad} FAILED` : 'All passed'); return bad;
}
