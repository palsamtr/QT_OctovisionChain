// Runs the Live-tab script from index.html against a stand-in page + fake API (no browser needed).
const fs = require('fs'), vm = require('vm'), path = require('path'), assert = require('assert');
const html = fs.readFileSync(path.join(__dirname, '..', 'app/src/main/python/ql_android/web/index.html'), 'utf8');
const js = html.split('<script>')[1].split('</script>')[0];

const els = {};
const mk = id => ({ id, innerHTML: '', textContent: '', value: '', checked: false, disabled: false, style: {}, className: '', dataset: {},
  classList: { add() {}, remove() {}, toggle() {} }, listeners: {}, options: [], appendChild(o) { this.options.push(o); }, addEventListener(t, f) { this.listeners[t] = f; }, click() {} });
const document = { documentElement: { dataset: { theme: 'auto' } }, createElement: () => ({}), getElementById: id => els[id] || (els[id] = mk(id)), querySelectorAll: () => [], addEventListener() {} };

const pad = n => String(n).padStart(2, '0'), d = new Date();
const today = `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
const alerts = [1, 2, 3, 4, 5, 6, 7].map(i => ({ alert_id: i, created_at: `${today} 10:0${i}:00`, instrument: 'NIFTY', recommended_strike: 24000 + 50 * i,
  recommended_side: i % 2 ? 'CE' : 'PE', alert_type: 'EARLY', best_similarity: 0.5 + i / 20, reason: 'reason ' + i }));
alerts.push({ alert_id: 8, created_at: '2026-01-02 09:15:00', instrument: 'NIFTY', recommended_strike: 100, recommended_side: 'CE', best_similarity: 0.9, reason: 'old' });
let live = { running: false }; const calls = [];
const API = {
  status: () => ({ live, events: 3, fingerprint_alerts: false }), alerts: () => alerts.slice().reverse(), log: () => ['10:00:00 [INFO] hi'],
  settings: () => ({ notify_enabled: true, notify_min_match_pct: 0, notify_sound: true, notify_vibrate: true, default_symbol: 'NIFTY', default_interval: 3,
    fingerprint_alerts: false, theme: 'light', tone_name: '', tone_stream: 'notification', tone_max_seconds: 10, wake_screen: true, auto_resume_live: true }),
  start_live: b => { live = { running: true, symbol: b.symbol, expiry: b.expiry, underlying: 24236, market_ts: '2026-12-04 10:07:00', ticks: 5, last_ok: '2026-12-04T10:07:03',
    last_result: { best_similarity: 0.899, recommended_side: 'CE', state: 'MATCHING_LONGNAME_STATE' } }; return live; },
  stop_live: () => { live = { running: false }; return live; },
};
const ctx = { document, location: { search: '?t=TOK' }, URLSearchParams, setInterval() {}, setTimeout, alert() {}, confirm: () => true, console,
  fetch: async (url, opt) => { const n = url.replace('/api/', ''); const body = JSON.parse(opt.body || '{}'); calls.push([n, body]);
    return { json: async () => (API[n] ? API[n](body) : []) }; } };
ctx.window = ctx; vm.createContext(ctx); vm.runInContext(js, ctx);
const wait = (ms = 30) => new Promise(r => setTimeout(r, ms));
const rows = () => (els.sigs.innerHTML.match(/<details/g) || []).length;

(async () => {
  await wait();
  assert.strictEqual(rows(), 5, 'shows the last 5 signals'); console.log('PASS last 5 signals shown (of 8 alerts)');
  const order = [...els.sigs.innerHTML.matchAll(/data-id="(\d+)"/g)].map(m => +m[1]); assert.deepStrictEqual(order, [7, 6, 5, 4, 3]); console.log('PASS newest first:', order.join(','));
  assert.ok(els.sigs.innerHTML.includes('10:07:00') && !els.sigs.innerHTML.includes('09:15'), 'time shown, old alert hidden'); console.log('PASS each signal shows its time (HH:MM:SS)');
  assert.ok(els.sigs.innerHTML.includes('CE') && els.sigs.innerHTML.includes('PE') && els.sigs.innerHTML.includes('Correct')); console.log('PASS side, match % and feedback buttons present');
  assert.strictEqual((els.kv.innerHTML.match(/<div /g) || []).length, 8); console.log('PASS compact status pane has 8 cells');
  assert.strictEqual(document.documentElement.dataset.theme, 'light'); console.log('PASS saved Screen theme (White) is applied to the page');
  assert.strictEqual(els.livepill.textContent, 'LIVE OFF'); assert.ok(els.livepill.className.includes('off')); console.log('PASS top-right badge starts as LIVE OFF');
  assert.strictEqual(typeof els.livepill.onclick, 'function'); console.log('PASS the badge itself is the tap switch');
  assert.ok(!html.includes('id="livetgl"'), 'no duplicate switch in the card'); console.log('PASS duplicate in-card switch removed');

  document.getElementById('exp').value = ''; await els.livepill.onclick(); await wait();
  assert.ok(els.liveerr.textContent.includes('expiry') && !calls.some(c => c[0] === 'start_live') && els.livepill.textContent === 'LIVE OFF');
  console.log('PASS tap without an expiry -> message kept, stays LIVE OFF, nothing started');

  document.getElementById('sym').value = 'NIFTY'; document.getElementById('exp').value = '10-Dec-2026'; document.getElementById('ivl').value = '2';
  await els.livepill.onclick(); await wait();
  const sl = calls.find(c => c[0] === 'start_live'); assert.deepStrictEqual(sl[1], { symbol: 'NIFTY', expiry: '10-Dec-2026', interval: 2 });
  assert.strictEqual(els.livepill.textContent, 'LIVE ON'); assert.ok(els.livepill.className.includes('on')); console.log('PASS tap -> starts live with symbol / expiry / interval -> LIVE ON');
  assert.ok(els.kv.innerHTML.includes('10:07:00') && els.kv.innerHTML.includes('89.9%')); console.log('PASS status pane shows market time and match %');

  document.getElementById('exp').value = 'WRONG'; await vm.runInContext('refresh()', ctx); await wait();
  assert.strictEqual(document.getElementById('exp').value, '10-Dec-2026'); console.log('PASS while live is ON the Expiry box shows the contract actually in use');
  await els.livepill.onclick(); await wait();
  assert.ok(calls.some(c => c[0] === 'stop_live') && els.livepill.textContent === 'LIVE OFF' && els.livepill.className.includes('off')); console.log('PASS tap again -> stops live -> LIVE OFF');

  await els.moresig.onclick(); await wait(); assert.strictEqual(rows(), 8); assert.strictEqual(els.signn.textContent, 30); console.log('PASS "show 30" lists all 8');
  await els.moresig.onclick(); await wait(); assert.strictEqual(rows(), 5); console.log('PASS "show 5" returns to 5');
  console.log('ALL UI CHECKS PASSED');
})().catch(e => { console.error('FAIL', e.message); process.exit(1); });
