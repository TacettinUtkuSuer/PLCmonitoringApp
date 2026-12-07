/* ==========================================================================================
   IKI KADEMELI ALARM (UYARI sari + yumusak ses / ALARM kirmizi + siren)
   ve SOGUTUCU DOYMA SICAKLIGI  r1233zde_satTemp(P)
   Sunucu 8989'da acik olmali:  python tests/serve_test.py
   ========================================================================================== */
const { chromium } = require('playwright');
const sleep = ms => new Promise(r => setTimeout(r, ms));

const PASS = [], FAIL = [];
function chk(name, cond, extra) {
  (cond ? PASS : FAIL).push(name);
  console.log((cond ? '  OK   ' : '  FAIL ') + name +
              ((!cond && extra !== undefined) ? ('  -> ' + JSON.stringify(extra)) : ''));
}
const near = (a, b, eps) => a != null && b != null && Math.abs(a - b) < (eps || 1e-9);

(async () => {
  const b = await chromium.launch();
  const p = await b.newPage({ viewport: { width: 1600, height: 1000 } });
  const errs = [];
  p.on('pageerror', e => { errs.push(e.message); console.log('  !! PAGE ERROR: ' + e.message); });
  await p.goto('http://127.0.0.1:8989', { waitUntil: 'domcontentloaded' });
  await sleep(900);

  /* Deterministik: canli yoklama ve grafik hizli yolu degeri ezmesin; sesleri say */
  await p.evaluate(async () => {
    window.alarmWatch = function () {};
    window.CHARTS.forEach(C => { C.series = []; });
    window.__snd = { beep: 0, chime: 0 };
    const b0 = window.beep, c0 = window.chime;
    window.beep = function () { window.__snd.beep++; };
    window.chime = function () { window.__snd.chime++; };
    window.__orig = { b0, c0 };
    await fetch('/api/sensors/clear', { method: 'POST' });
    window.PPOOL = []; window.DRAFT = null;
    const j = await fetch('/api/webhook/sensor?influx_name=K1&name=Kazan').then(r => r.json());
    window.applyPool(j.sensors);
  });
  await sleep(200);

  console.log('\n=== Kartta iki satir ===');
  chk('UYARI satiri var', (await p.locator('[data-sid="K1"] .wrow').count()) === 1);
  chk('ALARM satiri var', (await p.locator('[data-sid="K1"] .lo').count()) === 1);

  console.log('\n=== Esikleri arayuzden gir (sunucuya yazilir) ===');
  const fill = async (cls, v) => {
    await p.locator('[data-sid="K1"] .' + cls).fill(String(v));
    await p.locator('[data-sid="K1"] .' + cls).press('Tab');
    await sleep(250);
  };
  await fill('wlo', 10); await fill('whi', 90); await fill('lo', 0); await fill('hi', 100);
  const rec = await p.evaluate(() => fetch('/api/sensors').then(r => r.json()).then(j => j.sensors[0]));
  chk('sunucuda: wmin=10 wmax=90 amin=0 amax=100',
      rec.wmin === 10 && rec.wmax === 90 && rec.amin === 0 && rec.amax === 100, rec);

  const state = (v) => p.evaluate((val) => {
    window.ALARM_TO = {}; window.WARN_TO = {};
    window.LASTVAL.K1 = val;
    window.evalAlarms();
    const card = document.querySelector('[data-sid="K1"]');
    const bar = document.getElementById('albar');
    return {
      alarm: !!window.ALARM.K1, warn: !!window.WARN.K1,
      cA: card.classList.contains('alarm'), cW: card.classList.contains('warn'),
      bar: bar.className, txt: document.getElementById('altxt').textContent,
      mode: window.ALMODE, lvl: window.levelOf('K1', val)
    };
  }, v);

  console.log('\n=== Seviyeler ===');
  let s = await state(50);
  chk('50: normal (seviye 0, ses yok)', s.lvl === 0 && !s.alarm && !s.warn && s.mode === '' && s.bar === '', s);
  s = await state(95);
  chk('95: UYARI (seviye 1)', s.lvl === 1 && s.warn && !s.alarm, s);
  chk('UYARI: kart sari (warn), kirmizi degil', s.cW && !s.cA, s);
  chk('UYARI: ust cubuk sari', /warn/.test(s.bar) && /UYARI/.test(s.txt), s);
  chk('UYARI: yumusak ses calar (chime)', s.mode === 'warn', s);
  s = await state(5);
  chk('5: alt UYARI esigi de calisir', s.lvl === 1 && s.warn, s);
  s = await state(105);
  chk('105: ALARM (seviye 2)', s.lvl === 2 && s.alarm && !s.warn, s);
  chk('ALARM: kart kirmizi (alarm), sari degil', s.cA && !s.cW, s);
  chk('ALARM: ust cubuk kirmizi', s.bar === 'on' && /ALARM/.test(s.txt), s);
  chk('ALARM: siren calar (beep)', s.mode === 'alarm', s);
  s = await state(-1);
  chk('-1: alt ALARM esigi', s.lvl === 2 && s.alarm, s);

  console.log('\n=== Ses gecisleri ===');
  const snd = await p.evaluate(async () => {
    window.stopBeep(); window.__snd = { beep: 0, chime: 0 };
    window.ALARM_TO = {}; window.WARN_TO = {};
    window.LASTVAL.K1 = 95; window.evalAlarms();
    const w = Object.assign({}, window.__snd);
    window.LASTVAL.K1 = 105; window.evalAlarms();
    const a = Object.assign({}, window.__snd);
    return { w, a, mode: window.ALMODE };
  });
  chk('uyarida yalnizca chime caldi', snd.w.chime === 1 && snd.w.beep === 0, snd);
  chk('alarma gecince siren basladi (oncelik ALARM)', snd.a.beep === 1 && snd.mode === 'alarm', snd);

  const hold = await p.evaluate(async () => {
    window.ALARM_TO = {}; window.WARN_TO = {};
    window.LASTVAL.K1 = 105; window.evalAlarms();
    window.LASTVAL.K1 = 95; window.evalAlarms();       /* alarm tutmasi suruyor */
    const during = { alarm: !!window.ALARM.K1, warn: !!window.WARN.K1, mode: window.ALMODE };
    window.ALARM_TO.K1 = Date.now() - 1;               /* tutma suresi doldu */
    window.alarmTick();
    const after = { alarm: !!window.ALARM.K1, warn: !!window.WARN.K1, mode: window.ALMODE };
    return { during, after };
  });
  chk('alarm tutma suresince sari gosterilmez', hold.during.alarm && !hold.during.warn, hold);
  chk('alarm susunca hala uyari bolgesindeyse SARIYA duser', !hold.after.alarm && hold.after.warn &&
      hold.after.mode === 'warn', hold);

  console.log('\n=== Uyari esigi olmadan eski davranis ===');
  await p.evaluate(() => fetch('/api/sensors/K1/limits?wmin=&wmax=', { method: 'POST' })
    .then(r => r.json()).then(j => window.applyPool(j.sensors)));
  await sleep(200);
  s = await state(95);
  chk('yalnizca alarm esigi: 95 normal', s.lvl === 0 && !s.warn && !s.alarm, s);
  s = await state(105);
  chk('yalnizca alarm esigi: 105 alarm', s.lvl === 2 && s.alarm, s);

  console.log('\n=== Grafik esik cizgileri ===');
  const lines = await p.evaluate(async () => {
    await fetch('/api/sensors/K1/limits?wmin=10&wmax=90', { method: 'POST' })
      .then(r => r.json()).then(j => window.applyPool(j.sensors));
    const calls = [];
    const C = { series: [{ sensor_id: 'K1', axis: 'y1' }] };
    const ctx = { save() {}, restore() {}, setTransform() {}, beginPath() {}, rect() {}, clip() {},
      moveTo() {}, lineTo() {}, setLineDash(d) { this._d = d; },
      stroke() { calls.push({ c: this.strokeStyle, dash: (this._d || []).join(',') }); } };
    const u = { ctx, bbox: { left: 0, top: 0, width: 100, height: 100 }, valToPos: v => 50 };
    window.drawLimits(C, u);
    return calls;
  });
  const red = lines.filter(l => l.c === '#ff5c6c').length, yel = lines.filter(l => l.c === '#ffb454').length;
  chk('2 kirmizi (alarm) + 2 sari (uyari) cizgi', red === 2 && yel === 2, lines);

  console.log('\n=== Preset uyari esiklerini tasir ===');
  await p.evaluate(() => { window.prompt = () => 'KADEME_TEST'; window.confirm = () => true; });
  await p.evaluate(() => window.savePreset());
  await sleep(500);
  const pr = await p.evaluate(() => fetch('/api/presets/KADEME_TEST').then(r => r.json()).then(j => j.preset.pool[0]));
  chk('presette wmin/wmax var', pr && pr.wmin === 10 && pr.wmax === 90, pr);
  await p.evaluate(() => fetch('/api/presets/KADEME_TEST', { method: 'DELETE' }));

  console.log('\n=== Gercek ses fonksiyonlari hatasiz calisiyor ===');
  const real = await p.evaluate(() => {
    try { window.__orig.b0(); window.__orig.c0(); return 'ok'; } catch (e) { return e.message; }
  });
  chk('beep() ve chime() hata vermiyor', real === 'ok', real);

  console.log('\n=== r1233zde_satTemp(P) ===');
  const run = (src, vals) => p.evaluate(([sx, v]) => {
    const c = window.fxCompile(sx);
    if (c.err) return { err: c.err };
    return { v: window.fxRun(c.ast, id => (id in v ? v[id] : undefined)), deps: c.deps };
  }, [src, vals || {}]);
  /* referans: CoolProp 8.1.0 PropsSI('T','P',p,'Q',0,'R1233zd(E)') */
  const REF = [[1, 17.781], [1.01325, 18.130], [2, 37.591], [5, 69.093], [10, 98.028], [20, 132.391], [30, 155.216]];
  for (const [bar, t] of REF) {
    chk('satTemp(' + bar + ' bar) = ' + t + ' C (CoolProp)', near((await run('r1233zde_satTemp(' + bar + ')')).v, t, 0.005));
  }
  chk('buyuk/kucuk harf onemsiz: R1233ZDE_SATTEMP(2)', near((await run('R1233ZDE_SATTEMP(2)')).v, 37.591, 0.005));
  chk('sensorle: satTemp(P1), P1=5', near((await run('r1233zde_satTemp(P1)', { P1: 5 })).v, 69.093, 0.005));
  chk('gosterge basinci: satTemp(P1 + 1.01325), P1=0', near((await run('r1233zde_satTemp(P1 + 1.01325)', { P1: 0 })).v, 18.130, 0.005));
  chk('kizginlik formulu: T1 - satTemp(P1)', near((await run('T1 - r1233zde_satTemp(P1)', { T1: 25, P1: 1 })).v, 25 - 17.781, 0.005));
  chk('kritik basinc ustu (40 bar) bos', (await run('r1233zde_satTemp(40)')).v === null);
  chk('0 / negatif basinc bos', (await run('r1233zde_satTemp(0)')).v === null && (await run('r1233zde_satTemp(-1)')).v === null);
  chk('sensor bossa sonuc bos', (await run('r1233zde_satTemp(P1)', {})).v === null);
  chk('bagimlilik yalnizca sensor', JSON.stringify((await run('r1233zde_satTemp(P1)', { P1: 1 })).deps) === '["P1"]');

  chk('sayfada JS hatasi yok', errs.length === 0, errs);

  console.log('\n' + '='.repeat(64));
  console.log('IKI KADEME + SATTEMP TESTI:  ' + PASS.length + ' gecti,  ' + FAIL.length + ' kaldi');
  if (FAIL.length) FAIL.forEach(f => console.log('   KALAN: ' + f));
  console.log('='.repeat(64));
  await b.close();
  process.exit(FAIL.length ? 1 : 0);
})();
