/* ==========================================================================================
   EGIM / EGILIM ARACI: 2-4 nokta secimi, egim, egri, ileri tahmin, temizleme, performans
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
const near = (a, b, eps) => a != null && b != null && Math.abs(a - b) <= (eps || 1e-9) * Math.max(1, Math.abs(b));

(async () => {
  const b = await chromium.launch();
  const p = await b.newPage({ viewport: { width: 1600, height: 1000 } });
  const errs = [];
  p.on('pageerror', e => { errs.push(e.message); console.log('  !! PAGE ERROR: ' + e.message); });
  await p.goto('http://127.0.0.1:8989', { waitUntil: 'domcontentloaded' });
  await sleep(900);

  /* Grafik 0: iki MOCK seri, PAUSE (veri sabit kalsin) */
  await p.evaluate(async () => {
    await fetch('/api/sensors/clear', { method: 'POST' });
    for (const id of ['MOCK_PRESSURE_P1', 'MOCK_TEMP_T3']) await fetch('/api/webhook/sensor?influx_name=' + id + '&unit=Bar');
    const j = await fetch('/api/sensors').then(r => r.json());
    window.applyPool(j.sensors);
    window.CHARTS.forEach(C => { C.series = []; window.setChartLive(C, false); });
    window.addSeries(0, 'MOCK_PRESSURE_P1');
    window.addSeries(0, 'MOCK_TEMP_T3');
    window.setChartLive(window.CHARTS[0], false);
    window.fetchChart(window.CHARTS[0], true);
  });
  await sleep(1200);
  /* art arda eklenen ikinci serinin yuklemesi, suren istek yuzunden atlanabiliyor: tekrar yukle */
  await p.evaluate(() => window.fetchChart(window.CHARTS[0], true));
  await sleep(1200);

  /* k'inci serinin i'inci (bos degilse sonraki) noktasinin ekran koordinati */
  const ptXY = (k, i) => p.evaluate(([k, i]) => {
    const u = window.CHARTS[0].u, d = window.devicePixelRatio || 1;
    const r = u.ctx.canvas.getBoundingClientRect();
    const s = window.CHARTS[0].series[k], ys = u.data[k + 1];
    while (i < ys.length - 1 && (ys[i] == null || !isFinite(ys[i]))) i++;   /* bos olmayan nokta */
    return { x: r.left + u.valToPos(u.data[0][i], 'x', true) / d,
             y: r.top + u.valToPos(u.data[k + 1][i], s.axis, true) / d,
             t: u.data[0][i], v: u.data[k + 1][i] };
  }, [k, i]);
  /* from'dan baslayarak iki serinin ekranda en az 45 px ayrik oldugu ilk indeks
     (iki seri ayni eksende ust uste binebilir; yapisma en yakini secer) */
  const apart = (from) => p.evaluate((from) => {
    const C = window.CHARTS[0], u = C.u;
    for (let i = from; i < u.data[0].length; i++) {
      const a = u.data[1][i], b = u.data[2][i];
      if (a == null || b == null) continue;
      if (Math.abs(u.valToPos(a, C.series[0].axis, true) - u.valToPos(b, C.series[1].axis, true)) /
          (window.devicePixelRatio || 1) > 45) return i;
    }
    return from;
  }, from);
  const st = () => p.evaluate(() => {
    const C = window.CHARTS[0], u = C.u, xs = u.data[0];
    const badge = document.querySelector('#plot0 .fitbadge');
    return {
      mode: !!C.fitMode, n: C.fit ? C.fit.pts.length : 0, sid: C.fit && C.fit.sid,
      pts: C.fit ? C.fit.pts : [], xmin: u.scales.x.min, xmax: u.scales.x.max,
      dmin: xs[0], dmax: xs[xs.length - 1], live: C.live,
      badge: badge && badge.style.display !== 'none' ? badge.textContent : null,
      btnOn: document.getElementById('fit0').classList.contains('on')
    };
  });

  const n0 = await p.evaluate(() => window.CHARTS[0].u.data[0].length);
  chk('grafikte veri var', n0 > 50, n0);

  console.log('\n=== Mod kapaliyken davranis degismez ===');
  const a0 = await ptXY(0, Math.floor(n0 * 0.3));
  await p.mouse.click(a0.x, a0.y);
  await sleep(150);
  let s = await st();
  chk('mod kapali: tiklama nokta eklemez', s.n === 0 && !s.badge, s);

  console.log('\n=== Egim modu ===');
  await p.click('#fit0');
  await sleep(150);
  s = await st();
  chk('Egim dugmesi modu acar (dugme vurgulu)', s.mode && s.btnOn, s);
  chk('rozet yonerge gosterir', /2-4 veri noktasina/.test(s.badge || ''), s.badge);

  const i1 = await apart(Math.floor(n0 * 0.35)), i2 = await apart(Math.floor(n0 * 0.6));
  const P1 = await ptXY(0, i1), P2 = await ptXY(0, i2);
  const xr0 = (await st());
  await p.mouse.click(P1.x + 1, P1.y);            /* 1 px yanina tikla: noktaya yapismali */
  await sleep(150);
  s = await st();
  chk('1. nokta: en yakin veri noktasina yapisti', s.n === 1 && s.pts[0].t === P1.t && s.pts[0].v === P1.v, { s: s.pts, P1 });
  chk('ilk nokta seriyi kilitledi', s.sid === 'MOCK_PRESSURE_P1', s.sid);
  chk('tiklama zoom yapmadi', s.xmin === xr0.xmin, { once: xr0.xmin, sonra: s.xmin });
  await p.mouse.click(P2.x, P2.y);
  await sleep(200);
  s = await st();
  const slope = (P2.v - P1.v) / (P2.t - P1.t);
  const mm = await p.evaluate(() => { const m = window.fitModel(window.CHARTS[0].fit.pts); return { slope: m.slope }; });
  chk('2 nokta: egim dogru hesaplandi', near(mm.slope, slope, 1e-12), { mm, slope });
  chk('rozette egim /dk ve /s olarak yaziyor', /egim/.test(s.badge) && /\/dk/.test(s.badge) && /\/s\)/.test(s.badge), s.badge);
  chk('X ekseni ileriye (TAHMIN) uzatildi', s.xmax > s.dmax + 1, { xmax: s.xmax, dmax: s.dmax });
  chk('rozette ileri tahmin degeri var', /tahmin \+/.test(s.badge), s.badge);
  chk('PAUSE durumu korundu (tiklama canliyi bozmadi)', s.live === false);

  console.log('\n=== Seri kilidi: diger serinin noktasi secilemez ===');
  const T = await ptXY(1, await apart(Math.floor(n0 * 0.8)));
  await p.mouse.click(T.x, T.y);
  await sleep(150);
  s = await st();
  /* kilitli seride 28 px icinde nokta varsa o secilir; ama ASLA diger serinin noktasi */
  const own = await p.evaluate((pts) => {
    const u = window.CHARTS[0].u;
    return pts.every(q => { const i = u.data[0].indexOf(q.t); return i >= 0 && u.data[1][i] === q.v; });
  }, s.pts);
  chk('eklenen her nokta kilitli seriye (P1) ait', own && s.pts.every(q => q.t !== T.t || q.v !== T.v), s.pts);
  if (s.n === 3) {                                   /* yakindaki P1 noktasi eklendiyse geri al */
    const extra = s.pts.find(q => q.t !== P1.t && q.t !== P2.t);
    const E = await p.evaluate((t) => {
      const u = window.CHARTS[0].u, d = window.devicePixelRatio || 1, r = u.ctx.canvas.getBoundingClientRect();
      const i = u.data[0].indexOf(t);
      return { x: r.left + u.valToPos(t, 'x', true) / d, y: r.top + u.valToPos(u.data[1][i], window.CHARTS[0].series[0].axis, true) / d };
    }, extra.t);
    await p.mouse.click(E.x, E.y); await sleep(120);
  }

  console.log('\n=== 3 ve 4 nokta: egri ===');
  const P3 = await ptXY(0, Math.floor(n0 * 0.75)), P4 = await ptXY(0, Math.floor(n0 * 0.9));   /* kilitli: yalniz P1 */
  await p.mouse.click(P3.x, P3.y); await sleep(120);
  await p.mouse.click(P4.x, P4.y); await sleep(200);
  s = await st();
  chk('4 nokta secildi (siralı)', s.n === 4 && s.pts.every((q, k) => k === 0 || q.t > s.pts[k - 1].t), s.pts);
  const thru = await p.evaluate(() => {
    const pts = window.CHARTS[0].fit.pts, m = window.fitModel(pts);
    return pts.map(q => Math.abs(m.f(q.t) - q.v));
  });
  chk('egri 4 noktanin HEPSINDEN geciyor', thru.every(e => e < 1e-6), thru);
  chk('rozet egriyi soyler', /egri: 4 nokta/.test(s.badge), s.badge);
  const P5 = await ptXY(0, Math.floor(n0 * 0.5));
  await p.mouse.click(P5.x, P5.y); await sleep(150);
  s = await st();
  chk('5. nokta eklenmez, uyari verir', s.n === 4 && /en fazla 4/.test(s.badge), s.badge);

  console.log('\n=== Noktaya tekrar tik -> kaldir ===');
  await p.mouse.click(P3.x, P3.y); await sleep(150);
  s = await st();
  chk('ayni noktaya tik noktayi kaldirdi (3 kaldi)', s.n === 3 && !s.pts.some(q => q.t === P3.t), s.pts);

  console.log('\n=== Esc: secimi bitir, cizim kalir ===');
  await p.keyboard.press('Escape'); await sleep(150);
  s = await st();
  chk('Esc modu kapatti, egri duruyor', !s.mode && !s.btnOn && s.n === 3 && !!s.badge, s);
  const zx = await p.evaluate(() => window.CHARTS[0].u.scales.x.min);
  const box = await p.locator('#plot0').boundingBox();
  await p.mouse.move(box.x + box.width * 0.4, box.y + box.height * 0.5);
  await p.mouse.down();
  await p.mouse.move(box.x + box.width * 0.55, box.y + box.height * 0.5, { steps: 5 });
  await p.mouse.up();
  await sleep(200);
  chk('mod kapali: surukle-zoom yine calisiyor', (await p.evaluate(() => window.CHARTS[0].u.scales.x.min)) > zx);
  await p.dblclick('#plot0', { position: { x: box.width * 0.5, y: box.height * 0.5 } });
  await sleep(200);

  console.log('\n=== Performans: cizim maliyeti ===');
  const perf = await p.evaluate(() => {
    const C = window.CHARTS[0], u = C.u, N = 60;
    const t = () => { const a = performance.now(); for (let i = 0; i < N; i++) u.redraw(); return (performance.now() - a) / N; };
    const withFit = t();
    const saved = C.fit; C.fit = null;
    const without = t();
    C.fit = saved; u.redraw();
    return { withFit, without, extra: withFit - without };
  });
  chk('egri cizimi grafik basina < 3 ms ek yuk', perf.extra < 3, perf);
  console.log('      (redraw: egriyle ' + perf.withFit.toFixed(2) + ' ms, egrisiz ' + perf.without.toFixed(2) + ' ms)');

  console.log('\n=== X ile kaldir ===');
  await p.click('#plot0 .fitbadge .xbtn'); await sleep(200);
  s = await st();
  chk('X: egri ve rozet kalkti', s.n === 0 && !s.badge && !s.mode, s);

  console.log('\n=== Seri grafikten cikarilinca egri de kalkar ===');
  await p.click('#fit0'); await sleep(100);
  const Q1 = await ptXY(0, Math.floor(n0 * 0.4)), Q2 = await ptXY(0, Math.floor(n0 * 0.7));
  await p.mouse.click(Q1.x, Q1.y); await sleep(100);
  await p.mouse.click(Q2.x, Q2.y); await sleep(150);
  chk('yeniden 2 nokta secildi', (await st()).n === 2);
  await p.evaluate(() => {
    const C = window.CHARTS[0];
    C.series = C.series.filter(x => x.sensor_id !== 'MOCK_PRESSURE_P1');
    window.renderChips(C); window.buildChart(C); window.fetchChart(C, true);
  });
  await sleep(800);
  s = await st();
  chk('serisi kalkan egri temizlendi (mod acik: yalnizca yonerge)', s.n === 0 && !/egim [+-]/.test(s.badge || ''), s);

  console.log('\n=== Canli modda tahmin alani korunur ===');
  await p.evaluate(() => { window.addSeries(0, 'MOCK_PRESSURE_P1'); });
  await sleep(600);
  const n1 = await p.evaluate(() => window.CHARTS[0].u.data[0].length);
  const k1 = await p.evaluate(() => window.CHARTS[0].series.findIndex(x => x.sensor_id === 'MOCK_PRESSURE_P1'));
  if (!(await st()).mode) { await p.click('#fit0'); await sleep(100); }
  const L1 = await ptXY(k1, Math.floor(n1 * 0.5)), L2 = await ptXY(k1, Math.floor(n1 * 0.8));
  await p.mouse.click(L1.x, L1.y); await sleep(100);
  await p.mouse.click(L2.x, L2.y); await sleep(100);
  await p.evaluate(() => window.setChartLive(window.CHARTS[0], true));
  await sleep(2500);
  s = await st();
  chk('canli yenilemeden sonra da X ileriye uzatilmis', s.live && s.xmax > s.dmax + 1 && s.n === 2, s);
  await p.evaluate(() => window.fitClear(0));

  console.log('\n=== Sesler ===');
  const snd = await p.evaluate(() => {
    try { window.beep(); window.chime(); } catch (e) { return e.message; }
    window.startBeep('warn'); const w = window.ALMODE; window.stopBeep();
    return 'ok:' + w;
  });
  chk('alarm (siren) ve uyari (zil) sesleri hatasiz calisiyor', snd === 'ok:warn', snd);

  chk('sayfada JS hatasi yok', errs.length === 0, errs);

  console.log('\n' + '='.repeat(64));
  console.log('EGIM TESTI:  ' + PASS.length + ' gecti,  ' + FAIL.length + ' kaldi');
  if (FAIL.length) FAIL.forEach(f => console.log('   KALAN: ' + f));
  console.log('='.repeat(64));
  await b.close();
  process.exit(FAIL.length ? 1 : 0);
})();
