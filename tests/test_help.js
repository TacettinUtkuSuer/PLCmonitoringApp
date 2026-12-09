/* ==========================================================================================
   YARDIM PENCERESI + FILTRELER (lpf/hpf/median/deriv) + r1233zde_satPre + SURUM GOSTERIMI
   Sunucu 8989'da acik olmali. Surum kontrolu icin:
     BENCHMONITOR_VERSION=26.12.09.7 python tests/serve_test.py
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
  await sleep(1000);

  console.log('\n=== Surum ===');
  const meta = await p.evaluate(() => fetch('/api/meta').then(r => r.json()));
  const shown = await p.locator('#appver').textContent();
  chk('ust cubukta surum gorunuyor', shown === 'v' + meta.version, { shown, meta: meta.version });
  chk('sekme basliginda surum', (await p.title()).indexOf(meta.version) >= 0, await p.title());
  if (process.env.EXPECT_VERSION) {
    chk('beklenen surum (' + process.env.EXPECT_VERSION + ')', meta.version === process.env.EXPECT_VERSION, meta.version);
  }

  console.log('\n=== Yardim penceresi ===');
  await p.click('text=? Yardim');
  await sleep(200);
  chk('Yardim penceresi acildi', await p.locator('#helpMask').isVisible());
  const body = await p.locator('#helpBody').textContent();   /* CSS buyuk harf etkisiz */
  chk('yazim kurallari var', /Yazım kuralları/.test(body) && /Boş değer/.test(body), body.slice(0, 200));
  const miss = await p.evaluate(() => {
    const doc = window.FXDOC.map(d => d[1].toLowerCase().replace(/\(.*$/, '').trim());
    return Object.keys(window.FXFUN).filter(k => doc.indexOf(k) < 0);
  });
  chk('FXFUN\'daki HER fonksiyon yardimda anlatiliyor', miss.length === 0, miss);
  const units = await p.evaluate(() => window.FXDOC.filter(d => ['Filtre / zaman', 'Soğutucu', 'Malzeme'].indexOf(d[0]) >= 0)
    .every(d => d[3] && d[3].length > 2));
  chk('filtre/sogutucu/malzeme satirlarinda birim yazili', units);
  chk('sogutucu birimleri: bar MUTLAK ve °C', /bar MUTLAK/.test(body) && /°C/.test(body));
  await p.locator('#helpQ').fill('lpf');
  await sleep(150);
  const q = await p.locator('#helpBody').innerText();
  chk('arama: "lpf" yalnizca ilgili satiri gosterir', /lpf\(x, τ\)/.test(q) && !/sqrt/.test(q), q);
  await p.locator('#helpQ').fill('zzzz');
  await sleep(100);
  chk('arama: sonuc yoksa soyler', /sonuç yok/.test(await p.locator('#helpBody').innerText()));
  await p.keyboard.press('Escape');
  await sleep(150);
  chk('Esc ile kapandi', !(await p.locator('#helpMask').isVisible()));

  console.log('\n=== r1233zde_satPre(T) ===');
  const run = (src, vals) => p.evaluate(([sx, v]) => {
    const c = window.fxCompile(sx);
    if (c.err) return { err: c.err };
    return { v: window.fxRun(c.ast, id => (id in v ? v[id] : undefined)) };
  }, [src, vals || {}]);
  /* referans: CoolProp 8.1.0 PropsSI('P','T',T+273.15,'Q',0,'R1233zd(E)')/1e5 */
  for (const [t, pr] of [[0, 0.48513], [18.13, 1.01323], [25, 1.30336], [80, 6.58554], [160, 32.53848]]) {
    chk('satPre(' + t + ' °C) = ' + pr + ' bar(a)', near((await run('r1233zde_satPre(' + t + ')')).v, pr, 1e-4));
  }
  chk('gidis-donus: satTemp(satPre(42.5)) = 42.5', near((await run('r1233zde_satTemp(r1233zde_satPre(42.5))')).v, 42.5, 1e-4));
  chk('aralik disi (170 °C) bos', (await run('r1233zde_satPre(170)')).v === null);

  console.log('\n=== Filtreler: hatali kullanim anlasilir mesaj verir ===');
  for (const f of ['lpf(P1)', 'lpf(P1, 0)', 'lpf(P1, T1)', 'median(P1, 0)', 'deriv(P1, 2)']) {
    const r = await run(f);
    chk(f + ' -> hata', !!r.err, r);
  }
  chk('onizlemede (gecmis yok) filtre bos doner, cokmez', (await run('lpf(P1, 5)', { P1: 3 })).v === null);

  console.log('\n=== Filtreler grafikte (gercek veri yolu) ===');
  await p.evaluate(async () => {
    await fetch('/api/sensors/clear', { method: 'POST' });
    await fetch('/api/webhook/sensor?influx_name=MOCK_PRESSURE_P1&unit=Bar');
    const add = (id, ex) => fetch('/api/webhook/sensor?influx_name=' + id + '&manual=1&expr=' + encodeURIComponent(ex));
    await add('CALC_LPF', 'lpf(MOCK_PRESSURE_P1, 10)');
    await add('CALC_HPF', 'hpf(MOCK_PRESSURE_P1, 10)');
    await add('CALC_MED', 'median(MOCK_PRESSURE_P1, 5)');
    await add('CALC_DER', 'deriv(MOCK_PRESSURE_P1)');
    const j = await fetch('/api/sensors').then(r => r.json());
    window.applyPool(j.sensors);
    window.CHARTS.forEach(C => { C.series = []; window.setChartLive(C, false); });
    ['MOCK_PRESSURE_P1', 'CALC_LPF', 'CALC_HPF', 'CALC_MED', 'CALC_DER'].forEach(id => window.addSeries(0, id));
  });
  await sleep(800);
  await p.evaluate(() => window.fetchChart(window.CHARTS[0], true));
  await sleep(1500);
  const sig = await p.evaluate(() => {
    const u = window.CHARTS[0].u, C = window.CHARTS[0];
    const col = id => u.data[C.series.findIndex(s => s.sensor_id === id) + 1] || [];
    const x = col('MOCK_PRESSURE_P1'), t = u.data[0];
    const sd = a => { const v = a.filter(q => q != null); const m = v.reduce((s, q) => s + q, 0) / v.length;
      return Math.sqrt(v.reduce((s, q) => s + (q - m) * (q - m), 0) / v.length); };
    const dif = a => { const v = []; for (let i = 1; i < a.length; i++) if (a[i] != null && a[i - 1] != null) v.push(a[i] - a[i - 1]); return v; };
    const rough = a => sd(dif(dif(a)));            /* 2. fark: trendi eler, gurultuyu olcer */
    const der = col('CALC_DER');
    let i = 10; while (i < t.length && (x[i] == null || x[i - 1] == null || der[i] == null)) i++;
    return { n: t.length, rx: rough(x), rl: rough(col('CALC_LPF')), rm: rough(col('CALC_MED')),
             hpMean: Math.abs(col('CALC_HPF').filter(q => q != null).reduce((s, q) => s + q, 0) / t.length),
             xMean: Math.abs(x.filter(q => q != null).reduce((s, q) => s + q, 0) / t.length),
             derOk: der[i] != null && Math.abs(der[i] - (x[i] - x[i - 1]) / (t[i] - t[i - 1])) < 1e-9,
             filled: ['CALC_LPF', 'CALC_HPF', 'CALC_MED', 'CALC_DER'].every(id => col(id).filter(q => q != null).length > t.length * 0.8) };
  });
  chk('grafikte 4 filtre serisi de dolu', sig.filled, sig);
  chk('lpf gurultuyu azaltti (ardisik fark sapmasi kuculdu)', sig.rl < sig.rx * 0.7, sig);
  chk('median sicramalari azaltti', sig.rm < sig.rx, sig);
  const hp = await p.evaluate(() => {
    /* 100 sabit ofset + sinus (periyot 20 s): hpf(tau=50 s) ofseti atmali, sinusu birakmali */
    const n = 600, t = [], x = [];
    for (let i = 0; i < n; i++) { t.push(i); x.push(100 + Math.sin(2 * Math.PI * i / 20)); }
    const c = window.fxCompile('hpf(X, 50)'); let at = 0;
    const ctx = { index: () => at, time: i => t[i], mem: new Map(),
                  seek: (i, ev, nd) => { const sv = at; at = i; try { return ev(nd); } finally { at = sv; } } };
    const y = []; for (at = 0; at < n; at++) y.push(window.fxRun(c.ast, id => (id === 'X' ? x[at] : undefined), ctx));
    const tail = y.slice(300), mean = tail.reduce((s, q) => s + q, 0) / tail.length;
    const amp = (Math.max.apply(null, tail) - Math.min.apply(null, tail)) / 2;
    return { mean, amp };
  });
  chk('hpf sabit ofseti (100) atti, salinimi birakti', Math.abs(hp.mean) < 0.05 && hp.amp > 0.9, hp);
  chk('deriv = (x_k - x_k-1) / dt  [birim/s]', sig.derOk, sig);

  console.log('\n=== Filtreler canli/alarm yolunda (gercek zaman damgalari) ===');
  const live = await p.evaluate(async () => {
    for (let k = 0; k < 4; k++) { window.alarmWatch(); await new Promise(r => setTimeout(r, 700)); }
    return ['CALC_LPF', 'CALC_HPF', 'CALC_MED', 'CALC_DER'].map(id => window.LASTVAL[id]);
  });
  chk('canli yolda 4 filtre de deger uretiyor', live.every(v => v != null && isFinite(v)), live);
  const st = await p.locator('[data-sid="CALC_LPF"] .fxv').textContent();
  chk('kart altinda hata yok', !/!/.test(st), st);

  chk('sayfada JS hatasi yok', errs.length === 0, errs);

  console.log('\n' + '='.repeat(64));
  console.log('YARDIM + FILTRE + SURUM TESTI:  ' + PASS.length + ' gecti,  ' + FAIL.length + ' kaldi');
  if (FAIL.length) FAIL.forEach(f => console.log('   KALAN: ' + f));
  console.log('='.repeat(64));
  await b.close();
  process.exit(FAIL.length ? 1 : 0);
})();
