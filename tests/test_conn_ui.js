/* ==========================================================================================
   COKLU BAGLANTI (arayuz): Ayarlar penceresi, token gizliligi, src= kartlari, ad uyarisi
   Sunucu 8989'da acik olmali:  python tests/serve_test.py
   ========================================================================================== */
const { chromium } = require('playwright');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const PASS = [], FAIL = [];
function chk(name, cond, extra) {
  (cond ? PASS : FAIL).push(name);
  console.log((cond ? '  OK   ' : '  FAIL ') + name + ((!cond && extra !== undefined) ? ('  -> ' + JSON.stringify(extra)) : ''));
}

(async () => {
  const b = await chromium.launch();
  const p = await b.newPage({ viewport: { width: 1600, height: 1000 } });
  const errs = [];
  p.on('pageerror', e => { errs.push(e.message); console.log('  !! PAGE ERROR: ' + e.message); });
  await p.goto('http://127.0.0.1:8989', { waitUntil: 'domcontentloaded' });
  await sleep(1000);
  const orig = await p.evaluate(() => fetch('/api/config').then(r => r.json()));
  await p.evaluate(async () => { await fetch('/api/sensors/clear', { method: 'POST' }); window.applyPool([]); });

  console.log('\n=== Ayarlar penceresi ===');
  await p.click('text=Ayarlar');
  await sleep(300);
  chk('pencere acildi, main satiri var', (await p.locator('#connList .conn').count()) >= 1 &&
      await p.locator('#connList .conn .cmain').first().isChecked());

  await p.click('text=+ Baglanti ekle');
  const row = p.locator('#connList .conn').last();
  await row.locator('.cnick').fill('LCS10');
  await row.locator('.ckind').selectOption('influx2');
  chk('Influx 2 secilince Token alani cikar, sifre gizlenir',
      await row.locator('.ctok').isVisible() && !(await row.locator('.cpass').isVisible()));
  chk('Influx 2: "Bucket" etiketi', (await row.locator('.dblab').textContent()) === 'Bucket');
  await row.locator('.curl').fill('http://10.10.2.6:8087');
  await row.locator('.cdb').fill('lc_100');
  await row.locator('.ctok').fill('GIZLI-TOKEN-123');
  await row.locator('.ctbtn').click();
  await sleep(1500);
  chk('Test et bir sonuc gosterir', ((await row.locator('.ctest').textContent()) || '').length > 2,
      await row.locator('.ctest').textContent());

  console.log('\n=== Hatali giris uyarisi ===');
  await p.click('text=+ Baglanti ekle');
  const bad = p.locator('#connList .conn').last();
  await bad.locator('.curl').fill('http://x:8086'); await bad.locator('.cdb').fill('d');
  await p.click('#modal >> text=Kaydet');
  await sleep(500);
  chk('takma adsiz ek baglanti reddedilir (mesaj)', /takma adi zorunlu/i.test(await p.locator('#mmsg').textContent()),
      await p.locator('#mmsg').textContent());
  await bad.locator('.cnick').fill('main');
  await p.click('#modal >> text=Kaydet');
  await sleep(500);
  chk('"main" takma adi reddedilir', /ayrilmis/i.test(await p.locator('#mmsg').textContent()));
  await bad.locator('.cdel').click();
  await p.click('#modal >> text=Kaydet');
  await sleep(900);
  chk('gecerli liste kaydedildi, pencere kapandi', !(await p.locator('#mask').isVisible()));

  const cfg = await p.evaluate(() => fetch('/api/config').then(r => r.json()));
  const l10 = (cfg.connections || []).find(c => c.nick === 'LCS10');
  chk('LCS10 kaydedildi (influx2)', l10 && l10.kind === 'influx2' && l10.url === 'http://10.10.2.6:8087', cfg.connections);
  chk('token TARAYICIYA GERI GELMEZ (yalniz has_token)', l10 && l10.has_token && JSON.stringify(cfg).indexOf('GIZLI-TOKEN') < 0);
  await p.click('text=Ayarlar'); await sleep(300);
  const r2 = p.locator('#connList .conn').last();
  chk('yeniden acinca token kutusu bos, "kayitli" yaziyor',
      (await r2.locator('.ctok').inputValue()) === '' && /kayitli/.test(await r2.locator('.ctok').getAttribute('placeholder')));
  await p.click('#modal >> text=Kaydet'); await sleep(900);
  const cfg2 = await p.evaluate(() => fetch('/api/config').then(r => r.json()));
  chk('bos token ile tekrar kaydet -> token korundu', (cfg2.connections || []).find(c => c.nick === 'LCS10').has_token);

  console.log('\n=== src= ile gelen kart ===');
  await p.evaluate(async () => {
    await fetch('/api/webhook/sensor?influx_name=MOCK_PRESSURE_P1&name=Basinc 100ms');
    await fetch('/api/webhook/sensor?src=LCS10&influx_name=MOCK_PRESSURE_P1&name=Basinc 10ms');
    const j = await fetch('/api/sensors').then(r => r.json()); window.applyPool(j.sensors);
  });
  await sleep(500);
  chk('iki ayri kart: MOCK_PRESSURE_P1 ve LCS10.MOCK_PRESSURE_P1',
      (await p.locator('[data-sid="MOCK_PRESSURE_P1"]').count()) === 1 &&
      (await p.locator('[data-sid="LCS10.MOCK_PRESSURE_P1"]').count()) === 1);
  chk('LCS10 kartinda baglanti etiketi', (await p.locator('[data-sid="LCS10.MOCK_PRESSURE_P1"] .contag').textContent()) === 'LCS10');
  chk('main kartinda baglanti etiketi yok', (await p.locator('[data-sid="MOCK_PRESSURE_P1"] .contag').count()) === 0);
  const vals = await p.evaluate(() => fetch('/api/last?sensors=' + encodeURIComponent('MOCK_PRESSURE_P1,LCS10.MOCK_PRESSURE_P1,main.MOCK_PRESSURE_P1'))
    .then(r => r.json()).then(j => j.values));
  chk('ikisi de veri dondurur (+ main. oneki)', Object.values(vals).every(v => v != null && isFinite(v)), vals);

  console.log('\n=== Formul ve ad uyarisi ===');
  await p.click('#newBtn');
  await p.locator('#poolList .scard.draft .nmi').fill('Fark');
  await p.locator('#poolList .scard.draft .fxi').fill('=LCS10.MOCK_PRESSURE_P1 - MOCK_PRESSURE_P1');
  await p.locator('#poolList .scard.draft .fxi').press('Enter');
  await sleep(800);
  await p.evaluate(() => window.alarmWatch());
  await sleep(900);
  chk('baglantilar arasi formul deger uretti', await p.evaluate(() => {
    const v = window.LASTVAL.CALC_FARK; return v != null && isFinite(v); }));
  await p.click('#newBtn');
  await p.locator('#poolList .scard.draft .fxi').fill('HIZ10');
  await sleep(1200);
  const w = await p.locator('#poolList .scard.draft .fxv').textContent();
  chk('olmayan ad icin uyari ("main baglantisinda yok")', /HIZ10: main baglantisinda yok/.test(w), w);
  await p.keyboard.press('Escape');

  /* temizlik: baslangictaki baglanti listesine don */
  await p.evaluate(async (o) => {
    await fetch('/api/config', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ connections: o.connections }) });
    await fetch('/api/sensors/clear', { method: 'POST' });
  }, orig);
  chk('sayfada JS hatasi yok', errs.length === 0, errs);

  console.log('\n' + '='.repeat(64));
  console.log('BAGLANTI ARAYUZ TESTI:  ' + PASS.length + ' gecti,  ' + FAIL.length + ' kaldi');
  if (FAIL.length) FAIL.forEach(f => console.log('   KALAN: ' + f));
  console.log('='.repeat(64));
  await b.close();
  process.exit(FAIL.length ? 1 : 0);
})();
