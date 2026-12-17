/* ==========================================================================================
   ADS (arayuz): ADS penceresi -- PLC / degisken ekleme, canli durum, Test, hata ipucu,
   kart ekleme, formulde PLC.AD, ad uyarisi, takma ad cakismasi. Gercek PLC yok:
   AMS NetID yerine "mock" (sentetik), adinda YOK gecen sembol 1808 verir.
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
  const p = await b.newPage({ viewport: { width: 1500, height: 950 } });
  const errs = [], dialogs = [];
  p.on('pageerror', e => { errs.push(e.message); console.log('  !! PAGE ERROR: ' + e.message); });
  p.on('dialog', d => { dialogs.push(d.message()); d.accept(); });
  await p.goto('http://127.0.0.1:8989', { waitUntil: 'domcontentloaded' });
  await sleep(1000);
  await p.evaluate(async () => {
    await fetch('/api/sensors/clear', { method: 'POST' });
    await fetch('/api/ads', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{"plcs":[],"vars":[]}' });
    window.applyPool([]);
  });
  const plc = '#adsPlcBody .aplc:last-child', vr = '#adsVarBody .avar:last-child';

  console.log('\n=== Pencere + dogrulama ===');
  await p.click('#adsBtn');
  await sleep(300);
  chk('pencere acildi, bos', await p.locator('#adsMask').isVisible() && (await p.locator('#adsPlcBody tr').count()) === 0);
  await p.click('#adsAddPlc');
  chk('yeni PLC satiri varsayilan port 851 / 100 ms', (await p.inputValue(plc + ' .aport')) === '851' &&
      (await p.inputValue(plc + ' .arate')) === '100');
  await p.fill(plc + ' .anick', 'PLC');
  await p.fill(plc + ' .anetid', '169.254.1');
  await p.click('#adsSave');
  await sleep(300);
  chk('gecersiz NetID -> mesaj', /NetID/.test(await p.textContent('#adsMsg')), await p.textContent('#adsMsg'));
  await p.fill(plc + ' .anetid', 'mock');

  console.log('\n=== Degiskenler ===');
  await p.click('#adsAddVar');
  chk('degisken satirinda PLC secili', (await p.inputValue(vr + ' .aplcsel')) === 'PLC');
  await p.fill(vr + ' .aalias', 'XYZSD');
  await p.fill(vr + ' .asym', 'MAIN.fTemp');
  await p.click(vr + ' .aadd');
  await sleep(200);
  chk('kaydetmeden kart eklenmez', /Once Kaydet/.test(await p.textContent('#adsMsg')));
  await p.click(vr + ' .atest');
  await sleep(600);
  chk('Test (kaydetmeden) degeri gosterir', /^\d/.test((await p.textContent(vr + ' .aval')).trim()), await p.textContent(vr + ' .aval'));
  await p.click('#adsAddVar');
  await p.fill(vr + ' .aalias', 'BASINC');
  await p.fill(vr + ' .asym', 'GVL.YOK_bu');
  await p.click(vr + ' .atest');
  await sleep(600);
  chk('olmayan sembol -> bulunamadi + 1808 ipucu', /bulunamadi/.test(await p.textContent(vr + ' .aval')) &&
      /1808/.test(await p.locator(vr + ' .aval').getAttribute('title')));
  await p.click('#adsSave');
  await sleep(1800);
  chk('kaydedildi', /Kaydedildi/.test(await p.textContent('#adsMsg')), await p.textContent('#adsMsg'));
  chk('durum: RUN', /RUN/.test(await p.textContent(plc + ' .ast')), await p.textContent(plc + ' .ast'));
  await sleep(8500);                                         /* Test sonucu gosterimi biter, canli durum gelir */
  const v1 = (await p.textContent('#adsVarBody .avar:first-child .aval')).trim();
  await sleep(1500);
  const v2 = (await p.textContent('#adsVarBody .avar:first-child .aval')).trim();
  chk('canli deger akiyor', /^\d/.test(v1) && v1 !== v2, [v1, v2]);
  chk('hatali sembol satiri: hata', /hata/.test(await p.textContent('#adsVarBody .avar:last-child .aval')));

  console.log('\n=== PLC test (calismayan PLC) ===');
  await p.click('#adsAddPlc');
  await p.fill(plc + ' .anick', 'PLC2');
  await p.fill(plc + ' .anetid', '5.1.2.3.1.1');
  await p.click(plc + ' .atest');
  await sleep(2500);
  const msg = await p.textContent('#adsMsg');
  chk('ulasilamayan PLC -> Turkce ipucu', /PLC2: /.test(msg) && /(ROUTE|router|pyads|Zaman)/.test(msg), msg);
  await p.click(plc + ' .adel');

  console.log('\n=== Kart + formul ===');
  await p.click('#adsVarBody .avar:first-child .aadd');
  await sleep(800);
  chk('kart eklendi mesaji', /PLC\.XYZSD sol panele eklendi/.test(await p.textContent('#adsMsg')));
  chk('havuzda PLC.XYZSD', await p.evaluate(() => window.POOL.some(s => s.sensor_id === 'PLC.XYZSD')));
  dialogs.length = 0;
  await p.keyboard.press('Escape');
  await sleep(200);
  chk('Esc kapatir (degisiklik yok -> sormaz)', !(await p.locator('#adsMask').isVisible()) && dialogs.length === 0, dialogs);
  chk('kartta baglanti etiketi PLC', /PLC/.test(await p.evaluate(() => {
    const c = document.querySelector('.scard[data-sid="PLC.XYZSD"] .contag') || document.querySelector('.contag');
    return c ? c.textContent : '';
  })));
  const last = await p.evaluate(() => fetch('/api/last?sensors=PLC.XYZSD').then(r => r.json()));
  chk('/api/last PLC.XYZSD sayi', typeof last.values['PLC.XYZSD'] === 'number', last);
  const data = await p.evaluate(() => fetch('/api/data?sensors=PLC.XYZSD&range=5m').then(r => r.json()));
  chk('/api/data PLC.XYZSD noktalari', data.points >= 1 && data.series['PLC.XYZSD'].some(v => v != null), data.points);
  chk('formulde PLC.XYZSD*2 derlenir, bagimlilik dogru', await p.evaluate(() => {
    const c = window.fxCompile('PLC.XYZSD*2'); return !c.err && c.deps.join() === 'PLC.XYZSD';
  }));
  const warn = await p.evaluate(async () => {
    const card = document.createElement('div'); card.innerHTML = '<div class="fxv"></div>';
    window.nameCheck(card, ['PLC.NOPE', 'PLC.XYZSD']);
    await new Promise(r => setTimeout(r, 900));
    return card.querySelector('.fxv').textContent;
  });
  chk('ad uyarisi: PLC.NOPE tanimli degil, PLC.XYZSD sorunsuz', /PLC\.NOPE: ADS PLC icin tanimli degil/.test(warn) && !/XYZSD/.test(warn), warn);

  console.log('\n=== Kaydedilmemis degisiklik ===');
  await p.click('#adsBtn');
  await sleep(300);
  await p.fill('#adsVarBody .avar:first-child .asym', 'MAIN.fTemp2');
  dialogs.length = 0;
  await p.click('#adsModal >> text=Kapat');
  chk('kapatirken sorar', dialogs.length === 1 && /Kaydedilmemis/.test(dialogs[0]), dialogs);

  console.log('\n=== Takma ad cakismasi (Ayarlar) ===');
  const res = await p.evaluate(async () => {
    const c = await fetch('/api/config').then(r => r.json());
    const conns = c.connections.map(x => Object.assign({}, x));
    conns.push({ nick: 'plc', kind: 'influx1', url: 'http://x:8086', db: 'd', measurement: 'telemetry', main: false });
    const r = await fetch('/api/config', { method: 'POST', headers: { 'Content-Type': 'application/json' },
                                           body: JSON.stringify({ connections: conns }) });
    return [r.status, (await r.json()).detail];
  });
  chk('Influx baglantisi ADS takma adini alamaz', res[0] === 400 && /ADS/.test(res[1]), res);

  chk('sayfa hatasi yok', errs.length === 0, errs);
  await p.evaluate(async () => {
    await fetch('/api/sensors/clear', { method: 'POST' });
    await fetch('/api/ads', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{"plcs":[],"vars":[]}' });
  });
  await b.close();
  console.log('\n' + '='.repeat(62));
  console.log('ADS ARAYUZ TESTI:  ' + PASS.length + ' gecti,  ' + FAIL.length + ' kaldi');
  console.log('='.repeat(62));
  process.exit(FAIL.length ? 1 : 0);
})();
