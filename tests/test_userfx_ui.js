/* ==========================================================================================
   KULLANICI FONKSIYONLARI (arayuz): "f Formuller" penceresi -- fonksiyon/sabit tanimlama,
   canli kontrol, deneme, kartlarda kullanim, sabit degisince yeniden hesap, ad degisiminde
   formullerin yeniden yazilmasi, silme uyarisi, yardim listesi.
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
  const errs = [], dialogs = [];
  p.on('pageerror', e => { errs.push(e.message); console.log('  !! PAGE ERROR: ' + e.message); });
  p.on('dialog', d => { dialogs.push(d.message()); d.accept(); });
  await p.goto('http://127.0.0.1:8989', { waitUntil: 'domcontentloaded' });
  await sleep(1000);
  /* temiz baslangic */
  await p.evaluate(async () => {
    await fetch('/api/sensors/clear', { method: 'POST' });
    const d = await fetch('/api/userfx').then(r => r.json());
    for (const k of Object.keys(d.functions)) await fetch('/api/userfx/function/' + k, { method: 'DELETE' });
    for (const k of Object.keys(d.constants)) await fetch('/api/userfx/constant/' + k, { method: 'DELETE' });
    window.applyPool([]);
    window.applyUserFx({ functions: {}, constants: {} });
  });
  const calc = src => p.evaluate(s => {
    const c = window.fxCompile(s);
    if (c.err) return 'ERR ' + c.err;
    return window.fxRun(c.ast, () => 0, null);     /* sensorler 0 */
  }, src);

  console.log('\n=== Pencere ===');
  await p.click('#ufxBtn');
  await sleep(200);
  chk('pencere acildi, aciklama gorunur', await p.locator('#ufxMask').isVisible() && await p.locator('#ufxIntro').isVisible());

  console.log('\n=== Sabit ===');
  await p.click('#ufxNewCo');
  await p.fill('#ufxCoName', 'K_POMPA');
  await p.fill('#ufxCoVal', '0,5');
  await p.fill('#ufxCoUnit', 'bar');
  chk('canli kontrol tamam', /tamam/.test(await p.textContent('#ufxCoChk')));
  await p.click('#ufxCoSave');
  await sleep(400);
  let srv = await p.evaluate(() => fetch('/api/userfx').then(r => r.json()));
  chk('sunucuya kaydedildi (virgul -> nokta)', srv.constants.K_POMPA && srv.constants.K_POMPA.value === 0.5, srv.constants);
  chk('listede gorunur', /K_POMPA = 0.5 bar/.test(await p.textContent('#ufxCoList')));
  chk('formulde kullanilir: K_POMPA*4 = 2', await calc('K_POMPA*4') === 2);
  await p.fill('#ufxCoVal', 'abc');
  chk('sayi olmayan deger -> hata', /sayi olmali/.test(await p.textContent('#ufxCoChk')));
  await p.fill('#ufxCoVal', '0.5');

  console.log('\n=== Fonksiyonlar ===');
  await p.click('#ufxNewFn');
  chk('yeni fonksiyona otomatik ad onerilir', /^f\d+\(x\)$/.test(await p.inputValue('#ufxSig')), await p.inputValue('#ufxSig'));
  await p.fill('#ufxSig', 'g(y)');
  await p.fill('#ufxBodyTx', 'y * K_POMPA');
  await sleep(300);
  chk('g: kontrol tamam, sensor okumaz', /tamam.*sensor okumaz/.test(await p.textContent('#ufxChk')), await p.textContent('#ufxChk'));
  await p.click('#ufxSave');
  await sleep(400);

  await p.click('#ufxNewFn');
  await p.fill('#ufxSig', 'sqrt(x)');
  await p.fill('#ufxBodyTx', 'x');
  await sleep(300);
  chk('yerlesik ad reddedilir', /yerlesik/.test(await p.textContent('#ufxChk')));
  await p.fill('#ufxSig', 'f(x, y=2, z)');
  await sleep(300);
  chk('varsayilansiz parametre sonra gelemez', /varsayilanli olanlardan once/.test(await p.textContent('#ufxChk')));
  await p.fill('#ufxSig', 'f(x, y=2, z=0)');
  await p.fill('#ufxBodyTx', 'x + y*x + ');
  await sleep(300);
  chk('bozuk govde -> hata', /^!/.test(await p.textContent('#ufxChk')), await p.textContent('#ufxChk'));
  await p.fill('#ufxBodyTx', 'x + y*x + MOCK_A*0 - ');
  await p.fill('#ufxPick', 'g(y)');
  await p.fill('#ufxPick', '');
  await p.evaluate(() => { const t = document.getElementById('ufxBodyTx'); t.selectionStart = t.selectionEnd = t.value.length; });
  await p.fill('#ufxPick', 'K_POMPA');
  await p.click('#ufxPickBtn');
  await sleep(300);
  chk('sensor ekle imlece yazar', (await p.inputValue('#ufxBodyTx')) === 'x + y*x + MOCK_A*0 - K_POMPA', await p.inputValue('#ufxBodyTx'));
  await p.fill('#ufxBodyTx', 'x + y*x + MOCK_A*0 - g(y)');
  await sleep(300);
  const ck = await p.textContent('#ufxChk');
  chk('kontrol: okudugu sensor MOCK_A, kullanilmayan z', /MOCK_A/.test(ck) && /kullanilmayan parametre: z/.test(ck), ck);
  await p.fill('#ufxTry', 'f(10, 3)');
  await p.click('#ufxTryBtn');
  await sleep(800);
  chk('Dene: f(10,3) = 10+30+0-1.5 = 38.5', /^= 38\.5/.test(await p.textContent('#ufxTryOut')), await p.textContent('#ufxTryOut'));
  chk('Dene kaydetmez', !(await p.evaluate(() => 'f' in window.USERFX.functions)));
  await p.fill('#ufxSig', 'f(x, y=2)');
  await p.click('#ufxSave');
  await sleep(400);
  chk('kaydedildi mesaji', /kaydedildi/.test(await p.textContent('#ufxMsg')));
  chk('f(10,3) = 38.5', await calc('f(10,3)') === 38.5);
  chk('varsayilan: f(10) = 10+20-1 = 29', await calc('f(10)') === 29);
  chk('buyuk harfle cagri: F(10) = 29', await calc('F(10)') === 29);
  chk('eksik arguman -> hata', /x verilmedi/.test(await calc('f()')));

  await p.click('#ufxNewFn');
  await p.fill('#ufxSig', 'h(a) = a*2');
  await p.fill('#ufxBodyTx', '');
  await p.click('#ufxSave');
  await sleep(400);
  srv = await p.evaluate(() => fetch('/api/userfx').then(r => r.json()));
  chk('tek satir yazim "h(a) = a*2" kabul', srv.functions.h && srv.functions.h.body === 'a*2', srv.functions.h);

  console.log('\n=== Kartlarda kullanim ===');
  await p.evaluate(async () => {
    await fetch('/api/webhook/sensor?influx_name=CALC_A&name=A&expr=' + encodeURIComponent('f(MOCK_A, 3)'));
    await fetch('/api/webhook/sensor?influx_name=CALC_B&name=B&expr=' + encodeURIComponent('g(2) + K_POMPA'));
    const j = await fetch('/api/sensors').then(r => r.json()).catch(() => null);
    if (j && j.sensors) window.applyPool(j.sensors);
  });
  await sleep(600);
  chk('karttaki formul hatasiz', await p.evaluate(() => !window.fxCompile(window.exprOf('CALC_A')).err));
  chk('CALC_B = g(2)+K_POMPA = 1.5', await calc('g(2) + K_POMPA') === 1.5);

  console.log('\n=== Sabit degisince her yerde ===');
  await p.click('#ufxCoList .uit');
  await p.fill('#ufxCoVal', '1');
  await p.click('#ufxCoSave');
  await sleep(400);
  chk('g(2) + K_POMPA = 3 (yeni deger)', await calc('g(2) + K_POMPA') === 3);

  console.log('\n=== Ad degisimi ===');
  await p.click('#ufxFnList .uit[data-name="g"]');
  chk('kullanim yerleri gosterilir', /CALC_B/.test(await p.textContent('#ufxUses')) && /f/.test(await p.textContent('#ufxUses')),
      await p.textContent('#ufxUses'));
  await p.fill('#ufxSig', 'gg(y)');
  await p.click('#ufxSave');
  await sleep(600);
  srv = await p.evaluate(() => fetch('/api/userfx').then(r => r.json()));
  chk('g -> gg', srv.functions.gg && !srv.functions.g, Object.keys(srv.functions));
  chk('f govdesi guncellendi', srv.functions.f.body === 'x + y*x + MOCK_A*0 - gg(y)', srv.functions.f.body);
  const pool = await p.evaluate(() => fetch('/api/sensors').then(r => r.json()).catch(() => null));
  const exprB = await p.evaluate(() => window.exprOf('CALC_B'));
  chk('kart formulu guncellendi (ekranda)', exprB === 'gg(2) + K_POMPA', exprB);
  if (pool && pool.sensors) {
    const rb = pool.sensors.find(s => s.sensor_id === 'CALC_B');
    chk('kart formulu guncellendi (sunucuda)', rb && rb.expr === 'gg(2) + K_POMPA', rb);
  }
  await p.click('#ufxCoList .uit');
  await p.fill('#ufxCoName', 'KP');
  await p.click('#ufxCoSave');
  await sleep(600);
  srv = await p.evaluate(() => fetch('/api/userfx').then(r => r.json()));
  chk('sabit adi degisti, govde guncellendi', srv.constants.KP && srv.functions.gg.body === 'y * KP', srv.functions.gg);
  chk('kart: gg(2) + KP', await p.evaluate(() => window.exprOf('CALC_B')) === 'gg(2) + KP');

  console.log('\n=== Yardim ===');
  await p.keyboard.press('Escape');
  await sleep(200);
  chk('Esc pencereyi kapatir', !(await p.locator('#ufxMask').isVisible()));
  await p.click('text=? Yardim');
  await p.fill('#helpQ', 'gg');
  await sleep(200);
  chk('yardimda kullanici fonksiyonu listelenir', /gg\(y\)/.test(await p.textContent('#helpBody')));
  await p.click('#helpModal >> text=Kapat');

  console.log('\n=== Silme ===');
  await p.click('#ufxBtn');
  await p.click('#ufxFnList .uit[data-name="gg"]');
  dialogs.length = 0;
  await p.click('#ufxDel');
  await sleep(500);
  chk('silmede kullanim uyarisi', dialogs.length === 1 && /CALC_B/.test(dialogs[0]) && /f/.test(dialogs[0]), dialogs);
  srv = await p.evaluate(() => fetch('/api/userfx').then(r => r.json()));
  chk('silindi', !srv.functions.gg);
  chk('kullanan formul artik hata verir', /^ERR/.test(String(await calc('f(1)'))));

  console.log('\n=== Kaydedilmemis degisiklik ===');
  await p.click('#ufxFnList .uit[data-name="h"]');
  await p.fill('#ufxBodyTx', 'a*3');
  dialogs.length = 0;
  await p.click('#ufxFnList .uit[data-name="f"]');
  chk('baska kayda gecerken sorar', dialogs.length === 1 && /Kaydedilmemis/.test(dialogs[0]), dialogs);

  chk('sayfa hatasi yok', errs.length === 0, errs);
  /* temizlik */
  await p.evaluate(async () => {
    await fetch('/api/sensors/clear', { method: 'POST' });
    const d = await fetch('/api/userfx').then(r => r.json());
    for (const k of Object.keys(d.functions)) await fetch('/api/userfx/function/' + k, { method: 'DELETE' });
    for (const k of Object.keys(d.constants)) await fetch('/api/userfx/constant/' + k, { method: 'DELETE' });
  });
  await b.close();
  console.log('\n' + '='.repeat(62));
  console.log('KULLANICI FONKSIYONU ARAYUZ TESTI:  ' + PASS.length + ' gecti,  ' + FAIL.length + ' kaldi');
  console.log('='.repeat(62));
  process.exit(FAIL.length ? 1 : 0);
})();
