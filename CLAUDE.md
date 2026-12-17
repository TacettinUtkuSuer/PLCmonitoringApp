# Bench Monitor: AI devir notu

Bu dosya, projeye yeni katılan bir yapay zekâ asistanı (Claude Code vb.) ya da geliştirici için yazıldı. Önce bunu oku.
Kullanıcı Türkçe konuşuyor ve kısa, net cevap istiyor. Formülleri LaTeX ile gösterin.

## Proje ne?

Endüstriyel test tezgâhı için canlı izleme paneli. Tek dosya: `main.py` (~4950 satır).

- Backend: Python 3.11, FastAPI + uvicorn, port **8989** (`BENCHMONITOR_PORT` ortam değişkeniyle değişir, `get_port()`), `python main.py` ile başlar.
- Veri kaynağı: InfluxDB **1.x**, InfluxQL, HTTP `GET {url}/query?db=..&q=..`. Uygulama veri yazmaz, sadece okur.
- Frontend: HTML/CSS/JS `main.py` içinde `INDEX_HTML` string'i olarak gömülü. uPlot API'si ile uyumlu kendi çizim motoru var, CDN gerekmez. `vendor/` içine gerçek `uPlot.iife.min.js` + `uPlot.min.css` konursa onlar tercih edilir.
- Ekranlar arası canlı senkron: WebSocket `/ws` (sensör havuzu değişince tüm ekranlar F5'siz güncellenir).
- Bağımlılıklar: `requirements.txt`.

## main.py bölümleri

| # | Bölüm | Satır (yaklaşık) |
|---|---|---|
| 1 | CONFIGURATION: `config.json` okuma/yazma, `DEFAULT_CONFIG` | 35 |
| 2 | IN-MEMORY STATE: sensör havuzu (`state["pool_sensors"]`) | 86 |
| 3 | DYNAMIC DOWNSAMPLING: aralığa göre `GROUP BY time()` seçimi | 176 |
| 4 | ISO 8601 → epoch | 236 |
| 5 | INFLUXQL CLIENT: `build_influxql`, `influx_query`, `sensor_source`, `group_by_source` | 279 |
| 5b | GLOBAL PRESET deposu (`presets.json`) | 352 |
| 6 | WEBSOCKET HUB | 388 |
| 7 | EMBEDDED FRONTEND (`INDEX_HTML`) | 434 |
| 8 | FASTAPI APP: tüm uç noktalar | 4211 |
| 9 | ENTRYPOINT: dosya loglama (donmuş mod) + `uvicorn.run(..., port=get_port())` | 4960 |

## Veritabanı bağlantıları (birden fazla InfluxDB, Influx 1 ve 2)

- **main** bağlantı eski alanlarda (`influx_url`, `db`, `measurement`, `username`, `password`) + `main_nick` (isteğe bağlı), `main_kind` (`influx1`|`influx2`), `token`. **Ek bağlantılar** `CONFIG["connections"]`: `{nick, kind, url, db, measurement, username, password, token}`. Ayarlar penceresi tam listeyi (biri `main: true`) gönderir; `apply_connections` doğrular (takma ad `^[A-Za-z][A-Za-z0-9_]{0,23}$`, `main`/`base` ayrılmış, tekrar yok, tam bir main) ve main'i eski alanlara yazar.
- **Ad çözümleme** `resolve_sid(sid)` → (bağlantı, alan): `LCS10.AKS` → LCS10/AKS; `main.X`, `base.X`, main'in takma adı → main; önek tanımlı bir takma ad değilse ad olduğu gibi main'de aranır (noktalı eski adlar bozulmaz). `field_of`, `sensor_source` buna dayanır; sorguda `last("AKS") AS "LCS10.AKS"`.
- **Kart kimliği** `canonical_sid(ad, src)`: main → öneksiz (`AKS`), diğerleri `TAKMA.alan`. Webhook'ta isteğe bağlı `src=` (bilinmeyen → 400). Kartta bağlantı etiketi (`.contag`).
- **Kimlik bilgisi**: `influx_query(q, url, db)` imzası aynı (testler buna bağlı); kullanıcı/şifre ya da Influx 2 `Authorization: Token` `conn_for(url, db)` ile bulunur. Influx 2 v1 uyumluluk ucu `/query` kullanılır → bucket için DBRP eşlemesi gerekir; `POST /api/connections/test` (ping + `SHOW MEASUREMENTS`) eksikse komutu söyler.
- **Şifre/token tarayıcıya gitmez**: `GET /api/config` → `has_password`/`has_token`; boş gönderilen eski değeri korur, `clear_password`/`clear_token` siler.
- **Ad uyarısı**: `GET /api/resolve?names=` (alan listesi `SHOW FIELD KEYS`, 60 sn önbellek) → yoksa kartın altında "X: main bağlantısında yok -- LCS10.X yazın" (`nameCheck`, engellemez).
- **Kartlar diske kaydedilir**: `pool.json` (veri klasörü; `BENCHMONITOR_POOL_FILE` ile değişir, testler geçici dosya kullanır). Her değişiklik `publish_pool()` (kaydet + WS yayını); açılışta `load_pool()`.

## Ayarlar (`config.json`, `main.py` yanında)

`influx_url` (varsayılan `http://10.10.2.6:8086`), `db` (`lc_100`), `measurement` (`telemetry`), `username`, `password`, `refresh_ms` (min 250).
Arayüzde "InfluxDB Bağlantı Ayarları" penceresinden değiştirilir. Bunlar **varsayılan** değerlerdir: her sensör kendi `influx_url` / `db` / `measurement` değerini taşıyabilir (üçü birbirinden bağımsız; boş olan genel ayardan gelir).
`config.json`, `presets.json`, `materials.json`, `pool.json`, `userfx.json` ve `ads.json` **asla repoya girmemeli** (şifre içerebilir) → `.gitignore`'da.

## Sorgular

- Grafik `/api/data`: `SELECT last("P1") AS "P1", ... FROM "<meas>" WHERE time > now() - <range> GROUP BY time(<ivl>) fill(none)`
- Canlı/alarm `/api/last`: `SELECT last("P1") AS "P1" FROM "<meas>" WHERE time > now() - 10m`
- InfluxDB istekleri **tek, paylaşılan** `httpx.AsyncClient` ile yapılır (`http_client()`, keep-alive). Her sorguda yeni istemci açmak ~50 ms sürüyor ve event loop'u bloke ediyordu (ölçüm: istek başına ort. 255 → 32 ms).
- Aynı (url, db, measurement) üçlüsünü paylaşan sensörler tek sorguda; farklı kaynaklar ayrı sorgu, ortak zaman ekseninde birleştirilir. Bir kaynak düşerse diğerleri çalışır, hata `error` alanında döner.
- `MOCK_*` sensörler InfluxDB'ye gitmez, sentetik dalga üretir.

## Önemli uç noktalar

- `GET /api/webhook/sensor?influx_name=P1&name=Pompa&unit=Bar&min=0&max=250[&db=..&measurement=..&influx_url=..&expr=..]` (gövdesiz, tarayıcıdan yazılabilir; parametre sırası önemsiz). Boş değer (`db=`) o geçersiz kılmayı kaldırır.
- `GET /api/webhook/sensors?s=...` toplu: **isimli** (önerilen, sıra/sayı serbest) `influx_name=P1|unit=Bar|src=LCS10|wmax=9`; bilinmeyen alan → kayıt atlanır + `errors`. **Eski sıralı** yazım (`P1|Pompa|Bar|0|250|db|meas|url`) geriye uyum için çalışır (`parse_bulk_entry`). Tekli webhook zaten sıra/sayı bağımsız; `src=` her ikisinde de var.
- `/api/sensors/{id}/limits`, `/source`, `/expr`, `/rename` (POST JSON `{to,name,unit,expr,exprs}`: kimliği yerinde değiştirir, sıra/eşik/kaynak korunur; `exprs` = aynı istekte güncellenecek diğer formüller); `/api/sensors/order?ids=A,B,C` (sol panel sırası); `/api/sensors/bulk`, `/clear`; `/api/presets*`; `/api/config`; `/api/health`; `/ws`.

## Sol panel (kart havuzu)

- Sıra sunucudaki `pool_sensors` listesinin sırasıdır (tüm ekranlar aynı sırayı görür). HMI webhook'u ve preset yüklemesi sona ekler; arayüzden (`manual=1`) eklenen **yeni** kart en başa eklenir. Taslak kart da en üstte açılır.
- Kartlar sürükle-bırak ile sıralanır (`initPoolReorder`, `movePoolCard` → `/api/sensors/order`). Grafiğe bırakmak hâlâ seri ekler. Preset havuzu kartları yalnızca o ekranda sıralanır; bölümler arası taşıma yok.
- Preset kaydı ekrandaki sırayı saklar; yüklenince aynı kartlar webhook havuzunda da varsa onlar da o sıraya dizilir.

## Formül kartları (tarayıcıda değerlendirilir)

`=P1*2 + T3`, `sqrt`, `avg`, `if`, `coalesce`, `pi`, `[YAG-SIC]` (özel karakterli ad), **`ma(x, n)`** hareketli ortalama.
Hesap kartının değişken adı `CALC_<AD>` (`calcIdFor`). Kart adı değişince değişken adı da değişir (`changeCardId` → `/rename`) ve onu kullanan diğer formüller `fxRename` ile aynı anda yeniden yazılır; grafik serileri, renk, alarm bağlantısı taşınır. Düz kartlarda (InfluxDB alanı) ad sadece etikettir.
Formülde havuzda kartı **olmayan** bir ad (ör. `=P1 - P9`) hata değildir: InfluxDB alanı sayılır ve doğrudan okunur (`fxExternal`); sadece geçersiz ad (`fxBadNames`) hatadır.
`ma` penceresi **örnek sayısıdır**: grafikte 1 örnek = 1 GROUP BY kovası, alarmda 1 örnek = 1 yoklama (`refresh_ms`). Pencere dolana kadar boş; penceredeki boşluklar atlanır; iç içe kullanılabilir.
**Filtreler** (`fxState`, zaman damgasıyla çalışır → grafikte ve alarmda aynı davranır): `lpf(x, τ)` alçak geçiren 1. derece RC (τ saniye, $f_c = 1/(2\pi\tau)$, ilk örnekte y = x), `hpf(x, τ)` yüksek geçiren (ilk örnekte 0), `median(x, n)` ortanca (n örnek, spike siler), `deriv(x)` birim/s. τ ve n **sabit** olmalı (derlemede denetlenir). Durum `ctx.mem`'de düğüm başına, indeks ileri doğru doldurulur (O(n)); `ctx.time(i)` saniye: grafikte `j.t`, canlıda `FXSNAP[i].ts`. Önizlemede (ctx yok) boş döner. Grafikte yalnız görünen aralıkta hesaplandığından sol başta ~3τ ısınma olur.

**Kullanıcı fonksiyonları / sabitleri** (üst çubuk "ƒ Formuller", `userfx.json` veri klasöründe; `BENCHMONITOR_USERFX_FILE` ile değişir; WS `{"type":"userfx"}` → `applyUserFx`, `FXCACHE` temizlenir):
- `f(x, y=2) = gövde`: `fxParse` çağrıyı **derleme anında gövdeyle açar** (`ufxExpand`; parametre düğümleri `FXBIND` ile argüman AST'sine bağlanır, `FXSTACK` döngü yakalar). Böylece `ma`/`lpf` gibi durumlu filtreler, bağımlılık (`fxDeps`) ve alarm yoklaması ekstra kod olmadan çalışır. Fonksiyon adı harf duyarsız; sabit adı **tam** eşleşme (`ufxConst`) ve derlemede sayıya döner (sensörle aynı adlıysa sabit öncelikli).
- Ad kuralları iki tarafta: JS `ufxNameErr`, Python `ufx_name_error` (yerleşik `BUILTIN_FX`, `pi/e/main/base`, malzeme son eki `_dens/_cp/_dvis/_cond`, fonksiyon–sabit çakışması). **Yeni FXFUN eklenince `BUILTIN_FX`'e de eklenmeli** (`test_userfx.py` denetler).
- Uçlar: `GET /api/userfx`, `POST /api/userfx/function/{ad}` (`{params:[{name,default}], body, desc}`), `POST /api/userfx/constant/{ad}` (`{value, unit, desc}`), `DELETE /api/userfx/{function|constant}/{ad}`, `POST /api/userfx/rename` (`{kind, old, new, card_exprs, fn_bodies}`: yeniden yazımı tarayıcı `fxRename(..., 'call')` ile yapar, sunucu tek istekte uygular + `publish_pool`).
- Pencerede canlı kontrol (`ufxCheck`: parametreler 1'e bağlanıp derlenir; kullanılmayan parametre notu), "Dene" (`ufxTryRun`: taslakla, `/api/last` son değerleriyle, kaydetmeden), kullanım yerleri + silme uyarısı (`ufxUses`). Yardım penceresi kullanıcı tanımlılarını da listeler.

**Yardım penceresi** (üst çubuk "? Yardim"): `window.FXDOC` satırları `[grup, imza, açıklama, birim, örnek]` + `HELP_RULES`; arama kutusu, Esc kapatır. **Yeni bir FXFUN eklenince FXDOC'a satır eklenmeli**: `test_help.js` FXFUN'daki her adın FXDOC'ta olduğunu denetler.

## Beckhoff ADS (TwinCAT, **salt okuma**; bölüm 5e)

- `ads.json` (veri klasörü; `BENCHMONITOR_ADS_FILE`): `{"plcs":[{nick, netid, port, ip, rate_ms, window_min}], "vars":[{plc, alias, symbol}]}`. `validate_ads` doğrular: takma ad `NICK_RE`, `main/base` ve **InfluxDB takma adlarıyla çakışamaz** (ters yönde `apply_connections` da reddeder), NetID 6 sayı ya da `mock`, port 1..65535, periyot 20..60000 ms, pencere 1..1440 dk, `PLC.alias` tekil.
- `AdsManager` (`ADS`) PLC başına bir `AdsPoller` iplliği: **tek bağlantı** (`io_lock`; Test de aynı bağlantıyı kullanır), `read_list_by_name` toplu okuma, 1→10 sn geri çekilmeli yeniden bağlanma, 2 sn'de bir `read_state` (5 = RUN). Değişmeyen PLC'nin iplliği/tamponu yeniden yapılandırmada korunur (`sig()`).
- Tek hatalı sembol (1808) toplu okumayı düşürür → tek tek denenip `bad`'e ayrılır, 30 sn'de bir yeniden denenir; diğerleri okunmaya devam eder.
- `AdsRing`: ortak zaman dizisi + değişken başına `array('d')` (2 saat × 100 ms ≈ 0,6 MB/değişken; üst sınır `ADS_MAX_SAMPLES`). `bucketed(alias, t0, ivl)` InfluxQL `last()` + `GROUP BY time()` ile aynı mutlak kova hizası → `/api/data` Influx serileriyle aynı eksende birleşir. `/api/last` bayat değeri (>max(10 sn, 50×periyot)) boş döndürür.
- Ad çözümleme: `ADS.lookup("plc.xyzsd")` → (`PLC`, `XYZSD`) (harf duyarsız); `canonical_sid` `src=PLC` için `PLC.alias`; `/api/resolve` `kind:"ads"`. Formül/kart tarafında ek kod yok (noktalı ad zaten geçerli). WS `{"type":"ads", nicks, vars}` → `window.ADSINFO` (kart etiketi `connOf`).
- Uçlar: `GET/POST /api/ads`, `GET /api/ads/status` (bağlantı, RUN, gerçek periyot, son değerler, hatalı semboller + ipucu), `POST /api/ads/test` (kaydetmeden: bağlan + `read_state` + `get_symbol().read()`; **yazmaz**). `ads_hint`: pyads yok, TcAdsDll yok, ADS 6/7 → route, 1808 → sembol yolu, 1861/zaman aşımı → TCP 48898.
- pyads **yalnız okuma iplliğinde** yüklenir (`requirements.txt` + `derle.bat --hidden-import pyads`); yoksa ya da TcAdsDll yoksa uygulamanın geri kalanı etkilenmez. `netid = "mock"` pyads'sız sentetik dalga (testler); adında `YOK` geçen sembol 1808 verir. `test_ads.py` ADS kodunda `write_*` çağrısı olmadığını da denetler.
- Gerçek PLC ile **denenmedi** (bu ortamda yok): Linux'ta pyads ayrıca yerel AMS NetID/route ister; hedef Windows + TwinCAT router.

## Alarm: iki kademe (UYARI + ALARM)

- Sensör başına iki eşik çifti: **ALARM** `amin`/`amax` (kırmızı; `beep`: iki kez yükselen 700→1700 Hz testere+kare siren, tanh distorsiyon, her 1 sn — atonal, korkutucu) ve **UYARI** `wmin`/`wmax` (sarı; `chime`: 988 Hz üçgen dalga "ding-ding" zil + oktav harmonik, her 2,5 sn — melodik). İkisi de `sndOut` (kompresör) üzerinden tam ses seviyesinde çalar. Kartta iki satır: ALARM (`.lo/.hi`) ve UYARI (`.wlo/.whi`, `.lrow.wrow`).
- `levelOf(sid, v)`: 2 = alarm eşiği dışında, 1 = uyarı eşiği dışında, 0 = normal; **ALARM önceliklidir**. `isOut` = seviye 2 (geriye uyum). Her kademenin kendi tutma sayacı var (`ALARM_TO`, `WARN_TO`, 3 sn). `ALARM` = kırmızılar, `WARN` = yalnız sarılar; `syncBeep` sesi seçer (`ALMODE`). Alarm tutması bitince değer hâlâ uyarı bölgesindeyse sarıya düşer.
- Grafikte ALARM eşiği kırmızı uzun kesikli, UYARI eşiği sarı kısa kesikli çizgi.
- API: `/api/sensors/{id}/limits?min=&max=&wmin=&wmax=`, webhook ve bulk'ta `wmin`/`wmax`; preset `wmin`/`wmax` taşır.

## Eğim / eğilim aracı (grafik başına)

- Grafik başlığında "Egim" düğmesi → seçim modu (imleç `copy`). Veri noktasına tıklanır, imleç en yakın noktaya yapışır (`fitNearest`, 28 px, tuval pikseliyle: MiniPlot ve gerçek uPlot'ta aynı). İlk nokta seriyi kilitler. En fazla 4 nokta; aynı noktaya tekrar tık kaldırır.
- 2 nokta: doğru + eğim (birim/dk ve birim/s). 3–4 nokta: hepsinden geçen polinom (Lagrange, normalize zaman; `fitModel`). Formül gösterilmez.
- Çizim `drawFit` (draw kancası): geçmiş soluk kesikli, seçilen aralık düz, **TAHMİN** (son noktanın sağı) belirgin kesikli + hafif mavi zemin. Görünen aralık verinin sonuna dayalıysa X ekseni %25 ileri uzatılır (`extendForFit`, canlıda her yenilemede). Rozet (`.fitbadge`): eğim/eğri + sağ kenardaki tahmin değeri + ✕.
- Seçim modunda tıklama/çift tık zoom'a gitmez (host'ta capture + stopPropagation); mod kapalıyken davranış aynı. Esc modu kapatır (çizim kalır), ✕ temizler, seri grafikten çıkarılırsa çizim kendiliğinden kalkar. Preset'e kaydedilmez.
- Maliyet: yalnızca seçim varken ~genişlik/3 noktada hesap; ölçüm grafik başına ~0,07 ms ek.

## Soğutucu: `r1233zde_satTemp(P)` / `r1233zde_satPre(T)`

- `P` [bar, **mutlak**] → doyma sıcaklığı [°C]. Gösterge basıncı için `r1233zde_satTemp(P1 + 1.01325)`. R1233zd(E) saf akışkan: doymuş sıvı = doymuş buhar sıcaklığı, tek fonksiyon.
- `r1233zde_satPre(T)`: T [°C] → doyma basıncı [bar, mutlak]; aynı tablonun tersi (ln P – 1/T doğrusal), CoolProp'a göre en kötü bağıl hata ~%0,004; aralık −64,13 … 165,71 °C, dışında boş.
- CoolProp'tan üretilmiş 400 noktalık tablo `main.py` içinde gömülü (`@@R1233ZDE_TABLE_BEGIN@@`); çalışma anında CoolProp **gerekmez**. Yenilemek: `pip install CoolProp && python tools/gen_r1233zde.py`. Ara değer: 1/T ile ln P doğrusal; CoolProp'a göre en kötü hata ~0,002 K. Aralık 0,01 bar – kritik basınç (35,83 bar); dışında sonuç boş.

## Malzeme tabloları (`materials.json`, veri klasöründe; tüm PC'ler ortak)

- Üst çubuk "Malzemeler" penceresi: CSV dosyası seç ya da yapıştır → sunucu doğrular (`parse_material_csv`) → kaydet. Değişiklik WS `{"type":"materials"}` ile tüm ekranlara gider.
- CSV başlığı ve **zorunlu birimler**: `temp [degC], dens [kg/m3], cp [J/kg·K], dvis [Pa·s], cond [W/m·K]` (sütun sırası serbest; `;` ayraç + ondalık virgül kabul; birim karşılaştırması `_unit_key` ile `·`/`.`/`*`/boşluk/Excel bozulması `Â·` toleranslı). Birim dönüşümü yapılmaz.
- Formülde `AD_dens(x)`, `AD_cp(x)`, `AD_dvis(x)`, `AD_cond(x)` (büyük/küçük harf önemsiz; `x` sayı, sensör ya da ifade). `temp` sütununda doğrusal ara değer (`matInterp`); tablo aralığı dışında sonuç **boş**. Malzeme yoksa derleme hatası "Malzeme bulunamadı". Malzeme listesi değişince `FXCACHE` temizlenir.
- Ad: harfle başlar, `A-Z a-z 0-9 _`, en fazla 32. Aynı ad (harf farkı dahil) üzerine yazar.
- Uçlar: `GET /api/materials`, `POST /api/materials/{ad}` (JSON `{csv, dry}`; `dry=true` sadece doğrular), `DELETE /api/materials/{ad}`.

## Sürüm kodu: `YY.AA.GG.N` (ör. `26.12.09.1`)

- `tools/version.py`: HEAD commit'inin Türkiye saatine göre (sabit UTC+3) günü + o gün `main`'in **ana zincirine** (`--first-parent`) giren kaçıncı değişiklik. PR/test çalıştırmaları ve dal commit'leri sayılmaz; aynı commit hep aynı numara. Tam geçmiş gerekir (CI `fetch-depth: 0`).
- Aynı numara her yerde: CI → `derle.bat <ver>` → `version.txt` pakete girer → `main.py` `read_version()` (`BENCHMONITOR_VERSION` > `_MEIPASS/version.txt` > `dev`) → `/api/meta.version`, `/api/health.app_version` (`version` alanı InfluxDB'nin), üst çubukta `#appver`, sekme başlığı. Inno: `OutputBaseFilename=kur-<ver>`, `AppVersion`, Windows uygulama listesi. GitHub: artifact `kur-<ver>`, her `main` derlemesinde Release `v<ver>` + `kur-<ver>.exe` (kalıcı). CI duman testi exe'nin bildirdiği sürümün beklenenle aynı olduğunu denetler.
- `python main.py` ile `dev` görünür. `derle.bat` sürüm verilmezse `tools\version.py`'den hesaplar.

## Testler (`tests/`)

Ortamda FastAPI olmadığında çalışsın diye shim'ler kullanıldı:
- `serve_test.py`: fastapi/pydantic/httpx/uvicorn için asgari shim kurar, **gerçek** `main.py`'yi stdlib http.server ile 8989'da servis eder. `python tests/serve_test.py [port]`
- `stub.py`: arayüzü test etmek için sahte (eski) sunucu; `serve_test.py` tercih edin.
- Python birim testleri: `python tests/test_backend.py` (95 test), `python tests/test_source.py` (47 test), `python tests/test_version.py` (8; geçici git deposunda gün sınırı / dal commit'leri), `python tests/test_conn.py` (47; çoklu bağlantı, sahte HTTP istemcisiyle), `python tests/test_userfx.py` (30; kullanıcı fonksiyonları, `BUILTIN_FX` = JS `FXFUN` eşliği), `python tests/test_ads.py` (44; ADS, `mock` PLC ile). Son durum: hepsi geçiyor.
- Tarayıcı testleri (Node + Playwright, sunucu 8989'da açık olmalı): `test_ui.js`, `test_fx.js` (126), `test_ma.js` (34), `test_alarm_regress.js` (25), `test_pool_order.js` (20, sıralama / yeni kart üstte / havuz dışı sensör / preset sırası), `test_alarm2.js` (39; iki kademe + `r1233zde_satTemp`), `test_fit.js` (27; eğim/eğri aracı, gerçek fare tıklamalarıyla), `test_conn_ui.js` (18; Ayarlar'da bağlantı, token gizliliği, `src=` kartları, ad uyarısı), `test_userfx_ui.js` (38; ƒ Formüller penceresi), `test_ads_ui.js` (23; ADS penceresi, `mock` PLC), `test_help.js` (32; yardım penceresi + filtreler + `satPre` + sürüm gösterimi; `BENCHMONITOR_VERSION=x serve_test.py` + `EXPECT_VERSION=x`), `test_materials.js` (31; WebSocket kontrolü olduğu için **gerçek** `python main.py` ile çalıştırın, shim WS desteklemez), `test.js`. Bilinen: `test_ui.js` alarm bölümü değerleri `/api/test/force` ile zorlar; bu uç yalnızca `stub.py`'de var, `serve_test.py` ile o bölüm rastgele MOCK dalgalarıyla koşar ve sonuç her çalıştırmada değişir (deterministik karşılıkları: `test_alarm_regress.js`, `test_alarm2.js`). `test.js` 7. bölümde önceden beri kalan hata var. `shot*.js` ekran görüntüsü alır → `tests/out/`.
- `demo_queries.py`: P1/T3/N5 için üretilen InfluxQL sorgularını yazdırır (InfluxDB'ye bağlanmaz).

Gerçek FastAPI kuruluysa doğrudan `python main.py` ile de test edilebilir.

## Neden Docker değil?

Hedef PC'de sanallaştırma/WSL kapalı olmak zorunda → Docker çalışmıyor. `Dockerfile` referans için duruyor.
GitHub Pages da olmaz: uygulama Python sunucusu, InfluxDB yerel ağda (HTTP, CORS yok).

## Windows paketleme (`derle.bat` → `Output\kur.exe`)

Hedef: çift tıklanan tek kurulum dosyası (`kur.exe`). Kimse yanlışlıkla kapatamamalı/silememeli.

- **`main.py` (donmuş mod):** `sys.frozen` iken veri klasörü `C:\ProgramData\BenchMonitor` (`BENCHMONITOR_DATA` ortam değişkeniyle değiştirilebilir); `config.json`, `presets.json`, `logs\benchmonitor.log` (5 MB × 5 dönen) orada. `VENDOR_DIR` sırası: veri klasörü\vendor → exe yanı\vendor → `_MEIPASS`\vendor. Sunucu `listen_sockets()` ile IPv4 `0.0.0.0` + varsa IPv6 `::` (V6ONLY) dinler: yalnız IPv4 dinlenince tarayıcı `localhost`'u önce `::1` dener ve Windows'ta her yeni bağlantıda gecikme olur; IPv6 kapalı makinede sessizce yalnız IPv4. Konsol yoksa (`FROZEN` ya da `stdout is None`) `print` + uvicorn logları dosyaya, `uvicorn.run(log_config=None, access_log=False)`. `python main.py` davranışı değişmedi.
- **PyInstaller:** `--onedir --noconsole --collect-submodules uvicorn` (`--onefile` değil: servis her durdurulduğunda/öldürüldüğünde `%TEMP%\_MEI*` artığı bırakır, açılış yavaş, antivirüs daha çok takılır. Tek dosya ihtiyacını zaten `kur.exe` karşılıyor).
- **Servis:** NSSM (`packaging\tools\nssm.exe`, `derle.bat` ilk seferde indirir, repoya girmez). Ad `BenchMonitor`, LocalSystem, otomatik başlar, çökerse 5 sn sonra yeniden başlar (+ `sc failure`).
- **Kurulum:** `packaging/BenchMonitor.iss` (Inno Setup 6). Sihirbaz portu bir kez sorar (varsayılan 8989, güncellemede önceki değer; sessiz kurulumda `kur.exe /SILENT /PORT=9000`) → servise `BENCHMONITOR_PORT` olarak verilir. Program `C:\Program Files\BenchMonitor`, veri `C:\ProgramData\BenchMonitor` (Kullanıcılar sadece okur), güvenlik duvarı kuralı "Bench Monitor" (seçilen TCP port), masaüstü + Başlat menüsü `http://localhost:<port>` kısayolu. Portu sonradan değiştirmek: `kur.exe`'yi yeniden çalıştır. Güncellemede önce servis durur. Kaldırmada servis + güvenlik duvarı kuralı silinir, veri korunur.
- **CI:** `.github/workflows/windows-kurulum.yml`: Linux'ta Python testleri (backend, source, version) → `windows-latest`'te sürüm hesabı + `derle.bat` + exe duman testi (8989, 9123, `::1`, sürüm eşleşmesi) → artifact `kur-<ver>` + Release `v<ver>`. Exe **yalnızca** `main`'e push'ta ve elle başlatmada derlenir; dallarda derlenmez. `main`'e açılan PR'larda sadece Python testleri koşar. Elle etiket basmaya gerek yok (her `main` derlemesi kendi Release'ini oluşturur).

Notlar: PyInstaller exe'leri bazı antivirüslerde yanlış alarm verebilir (gerekirse Nuitka alternatif). Kaynak kod exe'den çıkarılabilir, gizlilik sağlamaz.
