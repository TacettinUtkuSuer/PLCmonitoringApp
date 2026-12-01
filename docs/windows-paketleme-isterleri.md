# Windows paketleme ve kurulum isterleri

Bir Python web uygulamasını (FastAPI + uvicorn) Windows'ta **tek bir kurulum dosyasıyla** (`kur.exe`) dağıtmak için gereken isterler. Bench Monitor projesinde uygulandı ve doğrulandı. Başka projede kullanırken `<UYGULAMA>`, `<SERVİS>` ve `<PORT>` değerlerini değiştirin.

Kullanılan araçlar: PyInstaller (exe), NSSM (Windows servisi), Inno Setup 6 (kurulum sihirbazı), GitHub Actions (otomatik derleme).

---

## 1. Kurulum dosyası

| No | İster | Kabul ölçütü |
|---|---|---|
| K-1 | Tek dosya: kullanıcı yalnızca `kur.exe`'yi çift tıklar. Hedef PC'de Python veya başka bir kurulum gerekmez. | Python kurulu olmayan temiz bir Windows 10/11 (64-bit) PC'de kurulum tamamlanır ve uygulama açılır. |
| K-2 | Kurulum yönetici yetkisiyle çalışır (UAC sorar). | `PrivilegesRequired=admin`. |
| K-3 | Program `C:\Program Files\<UYGULAMA>` klasörüne kurulur. Klasör seçme sayfası gösterilmez. | Normal kullanıcı program dosyalarını silemez/değiştiremez. |
| K-4 | Kurulum sihirbazı **portu bir kez sorar**. Varsayılan `<PORT>` (örn. 8989) yazılı gelir; Next–Next ile geçilebilir. | Geçersiz değerde (sayı değil, 1–65535 dışı) uyarı verir ve ilerlemez. |
| K-5 | Güncellemede (kur.exe tekrar çalıştırılınca) önceki port hazır gelir. | Port değiştirmek için kurulumu tekrar çalıştırmak yeterlidir. |
| K-6 | Sessiz kurulum desteklenir: `kur.exe /SILENT /PORT=9000`. | Sihirbaz açılmadan, verilen portla kurulur. |
| K-7 | Kurulum dili Türkçe. | Inno Setup `Turkish.isl`. |
| K-8 | Masaüstüne ve Başlat menüsüne `http://localhost:<port>` kısayolu konur. | Kısayol seçilen porta gider. |
| K-9 | Kurulum sonunda "Paneli tarayıcıda aç" seçeneği. | Sessiz kurulumda açılmaz. |

## 2. Arka planda çalışma (Windows servisi)

| No | İster | Kabul ölçütü |
|---|---|---|
| S-1 | Uygulama **Windows servisi** olarak çalışır; görünen pencere veya konsol yoktur. | Görev çubuğunda pencere yok; `services.msc`'de `<SERVİS>` görünür. |
| S-2 | Bilgisayar açılınca **oturum açılmadan** otomatik başlar. | Servis başlangıç türü: Otomatik. LocalSystem hesabıyla çalışır. |
| S-3 | Uygulama çökerse / kapanırsa **kendiliğinden yeniden başlar** (5 sn sonra). | Görev Yöneticisi'nden süreç öldürülünce birkaç saniye içinde tekrar açılır. |
| S-4 | Servis sarmalayıcısının (NSSM) kendisi çökerse Windows yeniden başlatır. | `sc failure <SERVİS> reset= 86400 actions= restart/5000/restart/5000/restart/30000`. |
| S-5 | Kimse yanlışlıkla kapatamaz/silemez: durdurmak ve kaldırmak yönetici yetkisi ister. | Normal kullanıcı servisi durduramaz. |
| S-6 | Elle durdurma/başlatma mümkündür. | `net stop <SERVİS>` / `net start <SERVİS>` (yönetici). |
| S-7 | Port servise ortam değişkeniyle verilir; uygulama portu buradan okur, yoksa varsayılanı kullanır. | `<UYGULAMA>_PORT` geçersizse varsayılan porta düşer. |

## 3. Veri ve ayarların korunması

| No | İster | Kabul ölçütü |
|---|---|---|
| V-1 | Ayar/kayıt dosyaları program klasöründe değil, **`C:\ProgramData\<UYGULAMA>`** klasöründe tutulur. | Exe'nin geçici açılma klasörüne (`_MEIPASS`) yazılmaz; yeniden başlatmada ayarlar kaybolmaz. |
| V-2 | Veri klasörü yolu ortam değişkeniyle değiştirilebilir (`<UYGULAMA>_DATA`). | Testlerde geçici klasör kullanılabilir. |
| V-3 | Veri klasöründe SYSTEM ve Yöneticiler tam yetkili, normal kullanıcılar **sadece okur**. | `icacls ... /inheritance:r /grant:r *S-1-5-18:(OI)(CI)F *S-1-5-32-544:(OI)(CI)F *S-1-5-32-545:(OI)(CI)RX`. |
| V-4 | **Kaldırmada veri klasörü asla silinmez**; kaldırma programı silmeyi sormaz. | `[Dirs] ... Flags: uninsneveruninstall`. Yeniden kurulunca eski ayarlar aynen gelir. |
| V-5 | Kaldırma onay metni verinin korunacağını açıkça yazar. | Standart "tüm bileşenleri kaldır" metni değiştirilir (`[Messages] ConfirmUninstall=`). |
| V-6 | Güncellemede veriler korunur. | Kurulum üstüne kurulum sonrası ayarlar yerinde. |

## 4. Güncelleme ve kaldırma

| No | İster | Kabul ölçütü |
|---|---|---|
| G-1 | Güncellemede dosyalar kopyalanmadan **önce servis durdurulur** (exe kilitli kalmasın). | `PrepareToInstall` içinde `nssm stop`. "Dosya kullanımda" hatası çıkmaz. |
| G-2 | Güncellemede servis temiz yeniden kurulur ve başlatılır. | `nssm remove` → `install` → ayarlar → `start`. |
| G-3 | Kaldırmada servis durdurulur ve silinir, güvenlik duvarı kuralı ve kısayollar silinir. | Kaldırma sonrası `services.msc`'de servis yok, kural yok. |

## 5. Ağ

| No | İster | Kabul ölçütü |
|---|---|---|
| A-1 | Kurulum güvenlik duvarına seçilen TCP port için **gelen bağlantı izni** ekler (tüm profiller). | Ağdaki diğer PC'ler `http://<pc-ip>:<port>` ile bağlanır. |
| A-2 | Kuralın adı sabittir (port içermez); port değişince eski kural silinip yenisi eklenir. | Aynı uygulama için birden fazla kural birikmez. |
| A-3 | Sunucu **IPv4 (`0.0.0.0`) ve IPv6 (`::`)** üzerinde dinler. | Tarayıcı `localhost`'u önce `::1` olarak dener; yalnız IPv4 dinlenirse Windows'ta her yeni bağlantıda 0,3–2 sn gecikme olur. |
| A-4 | IPv6 kapalı makinede yalnız IPv4 ile **çökmeden** açılır. | IPv6 soketinin oluşturulması da hata yakalama içinde olmalı (bkz. 9. bölüm). |
| A-5 | Dış servislere (veritabanı vb.) giden HTTP istekleri **tek, paylaşılan istemci** ile yapılır (keep-alive). | Her istekte yeni istemci açmak ~50 ms sürer ve sunucuyu bloke eder; ölçümde ortalama 255 ms → 32 ms. |

## 6. Kayıt (log)

| No | İster | Kabul ölçütü |
|---|---|---|
| L-1 | Konsolsuz (`--noconsole`) çalışırken loglar dosyaya yazılır: `C:\ProgramData\<UYGULAMA>\logs\`. | `sys.stdout`/`sys.stderr` `None` olduğu için uvicorn'un varsayılan log ayarı çöker; `log_config=None` + kendi dosya handler'ı kullanılır. |
| L-2 | Log dosyası döner: 5 MB × 5 dosya. | Disk dolmaz. |
| L-3 | Her istek için erişim logu (access log) kapalı. | Saniyede birkaç yoklama logu boğmaz; hatalar yine yazılır. |
| L-4 | Servis sarmalayıcısının çıktısı da ayrı dosyaya, dönerek yazılır. | NSSM `AppStdout`/`AppStderr`, `AppRotateFiles 1`, `AppRotateBytes 5242880`. |

## 7. Geliştirme ortamı uyumluluğu

| No | İster | Kabul ölçütü |
|---|---|---|
| D-1 | `python main.py` ile doğrudan çalıştırma bozulmaz: veri dosyaları `main.py`'nin yanında, loglar konsolda. | Paketli mod yalnızca `sys.frozen` olduğunda devreye girer. |
| D-2 | Mevcut testler paketleme değişikliklerinden sonra da geçer. | |

## 8. Derleme ve otomasyon

| No | İster | Kabul ölçütü |
|---|---|---|
| B-1 | Tek komutla yerelde derleme: `derle.bat [sürüm]` → `Output\kur.exe`. | Python 3.11 + Inno Setup 6 kurulu Windows'ta çalışır. |
| B-2 | PyInstaller **`--onedir --noconsole`** kullanılır, `--onefile` değil. | `--onefile` servis her durduğunda `%TEMP%\_MEI*` artığı bırakır, açılışı yavaşlatır, antivirüse daha çok takılır. Tek dosya ihtiyacını `kur.exe` karşılar. |
| B-3 | uvicorn'un dinamik modülleri pakete dahil edilir. | `--collect-submodules uvicorn`. |
| B-4 | NSSM ilk derlemede otomatik indirilir ve repoya girmez. | İndirme birkaç kez ve iki farklı adresten denenir; olmazsa elle konacak yeri söyler. |
| B-5 | GitHub Actions `windows-latest` üzerinde `kur.exe` üretir ve artifact olarak yükler. | |
| B-6 | Exe **yalnızca `main`'de** üretilir: `main`'e push, `v*` etiketi, elle başlatma. Çalışma dallarında üretilmez. | `main`'e açılan PR'larda sadece hızlı testler koşar. |
| B-7 | `v*` etiketi basılınca `kur.exe` Releases sayfasına eklenir. | `git tag v1.0.0 && git push origin v1.0.0`. |
| B-8 | CI'da exe kurulmadan doğrudan çalıştırılıp test edilir: varsayılan port, özel port ve `::1` üzerinden HTTP 200. | Testlerde `localhost` değil `127.0.0.1` kullanılır (bkz. 9. bölüm). |
| B-9 | `.bat` ve `.iss` dosyaları CRLF satır sonuyla saklanır. | `.gitattributes`: `*.bat text eol=crlf`, `*.iss text eol=crlf`. |

---

## 9. Karşılaşılan sorunlar (yeni projede baştan önleyin)

1. **`__file__` paketli exe'de geçici klasörü gösterir.** Ayar dosyaları her açılışta kaybolur. `sys.frozen` iken veri klasörü ProgramData olmalı.
2. **`--noconsole` ile `sys.stdout` `None` olur.** uvicorn'un varsayılan log ayarı çöker. Loglar dosyaya yönlendirilmeli.
3. **nssm.cc sık sık çöküyor (503).** CI'da NSSM Chocolatey'den alınıp önbelleğe konmalı; yerel derlemede tekrar deneme ve yedek adres olmalı.
4. **CI'da `localhost` testi zaman aşımına düştü.** Windows `localhost`'u önce `::1`'e yönlendirir; sunucu sadece IPv4 dinliyorsa reddedilen deneme ~2 sn sürer. Testte `127.0.0.1` kullanın, sunucuda A-3'ü uygulayın.
5. **IPv6 kapalı makinede sunucu hiç açılmadı.** `socket.has_ipv6` doğru dönse bile `socket(AF_INET6)` oluşturmak hata verebilir. Soket oluşturma da `try` içinde olmalı.
6. **Her istekte yeni HTTP istemcisi açmak arayüzü yavaşlattı.** Paylaşılan istemci kullanın (A-5).
7. **Kaldırma onayındaki standart metin** ("…ve tüm bileşenlerini kaldırmak istiyor musunuz?") kullanıcıya verilerin de silineceğini düşündürdü. Metni değiştirin (V-5).
8. **Güvenlik duvarı kuralının adında port olursa** port değişince eski kural kalır. Sabit ad kullanın (A-2).

## 10. Kabul testi (gerçek PC'de)

1. Python kurulu olmayan bir Windows 10/11 PC'de `kur.exe`'yi çalıştırın, port sayfasında varsayılanı bırakın.
2. Kurulum bitince panel `http://localhost:<port>` adresinde açılıyor mu?
3. Ağdaki başka bir PC'den `http://<pc-ip>:<port>` açılıyor mu?
4. Görev Yöneticisi'nden uygulama sürecini sonlandırın; birkaç saniye içinde panel tekrar açılıyor mu?
5. Bilgisayarı yeniden başlatın, **oturum açmadan** başka bir PC'den panel açılıyor mu?
6. Bir ayar değiştirin, `kur.exe`'yi tekrar çalıştırıp portu değiştirin. Ayar korunmuş mu, panel yeni portta mı, kısayol yeni porta mı gidiyor?
7. Programı kaldırın. Onay metni verilerin korunacağını yazıyor mu? `C:\ProgramData\<UYGULAMA>` yerinde mi? Servis ve güvenlik duvarı kuralı silinmiş mi?
8. Tekrar kurun; eski ayarlar geri geliyor mu?
