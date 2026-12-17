# Bench Monitor

[![Son sürümü indir](https://img.shields.io/github/v/release/TacettinUtkuSuer/PLCmonitoringApp?label=Son%20s%C3%BCr%C3%BCm%C3%BC%20indir&style=for-the-badge&color=2ea44f)](https://github.com/TacettinUtkuSuer/PLCmonitoringApp/releases/latest)

**Kurulum:** yukarıdaki düğme → açılan sayfada `kur-<sürüm>.exe` → çift tıklayın. Eskisini kaldırmadan
üzerine kurun; ayarlar, presetler, malzemeler ve kartlar korunur. Tüm sürümler:
[Releases](https://github.com/TacettinUtkuSuer/PLCmonitoringApp/releases).

Endüstriyel test tezgâhı için canlı izleme paneli (FastAPI + InfluxDB 1.x / 2.x + gömülü arayüz).

## Çalıştırma (geliştirme)

```
pip install -r requirements.txt
python main.py
```

Tarayıcıda: http://localhost:8989 (ağdaki diğer PC'lerden `http://<pc-ip>:8989`).

## Veritabanı bağlantıları

Ayarlar penceresinde birden fazla InfluxDB bağlantısı (Influx 1 ya da 2) tanımlanır; biri **main** olur.

| Ad | Nereden okunur |
|---|---|
| `AKS` | main bağlantı |
| `LCS10.AKS` | `LCS10` takma adlı bağlantı |
| `main.AKS`, `base.AKS` | main bağlantı |

## Webhook

Parametrelerin sırası ve sayısı önemsizdir; verilmeyen alana dokunulmaz.

```
/api/webhook/sensor?influx_name=P1&name=Pompa&unit=Bar&min=0&max=250
/api/webhook/sensor?influx_name=AKS&src=LCS10          (istege bagli baglanti -> kart LCS10.AKS)
/api/webhook/sensors?s=influx_name=P1|unit=Bar,src=LCS10|influx_name=AKS|wmax=9
```

Eski sıralı toplu yazım (`P1|Pompa|Bar|0|250`) de çalışmaya devam eder.

## Kendi fonksiyonların ve sabitlerin (ƒ Formüller)

Üst çubuktaki **ƒ Formüller** penceresinde bir kez tanımla, her kart formülünde kullan:

```
f(x, y=2) = x + y*x + PS04_T - g(y)       ->  kartta  =f(P1, 3)   ya da  =f(P1)   (y = 2)
g(y)      = y * K_POMPA
K_POMPA   = 0.5                           (sabit: değiştirince kullanan tüm kartlar güncellenir)
```

Parametreye sayı, sensör ya da ifade verilebilir. Pencerede canlı kontrol ve son değerlerle "Dene" var.
Ad değişince onu kullanan kartlar ve fonksiyonlar otomatik yeniden yazılır. Tanımlar sunucuda (`userfx.json`).

## Beckhoff ADS (TwinCAT, salt okuma)

Üst çubuktaki **ADS** penceresinde PLC (takma ad, AMS NetID, port 851/852/801, periyot, pencere) ve
değişkenler (ad → ADS sembolü, ör. `XYZSD` → `MAIN.fTemp`) tanımlanır. Sunucu her PLC'yi toplu okur,
son 2 saati (ayarlanabilir) RAM'de tutar. Kartlar `PLC.XYZSD` adıyla grafikte ve formülde kullanılır
(`=PLC.XYZSD * 2`). **PLC'ye hiçbir şey yazılmaz.** Webhook'ta `src=PLC` de çalışır.

Gerekenler: bu PC'de TwinCAT ADS router (TcAdsDll), PLC'de bu PC için route, güvenlik duvarında TCP 48898.
Pencerede **Test** düğmesi bağlantıyı, PLC durumunu (RUN) ve sembolleri dener; hata olursa Türkçe öneri verir.
AMS NetID yerine `mock` yazılırsa PLC olmadan sentetik veriyle denenir.

## Windows kurulumu

`derle.bat` -> `Output\kur-<sürüm>.exe` (Python 3.11 + Inno Setup 6 gerekir) ya da yukarıdaki Releases.
Kurulum servisi (`BenchMonitor`) kaydeder ve başlatır; veri `C:\ProgramData\BenchMonitor`.
Port kurulumda sorulur (varsayılan 8989).

## Testler

```
python tests/test_backend.py
python tests/test_source.py
python tests/test_conn.py
python tests/test_userfx.py
python tests/test_ads.py
python tests/test_version.py
```

Tarayıcı testleri için Node + Playwright ve 8989'da çalışan sunucu gerekir (`python tests/serve_test.py`).

## Geliştirici / AI notları

Mimari, uç noktalar ve kurallar için `CLAUDE.md`.
