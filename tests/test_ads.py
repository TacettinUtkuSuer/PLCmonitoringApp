# -*- coding: utf-8 -*-
"""ADS (Beckhoff TwinCAT, SALT OKUMA) testleri. Gercek PLC yok: netid 'mock' sentetik
dalga uretir, adinda YOK gecen sembol 1808 (sembol yok) hatasi verir.
Halka tampon, kova hizasi, /api/data + /api/last, ad cozumleme, takma ad cakismalari,
hatali sembolun digerlerini durdurmamasi, hata ipuclari ve 'yazma yok' denetlenir."""
import sys, os, re, time, math, asyncio, importlib, json

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import serve_test  # noqa: F401  (shim'ler + gecici ads.json)

main = importlib.import_module('main')
LOOP = asyncio.new_event_loop()
run = LOOP.run_until_complete
PASS, FAIL = [], []


def chk(name, cond, extra=None):
    (PASS if cond else FAIL).append(name)
    print(('  OK   ' if cond else '  FAIL ') + name + ('' if cond or extra is None else '  -> ' + repr(extra)))


def err_of(coro):
    try:
        run(coro)
    except main.HTTPException as e:
        return (e.status_code, str(e.detail))
    return None


def cfg(plcs, vars_):
    return main.AdsConfigIn(plcs=plcs, vars=vars_)


MOCK = {"nick": "PLC", "netid": "mock", "port": 851, "rate_ms": 50, "window_min": 1}

print('=== 1) Halka tampon ===')
r = main.AdsRing(10, ["A"])
for i in range(13):
    r.append(100.0 + i, {"A": float(i)})
chk('kapasite asilinca en eski silinir', r.n == 10 and r.last("A") == (112.0, 12.0), (r.n, r.last("A")))
b = r.bucketed("A", 0, 2.0)
chk('kovalar mutlak hizali, kovanin SON degeri',
    b == [(102.0, 3.0), (104.0, 5.0), (106.0, 7.0), (108.0, 9.0), (110.0, 11.0), (112.0, 12.0)], b)
chk('t0 sonrasi', r.bucketed("A", 109.5, 1.0) == [(110.0, 10.0), (111.0, 11.0), (112.0, 12.0)])
r2 = main.AdsRing(10, ["A"])
r2.append(1.0, {"A": None}); r2.append(2.0, {"A": 4.0})
chk('bos (None) ornek atlanir', r2.bucketed("A", 0, 1.0) == [(2.0, 4.0)])
chk('bilinmeyen degisken bos', r2.bucketed("Z", 0, 1.0) == [])

print('\n=== 2) Dogrulama ===')
e = err_of(main.api_ads_set(cfg([dict(MOCK, nick="main")], [])))
chk('main ayrilmis', e and e[0] == 400, e)
e = err_of(main.api_ads_set(cfg([dict(MOCK, netid="1.2.3")], [])))
chk('NetID 6 sayi olmali', e and "NetID" in e[1], e)
e = err_of(main.api_ads_set(cfg([dict(MOCK, rate_ms=5)], [])))
chk('periyot alt sinir', e and "periyodu" in e[1], e)
e = err_of(main.api_ads_set(cfg([MOCK, dict(MOCK, nick="plc")], [])))
chk('tekrarlanan takma ad (harf farki)', e and "iki kez" in e[1], e)
e = err_of(main.api_ads_set(cfg([MOCK], [{"plc": "YOK", "alias": "A", "symbol": "MAIN.a"}])))
chk('tanimsiz PLC', e and "tanimli degil" in e[1], e)
e = err_of(main.api_ads_set(cfg([MOCK], [{"plc": "PLC", "alias": "1A", "symbol": "MAIN.a"}])))
chk('gecersiz degisken adi', e and e[0] == 400, e)
e = err_of(main.api_ads_set(cfg([MOCK], [{"plc": "PLC", "alias": "A", "symbol": "MAIN a"}])))
chk('gecersiz sembol', e and "sembol" in e[1], e)
e = err_of(main.api_ads_set(cfg([MOCK], [{"plc": "PLC", "alias": "A", "symbol": "MAIN.a"},
                                         {"plc": "plc", "alias": "a", "symbol": "MAIN.b"}])))
chk('ayni PLC.ad iki kez', e and "iki kez" in e[1], e)
main.CONFIG["connections"] = [{"nick": "LCS10", "kind": "influx1", "url": "http://x:8086", "db": "d"}]
e = err_of(main.api_ads_set(cfg([dict(MOCK, nick="lcs10")], [])))
chk('Influx takma adiyla cakisamaz', e and "InfluxDB" in e[1], e)
main.CONFIG["connections"] = []

print('\n=== 3) Calisma (mock) ===')
r = run(main.api_ads_set(cfg([MOCK], [{"plc": "plc", "alias": "XYZSD", "symbol": "MAIN.fTemp"},
                                      {"plc": "PLC", "alias": "BAD", "symbol": "GVL.YOK_bu"}]))).content
chk('PLC adi kanonik yazimla kaydedildi', r["vars"][0]["plc"] == "PLC", r["vars"])
with open(main.ADS_PATH, encoding="utf-8") as fh:
    chk('ads.json yazildi', json.load(fh)["plcs"][0]["nick"] == "PLC")
time.sleep(1.2)
st = run(main.api_ads_status()).content["plcs"][0]
chk('bagli, RUN', st["connected"] and st["state_name"] == "RUN", st)
chk('okuma suruyor (>10)', st["reads"] > 10, st["reads"])
chk('hatali sembol ayrildi, digeri okunuyor', "GVL.YOK_bu" in st["bad"] and st["values"]["XYZSD"] is not None, st)
chk('1808 ipucu', "1808" in st["bad"]["GVL.YOK_bu"]["hint"], st["bad"])
v = run(main.api_last(sensors="PLC.XYZSD,plc.xyzsd,PLC.BAD,PLC.YOKK")).content["values"]
chk('/api/last ADS degeri (harf duyarsiz)', isinstance(v["PLC.XYZSD"], float) and v["plc.xyzsd"] is not None, v)
chk('/api/last hatali/tanimsiz -> bos', v["PLC.BAD"] is None and v["PLC.YOKK"] is None, v)
d = run(main.api_data(sensors="PLC.XYZSD,MOCK_A", range="5m", fine=0)).content
ser = d["series"]["PLC.XYZSD"]
chk('/api/data ADS serisi var', d["points"] >= 1 and ser[-1] is not None, (d["points"], ser[-3:]))
chk('zaman ekseni kovaya hizali', all(abs(t - math.floor(t)) < 1e-9 for t in d["t"]), d["t"][:3])
chk('MOCK serisi ayni eksende', len(d["series"]["MOCK_A"]) == d["points"])
chk('sorgu metninde sembol', "MAIN.fTemp" in d["query"], d["query"])
d2 = run(main.api_data(sensors="PLC.YOKK", range="5m", fine=0)).content
chk('tanimsiz ADS degiskeni -> hata metni', "tanimli degil" in (d2.get("error") or ""), d2.get("error"))

print('\n=== 4) Ad cozumleme ===')
chk('canonical_sid(src=plc)', main.canonical_sid("XYZSD", "plc") == "PLC.XYZSD")
chk('canonical_sid(plc.xyzsd)', main.canonical_sid("plc.xyzsd") == "PLC.XYZSD")
n = run(main.api_resolve(names="PLC.XYZSD,PLC.Q")).content["names"]
chk('resolve: var / yok', n["PLC.XYZSD"]["exists"] is True and n["PLC.Q"]["exists"] is False and n["PLC.Q"]["kind"] == "ads", n)
r = run(main.api_webhook_get(influx_name="XYZSD", src="PLC", manual=1)).content
chk('webhook src=PLC -> PLC.XYZSD karti', r.get("sensor_id") == "PLC.XYZSD", r)
try:
    main.apply_connections(main.CONFIG, [{"main": True, "url": "http://a:8086", "db": "x"},
                                         {"nick": "plc", "url": "http://b:8086", "db": "y"}])
    ok = False
except ValueError as exc:
    ok = "ADS" in str(exc)
chk('Influx baglantisi ADS takma adini alamaz', ok)

print('\n=== 5) Yeniden yapilandirma ===')
old = main.ADS.poller("PLC")
run(main.api_ads_set(cfg([MOCK, dict(MOCK, nick="PLC2")], [{"plc": "PLC", "alias": "XYZSD", "symbol": "MAIN.fTemp"},
                                                            {"plc": "PLC", "alias": "BAD", "symbol": "GVL.YOK_bu"}])))
chk('degismeyen PLC iplligi ve tamponu korunur', main.ADS.poller("PLC") is old)
run(main.api_ads_set(cfg([dict(MOCK, rate_ms=100)], [{"plc": "PLC", "alias": "XYZSD", "symbol": "MAIN.fTemp"}])))
time.sleep(0.3)
chk('degisen PLC yeniden baslar, eskisi durur', main.ADS.poller("PLC") is not old and not old.is_alive())
chk('kaldirilan PLC durur', main.ADS.poller("PLC2") is None)

print('\n=== 6) Test ucu ===')
t = run(main.api_ads_test(main.AdsTestIn(plc=MOCK, symbols=["MAIN.fTemp", "MAIN.YOK"]))).content
chk('calisan PLC uzerinden test', t["ok"] and t["symbols"]["MAIN.fTemp"]["ok"] and not t["symbols"]["MAIN.YOK"]["ok"], t)
t = run(main.api_ads_test(main.AdsTestIn(plc={"nick": "X", "netid": "abc"}, symbols=[]))).content
chk('gecersiz NetID -> anlasilir hata', not t["ok"] and "NetID" in t["error"], t)

print('\n=== 7) Ipuclari ===')
H = main.ads_hint
chk('pyads yok', "pip install pyads" in H("ModuleNotFoundError: No module named 'pyads'"))
chk('TcAdsDll yok', "router" in H("OSError: Could not find module 'TcAdsDll.dll'"))
chk('ADS 6/7 -> route', "ROUTE" in H("ADSError: Target port not found (6). ") and "ROUTE" in H("ADSError: x (7). "))
chk('1861 -> guvenlik duvari 48898', "48898" in H("ADSError: timeout elapsed (1861). "))
chk('bilinmeyen -> bos', H("baska bir sey") == "")

print('\n=== 8) Bayat deger ===')
pl = main.ADS.poller("PLC")
pl.stop_ev.set(); time.sleep(0.3)
pl.ring.append(time.time() - 60, {"XYZSD": 1.0})
chk('60 sn onceki son deger gosterilmez', main.ADS.last("PLC.XYZSD") is None)

print('\n=== 9) PLC\'ye yazma YOK ===')
src = open(main.__file__, encoding='utf-8').read()
seg = src[src.index('# 5e) ADS'):src.index('# 6) WEBSOCKET HUB')]
chk('ADS kodunda write_* cagrisi yok', not re.search(r"\.write_(by_name|list_by_name|control|write)|\.write\(", seg),
    re.findall(r"\.write\w*\(", seg))

main.ADS.stop_all()
run(main.api_ads_set(cfg([], [])))
print('\n' + '=' * 62)
print('ADS TESTI:  %d gecti,  %d kaldi' % (len(PASS), len(FAIL)))
print('=' * 62)
sys.exit(1 if FAIL else 0)
