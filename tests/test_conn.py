# -*- coding: utf-8 -*-
"""COKLU BAGLANTI testleri: takma ad, main/base, src=, Influx 2 token, isimli toplu
webhook, kartlarin diske kaydi, baglanti testi ve ad kontrolu.
InfluxDB'ye cikilmaz: http_client() sahte bir istemciyle degistirilir ve HANGI
istegin HANGI adrese, hangi kimlik bilgisiyle gittigi olculur."""
import sys, os, asyncio, importlib, json, tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import serve_test  # noqa: F401  (shim'ler + gecici pool.json)

main = importlib.import_module('main')
LOOP = asyncio.new_event_loop()
run = LOOP.run_until_complete
PASS, FAIL = [], []


def chk(name, cond, extra=None):
    (PASS if cond else FAIL).append(name)
    print(('  OK   ' if cond else '  FAIL ') + name + ('' if cond or extra is None else '  -> ' + repr(extra)))


# ------------------------------------------------------------------ sahte HTTP istemcisi
REQS = []
FIELDS = {}            # (url, db) -> alan listesi (SHOW FIELD KEYS cevabi)
STATUS = {}            # url -> zorla HTTP durumu (401 vb.)
ERRORS = {}            # (url, db) -> InfluxQL hata metni


class FakeResp(object):
    def __init__(self, data, status=200):
        self._d, self.status_code, self.headers = data, status, {"X-Influxdb-Version": "test"}

    def json(self):
        return self._d

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError("HTTP %d" % self.status_code)


class FakeClient(object):
    is_closed = False

    async def get(self, url, params=None, headers=None, auth=None, **kw):
        REQS.append({"url": url, "params": dict(params or {}), "headers": dict(headers or {}), "auth": auth})
        root = url.rsplit("/", 1)[0]
        if url.endswith("/ping"):
            return FakeResp({}, 204)
        if root in STATUS:
            return FakeResp({"error": "unauthorized"}, STATUS[root])
        db = (params or {}).get("db")
        if (root, db) in ERRORS:
            return FakeResp({"results": [{"error": ERRORS[(root, db)]}]})
        q = (params or {}).get("q", "")
        if q.startswith("SHOW FIELD KEYS"):
            vals = [[f, "float"] for f in FIELDS.get((root, db), [])]
            return FakeResp({"results": [{"series": [{"columns": ["fieldKey", "fieldType"], "values": vals}]}]})
        if q.startswith("SHOW MEASUREMENTS"):
            return FakeResp({"results": [{"series": [{"values": [["telemetry"]]}]}]})
        return FakeResp({"results": [{"series": []}]})


main.http_client = lambda: FakeClient()


async def _ping(root):
    return {"url": root, "ok": True, "status": 204, "version": "test"}
main._ping = _ping


def setup(conns):
    main.CONFIG.update({"influx_url": "http://plc:8086", "db": "lc_100", "measurement": "telemetry",
                        "username": "", "password": "", "token": "", "main_nick": "", "main_kind": "influx1",
                        "connections": conns})
    main.state["pool_sensors"] = []
    REQS.clear()


THREE = [
    {"nick": "ACM", "kind": "influx1", "url": "http://plc:8086", "db": "mydb", "measurement": "telemetry"},
    {"nick": "LCS10", "kind": "influx2", "url": "http://plc:8087", "db": "lc_100", "measurement": "telemetry",
     "token": "GIZLI-TOKEN"},
]

print('\n=== 1) Ad cozumleme: TAKMA.alan, main./base., oneksiz ===')
setup(THREE)
R = main.resolve_sid
chk('AKS -> main', R("AKS")[0]["main"] and R("AKS")[1] == "AKS")
chk('LCS10.AKS -> LCS10 / AKS', R("LCS10.AKS")[0]["nick"] == "LCS10" and R("LCS10.AKS")[1] == "AKS")
chk('buyuk/kucuk harf onemsiz: lcs10.AKS', R("lcs10.AKS")[0]["nick"] == "LCS10")
chk('main.AKS -> main / AKS', R("main.AKS")[0]["main"] and R("main.AKS")[1] == "AKS")
chk('base.AKS -> main / AKS', R("base.AKS")[0]["main"] and R("base.AKS")[1] == "AKS")
main.CONFIG["main_nick"] = "LCS100"
chk('main\'in kendi takma adi: LCS100.AKS -> main', R("LCS100.AKS")[0]["main"] and R("LCS100.AKS")[1] == "AKS")
main.CONFIG["main_nick"] = ""
chk('tanimsiz onek: X.Y -> main\'de "X.Y" alani (eski noktali adlar bozulmaz)',
    R("X.Y")[0]["main"] and R("X.Y")[1] == "X.Y")
chk('kaynaktaki db/url dogru', main.sensor_source("LCS10.AKS") == ("http://plc:8087", "lc_100", "telemetry"))
chk('ACM.T3 -> mydb', main.sensor_source("ACM.T3") == ("http://plc:8086", "mydb", "telemetry"))

print('\n=== 2) Webhook: src istege bagli, sira/sayi serbest ===')
setup(THREE)
r = run(main.api_webhook_get(influx_name="AKS", name="Aks 100ms"))
chk('src yok -> main, kart "AKS"', r.content["sensor_id"] == "AKS" and r.content["source"] == "main", r.content["sensor_id"])
r = run(main.api_webhook_get(src="LCS10", influx_name="AKS", name="Aks 10ms"))
chk('src=LCS10 -> kart "LCS10.AKS"', r.content["sensor_id"] == "LCS10.AKS" and r.content["field"] == "AKS", r.content)
r = run(main.api_webhook_get(influx_name="AKS", src="main", unit="Bar"))
chk('src=main -> oneksiz kart (ayni AKS guncellendi)', r.content["sensor_id"] == "AKS" and r.content["created"] is False)
ids = [x["sensor_id"] for x in main.state["pool_sensors"]]
chk('ayni ad iki baglantida AYRI kart', sorted(ids) == ["AKS", "LCS10.AKS"], ids)
try:
    run(main.api_webhook_get(influx_name="AKS", src="YOK"))
    chk('bilinmeyen src -> 400', False)
except main.HTTPException as e:
    chk('bilinmeyen src -> 400 + tanimli adlar', e.status_code == 400 and "LCS10" in e.detail, e.detail)
r = run(main.api_webhook(main.SensorIn(influx_name="T1", src="ACM")))
chk('POST govdede src', r.content["sensor_id"] == "ACM.T1")
r = run(main.api_webhook_get(influx_name="LCS10.P9"))
chk('onekli influx_name (src olmadan) da calisir', r.content["sensor_id"] == "LCS10.P9" and r.content["field"] == "P9")

print('\n=== 3) Toplu webhook: ISIMLI alanlar (sira/sayi serbest) + eski SIRALI ===')
setup(THREE)
r = run(main.api_webhook_get_bulk(s="unit=Bar|influx_name=P1|max=250,src=LCS10|wmax=9|influx_name=AKS,T3|Sicaklik|C|-10|120"))
pool = {x["sensor_id"]: x for x in main.state["pool_sensors"]}
chk('isimli (karisik sira) okundu', pool.get("P1", {}).get("unit") == "Bar" and pool["P1"]["amax"] == 250.0, pool.get("P1"))
chk('isimli + src -> LCS10.AKS, wmax', pool.get("LCS10.AKS", {}).get("wmax") == 9.0, list(pool))
chk('eski sirali yazim bozulmadi', pool.get("T3", {}).get("amin") == -10.0 and pool["T3"]["unit"] == "C")
r = run(main.api_webhook_get_bulk(s="influx_name=P1|name=Pompa"))
chk('verilmeyen alana dokunulmaz (P1 max korundu)', main.state["pool_sensors"][0]["amax"] == 250.0
    and main.state["pool_sensors"][0]["name"] == "Pompa")
r = run(main.api_webhook_get_bulk(s="influx_name=Q1|renk=kirmizi"))
chk('bilinmeyen alan -> kayit atlanir + hata mesaji', r.content["skipped"] and "renk" in r.content["errors"][0], r.content)
r = run(main.api_webhook_get_bulk(s="src=YOK|influx_name=Q2"))
chk('bilinmeyen src (toplu) -> atlanir', r.content["skipped"] == ["Q2"], r.content)

print('\n=== 4) Sorgu yonlendirme + Influx 2 token ===')
setup(THREE)
main.CONFIG["username"], main.CONFIG["password"] = "u1", "p1"
REQS.clear()
run(main.api_data(sensors="AKS,LCS10.AKS,ACM.T3", range="5m"))
by = {(q["url"], q["params"]["db"]): q for q in REQS}
q10 = by.get(("http://plc:8087/query", "lc_100"))
chk('3 kaynak -> 3 ayri sorgu', len(REQS) == 3, [(q["url"], q["params"]["db"]) for q in REQS])
chk('LCS10 sorgusu: alan AKS, sonuc adi LCS10.AKS', q10 and 'last("AKS") AS "LCS10.AKS"' in q10["params"]["q"], q10)
chk('Influx 2: Authorization: Token basligi', q10 and q10["headers"].get("Authorization") == "Token GIZLI-TOKEN", q10)
qm = by.get(("http://plc:8086/query", "lc_100"))
chk('main: kendi kullanici/sifresi', qm and qm["auth"] == ("u1", "p1"), qm)
qa = by.get(("http://plc:8086/query", "mydb"))
chk('ACM: kimlik bilgisi yok (main\'inkini almaz)', qa and qa["auth"] is None and not qa["headers"], qa)
REQS.clear()
run(main.api_last(sensors="LCS10.AKS"))
chk('/api/last da ayni yonlendirme', REQS and REQS[0]["url"] == "http://plc:8087/query"
    and 'last("AKS") AS "LCS10.AKS"' in REQS[0]["params"]["q"], REQS)

print('\n=== 5) Ayarlar: dogrulama, sifre/token gizliligi ===')
setup(THREE)
full = [dict(main.public_conn(c)) for c in main.all_conns()]
chk('tarayiciya sifre/token GITMEZ', all("token" not in c and "password" not in c for c in full)
    and any(c["has_token"] for c in full), full)
cfg = dict(main.CONFIG)
out = main.apply_connections(cfg, [dict(c) for c in full])
chk('bos token kaydedilince ESKISI korunur', out["connections"][1]["token"] == "GIZLI-TOKEN", out["connections"])
x = [dict(c) for c in full]; x[2]["clear_token"] = True
chk('clear_token ile silinir', main.apply_connections(cfg, x)["connections"][1]["token"] == "")
for label, bad in [
        ('rezerve ad (main) reddedilir', [dict(full[0]), dict(full[1], nick="main")]),
        ('ayni takma ad iki kez reddedilir', [dict(full[0]), dict(full[1]), dict(full[2], nick="acm")]),
        ('ek baglantida takma ad zorunlu', [dict(full[0]), dict(full[1], nick="")]),
        ('main tam olarak bir tane', [dict(full[0], main=False), dict(full[1])]),
        ('gecersiz takma ad (rakamla baslayan)', [dict(full[0]), dict(full[1], nick="1X")])]:
    try:
        main.apply_connections(cfg, bad)
        chk(label, False)
    except ValueError as e:
        chk(label, True)
sw = [dict(full[0], main=False, nick="LCS100"), dict(full[1], main=True), dict(full[2])]
out = main.apply_connections(cfg, sw)
chk('main baska baglantiya alinabilir (ACM main oldu)', out["db"] == "mydb" and out["main_nick"] == "ACM"
    and any(c["nick"] == "LCS100" and c["db"] == "lc_100" for c in out["connections"]), out)

print('\n=== 6) Baglanti testi ===')
setup(THREE)
r = run(main.api_conn_test(main.ConnTestIn(nick="LCS10", kind="influx2", url="http://plc:8087", db="lc_100")))
chk('basarili test (kayitli token kullanildi)', r.content["ok"] and r.content["has_measurement"], r.content)
chk('test istegi token tasidi', REQS[-1]["headers"].get("Authorization") == "Token GIZLI-TOKEN")
STATUS["http://plc:8087"] = 401
r = run(main.api_conn_test(main.ConnTestIn(nick="LCS10", kind="influx2", url="http://plc:8087", db="lc_100")))
chk('401 -> "token hatali/eksik"', not r.content["ok"] and "token" in r.content["error"], r.content)
STATUS.clear()
ERRORS[("http://plc:8087", "lc_100")] = "database not found: lc_100"
r = run(main.api_conn_test(main.ConnTestIn(nick="LCS10", kind="influx2", url="http://plc:8087", db="lc_100")))
chk('Influx 2 DBRP yok -> komutu soyler', not r.content["ok"] and "dbrp create" in r.content["error"], r.content)
ERRORS.clear()

print('\n=== 7) Ad kontrolu (/api/resolve) ===')
setup(THREE)
main._FIELD_CACHE.clear()
FIELDS[("http://plc:8086", "lc_100")] = ["AKS", "P1"]
FIELDS[("http://plc:8087", "lc_100")] = ["AKS", "HIZ10"]
FIELDS[("http://plc:8086", "mydb")] = ["T3"]
r = run(main.api_resolve(names="AKS,HIZ10,LCS10.HIZ10,T3"))
n = r.content["names"]
chk('AKS main\'de var', n["AKS"]["exists"] is True)
chk('HIZ10 main\'de yok, LCS10\'da var', n["HIZ10"]["exists"] is False and n["HIZ10"]["found_in"] == ["LCS10"], n["HIZ10"])
chk('LCS10.HIZ10 var', n["LCS10.HIZ10"]["exists"] is True)
chk('T3 -> ACM\'de', n["T3"]["found_in"] == ["ACM"], n["T3"])

print('\n=== 8) Kartlar diske kaydedilir ===')
setup(THREE)
run(main.api_webhook_get(influx_name="AKS", src="LCS10", max="5"))
with open(main.POOL_PATH, encoding="utf-8") as fh:
    disk = json.load(fh)
chk('pool.json yazildi', any(x["sensor_id"] == "LCS10.AKS" and x["amax"] == 5.0 for x in disk), disk)
main.state["pool_sensors"] = []
main.load_pool()
chk('yeniden acilista kartlar geri geldi', [x["sensor_id"] for x in main.state["pool_sensors"]] == ["LCS10.AKS"])

print('\n' + '=' * 62)
print('BAGLANTI TESTI:  %d gecti,  %d kaldi' % (len(PASS), len(FAIL)))
print('=' * 62)
sys.exit(1 if FAIL else 0)
