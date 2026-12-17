# -*- coding: utf-8 -*-
"""
==========================================================================================
 INDUSTRIAL TEST BENCH MONITOR  --  Single File Service (FastAPI + InfluxQL + uPlot)
==========================================================================================
 * InfluxDB v1 /query REST endpoint (InfluxQL, SQL-Style). NO Flux.
 * Dynamic downsampling: GROUP BY time(<interval>) auto-selected by time range.
 * ISO 8601 -> float Unix epoch seconds conversion done in Python.
 * Stateless backend: no time-series data is ever kept in server RAM.
 * Reactive sensor pool with WebSocket broadcast (zero F5 refresh required).
 * Port: 8989 (BENCHMONITOR_PORT ortam degiskeniyle degistirilebilir)
==========================================================================================
"""

import os
import re
import json
import math
import time
import random
import asyncio
import threading
import socket
import sys
import logging
import logging.handlers
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

# ==========================================================================================
# 1) CONFIGURATION (persisted to config.json -> survives container restart via volume/rebuild)
# ==========================================================================================

# PyInstaller ile paketlenmis (sys.frozen) calisirken __file__ gecici _MEIPASS klasorunu
# gosterir; config/preset orada kaybolur.  Bu yuzden veri klasoru ProgramData'dir.
FROZEN = bool(getattr(sys, "frozen", False))

if FROZEN:
    BASE_DIR = os.environ.get("BENCHMONITOR_DATA") or os.path.join(
        os.environ.get("PROGRAMDATA") or r"C:\ProgramData", "BenchMonitor")
    os.makedirs(BASE_DIR, exist_ok=True)
    # vendor/ (uPlot) icin ilk bulunan: veri klasoru > exe yani > paket ici (_MEIPASS)
    _VENDOR_CANDIDATES = [
        os.path.join(BASE_DIR, "vendor"),
        os.path.join(os.path.dirname(sys.executable), "vendor"),
        os.path.join(getattr(sys, "_MEIPASS", ""), "vendor"),
    ]
    VENDOR_DIR = next((d for d in _VENDOR_CANDIDATES if os.path.isdir(d)), _VENDOR_CANDIDATES[0])
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    VENDOR_DIR = os.path.join(BASE_DIR, "vendor")

CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
DEFAULT_PORT = 8989


def read_version() -> str:
    """Surum kodu (YY.AA.GG.N, tools/version.py). derle.bat onu version.txt olarak
       pakete koyar; BENCHMONITOR_VERSION ortam degiskeni ustune yazar. Paketsiz
       calismada (python main.py) 'dev'."""
    env = (os.environ.get("BENCHMONITOR_VERSION") or "").strip()
    if env:
        return env
    for d in (getattr(sys, "_MEIPASS", None), os.path.dirname(os.path.abspath(__file__))):
        if not d:
            continue
        try:
            with open(os.path.join(d, "version.txt"), "r", encoding="utf-8-sig") as fh:
                txt = fh.read().strip()
            if txt:
                return txt
        except OSError:
            pass
    return "dev"


APP_VERSION = read_version()


def get_port() -> int:
    """Dinlenecek port: BENCHMONITOR_PORT ortam degiskeni (kurulumda sorulur), yoksa 8989."""
    try:
        port = int(os.environ.get("BENCHMONITOR_PORT") or DEFAULT_PORT)
        return port if 1 <= port <= 65535 else DEFAULT_PORT
    except ValueError:
        return DEFAULT_PORT


LOG_DIR = os.path.join(BASE_DIR, "logs")

DEFAULT_CONFIG: Dict[str, Any] = {
    # --- MAIN (varsayilan) baglanti: eski surumlerle ayni alanlar ---
    "influx_url": "http://10.10.2.6:8086",
    "db": "lc_100",
    "username": "",
    "password": "",
    "measurement": "telemetry",
    "main_nick": "",              # main'in istege bagli takma adi (main./base. her zaman calisir)
    "main_kind": "influx1",       # influx1 | influx2
    "token": "",                  # influx2 icin
    "refresh_ms": 1000,
    # --- EK baglantilar: [{nick, kind, url, db, measurement, username, password, token}] ---
    "connections": [],
}

_CFG_LOCK = threading.Lock()


def load_config() -> Dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    try:
        if os.path.exists(CONFIG_PATH):
            with open(CONFIG_PATH, "r", encoding="utf-8") as fh:
                disk = json.load(fh)
            if isinstance(disk, dict):
                cfg.update({k: v for k, v in disk.items() if k in DEFAULT_CONFIG})
    except Exception as exc:  # corrupted config must never kill the service
        print("[CONFIG] read error, using defaults:", exc)
    return cfg


def save_config(new_cfg: Dict[str, Any]) -> Dict[str, Any]:
    with _CFG_LOCK:
        cfg = load_config()
        if new_cfg.get("connections") is not None:
            new_cfg = dict(new_cfg)
            new_cfg.update(apply_connections(cfg, new_cfg.pop("connections")))
        for key in DEFAULT_CONFIG:
            if key in new_cfg and new_cfg[key] is not None:
                cfg[key] = new_cfg[key]
        cfg["influx_url"] = str(cfg["influx_url"]).rstrip("/")
        try:
            cfg["refresh_ms"] = max(250, int(cfg.get("refresh_ms") or 1000))
        except Exception:
            cfg["refresh_ms"] = 1000
        with open(CONFIG_PATH, "w", encoding="utf-8") as fh:
            json.dump(cfg, fh, indent=2, ensure_ascii=False)
        return cfg


# ------------------------------------------------------------------------------------------
# 1b) BAGLANTILAR (birden fazla InfluxDB; her biri bir TAKMA AD ile)
#   * main: yukaridaki eski alanlar (influx_url, db, ...). Takma adsiz kartlar ve
#     kaynak belirtmeyen webhook'lar buraya gider. "main." ve "base." onekleri de main'dir.
#   * ek baglantilar: CONFIG["connections"]. Kart kimligi  TAKMA_AD.alan  (LCS10.AKS).
#   * kind: influx1 (InfluxQL, istege bagli kullanici/sifre) | influx2 (ayni InfluxQL,
#     v1 uyumluluk ucu /query + "Authorization: Token ..."; bucket icin DBRP eslemesi gerekir)
# ------------------------------------------------------------------------------------------
NICK_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,23}$")
RESERVED_NICKS = ("main", "base")
CONN_KINDS = ("influx1", "influx2")


def _norm_conn(raw: Dict[str, Any]) -> Dict[str, Any]:
    kind = str(raw.get("kind") or "influx1").strip().lower()
    return {
        "nick": str(raw.get("nick") or "").strip(),
        "kind": kind if kind in CONN_KINDS else "influx1",
        "url": str(raw.get("url") or raw.get("influx_url") or "").strip().rstrip("/"),
        "db": str(raw.get("db") or "").strip(),
        "measurement": str(raw.get("measurement") or "").strip() or "telemetry",
        "username": str(raw.get("username") or ""),
        "password": str(raw.get("password") or ""),
        "token": str(raw.get("token") or ""),
    }


def main_conn(cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    c = cfg if cfg is not None else CONFIG
    m = _norm_conn({"nick": c.get("main_nick"), "kind": c.get("main_kind"), "url": c.get("influx_url"),
                    "db": c.get("db"), "measurement": c.get("measurement"), "username": c.get("username"),
                    "password": c.get("password"), "token": c.get("token")})
    m["main"] = True
    return m


def extra_conns(cfg: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    c = cfg if cfg is not None else CONFIG
    out = []
    for raw in (c.get("connections") or []):
        if isinstance(raw, dict):
            x = _norm_conn(raw)
            x["main"] = False
            out.append(x)
    return out


def all_conns(cfg: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    return [main_conn(cfg)] + extra_conns(cfg)


def conn_by_nick(nick: str) -> Optional[Dict[str, Any]]:
    """main/base, main'in takma adi ya da bir ek baglantinin takma adi (buyuk/kucuk harf onemsiz)."""
    n = (nick or "").strip().lower()
    if not n:
        return None
    if n in RESERVED_NICKS:
        return main_conn()
    for c in all_conns():
        if c["nick"] and c["nick"].lower() == n:
            return c
    return None


def resolve_sid(sid: str) -> Tuple[Dict[str, Any], str]:
    """Kart kimligi / formuldeki ad -> (baglanti, InfluxDB alan adi).
       'LCS10.AKS' -> (LCS10, 'AKS'); 'main.AKS' -> (main, 'AKS'); 'AKS' -> (main, 'AKS').
       Noktadan onceki kisim TANIMLI bir takma ad degilse ad oldugu gibi main'de aranir
       (alan adinda nokta olan eski sensorler bozulmaz)."""
    if "." in sid:
        head, rest = sid.split(".", 1)
        c = conn_by_nick(head)
        if c is not None and rest:
            return c, rest
    return main_conn(), sid


def field_of(sid: str) -> str:
    return resolve_sid(sid)[1]


def canonical_sid(name: str, src: str = "") -> str:
    """Webhook / elle girilen ad + istege bagli kaynak -> kart kimligi.
       main'deki sensorler ONEKSIZ ('AKS'); diger baglantilar 'TAKMA.alan'.
       Bilinmeyen kaynak -> ValueError."""
    name = (name or "").strip()
    if src and src.strip():
        plc = next((n for n in ADS.nicks() if n.lower() == src.strip().lower()), None)
        if plc is not None:                                   # ADS: PLC.alias
            return "{0}.{1}".format(plc, name)
    else:
        hit = ADS.lookup(name)
        if hit is not None:
            return "{0}.{1}".format(hit[0], hit[1] or name.split(".", 1)[1])
    conn, field = resolve_sid(name)
    if src and src.strip():
        c = conn_by_nick(src)
        if c is None:
            known = ", ".join(["main"] + [x["nick"] for x in extra_conns() if x["nick"]] + ADS.nicks())
            raise ValueError("Bilinmeyen kaynak '{0}'. Tanimli: {1}".format(src.strip(), known))
        conn = c
    if conn.get("main"):
        return field
    return "{0}.{1}".format(conn["nick"], field)


def apply_connections(old: Dict[str, Any], items: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Ayarlar penceresinden gelen TAM baglanti listesini (biri main) dogrular ve
       config alanlarina cevirir. Bos gelen sifre/token ESKISI korunur (tarayiciya
       gonderilmezler); clear_password / clear_token ile silinir."""
    if not isinstance(items, list) or not items:
        raise ValueError("En az bir baglanti gerekir.")
    olds = {(c["nick"].lower() if c["nick"] else ""): c for c in all_conns(old)}
    old_main = main_conn(old)
    rows = []
    mains = 0
    seen = set()
    for i, raw in enumerate(items):
        if not isinstance(raw, dict):
            continue
        c = _norm_conn(raw)
        is_main = bool(raw.get("main"))
        mains += 1 if is_main else 0
        label = c["nick"] or ("main" if is_main else "#{0}".format(i + 1))
        if c["nick"]:
            if not NICK_RE.match(c["nick"]):
                raise ValueError("Gecersiz takma ad '{0}': harfle baslar, A-Z a-z 0-9 _ (en fazla 24).".format(c["nick"]))
            if c["nick"].lower() in RESERVED_NICKS:
                raise ValueError("'{0}' ayrilmis bir addir (main/base her zaman ana baglantiyi gosterir).".format(c["nick"]))
            if c["nick"].lower() in seen:
                raise ValueError("Takma ad iki kez kullanilmis: {0}".format(c["nick"]))
            if c["nick"].lower() in [n.lower() for n in ADS.nicks()]:
                raise ValueError("'{0}' bir ADS PLC'sinin takma adi; baska bir ad secin.".format(c["nick"]))
            seen.add(c["nick"].lower())
        elif not is_main:
            raise ValueError("Ek baglantilarin takma adi zorunludur (satir {0}).".format(i + 1))
        if not c["url"]:
            raise ValueError("{0}: adres (URL) bos.".format(label))
        if not c["db"]:
            raise ValueError("{0}: veritabani / bucket adi bos.".format(label))
        prev = olds.get(c["nick"].lower()) if c["nick"] else (old_main if is_main else None)
        if prev is None and is_main:
            prev = old_main
        for key in ("password", "token"):
            if raw.get("clear_" + key):
                c[key] = ""
            elif not c[key] and prev is not None:
                c[key] = prev.get(key, "")
        c["main"] = is_main
        rows.append(c)
    if mains != 1:
        raise ValueError("Tam olarak BIR baglanti main olarak isaretlenmeli.")
    m = next(r for r in rows if r["main"])
    return {
        "influx_url": m["url"], "db": m["db"], "measurement": m["measurement"],
        "username": m["username"], "password": m["password"], "token": m["token"],
        "main_nick": m["nick"], "main_kind": m["kind"],
        "connections": [{k: r[k] for k in ("nick", "kind", "url", "db", "measurement",
                                            "username", "password", "token")}
                        for r in rows if not r["main"]],
    }


def public_conn(c: Dict[str, Any]) -> Dict[str, Any]:
    """Tarayiciya giden hali: sifre / token GONDERILMEZ, yalnizca kayitli olup olmadigi."""
    out = {k: c.get(k) for k in ("nick", "kind", "url", "db", "measurement", "username", "main")}
    out["has_password"] = bool(c.get("password"))
    out["has_token"] = bool(c.get("token"))
    return out


def public_config() -> Dict[str, Any]:
    out = {k: v for k, v in CONFIG.items() if k not in ("password", "token", "connections")}
    out["password"] = ""
    out["has_password"] = bool(CONFIG.get("password"))
    out["has_token"] = bool(CONFIG.get("token"))
    out["connections"] = [public_conn(c) for c in all_conns()]
    return out


CONFIG: Dict[str, Any] = load_config()

# ==========================================================================================
# 2) IN-MEMORY REACTIVE STATE  (sensor pool ONLY -- never time series data)
# ==========================================================================================

state: Dict[str, Any] = {
    # [{"sensor_id": "<influxdb adi>", "name": "<arayuz adi>", "unit": "...", "ts": 1699999999.0}]
    "pool_sensors": []
}

SENSOR_RE = re.compile(r"^[A-Za-z0-9_.\-]{1,128}$")


def valid_sensor(sensor_id: str) -> bool:
    return bool(sensor_id) and bool(SENSOR_RE.match(sensor_id))


class _Keep(object):
    """'Bu alana dokunma' anlamina gelen tekil isaretci (None = 'temizle' demektir)."""
    __slots__ = ()

    def __repr__(self) -> str:
        return "KEEP"


KEEP = _Keep()


def parse_limit(raw: Any) -> Any:
    """Esik degeri ayristirici.
       verilmemis            -> KEEP  (mevcut deger korunur)
       "" / "null" / "none"  -> None  (esik kaldirilir)
       sayi                  -> float"""
    if raw is KEEP or raw is None:
        return KEEP
    text = str(raw).strip()
    if text == "" or text.lower() in ("null", "none", "-"):
        return None
    try:
        val = float(text.replace(",", "."))
    except (TypeError, ValueError):
        return KEEP
    return val if math.isfinite(val) else None


EXPR_MAX = 512


def parse_expr(raw: Any) -> Any:
    """HESAP sensoru formulu ayristirici (formul METIN olarak saklanir; sunucu
       onu YORUMLAMAZ -- degerlendirme tarayicida yapilir, boylece preset
       havuzundaki gecici sensorler de ayni motoru kullanir).
       verilmemis  -> KEEP  (mevcut formul korunur)
       ""          -> None  (formul silinir; kart duz sensore doner)
       "=a*2"/"a*2"-> "a*2" (bastaki '=' arayuz sozdizimidir, saklanmaz)"""
    if raw is KEEP or raw is None:
        return KEEP
    text = str(raw).strip()
    if text == "":
        return None
    if text[0] == "=":
        text = text[1:].strip()
    if text == "":
        return None
    return text[:EXPR_MAX]


SOURCE_MAX = 256


def parse_source(raw: Any, is_url: bool = False) -> Any:
    """SENSOR BAZLI KAYNAK alani ayristirici (db / measurement / influx_url).

       Bu uc alanin her biri BIRBIRINDEN BAGIMSIZDIR: webhook'ta hangisi
       gonderildiyse yalnizca o, o sensor icin genel ayarin YERINE gecer.
       Gonderilmeyen alan genel ayardan (config.json) okunmaya devam eder.

       verilmemis -> KEEP  (mevcut deger korunur)
       ""         -> None  (gecersiz kilma KALKAR, genel ayara donulur)
       metin      -> metin (o sensor icin gecersiz kilma)"""
    if raw is KEEP or raw is None:
        return KEEP
    text = str(raw).strip()
    if text == "" or text.lower() in ("null", "none", "-"):
        return None
    text = text[:SOURCE_MAX]
    if is_url:
        text = text.rstrip("/")
    return text or None


# ==========================================================================================
# 3) DYNAMIC DOWNSAMPLING TABLE  (target: 1000-2000 points per query -> 60 FPS)
# ==========================================================================================

RANGE_TABLE: List[Dict[str, Any]] = [
    {"key": "5m",  "label": "5 Dk",   "seconds": 300},
    {"key": "10m", "label": "10 Dk",  "seconds": 600},
    {"key": "15m", "label": "15 Dk",  "seconds": 900},
    {"key": "30m", "label": "30 Dk",  "seconds": 1800},
    {"key": "1h",  "label": "1 Saat", "seconds": 3600},
    {"key": "2h",  "label": "2 Saat", "seconds": 7200},
    {"key": "3h",  "label": "3 Saat", "seconds": 10800},
    {"key": "4h",  "label": "4 Saat", "seconds": 14400},
    {"key": "5h",  "label": "5 Saat", "seconds": 18000},
    {"key": "10h", "label": "10 Saat", "seconds": 36000},
]
RANGE_MAP = {r["key"]: r for r in RANGE_TABLE}


def auto_interval_ms(seconds: int) -> int:
    """VARSAYILAN cozunurluk (milisaniye):
       5-10 Dk -> 1s | 15-30 Dk -> 2s | 1-2 Saat -> 5s | 3-5 Saat -> 15s | 10 Saat -> 30s"""
    if seconds <= 600:
        return 1000
    if seconds <= 1800:
        return 2000
    if seconds <= 7200:
        return 5000
    if seconds <= 18000:
        return 15000
    return 30000


# Varsayilan degerin UZERINE binen kademeli cozunurluk artisi.
#   fine=0 -> varsayilan      (10 Saat icin 30s)
#   fine=1 -> M  (yarisi)     (10 Saat icin 15s)
#   fine=2 -> F  (ceyregi)    (10 Saat icin 7500ms)
#   fine=3 -> tam ekran, M/F uzerine 1 kademe daha
FINE_MAX = 3
MIN_INTERVAL_MS = 100


def fine_interval_ms(base_ms: int, fine: Any) -> int:
    try:
        f = int(fine)
    except (TypeError, ValueError):
        f = 0
    f = max(0, min(FINE_MAX, f))
    return max(MIN_INTERVAL_MS, int(round(base_ms / float(2 ** f))))


def fmt_interval(ms: int) -> str:
    """InfluxQL GROUP BY time() birimi: tam saniyeyse '15s', degilse '7500ms'."""
    return "{0}s".format(ms // 1000) if ms % 1000 == 0 else "{0}ms".format(ms)


def auto_interval(seconds: int) -> str:
    return fmt_interval(auto_interval_ms(seconds))


# ==========================================================================================
# 4) ISO 8601  ->  FLOAT UNIX EPOCH SECONDS
# ==========================================================================================

def iso_to_epoch(value: Any) -> Optional[float]:
    """'2026-09-14T15:12:00Z' / '...T15:12:00.123456789Z' -> 1789...0.0 (float seconds)."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        v = float(value)
        if v > 1e17:      # nanoseconds
            return v / 1e9
        if v > 1e14:      # microseconds
            return v / 1e6
        if v > 1e11:      # milliseconds
            return v / 1e3
        return v
    txt = str(value).strip()
    if not txt:
        return None
    if txt.endswith("Z"):
        txt = txt[:-1] + "+00:00"
    # Python's fromisoformat accepts at most 6 fractional digits -> clamp nanoseconds
    if "." in txt:
        head, rest = txt.split(".", 1)
        frac, tail = "", ""
        for i, ch in enumerate(rest):
            if ch.isdigit():
                frac += ch
            else:
                tail = rest[i:]
                break
        frac = (frac + "000000")[:6]
        txt = head + "." + frac + tail
    try:
        dt = datetime.fromisoformat(txt)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


# ==========================================================================================
# 5) INFLUXQL CLIENT  (v1 /query REST endpoint)
# ==========================================================================================

def build_influxql(sensors: List[str], range_key: str, interval: str, measurement: str) -> str:
    # alan adi baglanti oneki OLMADAN sorgulanir, sonuc kart kimligiyle adlandirilir:
    #   last("AKS") AS "LCS10.AKS"     (main'deki kartlarda ikisi ayni: last("P1") AS "P1")
    selects = ", ".join('last("{0}") AS "{1}"'.format(field_of(s), s) for s in sensors)
    return (
        'SELECT {sel} FROM "{meas}" '
        'WHERE time > now() - {rng} '
        'GROUP BY time({ivl}) fill(none)'
    ).format(sel=selects, meas=measurement, rng=range_key, ivl=interval)


_HTTP: Dict[str, Any] = {"client": None, "loop": None}


def http_client() -> Any:
    """TEK, paylasilan HTTP istemcisi (keep-alive). Her sorguda yeni istemci acmak
       ~50 ms surer (sertifika deposu yuklenir; Windows'ta daha da uzun) ve bu sure
       boyunca sunucu baska hicbir istege bakamaz; ustelik her sorgu InfluxDB'ye
       yeni bir TCP baglantisi kurar. Grafik + alarm yoklamasi saniyede birkac
       sorgu yaptigi icin bu, arayuzun belirgin sekilde yavaslamasina yol aciyordu."""
    loop = asyncio.get_running_loop()
    client = _HTTP["client"]
    if client is None or _HTTP["loop"] is not loop or getattr(client, "is_closed", False):
        client = httpx.AsyncClient(timeout=20.0)
        _HTTP.update(client=client, loop=loop)
    return client


def conn_for(url: str, db: str) -> Dict[str, Any]:
    """Sorgunun gidecegi (url, db) icin kimlik bilgisi tasiyan baglanti: once url+db,
       sonra yalnizca url eslesmesi; hicbiri yoksa main (eski davranis)."""
    url = (url or "").rstrip("/")
    conns = all_conns()
    for c in conns:
        if c["url"] == url and c["db"] == db:
            return c
    for c in conns:
        if c["url"] == url:
            return c
    return conns[0]


def auth_kwargs(c: Dict[str, Any]) -> Dict[str, Any]:
    if c.get("kind") == "influx2":
        return {"headers": {"Authorization": "Token " + c.get("token", "")}} if c.get("token") else {}
    if c.get("username"):
        return {"auth": (c.get("username") or "", c.get("password") or "")}
    return {}


async def influx_query(query: str, base_url: Optional[str] = None,
                       db: Optional[str] = None) -> Dict[str, Any]:
    """base_url / db verilmezse main kullanilir. Kimlik bilgisi (kullanici/sifre ya da
       Influx 2 token'i) o url+db'yi tanimlayan baglantidan alinir."""
    cfg = CONFIG
    root = str(base_url if base_url else cfg["influx_url"]).rstrip("/")
    dbn = str(db if db else cfg["db"])
    params = {"db": dbn, "q": query}
    resp = await http_client().get(root + "/query", params=params, **auth_kwargs(conn_for(root, dbn)))
    resp.raise_for_status()
    return resp.json()


def sensor_source(sid: str) -> Tuple[str, str, str]:
    """Bir sensorun (influx_url, db, measurement) kaynagi.

       Karttaki deger doluysa ONU, bos ise genel ayari kullanir. Uc alan
       BIRBIRINDEN BAGIMSIZ cozulur -- yalnizca 'db' gonderilmis bir sensor,
       url ve measurement'i genel ayardan almaya devam eder."""
    rec = next((s for s in state["pool_sensors"] if s["sensor_id"] == sid), None) or {}
    conn = resolve_sid(sid)[0]
    url = rec.get("url") or conn.get("url") or ""
    db = rec.get("db") or conn.get("db") or ""
    meas = rec.get("meas") or conn.get("measurement") or "telemetry"
    return (str(url).rstrip("/"), str(db), str(meas))


def group_by_source(sids: List[str]) -> "OrderedDict[Tuple[str, str, str], List[str]]":
    """Ayni (url, db, measurement) ucluIsunu paylasan sensorler TEK sorguda
       toplanir; farkli kaynaklar ayri sorgulara boluner."""
    groups: "OrderedDict[Tuple[str, str, str], List[str]]" = OrderedDict()
    for sid in sids:
        groups.setdefault(sensor_source(sid), []).append(sid)
    return groups


def mock_series(sensor_id: str, seconds: int, interval_sec: float) -> Dict[str, List[Any]]:
    """Synthetic waveform for MOCK_* sensors so the UI is testable without a live DB.
    Computed on the fly, never stored."""
    now = time.time()
    start = now - seconds
    seed = sum(ord(c) for c in sensor_id)
    rnd = random.Random(seed)
    amp = 10 + (seed % 90)
    base = (seed % 40)
    freq = 1.0 / (60.0 + (seed % 240))
    ts: List[float] = []
    vals: List[Optional[float]] = []
    t = start
    while t <= now:
        v = base + amp * math.sin(2 * math.pi * freq * t) + rnd.uniform(-amp * 0.03, amp * 0.03)
        ts.append(round(t, 3))
        vals.append(round(v, 4))
        t += interval_sec
    return {"t": ts, "v": vals}


# ==========================================================================================
# 5b) GLOBAL PRESET DEPOSU  (presets.json -> TUM PC / TUM TARAYICI ayni listeyi gorur)
# ==========================================================================================

PRESET_PATH = os.path.join(BASE_DIR, "presets.json")
_PRESET_LOCK = threading.Lock()
PRESET_NAME_RE = re.compile(r"^[^\x00-\x1f/\\]{1,64}$")


def valid_preset_name(name: str) -> bool:
    return bool(name) and bool(PRESET_NAME_RE.match(name))


def load_presets() -> Dict[str, Any]:
    try:
        if os.path.exists(PRESET_PATH):
            with open(PRESET_PATH, "r", encoding="utf-8") as fh:
                disk = json.load(fh)
            if isinstance(disk, dict):
                return disk
    except Exception as exc:  # bozuk dosya servisi asla oldurmesin
        print("[PRESET] read error:", exc)
    return {}


def write_presets(data: Dict[str, Any]) -> None:
    tmp = PRESET_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=2, ensure_ascii=False)
    os.replace(tmp, PRESET_PATH)


def preset_names() -> List[str]:
    return sorted(load_presets().keys(), key=lambda s: s.lower())


# ==========================================================================================
# 5c) MALZEME TABLOLARI  (materials.json -> TUM PC'ler ayni listeyi gorur)
#     CSV: temp [degC], dens [kg/m3], cp [J/kg·K], dvis [Pa·s], cond [W/m·K]
#     Formulde:  SU_dens(T1)  SU_cp(25)  SU_dvis(x)  SU_cond(x)  (tarayicida ara degerlenir)
# ==========================================================================================

MATERIAL_PATH = os.path.join(BASE_DIR, "materials.json")
_MAT_LOCK = threading.Lock()
MAT_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,31}$")
# (sutun, ZORUNLU birim) -- birimler sabittir, donusum yapilmaz
MAT_COLS: List[Tuple[str, str]] = [
    ("temp", "degC"), ("dens", "kg/m3"), ("cp", "J/kg·K"), ("dvis", "Pa·s"), ("cond", "W/m·K"),
]
MAT_MAX_ROWS = 5000


def _unit_key(unit: str) -> str:
    """Birim karsilastirmasi: buyuk/kucuk harf, bosluk ve carpim isareti (· . * ya da
       Excel'in bozdugu 'Â·') onemsiz. 'J/kg·K' -> 'j/kgk', 'Pa·s' -> 'pas'."""
    return re.sub(r"[^a-z0-9/]", "", (unit or "").lower())


def parse_material_csv(text: str) -> List[List[float]]:
    """Malzeme CSV'sini dogrular, [[temp, dens, cp, dvis, cond], ...] (temp'e gore sirali) doner.
       Hata durumunda ValueError (mesaj kullaniciya gosterilir)."""
    lines = [ln.strip() for ln in (text or "").lstrip("\ufeff").splitlines() if ln.strip()]
    if len(lines) < 3:
        raise ValueError("En az bir baslik satiri ve iki veri satiri gerekir.")
    head = lines[0]
    delim = max([";", "\t", ","], key=head.count)
    cells = [c.strip().strip('"') for c in head.split(delim)]
    pos: Dict[str, int] = {}
    for idx, cell in enumerate(cells):
        m = re.match(r"^([A-Za-z]+)\s*\[(.*)\]$", cell)
        if not m:
            raise ValueError("Baslik hatali: '{0}' (bicim: ad [birim])".format(cell))
        col, unit = m.group(1).lower(), m.group(2).strip()
        want = dict(MAT_COLS).get(col)
        if want is None:
            raise ValueError("Bilinmeyen sutun: '{0}'".format(cell))
        if _unit_key(unit) != _unit_key(want):
            raise ValueError("'{0}' sutununun birimi [{1}] olmali, CSV'de [{2}]".format(col, want, unit))
        if col in pos:
            raise ValueError("Sutun iki kez var: '{0}'".format(col))
        pos[col] = idx
    missing = [c for c, _ in MAT_COLS if c not in pos]
    if missing:
        raise ValueError("Eksik sutun: " + ", ".join(missing))
    rows: List[List[float]] = []
    for no, line in enumerate(lines[1:], start=2):
        parts = [c.strip().strip('"') for c in line.split(delim)]
        if len(parts) != len(cells):
            raise ValueError("{0}. satirda {1} deger var, {2} olmali".format(no, len(parts), len(cells)))
        row = []
        for col, _ in MAT_COLS:
            raw = parts[pos[col]]
            if delim != ",":
                raw = raw.replace(",", ".")          # 998,73 (Turkce Excel)
            try:
                val = float(raw)
            except ValueError:
                raise ValueError("{0}. satir, {1}: sayi degil ('{2}')".format(no, col, parts[pos[col]]))
            if not math.isfinite(val):
                raise ValueError("{0}. satir, {1}: gecersiz sayi".format(no, col))
            row.append(val)
        rows.append(row)
    if len(rows) > MAT_MAX_ROWS:
        raise ValueError("En fazla {0} satir.".format(MAT_MAX_ROWS))
    rows.sort(key=lambda r: r[0])
    for a, b in zip(rows, rows[1:]):
        if a[0] == b[0]:
            raise ValueError("Ayni sicaklik iki kez var: {0} degC".format(a[0]))
    return rows


def load_materials() -> Dict[str, Any]:
    try:
        if os.path.exists(MATERIAL_PATH):
            with open(MATERIAL_PATH, "r", encoding="utf-8") as fh:
                disk = json.load(fh)
            if isinstance(disk, dict):
                return disk
    except Exception as exc:  # bozuk dosya servisi asla oldurmesin
        print("[MATERIAL] read error:", exc)
    return {}


def write_materials(data: Dict[str, Any]) -> None:
    tmp = MATERIAL_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1, ensure_ascii=False)
    os.replace(tmp, MATERIAL_PATH)


# ==========================================================================================
# 5d) KULLANICI FONKSIYONLARI VE SABITLERI  (userfx.json -> TUM PC'ler ayni listeyi gorur)
#     f(x, y=2) = x + y*x + PS04_T - g(y)      |      K_POMPA = 0.85
#     Govde METIN olarak saklanir; derleme/degerlendirme tarayicida (formul motoru).
# ==========================================================================================

USERFX_PATH = os.environ.get("BENCHMONITOR_USERFX_FILE") or os.path.join(BASE_DIR, "userfx.json")
_UFX_LOCK = threading.Lock()
UFX_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,31}$")
UFX_BODY_MAX = 2000
# Yerlesik fonksiyon adlari (formul motorundaki FXFUN ile ayni; test_userfx_ui.js esitligi denetler)
BUILTIN_FX = (
    "sqrt", "abs", "sign", "exp", "ln", "log", "log10", "log2", "pow", "mod", "hypot", "round",
    "floor", "ceil", "trunc", "min", "max", "sum", "avg", "mean", "clamp", "sin", "cos", "tan",
    "asin", "acos", "atan", "atan2", "deg", "rad", "if", "coalesce", "ma", "lpf", "hpf", "median",
    "deriv", "r1233zde_sattemp", "r1233zde_satpre",
)
_MAT_SUFFIX_RE = re.compile(r"_(dens|cp|dvis|cond)$", re.I)


def load_userfx() -> Dict[str, Any]:
    data: Dict[str, Any] = {"functions": {}, "constants": {}}
    try:
        if os.path.exists(USERFX_PATH):
            with open(USERFX_PATH, "r", encoding="utf-8") as fh:
                disk = json.load(fh)
            if isinstance(disk, dict):
                data["functions"] = disk.get("functions") or {}
                data["constants"] = disk.get("constants") or {}
    except Exception as exc:  # bozuk dosya servisi oldurmesin
        print("[USERFX] read error:", exc)
    return data


def write_userfx(data: Dict[str, Any]) -> None:
    tmp = USERFX_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1, ensure_ascii=False)
    os.replace(tmp, USERFX_PATH)


def ufx_name_error(name: str, kind: str, data: Dict[str, Any], old: str = "") -> Optional[str]:
    """Ad kurallari: tanimlayici, yerlesik/malzeme fonksiyonuyla ve baska bir kullanici
       fonksiyonu/sabitiyle CAKISMAZ (buyuk/kucuk harf onemsiz)."""
    if not UFX_NAME_RE.match(name or ""):
        return "Gecersiz ad '{0}': harf ya da _ ile baslar, A-Z a-z 0-9 _ (en fazla 32).".format(name)
    low = name.lower()
    if low in BUILTIN_FX or low in ("pi", "e", "main", "base"):
        return "'{0}' yerlesik bir ad; baska bir ad secin.".format(name)
    if kind == "function" and _MAT_SUFFIX_RE.search(name):
        return "'{0}' malzeme fonksiyonu gibi gorunuyor (_dens/_cp/_dvis/_cond ile bitmesin).".format(name)
    for k2 in ("functions", "constants"):
        for other in data.get(k2, {}):
            if other.lower() == low and other != old:
                return "'{0}' zaten tanimli ({1}).".format(other, "fonksiyon" if k2 == "functions" else "sabit")
    return None


def userfx_payload() -> Dict[str, Any]:
    d = load_userfx()
    return {"type": "userfx", "functions": d["functions"], "constants": d["constants"]}


# ==========================================================================================
# 5e) ADS (Beckhoff TwinCAT)  --  SALT OKUMA, RAM'de halka tampon
# ------------------------------------------------------------------------------------------
#   ads.json: {"plcs": [{nick, netid, port, ip, rate_ms, window_min}],
#              "vars": [{plc, alias, symbol}]}
#   * Her PLC icin TEK baglanti ve TEK okuma iplligi (AdsPoller). Tum degiskenler
#     read_list_by_name ile (toplu okuma) her rate_ms'de bir okunur.
#   * Kart kimligi  NICK.alias  (PLC.XYZSD). /api/data ve /api/last bu adlari InfluxDB'ye
#     gondermez, tampondan cevaplar (GROUP BY time() ile ayni mutlak kova hizasi).
#   * PLC'ye ASLA yazilmaz: kodda write_* cagrisi yoktur.
#   * netid "mock" -> pyads olmadan sentetik dalga (testler ve deneme icin).
#   * pyads yalnizca ADS kullanilinca ve okuma iplliginde yuklenir: kurulu degilse ya da
#     Windows'ta TcAdsDll.dll (TwinCAT ADS router) yoksa uygulamanin geri kalani etkilenmez.
# ------------------------------------------------------------------------------------------
ADS_PATH = os.environ.get("BENCHMONITOR_ADS_FILE") or os.path.join(BASE_DIR, "ads.json")
ADS_NETID_RE = re.compile(r"^\d{1,3}(\.\d{1,3}){5}$")
ADS_ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,31}$")
ADS_SYMBOL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_.\[\]^,]*$")
ADS_MAX_SAMPLES = 1000000             # PLC basina tampon ust siniri (degisken basina ~8 MB)
ADS_STATES = {0: "INVALID", 1: "IDLE", 2: "RESET", 3: "INIT", 4: "START", 5: "RUN", 6: "STOP",
              7: "SAVECFG", 8: "LOADCFG", 9: "POWERFAILURE", 10: "POWERGOOD", 11: "ERROR",
              12: "SHUTDOWN", 13: "SUSPEND", 14: "RESUME", 15: "CONFIG", 16: "RECONFIG"}
_ADS_LOCK = threading.Lock()


def _ads_default() -> Dict[str, Any]:
    return {"plcs": [], "vars": []}


def load_ads() -> Dict[str, Any]:
    try:
        if os.path.exists(ADS_PATH):
            with open(ADS_PATH, "r", encoding="utf-8") as fh:
                d = json.load(fh)
            if isinstance(d, dict):
                return {"plcs": [p for p in (d.get("plcs") or []) if isinstance(p, dict)],
                        "vars": [v for v in (d.get("vars") or []) if isinstance(v, dict)]}
    except Exception as exc:
        print("[ADS] read error:", exc)
    return _ads_default()


def write_ads(data: Dict[str, Any]) -> None:
    tmp = ADS_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2)
    os.replace(tmp, ADS_PATH)


def validate_ads(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Ayarlar penceresinden gelen TAM ADS listesini dogrular -> ads.json icerigi.
       Takma adlar InfluxDB baglantilariyla da cakismamali."""
    influx = {c["nick"].lower() for c in all_conns() if c["nick"]}
    plcs, seen = [], {}
    for i, p in enumerate((raw or {}).get("plcs") or []):
        nick = str(p.get("nick") or "").strip()
        label = nick or "#{0}".format(i + 1)
        if not NICK_RE.match(nick):
            raise ValueError("PLC takma adi gecersiz '{0}': harfle baslar, A-Z a-z 0-9 _ (en fazla 24).".format(nick))
        low = nick.lower()
        if low in RESERVED_NICKS:
            raise ValueError("'{0}' ayrilmis bir addir.".format(nick))
        if low in influx:
            raise ValueError("'{0}' bir InfluxDB baglantisinin takma adi; baska bir ad secin.".format(nick))
        if low in seen:
            raise ValueError("PLC takma adi iki kez kullanilmis: {0}".format(nick))
        netid = str(p.get("netid") or "").strip()
        if netid.lower() != "mock" and not ADS_NETID_RE.match(netid):
            raise ValueError("{0}: AMS NetID 6 sayidan olusur (ornek 169.254.108.133.1.1).".format(label))
        try:
            port = int(p.get("port") or 851)
            rate = int(p.get("rate_ms") or 100)
            window = int(p.get("window_min") or 120)
        except (TypeError, ValueError):
            raise ValueError("{0}: port / periyot / pencere sayi olmali.".format(label))
        if not 1 <= port <= 65535:
            raise ValueError("{0}: port 1..65535 (TwinCAT 3: 851, 852 ...; TwinCAT 2: 801).".format(label))
        if not 20 <= rate <= 60000:
            raise ValueError("{0}: okuma periyodu 20..60000 ms.".format(label))
        if not 1 <= window <= 1440:
            raise ValueError("{0}: tampon penceresi 1..1440 dakika.".format(label))
        ip = str(p.get("ip") or "").strip()
        if ip and not re.match(r"^[A-Za-z0-9.\-:]+$", ip):
            raise ValueError("{0}: IP adresi gecersiz.".format(label))
        seen[low] = nick
        plcs.append({"nick": nick, "netid": netid, "port": port, "ip": ip, "rate_ms": rate, "window_min": window})
    out_vars, keys = [], set()
    for i, v in enumerate((raw or {}).get("vars") or []):
        plc = str(v.get("plc") or "").strip()
        alias = str(v.get("alias") or "").strip()
        symbol = str(v.get("symbol") or "").strip()
        if not alias and not symbol:
            continue                                  # bos satir
        if plc.lower() not in seen:
            raise ValueError("Degisken {0}: PLC '{1}' tanimli degil.".format(alias or i + 1, plc))
        if not ADS_ALIAS_RE.match(alias):
            raise ValueError("Degisken adi gecersiz '{0}': harf ya da _ ile baslar, A-Z a-z 0-9 _ (en fazla 32).".format(alias))
        if not symbol or not ADS_SYMBOL_RE.match(symbol):
            raise ValueError("{0}: ADS sembol yolu gecersiz '{1}' (ornek MAIN.fTemp, GVL.aDizi[3]).".format(alias, symbol))
        key = (plc.lower(), alias.lower())
        if key in keys:
            raise ValueError("{0}.{1} iki kez tanimlanmis.".format(seen[plc.lower()], alias))
        keys.add(key)
        out_vars.append({"plc": seen[plc.lower()], "alias": alias, "symbol": symbol})
    return {"plcs": plcs, "vars": out_vars}


def ads_hint(err: str) -> str:
    """Hata metni -> Turkce cozum onerisi."""
    e = (err or "").lower()
    code = None
    m = re.search(r"\((\d+)\)", err or "")
    if m:
        code = int(m.group(1))
    if "pyads" in e and ("no module" in e or "import" in e):
        return "pyads kurulu degil: pip install pyads (kurulum paketi bunu icerir)."
    if "tcadsdll" in e or "could not find module" in e or "winerror 126" in e:
        return ("TcAdsDll.dll bulunamadi: bu PC'ye TwinCAT ADS router kurulmali "
                "(TwinCAT 3 XAR/XAE ya da 'TwinCAT ADS' / TC1000 kurulumu).")
    if code in (6, 7):
        return ("Hedef bulunamadi (ADS {0}): PLC'de bu PC icin ROUTE eklenmeli "
                "(TwinCAT > Router > Edit Routes) ve AMS NetID / port dogru olmali.").format(code)
    if code == 1808:
        return "Sembol bulunamadi (1808): tam yolu yazin, ornek MAIN.fTemp ya da GVL.bStart (buyuk/kucuk harf ve nokta onemli)."
    if code == 1861 or "timeout" in e or "timed out" in e:
        return "Zaman asimi: PLC kapali, ag yok ya da guvenlik duvari TCP 48898 portunu engelliyor."
    if code in (1792, 1793, 1794):
        return "Port/aygit hazir degil: port numarasini kontrol edin (TwinCAT 3 PLC1 = 851, PLC2 = 852; TwinCAT 2 = 801)."
    if code == 1798 or code == 1797:
        return "Port acilamadi / gecersiz grup: dogru PLC runtime portu mu? (851/852/801)"
    return ""


class AdsRing(object):
    """Sabit kapasiteli halka tampon: ortak zaman dizisi + degisken basina deger dizisi
       (array('d'): ornek basina 8 bayt; 2 saat x 100 ms = 72 000 ornek ~ 0,6 MB/degisken)."""

    def __init__(self, capacity: int, aliases: List[str]) -> None:
        from array import array
        self.cap = max(10, int(capacity))
        self.t = array("d", [0.0]) * self.cap
        self.v = {a: array("d", [float("nan")]) * self.cap for a in aliases}
        self.head = 0          # bir sonraki yazma yeri
        self.n = 0
        self.lock = threading.Lock()

    def append(self, ts: float, vals: Dict[str, Optional[float]]) -> None:
        nan = float("nan")
        with self.lock:
            i = self.head
            self.t[i] = ts
            for a, arr in self.v.items():
                x = vals.get(a)
                arr[i] = nan if x is None else x
            self.head = (i + 1) % self.cap
            if self.n < self.cap:
                self.n += 1

    def _idx(self, k: int) -> int:
        """k = 0 en eski ornek"""
        return (self.head - self.n + k) % self.cap

    def last(self, alias: str) -> Tuple[Optional[float], Optional[float]]:
        with self.lock:
            arr = self.v.get(alias)
            if arr is None or not self.n:
                return None, None
            i = (self.head - 1) % self.cap
            x = arr[i]
            return self.t[i], (None if x != x else x)

    def bucketed(self, alias: str, t0: float, ivl: float) -> List[Tuple[float, Optional[float]]]:
        """t > t0 orneklerini ivl saniyelik mutlak kovalara boler; kovanin SON degeri
           (InfluxQL last() + GROUP BY time() ile ayni)."""
        out: List[Tuple[float, Optional[float]]] = []
        with self.lock:
            arr = self.v.get(alias)
            if arr is None or not self.n:
                return out
            lo, hi = 0, self.n                        # ilk t > t0 (zaman artan) -> ikili arama
            while lo < hi:
                mid = (lo + hi) // 2
                if self.t[self._idx(mid)] > t0:
                    hi = mid
                else:
                    lo = mid + 1
            cur_b, cur_v = None, None
            for k in range(lo, self.n):
                i = self._idx(k)
                x = arr[i]
                if x != x:
                    continue
                b = math.floor(self.t[i] / ivl) * ivl
                if cur_b is not None and b != cur_b:
                    out.append((cur_b, cur_v))
                cur_b, cur_v = b, x
            if cur_b is not None:
                out.append((cur_b, cur_v))
        return out


def _ads_err(exc: BaseException) -> str:
    """'ADSError: ADSError: ...' gibi cift onekleri onler."""
    txt = str(exc).strip()
    name = type(exc).__name__
    return txt if txt.startswith(name) else "{0}: {1}".format(name, txt)


def _ads_num(x: Any) -> Optional[float]:
    if isinstance(x, bool):
        return 1.0 if x else 0.0
    if isinstance(x, (int, float)):
        f = float(x)
        return f if math.isfinite(f) else None
    return None


class AdsPoller(threading.Thread):
    """Bir PLC: baglan -> toplu oku (rate_ms) -> tampona yaz. Hata olursa kapat ve
       1, 2, 4, 8, 10, 10 ... sn bekleyerek yeniden dene. YAZMA YOK."""

    def __init__(self, plc: Dict[str, Any], variables: List[Dict[str, Any]]) -> None:
        super().__init__(name="ads-" + plc["nick"], daemon=True)
        self.plc = dict(plc)
        self.vars = list(variables)                     # [{alias, symbol}]
        cap = min(ADS_MAX_SAMPLES, int(plc["window_min"] * 60000 / plc["rate_ms"]) + 1)
        self.ring = AdsRing(cap, [v["alias"] for v in self.vars])
        self.stop_ev = threading.Event()
        self.io_lock = threading.Lock()                 # tek baglanti: okuma ve Test sirayla
        self.conn: Any = None
        self.mock = str(plc["netid"]).lower() == "mock"
        self.status: Dict[str, Any] = {"connected": False, "state": None, "state_name": "", "error": "",
                                       "hint": "", "reads": 0, "fails": 0, "since": None,
                                       "last_ts": None, "rate_ms_actual": None, "bad": {}}
        self.bad: Dict[str, str] = {}                   # symbol -> hata (toplu okumadan cikarilir)
        self._bad_retry = 0.0

    def sig(self) -> str:
        return json.dumps([self.plc, self.vars], sort_keys=True)

    # ------------------------------------------------------------------ baglanti
    def _open(self) -> None:
        if self.mock:
            self.conn = "mock"
            return
        import pyads                                    # noqa: lazy -- yalnizca ADS kullanilinca
        c = pyads.Connection(self.plc["netid"], int(self.plc["port"]), self.plc["ip"] or None)
        c.open()
        self.conn = c

    def _close(self) -> None:
        c, self.conn = self.conn, None
        if c is not None and c != "mock":
            try:
                c.close()
            except Exception:
                pass

    def _state(self) -> Tuple[int, int]:
        if self.mock:
            return 5, 0
        st = self.conn.read_state()
        return (int(st[0]), int(st[1])) if st else (0, 0)

    def _mock_read(self, symbols: List[str]) -> Dict[str, Any]:
        t = time.time()
        out: Dict[str, Any] = {}
        for s in symbols:
            if "YOK" in s.upper():
                raise RuntimeError("ADSError: symbol not found (1808). " + s)
            h = (sum(ord(ch) for ch in s) % 97) / 97.0
            out[s] = round(50 + 40 * math.sin(t / (3 + 7 * h) + h * 6.28), 4)
        return out

    def _read(self, symbols: List[str]) -> Dict[str, Any]:
        if self.mock:
            return self._mock_read(symbols)
        return self.conn.read_list_by_name(symbols)

    def _probe(self, symbol: str) -> Optional[str]:
        """Tek sembolu dene; hata metni ya da None."""
        try:
            self._read([symbol])
            return None
        except Exception as exc:
            return _ads_err(exc)

    def read_symbols(self, symbols: List[str]) -> Dict[str, Any]:
        """Test icin: baglantiyi okuma iplligiyle paylasir (ayni anda tek istek)."""
        with self.io_lock:
            if self.conn is None:
                raise RuntimeError("Baglanti yok: " + (self.status.get("error") or "baglaniliyor"))
            out: Dict[str, Any] = {}
            for s in symbols:
                try:
                    if self.mock:
                        v = self._mock_read([s])[s]
                        out[s] = {"ok": True, "value": v, "type": "LREAL"}
                    else:
                        sym = self.conn.get_symbol(s)
                        v = sym.read()
                        out[s] = {"ok": True, "value": v if _ads_num(v) is not None else str(v)[:80],
                                  "type": str(getattr(sym, "symbol_type", "") or "")}
                except Exception as exc:
                    msg = _ads_err(exc)
                    out[s] = {"ok": False, "error": msg, "hint": ads_hint(msg)}
            return out

    # ------------------------------------------------------------------ dongu
    def run(self) -> None:
        backoff = 1.0
        rate = self.plc["rate_ms"] / 1000.0
        by_sym = {v["symbol"]: v["alias"] for v in self.vars}
        while not self.stop_ev.is_set():
            try:
                with self.io_lock:
                    self._open()
                    st = self._state()
                self.status.update(connected=True, state=st[0], state_name=ADS_STATES.get(st[0], str(st[0])),
                                   error="", hint="", since=time.time())
                backoff = 1.0
                nxt = time.time()
                last_state = time.time()
                prev_ts = None
                while not self.stop_ev.is_set():
                    good = [s for s in by_sym if s not in self.bad]
                    now = time.time()
                    if self.bad and now >= self._bad_retry:      # hatali semboller 30 sn'de bir yeniden denenir
                        with self.io_lock:
                            for s in list(self.bad):
                                if self._probe(s) is None:
                                    del self.bad[s]
                        self._bad_retry = now + 30
                        good = [s for s in by_sym if s not in self.bad]
                    vals: Dict[str, Optional[float]] = {}
                    if good:
                        try:
                            with self.io_lock:
                                raw = self._read(good)
                        except Exception as exc:
                            msg = str(exc)
                            if "1808" not in msg:
                                raise
                            with self.io_lock:                  # hangi sembol? tek tek bul
                                for s in good:
                                    e = self._probe(s)
                                    if e:
                                        self.bad[s] = e
                            self._bad_retry = time.time() + 30
                            continue
                        for s, x in (raw or {}).items():
                            a = by_sym.get(s)
                            if a is not None:
                                vals[a] = _ads_num(x)
                    ts = time.time()
                    self.ring.append(ts, vals)
                    self.status["reads"] += 1
                    self.status["last_ts"] = ts
                    if prev_ts is not None:
                        dt = (ts - prev_ts) * 1000.0
                        old = self.status["rate_ms_actual"]
                        self.status["rate_ms_actual"] = round(dt if old is None else old * 0.9 + dt * 0.1, 1)
                    prev_ts = ts
                    self.status["bad"] = {s: {"error": e, "hint": ads_hint(e)} for s, e in self.bad.items()}
                    if ts - last_state > 2.0:
                        with self.io_lock:
                            st = self._state()
                        self.status.update(state=st[0], state_name=ADS_STATES.get(st[0], str(st[0])))
                        last_state = ts
                    nxt += rate
                    delay = nxt - time.time()
                    if delay < 0:                               # geride kaldiysak yetismeye calisma
                        nxt = time.time()
                        delay = 0
                    self.stop_ev.wait(delay)
            except Exception as exc:
                msg = _ads_err(exc)
                self.status.update(connected=False, error=msg, hint=ads_hint(msg), since=None)
                self.status["fails"] += 1
                with self.io_lock:
                    self._close()
                self.stop_ev.wait(backoff)
                backoff = min(10.0, backoff * 2)
        with self.io_lock:
            self._close()
        self.status["connected"] = False


class AdsManager(object):
    def __init__(self) -> None:
        self.pollers: Dict[str, AdsPoller] = {}         # nick.lower() -> poller
        self.cfg: Dict[str, Any] = _ads_default()
        self.lock = threading.Lock()

    def apply(self, cfg: Dict[str, Any]) -> None:
        """Yeni yapilandirma: degismeyen PLC'lerin iplligine (ve tamponuna) dokunulmaz."""
        with self.lock:
            self.cfg = cfg
            want: Dict[str, AdsPoller] = {}
            for p in cfg.get("plcs") or []:
                vs = [{"alias": v["alias"], "symbol": v["symbol"]} for v in cfg.get("vars") or []
                      if v["plc"].lower() == p["nick"].lower()]
                cand = AdsPoller(p, vs)
                old = self.pollers.get(p["nick"].lower())
                if old is not None and old.sig() == cand.sig() and old.is_alive():
                    want[p["nick"].lower()] = old
                else:
                    want[p["nick"].lower()] = cand
            for k, old in self.pollers.items():
                if want.get(k) is not old:
                    old.stop_ev.set()
            for k, pl in want.items():
                if not pl.is_alive() and not pl.stop_ev.is_set():
                    pl.start()
            self.pollers = want

    def stop_all(self) -> None:
        with self.lock:
            for p in self.pollers.values():
                p.stop_ev.set()
            self.pollers = {}

    def nicks(self) -> List[str]:
        return [p["nick"] for p in self.cfg.get("plcs") or []]

    def lookup(self, sid: str) -> Optional[Tuple[str, Optional[str]]]:
        """'PLC.XYZSD' -> (PLC, XYZSD) ; takma ad ADS'e aitse ama degisken tanimsizsa (PLC, None).
           ADS'e ait degilse None."""
        if "." not in (sid or ""):
            return None
        head, rest = sid.split(".", 1)
        nick = next((n for n in self.nicks() if n.lower() == head.lower()), None)
        if nick is None:
            return None
        alias = next((v["alias"] for v in self.cfg.get("vars") or []
                      if v["plc"].lower() == nick.lower() and v["alias"].lower() == rest.lower()), None)
        return nick, alias

    def poller(self, nick: str) -> Optional[AdsPoller]:
        return self.pollers.get((nick or "").lower())

    def bucketed(self, sid: str, t0: float, ivl: float) -> List[Tuple[float, Optional[float]]]:
        hit = self.lookup(sid)
        pl = self.poller(hit[0]) if hit and hit[1] else None
        return pl.ring.bucketed(hit[1], t0, ivl) if pl else []

    def last(self, sid: str) -> Optional[float]:
        hit = self.lookup(sid)
        pl = self.poller(hit[0]) if hit and hit[1] else None
        if pl is None:
            return None
        ts, v = pl.ring.last(hit[1])
        stale = max(10.0, 50 * pl.plc["rate_ms"] / 1000.0)
        if ts is None or time.time() - ts > stale:
            return None                                  # baglanti koptu: eski degeri gosterme
        return v

    def status(self) -> Dict[str, Any]:
        out = []
        for p in self.cfg.get("plcs") or []:
            pl = self.poller(p["nick"])
            st = dict(pl.status) if pl else {"connected": False, "error": "calismiyor"}
            st["nick"] = p["nick"]
            st["mock"] = str(p["netid"]).lower() == "mock"
            st["samples"] = pl.ring.n if pl else 0
            st["capacity"] = pl.ring.cap if pl else 0
            vals = {}
            if pl:
                for v in pl.vars:
                    ts, x = pl.ring.last(v["alias"])
                    vals[v["alias"]] = x
            st["values"] = vals
            out.append(st)
        return {"plcs": out}


ADS = AdsManager()
try:
    ADS.apply(validate_ads(load_ads()))
except Exception as _exc:                   # bozuk ads.json uygulamayi durdurmasin
    print("[ADS] yapilandirma yuklenemedi:", _exc)


def ads_payload() -> Dict[str, Any]:
    return {"type": "ads", "nicks": ADS.nicks(),
            "vars": [p["plc"] + "." + p["alias"] for p in ADS.cfg.get("vars") or []]}


# ==========================================================================================
# 6) WEBSOCKET HUB  (reactive pool -> all connected screens, no F5)
# ==========================================================================================

class Hub:
    def __init__(self) -> None:
        self.clients: List[WebSocket] = []
        self.lock = asyncio.Lock()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        async with self.lock:
            self.clients.append(ws)

    async def disconnect(self, ws: WebSocket) -> None:
        async with self.lock:
            if ws in self.clients:
                self.clients.remove(ws)

    async def broadcast(self, payload: Dict[str, Any]) -> None:
        dead: List[WebSocket] = []
        async with self.lock:
            targets = list(self.clients)
        for ws in targets:
            try:
                await ws.send_text(json.dumps(payload))
            except Exception:
                dead.append(ws)
        if dead:
            async with self.lock:
                for ws in dead:
                    if ws in self.clients:
                        self.clients.remove(ws)


hub = Hub()


def pool_payload() -> Dict[str, Any]:
    return {"type": "pool", "sensors": state["pool_sensors"]}


# Sol paneldeki kartlar (esikler, formuller, kaynaklar, sira dahil) diske yazilir:
# servis yeniden baslasa / guncellense de kartlar geri gelir.
POOL_PATH = os.environ.get("BENCHMONITOR_POOL_FILE") or os.path.join(BASE_DIR, "pool.json")


def save_pool() -> None:
    try:
        tmp = POOL_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(state["pool_sensors"], fh, ensure_ascii=False)
        os.replace(tmp, POOL_PATH)
    except Exception as exc:  # disk hatasi canli izlemeyi durdurmasin
        print("[POOL] yazilamadi:", exc)


def load_pool() -> None:
    try:
        if os.path.exists(POOL_PATH):
            with open(POOL_PATH, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            if isinstance(data, list):
                state["pool_sensors"] = [x for x in data if isinstance(x, dict) and valid_sensor(str(x.get("sensor_id", "")))]
    except Exception as exc:
        print("[POOL] okunamadi, bos havuzla baslaniyor:", exc)


async def publish_pool() -> None:
    """Havuz degisti: diske yaz + tum ekranlara yayinla."""
    save_pool()
    await hub.broadcast(pool_payload())


load_pool()


def preset_payload() -> Dict[str, Any]:
    return {"type": "presets", "names": preset_names()}


def material_payload() -> Dict[str, Any]:
    return {"type": "materials", "materials": load_materials()}


# ==========================================================================================
# 7) EMBEDDED FRONTEND (HTML + CSS + JS)
# ==========================================================================================

INDEX_HTML = r"""<!DOCTYPE html>
<html lang="tr">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Test Bench Monitor</title>
<link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'><rect width='16' height='16' rx='3' fill='%230d1017'/><path d='M2 11l3-4 3 3 3-6 3 5' stroke='%234ea1ff' fill='none' stroke-width='1.7'/></svg>">

<!--VENDOR-->

<style>
:root{
  --bg:#0d1017; --panel:#141924; --panel2:#1a2030; --line:#252c3d;
  --txt:#dfe4ee; --dim:#8a93a6; --accent:#4ea1ff; --ok:#3ddc84; --warn:#ffb454; --bad:#ff5c6c;
}
*{box-sizing:border-box}
html,body{height:100%}
/* Koyu kaydirma cubuklari (sol havuz, malzeme penceresi, ...). color-scheme tarayicinin
   yerel kontrollerini de koyu cizer; webkit kurallari Chrome/Edge'de rengi esler. */
:root{color-scheme:dark}
*{scrollbar-width:thin;scrollbar-color:#3a4358 var(--bg)}
::-webkit-scrollbar{width:10px;height:10px}
::-webkit-scrollbar-track{background:var(--bg)}
::-webkit-scrollbar-thumb{background:#3a4358;border-radius:5px;border:2px solid var(--bg)}
::-webkit-scrollbar-thumb:hover{background:#4d5874}
::-webkit-scrollbar-corner{background:var(--bg)}
body{margin:0;background:var(--bg);color:var(--txt);font:13px/1.35 "Segoe UI",Roboto,Arial,sans-serif;overflow:hidden}
button,select,input{font-family:inherit}

/* ---------- ERROR BANNER ---------- */
#errbar{display:none;position:fixed;top:0;left:0;right:0;z-index:9999;background:#7f1420;color:#fff;
  padding:7px 40px 7px 12px;font:12px/1.4 Consolas,monospace;border-bottom:1px solid #ff5c6c;white-space:pre-wrap;max-height:35vh;overflow:auto}
#errbar b{color:#ffd0d5}
#errclose{position:absolute;right:8px;top:5px;background:transparent;border:1px solid #ff8f99;color:#fff;cursor:pointer;border-radius:3px;padding:1px 7px}

/* ---------- TOP BAR ---------- */
#top{height:46px;display:flex;align-items:center;gap:10px;padding:0 12px;background:var(--panel);border-bottom:1px solid var(--line)}
#brand{font-weight:700;letter-spacing:.6px;font-size:14px;color:#fff;white-space:nowrap}
#brand span{color:var(--accent)}
#brand small{font-size:10px;font-weight:400;letter-spacing:0;color:var(--dim);margin-left:4px}
.sep{width:1px;height:24px;background:var(--line)}
.btn{background:var(--panel2);border:1px solid var(--line);color:var(--txt);padding:5px 10px;border-radius:4px;cursor:pointer;font-size:12px}
.btn:hover{border-color:var(--accent);color:#fff}
.btn.sm{padding:3px 7px;font-size:11px}
.btn.live{min-width:62px;font-weight:700;letter-spacing:.3px}
.btn.live.on{background:#10351f;border-color:var(--ok);color:var(--ok)}
.btn.live.off{background:#3a2b12;border-color:var(--warn);color:var(--warn)}
.btn.tg.on{background:#10351f;border-color:var(--ok);color:var(--ok)}
select,input[type=text],input[type=password],input[type=number]{background:#0f131c;border:1px solid var(--line);color:var(--txt);padding:4px 6px;border-radius:4px;font-size:12px}
select:focus,input:focus{outline:none;border-color:var(--accent)}
.grow{flex:1}
#dbdot{width:9px;height:9px;border-radius:50%;background:#555;display:inline-block;margin-right:5px}
#dbstat{font-size:11px;color:var(--dim);white-space:nowrap}

/* ---------- LAYOUT ---------- */
#main{display:flex;height:calc(100% - 46px);width:100%}
#pool{width:236px;min-width:236px;background:var(--panel);border-right:1px solid var(--line);display:flex;flex-direction:column}
#poolHead{display:flex;align-items:center;gap:6px;padding:8px 10px;border-bottom:1px solid var(--line)}
#poolHead h3{margin:0;font-size:12px;letter-spacing:.7px;color:var(--dim);font-weight:600;flex:1}
#poolList{flex:1;overflow-y:auto;padding:8px;display:flex;flex-direction:column;gap:6px}
.scard{background:var(--panel2);border:1px solid var(--line);border-left:3px solid var(--accent);border-radius:4px;
  padding:7px 8px;cursor:grab;display:flex;align-items:center;gap:6px;user-select:none}
.scard:active{cursor:grabbing}
.scard:hover{border-color:var(--accent)}
.scard .nm{flex:1;font-size:12px;font-weight:600;overflow-wrap:anywhere;line-height:1.3;min-width:0}
.scard .src{color:var(--dim);font-weight:400;font-size:11px}
.scard .un{color:var(--accent);font-weight:600;font-size:11px}
.ccol{flex:none;width:20px;height:20px;padding:0;border:1px solid var(--line);border-radius:3px;
  background:transparent;cursor:pointer;appearance:none;-webkit-appearance:none}
.ccol::-webkit-color-swatch-wrapper{padding:2px}
.ccol::-webkit-color-swatch{border:none;border-radius:2px}
.ccol::-moz-color-swatch{border:none;border-radius:2px}
.xbtn{background:transparent;border:none;color:var(--dim);cursor:pointer;font-size:14px;line-height:1;padding:0 2px}
.xbtn:hover{color:var(--bad)}
#poolEmpty{color:var(--dim);font-size:11px;padding:10px;text-align:center;line-height:1.6}

/* ---------- ALARM ESIKLERI (havuz kartinin alt satiri) ---------- */
.scard{flex-wrap:wrap}
.lrow{display:flex;align-items:center;gap:3px;width:100%;margin-top:5px;padding-top:5px;border-top:1px dashed var(--line)}
.lrow b{font-size:9px;color:var(--dim);font-weight:700;letter-spacing:.3px;flex:none}
.lrow input{flex:1;min-width:0;width:100%;padding:2px 4px;font-size:10px;background:#0f131c;
  border:1px solid var(--line);color:var(--txt);border-radius:3px;text-align:right}
.lrow input::-webkit-outer-spin-button,.lrow input::-webkit-inner-spin-button{-webkit-appearance:none;margin:0}
.lrow input.set{border-color:var(--bad);color:#fff}
.lrow b.al{color:var(--bad)}
.lrow b.wr{color:var(--warn)}
.lrow.wrow{border-top:none;margin-top:3px;padding-top:0}
.lrow.wrow input.set{border-color:var(--warn)}

/* ---------- ARAYUZDEN OLUSTURULAN KART (ad + formul satiri) ---------- */
.scard.man{border-left-style:solid}
.scard.calc{border-left-style:double;border-left-width:5px}
.scard .nmi{flex:1;min-width:0;padding:2px 4px;font-size:12px;font-weight:600;background:#0f131c;
  border:1px solid transparent;color:var(--txt);border-radius:3px}
.scard .nmi:hover{border-color:var(--line)}
.scard .nmi:focus{border-color:var(--accent);outline:none;background:#0b0f16}
.scard .uni{width:36px;flex:none;padding:2px 3px;font-size:10px;background:#0f131c;text-align:center;
  border:1px solid transparent;color:var(--dim);border-radius:3px}
.scard .uni:hover{border-color:var(--line)}
.scard .uni:focus{border-color:var(--accent);outline:none;color:var(--txt)}
.fxrow{display:flex;align-items:center;gap:3px;width:100%;margin-top:5px}
.fxrow b{font-size:9px;font-style:italic;color:var(--accent);font-weight:700;flex:none;width:13px}
.fxi{flex:1;min-width:0;padding:3px 5px;font-size:11px;background:#0b0f16;border:1px solid var(--line);
  color:var(--txt);border-radius:3px;font-family:ui-monospace,Consolas,"DejaVu Sans Mono",monospace}
.fxi:focus{border-color:var(--accent);outline:none}
.fxi.eq{color:#ffd479}
.fxi.bad{border-color:var(--bad);color:var(--bad)}
.fxv{width:100%;font-size:9px;line-height:1.5;color:var(--dim);margin-top:2px;overflow-wrap:anywhere;
  font-family:ui-monospace,Consolas,"DejaVu Sans Mono",monospace}
.fxv.bad{color:var(--bad)}
.fxv.ok{color:var(--ok)}
.fxv .nwarn{color:var(--warn)}
.scard.draft{border-left-color:var(--warn) !important;border-color:var(--warn);background:#191d16}
.scard.draft .fxi{border-color:var(--warn)}
.fxtag{font-size:9px;color:var(--accent);border:1px solid #16354e;border-radius:3px;padding:0 3px;flex:none}
.srctag{font-size:9px;color:#d8a13a;border:1px solid #5a4318;border-radius:3px;padding:0 3px;flex:none;cursor:help}
.srctag.contag{color:#7cc4ff;border-color:#16354e}

/* ---------- ALARM: YANIP SONME ---------- */
@keyframes alarmCard{0%,100%{background:var(--panel2);border-color:var(--line)}
  50%{background:#4a1118;border-color:var(--bad)}}
@keyframes alarmFrame{0%,100%{border-color:var(--line);box-shadow:none}
  50%{border-color:var(--bad);box-shadow:0 0 0 2px rgba(255,92,108,.55) inset}}
.scard.alarm{animation:alarmCard 1s steps(1,end) infinite}
.card.alarm{animation:alarmFrame 1s steps(1,end) infinite}
.scard.alarm .nm{color:#fff}
/* UYARI (ikinci kademe): sari, daha yavas ve yumusak */
@keyframes warnCard{0%,100%{background:var(--panel2);border-color:var(--line)}
  50%{background:#3d3012;border-color:var(--warn)}}
@keyframes warnFrame{0%,100%{border-color:var(--line);box-shadow:none}
  50%{border-color:var(--warn);box-shadow:0 0 0 2px rgba(255,180,84,.45) inset}}
.scard.warn{animation:warnCard 2s steps(1,end) infinite}
.card.warn{animation:warnFrame 2s steps(1,end) infinite}
#albar{display:none;align-items:center;gap:6px;font-size:11px;font-weight:700;color:var(--bad);
  background:#3a1119;border:1px solid var(--bad);border-radius:4px;padding:3px 8px;white-space:nowrap}
#albar.on{display:flex}
#albar.warn{color:var(--warn);background:#3a2b12;border-color:var(--warn)}
.btn.mute.on{background:#3a2b12;border-color:var(--warn);color:var(--warn)}

/* ---------- PNG DISA AKTARIM: form ogelerinin yerini alan kutucuklar ---------- */
.pv{display:inline-block;background:#161c29;border:1px solid var(--line);border-radius:3px;
  padding:2px 3px;font-size:10px;line-height:1.4;color:var(--txt);text-align:right;min-width:44px;
  vertical-align:middle;white-space:nowrap;box-sizing:border-box}
.pv-sel{background:#0f131c;font-size:11px;padding:3px 5px;text-align:left;min-width:64px}
.pv-col{min-width:0;width:20px;height:20px;padding:0;border-radius:3px}
.pv-dim{color:var(--dim)}
.pv.man{border-color:var(--accent);color:#fff}
.pv.set{border-color:var(--warn);color:#fff}
.lrow .pv{flex:1;min-width:0}

/* ---------- CHART GRID ---------- */
#grid{flex:1;display:grid;grid-template-columns:1fr 1fr;grid-template-rows:1fr 1fr;gap:8px;padding:8px;min-width:0}
.card{background:var(--panel);border:1px solid var(--line);border-radius:5px;display:flex;flex-direction:column;min-width:0;min-height:0;overflow:hidden}
.card.dragover{border-color:var(--accent);box-shadow:0 0 0 1px var(--accent) inset}
.chead{display:flex;align-items:center;gap:2px;padding:5px 6px;border-bottom:1px solid var(--line);background:var(--panel2);flex-wrap:wrap}
.chead select{font-size:11px;padding:3px 2px;max-width:70px}
.chead .btn.sm{padding:3px 5px}
.ygrp{display:flex;align-items:center;gap:1px;background:#0f131c;border:1px solid var(--line);
  border-radius:4px;padding:2px 3px}
.ygrp b{font-size:10px;color:var(--dim);font-weight:700;letter-spacing:.3px}
.ygrp input{width:44px;padding:2px 2px;font-size:10px;border-color:transparent;background:#161c29;text-align:right}
.btn.ex{padding:3px 4px;font-size:10px;font-weight:700;letter-spacing:.2px}
.ygrp input::-webkit-outer-spin-button,.ygrp input::-webkit-inner-spin-button{-webkit-appearance:none;margin:0}
.ygrp input.man{border-color:var(--accent);color:#fff}
.ygrp .btn.sm{padding:2px 5px;font-size:10px;font-weight:700;line-height:1.1}
.ctitle{font-size:11px;font-weight:700;letter-spacing:.3px;color:var(--dim);white-space:nowrap}
.ivl{font-size:10px;color:var(--accent);background:#0f131c;border:1px solid var(--line);border-radius:3px;padding:2px 4px;white-space:nowrap}
.chips{display:flex;flex-wrap:wrap;gap:4px;padding:4px 7px;min-height:26px;border-bottom:1px solid var(--line)}
.chip{display:flex;align-items:center;gap:4px;background:#0f131c;border:1px solid var(--line);border-radius:12px;padding:2px 5px 2px 8px;font-size:11px}
.chip .dot{width:8px;height:8px;border-radius:50%}
.chip .ax{background:#20283a;border:1px solid var(--line);color:var(--txt);border-radius:9px;padding:0 5px;font-size:10px;cursor:pointer}
.chip .ax:hover{border-color:var(--accent)}
.chip .ax.a2{background:#3a2b12;border-color:var(--warn);color:var(--warn)}
.chipsEmpty{color:var(--dim);font-size:11px;padding:3px 2px}
.infobar{padding:3px 7px;font:11px/1.5 Consolas,"Courier New",monospace;color:var(--txt);background:#0f131c;
  border-bottom:1px solid var(--line);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.infobar .k{color:var(--dim)}
.plot{flex:1;min-height:0;position:relative;overflow:hidden}
.plot.picking,.plot.picking *{cursor:copy !important}
.btn.fitb.on{background:#16354e;border-color:var(--accent);color:#fff}
.fitbadge{position:absolute;left:64px;top:4px;z-index:6;display:flex;align-items:center;gap:6px;max-width:calc(100% - 130px);
  background:rgba(13,16,23,.9);border:1px solid var(--line);border-radius:4px;padding:2px 4px 2px 7px;
  font:11px/1.5 Consolas,"Courier New",monospace;color:var(--txt);pointer-events:auto}
.fitbadge .ft{overflow-wrap:anywhere}
.fitbadge .k{color:var(--dim)}
.fitbadge .warn{color:var(--warn)}
.uplot{font-family:inherit}
.u-select{background:rgba(78,161,255,.18);border:1px solid rgba(78,161,255,.55)}

/* ---------- GROUP BY + FINE (M/F) ---------- */
.igrp{display:flex;align-items:center;gap:2px;background:#0f131c;border:1px solid var(--line);
  border-radius:4px;padding:2px 3px}
.igrp .ivl{border:none;background:transparent;padding:0 2px;min-width:42px;text-align:center}
.igrp .btn.sm{padding:2px 5px;font-size:10px;font-weight:700;line-height:1.1}

/* ---------- TAM EKRAN (SOLO) ---------- */
#grid.solo{grid-template-columns:1fr;grid-template-rows:1fr}
#grid.solo>.card{display:none}
#grid.solo>.card.full{display:flex}
.btn.fs.on{background:#10351f;border-color:var(--ok);color:var(--ok)}

/* ---------- PRESET HAVUZU (gecici, sadece bu ekran) ---------- */
.psep{display:flex;align-items:center;gap:6px;margin:6px 0 1px;color:var(--warn);
  font-size:10px;letter-spacing:.5px;font-weight:700}
.psep .ln{flex:1;height:1px;background:#3a2b12}
.psep .xbtn{color:var(--warn)}
.scard.pre{border-style:dashed;background:#191a1b}
.scard.dropb{box-shadow:inset 0 3px 0 var(--accent)}
.scard.dropa{box-shadow:inset 0 -3px 0 var(--accent)}
.scard.pre .nm{font-style:italic}
.ptag{font-size:9px;color:var(--warn);border:1px solid #3a2b12;border-radius:3px;padding:0 3px;flex:none}

/* ---------- MODAL ---------- */
#mask{display:none;position:fixed;inset:0;background:rgba(0,0,0,.65);z-index:900;align-items:center;justify-content:center}
#modal{background:var(--panel);border:1px solid var(--line);border-radius:6px;width:760px;max-width:96vw;padding:16px;
  max-height:92vh;overflow:auto}
#modal h4{margin:14px 0 6px;font-size:12px;color:var(--dim);text-transform:uppercase;letter-spacing:.5px}
#modal .cnote{font-size:11px;color:var(--dim);line-height:1.5;margin-bottom:8px}
#modal .cnote code{background:#0f131c;padding:0 4px;border-radius:3px;color:var(--accent)}
.conn{border:1px solid var(--line);border-radius:5px;padding:8px;margin-bottom:8px;background:var(--panel2)}
.conn.ismain{border-color:var(--accent)}
.conn .crow{display:flex;gap:6px;align-items:center;margin-bottom:6px;flex-wrap:wrap}
.conn .crow:last-child{margin-bottom:0}
.conn label{font-size:10px;color:var(--dim);display:flex;flex-direction:column;gap:2px;flex:1;min-width:110px}
.conn input,.conn select{width:100%;padding:4px 6px;font-size:12px}
.conn .mainsel{flex:none;min-width:0;flex-direction:row;align-items:center;gap:4px;font-size:11px;color:var(--txt);cursor:pointer}
.conn .mainsel input{width:auto}
.conn .ctest{font-size:11px;flex:1;min-width:200px}
.conn .ctest.ok{color:var(--ok)} .conn .ctest.bad{color:var(--bad)} .conn .ctest.warn{color:var(--warn)}
.conn .narrow{flex:0 0 110px;min-width:90px}
#modal h3{margin:0 0 12px;font-size:14px}
.frow{display:flex;flex-direction:column;gap:3px;margin-bottom:10px}
.frow label{font-size:11px;color:var(--dim)}
.frow input{width:100%;padding:6px}
.mfoot{display:flex;gap:8px;justify-content:flex-end;margin-top:14px}
#mmsg{font-size:11px;color:var(--ok);min-height:14px}
#matMask{display:none;position:fixed;inset:0;background:rgba(0,0,0,.65);z-index:900;align-items:center;justify-content:center}
#matModal{background:var(--panel);border:1px solid var(--line);border-radius:6px;width:640px;max-width:94vw;
  max-height:92vh;overflow:auto;padding:16px;font-size:12px}
#matModal h3{margin:0 0 10px;font-size:14px}
#matModal h4{margin:14px 0 6px;font-size:12px;color:var(--dim);text-transform:uppercase;letter-spacing:.5px}
#matModal table{border-collapse:collapse;width:100%}
#matModal th,#matModal td{border:1px solid var(--line);padding:3px 6px;text-align:left}
#matModal th{color:var(--dim);font-weight:600}
#matModal code{background:#0f131c;padding:1px 4px;border-radius:3px;color:var(--accent)}
#matModal textarea{width:100%;min-height:90px;font-family:monospace;font-size:11px;background:#0f131c;
  color:var(--txt);border:1px solid var(--line);border-radius:3px;padding:6px;box-sizing:border-box}
#matModal .units td:nth-child(2){font-weight:700;color:var(--warn)}
#matMsg{min-height:16px;margin-top:6px}
#adsMask{display:none;position:fixed;inset:0;background:rgba(0,0,0,.65);z-index:900;align-items:center;justify-content:center}
#adsModal{background:var(--panel);border:1px solid var(--line);border-radius:6px;width:1100px;max-width:97vw;
  max-height:92vh;overflow:auto;padding:16px;font-size:12px}
#adsModal h3{margin:0 0 8px;font-size:14px}
#adsModal h4{margin:14px 0 6px;font-size:12px;color:var(--dim);text-transform:uppercase;letter-spacing:.5px}
#adsModal .cnote{color:var(--dim);line-height:1.5}
#adsModal code{background:#0f131c;padding:0 4px;border-radius:3px;color:var(--accent)}
#adsModal table{border-collapse:collapse;width:100%}
#adsModal th{color:var(--dim);font-weight:600;text-align:left;padding:3px 4px;font-size:11px}
#adsModal td{padding:2px 4px;vertical-align:middle}
#adsModal td input,#adsModal td select{width:100%;box-sizing:border-box;padding:4px 5px;font-family:Consolas,monospace}
#adsModal td.ast,#adsModal td.aval{font-family:Consolas,monospace;white-space:nowrap;min-width:120px}
#adsModal td.aact{white-space:nowrap;width:1%}
#adsModal .aok{color:var(--ok)}#adsModal .abad{color:var(--bad)}#adsModal .awarn{color:var(--warn)}#adsModal .adim{color:var(--dim)}
#adsHint{color:var(--warn);min-height:16px;margin-top:8px;white-space:pre-wrap}
#adsMsg{min-height:16px;margin-top:6px}#adsMsg.ok{color:var(--ok)}#adsMsg.bad{color:var(--bad)}
#ufxMask{display:none;position:fixed;inset:0;background:rgba(0,0,0,.65);z-index:900;align-items:center;justify-content:center}
#ufxModal{background:var(--panel);border:1px solid var(--line);border-radius:6px;width:980px;max-width:96vw;
  height:86vh;max-height:92vh;display:flex;flex-direction:column;font-size:12px}
#ufxHead{display:flex;align-items:center;gap:10px;padding:12px 16px 8px;border-bottom:1px solid var(--line)}
#ufxHead h3{margin:0;font-size:14px;flex:1}
#ufxWrap{flex:1;display:flex;min-height:0}
#ufxLeft{width:260px;flex:none;border-right:1px solid var(--line);overflow:auto;padding:8px}
#ufxLeft input{width:100%;box-sizing:border-box;padding:5px 7px;margin-bottom:6px}
#ufxLeft .usec{display:flex;align-items:center;justify-content:space-between;margin:10px 0 4px;
  color:var(--dim);font-size:11px;font-weight:700;letter-spacing:.5px}
#ufxLeft .uit{padding:5px 7px;border-radius:3px;cursor:pointer;font-family:Consolas,monospace;
  white-space:nowrap;overflow:hidden;text-overflow:ellipsis;border:1px solid transparent}
#ufxLeft .uit:hover{background:#1b2230}
#ufxLeft .uit.sel{border-color:var(--accent);background:#16202e}
#ufxLeft .uit small{color:var(--dim);font-family:inherit}
#ufxLeft .uempty{color:var(--dim);padding:2px 7px}
#ufxRight{flex:1;overflow:auto;padding:12px 16px;min-width:0}
#ufxRight .frow{margin-bottom:10px}
#ufxRight label{display:block;color:var(--dim);margin-bottom:3px}
#ufxRight input[type=text]{width:100%;box-sizing:border-box;padding:6px;font-family:Consolas,monospace}
#ufxRight textarea{width:100%;box-sizing:border-box;min-height:110px;font-family:Consolas,monospace;font-size:13px;
  background:#0f131c;color:var(--txt);border:1px solid var(--line);border-radius:3px;padding:7px}
#ufxRight .row2{display:flex;gap:8px;align-items:flex-end}
#ufxRight .row2>div{flex:1}
#ufxRight code{background:#0f131c;padding:1px 4px;border-radius:3px;color:var(--accent);font-family:Consolas,monospace}
#ufxRight .hint{color:var(--dim);line-height:1.5}
.uchk{min-height:16px;margin-top:4px;font-family:Consolas,monospace}
.uchk.ok{color:var(--ok)}.uchk.bad{color:var(--bad)}
#ufxTryOut{font-family:Consolas,monospace;font-size:14px;margin-top:4px;min-height:18px}
#ufxUses{color:var(--dim);margin-top:8px}
#ufxMsg{min-height:16px;padding:0 16px 10px}
#ufxMsg.ok{color:var(--ok)}#ufxMsg.bad{color:var(--bad)}
#helpMask{display:none;position:fixed;inset:0;background:rgba(0,0,0,.65);z-index:900;align-items:center;justify-content:center}
#helpModal{background:var(--panel);border:1px solid var(--line);border-radius:6px;width:900px;max-width:96vw;
  max-height:92vh;display:flex;flex-direction:column;font-size:12px}
#helpHead{display:flex;align-items:center;gap:10px;padding:12px 16px 8px;border-bottom:1px solid var(--line)}
#helpHead h3{margin:0;font-size:14px;flex:none}
#helpQ{flex:1;padding:5px 8px}
#helpBody{overflow:auto;padding:4px 16px 14px}
#helpBody h4{margin:14px 0 4px;font-size:12px;color:var(--accent);text-transform:uppercase;letter-spacing:.5px}
#helpBody table{border-collapse:collapse;width:100%;table-layout:fixed}
#helpBody td{border-bottom:1px solid var(--line);padding:4px 6px;vertical-align:top;overflow-wrap:anywhere}
#helpBody td.sig{width:24%}
#helpBody td.un{color:var(--warn);width:24%}
#helpBody td.ex{width:20%}
#helpBody code{background:#0f131c;padding:1px 4px;border-radius:3px;color:var(--accent);font-family:Consolas,monospace}
#helpBody .ex{color:var(--dim)}
#helpBody .rules li{margin:2px 0}
#matMsg.bad{color:var(--bad)} #matMsg.ok{color:var(--ok)}
</style>
</head>
<body>

<div id="errbar"><button id="errclose" onclick="window.hideError()">KAPAT</button><span id="errtxt"></span></div>

<!-- ================= TOP BAR ================= -->
<div id="top">
  <div id="brand">TEST BENCH <span>MONITOR</span> <small id="appver" title="Surum (YY.AA.GG.N): GitHub'daki kur-SURUM.exe ile ayni"></small></div>
  <div class="sep"></div>
  <span style="font-size:11px;color:var(--dim)">Tumu:</span>
  <button class="btn sm" onclick="window.setAllLive(true)" title="Tum grafikleri canliya al">&#9679; LIVE</button>
  <button class="btn sm" onclick="window.setAllLive(false)" title="Tum grafikleri durdur">&#9646;&#9646; PAUSE</button>
  <div class="sep"></div>
  <span style="font-size:11px;color:var(--dim)">Preset:</span>
  <select id="presetSel" onchange="window.loadPreset(this.value)" style="min-width:150px"><option value="">-- Secilmedi --</option></select>
  <button class="btn sm" onclick="window.savePreset()">Kaydet</button>
  <button class="btn sm" onclick="window.deletePreset()">Sil</button>
  <div class="grow"></div>
  <span id="albar" title="Esik degeri asan sensorler"><span>&#9888;</span><span id="altxt"></span></span>
  <button class="btn sm mute" id="muteBtn" onclick="window.toggleMute()"
          title="Sesli ikazi ac/kapat">&#128266;</button>
  <div class="sep"></div>
  <span id="dbstat"><span id="dbdot"></span><span id="dbtxt">baglanti bekleniyor</span></span>
  <div class="sep"></div>
  <button class="btn" id="adsBtn" onclick="window.openAds()"
          title="Beckhoff TwinCAT ADS: PLC degiskenlerini dogrudan oku (salt okuma)">&#9638; ADS</button>
  <button class="btn" id="ufxBtn" onclick="window.openUfx()"
          title="Kendi fonksiyonlarin ve sabitlerin: f(x, y) = ... bir kez tanimla, her formulde kullan">&#402; Formuller</button>
  <button class="btn" onclick="window.openHelp()" title="Formul fonksiyonlari: ne yapar, ne alir, hangi birimde">? Yardim</button>
  <button class="btn" onclick="window.openMaterials()"
          title="Malzeme tablolari (CSV): formulde AD_dens(sicaklik) gibi kullanilir">&#9879; Malzemeler</button>
  <button class="btn" onclick="window.openSettings()">&#9881; Ayarlar</button>
</div>

<!-- ================= MAIN ================= -->
<div id="main">
  <div id="pool">
    <div id="poolHead">
      <h3>SENSOR HAVUZU</h3>
      <button class="btn sm" id="newBtn" onclick="window.newSensorCard()"
              title="Yeni kart: duz sensor adi yazin, ya da '=' ile formul girin">+ New</button>
      <button class="btn sm" onclick="window.clearAllSensors()">Clear All</button>
    </div>
    <div id="poolList"><div id="poolEmpty">Havuz bos.<br>HMI webhook bekleniyor...<br><br>Ctrl+Shift+M = Mock sensor</div></div>
  </div>
  <div id="grid"></div>
</div>

<!-- ================= SETTINGS MODAL ================= -->
<div id="mask">
  <div id="modal">
    <h3>&#9881; Ayarlar</h3>
    <h4>Veritabani baglantilari</h4>
    <div class="cnote">Kaynak belirtilmeyen kartlar ve webhook'lar <b>main</b> baglantidan okunur (bugunku gibi).
      Digerleri <code>TAKMA_AD.alan</code> adiyla: <code>LCS10.AKS</code>. <code>main.alan</code> ve
      <code>base.alan</code> her zaman main'i gosterir. Webhook'ta istege bagli: <code>&amp;src=TAKMA_AD</code>.
      Sifre ve token'lar sunucuda saklanir, bu ekrana geri gonderilmez (bos birakmak = degistirme).</div>
    <div id="connList"></div>
    <button class="btn sm" onclick="window.addConnRow()">+ Baglanti ekle</button>
    <h4>Genel</h4>
    <div class="frow"><label>Canli Yenileme Periyodu (ms)</label><input type="number" id="cfgRefresh" min="250" step="250"></div>
    <div class="frow"><label>Alarm Ses Seviyesi (%) &mdash; yalnizca bu ekran</label>
      <input type="number" id="cfgVol" min="0" max="100" step="5"></div>
    <div id="mmsg"></div>
    <div class="mfoot">
      <button class="btn" onclick="window.closeSettings()">Iptal</button>
      <button class="btn" onclick="window.saveSettings()">Kaydet</button>
    </div>
  </div>
</div>

<!-- ================= YARDIM MODAL ================= -->
<div id="helpMask">
  <div id="helpModal">
    <div id="helpHead">
      <h3>? Formul Yardimi</h3>
      <input type="text" id="helpQ" placeholder="ara: lpf, basinc, ortalama..." spellcheck="false">
      <button class="btn" onclick="window.closeHelp()">Kapat</button>
    </div>
    <div id="helpBody"></div>
  </div>
</div>

<!-- ================= ADS MODAL ================= -->
<div id="adsMask">
  <div id="adsModal">
    <h3>&#9638; ADS &mdash; Beckhoff TwinCAT (salt okuma)</h3>
    <div class="cnote">Sunucu her PLC'yi belirtilen periyotta <b>toplu</b> okur ve son <b>pencere</b> kadar veriyi RAM'de tutar
      (yeniden baslatinca bu gecmis silinir; InfluxDB'ye yazilmaz). Degisken kartlari <code>PLC.XYZSD</code> adiyla grafikte ve
      formulde kullanilir. <b>PLC'ye hicbir sey yazilmaz.</b><br>
      TwinCAT 3 PLC1 portu <code>851</code> (PLC2 <code>852</code>), TwinCAT 2 <code>801</code>. Bu PC'de TwinCAT ADS router
      (TcAdsDll) kurulu olmali ve PLC'de bu PC icin <b>route</b> eklenmeli. Deneme icin AMS NetID yerine <code>mock</code> yazin.</div>

    <h4>PLC baglantilari</h4>
    <table><thead><tr><th>Takma ad</th><th>AMS NetID</th><th style="width:80px">Port</th><th>IP (istege bagli)</th>
      <th style="width:90px">Periyot ms</th><th style="width:90px">Pencere dk</th><th>Durum</th><th></th></tr></thead>
      <tbody id="adsPlcBody"></tbody></table>
    <datalist id="adsPorts"><option value="851"><option value="852"><option value="853"><option value="801"></datalist>
    <button class="btn sm" id="adsAddPlc" onclick="window.adsPlcRow({})">+ PLC</button>

    <h4>Degiskenler</h4>
    <table><thead><tr><th style="width:130px">PLC</th><th style="width:170px">Ad (kartta PLC.AD)</th>
      <th>ADS sembolu (tam yol)</th><th>Son deger</th><th></th></tr></thead>
      <tbody id="adsVarBody"></tbody></table>
    <button class="btn sm" id="adsAddVar" onclick="window.adsVarRow({})">+ Degisken</button>

    <div id="adsHint"></div>
    <div id="adsMsg"></div>
    <div class="mfoot">
      <button class="btn" onclick="window.closeAds()">Kapat</button>
      <button class="btn" id="adsSave" onclick="window.adsSave()">Kaydet</button>
    </div>
  </div>
</div>

<!-- ================= KULLANICI FONKSIYONLARI MODAL ================= -->
<div id="ufxMask">
  <div id="ufxModal">
    <div id="ufxHead">
      <h3>&#402; Fonksiyonlar ve sabitler</h3>
      <button class="btn" onclick="window.closeUfx()">Kapat</button>
    </div>
    <div id="ufxWrap">
      <div id="ufxLeft">
        <input type="text" id="ufxQ" placeholder="ara..." spellcheck="false">
        <div class="usec">FONKSIYONLAR <button class="btn sm" id="ufxNewFn" onclick="window.ufxNew('function')">+ Fonksiyon</button></div>
        <div id="ufxFnList"></div>
        <div class="usec">SABITLER <button class="btn sm" id="ufxNewCo" onclick="window.ufxNew('constant')">+ Sabit</button></div>
        <div id="ufxCoList"></div>
      </div>
      <div id="ufxRight">
        <div id="ufxIntro" class="hint">
          <p>Burada tanimlanan <b>fonksiyonlar</b> ve <b>sabitler</b> sunucuda saklanir (tum PC'lerde ayni) ve
          her kart formulunde kullanilabilir. Ana ekran sade kalir; kartta yalnizca <code>=f(P1, 3)</code> yazilir.</p>
          <p><b>Fonksiyon:</b> <code>f(x, y=2)</code> imzasi + govde <code>x + y*x + PS04_T - g(y)</code>.
          Parametreler sayi, sensor ya da ifade alabilir (<code>f(P1*2, K_POMPA)</code>); <code>=2</code> gibi
          varsayilan deger verilen parametre cagride atlanabilir. Govdede sensor adlari, diger fonksiyonlar,
          sabitler ve tum yerlesik fonksiyonlar (<code>ma</code>, <code>lpf</code>, malzeme...) kullanilabilir.</p>
          <p><b>Sabit:</b> sonradan degistirilebilen sayi (<code>K_POMPA = 0.5</code>). Degistirince onu
          kullanan tum kartlar aninda yeni degerle hesaplanir.</p>
          <p>Ad degistirince onu kullanan kart formulleri ve diger fonksiyonlar da otomatik guncellenir.</p>
        </div>

        <div id="ufxFnEd" style="display:none">
          <div class="frow"><label>Imza &mdash; ad(parametreler); varsayilan icin <code>y=2</code></label>
            <input type="text" id="ufxSig" placeholder="f(x, y=2)" spellcheck="false" autocomplete="off"></div>
          <div class="frow"><label>Govde (= yazmadan)</label>
            <textarea id="ufxBodyTx" spellcheck="false" placeholder="x + y*x + PS04_T - g(y)"></textarea>
            <div id="ufxChk" class="uchk"></div></div>
          <div class="row2" style="margin-bottom:10px">
            <div><label>Sensor ekle (imlecin oldugu yere)</label>
              <input type="text" id="ufxPick" list="ufxSensors" placeholder="P1 / LCS10.AKS" spellcheck="false" autocomplete="off"></div>
            <button class="btn" id="ufxPickBtn" onclick="window.ufxInsertPick()">Ekle</button>
          </div>
          <datalist id="ufxSensors"></datalist>
          <div class="frow"><label>Aciklama (istege bagli)</label>
            <input type="text" id="ufxDesc" maxlength="200" placeholder="ne hesaplar, birim..."></div>
          <div class="frow"><label>Dene &mdash; son canli degerlerle (kaydetmeden)</label>
            <div class="row2"><div><input type="text" id="ufxTry" spellcheck="false" placeholder="f(P1, 3)"></div>
              <button class="btn" id="ufxTryBtn" onclick="window.ufxTryRun()">Hesapla</button></div>
            <div id="ufxTryOut"></div></div>
          <div id="ufxUses"></div>
          <div class="mfoot">
            <button class="btn" id="ufxDel" onclick="window.ufxDelete()">Sil</button>
            <div style="flex:1"></div>
            <button class="btn" id="ufxSave" onclick="window.ufxSave()">Kaydet</button>
          </div>
        </div>

        <div id="ufxCoEd" style="display:none">
          <div class="row2" style="margin-bottom:10px">
            <div><label>Ad</label><input type="text" id="ufxCoName" placeholder="K_POMPA" maxlength="32" spellcheck="false"></div>
            <div><label>Deger</label><input type="text" id="ufxCoVal" placeholder="0.5" spellcheck="false"></div>
            <div><label>Birim (istege bagli)</label><input type="text" id="ufxCoUnit" maxlength="24" placeholder="bar"></div>
          </div>
          <div class="frow"><label>Aciklama (istege bagli)</label>
            <input type="text" id="ufxCoDesc" maxlength="200"></div>
          <div id="ufxCoChk" class="uchk"></div>
          <div id="ufxCoUses"></div>
          <div class="mfoot">
            <button class="btn" id="ufxCoDel" onclick="window.ufxDelete()">Sil</button>
            <div style="flex:1"></div>
            <button class="btn" id="ufxCoSave" onclick="window.ufxSave()">Kaydet</button>
          </div>
        </div>
      </div>
    </div>
    <div id="ufxMsg"></div>
  </div>
</div>

<!-- ================= MALZEME MODAL ================= -->
<div id="matMask">
  <div id="matModal">
    <h3>&#9879; Malzeme Tablolari</h3>
    <div>Sunucuda saklanir; tum PC'lerde ayni liste gorunur. Formulde
      <code>AD_dens(x)</code> <code>AD_cp(x)</code> <code>AD_dvis(x)</code> <code>AD_cond(x)</code>
      &mdash; <code>x</code> sicaklik [degC]: sayi (<code>SU_dens(25)</code>), sensor (<code>SU_dens(T1)</code>)
      ya da ifade olabilir. Tablodaki satirlar arasinda dogrusal ara deger alinir;
      tablo araliginin <b>disinda sonuc bostur</b>.</div>

    <h4>CSV bicimi &mdash; birimler ZORUNLU</h4>
    <table class="units">
      <tr><th>Sutun</th><th>Birim (zorunlu)</th><th>Anlam</th><th>Formulde</th></tr>
      <tr><td>temp</td><td>degC</td><td>Sicaklik (ara deger ekseni)</td><td>&mdash;</td></tr>
      <tr><td>dens</td><td>kg/m3</td><td>Yogunluk</td><td><code>AD_dens(x)</code></td></tr>
      <tr><td>cp</td><td>J/kg&middot;K</td><td>Ozgul isi</td><td><code>AD_cp(x)</code></td></tr>
      <tr><td>dvis</td><td>Pa&middot;s</td><td>Dinamik viskozite</td><td><code>AD_dvis(x)</code></td></tr>
      <tr><td>cond</td><td>W/m&middot;K</td><td>Isil iletkenlik</td><td><code>AD_cond(x)</code></td></tr>
    </table>
    <div style="margin-top:6px;color:var(--dim)">Ilk satir tam olarak su baslik olmali (sutun sirasi serbest;
      <code>;</code> ayracli ve ondalik virgullu Turkce Excel CSV'si de kabul edilir):<br>
      <code>temp [degC],dens [kg/m3],cp [J/kg&middot;K],dvis [Pa&middot;s],cond [W/m&middot;K]</code></div>

    <h4>Kayitli malzemeler</h4>
    <div id="matList"></div>

    <h4>Yeni malzeme / guncelle</h4>
    <div class="frow"><label>Ad (formulde onek olur: harfle baslar, A-Z a-z 0-9 _)</label>
      <input type="text" id="matName" placeholder="SU" maxlength="32" spellcheck="false"></div>
    <div class="frow"><label>CSV dosyasi</label>
      <input type="file" id="matFile" accept=".csv,text/csv,text/plain"></div>
    <div class="frow"><label>...ya da CSV icerigini yapistirin</label>
      <textarea id="matCsv" spellcheck="false" placeholder="temp [degC],dens [kg/m3],cp [J/kg·K],dvis [Pa·s],cond [W/m·K]&#10;0,998.73,4235.36,0.001779548,0.5567&#10;..."></textarea></div>
    <div id="matMsg"></div>
    <div class="mfoot">
      <button class="btn" onclick="window.closeMaterials()">Kapat</button>
      <button class="btn" id="matSave" onclick="window.saveMaterial()">Kaydet</button>
    </div>
  </div>
</div>

<script>
/* ##########################################################################################
   GOMULU GRAFIK MOTORU  --  uPlot API-UYUMLU, SIFIR DIS BAGIMLILIK
   ------------------------------------------------------------------------------------------
   Fabrika aginda internet/CDN olmadigi icin cizim motoru dogrudan bu dosyaya gomulmustur.
   /vendor klasorunde gercek uPlot varsa ONA dokunulmaz; sadece yoksa bu motor devreye girer.
   Desteklenen API yuzeyi (uPlot ile birebir ayni cagrilar):
     new uPlot(opts, data, host) | .setData(data, resetScales) | .setScale(key,{min,max})
     .setSize({width,height}) | .posToVal(pos,key) | .destroy()
     .scales .data .series .cursor .over .bbox | uPlot.rangeNum(min,max,mult,extend)
   ########################################################################################## */
(function () {
  if (typeof window.uPlot !== 'undefined') return;   /* gercek uPlot yuklendiyse cik */

  function dpr() { return window.devicePixelRatio || 1; }
  function p2(n) { return n < 10 ? '0' + n : '' + n; }

  function niceStep(raw) {
    if (!isFinite(raw) || raw <= 0) return 1;
    var exp = Math.floor(Math.log(raw) / Math.LN10);
    var f = raw / Math.pow(10, exp);
    var n = f <= 1 ? 1 : (f <= 2 ? 2 : (f <= 5 ? 5 : 10));
    return n * Math.pow(10, exp);
  }

  var TIME_STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400];

  function timeStep(span, want) {
    var raw = span / Math.max(2, want || 6);
    for (var i = 0; i < TIME_STEPS.length; i++) if (TIME_STEPS[i] >= raw) return TIME_STEPS[i];
    return TIME_STEPS[TIME_STEPS.length - 1];
  }

  function fmtTimeTick(sec, step) {
    var d = new Date(sec * 1000);
    if (step < 60) return p2(d.getHours()) + ':' + p2(d.getMinutes()) + ':' + p2(d.getSeconds());
    if (step < 86400) return p2(d.getHours()) + ':' + p2(d.getMinutes());
    return p2(d.getDate()) + '.' + p2(d.getMonth() + 1);
  }

  function fmtYTick(v, step) {
    var a = Math.abs(v);
    if (a !== 0 && (a >= 1e6 || a < 1e-4)) return v.toExponential(1);
    var dec = step >= 1 ? 0 : Math.min(6, Math.ceil(-Math.log(step) / Math.LN10));
    var s = v.toFixed(dec);
    return s === '-0' ? '0' : s;
  }

  /* -------------------------------------------------------------------- CONSTRUCTOR */
  function MiniPlot(opts, data, host) {
    var self = this;
    this.opts = opts || {};
    this.series = (this.opts.series || [{}]).slice();
    this.hooks = this.opts.hooks || {};
    this.data = data || [[]];
    this.host = host;
    this.destroyed = false;
    this.dragging = false;

    this.padTop = 10; this.padBottom = 26; this.padLeft = 58; this.padRight = 58;
    (this.opts.axes || []).forEach(function (a) {
      if (!a) return;
      if (a.scale === 'y1' && a.size) self.padLeft = a.size;
      if (a.scale === 'y2' && a.size) self.padRight = a.size;
    });

    this.scales = {
      x:  { min: null, max: null, time: true },
      y1: { min: 0, max: 1 },
      y2: { min: 0, max: 1 }
    };
    this.cursor = { left: -10, top: -10, idx: null };

    var root = document.createElement('div');
    root.className = 'uplot u-mini';
    root.style.position = 'relative';
    root.style.overflow = 'hidden';
    this.root = root;

    var cv = document.createElement('canvas');
    cv.style.position = 'absolute';
    cv.style.left = '0'; cv.style.top = '0';
    this.canvas = cv;
    this.ctx = cv.getContext('2d');
    root.appendChild(cv);

    var over = document.createElement('div');
    over.className = 'u-over';
    over.style.position = 'absolute';
    over.style.cursor = 'crosshair';
    this.over = over;
    root.appendChild(over);

    var sel = document.createElement('div');
    sel.className = 'u-select';
    sel.style.position = 'absolute';
    sel.style.display = 'none';
    sel.style.pointerEvents = 'none';
    this.sel = sel;
    over.appendChild(sel);

    host.appendChild(root);

    this._resize(this.opts.width || host.clientWidth || 320,
                 this.opts.height || host.clientHeight || 180);
    this.setData(this.data, true);
    this._bind();

    (this.opts.plugins || []).forEach(function (p) {
      if (p && p.hooks && typeof p.hooks.ready === 'function') p.hooks.ready(self);
    });
  }

  MiniPlot.prototype._fire = function (name, arg) {
    var hs = this.hooks[name];
    if (!hs || !hs.length) return;
    for (var i = 0; i < hs.length; i++) {
      try { hs[i](this, arg); }
      catch (e) { if (window.showError) window.showError('hook ' + name + ': ' + e.message); }
    }
  };

  /* -------------------------------------------------------------------- GEOMETRI */
  MiniPlot.prototype._resize = function (w, h) {
    this.cssW = Math.max(60, Math.round(w));
    this.cssH = Math.max(60, Math.round(h));
    this.root.style.width = this.cssW + 'px';
    this.root.style.height = this.cssH + 'px';

    var d = dpr();
    this.canvas.width = Math.round(this.cssW * d);
    this.canvas.height = Math.round(this.cssH * d);
    this.canvas.style.width = this.cssW + 'px';
    this.canvas.style.height = this.cssH + 'px';

    this.plotW = Math.max(10, this.cssW - this.padLeft - this.padRight);
    this.plotH = Math.max(10, this.cssH - this.padTop - this.padBottom);

    this.over.style.left = this.padLeft + 'px';
    this.over.style.top = this.padTop + 'px';
    this.over.style.width = this.plotW + 'px';
    this.over.style.height = this.plotH + 'px';

    /* uPlot ile ayni birim: bbox cihaz pikseli cinsindendir */
    this.bbox = { left: this.padLeft * d, top: this.padTop * d, width: this.plotW * d, height: this.plotH * d };
  };

  MiniPlot.prototype.setSize = function (o) {
    if (this.destroyed || !o) return;
    this._resize(o.width, o.height);
    this.redraw();
  };

  MiniPlot.prototype.posToVal = function (pos, key) {
    var s = this.scales[key];
    if (!s || s.min == null || s.max == null) return null;
    if (key === 'x') return s.min + (pos / this.plotW) * (s.max - s.min);
    return s.max - (pos / this.plotH) * (s.max - s.min);
  };

  /* uPlot ile AYNI imza: canPx=true -> cihaz pikseli (bbox ile ayni birim) */
  MiniPlot.prototype.valToPos = function (val, key, canPx) {
    var d = canPx ? dpr() : 1;
    var s = this.scales[key];
    if (!s || s.min == null || s.max == null) return 0;
    if (key === 'x') {
      var sp = (s.max - s.min) || 1;
      return (this.padLeft + (val - s.min) / sp * this.plotW) * d;
    }
    var yr = (s.max - s.min) || 1;
    return (this.padTop + this.plotH - (val - s.min) / yr * this.plotH) * d;
  };

  /* -------------------------------------------------------------------- OLCEKLER */
  MiniPlot.rangeNum = function (min, max, mult, extend) {
    if (min == null || max == null || !isFinite(min) || !isFinite(max)) return [0, 1];
    if (min === max) { min -= 0.5; max += 0.5; }
    var pad = (max - min) * (mult == null ? 0.1 : mult);
    var lo = min - pad, hi = max + pad;
    if (extend) {
      var st = niceStep((hi - lo) / 5);
      lo = Math.floor(lo / st) * st;
      hi = Math.ceil(hi / st) * st;
    }
    if (lo === hi) hi = lo + 1;
    return [lo, hi];
  };

  MiniPlot.prototype._rangeY = function (key) {
    var dmin = null, dmax = null;
    var xs = this.data[0] || [];
    var xmin = this.scales.x.min, xmax = this.scales.x.max;
    for (var si = 1; si < this.series.length; si++) {
      var s = this.series[si] || {};
      if ((s.scale || 'y1') !== key) continue;
      var arr = this.data[si];
      if (!arr) continue;
      for (var i = 0; i < arr.length; i++) {
        if (xmin != null && (xs[i] < xmin || xs[i] > xmax)) continue;
        var v = arr[i];
        if (v == null || !isFinite(v)) continue;
        if (dmin === null || v < dmin) dmin = v;
        if (dmax === null || v > dmax) dmax = v;
      }
    }
    var cfg = (this.opts.scales || {})[key] || {};
    var r;
    if (typeof cfg.range === 'function') r = cfg.range(this, dmin, dmax);
    else r = (dmin === null) ? [0, 1] : MiniPlot.rangeNum(dmin, dmax, 0.12, true);
    if (!r || r.length < 2 || !isFinite(r[0]) || !isFinite(r[1]) || r[0] === r[1]) r = [0, 1];
    this.scales[key].min = r[0];
    this.scales[key].max = r[1];
  };

  MiniPlot.prototype.setData = function (data, resetScales) {
    if (this.destroyed) return;
    this.data = data || [[]];
    var xs = this.data[0] || [];
    if (resetScales !== false || this.scales.x.min == null) {
      if (xs.length > 1) { this.scales.x.min = xs[0]; this.scales.x.max = xs[xs.length - 1]; }
      else if (xs.length === 1) { this.scales.x.min = xs[0] - 1; this.scales.x.max = xs[0] + 1; }
      else { var now = Date.now() / 1000; this.scales.x.min = now - 300; this.scales.x.max = now; }
      this._fire('setScale', 'x');
    }
    this._rangeY('y1'); this._fire('setScale', 'y1');
    this._rangeY('y2'); this._fire('setScale', 'y2');
    this.redraw();
  };

  MiniPlot.prototype.setScale = function (key, o) {
    if (this.destroyed) return;
    var s = this.scales[key];
    if (!s || !o) return;
    if (o.min != null && isFinite(o.min)) s.min = o.min;
    if (o.max != null && isFinite(o.max)) s.max = o.max;
    if (s.max <= s.min) s.max = s.min + 1e-9;
    this._fire('setScale', key);
    if (key === 'x') {
      this._rangeY('y1'); this._fire('setScale', 'y1');
      this._rangeY('y2'); this._fire('setScale', 'y2');
    }
    this.redraw();
  };

  /* -------------------------------------------------------------------- CIZIM */
  MiniPlot.prototype.redraw = function () {
    if (this.destroyed || !this.ctx) return;
    var ctx = this.ctx, d = dpr();
    var L = this.padLeft, T = this.padTop, W = this.plotW, H = this.plotH;
    var sx = this.scales.x, span = sx.max - sx.min;
    if (!isFinite(span) || span <= 0) span = 1;

    ctx.setTransform(d, 0, 0, d, 0, 0);
    ctx.clearRect(0, 0, this.cssW, this.cssH);
    ctx.font = '11px Consolas, "Courier New", monospace';
    ctx.textBaseline = 'middle';
    ctx.lineWidth = 1;

    var GRID = '#222a3b', AXIS = '#8a93a6', BORDER = '#2b3448';

    /* --- X ekseni --- */
    var xstep = timeStep(span, Math.max(3, Math.floor(W / 95)));
    var t0 = Math.ceil(sx.min / xstep) * xstep;
    ctx.textAlign = 'center';
    for (var t = t0; t <= sx.max; t += xstep) {
      var px = Math.round(L + (t - sx.min) / span * W) + 0.5;
      ctx.strokeStyle = GRID;
      ctx.beginPath(); ctx.moveTo(px, T); ctx.lineTo(px, T + H); ctx.stroke();
      ctx.strokeStyle = BORDER;
      ctx.beginPath(); ctx.moveTo(px, T + H); ctx.lineTo(px, T + H + 4); ctx.stroke();
      ctx.fillStyle = AXIS;
      ctx.fillText(fmtTimeTick(t, xstep), px, T + H + 14);
    }

    /* --- Y1 (sol) ve Y2 (sag) eksenleri --- */
    var wantY = Math.max(2, Math.min(8, Math.floor(H / 40)));
    this._drawYAxis('y1', wantY, true);
    this._drawYAxis('y2', wantY, false);

    /* --- Cerceve --- */
    ctx.strokeStyle = BORDER;
    ctx.strokeRect(Math.round(L) + 0.5, Math.round(T) + 0.5, W, H);

    /* --- Seriler --- */
    ctx.save();
    ctx.beginPath(); ctx.rect(L, T, W, H); ctx.clip();
    var xs = this.data[0] || [];
    for (var si = 1; si < this.series.length; si++) {
      var s = this.series[si] || {};
      if (s.show === false) continue;
      var arr = this.data[si];
      if (!arr || !arr.length) continue;
      var sc = this.scales[s.scale || 'y1'];
      var yr = (sc.max - sc.min) || 1;
      ctx.beginPath();
      ctx.strokeStyle = s.stroke || '#4ea1ff';
      ctx.lineWidth = s.width || 1.6;
      ctx.lineJoin = 'round';
      ctx.lineCap = 'round';

      var stride = arr.length > W * 4 ? Math.floor(arr.length / (W * 2)) : 1;
      var started = false;
      for (var i = 0; i < arr.length; i += stride) {
        var v = arr[i], k;
        if (stride > 1) {                       /* kova icindeki uc degeri koru */
          var best = null;
          for (k = i; k < i + stride && k < arr.length; k++) {
            var c = arr[k];
            if (c == null || !isFinite(c)) continue;
            if (best === null || Math.abs(c - sc.min) > Math.abs(best - sc.min)) best = c;
          }
          v = best;
        }
        if (v == null || !isFinite(v)) { if (!s.spanGaps) started = false; continue; }
        var X = L + (xs[i] - sx.min) / span * W;
        var Y = T + H - (v - sc.min) / yr * H;
        if (!started) { ctx.moveTo(X, Y); started = true; } else ctx.lineTo(X, Y);
      }
      ctx.stroke();
    }

    /* --- Eklenti cizimleri (alarm esik cizgileri) --- */
    this._fire('draw');

    /* --- Imlec (crosshair) --- */
    var cl = this.cursor.left, ct = this.cursor.top;
    if (cl >= 0 && cl <= W && ct >= 0 && ct <= H) {
      ctx.setLineDash([3, 3]);
      ctx.strokeStyle = '#6b7690';
      ctx.lineWidth = 1;
      var cx = Math.round(L + cl) + 0.5, cy = Math.round(T + ct) + 0.5;
      ctx.beginPath(); ctx.moveTo(cx, T); ctx.lineTo(cx, T + H); ctx.stroke();
      ctx.beginPath(); ctx.moveTo(L, cy); ctx.lineTo(L + W, cy); ctx.stroke();
      ctx.setLineDash([]);
      var idx = this.cursor.idx;
      if (idx != null && xs.length) {
        for (var sj = 1; sj < this.series.length; sj++) {
          var sr = this.series[sj] || {};
          var ar = this.data[sj];
          if (!ar) continue;
          var vv = ar[idx];
          if (vv == null || !isFinite(vv)) continue;
          var scj = this.scales[sr.scale || 'y1'];
          var yrj = (scj.max - scj.min) || 1;
          var PX = L + (xs[idx] - sx.min) / span * W;
          var PY = T + H - (vv - scj.min) / yrj * H;
          ctx.fillStyle = sr.stroke || '#4ea1ff';
          ctx.beginPath(); ctx.arc(PX, PY, 3, 0, 6.2832); ctx.fill();
        }
      }
    }
    ctx.restore();
  };

  MiniPlot.prototype._drawYAxis = function (key, want, isLeft) {
    var ctx = this.ctx;
    var sc = this.scales[key];
    if (!sc || sc.min == null) return;
    var L = this.padLeft, T = this.padTop, W = this.plotW, H = this.plotH;
    var step = niceStep((sc.max - sc.min) / want);
    var start = Math.ceil(sc.min / step) * step;
    ctx.textAlign = isLeft ? 'right' : 'left';
    for (var v = start; v <= sc.max + step * 1e-6; v += step) {
      var y = Math.round(T + H - (v - sc.min) / (sc.max - sc.min) * H) + 0.5;
      if (y < T - 1 || y > T + H + 1) continue;
      if (isLeft) {
        ctx.strokeStyle = '#222a3b';
        ctx.beginPath(); ctx.moveTo(L, y); ctx.lineTo(L + W, y); ctx.stroke();
      }
      ctx.strokeStyle = '#2b3448';
      ctx.beginPath();
      if (isLeft) { ctx.moveTo(L - 4, y); ctx.lineTo(L, y); }
      else { ctx.moveTo(L + W, y); ctx.lineTo(L + W + 4, y); }
      ctx.stroke();
      ctx.fillStyle = '#8a93a6';
      ctx.fillText(fmtYTick(v, step), isLeft ? L - 7 : L + W + 7, y);
    }
  };

  /* -------------------------------------------------------------------- ETKILESIM */
  MiniPlot.prototype._nearestIdx = function (px) {
    var xs = this.data[0];
    if (!xs || !xs.length) return null;
    var v = this.posToVal(px, 'x');
    if (v == null) return null;
    var lo = 0, hi = xs.length - 1;
    if (v <= xs[0]) return 0;
    if (v >= xs[hi]) return hi;
    while (hi - lo > 1) { var mid = (lo + hi) >> 1; if (xs[mid] < v) lo = mid; else hi = mid; }
    return (v - xs[lo] <= xs[hi] - v) ? lo : hi;
  };

  MiniPlot.prototype._bind = function () {
    var self = this, over = this.over;

    this._onMove = function (e) {
      if (self.destroyed) return;
      var r = over.getBoundingClientRect();
      self.cursor.left = e.clientX - r.left;
      self.cursor.top = e.clientY - r.top;
      self.cursor.idx = self._nearestIdx(self.cursor.left);
      if (self.dragging) {
        var x2 = Math.min(Math.max(e.clientX - r.left, 0), self.plotW);
        self.sel.style.left = Math.min(self.dragX0, x2) + 'px';
        self.sel.style.width = Math.abs(x2 - self.dragX0) + 'px';
      }
      self._fire('setCursor');
      self.redraw();
    };

    this._onLeave = function () {
      if (self.destroyed || self.dragging) return;
      self.cursor.left = -10; self.cursor.top = -10; self.cursor.idx = null;
      self._fire('setCursor');
      self.redraw();
    };

    this._onDown = function (e) {
      if (self.destroyed || e.button !== 0 || e.shiftKey) return;   /* shift = pan eklentisi */
      var dg = (self.opts.cursor && self.opts.cursor.drag) || {};
      if (dg.x === false) return;
      var r = over.getBoundingClientRect();
      self.dragging = true;
      self.dragX0 = e.clientX - r.left;
      self.sel.style.display = 'block';
      self.sel.style.top = '0px';
      self.sel.style.height = self.plotH + 'px';
      self.sel.style.left = self.dragX0 + 'px';
      self.sel.style.width = '0px';
      e.preventDefault();
    };

    this._onUp = function (e) {
      if (self.destroyed || !self.dragging) return;
      self.dragging = false;
      self.sel.style.display = 'none';
      var r = over.getBoundingClientRect();
      var x2 = Math.min(Math.max(e.clientX - r.left, 0), self.plotW);
      if (Math.abs(x2 - self.dragX0) < 6) return;
      var a = self.posToVal(Math.min(self.dragX0, x2), 'x');
      var b = self.posToVal(Math.max(self.dragX0, x2), 'x');
      self._fire('setSelect');
      self.setScale('x', { min: a, max: b });
    };

    this._onDbl = function () { if (!self.destroyed) self.setData(self.data, true); };

    over.addEventListener('mousemove', this._onMove);
    over.addEventListener('mouseleave', this._onLeave);
    over.addEventListener('mousedown', this._onDown);
    over.addEventListener('dblclick', this._onDbl);
    document.addEventListener('mouseup', this._onUp);
  };

  /* -------------------------------------------------------------------- BELLEK */
  MiniPlot.prototype.destroy = function () {
    if (this.destroyed) return;
    this.destroyed = true;
    try {
      this.over.removeEventListener('mousemove', this._onMove);
      this.over.removeEventListener('mouseleave', this._onLeave);
      this.over.removeEventListener('mousedown', this._onDown);
      this.over.removeEventListener('dblclick', this._onDbl);
      document.removeEventListener('mouseup', this._onUp);
    } catch (e) {}
    try {
      this.canvas.width = 0; this.canvas.height = 0;     /* canvas backing store'u serbest birak */
      if (this.root && this.root.parentNode) this.root.parentNode.removeChild(this.root);
    } catch (e) {}
    this.ctx = null; this.data = null; this.series = null;
    this.hooks = {}; this.opts = {};
  };

  window.uPlot = MiniPlot;
  window.UPLOT_EMBEDDED = true;
})();
</script>

<script>
/* ======================================================================================
   0) GLOBAL ERROR BANNER  (her sey buna bagli, en basta)
   ====================================================================================== */
window.showError = function (msg) {
  var bar = document.getElementById('errbar');
  var txt = document.getElementById('errtxt');
  if (!bar || !txt) { console.error(msg); return; }
  txt.textContent = '[HATA] ' + msg;
  bar.style.display = 'block';
};
window.hideError = function () {
  var bar = document.getElementById('errbar');
  if (bar) bar.style.display = 'none';
};
window.onerror = function (msg, src, line, col, err) {
  window.showError(msg + '   (' + (src || '?') + ':' + line + ':' + col + ')' + (err && err.stack ? '\n' + err.stack : ''));
  return false;
};
window.addEventListener('unhandledrejection', function (e) {
  window.showError('Promise reddedildi: ' + (e.reason && e.reason.message ? e.reason.message : e.reason));
});

/* ======================================================================================
   1) GLOBAL STATE
   ====================================================================================== */
/* --- IKI AYRI HAVUZ ---------------------------------------------------------------
   POOL  : WEBHOOK havuzu. Sunucuda tutulur, WebSocket ile TUM ekranlara yayilir.
   PPOOL : PRESET havuzu. Preset secildiginde dolar, SADECE bu tarayicida yasar.
           Sunucuya hicbir zaman yazilmaz -> baska bir PC'de preset secen biri
           kimsenin ekranini bozamaz. Sayfa yenilenince kaybolur (gecicidir).      */
window.POOL      = [];
window.PPOOL     = [];
window.POOLSIG   = '';    /* havuzun son cizilen yapisi (gereksiz yeniden cizimi onler) */
window.CHARTS    = [];      /* 4 grafik state objesi */
window.SUPPRESS  = 0;       /* kendi setScale cagrilarimiz pause tetiklemesin */
window.WS        = null;
window.REFRESH   = 1000;
window.RANGES    = [];
window.PRESETS   = [];      /* sunucudaki (global) preset adlari */
window.FULL      = -1;      /* tam ekrandaki grafik indeksi, -1 = 4'lu gorunum */

/* Sensor bazli GLOBAL renk haritasi: sensor_id -> '#rrggbb'
   Ayni sensor hangi grafige atilirsa atilsin ayni renkte cizilir. */
window.SCOLORS   = {};
window.COLOR_KEY = 'tbm_colors_v1';

window.PALETTE = ['#4ea1ff', '#ffb454', '#3ddc84', '#ff5c6c', '#b58cff', '#3fd0d4',
                  '#f2e14c', '#ff8f3f', '#7ee081', '#ff7ac6', '#57c7ff', '#c0d94a',
                  '#ffa1a1', '#8ed1fc', '#d6a2ff', '#5ad6a8'];

window.CHART_COUNT = 4;

/* ======================================================================================
   2) YARDIMCI FONKSIYONLAR
   ====================================================================================== */
window.pad = function (n, w) { var s = String(n); while (s.length < w) s = '0' + s; return s; };

window.fmtTimeMs = function (epochSec) {
  if (epochSec == null || !isFinite(epochSec)) return '--';
  var d = new Date(epochSec * 1000);
  return window.pad(d.getHours(), 2) + ':' + window.pad(d.getMinutes(), 2) + ':' +
         window.pad(d.getSeconds(), 2) + '.' + window.pad(d.getMilliseconds(), 3);
};

window.fmtDateTimeMs = function (epochSec) {
  if (epochSec == null || !isFinite(epochSec)) return '--';
  var d = new Date(epochSec * 1000);
  return window.pad(d.getDate(), 2) + '.' + window.pad(d.getMonth() + 1, 2) + ' ' + window.fmtTimeMs(epochSec);
};

window.fmtNum = function (v) {
  if (v == null || !isFinite(v)) return '--';
  var a = Math.abs(v);
  if (a >= 100000 || (a > 0 && a < 0.001)) return v.toExponential(3);
  return v.toFixed(a >= 100 ? 2 : 4);
};

/* Dar min/max kutularina sigacak, gereksiz sifirlari atilmis kisa sayi */
window.fmtBox = function (v) {
  if (v == null || !isFinite(v)) return '';
  var a = Math.abs(v), s;
  if (a >= 100000 || (a > 0 && a < 0.001)) s = v.toExponential(1);
  else if (a >= 1000) s = v.toFixed(0);
  else if (a >= 100) s = v.toFixed(1);
  else if (a >= 1) s = v.toFixed(2);
  else s = v.toPrecision(3);
  if (s.indexOf('.') >= 0 && s.indexOf('e') < 0) s = s.replace(/\.?0+$/, '');
  return s === '-0' ? '0' : s;
};

window.roundNice = function (v) {
  if (v == null || !isFinite(v)) return '';
  var a = Math.abs(v);
  if (a >= 100) return v.toFixed(2);
  if (a >= 1) return v.toFixed(4);
  return v.toPrecision(5);
};

/* 1 - 2 - 5 x 10^n kademesi (eksen yuvarlamalari icin) */
window.niceStep = function (raw) {
  if (!isFinite(raw) || raw <= 0) return 1;
  var exp = Math.floor(Math.log(raw) / Math.LN10);
  var f = raw / Math.pow(10, exp);
  var n = f <= 1 ? 1 : (f <= 2 ? 2 : (f <= 5 ? 5 : 10));
  return n * Math.pow(10, exp);
};

/* FIT araligi:
     alt = min - 0.1*(max-min)   ->  ASAGIYA dogru duzgun bir degere yuvarlanir
     ust = max + 0.1*(max-min)   ->  YUKARIYA dogru duzgun bir degere yuvarlanir
   Boylece eksen ucu 23.87451 gibi kusuratli degil, 20 / 24 / 0.005 gibi okunur olur. */
window.fitRange = function (lo, hi) {
  if (lo == null || hi == null || !isFinite(lo) || !isFinite(hi)) return null;
  var span = hi - lo;
  if (!(span > 0)) span = (Math.abs(hi) > 0 ? Math.abs(hi) * 0.1 : 1);
  var padLo = lo - 0.1 * span;
  var padHi = hi + 0.1 * span;
  var step = window.niceStep((padHi - padLo) / 20);
  var a = Math.floor(padLo / step) * step;
  var b = Math.ceil(padHi / step) * step;
  /* kayan nokta artigi temizligi: 0.30000000000000004 -> 0.3 */
  var dec = Math.max(0, Math.min(12, Math.ceil(-Math.log(step) / Math.LN10) + 1));
  a = parseFloat(a.toFixed(dec));
  b = parseFloat(b.toFixed(dec));
  if (!(b > a)) b = parseFloat((a + step).toFixed(dec));
  return [a, b];
};

window.esc = function (s) {
  return String(s).replace(/[&<>"']/g, function (c) {
    return ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c];
  });
};

window.setDbStatus = function (ok, text) {
  var dot = document.getElementById('dbdot');
  var txt = document.getElementById('dbtxt');
  if (dot) dot.style.background = ok === null ? '#555' : (ok ? '#3ddc84' : '#ff5c6c');
  if (txt) txt.textContent = text;
};

/* ======================================================================================
   3) GLOBAL RENK HARITASI  --  bir sensor = bir renk (tum grafiklerde ayni)
   ====================================================================================== */
window.loadColors = function () {
  try { window.SCOLORS = JSON.parse(localStorage.getItem(window.COLOR_KEY) || '{}') || {}; }
  catch (e) { window.SCOLORS = {}; }
};

window.persistColors = function () {
  try { localStorage.setItem(window.COLOR_KEY, JSON.stringify(window.SCOLORS)); } catch (e) {}
};

window.hsl2hex = function (h, s, l) {
  s /= 100; l /= 100;
  var k = function (n) { return (n + h / 30) % 12; };
  var a = s * Math.min(l, 1 - l);
  var f = function (n) {
    var v = l - a * Math.max(-1, Math.min(k(n) - 3, Math.min(9 - k(n), 1)));
    return Math.round(255 * v);
  };
  var hx = function (v) { var t = v.toString(16); return t.length < 2 ? '0' + t : t; };
  return '#' + hx(f(0)) + hx(f(8)) + hx(f(4));
};

/* Once paletten kullanilmamis bir renk, palet bitince rastgele HSL */
window.randColor = function () {
  var used = {};
  Object.keys(window.SCOLORS).forEach(function (k) {
    used[String(window.SCOLORS[k]).toLowerCase()] = true;
  });
  for (var i = 0; i < window.PALETTE.length; i++) {
    if (!used[window.PALETTE[i].toLowerCase()]) return window.PALETTE[i];
  }
  return window.hsl2hex(Math.floor(Math.random() * 360), 60 + Math.floor(Math.random() * 25), 58);
};

/* Sensorun rengi; yoksa ILK EKLEMEDE rastgele atanir ve kalici yazilir */
window.colorFor = function (sensorId) {
  var c = window.SCOLORS[sensorId];
  if (typeof c === 'string' && /^#[0-9a-fA-F]{6}$/.test(c)) return c;
  c = window.randColor();
  window.SCOLORS[sensorId] = c;
  window.persistColors();
  return c;
};

/* Sol panelden renk degisti -> TUM grafiklerde ayni anda guncelle */
window.setSensorColor = function (sensorId, hex) {
  if (!/^#[0-9a-fA-F]{6}$/.test(hex)) return;
  window.SCOLORS[sensorId] = hex;
  window.persistColors();
  window.applyColors();
};

window.applyColors = function () {
  window.CHARTS.forEach(function (C) {
    var touched = false;
    C.series.forEach(function (s, k) {
      var c = window.colorFor(s.sensor_id);
      if (s.color === c) return;
      s.color = c;
      touched = true;
      if (C.u && C.u.series && C.u.series[k + 1]) C.u.series[k + 1].stroke = c;
    });
    if (touched) {
      window.renderChips(C);
      if (C.u && C.u.redraw) { try { C.u.redraw(); } catch (e) {} }
    }
  });
  var list = document.getElementById('poolList');
  if (list) {
    window.allSensors().forEach(function (s) {
      var card = list.querySelector('[data-sid="' + window.cssEsc(s.sensor_id) + '"]');
      if (card) card.style.borderLeftColor = window.colorFor(s.sensor_id);
    });
  }
};

window.cssEsc = function (s) { return String(s).replace(/["\\]/g, '\\$&'); };

/* ======================================================================================
   3b) SENSOR HAVUZU (SOL PANEL)  --  REAKTIF, F5 GEREKTIRMEZ
   ====================================================================================== */
/* Gosterim bicimi:  NAME (influxdb_name) [UNIT]   -- name yoksa influxdb_name kullanilir */
window.sensorLabel = function (s) {
  if (!s) return '';
  var nm = (s.name || '').trim();
  var out = nm ? window.esc(nm) + ' <span class="src">(' + window.esc(s.sensor_id) + ')</span>'
               : window.esc(s.sensor_id);
  if (s.unit) out += ' <span class="un">[' + window.esc(s.unit) + ']</span>';
  return out;
};

/* Grafik chip'leri icin kisa, duz metin etiket */
window.sensorLabelText = function (s) {
  if (!s) return '';
  var nm = (s.name || '').trim();
  var out = nm ? nm + ' (' + s.sensor_id + ')' : s.sensor_id;
  if (s.unit) out += ' [' + s.unit + ']';
  return out;
};

/* Webhook havuzu + preset havuzu birlestirilmis liste (webhook onceliklidir:
   ayni sensor her ikisinde de varsa GERCEK webhook kaydi kullanilir) */
window.allSensors = function () {
  var out = [], seen = {};
  window.POOL.forEach(function (s) { seen[s.sensor_id] = true; out.push(s); });
  window.PPOOL.forEach(function (s) { if (!seen[s.sensor_id]) out.push(s); });
  return out;
};

window.isPresetOnly = function (sensorId) {
  for (var i = 0; i < window.POOL.length; i++) if (window.POOL[i].sensor_id === sensorId) return false;
  for (var j = 0; j < window.PPOOL.length; j++) if (window.PPOOL[j].sensor_id === sensorId) return true;
  return false;
};

/* Bir girdi kutusu odaktayken kartin surukleme davranisi kapatilir */
window.noDrag = function (card, el) {
  if (!el) return;
  el.addEventListener('mousedown', function (ev) { ev.stopPropagation(); card.draggable = false; });
  el.addEventListener('focus', function () { card.draggable = false; });
  el.addEventListener('blur', function () { card.draggable = true; });
};

/* SENSOR BAZLI KAYNAK rozeti.
   Kartta db / measurement / influx_url gecersiz kilmasi varsa kucuk bir "db"
   isareti cikar; fareyle uzerine gelince hangi alanlarin genel ayardan
   AYRILDIGI okunur. Hicbiri yoksa rozet de yoktur (genel ayar kullaniliyor). */
window.srcTagHtml = function (s) {
  if (!s) return '';
  var cn = window.connOf(s.sensor_id);
  var conTag = (cn && cn !== 'main')
    ? '<span class="srctag contag" title="' + window.esc('Baglanti: ' + cn) + '">' + window.esc(cn) + '</span>' : '';
  var bits = [];
  if (s.db) bits.push('db = ' + s.db);
  if (s.meas) bits.push('measurement = ' + s.meas);
  if (s.url) bits.push('sunucu = ' + s.url);
  if (!bits.length) return conTag;
  return conTag + '<span class="srctag" title="' +
         window.esc('Bu kart genel ayar yerine kendi kaynagini kullaniyor:\n' + bits.join('\n')) +
         '">db</span>';
};

/* ALARM satirinin ortak HTML'i */
/* Iki kademe: UYARI (sari, yumusak ses) ve ALARM (kirmizi, sert siren).
   Kutu sinifi -> esik anahtari:  wlo/whi = wmin/wmax (uyari), lo/hi = min/max (alarm) */
window.LIMBOX = [['wlo', 'wmin'], ['whi', 'wmax'], ['lo', 'min'], ['hi', 'max']];
window.limRowHtml = function (lim) {
  var box = function (cls, v, ph, tip) {
    return '<input class="' + cls + (v != null ? ' set' : '') + '" type="number" step="any" placeholder="' + ph +
           '" title="' + tip + ' (bos = kapali)" value="' + (v != null ? v : '') + '">';
  };
  return '<span class="lrow"><b class="al">ALARM</b>' +
      box('lo', lim.min, 'min', 'ALARM alt esigi: altina inince kirmizi + siren') +
      box('hi', lim.max, 'max', 'ALARM ust esigi: ustune cikinca kirmizi + siren') +
    '</span>' +
    '<span class="lrow wrow"><b class="wr">UYARI</b>' +
      box('wlo', lim.wmin, 'min', 'UYARI alt esigi: altina inince sari + yumusak ses') +
      box('whi', lim.wmax, 'max', 'UYARI ust esigi: ustune cikinca sari + yumusak ses') +
    '</span>';
};

/* Tek bir sensor kartini uretir.
   * WEBHOOK kartlari: ad sabit metin (HMI gonderir).
   * ARAYUZ kartlari ("+ New" ile eklenenler): ad/birim duzenlenebilir ve altinda
     Excel'in formul cubugu gibi bir "fx" satiri bulunur.                        */
window.makeSensorCard = function (s, isPreset) {
  var sid = s.sensor_id;
  var col = window.colorFor(sid);
  var ex  = window.exprOf(sid);
  var man = window.isManual(sid);
  var lim = window.limitsOf(sid);

  var card = document.createElement('div');
  card.className = 'scard' + (isPreset ? ' pre' : '') + (man ? ' man' : '') + (ex ? ' calc' : '');
  card.draggable = true;
  card.setAttribute('data-sid', sid);
  card.style.borderLeftColor = col;
  card.title = isPreset ? 'Preset havuzundan (gecici -- yalnizca bu ekranda)'
             : (ex ? 'HESAP karti: degeri formulden uretilir (InfluxDB alani degildir)'
                   : (man ? 'Arayuzden eklendi -- webhook gerekmez'
                          : 'Webhook havuzu (tum ekranlarda ortak)'));

  var colHtml = '<input type="color" class="ccol" value="' + col + '" title="Seri rengi (tum grafikler)">';
  var head = man
    ? colHtml +
      '<input class="nmi" type="text" placeholder="ad" title="Kart adi -- serbestce degistirilebilir">' +
      '<input class="uni" type="text" placeholder="br" title="Olcu birimi">' +
      (ex ? '<span class="fxtag" title="Hesap karti (formul sonucu)">fx</span>' : '') +
      window.srcTagHtml(s) +
      '<button class="xbtn" title="Karti sil">&#10005;</button>'
    : colHtml +
      '<span class="nm">' + window.sensorLabel(s) + '</span>' +
      (isPreset ? '<span class="ptag">P</span>' : '') +
      window.srcTagHtml(s) +
      '<button class="xbtn" title="' + (isPreset ? 'Preset havuzundan cikar' : 'Sensoru sil') + '">&#10005;</button>';

  var fxHtml = man
    ? '<span class="fxrow"><b>fx</b>' +
        '<input class="fxi" type="text" spellcheck="false" autocomplete="off" ' +
          'title="Duz sensor adi = InfluxDB alani.  &quot;=&quot; ile baslarsa formul." ' +
          'placeholder="P1  /  LCS10.AKS  /  =P1*2"></span>' +
      '<span class="fxv"></span>'
    : '';

  card.innerHTML = head + fxHtml + window.limRowHtml(lim);

  card.addEventListener('dragstart', function (ev) {
    ev.dataTransfer.setData('text/plain', sid);
    ev.dataTransfer.effectAllowed = 'copyMove';      /* grafige kopya, havuzda tasima */
    window.POOLDRAG = { sid: sid, pre: !!isPreset };
  });
  card.addEventListener('dragend', function () {
    window.POOLDRAG = null;
    window.clearDropMarks();
  });

  /* --- Esik kutulari --------------------------------------------------------- */
  window.LIMBOX.forEach(function (pair) {
    var inp = card.querySelector('.' + pair[0]);
    if (!inp) return;
    var side = pair[1];
    window.noDrag(card, inp);
    inp.addEventListener('change', function () { window.setLimit(sid, side, this.value); });
  });

  /* --- Renk ------------------------------------------------------------------ */
  var colIn = card.querySelector('.ccol');
  window.noDrag(card, colIn);
  colIn.addEventListener('input', function () {
    card.style.borderLeftColor = this.value;
    window.setSensorColor(sid, this.value);
  });

  /* --- Arayuz karti: ad / birim / formul ------------------------------------- */
  if (man) {
    var nmi = card.querySelector('.nmi');
    var uni = card.querySelector('.uni');
    var fxi = card.querySelector('.fxi');

    nmi.value = s.name || '';
    uni.value = s.unit || '';
    fxi.value = ex ? ('=' + ex) : sid;
    fxi.classList.toggle('eq', !!ex);

    window.noDrag(card, nmi);
    window.noDrag(card, uni);
    window.noDrag(card, fxi);

    var saveLabel = function () { window.renameCard(sid, nmi.value, uni.value); };
    nmi.addEventListener('change', saveLabel);
    uni.addEventListener('change', saveLabel);
    [nmi, uni].forEach(function (el) {
      el.addEventListener('keydown', function (ev) { if (ev.key === 'Enter') el.blur(); });
    });

    fxi.addEventListener('keydown', function (ev) {
      if (ev.key === 'Enter') { ev.preventDefault(); fxi.blur(); }
      if (ev.key === 'Escape') { fxi.value = ex ? ('=' + ex) : sid; fxi.blur(); }
    });
    fxi.addEventListener('input', function () {
      var t = fxi.value.trim();
      fxi.classList.toggle('eq', t.charAt(0) === '=');
      window.fxPreview(card, t, sid);
    });
    fxi.addEventListener('change', function () {
      window.applyCardSource(sid, fxi.value, nmi.value, uni.value);
    });

    window.paintFxRow(card, sid);
  }

  card.querySelector('.xbtn').addEventListener('click', function (ev) {
    ev.stopPropagation();
    if (isPreset) window.removePresetSensor(sid);
    else window.deleteSensor(sid);
  });
  return card;
};

/* fx satirinin altindaki durum yazisini tazeler (DOM'u yeniden kurmadan) */
window.paintFxRow = function (card, sid) {
  var out = card.querySelector('.fxv');
  if (!out) return;
  var fxi = card.querySelector('.fxi');
  if (fxi && document.activeElement === fxi) return;   /* yazarken ustune yazma */
  var st = window.fxStatus(sid);
  if (!st.txt && !window.isCalc(sid)) {
    var v = window.LASTVAL[sid];
    st = { txt: (v == null || !isFinite(v)) ? '' : (sid + ' = ' + window.fxNum(v)), cls: '' };
  }
  /* Kutu dar: tam formul fareyle ustune gelince gorunsun */
  if (fxi) {
    var ex = window.exprOf(sid);
    fxi.title = ex ? ('=' + ex + '\n\n' + st.txt) : ('InfluxDB alani: ' + sid);
  }
  out.textContent = st.txt;
  out.className = 'fxv' + (st.cls ? ' ' + st.cls : '');
  if (fxi) fxi.classList.toggle('bad', st.cls === 'bad');
};

/* Yazarken canli geri bildirim (henuz kaydetmeden) */
window.fxPreview = function (card, text, selfId) {
  var out = card.querySelector('.fxv');
  if (!out) return;
  var set = function (txt, cls) {
    out.textContent = txt;
    out.className = 'fxv' + (cls ? ' ' + cls : '');
    var fxi = card.querySelector('.fxi');
    if (fxi) fxi.classList.toggle('bad', cls === 'bad');
  };
  text = String(text || '').trim();
  if (!text) { set('bos birakilamaz', 'bad'); return; }

  if (text.charAt(0) !== '=') {
    if (!window.validSid(text)) { set('gecersiz ad (izinli: A-Z a-z 0-9 _ . -)', 'bad'); return; }
    var clash = window.poolFind(text);
    if (clash && text !== selfId) { set('"' + text + '" zaten havuzda', 'bad'); return; }
    var cn = window.connOf(text);
    set('InfluxDB alani: ' + text + (cn && cn !== 'main' ? '  (baglanti: ' + cn + ')' : ''), 'ok');
    window.nameCheck(card, [text]);
    return;
  }

  var c = window.fxCompile(text.slice(1));
  if (c.err) { set('! ' + c.err, 'bad'); return; }
  var bad = window.fxBadNames(c.deps);
  if (bad.length) { set('gecersiz ad: ' + bad.join(', '), 'bad'); return; }
  if (selfId && window.fxWouldCycle(selfId, c.deps)) { set('dongusel formul', 'bad'); return; }
  var ext = window.fxExternal(c.deps);
  set('tamam -- kullanilan: ' + (c.deps.length ? c.deps.join(', ') : 'yalnizca sabitler') +
      (ext.length ? '  (InfluxDB\'den: ' + ext.join(', ') + ')' : ''), 'ok');
  if (ext.length) window.nameCheck(card, ext);
};

/* Ad kontrolu: yazilan ad secilen baglantida yoksa uyar, baska baglantida varsa
   dogru yazimi oner. Sunucuya yazim durduktan 400 ms sonra BIR kez sorulur
   (alan listeleri sunucuda 60 sn onbellekte). Engellemez: kart yine kaydedilebilir. */
window.nameCheck = function (card, names) {
  clearTimeout(card._nchk);
  var token = (card._ntok = (card._ntok || 0) + 1);
  card._nchk = setTimeout(function () {
    fetch('/api/resolve?names=' + encodeURIComponent(names.join(',')))
      .then(function (r) { return r.json(); })
      .then(function (j) {
        if (token !== card._ntok) return;                    /* bu arada yeniden yazildi */
        var out = card.querySelector('.fxv');
        if (!out) return;
        var warn = [];
        Object.keys(j.names || {}).forEach(function (n) {
          var r = j.names[n];
          if (r.exists !== false) return;
          var alt = (r.found_in || []).map(function (src) { return src === 'main' ? r.field : src + '.' + r.field; });
          if (r.kind === 'ads') { warn.push(n + ': ADS ' + r.source + ' icin tanimli degil (ADS penceresinden ekleyin)'); return; }
          warn.push(n + ': ' + r.source + ' baglantisinda yok' +
                    (alt.length ? ' -- ' + alt.join(' / ') + ' yazin' : ''));
        });
        var old = out.querySelector('.nwarn');
        if (old) old.remove();
        if (!warn.length) return;
        var sp = document.createElement('span');
        sp.className = 'nwarn';
        sp.textContent = '  \u26A0 ' + warn.join('; ');
        out.appendChild(sp);
      }).catch(function () {});
  }, 400);
};

/* ======================================================================================
   3b-2) YENI KART ("+ New")  --  havuzda dogrudan acilan, yazilabilir taslak kart
   ====================================================================================== */
window.DRAFT = null;      /* {name, unit, text} -- yalnizca bu ekranda, kaydedilene dek */

window.slugId = function (txt) {
  var map = { 'ç': 'c', 'Ç': 'C', 'ğ': 'g', 'Ğ': 'G', 'ı': 'i', 'İ': 'I',
              'ö': 'o', 'Ö': 'O', 'ş': 's', 'Ş': 'S', 'ü': 'u', 'Ü': 'U' };
  var out = String(txt || '').replace(/[çÇğĞıİöÖşŞüÜ]/g, function (m) { return map[m] || m; });
  return out.replace(/[^A-Za-z0-9_]+/g, '_').replace(/^_+|_+$/g, '').toUpperCase().slice(0, 40);
};

/* Hesap kartlari InfluxDB'de yoktur: kendi kalici kimliklerini uretirler.
   Kimlik BIR KEZ atanir; ad sonradan degisse de grafik baglantilari kopmaz. */
window.newCalcId = function (hint) {
  var base = 'CALC_' + (window.slugId(hint) || 'X');
  var taken = {};
  window.allSensors().forEach(function (s) { taken[s.sensor_id] = 1; });
  if (!taken[base]) return base;
  for (var k = 2; k < 999; k++) { if (!taken[base + '_' + k]) return base + '_' + k; }
  return base + '_' + Date.now();
};

/* Sunucuya kart yaz (webhook ucu -- hem duz hem hesap kartlari icin ayni yol) */
window.pushSensor = function (id, name, unit, exprText, lim) {
  var p = 'influx_name=' + encodeURIComponent(id) +
          '&name=' + encodeURIComponent(name || '') +
          '&unit=' + encodeURIComponent(unit || '') +
          '&expr=' + encodeURIComponent(exprText || '') +
          '&manual=1';
  if (lim && lim.min != null) p += '&min=' + encodeURIComponent(lim.min);
  if (lim && lim.max != null) p += '&max=' + encodeURIComponent(lim.max);
  if (lim && lim.wmin != null) p += '&wmin=' + encodeURIComponent(lim.wmin);
  if (lim && lim.wmax != null) p += '&wmax=' + encodeURIComponent(lim.wmax);
  return fetch('/api/webhook/sensor?' + p).then(function (r) {
    if (!r.ok) {
      return r.json().catch(function () { return {}; }).then(function (e) {
        throw new Error(e.detail || ('HTTP ' + r.status));
      });
    }
    return r.json();
  }).then(function (j) {
    if (j && j.sensors) window.applyPool(j.sensors);
    return j;
  });
};

window.newSensorCard = function () {
  if (window.DRAFT) {
    var open = document.querySelector('#poolList .scard.draft .nmi');
    if (open) open.focus();
    return;
  }
  window.DRAFT = { name: '', unit: '', text: '' };
  window.renderPool(true);
  var el = document.querySelector('#poolList .scard.draft .nmi');
  if (el) { el.focus(); el.scrollIntoView({ block: 'nearest' }); }
  var lst = document.getElementById('poolList');
  if (lst) lst.scrollTop = 0;
};

window.cancelDraft = function () {
  window.DRAFT = null;
  window.renderPool(true);
};

window.commitDraft = function () {
  var d = window.DRAFT;
  if (!d) return;
  var card = document.querySelector('#poolList .scard.draft');
  var text = String(d.text || '').trim();
  var name = String(d.name || '').trim();
  var unit = String(d.unit || '').trim();
  var fail = function (msg) { if (card) window.fxPreview(card, text || ' ', null); window.showError(msg); };

  if (!text) { fail('Kaynak satiri bos: duz sensor adi yazin ya da "=" ile formul girin.'); return; }

  var id, exprText;
  if (text.charAt(0) === '=') {
    var src = text.slice(1).trim();
    var c = window.fxCompile(src);
    if (c.err) { fail('Formul hatasi: ' + c.err); return; }
    id = window.newCalcId(name || src);
    exprText = '=' + src;
    if (!name) name = id;
  } else {
    if (!window.validSid(text)) { fail('Gecersiz sensor adi (izinli: A-Z a-z 0-9 _ . -)'); return; }
    if (window.poolFind(text)) { fail('"' + text + '" zaten havuzda.'); return; }
    id = text;
    exprText = '';
  }

  /* Odak hala taslaktaki kutuda: once birak, yoksa "yazarken cizme" korumasi
     yeni karti ekrana basmayi engeller. */
  if (document.activeElement && document.activeElement.blur) document.activeElement.blur();

  window.DRAFT = null;
  window.pushSensor(id, name, unit, exprText, null)
    .then(function () {
      window.renderPool(true);
      window.refreshAll(false);
      window.alarmWatch();
    })
    .catch(function (e) {
      window.showError('Kart olusturulamadi: ' + e.message);
      window.renderPool(true);
    });
};

/* Taslak kart: henuz havuzda YOK, yalnizca DOM'da yasar */
window.makeDraftCard = function () {
  var d = window.DRAFT || { name: '', unit: '', text: '' };
  var card = document.createElement('div');
  card.className = 'scard man draft';
  card.draggable = false;
  card.setAttribute('data-draft', '1');
  card.title = 'Yeni kart -- kaydetmek icin Enter, vazgecmek icin Esc';
  card.innerHTML =
    '<input class="nmi" type="text" placeholder="ad" title="Kart adi">' +
    '<input class="uni" type="text" placeholder="br" title="Olcu birimi">' +
    '<button class="xbtn" title="Vazgec">&#10005;</button>' +
    '<span class="fxrow"><b>fx</b>' +
      '<input class="fxi" type="text" spellcheck="false" autocomplete="off" ' +
        'placeholder="P1  /  LCS10.AKS  /  =P1*2" ' +
        'title="Duz ad yazarsaniz o InfluxDB alani olur. &quot;=&quot; ile formul girilir."></span>' +
    '<span class="fxv">sensor adi yazin, ya da = ile formul</span>';

  var nmi = card.querySelector('.nmi');
  var uni = card.querySelector('.uni');
  var fxi = card.querySelector('.fxi');
  nmi.value = d.name; uni.value = d.unit; fxi.value = d.text;

  nmi.addEventListener('input', function () { window.DRAFT.name = this.value; });
  uni.addEventListener('input', function () { window.DRAFT.unit = this.value; });
  fxi.addEventListener('input', function () {
    window.DRAFT.text = this.value;
    fxi.classList.toggle('eq', this.value.trim().charAt(0) === '=');
    window.fxPreview(card, this.value, null);
  });

  [nmi, uni, fxi].forEach(function (el) {
    el.addEventListener('keydown', function (ev) {
      if (ev.key === 'Enter') { ev.preventDefault(); window.commitDraft(); }
      else if (ev.key === 'Escape') { ev.preventDefault(); window.cancelDraft(); }
    });
  });

  card.querySelector('.xbtn').addEventListener('click', function (ev) {
    ev.stopPropagation();
    window.cancelDraft();
  });
  return card;
};

/* ---- Mevcut bir arayuz kartinin ad / birim / kaynak satirini degistirme --------- */
window.renameCard = function (sid, name, unit) {
  /* HESAP karti: degisken adi (CALC_<AD>) kart adini izler; bu adi kullanan
     diger formuller de ayni anda guncellenir. */
  if (window.isCalc(sid)) {
    var want = window.calcIdFor(name, sid);
    if (want !== sid) return window.changeCardId(sid, want, name, unit, undefined, true);
  }
  if (window.isPresetOnly(sid)) {
    var s = window.poolFind(sid);
    if (s) { s.name = String(name || '').trim(); s.unit = String(unit || '').trim(); }
    window.renderPool(true);
    window.syncChartsWithPool();
    return Promise.resolve();
  }
  return window.pushSensor(sid, name, unit, window.isCalc(sid) ? ('=' + window.exprOf(sid)) : '', null)
    .then(function () { window.syncChartsWithPool(); })
    .catch(function (e) { window.showError('Ad kaydedilemedi: ' + e.message); });
};

window.setExpr = function (sid, text) {
  if (window.isPresetOnly(sid)) {
    var s = window.poolFind(sid);
    if (s) {
      s.expr = String(text || '').replace(/^=/, '').trim() || null;
      s.manual = true;
    }
    window.renderPool(true);
    window.refreshAll(false);
    window.alarmWatch();
    return Promise.resolve();
  }
  return fetch('/api/sensors/' + encodeURIComponent(sid) + '/expr?expr=' + encodeURIComponent(text || ''))
    .then(function (r) { return r.json(); })
    .then(function (j) {
      if (j && j.sensors) window.applyPool(j.sensors);
      window.renderPool(true);
      window.refreshAll(false);
      window.alarmWatch();
    })
    .catch(function (e) { window.showError('Formul kaydedilemedi: ' + e.message); });
};

/* Grafiklerdeki / renkteki / alarmdaki id baglantilarini yeni id'ye tasir */
window.remapSeries = function (oldId, newId) {
  window.CHARTS.forEach(function (C) {
    var hit = false;
    C.series.forEach(function (s) { if (s.sensor_id === oldId) { s.sensor_id = newId; hit = true; } });
    if (hit) { window.renderChips(C); window.buildChart(C); }
  });
  if (window.LASTVAL[oldId] !== undefined) {
    window.LASTVAL[newId] = window.LASTVAL[oldId];
    delete window.LASTVAL[oldId];
  }
  if (window.ALARM[oldId]) { window.ALARM[newId] = true; delete window.ALARM[oldId]; }
};

/* Hesap kartinin adina gore olmasi gereken degisken adi. Ad bos ya da ayni
   kimlige denk geliyorsa (CALC_GUC, CALC_GUC_2 ...) mevcut kimlik korunur. */
window.calcIdFor = function (name, selfId) {
  var slug = window.slugId(name);
  if (!slug) return selfId;
  var base = 'CALC_' + slug;
  if (selfId === base || new RegExp('^' + base + '_\\d+$').test(selfId)) return selfId;
  return window.newCalcId(name);
};

/* Kartin KIMLIGINI degistirir: sunucuda yerinde (sira, esik, kaynak korunur),
   grafik serileri / renk / alarm baglantilari yeni kimlige tasinir.
   exprText: undefined = formule dokunma, '' = formulu kaldir, '=...' = yeni formul.
   rewrite : eski kimligi kullanan diger formuller de yeni ada cevrilsin mi. */
window.changeCardId = function (oldId, newId, name, unit, exprText, rewrite) {
  if (newId !== oldId && window.poolFind(newId)) {
    window.showError('"' + newId + '" zaten havuzda.');
    window.renderPool(true);
    return Promise.resolve();
  }
  var preOnly = window.isPresetOnly(oldId);
  var rec = window.poolFind(oldId);
  var srvExprs = {}, localBack = [];
  if (rewrite && newId !== oldId) {
    window.allSensors().forEach(function (s) {
      if (s.sensor_id === oldId || !s.expr) return;
      var ne = window.fxRename(s.expr, oldId, newId);
      if (ne === s.expr) return;
      if (window.isPresetOnly(s.sensor_id)) { localBack.push([s, s.expr]); s.expr = ne; }
      else srvExprs[s.sensor_id] = ne;
    });
  }
  var oldRec = rec ? { sensor_id: rec.sensor_id, name: rec.name, unit: rec.unit,
                       expr: rec.expr, manual: rec.manual } : null;

  /* Yerelde hemen uygula: aradaki bir havuz yayini seriyi "havuzda yok" diye silmesin */
  window.SCOLORS[newId] = window.colorFor(oldId);
  window.persistColors();
  if (rec) {
    rec.sensor_id = newId;
    rec.name = String(name || '').trim();
    rec.unit = String(unit || '').trim();
    if (exprText !== undefined) {
      rec.expr = String(exprText || '').replace(/^=/, '').trim() || null;
      rec.manual = true;
    }
  }
  Object.keys(srvExprs).forEach(function (k) {
    var o = window.poolFind(k);
    if (o) o.expr = srvExprs[k];
  });
  window.remapSeries(oldId, newId);

  var done = function () {
    window.renderPool(true);
    window.syncChartsWithPool();
    window.refreshAll(false);
    window.alarmWatch();
  };

  if (preOnly) {
    /* Preset karti yalnizca bu ekranda: sunucudaki kartlarin formulleri ayrica yazilir */
    var jobs = Object.keys(srvExprs).map(function (k) {
      return fetch('/api/sensors/' + encodeURIComponent(k) + '/expr?expr=' + encodeURIComponent(srvExprs[k]));
    });
    done();
    return Promise.all(jobs).catch(function (e) { window.showError('Formul kaydedilemedi: ' + e.message); });
  }

  return fetch('/api/sensors/' + encodeURIComponent(oldId) + '/rename', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      to: newId, name: String(name || '').trim(), unit: String(unit || '').trim(),
      expr: exprText === undefined ? null : String(exprText || ''),
      exprs: srvExprs
    })
  }).then(function (r) {
    return r.json().catch(function () { return {}; }).then(function (j) {
      if (!r.ok) throw new Error(j.detail || ('HTTP ' + r.status));
      return j;
    });
  }).then(function (j) {
    if (j && j.sensors) window.applyPool(j.sensors);
    done();
  }).catch(function (e) {
    /* geri al: yerel degisiklikleri eski haline dondur, sunucudan taze havuz cek */
    if (rec && oldRec) { for (var k in oldRec) rec[k] = oldRec[k]; }
    localBack.forEach(function (p) { p[0].expr = p[1]; });
    window.remapSeries(newId, oldId);
    window.showError('Kart guncellenemedi: ' + e.message);
    return fetch('/api/sensors').then(function (r) { return r.json(); })
      .then(function (j) { if (j && j.sensors) window.applyPool(j.sensors); done(); });
  });
};

/* Kaynak satiri baska bir alana / formule gecti: kimlik degisir (yerinde) */
window.replaceCard = function (oldId, newId, name, unit, exprText) {
  /* Eski kimlik bir HESAP kimligiyse kartin kendisini gosterir: onu kullanan
     formuller yeni kimlige tasinir. Duz InfluxDB alaniysa (P1) formuller o
     ALANI kastediyordur, dokunulmaz. */
  return window.changeCardId(oldId, newId, name, unit, exprText, window.isCalc(oldId));
};

/* fx satiri degisti: duz ad <-> formul gecisleri dahil hepsini burasi karara baglar */
window.applyCardSource = function (sid, text, name, unit) {
  text = String(text || '').trim();
  var wasExpr = window.exprOf(sid);

  if (!text) {
    window.showError('Kaynak satiri bos birakilamaz.');
    window.renderPool(true);
    return;
  }

  if (text.charAt(0) === '=') {
    var src = text.slice(1).trim();
    var c = window.fxCompile(src);
    if (c.err) { window.showError('Formul hatasi: ' + c.err); return; }
    if (window.fxWouldCycle(sid, c.deps)) {
      window.showError('Dongusel formul reddedildi: ' + sid + ' kendine donuyor.');
      window.renderPool(true);
      return;
    }
    if (wasExpr) {
      if (src === wasExpr) return;              /* degismedi */
      window.setExpr(sid, '=' + src);           /* kimlik sabit kalir */
    } else {
      /* duz karttan hesap kartina gecis -> yeni (sentetik) kimlik gerekir */
      window.replaceCard(sid, window.newCalcId(name || src), name, unit, '=' + src);
    }
    return;
  }

  if (!window.validSid(text)) { window.showError('Gecersiz sensor adi (izinli: A-Z a-z 0-9 _ . -)'); return; }
  if (text === sid) {
    if (wasExpr) window.setExpr(sid, '');       /* formulu kaldir, duz alana don */
    return;
  }
  window.replaceCard(sid, text, name, unit, '');
};

/* Havuzun YAPISAL parmak izi (esik DEGERLERI haric -- onlar yerinde guncellenir).
   Degismediyse kartlari yeniden uretmeyiz; yeniden uretmek devam eden
   yanip sonme animasyonlarini sifirlar ve alarmlar birbirini etkiler. */
window.poolSig = function () {
  var f = function (tag) {
    return function (s) {
      return tag + '|' + s.sensor_id + '|' + (s.name || '') + '|' + (s.unit || '') +
             '|' + (s.expr || '') + '|' + (s.manual ? 1 : 0) +
             '|' + window.colorFor(s.sensor_id);
    };
  };
  return window.POOL.map(f('W')).join('\n') + '\n--\n' + window.PPOOL.map(f('P')).join('\n') +
         '\n--D--' + (window.DRAFT ? '1' : '0');
};

/* Havuzda bir metin kutusu duzenleniyor mu? (yeniden cizim yazilani siler) */
window.poolBusy = function () {
  var a = document.activeElement;
  if (!a || !a.classList) return false;
  if (!(a.classList.contains('fxi') || a.classList.contains('nmi') || a.classList.contains('uni'))) return false;
  var p = a.parentNode;
  while (p) { if (p.id === 'poolList') return true; p = p.parentNode; }
  return false;
};

/* Esik kutularinin degerlerini ve fx durum satirlarini DOM'u yeniden kurmadan tazele */
window.syncLimitInputs = function () {
  var cards = document.querySelectorAll('#poolList .scard');
  for (var i = 0; i < cards.length; i++) {
    (function (card) {
      var sid = card.getAttribute('data-sid');
      if (!sid) return;                                     /* taslak kart */
      var lim = window.limitsOf(sid);
      window.LIMBOX.forEach(function (pair) {
        var el = card.querySelector('.' + pair[0]);
        var v = lim[pair[1]];
        if (!el || document.activeElement === el) return;   /* yazarken ustune yazma */
        el.value = (v == null) ? '' : v;
        el.classList.toggle('set', v != null);
      });
      if (card.querySelector('.fxv')) window.paintFxRow(card, sid);
    })(cards[i]);
  }
};

window.renderPool = function (force) {
  var list = document.getElementById('poolList');
  if (!list) return;

  /* Kullanici bir ad/formul kutusuna yaziyorsa DOM'u ASLA yeniden kurma */
  if (!force && window.poolBusy()) {
    window.applyAlarmClasses();
    return;
  }

  /* Yapi aynıysa DOM'a DOKUNMA: yanip sonen kartlarin fazi korunur */
  var sig = window.poolSig();
  if (!force && sig === window.POOLSIG && list.querySelector('.scard')) {
    window.syncLimitInputs();
    window.applyAlarmClasses();
    return;
  }
  window.POOLSIG = sig;
  list.innerHTML = '';

  var extra = window.PPOOL.filter(function (s) {
    for (var i = 0; i < window.POOL.length; i++) if (window.POOL[i].sensor_id === s.sensor_id) return false;
    return true;
  });

  if (!window.POOL.length && !extra.length && !window.DRAFT) {
    var e = document.createElement('div');
    e.id = 'poolEmpty';
    e.innerHTML = 'Havuz bos.<br>HMI webhook bekleniyor...<br><br>' +
                  '<b>+ New</b> ile elle kart ekleyebilirsiniz<br>(duz sensor adi ya da = formul)' +
                  '<br><br>Ctrl+Shift+M = Mock sensor';
    list.appendChild(e);
    return;
  }

  /* Yeni kart taslagi listenin EN USTUNDE acilir (kaydedilince de orada kalir) */
  if (window.DRAFT) list.appendChild(window.makeDraftCard());

  window.POOL.forEach(function (s) { list.appendChild(window.makeSensorCard(s, false)); });

  if (extra.length) {
    var sep = document.createElement('div');
    sep.className = 'psep';
    sep.innerHTML = '<span>PRESET HAVUZU</span><span class="ln"></span>' +
                    '<button class="xbtn" title="Preset havuzunu tamamen temizle">&#10005;</button>';
    sep.querySelector('.xbtn').addEventListener('click', window.clearPresetPool);
    list.appendChild(sep);
    extra.forEach(function (s) { list.appendChild(window.makeSensorCard(s, true)); });
  }

  /* kartlar yeniden uretildi -> aktif alarmlarin yanip sonmesini geri uygula */
  window.applyAlarmClasses();
};

/* ---- KART SIRALAMA (surukle-birak) ----------------------------------------------
   Kart grafige birakilirsa seri eklenir (kopya); havuzda baska bir kartin ustune
   birakilirsa yeri degisir. Webhook havuzunun sirasi sunucuda tutulur (tum
   ekranlar ayni sirayi gorur); preset havuzu yalnizca bu ekranda siralanir. */
window.POOLDRAG = null;

window.clearDropMarks = function () {
  var els = document.querySelectorAll('#poolList .dropb, #poolList .dropa');
  for (var i = 0; i < els.length; i++) els[i].classList.remove('dropb', 'dropa');
};

window.initPoolReorder = function () {
  var list = document.getElementById('poolList');
  if (!list || list._reorder) return;
  list._reorder = true;
  var target = function (ev) {
    var d = window.POOLDRAG;
    if (!d || !ev.target || !ev.target.closest) return null;
    var el = ev.target.closest('.scard[data-sid]');
    if (!el || el.classList.contains('pre') !== d.pre) return null;   /* bolumler arasi yok */
    var r = el.getBoundingClientRect();
    return { el: el, sid: el.getAttribute('data-sid'), after: ev.clientY > r.top + r.height / 2 };
  };
  list.addEventListener('dragover', function (ev) {
    var t = target(ev);
    if (!t) return;
    ev.preventDefault();
    ev.dataTransfer.dropEffect = 'move';
    window.clearDropMarks();
    if (t.sid !== window.POOLDRAG.sid) t.el.classList.add(t.after ? 'dropa' : 'dropb');
  });
  list.addEventListener('dragleave', function (ev) {
    if (!ev.relatedTarget || !list.contains(ev.relatedTarget)) window.clearDropMarks();
  });
  list.addEventListener('drop', function (ev) {
    var t = target(ev);
    window.clearDropMarks();
    if (!t) return;
    ev.preventDefault();
    window.movePoolCard(window.POOLDRAG.sid, t.sid, t.after, window.POOLDRAG.pre);
  });
};

window.movePoolCard = function (sid, refSid, after, pre) {
  if (sid === refSid) return;
  var arr = pre ? window.PPOOL : window.POOL;
  var idx = function (id) {
    for (var i = 0; i < arr.length; i++) if (arr[i].sensor_id === id) return i;
    return -1;
  };
  var from = idx(sid);
  if (from < 0 || idx(refSid) < 0) return;
  var item = arr.splice(from, 1)[0];
  var to = idx(refSid);
  arr.splice(after ? to + 1 : to, 0, item);
  window.renderPool(true);
  if (pre) return;
  window.saveOrder(arr.map(function (s) { return s.sensor_id; }));
};

/* Webhook havuzunun sirasini sunucuya yazar (tum ekranlara yayilir) */
window.saveOrder = function (ids) {
  return fetch('/api/sensors/order?ids=' + encodeURIComponent(ids.join(',')), { method: 'POST' })
    .then(function (r) { return r.json(); })
    .then(function (j) { if (j && j.sensors) window.applyPool(j.sensors); })
    .catch(function (e) { window.showError('Sira kaydedilemedi: ' + e.message); });
};

window.poolFind = function (sensorId) {
  var all = window.allSensors();
  for (var i = 0; i < all.length; i++) {
    if (all[i].sensor_id === sensorId) return all[i];
  }
  return null;
};

window.poolUnit = function (sensorId) {
  var s = window.poolFind(sensorId);
  return s ? (s.unit || '') : '';
};

window.poolName = function (sensorId) {
  var s = window.poolFind(sensorId);
  return s ? (s.name || '') : '';
};

/* Havuzu ekrana uygula. Normalde WebSocket ile gelir; WS kopuksa HTTP yanitindan
   dogrudan uygulanir -- boylece F5 hicbir kosulda gerekmez. */
window.applyPool = function (sensors) {
  window.POOL = sensors || [];
  window.renderPool();
  window.syncChartsWithPool();
  window.applyColors();
  window.refreshLimitLines();    /* baska bir ekranda esik degistiyse cizgiler guncellensin */
  window.evalAlarms();
};

window.deleteSensor = function (sensorId) {
  fetch('/api/sensors/' + encodeURIComponent(sensorId), { method: 'DELETE' })
    .then(function (r) { return r.json(); })
    .then(function (j) { if (j && j.sensors) window.applyPool(j.sensors); })
    .catch(function (e) { window.showError('Sensor silinemedi: ' + e.message); });
};

window.clearAllSensors = function () {
  if (!confirm('WEBHOOK havuzundaki tum sensorler silinecek (tum ekranlari etkiler).\nOnayliyor musunuz?')) return;
  fetch('/api/sensors/clear', { method: 'POST' })
    .then(function (r) { return r.json(); })
    .then(function (j) { window.applyPool((j && j.sensors) || []); })
    .catch(function (e) { window.showError('Clear All basarisiz: ' + e.message); });
};

/* --- PRESET HAVUZU (yerel) --------------------------------------------------------- */
window.removePresetSensor = function (sensorId) {
  window.PPOOL = window.PPOOL.filter(function (s) { return s.sensor_id !== sensorId; });
  window.renderPool();
  window.syncChartsWithPool();
};

window.clearPresetPool = function () {
  window.PPOOL = [];
  window.renderPool();
  window.syncChartsWithPool();
};

/* Preset icindeki havuzu SADECE bu ekrana yukler (sunucuya dokunmaz) */
window.setPresetPool = function (items) {
  var num = function (v) {
    if (v === null || v === undefined || v === '') return null;
    var f = parseFloat(v);
    return isFinite(f) ? f : null;
  };
  window.PPOOL = (items || []).map(function (it) {
    var ex = String(it.expr || '').replace(/^=/, '').trim();
    return {
      sensor_id: (it.influx_name || it.sensor_id || '').trim(),
      name: it.name || '',
      unit: it.unit || '',
      amin: num(it.min !== undefined ? it.min : it.amin),
      amax: num(it.max !== undefined ? it.max : it.amax),
      wmin: num(it.wmin),
      wmax: num(it.wmax),
      expr: ex || null,
      manual: !!(it.manual || ex),
      src: 'preset'
    };
  }).filter(function (s) { return !!s.sensor_id; });
  window.renderPool();
  window.applyColors();
  window.refreshLimitLines();
  window.evalAlarms();
};

window.triggerMock = function () {
  fetch('/api/mock/trigger', { method: 'POST' })
    .then(function (r) { return r.json(); })
    .then(function (j) { if (j && j.sensors) window.applyPool(j.sensors); })
    .catch(function (e) { window.showError('Mock tetiklenemedi: ' + e.message); });
};

/* Havuz degistiginde grafiklerdeki artik gecersiz serileri temizle */
window.syncChartsWithPool = function () {
  var ids = {};
  window.allSensors().forEach(function (s) { ids[s.sensor_id] = s; });
  window.CHARTS.forEach(function (C) {
    var before = C.series.length;
    C.series = C.series.filter(function (s) { return !!ids[s.sensor_id]; });
    /* ad / birim havuzda degistiyse grafige de yansisin */
    var relabel = false;
    C.series.forEach(function (s) {
      var p = ids[s.sensor_id];
      if (!p) return;
      if ((p.name || '') !== (s.name || '') || (p.unit || '') !== (s.unit || '')) {
        s.name = p.name || '';
        s.unit = p.unit || '';
        relabel = true;
      }
    });
    if (relabel && C.series.length === before) window.renderChips(C);
    if (C.series.length !== before) {
      window.renderChips(C);
      window.buildChart(C);
      window.fetchChart(C, true);
    }
  });
};

/* ======================================================================================
   3c) FORMUL MOTORU  --  HESAP (SANAL) SENSORLER
   --------------------------------------------------------------------------------------
   Havuzdaki bir kartin "expr" alani doluysa o kart bir HESAP sensorudur: degeri
   InfluxDB'den OKUNMAZ, havuzdaki diger sensorlerin degerlerinden HESAPLANIR.

     =P1*2 + T3              -> influx alan adlariyla dogrudan islem
     =sqrt(N5) + avg(A,B)    -> fonksiyonlar
     =[YAG-SIC] * 1.8 + 32   -> adinda '-' gibi operator karakteri varsa koseli parantez
     =ma(P1, 5)              -> HAREKETLI ORTALAMA: son 5 ornegin ortalamasi
     =ma(P1*2 + T3, 10)      -> ma()'nin ilk argumani tam bir ifade olabilir

   ma() hakkinda iki nokta:
     * Pencere ORNEK sayisidir, sure degil. Grafikte bir ornek = bir GROUP BY
       kovasi (5 Dk araliginda 1s -> ma(P1,5) = 5 saniyelik ortalama), alarm
       izleyicisinde ise bir ornek = bir yoklama (refresh_ms). Ayni formul bu
       yuzden iki yerde farkli sure boyunca yumusatir.
     * Pencere dolana dek sonuc BOSTUR (grafigin ilk N-1 noktasi bos gorunur).
       Penceredeki tekil bosluklar atlanir, hepsi bossa sonuc bos kalir.

   Degerlendirme TARAYICIDA yapilir; boylece preset havuzundaki (yalnizca bu ekranda
   yasayan) kartlar da calisir ve formul degisince sunucuya sorulmadan aninda yeniden
   cizilir. Sunucu formulu yalnizca METIN olarak saklar.
   eval() KULLANILMAZ -- kendi sozcuk cozumleyici + ayristiricimiz vardir.
   ====================================================================================== */
window.FXCACHE = {};                              /* formul metni -> derlenmis sonuc */

/* --- KULLANICI FONKSIYONLARI VE SABITLERI (Formuller penceresi; userfx.json) ---------
   f(x, y=2) = x + y*x + PS04_T - g(y)  ->  =f(P1, 3) yazildiginda govde CAGRI YERINDE
   acilir: parametreler cagiridaki argumanlarla (sayi, sensor ya da ifade) degistirilir.
   Boylece ma/lpf gibi gecmise bakan fonksiyonlar ve ic ice cagrilar sorunsuz calisir;
   kendini (dolayli da olsa) cagiran fonksiyon reddedilir. Sabitler (K_POMPA) derlemede
   sayiya cevrilir. Liste degisince FXCACHE temizlenir. */
window.USERFX = { functions: {}, constants: {} };
window.FXBIND = null;          /* gecerli parametre baglamasi: ad -> arguman AST'si */
window.FXSTACK = [];           /* acilmakta olan fonksiyonlar (dongu tespiti) */

window.fxClone = function (n) { return JSON.parse(JSON.stringify(n)); };

window.ufxFind = function (name) {
  var low = String(name || '').toLowerCase(), fns = window.USERFX.functions || {};
  for (var k in fns) {
    if (Object.prototype.hasOwnProperty.call(fns, k) && k.toLowerCase() === low) return { name: k, def: fns[k] };
  }
  return null;
};

window.ufxConst = function (name) {
  var c = (window.USERFX.constants || {})[name];
  return (c && isFinite(c.value)) ? Number(c.value) : null;
};

window.ufxExpand = function (uf, args) {
  var low = uf.name.toLowerCase();
  if (window.FXSTACK.indexOf(low) >= 0) {
    throw new Error('Dongusel fonksiyon: ' + window.FXSTACK.concat(low).join(' -> '));
  }
  var ps = uf.def.params || [];
  if (args.length > ps.length) throw new Error(uf.name + '() en fazla ' + ps.length + ' arguman alir');
  var bind = {};
  ps.forEach(function (p, i) {
    if (i < args.length) bind[p.name] = args[i];
    else if (p['default'] != null) bind[p.name] = { t: 'n', v: Number(p['default']) };
    else throw new Error(uf.name + '(): ' + p.name + ' verilmedi');
  });
  var saveB = window.FXBIND;
  window.FXSTACK.push(low);
  window.FXBIND = bind;
  try {
    return window.fxParse(uf.def.body);
  } catch (e) {
    var m = (e && e.message) || String(e);
    throw new Error(m.indexOf(uf.name + '(): ') === 0 || m.indexOf('Dongusel') === 0 ? m : uf.name + '(): ' + m);
  } finally {
    window.FXBIND = saveB;
    window.FXSTACK.pop();
  }
};

window.applyUserFx = function (d) {
  window.USERFX = { functions: (d && d.functions) || {}, constants: (d && d.constants) || {} };
  window.FXCACHE = {};
  if (window.CHARTS && window.CHARTS.length) {
    window.renderPool(true);
    window.refreshAll(false);
    window.alarmWatch();
  }
  if (document.getElementById('ufxMask') && document.getElementById('ufxMask').style.display === 'flex') {
    window.renderUfxList();
  }
};

/* --- MALZEME FONKSIYONLARI:  AD_dens(x) AD_cp(x) AD_dvis(x) AD_cond(x) -----------------
   Tablolar sunucudadir (materials.json) ve WebSocket ile her ekrana gelir.
   x = sicaklik [degC]; satirlar arasinda DOGRUSAL ara deger; aralik disi -> bos. */
window.MATERIALS = {};
window.MATPROPS = { dens: 1, cp: 2, dvis: 3, cond: 4 };   /* rows[i] icindeki sutun */
window.MATRE = /^(.+)_(dens|cp|dvis|cond)$/;

window.matFind = function (name) {
  var k, low = String(name || '').toLowerCase();
  for (k in window.MATERIALS) {
    if (Object.prototype.hasOwnProperty.call(window.MATERIALS, k) && k.toLowerCase() === low) {
      return window.MATERIALS[k];
    }
  }
  return null;
};

window.matInterp = function (rows, col, t) {
  if (t == null || !isFinite(t) || !rows || rows.length < 2) return null;
  var n = rows.length;
  if (t < rows[0][0] || t > rows[n - 1][0]) return null;
  var lo = 0, hi = n - 1, mid;
  while (hi - lo > 1) {
    mid = (lo + hi) >> 1;
    if (rows[mid][0] <= t) lo = mid; else hi = mid;
  }
  var t0 = rows[lo][0], t1 = rows[hi][0];
  if (t1 === t0) return rows[lo][col];
  return rows[lo][col] + (rows[hi][col] - rows[lo][col]) * (t - t0) / (t1 - t0);
};

/* 'su_dens' -> [1, 1, fn] (FXFUN bicimi) ya da null */
window.fxMatSpec = function (key) {
  var m = window.MATRE.exec(String(key || '').toLowerCase());
  if (!m) return null;
  var mat = window.matFind(m[1]);
  if (!mat) return null;
  var col = window.MATPROPS[m[2]];
  return [1, 1, function (a) { return window.matInterp(mat.rows, col, a[0]); }];
};

window.applyMaterials = function (mats) {
  window.MATERIALS = mats || {};
  window.FXCACHE = {};                 /* "malzeme bulunamadi" derlemeleri tazelensin */
  window.renderMatList();
  if (window.CHARTS && window.CHARTS.length) {      /* acilista grafikler henuz kurulmamis olabilir */
    window.renderPool(true);
    window.refreshAll(false);
    window.alarmWatch();
  }
};
window.FXCONST = { pi: Math.PI, e: Math.E };      /* sensor adi bunlari golgeleyebilir */
window.SIDRE   = /^[A-Za-z0-9_.-]{1,128}$/;       /* backend valid_sensor ile ayni */

/* --- Fonksiyon tablosu:  ad -> [en az, en cok (-1 = sinirsiz), govde] ------------- */
window.FXFUN = {
  sqrt:  [1,  1, function (a) { return Math.sqrt(a[0]); }],
  abs:   [1,  1, function (a) { return Math.abs(a[0]); }],
  sign:  [1,  1, function (a) { return a[0] > 0 ? 1 : (a[0] < 0 ? -1 : 0); }],
  exp:   [1,  1, function (a) { return Math.exp(a[0]); }],
  ln:    [1,  1, function (a) { return Math.log(a[0]); }],
  log:   [1,  2, function (a) {
           return a.length < 2 ? Math.log(a[0]) / Math.LN10 : Math.log(a[0]) / Math.log(a[1]); }],
  log10: [1,  1, function (a) { return Math.log(a[0]) / Math.LN10; }],
  log2:  [1,  1, function (a) { return Math.log(a[0]) / Math.LN2; }],
  pow:   [2,  2, function (a) { return Math.pow(a[0], a[1]); }],
  mod:   [2,  2, function (a) { return a[1] === 0 ? null : a[0] % a[1]; }],
  hypot: [2, -1, function (a) { var s = 0, i;
           for (i = 0; i < a.length; i++) s += a[i] * a[i]; return Math.sqrt(s); }],
  round: [1,  2, function (a) {
           var d = a.length > 1 ? Math.max(0, Math.min(10, Math.round(a[1]))) : 0;
           var m = Math.pow(10, d); return Math.round(a[0] * m) / m; }],
  floor: [1,  1, function (a) { return Math.floor(a[0]); }],
  ceil:  [1,  1, function (a) { return Math.ceil(a[0]); }],
  trunc: [1,  1, function (a) { return a[0] < 0 ? Math.ceil(a[0]) : Math.floor(a[0]); }],
  min:   [1, -1, function (a) { return Math.min.apply(null, a); }],
  max:   [1, -1, function (a) { return Math.max.apply(null, a); }],
  sum:   [1, -1, function (a) { var s = 0, i; for (i = 0; i < a.length; i++) s += a[i]; return s; }],
  avg:   [1, -1, function (a) { var s = 0, i; for (i = 0; i < a.length; i++) s += a[i];
           return s / a.length; }],
  clamp: [3,  3, function (a) { return Math.min(Math.max(a[0], a[1]), a[2]); }],
  sin:   [1,  1, function (a) { return Math.sin(a[0]); }],
  cos:   [1,  1, function (a) { return Math.cos(a[0]); }],
  tan:   [1,  1, function (a) { return Math.tan(a[0]); }],
  asin:  [1,  1, function (a) { return Math.asin(a[0]); }],
  acos:  [1,  1, function (a) { return Math.acos(a[0]); }],
  atan:  [1,  1, function (a) { return Math.atan(a[0]); }],
  atan2: [2,  2, function (a) { return Math.atan2(a[0], a[1]); }],
  deg:   [1,  1, function (a) { return a[0] * 180 / Math.PI; }],
  rad:   [1,  1, function (a) { return a[0] * Math.PI / 180; }]
};
window.FXFUN.mean = window.FXFUN.avg;
window.FXFUN["if"] = [3, 3, null];          /* tembel: govdesi fxRun icinde */
window.FXFUN.coalesce = [1, -1, null];      /* tembel: ilk BOS OLMAYAN degeri verir */
window.FXFUN.ma = [2, 2, null];             /* GECMISE BAKAN: govdesi fxRun icinde */
/* FILTRELER (gecmise bakan, ZAMAN damgasiyla calisir -> grafikte ve alarmda ayni davranir):
   lpf(x, tau) alcak geciren, hpf(x, tau) yuksek geciren (tau saniye, 1. derece RC),
   median(x, n) ortanca (n ornek, tekil sicramalari siler), deriv(x) degisim hizi [birim/s] */
window.FXFUN.lpf = [2, 2, null];
window.FXFUN.hpf = [2, 2, null];
window.FXFUN.median = [2, 2, null];
window.FXFUN.deriv = [1, 1, null];
window.FXTAU_MAX = 1e6;                     /* lpf/hpf icin en buyuk zaman sabiti [s] */
window.FXMA_MAX = 5000;                     /* ma() icin en buyuk pencere */

/* --- SOGUTUCU DOYMA SICAKLIGI:  r1233zde_satTemp(P) --------------------------------
   P = basinc [bar, MUTLAK]  ->  doyma sicakligi [degC].  Gosterge (barg) basinci icin
   atmosferi ekleyin: r1233zde_satTemp(P1 + 1.01325).
   R1233zd(E) saf akiskandir: ayni basincta doymus sivi ve doymus buhar sicakligi
   AYNIDIR, tek fonksiyon yeterlidir.  Kizginlik = T_emme - satTemp(P_emme),
   asiri sogutma = satTemp(P_cikis) - T_sivi.
   Tablo CoolProp'tan uretilip asagiya gomuludur (cevrimdisi; yenilemek icin
   tools/gen_r1233zde.py). Ara deger: 1/T ile ln(P) arasinda dogrusal.
   Tablo araligi disinda (0.01 bar alti, kritik basinc ~35.83 bar ustu) sonuc BOS. */
/* @@R1233ZDE_TABLE_BEGIN@@ -- tools/gen_r1233zde.py uretti, elle duzenlemeyin.
   CoolProp 8.1.0, R1233zd(E), 400 nokta, P [bar mutlak] -> Tsat [K] */
window.R1233ZDE_SAT = {
  P: [0.01,0.010207228,0.01041875,0.010634656,0.010855035,0.011079982,0.01130959,0.011543956,0.011783179,0.01202736,0.0122766,0.012531005,0.012790683,0.013055741,0.013326293,0.013602451,0.013884331,0.014172053,0.014465738,0.014765508,0.015071491,0.015383814,0.01570261,0.016028011,0.016360157,0.016699185,0.017045238,0.017398463,0.017759008,0.018127024,0.018502666,0.018886093,0.019277466,0.019676949,0.02008471,0.020500921,0.020925757,0.021359397,0.021802023,0.022253822,0.022714983,0.023185701,0.023666174,0.024156603,0.024657195,0.025168161,0.025689715,0.026222078,0.026765472,0.027320127,0.027886276,0.028464158,0.029054015,0.029656095,0.030270652,0.030897944,0.031538236,0.032191796,0.032858899,0.033539827,0.034234866,0.034944308,0.035668452,0.036407601,0.037162068,0.03793217,0.03871823,0.03952058,0.040339557,0.041175505,0.042028776,0.042899729,0.043788731,0.044696156,0.045622385,0.046567808,0.047532823,0.048517835,0.04952326,0.05054952,0.051597047,0.052666282,0.053757674,0.054871683,0.056008777,0.057169435,0.058354145,0.059563405,0.060797725,0.062057624,0.063343631,0.064656287,0.065996146,0.06736377,0.068759735,0.070184628,0.07163905,0.07312361,0.074638935,0.076185662,0.077764442,0.079375938,0.081020828,0.082699806,0.084413576,0.086162861,0.087948396,0.089770932,0.091631236,0.09353009,0.095468294,0.097446664,0.09946603,0.10152724,0.10363117,0.1057787,0.10797073,0.11020818,0.112492,0.11482315,0.11720261,0.11963137,0.12211047,0.12464094,0.12722384,0.12986028,0.13255134,0.13529818,0.13810193,0.14096379,0.14388495,0.14686665,0.14991014,0.15301669,0.15618762,0.15942427,0.16272798,0.16610016,0.16954222,0.17305561,0.1766418,0.18030231,0.18403868,0.18785247,0.1917453,0.1957188,0.19977463,0.20391452,0.2081402,0.21245344,0.21685607,0.22134993,0.22593692,0.23061896,0.23539803,0.24027614,0.24525533,0.2503377,0.2555254,0.2608206,0.26622553,0.27174246,0.27737372,0.28312168,0.28898875,0.2949774,0.30109016,0.30732958,0.31369831,0.32019901,0.32683443,0.33360735,0.34052062,0.34757716,0.35477993,0.36213196,0.36963634,0.37729624,0.38511487,0.39309552,0.40124155,0.4095564,0.41804355,0.42670658,0.43554913,0.44457492,0.45378775,0.4631915,0.47279012,0.48258765,0.49258821,0.50279601,0.51321534,0.5238506,0.53470624,0.54578684,0.55709707,0.56864167,0.58042551,0.59245355,0.60473084,0.61726255,0.63005395,0.64311042,0.65643746,0.67004068,0.68392579,0.69809864,0.71256519,0.72733152,0.74240386,0.75778854,0.77349203,0.78952094,0.80588202,0.82258214,0.83962833,0.85702777,0.87478778,0.89291582,0.91141952,0.93030668,0.94958522,0.96926328,0.98934911,1.0098512,1.0307781,1.0521387,1.073942,1.096197,1.1189133,1.1421003,1.1657678,1.1899258,1.2145843,1.2397539,1.2654451,1.2916686,1.3184356,1.3457572,1.3736451,1.4021108,1.4311665,1.4608243,1.4910966,1.5219963,1.5535363,1.5857299,1.6185906,1.6521323,1.6863691,1.7213154,1.7569859,1.7933955,1.8305597,1.868494,1.9072144,1.9467372,1.987079,2.0282568,2.0702879,2.1131901,2.1569813,2.2016799,2.2473049,2.2938753,2.3414108,2.3899313,2.4394574,2.4900097,2.5416097,2.5942789,2.6480396,2.7029144,2.7589263,2.8160989,2.8744564,2.9340231,2.9948242,3.0568854,3.1202325,3.1848925,3.2508923,3.3182599,3.3870235,3.457212,3.5288551,3.6019828,3.6766259,3.7528159,3.8305847,3.9099651,3.9909905,4.0736949,4.1581132,4.2442809,4.3322342,4.4220102,4.5136466,4.6071819,4.7026556,4.8001077,4.8995793,5.0011123,5.1047493,5.2105339,5.3185107,5.4287251,5.5412234,5.656053,5.7732622,5.8929002,6.0150176,6.1396655,6.2668965,6.3967641,6.5293228,6.6646286,6.8027383,6.94371,7.087603,7.2344779,7.3843965,7.5374218,7.6936181,7.8530514,8.0157885,8.181898,8.3514497,8.524515,8.7011667,8.8814792,9.0655282,9.2533912,9.4451473,9.640877,9.8406629,10.044589,10.252741,10.465206,10.682074,10.903437,11.129386,11.360018,11.595429,11.835719,12.080988,12.33134,12.58688,12.847715,13.113955,13.385713,13.663102,13.94624,14.235245,14.530239,14.831346,15.138693,15.452409,15.772626,16.099478,16.433105,16.773644,17.121241,17.476041,17.838193,18.20785,18.585168,18.970304,19.363422,19.764686,20.174265,20.592332,21.019063,21.454636,21.899236,22.353049,22.816267,23.289084,23.771698,24.264314,24.767138,25.280383,25.804263,26.338999,26.884816,27.441945,28.010618,28.591076,29.183563,29.788328,30.405625,31.035714,31.678861,32.335335,33.005414,33.689378,34.387516,35.100121,35.827493],
  T: [209.016620,209.263466,209.511012,209.759260,210.008215,210.257878,210.508253,210.759344,211.011153,211.263685,211.516942,211.770928,212.025646,212.281100,212.537292,212.794227,213.051909,213.310339,213.569522,213.829462,214.090162,214.351626,214.613856,214.876858,215.140633,215.405187,215.670523,215.936644,216.203555,216.471258,216.739759,217.009060,217.279165,217.550079,217.821804,218.094346,218.367708,218.641894,218.916908,219.192754,219.469436,219.746959,220.025325,220.304539,220.584606,220.865530,221.147315,221.429964,221.713483,221.997875,222.283145,222.569298,222.856337,223.144267,223.433092,223.722818,224.013447,224.304986,224.597438,224.890807,225.185100,225.480319,225.776471,226.073559,226.371588,226.670563,226.970489,227.271371,227.573213,227.876021,228.179799,228.484552,228.790286,229.097004,229.404713,229.713418,230.023123,230.333834,230.645555,230.958293,231.272052,231.586838,231.902655,232.219511,232.537408,232.856355,233.176354,233.497414,233.819537,234.142732,234.467002,234.792354,235.118793,235.446326,235.774957,236.104694,236.435541,236.767504,237.100590,237.434805,237.770154,238.106643,238.444280,238.783069,239.123018,239.464132,239.806418,240.149881,240.494529,240.840368,241.187404,241.535644,241.885095,242.235762,242.587653,242.940774,243.295133,243.650735,244.007589,244.365699,244.725075,245.085722,245.447648,245.810859,246.175363,246.541168,246.908280,247.276706,247.646454,248.017532,248.389947,248.763706,249.138817,249.515287,249.893125,250.272338,250.652933,251.034919,251.418304,251.803095,252.189300,252.576928,252.965986,253.356484,253.748428,254.141828,254.536692,254.933027,255.330844,255.730150,256.130953,256.533263,256.937089,257.342438,257.749321,258.157745,258.567720,258.979255,259.392359,259.807042,260.223312,260.641178,261.060651,261.481740,261.904454,262.328803,262.754797,263.182444,263.611756,264.042742,264.475412,264.909776,265.345845,265.783627,266.223134,266.664376,267.107364,267.552107,267.998617,268.446904,268.896979,269.348852,269.802535,270.258039,270.715374,271.174552,271.635583,272.098480,272.563253,273.029915,273.498476,273.968948,274.441343,274.915673,275.391950,275.870186,276.350392,276.832581,277.316765,277.802956,278.291168,278.781412,279.273701,279.768048,280.264466,280.762967,281.263564,281.766271,282.271101,282.778067,283.287183,283.798462,284.311917,284.827562,285.345411,285.865479,286.387778,286.912323,287.439129,287.968209,288.499577,289.033250,289.569240,290.107563,290.648234,291.191267,291.736678,292.284482,292.834694,293.387329,293.942404,294.499932,295.059931,295.622417,296.187404,296.754909,297.324949,297.897539,298.472696,299.050437,299.630778,300.213736,300.799328,301.387570,301.978481,302.572077,303.168376,303.767394,304.369151,304.973663,305.580948,306.191025,306.803911,307.419625,308.038184,308.659609,309.283916,309.911126,310.541256,311.174326,311.810355,312.449362,313.091367,313.736389,314.384448,315.035563,315.689755,316.347043,317.007447,317.670989,318.337688,319.007565,319.680641,320.356936,321.036471,321.719268,322.405348,323.094731,323.787440,324.483496,325.182921,325.885737,326.591965,327.301628,328.014749,328.731348,329.451449,330.175075,330.902248,331.632991,332.367328,333.105280,333.846872,334.592126,335.341067,336.093717,336.850101,337.610242,338.374165,339.141892,339.913449,340.688859,341.468147,342.251337,343.038454,343.829522,344.624567,345.423612,346.226683,347.033804,347.845001,348.660299,349.479723,350.303297,351.131048,351.963001,352.799181,353.639613,354.484323,355.333337,356.186679,357.044376,357.906452,358.772934,359.643846,360.519215,361.399066,362.283424,363.172314,364.065762,364.963793,365.866433,366.773706,367.685636,368.602250,369.523572,370.449626,371.380437,372.316028,373.256424,374.201649,375.151726,376.106678,377.066528,378.031299,379.001013,379.975692,380.955357,381.940030,382.929732,383.924482,384.924299,385.929204,386.939214,387.954347,388.974621,390.000051,391.030653,392.066441,393.107429,394.153631,395.205057,396.261717,397.323622,398.390779,399.463194,400.540872,401.623818,402.712031,403.805513,404.904260,406.008268,407.117529,408.232036,409.351774,410.476728,411.606879,412.742205,413.882678,415.028267,416.178935,417.334639,418.495331,419.660954,420.831444,422.006726,423.186714,424.371310,425.560400,426.753850,427.951504,429.153176,430.358641,431.567624,432.779778,433.994649,435.211615,436.429741,437.647398,438.859941]
};
/* @@R1233ZDE_TABLE_END@@ */
window.satTempFn = function (tab) {
  var lnP = tab.P.map(Math.log), inv = tab.T.map(function (t) { return 1 / t; });
  var n = lnP.length;
  return function (a) {
    var p = a[0];
    if (p == null || !(p > 0)) return null;
    var x = Math.log(p);
    if (x < lnP[0] || x > lnP[n - 1]) return null;
    var lo = 0, hi = n - 1, mid;
    while (hi - lo > 1) {
      mid = (lo + hi) >> 1;
      if (lnP[mid] <= x) lo = mid; else hi = mid;
    }
    var f = (x - lnP[lo]) / (lnP[hi] - lnP[lo]);
    return 1 / (inv[lo] + (inv[hi] - inv[lo]) * f) - 273.15;
  };
};
window.FXFUN.r1233zde_sattemp = [1, 1, window.satTempFn(window.R1233ZDE_SAT)];

/* r1233zde_satPre(T): T [degC] -> doyma basinci [bar, MUTLAK]. Ayni tablonun tersi:
   ln(P) ile 1/T arasinda dogrusal. Aralik disinda (-64.13 .. 165.71 degC) bos. */
window.satPreFn = function (tab) {
  var lnP = tab.P.map(Math.log), T = tab.T, n = T.length;
  return function (a) {
    var tc = a[0];
    if (tc == null || !isFinite(tc)) return null;
    var tk = tc + 273.15;
    if (tk < T[0] || tk > T[n - 1]) return null;
    var lo = 0, hi = n - 1, mid;
    while (hi - lo > 1) {
      mid = (lo + hi) >> 1;
      if (T[mid] <= tk) lo = mid; else hi = mid;
    }
    var f = (1 / tk - 1 / T[lo]) / (1 / T[hi] - 1 / T[lo]);
    return Math.exp(lnP[lo] + (lnP[hi] - lnP[lo]) * f);
  };
};
window.FXFUN.r1233zde_satpre = [1, 1, window.satPreFn(window.R1233ZDE_SAT)];

/* --- 1) Sozcuk cozumleyici -------------------------------------------------------- */
window.fxLex = function (src) {
  var toks = [], i = 0, n = src.length, c, two, st, w, end, nm;
  var dig = function (ch) { return ch >= '0' && ch <= '9'; };
  while (i < n) {
    c = src.charAt(i);
    if (c === ' ' || c === '\t' || c === '\n' || c === '\r') { i++; continue; }

    if (dig(c) || (c === '.' && dig(src.charAt(i + 1)))) {
      st = i;
      while (i < n && dig(src.charAt(i))) i++;
      if (src.charAt(i) === '.') { i++; while (i < n && dig(src.charAt(i))) i++; }
      if (src.charAt(i) === 'e' || src.charAt(i) === 'E') {
        var save = i; i++;
        if (src.charAt(i) === '+' || src.charAt(i) === '-') i++;
        if (dig(src.charAt(i))) { while (i < n && dig(src.charAt(i))) i++; } else { i = save; }
      }
      toks.push({ t: 'num', v: parseFloat(src.slice(st, i)) });
      continue;
    }

    if (c === '[') {                                  /* [ADI-BOYLE] -> her zaman sensor */
      end = src.indexOf(']', i + 1);
      if (end < 0) throw new Error('Kapanmamis koseli parantez');
      nm = src.slice(i + 1, end).trim();
      if (!nm) throw new Error('Bos koseli parantez');
      toks.push({ t: 'name', v: nm, br: true });
      i = end + 1; continue;
    }

    if (/[A-Za-z_]/.test(c)) {
      st = i;
      while (i < n && /[A-Za-z0-9_.]/.test(src.charAt(i))) i++;
      w = src.slice(st, i);
      while (w.length > 1 && w.charAt(w.length - 1) === '.') { w = w.slice(0, -1); i--; }
      toks.push({ t: 'name', v: w, br: false });
      continue;
    }

    two = src.substr(i, 2);
    if (two === '**') { toks.push({ t: 'op', v: '^' }); i += 2; continue; }
    if (two === '<=' || two === '>=' || two === '==' || two === '!=') {
      toks.push({ t: 'op', v: two }); i += 2; continue;
    }
    if ('+-*/%^(),<>'.indexOf(c) >= 0) { toks.push({ t: 'op', v: c }); i++; continue; }
    if (c === '=') { toks.push({ t: 'op', v: '==' }); i++; continue; }
    throw new Error("Taninmayan karakter: '" + c + "'");
  }
  return toks;
};

/* --- 2) Ayristirici (ozyinelemeli inis) ------------------------------------------- */
window.fxParse = function (src) {
  var toks = window.fxLex(src), pos = 0;
  var peek = function () { return toks[pos] || null; };
  var eat = function (v) {
    var t = toks[pos];
    if (t && t.t === 'op' && t.v === v) { pos++; return true; }
    return false;
  };
  var need = function (v) { if (!eat(v)) throw new Error("'" + v + "' bekleniyordu"); };

  var pExpr = function () { return pCmp(); };

  var pCmp = function () {
    var a = pAdd(), t = peek();
    while (t && t.t === 'op' && ['<', '>', '<=', '>=', '==', '!='].indexOf(t.v) >= 0) {
      pos++; a = { t: 'b', op: t.v, a: a, b: pAdd() }; t = peek();
    }
    return a;
  };
  var pAdd = function () {
    var a = pMul(), t = peek();
    while (t && t.t === 'op' && (t.v === '+' || t.v === '-')) {
      pos++; a = { t: 'b', op: t.v, a: a, b: pMul() }; t = peek();
    }
    return a;
  };
  var pMul = function () {
    var a = pUn(), t = peek();
    while (t && t.t === 'op' && (t.v === '*' || t.v === '/' || t.v === '%')) {
      pos++; a = { t: 'b', op: t.v, a: a, b: pUn() }; t = peek();
    }
    return a;
  };
  var pUn = function () {
    var t = peek();
    if (t && t.t === 'op' && (t.v === '-' || t.v === '+')) {
      pos++; return { t: 'u', op: t.v, a: pUn() };
    }
    return pPow();
  };
  var pPow = function () {
    var a = pAtom();
    if (eat('^')) return { t: 'b', op: '^', a: a, b: pUn() };   /* saga baglanir */
    return a;
  };
  var pAtom = function () {
    var t = peek(), key, args, spec, e;
    if (!t) throw new Error('Formul yarim kaldi');
    if (t.t === 'num') { pos++; return { t: 'n', v: t.v }; }
    if (t.t === 'name') {
      pos++;
      var nxt = peek();
      if (!t.br && nxt && nxt.t === 'op' && nxt.v === '(') {
        key = t.v.toLowerCase();
        spec = window.FXFUN[key] || window.fxMatSpec(key);
        if (!spec) {
          var uf = window.ufxFind(t.v);
          if (uf) {                                  /* KULLANICI FONKSIYONU: yerinde acilir */
            pos++; args = [];
            if (!eat(')')) {
              do { args.push(pExpr()); } while (eat(','));
              need(')');
            }
            return window.ufxExpand(uf, args);
          }
          if (window.MATRE.test(key)) {
            throw new Error("Malzeme bulunamadi: '" + t.v.replace(window.MATRE, '$1') +
                            "' (Malzemeler penceresinden ekleyin)");
          }
          throw new Error("Bilinmeyen fonksiyon: '" + t.v + "'");
        }
        pos++; args = [];
        if (!eat(')')) {
          do { args.push(pExpr()); } while (eat(','));
          need(')');
        }
        if (args.length < spec[0] || (spec[1] >= 0 && args.length > spec[1])) {
          throw new Error(key + '() icin arguman sayisi hatali');
        }
        if (key === 'ma' || key === 'median') {
          /* Pencere SABIT olmali: her noktada degisen bir pencere ne grafikte
             ne de alarmda anlamli olurdu; hatayi kullaniciya burada soyleriz. */
          if (!args[1] || args[1].t !== 'n' || !(args[1].v >= 1) || args[1].v > window.FXMA_MAX) {
            throw new Error(key + '() penceresi 1 ile ' + window.FXMA_MAX +
                            ' arasi SABIT bir sayi olmali (ornek: ' + key + '(P1, 5))');
          }
          args[1] = { t: 'n', v: Math.floor(args[1].v) };
        }
        if (key === 'lpf' || key === 'hpf') {
          if (!args[1] || args[1].t !== 'n' || !(args[1].v > 0) || args[1].v > window.FXTAU_MAX) {
            throw new Error(key + '() zaman sabiti SABIT ve 0\'dan buyuk bir sayi olmali, saniye ' +
                            '(ornek: ' + key + '(P1, 5))');
          }
        }
        return { t: 'f', f: key, args: args };
      }
      if (!t.br && window.FXBIND && Object.prototype.hasOwnProperty.call(window.FXBIND, t.v)) {
        return window.fxClone(window.FXBIND[t.v]);   /* fonksiyon parametresi -> cagiridaki arguman */
      }
      var cv = t.br ? null : window.ufxConst(t.v);
      if (cv != null) return { t: 'n', v: cv };      /* kullanici sabiti */
      return { t: 'r', id: t.v, br: !!t.br };
    }
    if (t.t === 'op' && t.v === '(') { pos++; e = pExpr(); need(')'); return e; }
    throw new Error("Beklenmeyen: '" + t.v + "'");
  };

  var ast = pExpr();
  if (pos < toks.length) throw new Error("Fazladan girdi: '" + toks[pos].v + "'");
  return ast;
};

/* --- 3) Bagimlilik cikarimi -------------------------------------------------------- */
window.fxDeps = function (nd, out) {
  out = out || [];
  if (!nd) return out;
  if (nd.t === 'r') { if (out.indexOf(nd.id) < 0) out.push(nd.id); return out; }
  if (nd.t === 'u') return window.fxDeps(nd.a, out);
  if (nd.t === 'b') { window.fxDeps(nd.a, out); return window.fxDeps(nd.b, out); }
  if (nd.t === 'f') { nd.args.forEach(function (x) { window.fxDeps(x, out); }); return out; }
  return out;
};

/* --- 4) Derleme (onbellekli) ------------------------------------------------------- */
window.fxCompile = function (src) {
  var key = String(src == null ? '' : src);
  if (window.FXCACHE[key]) return window.FXCACHE[key];
  var out;
  window.FXBIND = null; window.FXSTACK = [];
  try {
    var ast = window.fxParse(key);
    out = { ast: ast, deps: window.fxDeps(ast, []), err: null };
  } catch (e) {
    out = { ast: null, deps: [], err: (e && e.message) ? e.message : String(e) };
  }
  window.FXCACHE[key] = out;
  return out;
};

/* --- 5) Degerlendirme --------------------------------------------------------------
   BOS (null) yayilir: bir bagimlilik o anda okunamadiysa sonuc da bostur, boylece
   grafikte yanlis sayi degil BOSLUK gorunur.  0'a bolme ve NaN de bosa dusurulur. */
window.fxRun = function (ast, get, ctx) {
  var ev = function (nd) {
    var i, v, x, y, r, vals, w, cur, sum, cnt, spec, win;
    switch (nd.t) {
      case 'n': return nd.v;
      case 'r':
        v = get(nd.id);
        if (v === undefined) {
          if (!nd.br && Object.prototype.hasOwnProperty.call(window.FXCONST, nd.id)) {
            return window.FXCONST[nd.id];
          }
          return null;
        }
        return (v == null || !isFinite(v)) ? null : v;
      case 'u':
        x = ev(nd.a);
        if (x == null) return null;
        return nd.op === '-' ? -x : x;
      case 'b':
        x = ev(nd.a); if (x == null) return null;
        y = ev(nd.b); if (y == null) return null;
        switch (nd.op) {
          case '+':  r = x + y; break;
          case '-':  r = x - y; break;
          case '*':  r = x * y; break;
          case '/':  if (y === 0) return null; r = x / y; break;
          case '%':  if (y === 0) return null; r = x % y; break;
          case '^':  r = Math.pow(x, y); break;
          case '<':  return x <  y ? 1 : 0;
          case '>':  return x >  y ? 1 : 0;
          case '<=': return x <= y ? 1 : 0;
          case '>=': return x >= y ? 1 : 0;
          case '==': return x === y ? 1 : 0;
          case '!=': return x !== y ? 1 : 0;
          default:   return null;
        }
        return isFinite(r) ? r : null;
      case 'f':
        if (nd.f === 'if') {                       /* tembel: yalnizca secilen dal */
          x = ev(nd.args[0]);
          if (x == null) return null;
          return ev(nd.args[x !== 0 ? 1 : 2]);
        }
        if (nd.f === 'coalesce') {                 /* tembel: ilk dolu deger */
          for (i = 0; i < nd.args.length; i++) {
            v = ev(nd.args[i]);
            if (v != null) return v;
          }
          return null;
        }
        if (nd.f === 'lpf' || nd.f === 'hpf' || nd.f === 'deriv') {
          /* durumlu filtreler: ctx.mem + ctx.time gerekir (onizlemede yok -> bos) */
          if (!ctx || !ctx.mem || !ctx.time) return null;
          return window.fxState(nd, ev, ctx);
        }
        if (nd.f === 'median') {                   /* ortanca: son n ornek, bos olanlar atlanir */
          if (!ctx) return null;
          w = nd.args[1].v | 0;
          cur = ctx.index();
          if (cur + 1 < w) return null;
          win = [];
          for (i = cur - w + 1; i <= cur; i++) {
            v = ctx.seek(i, ev, nd.args[0]);
            if (v != null && isFinite(v)) win.push(v);
          }
          if (!win.length) return null;
          win.sort(function (a, b) { return a - b; });
          r = win.length >> 1;
          return (win.length % 2) ? win[r] : (win[r - 1] + win[r]) / 2;
        }
        if (nd.f === 'ma') {                       /* GECMISE BAKAN: hareketli ortalama */
          /* ma(ifade, N) = ifadenin SON N ornegindeki ortalamasi.
             ctx yoksa (ornegin kart onizlemesi) gecmis de yoktur -> bos. */
          if (!ctx) return null;
          w = nd.args[1].v | 0;                    /* derlemede sabit oldugu dogrulandi */
          cur = ctx.index();
          if (cur + 1 < w) return null;            /* pencere henuz dolmadi */
          sum = 0; cnt = 0;
          for (i = cur - w + 1; i <= cur; i++) {
            v = ctx.seek(i, ev, nd.args[0]);
            if (v != null) { sum += v; cnt++; }
          }
          /* penceredeki BOS ornekler atlanir: tek bir veri boslugu N noktalik
             ortalamayi topyekun silmesin. Hicbiri okunamadiysa sonuc bostur. */
          return cnt ? sum / cnt : null;
        }
        vals = [];
        for (i = 0; i < nd.args.length; i++) {
          v = ev(nd.args[i]);
          if (v == null) return null;
          vals.push(v);
        }
        spec = window.FXFUN[nd.f] || window.fxMatSpec(nd.f);
        if (!spec) return null;                  /* malzeme sonradan silindi */
        r = spec[2](vals);
        return (r == null || !isFinite(r)) ? null : r;
    }
    return null;
  };
  try { return ev(ast); } catch (e) { return null; }
};

/* --- 5b) Durumlu filtreler: lpf / hpf / deriv ---------------------------------------
   Her ornek bir oncekine baglidir. Degerler dugum (AST) basina ctx.mem'de tutulur ve
   en son hesaplanan indeksten itibaren ILERI dogru doldurulur: ornek basina bir kez
   hesap (O(n)); ic ice kullanim (ma(lpf(P1,5),3), lpf(deriv(P1),2) ...) da calisir.
   Zaman araligi dt gercek zaman damgalarindan alinir (saniye):
     lpf:   y += dt/(tau+dt) * (x - y)                 ilk ornekte y = x
     hpf:   y  = tau/(tau+dt) * (y + x - x_onceki)      ilk ornekte y = 0
     deriv: (x - x_onceki) / dt                         ilk ornekte bos
   Bos (veri yok) ornekte cikis bos olur, durum korunur. */
window.fxState = function (nd, ev, ctx) {
  var cur = ctx.index();
  var st = ctx.mem.get(nd);
  if (!st) { st = { upTo: -1, y: [], px: null, pt: null, py: null }; ctx.mem.set(nd, st); }
  if (cur <= st.upTo) return st.y[cur] === undefined ? null : st.y[cur];
  var tau = nd.args[1] ? nd.args[1].v : 0;
  for (var k = st.upTo + 1; k <= cur; k++) {
    var x = ctx.seek(k, ev, nd.args[0]), tk = ctx.time(k), out = null;
    if (x != null && isFinite(x) && tk != null && isFinite(tk)) {
      if (st.pt == null) {
        if (nd.f === 'lpf') { st.py = x; out = x; }
        else if (nd.f === 'hpf') { st.py = 0; out = 0; }
      } else {
        var dt = tk - st.pt;
        if (!(dt > 0)) out = st.py;
        else if (nd.f === 'lpf') { st.py = st.py + dt / (tau + dt) * (x - st.py); out = st.py; }
        else if (nd.f === 'hpf') { st.py = tau / (tau + dt) * (st.py + x - st.px); out = st.py; }
        else { st.py = (x - st.px) / dt; out = st.py; }
      }
      st.px = x; st.pt = tk;
    }
    st.y[k] = (out == null || !isFinite(out)) ? null : out;
  }
  st.upTo = cur;
  return st.y[cur];
};

/* --- 6) Havuz baglantisi ----------------------------------------------------------- */
window.exprOf = function (sid) {
  var s = window.poolFind(sid);
  var e = s && s.expr;
  return (typeof e === 'string' && e.trim()) ? e.trim() : null;
};
window.isCalc = function (sid) { return !!window.exprOf(sid); };
window.isManual = function (sid) {
  var s = window.poolFind(sid);
  return !!(s && (s.manual || (typeof s.expr === 'string' && s.expr.trim())));
};
window.validSid = function (txt) { return window.SIDRE.test(String(txt || '')); };
window.fxNum = function (v) {
  if (v == null || !isFinite(v)) return '-';
  var a = Math.abs(v);
  if (a !== 0 && (a < 0.001 || a >= 1e9)) return v.toExponential(3);
  return String(Math.round(v * 1000) / 1000);
};

/* Bir id'den baslayip hedefe ULASILIYOR mu (dongu tespiti icin) */
window.fxReaches = function (from, target, seen) {
  if (from === target) return true;
  seen = seen || {};
  if (seen[from]) return false;
  seen[from] = 1;
  var ex = window.exprOf(from);
  if (!ex) return false;
  var c = window.fxCompile(ex);
  if (c.err) return false;
  for (var i = 0; i < c.deps.length; i++) {
    if (window.fxReaches(c.deps[i], target, seen)) return true;
  }
  return false;
};
window.fxWouldCycle = function (id, deps) {
  for (var i = 0; i < (deps || []).length; i++) {
    if (window.fxReaches(deps[i], id, {})) return true;
  }
  return false;
};

/* Istenen id listesi icin:  sunucudan CEKILECEK yaprak id'ler + HESAP SIRASI.
   Hesap sensorleri ic ice olabilir; siralama topolojiktir (once bagimliliklar). */
window.fxPlan = function (ids) {
  var leaf = [], order = [], mark = {}, err = null;
  var visit = function (id, stack) {
    if (mark[id] === 2) return;
    if (mark[id] === 1) {
      err = err || ('Dongusel formul: ' + stack.concat(id).join(' -> '));
      mark[id] = 2; return;
    }
    var ex = window.exprOf(id);
    if (!ex) {
      if (leaf.indexOf(id) < 0) leaf.push(id);
      mark[id] = 2; return;
    }
    var c = window.fxCompile(ex);
    if (c.err) { err = err || (id + ': ' + c.err); mark[id] = 2; return; }
    mark[id] = 1;
    c.deps.forEach(function (d) {
      /* pi / e gibi sabitler havuzda bir sensorle golgelenmediyse cekilmez */
      if (Object.prototype.hasOwnProperty.call(window.FXCONST, d) && !window.poolFind(d)) return;
      visit(d, stack.concat(id));
    });
    mark[id] = 2;
    if (order.indexOf(id) < 0) order.push(id);
  };
  (ids || []).forEach(function (id) { visit(id, []); });
  return { fetch: leaf, order: order, err: err };
};

/* /api/data yanitina hesap serilerini EKLER (yerinde) */
window.fxFillSeries = function (j, order) {
  if (!order || !order.length) return;
  var t = (j && j.t) || [], n = t.length;
  j.series = j.series || {};
  order.forEach(function (id) {
    var ex = window.exprOf(id);
    var c = ex ? window.fxCompile(ex) : null;
    var arr = new Array(n), k;
    if (!c || c.err || !c.ast) {
      for (k = 0; k < n; k++) arr[k] = null;
      j.series[id] = arr; return;
    }
    var at = 0;
    var get = function (name) {
      var s = j.series[name];
      if (!s) return undefined;
      var v = s[at];
      return v === undefined ? null : v;
    };
    /* Gecmise bakan fonksiyonlar (ma) icin: degerlendirmeyi gecici olarak daha
       eski bir zaman noktasina tasir, sonra yerine birakir. Boylece ma()'nin
       ilk argumani ISTEDIGI KADAR karmasik olabilir -- ma(P1*2 + T3, 5) gibi. */
    var ctx = {
      index: function () { return at; },
      time: function (i) { return t[i]; },          /* saniye (filtreler icin) */
      mem: new Map(),                                /* lpf/hpf/deriv durumu */
      seek: function (i, ev, node) {
        var save = at;
        at = i;
        try { return ev(node); } finally { at = save; }
      }
    };
    for (at = 0; at < n; at++) arr[at] = window.fxRun(c.ast, get, ctx);
    j.series[id] = arr;
  });
};

/* --- CANLI GECMIS: ma() alarm izleyicisinde de calissin diye ------------------------
   Grafikte gecmis zaten elimizdedir (seri dizisi); canli yolda ise yalnizca SON
   deger gelir. Bu yuzden her yoklamanin sonucunu kucuk bir tamponda saklariz.
   DIKKAT: buradaki pencere YOKLAMA sayisidir (refresh_ms), grafikteki ise GROUP BY
   kovasi sayisidir -- ayni formul iki yerde farkli sure boyunca yumusatir. */
window.FXSNAP     = [];        /* [{ts, v:{sid:deger}}]  en YENI sonda */
window.FXSNAP_MAX = 1200;      /* en fazla kac yoklama saklanir */
window.FXSNAP_TTL = 600000;    /* 10 dk'dan eski goruntuler atilir (duraklatma boslugu) */

window.fxSnapPush = function (values) {
  var now = Date.now(), snap = {}, k;
  for (k in values) {
    if (Object.prototype.hasOwnProperty.call(values, k)) snap[k] = values[k];
  }
  window.FXSNAP.push({ ts: now, v: snap });
  /* Uzun duraklatmalardan sonraki eski ornekler ortalamayi kirletmesin */
  while (window.FXSNAP.length && (now - window.FXSNAP[0].ts) > window.FXSNAP_TTL) {
    window.FXSNAP.shift();
  }
  while (window.FXSNAP.length > window.FXSNAP_MAX) window.FXSNAP.shift();
};

/* /api/last yanitina hesap sensorlerinin SON degerini ekler (yerinde) */
window.fxFillValues = function (values, order) {
  var snaps = window.FXSNAP;
  var cur = snaps.length;                 /* simdiki an = tamponun bir sonrasi */
  var get = function (name) {
    var src = (cur >= snaps.length) ? values : (snaps[cur] && snaps[cur].v);
    if (!src) return undefined;
    return Object.prototype.hasOwnProperty.call(src, name) ? src[name] : undefined;
  };
  var nowSec = Date.now() / 1000;
  var ctx = {
    index: function () { return cur; },
    /* tampondaki yoklamalarin gercek zamani; simdiki an = bu yoklama */
    time: function (i) { return i >= snaps.length ? nowSec : (snaps[i] ? snaps[i].ts / 1000 : null); },
    mem: new Map(),
    seek: function (i, ev, node) {
      var save = cur;
      cur = i;
      try { return ev(node); } finally { cur = save; }
    }
  };
  (order || []).forEach(function (id) {
    var ex = window.exprOf(id);
    var c = ex ? window.fxCompile(ex) : null;
    if (!c || c.err || !c.ast) { values[id] = null; return; }
    values[id] = window.fxRun(c.ast, get, ctx);
  });
  /* Hesap sonuclari da dahil TAM goruntuyu sakla: ic ice ma() boylece calisir */
  window.fxSnapPush(values);
};

/* Formulde gecen ama havuzda KART OLMAYAN adlar: InfluxDB alani sayilir ve dogrudan
   okunur (fxPlan bunlari yaprak olarak ceker). Kart eklemek GEREKMEZ. */
window.fxExternal = function (deps) {
  return (deps || []).filter(function (d) {
    return !window.poolFind(d) && !Object.prototype.hasOwnProperty.call(window.FXCONST, d);
  });
};
/* Havuzda olmayan ve InfluxDB alan adi olarak da gecersiz adlar (ornek: [A B]) */
window.fxBadNames = function (deps) {
  return window.fxExternal(deps).filter(function (d) { return !window.validSid(d); });
};

/* Formul metninde bir degisken adini (oldId) yenisiyle degistirir. Sozcuk
   cozumleyiciyle ayni kurallar: fonksiyon adlarina, sayilara ve baska adlarin
   PARCALARINA dokunulmaz; [KOSELI] yazimi da yakalanir. */
window.fxRename = function (src, oldId, newId, mode) {
  var isCallMode = mode === 'call';
  src = String(src || '');
  var out = '', i = 0, n = src.length, c, st, w, end, j;
  var dig = function (ch) { return ch >= '0' && ch <= '9'; };
  var plain = /^[A-Za-z_][A-Za-z0-9_]*$/.test(newId);
  while (i < n) {
    c = src.charAt(i);
    if (dig(c) || (c === '.' && dig(src.charAt(i + 1)))) {
      st = i;
      while (i < n && dig(src.charAt(i))) i++;
      if (src.charAt(i) === '.') { i++; while (i < n && dig(src.charAt(i))) i++; }
      if (src.charAt(i) === 'e' || src.charAt(i) === 'E') {
        var save = i; i++;
        if (src.charAt(i) === '+' || src.charAt(i) === '-') i++;
        if (dig(src.charAt(i))) { while (i < n && dig(src.charAt(i))) i++; } else { i = save; }
      }
      out += src.slice(st, i);
      continue;
    }
    if (c === '[') {
      end = src.indexOf(']', i + 1);
      if (end < 0) { out += src.slice(i); break; }
      out += (!isCallMode && src.slice(i + 1, end).trim() === oldId) ? ('[' + newId + ']') : src.slice(i, end + 1);
      i = end + 1;
      continue;
    }
    if (/[A-Za-z_]/.test(c)) {
      st = i;
      while (i < n && /[A-Za-z0-9_.]/.test(src.charAt(i))) i++;
      w = src.slice(st, i);
      while (w.length > 1 && w.charAt(w.length - 1) === '.') { w = w.slice(0, -1); i--; }
      j = i;
      while (j < n && /\s/.test(src.charAt(j))) j++;
      var isCall = src.charAt(j) === '(';
      var hit = isCallMode ? (isCall && w.toLowerCase() === String(oldId).toLowerCase()) : (w === oldId && !isCall);
      out += hit ? ((isCallMode || plain) ? newId : '[' + newId + ']') : w;
      continue;
    }
    out += c;
    i++;
  }
  return out;
};

/* Kart altinda gosterilecek durum satiri */
window.fxStatus = function (sid) {
  var ex = window.exprOf(sid);
  if (!ex) return { txt: '', cls: '' };
  var c = window.fxCompile(ex);
  if (c.err) return { txt: '! ' + c.err, cls: 'bad' };
  var bad = window.fxBadNames(c.deps);
  if (bad.length) return { txt: '! gecersiz ad: ' + bad.join(', '), cls: 'bad' };
  if (window.fxWouldCycle(sid, c.deps)) return { txt: '! dongusel formul', cls: 'bad' };
  var v = window.LASTVAL[sid];
  if (v == null || !isFinite(v)) return { txt: sid + ' = (veri bekleniyor)', cls: '' };
  return { txt: sid + ' = ' + window.fxNum(v), cls: 'ok' };
};

/* ======================================================================================
   3d) ALARM / ESIK SISTEMI
   --------------------------------------------------------------------------------------
   * Esikler sensore aittir (grafige degil): webhook sensorlerinde SUNUCUDA saklanir
     ve tum ekranlara yayilir; preset havuzu sensorlerinde yalnizca bu ekranda kalir.
   * Izleme grafiklerden BAGIMSIZDIR: /api/last ile esigi olan her sensor duzenli
     yoklanir, boylece grafikte olmayan veya PAUSE edilmis sensorler de korunur.
   ====================================================================================== */
window.ALARM     = {};    /* sensor_id -> true  (su an ALARM gosteriliyor -- kirmizi) */
window.WARN      = {};    /* sensor_id -> true  (su an yalnizca UYARI -- sari; ALARM'dakiler burada yok) */
window.ALARM_TO  = {};    /* sensor_id -> alarmin en erken susabilecegi an (ms)   */
window.WARN_TO   = {};    /* sensor_id -> uyarinin en erken susabilecegi an (ms)  */
window.LASTVAL   = {};    /* sensor_id -> son okunan deger */
window.MUTED     = false;
window.ACTX      = null;
window.ALTIMER   = null;
window.ALMODE    = '';    /* calan ses: '' | 'alarm' | 'warn' */
window.ALSIG     = '';    /* ekrana uygulanmis alarm kumesi -- gereksiz DOM dokunusunu onler */
window.ALARM_HOLD_MS = 3000;   /* esik asildiginda alarm/uyari EN AZ bu kadar surer */
window.ALARM_VOL     = 0.55;   /* 0..1  (Ayarlar penceresinden degistirilebilir) */

/* Bir sensorun gecerli esikleri (webhook kaydi veya preset kaydi fark etmez).
   min/max = ALARM, wmin/wmax = UYARI (ikinci kademe) */
window.limitsOf = function (sensorId) {
  var s = window.poolFind(sensorId);
  var num = function (v) {
    if (v === null || v === undefined || v === '') return null;
    var f = parseFloat(v);
    return isFinite(f) ? f : null;
  };
  if (!s) return { min: null, max: null, wmin: null, wmax: null };
  return { min: num(s.amin), max: num(s.amax), wmin: num(s.wmin), wmax: num(s.wmax) };
};

window.hasLimits = function (sensorId) {
  var l = window.limitsOf(sensorId);
  return l.min != null || l.max != null || l.wmin != null || l.wmax != null;
};

/* Esik yaz: webhook sensoru -> SUNUCU (tum ekranlar), preset sensoru -> yalnizca bu ekran.
   side: 'min' | 'max' (ALARM)  ya da  'wmin' | 'wmax' (UYARI) */
window.LIMKEY = { min: 'amin', max: 'amax', wmin: 'wmin', wmax: 'wmax' };
window.setLimit = function (sensorId, side, raw) {
  var txt = (raw == null) ? '' : String(raw).trim();
  var val = (txt === '') ? null : parseFloat(txt.replace(',', '.'));
  if (val != null && !isFinite(val)) val = null;
  var key = window.LIMKEY[side];
  if (!key) return;

  if (window.isPresetOnly(sensorId)) {
    window.PPOOL.forEach(function (s) { if (s.sensor_id === sensorId) s[key] = val; });
    window.renderPool();
    window.refreshLimitLines();
    window.evalAlarms();
    return;
  }

  var qs = side + '=' + (val == null ? '' : encodeURIComponent(val));
  fetch('/api/sensors/' + encodeURIComponent(sensorId) + '/limits?' + qs, { method: 'POST' })
    .then(function (r) {
      if (!r.ok) throw new Error('HTTP ' + r.status);
      return r.json();
    })
    .then(function (j) { if (j && j.sensors) window.applyPool(j.sensors); })
    .catch(function (e) { window.showError('Esik kaydedilemedi: ' + e.message); });
};

/* Degerin seviyesi: 2 = ALARM esigi disinda, 1 = UYARI esigi disinda, 0 = normal.
   ALARM onceliklidir: iki esik de asildiysa sonuc 2'dir. */
window.levelOf = function (sensorId, v) {
  if (v == null || !isFinite(v)) return 0;
  var l = window.limitsOf(sensorId);
  if ((l.min != null && v < l.min) || (l.max != null && v > l.max)) return 2;
  if ((l.wmin != null && v < l.wmin) || (l.wmax != null && v > l.wmax)) return 1;
  return 0;
};

/* Geriye uyumluluk: ALARM esiginin disinda mi */
window.isOut = function (sensorId, v) { return window.levelOf(sensorId, v) === 2; };

/* Son degerleri esiklerle karsilastirir.
   TUTMA (latch): esik bir kez asildiginda alarm/uyari EN AZ ALARM_HOLD_MS surer.
   Deger hemen normale donse bile erken sonmez -- anlik sicramalar gozden kacmaz.
   Her sensorun ve her kademenin kendi sayaci vardir; biri sonerken digerini etkilemez. */
window.evalAlarms = function () {
  var now = Date.now(), live = {};

  window.allSensors().forEach(function (s) { live[s.sensor_id] = true; });
  /* havuzdan silinen sensorun alarmi takili kalmasin */
  [window.ALARM_TO, window.WARN_TO].forEach(function (T) {
    Object.keys(T).forEach(function (sid) { if (!live[sid]) delete T[sid]; });
  });

  window.allSensors().forEach(function (s) {
    var sid = s.sensor_id;
    if (!window.hasLimits(sid)) { delete window.ALARM_TO[sid]; delete window.WARN_TO[sid]; return; }
    /* esik disindaysa sayaci HER seferinde tazele -> deger disarida kaldigi
       surece devam eder, normale donunce 3 sn daha surer */
    var lv = window.levelOf(sid, window.LASTVAL[sid]);
    if (lv === 2) window.ALARM_TO[sid] = now + window.ALARM_HOLD_MS;
    else if (lv === 1) window.WARN_TO[sid] = now + window.ALARM_HOLD_MS;
  });

  window.alarmTick();
};

/* Sayaclari suzer ve ekrani gunceller. Veri CEKMEZ; sik ve ucuzdur. */
window.alarmTick = function () {
  var now = Date.now(), active = {}, warn = {}, ids = [], wids = [];

  Object.keys(window.ALARM_TO).forEach(function (sid) {
    if (window.ALARM_TO[sid] > now) { active[sid] = true; ids.push(sid); }
    else delete window.ALARM_TO[sid];            /* tutma suresi doldu */
  });
  Object.keys(window.WARN_TO).forEach(function (sid) {
    if (window.WARN_TO[sid] <= now) { delete window.WARN_TO[sid]; return; }
    if (!active[sid]) { warn[sid] = true; wids.push(sid); }   /* ALARM varsa UYARI gosterilmez */
  });

  window.ALARM = active;
  window.WARN = warn;

  /* Kume degismediyse DOM'a HIC dokunma: boylece hali hazirda yanip sonen
     kartlarin animasyon fazi SIFIRLANMAZ (her sensor kendi ritminde yanar). */
  var sig = ids.sort().join(',') + '|' + wids.sort().join(',');
  if (sig === window.ALSIG) {
    window.syncBeep();
    return;
  }
  window.ALSIG = sig;

  window.applyAlarmClasses();

  var nameOf = function (sid) {
    var s = window.poolFind(sid);
    return (s && (s.name || '').trim()) || sid;
  };
  var bar = document.getElementById('albar');
  var txt = document.getElementById('altxt');
  var t = '';
  if (ids.length) {
    t = ids.length === 1 ? 'ALARM: ' + nameOf(ids[0]) : 'ALARM: ' + ids.length + ' sensor';
    if (wids.length) t += '  |  uyari: ' + wids.length;
  } else if (wids.length) {
    t = wids.length === 1 ? 'UYARI: ' + nameOf(wids[0]) : 'UYARI: ' + wids.length + ' sensor';
  }
  if (bar) bar.className = ids.length ? 'on' : (wids.length ? 'on warn' : '');
  if (txt) txt.textContent = t;
};

/* Havuz kartlari + ilgili grafik cerceveleri.
   classList.toggle zaten var olan sinifi yeniden EKLEMEZ, bu yuzden
   devam eden yanip sonme kesintiye ugramaz. */
window.applyAlarmClasses = function () {
  var cards = document.querySelectorAll('#poolList .scard');
  for (var i = 0; i < cards.length; i++) {
    var sid = cards[i].getAttribute('data-sid');
    cards[i].classList.toggle('alarm', !!window.ALARM[sid]);
    cards[i].classList.toggle('warn', !window.ALARM[sid] && !!window.WARN[sid]);
  }

  window.CHARTS.forEach(function (C) {
    if (!C) return;
    var el = document.getElementById('card' + C.i);
    if (!el) return;
    var hit = C.series.some(function (s) { return !!window.ALARM[s.sensor_id]; });
    var wh = !hit && C.series.some(function (s) { return !!window.WARN[s.sensor_id]; });
    el.classList.toggle('alarm', hit);
    el.classList.toggle('warn', wh);
  });

  window.syncBeep();
};

/* --- SESLI IKAZ ------------------------------------------------------------------- */
window.audioCtx = function () {
  if (window.ACTX) return window.ACTX;
  var AC = window.AudioContext || window.webkitAudioContext;
  if (!AC) return null;
  try { window.ACTX = new AC(); } catch (e) { return null; }
  return window.ACTX;
};

/* Ortak ses zinciri: kaynaklar -> master (ses seviyesi) -> kompresor -> hoparlor.
   Kompresor tepe noktalarini bastirip ortalama yuksekligi artirir: ayni ses
   seviyesinde cok daha DUYULUR olur ve hoparloru patlatmaz. */
window.sndOut = function (ctx, gain) {
  var comp = ctx.createDynamicsCompressor();
  comp.threshold.value = -24; comp.knee.value = 6; comp.ratio.value = 8;
  comp.attack.value = 0.002; comp.release.value = 0.12;
  var master = ctx.createGain();
  master.gain.value = gain;
  master.connect(comp);
  comp.connect(ctx.destination);
  return master;
};

/* ALARM: "korkutucu" -- iki kez hizla YUKSELEN siren (whoop) + sert distorsiyon.
   Testere + kare dalga, tanh ile kirpilir (cizik, aci bir tini); 700->1700 Hz
   suprulme kulagin en hassas bandindan gecer. Saniyede bir tekrar: ses hic
   kesilmeden "uluyormus" gibi algilanir. Tamamen ATONAL -> uyari sesinden
   (melodik zil) ilk duyusta ayirt edilir. */
window.beep = function () {
  if (window.MUTED) return;
  var ctx = window.audioCtx();
  if (!ctx) return;
  if (ctx.state === 'suspended') { try { ctx.resume(); } catch (e) {} }
  try {
    var vol = Math.max(0, Math.min(1, window.ALARM_VOL));
    if (vol <= 0) return;
    var out = window.sndOut(ctx, vol);

    var shaper = ctx.createWaveShaper();
    if (!window.ALCURVE) {
      var n = 1024, c = new Float32Array(n);
      for (var i = 0; i < n; i++) { var x = i / (n - 1) * 2 - 1; c[i] = Math.tanh(4 * x); }
      window.ALCURVE = c;
    }
    shaper.curve = window.ALCURVE;
    shaper.connect(out);

    var t = ctx.currentTime + 0.02;
    [0, 0.46].forEach(function (off) {            /* iki "whoop" */
      var t0 = t + off, dur = 0.42;
      [['sawtooth', 0], ['square', 7]].forEach(function (w) {
        var o = ctx.createOscillator(), g = ctx.createGain();
        o.type = w[0];
        o.frequency.setValueAtTime(700 + w[1], t0);
        o.frequency.exponentialRampToValueAtTime(1700 + w[1], t0 + dur);
        g.gain.setValueAtTime(0.0001, t0);
        g.gain.exponentialRampToValueAtTime(0.6, t0 + 0.01);
        g.gain.setValueAtTime(0.6, t0 + dur - 0.03);
        g.gain.exponentialRampToValueAtTime(0.0001, t0 + dur);
        o.connect(g); g.connect(shaper);
        o.start(t0);
        o.stop(t0 + dur + 0.02);
      });
    });
  } catch (e) {}
};

/* UYARI: yuksek ve net ama KORKUTMAYAN "ding-ding" zil -- iki ayni yuksek nota
   (988 Hz, B5) + bir oktav ust harmonik, ucgen dalga, hizli atak / uzun sonum.
   MELODIK ve aralikli (2.5 sn) -> alarmin kesintisiz atonal sireninden kolayca
   ayrilir. Kompresorle alarm kadar YUKSEK duyulur. */
window.chime = function () {
  if (window.MUTED) return;
  var ctx = window.audioCtx();
  if (!ctx) return;
  if (ctx.state === 'suspended') { try { ctx.resume(); } catch (e) {} }
  try {
    var vol = Math.max(0, Math.min(1, window.ALARM_VOL));
    if (vol <= 0) return;
    var out = window.sndOut(ctx, vol);
    var t = ctx.currentTime + 0.02;
    [0, 0.28].forEach(function (off) {
      var t0 = t + off;
      [[988, 'triangle', 0.9, 0.9], [1976, 'sine', 0.3, 0.5]].forEach(function (h) {
        var o = ctx.createOscillator(), g = ctx.createGain();
        o.type = h[1];
        o.frequency.value = h[0];
        g.gain.setValueAtTime(0.0001, t0);
        g.gain.exponentialRampToValueAtTime(h[2], t0 + 0.008);
        g.gain.exponentialRampToValueAtTime(0.0001, t0 + h[3]);
        o.connect(g); g.connect(out);
        o.start(t0);
        o.stop(t0 + h[3] + 0.02);
      });
    });
  } catch (e) {}
};

/* Calan sesi duruma esle: ALARM varsa siren (her 1 sn), yalnizca UYARI varsa zil (2.5 sn) */
window.syncBeep = function () {
  var any = false, anyW = false, k;
  for (k in window.ALARM) { if (window.ALARM[k]) { any = true; break; } }
  for (k in window.WARN) { if (window.WARN[k]) { anyW = true; break; } }
  if (any) window.startBeep('alarm');
  else if (anyW) window.startBeep('warn');
  else window.stopBeep();
};

window.startBeep = function (mode) {
  mode = mode || 'alarm';
  if (window.ALTIMER && window.ALMODE === mode) return;
  window.stopBeep();
  window.ALMODE = mode;
  var fn = mode === 'warn' ? window.chime : window.beep;
  fn();
  window.ALTIMER = setInterval(fn, mode === 'warn' ? 2500 : 1000);   /* israrli tekrar */
};

window.stopBeep = function () {
  if (!window.ALTIMER) return;
  clearInterval(window.ALTIMER);
  window.ALTIMER = null;
  window.ALMODE = '';
};

window.toggleMute = function () {
  window.MUTED = !window.MUTED;
  try { localStorage.setItem('tbm_muted', window.MUTED ? '1' : '0'); } catch (e) {}
  window.syncMuteBtn();
};

window.syncMuteBtn = function () {
  var b = document.getElementById('muteBtn');
  if (!b) return;
  b.className = 'btn sm mute' + (window.MUTED ? ' on' : '');
  b.innerHTML = window.MUTED ? '&#128263;' : '&#128266;';
  b.title = window.MUTED ? 'Sesli ikaz KAPALI -- acmak icin tiklayin'
                         : 'Sesli ikaz ACIK -- susturmak icin tiklayin';
};

/* --- IZLEYICI: esigi olan TUM sensorlerin son degeri (grafikten bagimsiz) ----------- */
window.alarmWatch = function () {
  /* Esigi olanlar + TUM hesap kartlari (hesap kartinin kendi okumasi yoktur,
     kartin altindaki canli sonuc satiri bu yoklamadan beslenir). */
  var ids = window.allSensors().filter(function (s) {
    return window.hasLimits(s.sensor_id) || window.isCalc(s.sensor_id);
  }).map(function (s) { return s.sensor_id; });
  if (!ids.length) { window.evalAlarms(); return; }

  var plan = window.fxPlan(ids);
  var done = function (values) {
    window.fxFillValues(values, plan.order);        /* hesap sensorlerini uret */
    Object.keys(values).forEach(function (k) { window.LASTVAL[k] = values[k]; });
    window.evalAlarms();
    window.syncLimitInputs();                       /* fx sonuc satirlarini tazele */
  };

  if (!plan.fetch.length) { done({}); return; }

  fetch('/api/last?sensors=' + encodeURIComponent(plan.fetch.join(',')))
    .then(function (r) { return r.json(); })
    .then(function (j) { done((j && j.values) || {}); })
    .catch(function () { /* izleyici sessizdir: DB hatasi zaten durum cubugunda */ });
};

/* Esik cizgileri degistiginde tum grafikleri yeniden ciz */
window.refreshLimitLines = function () {
  window.CHARTS.forEach(function (C) {
    if (C && C.u && typeof C.u.redraw === 'function') { try { C.u.redraw(); } catch (e) {} }
  });
};

/* Grafige yatay esik cizgileri (seri rengiyle, kesikli) */
window.drawLimits = function (C, u) {
  if (!u || !u.ctx || !u.bbox) return;
  var lines = [];
  C.series.forEach(function (s) {
    var l = window.limitsOf(s.sensor_id);
    /* ALARM esigi kirmizi uzun kesikli, UYARI esigi sari kisa kesikli */
    if (l.min != null) lines.push({ v: l.min, k: s.axis, c: '#ff5c6c', w: 0 });
    if (l.max != null) lines.push({ v: l.max, k: s.axis, c: '#ff5c6c', w: 0 });
    if (l.wmin != null) lines.push({ v: l.wmin, k: s.axis, c: '#ffb454', w: 1 });
    if (l.wmax != null) lines.push({ v: l.wmax, k: s.axis, c: '#ffb454', w: 1 });
  });
  if (!lines.length) return;

  var ctx = u.ctx, bb = u.bbox, d = window.devicePixelRatio || 1;
  ctx.save();
  try {
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.beginPath();
    ctx.rect(bb.left, bb.top, bb.width, bb.height);
    ctx.clip();
    ctx.lineWidth = Math.max(1, Math.round(1.3 * d));
    ctx.setLineDash([Math.round(8 * d), Math.round(5 * d)]);
    ctx.globalAlpha = 0.9;
    lines.forEach(function (L) {
      var y = u.valToPos(L.v, L.k, true);
      if (y == null || !isFinite(y)) return;
      if (y < bb.top - 1 || y > bb.top + bb.height + 1) return;
      ctx.strokeStyle = L.c;
      ctx.setLineDash(L.w ? [Math.round(3 * d), Math.round(4 * d)] : [Math.round(8 * d), Math.round(5 * d)]);
      ctx.beginPath();
      ctx.moveTo(bb.left, y);
      ctx.lineTo(bb.left + bb.width, y);
      ctx.stroke();
    });
  } catch (e) {}
  ctx.setLineDash([]);
  ctx.globalAlpha = 1;
  ctx.restore();
};

/* ======================================================================================
   3e) EGIM / EGILIM ARACI  (grafik basina bir tane)
   --------------------------------------------------------------------------------------
   "Egim" dugmesi -> secim modu: grafikte 2-4 VERI NOKTASINA tiklanir (imlec en yakin
   noktaya yapisir; ilk nokta seriyi kilitler, digerleri ayni seriden secilir).
     2 nokta : dogru + EGIM degeri (birim/dk, birim/s)
     3-4 nokta: noktalarin hepsinden gecen egri
   Cizgi gecmise soluk, ileriye (TAHMIN) belirgin cizilir; X ekseni ileriye uzatilir.
   Ayni noktaya tekrar tiklamak onu kaldirir; rozetteki X ya da Esc ile temizlenir.
   Hafif: yalnizca secim varken ~genislik/3 noktada hesap yapilir, veri cekmez.
   ====================================================================================== */
window.FIT_MAX = 4;
window.FIT_SNAP = 28;          /* px: tiklamanin veri noktasina yapisma yaricapi */
window.FIT_FUTURE = 0.25;      /* X ekseni gorunen genisligin %25'i kadar ileri uzatilir */

/* Fare olayini tuval pikseline cevir (MiniPlot ve gercek uPlot'ta ayni sonuc) */
window.fitEvPos = function (u, ev) {
  var cv = u.ctx && u.ctx.canvas;
  if (!cv) return null;
  var r = cv.getBoundingClientRect(), d = window.devicePixelRatio || 1;
  return { x: (ev.clientX - r.left) * d, y: (ev.clientY - r.top) * d, d: d };
};

/* Tiklanan yere en yakin VERI NOKTASI (yalnizca onlySid serisinden, verilirse) */
window.fitNearest = function (C, ev, onlySid) {
  var u = C.u;
  if (!u || !u.bbox || !u.data || !u.data[0] || !u.data[0].length) return null;
  var p = window.fitEvPos(u, ev);
  if (!p) return null;
  var bb = u.bbox;
  if (p.x < bb.left || p.x > bb.left + bb.width || p.y < bb.top || p.y > bb.top + bb.height) return null;
  var xs = u.data[0], n = xs.length, R = window.FIT_SNAP * p.d;
  var toT = function (cx) { return u.posToVal((cx - bb.left) / p.d, 'x'); };
  var lower = function (t) {
    var lo = 0, hi = n;
    while (lo < hi) { var m = (lo + hi) >> 1; if (xs[m] < t) lo = m + 1; else hi = m; }
    return lo;
  };
  var i0 = Math.max(0, lower(toT(p.x - R)) - 1), i1 = Math.min(n - 1, lower(toT(p.x + R)) + 1);
  var step = Math.max(1, Math.ceil((i1 - i0) / 400));           /* cok yogun veride sinirla */
  var best = null, bestD = R;
  C.series.forEach(function (s, k) {
    if (onlySid && s.sensor_id !== onlySid) return;
    var ys = u.data[k + 1];
    if (!ys) return;
    for (var i = i0; i <= i1; i += step) {
      var v = ys[i];
      if (v == null || !isFinite(v)) continue;
      var X = u.valToPos(xs[i], 'x', true), Y = u.valToPos(v, s.axis, true);
      var dd = Math.sqrt((X - p.x) * (X - p.x) + (Y - p.y) * (Y - p.y));
      if (dd < bestD) { bestD = dd; best = { sid: s.sensor_id, axis: s.axis, t: xs[i], v: v }; }
    }
  });
  return best;
};

/* Noktalardan model: 2 nokta dogru, 3-4 nokta hepsinden gecen polinom (Lagrange).
   Zaman normalize edilir (sayisal kararlilik). */
window.fitModel = function (pts) {
  var n = pts.length;
  if (n < 2) return null;
  var t0 = pts[0].t, sp = (pts[n - 1].t - t0) || 1;
  var xs = pts.map(function (q) { return (q.t - t0) / sp; }), ys = pts.map(function (q) { return q.v; });
  var f = function (t) {
    var x = (t - t0) / sp, sum = 0;
    for (var i = 0; i < n; i++) {
      var L = 1;
      for (var j = 0; j < n; j++) if (j !== i) L *= (x - xs[j]) / (xs[i] - xs[j]);
      sum += ys[i] * L;
    }
    return sum;
  };
  return { f: f, slope: n === 2 ? (ys[1] - ys[0]) / (pts[1].t - pts[0].t) : null,
           tmin: pts[0].t, tmax: pts[n - 1].t };
};

window.fitSeries = function (C) {
  if (!C.fit) return null;
  for (var i = 0; i < C.series.length; i++) if (C.series[i].sensor_id === C.fit.sid) return C.series[i];
  return null;
};

/* Gorunen X araligi verinin sonuna dayaliysa, TAHMIN icin ileriye uzat */
window.extendForFit = function (C) {
  var u = C.u;
  if (!u || !C.fit || C.fit.pts.length < 2 || !u.data[0] || !u.data[0].length) return;
  var xs = u.data[0], end = xs[xs.length - 1], sc = u.scales.x;
  if (sc.min == null || sc.max == null || sc.max < end - 1e-6) return;     /* kullanici gecmise zoom yapmis */
  var want = end + (end - sc.min) * window.FIT_FUTURE;
  if (sc.max >= want - 1e-6) return;
  window.SUPPRESS++;
  try { u.setScale('x', { min: sc.min, max: want }); C.fitExt = true; } catch (e) {}
  window.SUPPRESS--;
};

window.unextendFit = function (C) {
  var u = C.u;
  if (!u || !C.fitExt) return;
  C.fitExt = false;
  if (C.live || !u.data[0] || !u.data[0].length) return;    /* canlida bir sonraki yenileme duzeltir */
  var end = u.data[0][u.data[0].length - 1];
  if (u.scales.x.max > end) {
    window.SUPPRESS++;
    try { u.setScale('x', { min: u.scales.x.min, max: end }); } catch (e) {}
    window.SUPPRESS--;
  }
};

window.fmtDur = function (sec) {
  sec = Math.abs(sec);
  if (sec < 90) return Math.round(sec) + ' sn';
  if (sec < 5400) return (Math.round(sec / 6) / 10) + ' dk';
  return (Math.round(sec / 360) / 10) + ' sa';
};

/* Grafigin sol ustundeki kucuk bilgi rozeti (sonuc + temizle dugmesi) */
window.renderFitBadge = function (C) {
  var host = document.getElementById('plot' + C.i);
  if (!host) return;
  var el = host.querySelector('.fitbadge');
  var has = C.fit && C.fit.pts.length;
  if (!C.fitMode && !has) { if (el) el.style.display = 'none'; return; }
  if (!el) {
    el = document.createElement('div');
    el.className = 'fitbadge';
    host.appendChild(el);
  }
  el.style.display = '';
  var s = window.fitSeries(C), unit = s && s.unit ? ' ' + s.unit : '';
  var nm = s ? ((s.name || '').trim() || s.sensor_id) : '';
  var txt;
  var n = has ? C.fit.pts.length : 0;
  if (n === 0) txt = 'Egim: grafikte 2-4 veri noktasina tiklayin';
  else if (n === 1) txt = nm + ': 1 nokta - en az 1 nokta daha secin';
  else {
    var m = window.fitModel(C.fit.pts);
    if (n === 2) {
      txt = nm + '  egim <b>' + (m.slope >= 0 ? '+' : '') + window.fmtNum(m.slope * 60) + unit + '/dk</b>' +
            ' <span class="k">(' + window.fmtNum(m.slope) + unit + '/s)</span>';
    } else {
      txt = nm + '  egri: ' + n + ' nokta';
    }
    var tR = C.u && C.u.scales.x.max;
    if (tR != null && tR > m.tmax + 1e-6) {
      txt += '  <span class="k">tahmin +' + window.fmtDur(tR - m.tmax) + ':</span> <b>' +
             window.fmtNum(m.f(tR)) + unit + '</b>';
    }
  }
  if (C.fitMode && n < window.FIT_MAX && n >= 2) txt += '  <span class="k">(+nokta eklenebilir)</span>';
  if (C.fitMsg) txt += '  <span class="warn">' + C.fitMsg + '</span>';
  el.innerHTML = '<span class="ft">' + txt + '</span>' +
    '<button class="xbtn" title="Egimi / egriyi kaldir">&#10005;</button>';
  el.querySelector('.xbtn').onclick = function (ev) { ev.stopPropagation(); window.fitClear(C.i); };
};

window.fitSyncBtn = function (C) {
  var b = document.getElementById('fit' + C.i);
  if (b) b.classList.toggle('on', !!C.fitMode);
  var host = document.getElementById('plot' + C.i);
  if (host) host.classList.toggle('picking', !!C.fitMode);
};

window.fitSetMode = function (C, on) {
  C.fitMode = !!on;
  C.fitHover = null;
  C.fitMsg = '';
  window.fitSyncBtn(C);
  window.renderFitBadge(C);
  if (C.u) C.u.redraw();
};

window.fitToggle = function (i) {
  var C = window.CHARTS[i];
  if (C) window.fitSetMode(C, !C.fitMode);
};

window.fitClear = function (i) {
  var C = window.CHARTS[i];
  if (!C) return;
  C.fit = null;
  C.fitHover = null;
  C.fitMsg = '';
  window.unextendFit(C);
  window.fitSetMode(C, false);
};

window.fitClick = function (C, ev) {
  var lock = C.fit && C.fit.pts.length ? C.fit.sid : null;
  var c = window.fitNearest(C, ev, lock);
  C.fitMsg = '';
  if (!c) {
    C.fitMsg = lock ? 'ayni seriden bir noktaya tiklayin' : 'yakinda veri noktasi yok';
    window.renderFitBadge(C);
    return;
  }
  if (!C.fit) C.fit = { sid: c.sid, pts: [] };
  var pts = C.fit.pts;
  for (var i = 0; i < pts.length; i++) {
    if (pts[i].t === c.t) {                         /* ayni noktaya tekrar tik -> kaldir */
      pts.splice(i, 1);
      if (!pts.length) { C.fit = null; window.unextendFit(C); }
      window.renderFitBadge(C);
      if (C.u) C.u.redraw();
      return;
    }
  }
  if (pts.length >= window.FIT_MAX) {
    C.fitMsg = 'en fazla 4 nokta (bir noktaya tiklayip kaldirin ya da X)';
    window.renderFitBadge(C);
    return;
  }
  pts.push({ t: c.t, v: c.v });
  pts.sort(function (a, b) { return a.t - b.t; });
  window.extendForFit(C);
  window.renderFitBadge(C);
  if (C.u) C.u.redraw();
};

/* Grafik kutusuna bir kez baglanir (host kalicidir; grafik yeniden kurulsa da). Secim
   modunda tiklama zoom/cift-tik sifirlama yerine nokta secer; mod kapaliyken hicbir
   olaya dokunmaz. */
window.bindFit = function (C) {
  var host = document.getElementById('plot' + C.i);
  if (!host || host._fitBound) return;
  host._fitBound = true;
  var onBadge = function (ev) { return ev.target && ev.target.closest && ev.target.closest('.fitbadge'); };
  host.addEventListener('mousedown', function (ev) {
    if (!C.fitMode || ev.button !== 0 || onBadge(ev)) return;
    ev.stopPropagation(); ev.preventDefault();           /* surukle-zoom baslamasin */
  }, true);
  host.addEventListener('dblclick', function (ev) {
    if (!C.fitMode || onBadge(ev)) return;
    ev.stopPropagation(); ev.preventDefault();
  }, true);
  host.addEventListener('click', function (ev) {
    if (!C.fitMode || onBadge(ev)) return;
    ev.stopPropagation();
    window.fitClick(C, ev);
  }, true);
  host.addEventListener('mousemove', function (ev) {
    if (!C.fitMode || !C.u) return;
    C.fitHover = window.fitNearest(C, ev, C.fit && C.fit.pts.length ? C.fit.sid : null);
  }, true);
  host.addEventListener('mouseleave', function () {
    if (C.fitHover) { C.fitHover = null; if (C.u) C.u.redraw(); }
  });
};

/* Cizim kancasi: egri + noktalar + gecici (hover) halka */
window.drawFit = function (C, u) {
  if (!u || !u.ctx || !u.bbox) return;
  if (C.fit && !window.fitSeries(C)) { C.fit = null; C.fitExt = false; window.renderFitBadge(C); }
  if (!C.fit && !(C.fitMode && C.fitHover)) return;
  var ctx = u.ctx, bb = u.bbox, d = window.devicePixelRatio || 1;
  var s = window.fitSeries(C), axis = s ? s.axis : 'y1', col = s ? window.colorFor(s.sensor_id) : '#fff';
  ctx.save();
  try {
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.beginPath(); ctx.rect(bb.left, bb.top, bb.width, bb.height); ctx.clip();
    var pts = C.fit ? C.fit.pts : [];
    var m = window.fitModel(pts);
    if (m) {
      var xA = u.valToPos(m.tmin, 'x', true), xB = u.valToPos(m.tmax, 'x', true);
      /* TAHMIN bolgesi: son noktanin sagi, cok hafif zemin + etiket */
      if (xB < bb.left + bb.width) {
        var fx = Math.max(bb.left, xB);
        ctx.fillStyle = 'rgba(78,161,255,0.06)';
        ctx.fillRect(fx, bb.top, bb.left + bb.width - fx, bb.height);
        ctx.fillStyle = 'rgba(138,147,166,0.85)';
        ctx.font = Math.round(10 * d) + 'px Consolas, monospace';
        ctx.fillText('TAHMIN', fx + 5 * d, bb.top + bb.height - 6 * d);   /* altta: rozetle cakismasin */
      }
      /* egri: ~3 px aralikla ornekle; ekranin cok disina tasan parcayi kes */
      var step = 3 * d, yLo = bb.top - bb.height, yHi = bb.top + 2 * bb.height;
      var seg = function (from, to, dash, width, alpha) {
        if (to <= from) return;
        ctx.setLineDash(dash.map(function (v) { return v * d; }));
        ctx.lineWidth = width * d;
        ctx.globalAlpha = alpha;
        ctx.strokeStyle = '#e8eef9';
        ctx.beginPath();
        var pen = false;
        for (var px = from; px <= to + 0.5; px += step) {
          var cx = Math.min(px, to);
          var y = m.f(u.posToVal((cx - bb.left) / d, 'x'));
          var py = u.valToPos(y, axis, true);
          if (!isFinite(py) || py < yLo || py > yHi) { pen = false; continue; }
          if (pen) ctx.lineTo(cx, py); else { ctx.moveTo(cx, py); pen = true; }
        }
        ctx.stroke();
      };
      var L = bb.left, Rr = bb.left + bb.width;
      seg(L, Math.min(xA, Rr), [3, 4], 1.2, 0.35);                          /* gecmis: soluk */
      seg(Math.max(xA, L), Math.min(xB, Rr), [], 2, 0.9);                   /* secilen aralik */
      seg(Math.max(xB, L), Rr, [7, 4], 2, 0.95);                            /* TAHMIN: belirgin */
      ctx.globalAlpha = 1;
      ctx.setLineDash([]);
    }
    /* secilen noktalar: numarali halkalar */
    pts.forEach(function (q, k) {
      var X = u.valToPos(q.t, 'x', true), Y = u.valToPos(q.v, axis, true);
      ctx.beginPath(); ctx.arc(X, Y, 5 * d, 0, Math.PI * 2);
      ctx.fillStyle = '#0d1017'; ctx.fill();
      ctx.lineWidth = 2 * d; ctx.strokeStyle = col; ctx.stroke();
      ctx.fillStyle = '#e8eef9';
      ctx.font = 'bold ' + Math.round(10 * d) + 'px Consolas, monospace';
      ctx.fillText(String(k + 1), X + 7 * d, Y - 6 * d);
    });
    /* secim modunda imlecin yapisacagi nokta */
    var h = C.fitMode && C.fitHover;
    if (h) {
      var hs = null;
      C.series.forEach(function (x) { if (x.sensor_id === h.sid) hs = x; });
      var HX = u.valToPos(h.t, 'x', true), HY = u.valToPos(h.v, hs ? hs.axis : axis, true);
      ctx.beginPath(); ctx.arc(HX, HY, 7 * d, 0, Math.PI * 2);
      ctx.setLineDash([2 * d, 2 * d]);
      ctx.lineWidth = 1.5 * d; ctx.strokeStyle = '#e8eef9'; ctx.stroke();
      ctx.setLineDash([]);
    }
  } catch (e) {}
  ctx.globalAlpha = 1;
  ctx.restore();
};

/* ======================================================================================
   3d) CSV / PNG DISA AKTARIM  (her grafik icin ayri)
   ====================================================================================== */
window.downloadBlob = function (blob, filename) {
  var url = URL.createObjectURL(blob);
  var a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  setTimeout(function () {
    try { document.body.removeChild(a); } catch (e) {}
    URL.revokeObjectURL(url);
  }, 0);
};

window.stampName = function (chartIdx, ext) {
  var d = new Date();
  return 'grafik' + (chartIdx + 1) + '_' +
    d.getFullYear() + window.pad(d.getMonth() + 1, 2) + window.pad(d.getDate(), 2) + '_' +
    window.pad(d.getHours(), 2) + window.pad(d.getMinutes(), 2) + window.pad(d.getSeconds(), 2) +
    '.' + ext;
};

/* Ekranda GORUNEN X araligindaki noktalari CSV'ye yazar.
   Ayrac ';' ve ondalik ',' -- Turkce Excel dogrudan acar. */
window.exportCsv = function (chartIdx) {
  var C = window.CHARTS[chartIdx];
  if (!C || !C.u || !C.series.length) { window.showError('Bu grafikte seri yok.'); return; }
  var u = C.u, xs = u.data[0] || [];
  if (!xs.length) { window.showError('Indirilecek veri yok.'); return; }

  var xmin = u.scales.x.min, xmax = u.scales.x.max;
  /* Baslik: "Arayuz Adi (INFLUXDB_ADI) [Birim]" -- InfluxDB alan adi
     her zaman parantez icinde yer alir, boylece sutun hangi olcume ait
     oldugu sonradan da kesin olarak anlasilir. */
  var head = ['Zaman', 'Epoch'];
  C.series.forEach(function (s) {
    var nm = (s.name || '').trim();
    var ex = window.exprOf(s.sensor_id);
    var col = nm ? nm + ' (' + s.sensor_id + ')' : s.sensor_id;
    if (ex) col += ' {=' + ex + '}';      /* hesap sutununda formul de yazili kalsin */
    head.push(col + (s.unit ? ' [' + s.unit + ']' : ''));
  });

  var rows = [head.join(';')], n = 0;
  for (var i = 0; i < xs.length; i++) {
    if (xmin != null && xmax != null && (xs[i] < xmin || xs[i] > xmax)) continue;
    var cells = [window.fmtDateTimeMs(xs[i]), String(xs[i]).replace('.', ',')];
    for (var k = 0; k < C.series.length; k++) {
      var arr = u.data[k + 1] || [];
      var v = arr[i];
      cells.push((v == null || !isFinite(v)) ? '' : String(v).replace('.', ','));
    }
    rows.push(cells.join(';'));
    n++;
  }
  if (!n) { window.showError('Gorunen aralikta veri yok.'); return; }

  /* BOM: Excel'in UTF-8'i dogru okumasi icin */
  var blob = new Blob(['﻿' + rows.join('\r\n') + '\r\n'],
                      { type: 'text/csv;charset=utf-8;' });
  window.downloadBlob(blob, window.stampName(chartIdx, 'csv'));
};

/* Grafik KARTININ TAMAMINI (baslik, seri etiketleri, zaman/GROUP BY ayarlari,
   imlec satiri ve cizim alani) bir goruntuye cevirir.
   Yontem: kartin kopyasi bir SVG <foreignObject> icine gomulur; sayfanin kendi
   CSS'i de icine alinir, boylece DIS BAGIMLILIK GEREKMEZ. Canvas serilestirilemedigi
   icin once PNG'ye, form ogeleri de serilestirmede bos ciktigi icin metin
   kutucuklarina cevrilir. */
window.cardToImage = function (card, done) {
  var rect = card.getBoundingClientRect();
  var W = Math.max(1, Math.round(rect.width));
  var H = Math.max(1, Math.round(rect.height));

  var clone = card.cloneNode(true);
  clone.classList.remove('alarm', 'dragover', 'full');
  clone.setAttribute('style', 'width:' + W + 'px;height:' + H + 'px;margin:0;display:flex;' +
                              'flex-direction:column;overflow:hidden');

  var i, j;

  /* 1) <canvas> -> <img>  (canvas icerigi XML'e serilestirilemez) */
  var sc = card.querySelectorAll('canvas'), dc = clone.querySelectorAll('canvas');
  for (i = 0; i < dc.length && i < sc.length; i++) {
    var cr = sc[i].getBoundingClientRect();
    var cw = Math.round(cr.width), ch = Math.round(cr.height);
    var img = document.createElement('img');
    img.setAttribute('width', cw);
    img.setAttribute('height', ch);
    img.setAttribute('style', 'display:block;width:' + cw + 'px;height:' + ch + 'px');
    try { img.setAttribute('src', sc[i].toDataURL('image/png')); } catch (e) {}
    dc[i].parentNode.replaceChild(img, dc[i]);
  }

  /* 2) <select> -> secili metni gosteren kutucuk */
  var ss = card.querySelectorAll('select'), ds = clone.querySelectorAll('select');
  for (i = 0; i < ds.length && i < ss.length; i++) {
    var sp = document.createElement('span');
    sp.className = 'pv pv-sel';
    sp.textContent = (ss[i].options[ss[i].selectedIndex] || {}).text || '';
    ds[i].parentNode.replaceChild(sp, ds[i]);
  }

  /* 3) <input> -> degerini gosteren kutucuk (renk kutusu ise renk orneği) */
  var si = card.querySelectorAll('input'), di = clone.querySelectorAll('input');
  for (i = 0; i < di.length && i < si.length; i++) {
    var box = document.createElement('span');
    if (si[i].type === 'color') {
      box.className = 'pv pv-col';
      box.setAttribute('style', 'background:' + si[i].value);
    } else {
      box.className = 'pv' + (si[i].classList.contains('man') ? ' man' : '') +
                             (si[i].classList.contains('set') ? ' set' : '');
      box.textContent = si[i].value || si[i].placeholder || '';
      if (!si[i].value) box.className += ' pv-dim';
    }
    di[i].parentNode.replaceChild(box, di[i]);
  }

  /* 4) Cizim alani esnek yerine SABIT yukseklik (flex kopyada birebir oturmayabilir) */
  var sp2 = card.querySelector('.plot'), dp = clone.querySelector('.plot');
  if (sp2 && dp) {
    dp.setAttribute('style', 'flex:none;height:' + Math.round(sp2.getBoundingClientRect().height) +
                             'px;position:relative;overflow:hidden');
  }

  /* 5) Sayfanin kendi CSS'i ile birlikte SVG'ye goem */
  var css = '';
  var styles = document.getElementsByTagName('style');
  for (j = 0; j < styles.length; j++) css += styles[j].textContent + '\n';

  var SVGNS = 'http://www.w3.org/2000/svg';
  var XHTML = 'http://www.w3.org/1999/xhtml';

  var svg = document.createElementNS(SVGNS, 'svg');
  svg.setAttribute('xmlns', SVGNS);
  svg.setAttribute('width', W);
  svg.setAttribute('height', H);
  svg.setAttribute('viewBox', '0 0 ' + W + ' ' + H);

  var fo = document.createElementNS(SVGNS, 'foreignObject');
  fo.setAttribute('x', '0'); fo.setAttribute('y', '0');
  fo.setAttribute('width', W); fo.setAttribute('height', H);

  /* CSS degiskenleri :root (yani <html>) uzerinde tanimli; kopyanin koku artik
     <html> olmadigi icin var(--...) cozulmez. Gercek degerleri okuyup sarmalayiciya
     satir ici yaziyoruz -- boylece tum renkler birebir korunur. */
  var rootStyle = getComputedStyle(document.documentElement);
  var vars = {}, mv;
  var re = /--[A-Za-z0-9-]+/g;
  while ((mv = re.exec(css)) !== null) {
    if (!vars[mv[0]]) vars[mv[0]] = (rootStyle.getPropertyValue(mv[0]) || '').trim();
  }
  var varCss = Object.keys(vars).filter(function (k) { return vars[k]; })
    .map(function (k) { return k + ':' + vars[k]; }).join(';');

  var wrap = document.createElementNS(XHTML, 'div');
  wrap.setAttribute('style', varCss + ';width:' + W + 'px;height:' + H + 'px;' +
    'background:' + (vars['--bg'] || '#0d1017') + ';color:' + (vars['--txt'] || '#dfe4ee') + ';' +
    'font:13px/1.35 "Segoe UI",Roboto,Arial,sans-serif');
  var st = document.createElementNS(XHTML, 'style');
  st.textContent = css;
  wrap.appendChild(st);
  wrap.appendChild(clone);
  fo.appendChild(wrap);
  svg.appendChild(fo);

  var xml;
  try { xml = new XMLSerializer().serializeToString(svg); }
  catch (e) { done(null, W, H); return; }

  var im = new Image();
  im.onload = function () { done(im, W, H); };
  im.onerror = function () { done(null, W, H); };
  im.src = 'data:image/svg+xml;charset=utf-8,' + encodeURIComponent(xml);
};

window.exportPng = function (chartIdx) {
  var C = window.CHARTS[chartIdx];
  if (!C || !C.u) { window.showError('Grafik hazir degil.'); return; }
  var card = document.getElementById('card' + chartIdx);
  if (!card) { window.showError('Grafik penceresi bulunamadi.'); return; }

  /* alt bilgi seridi: disa aktarma ani + gorunen zaman penceresi */
  var u = C.u;
  var ts = function (sec) {                     /* milisaniyesiz zaman damgasi */
    if (sec == null || !isFinite(sec)) return '--';
    var d = new Date(sec * 1000);
    return window.pad(d.getDate(), 2) + '.' + window.pad(d.getMonth() + 1, 2) + ' ' +
           window.pad(d.getHours(), 2) + ':' + window.pad(d.getMinutes(), 2) + ':' +
           window.pad(d.getSeconds(), 2);
  };
  var win = '';
  if (u.scales && u.scales.x && u.scales.x.min != null) {
    win = '  |  ' + ts(u.scales.x.min) + '  ->  ' + ts(u.scales.x.max);
  }
  var d0 = new Date();
  var foot = 'CH' + (chartIdx + 1) + '  |  ' + window.pad(d0.getDate(), 2) + '.' +
             window.pad(d0.getMonth() + 1, 2) + '.' + d0.getFullYear() + ' ' +
             window.pad(d0.getHours(), 2) + ':' + window.pad(d0.getMinutes(), 2) + ':' +
             window.pad(d0.getSeconds(), 2) +
             '  |  GROUP BY ' + (C.interval || '?') + win;

  var fname = window.stampName(chartIdx, 'png');
  var save = function (cv) {
    if (cv.toBlob) {
      cv.toBlob(function (b) {
        if (b) window.downloadBlob(b, fname);
        else window.showError('PNG olusturulamadi.');
      }, 'image/png');
    } else {
      var a = document.createElement('a');
      a.href = cv.toDataURL('image/png');
      a.download = fname;
      a.click();
    }
  };

  window.cardToImage(card, function (im, W, H) {
    var dpr = window.devicePixelRatio || 1;
    var FOOT = 20;

    if (!im) {
      /* SVG rasterlestirmesi engellendiyse en azindan cizim alanini ver */
      var src = u.canvas || (u.ctx && u.ctx.canvas);
      if (!src) { window.showError('PNG olusturulamadi.'); return; }
      var fb = document.createElement('canvas');
      fb.width = src.width; fb.height = src.height;
      var fc = fb.getContext('2d');
      fc.fillStyle = '#0d1017';
      fc.fillRect(0, 0, fb.width, fb.height);
      fc.drawImage(src, 0, 0);
      save(fb);
      return;
    }

    var out = document.createElement('canvas');
    out.width = Math.round(W * dpr);
    out.height = Math.round((H + FOOT) * dpr);
    var c = out.getContext('2d');
    c.setTransform(dpr, 0, 0, dpr, 0, 0);
    c.fillStyle = '#0d1017';
    c.fillRect(0, 0, W, H + FOOT);
    c.drawImage(im, 0, 0, W, H);

    c.fillStyle = '#131824';
    c.fillRect(0, H, W, FOOT);
    c.fillStyle = '#8a93a6';
    c.font = '11px Consolas, "Courier New", monospace';
    c.textBaseline = 'middle';
    c.textAlign = 'left';
    c.fillText(foot, 8, H + FOOT / 2 + 1);
    save(out);
  });
};

/* ======================================================================================
   4) WEBSOCKET  --  SIFIR F5 SENKRONIZASYON
   ====================================================================================== */
window.connectWS = function () {
  var proto = (location.protocol === 'https:') ? 'wss://' : 'ws://';
  var ws;
  try { ws = new WebSocket(proto + location.host + '/ws'); }
  catch (e) { window.showError('WebSocket acilamadi: ' + e.message); return; }
  window.WS = ws;
  ws.onmessage = function (ev) {
    var msg;
    try { msg = JSON.parse(ev.data); } catch (e) { return; }
    if (msg.type === 'pool') window.applyPool(msg.sensors || []);
    /* preset listesi GLOBAL: baska bir PC preset kaydederse liste aninda tazelenir */
    else if (msg.type === 'materials') window.applyMaterials(msg.materials || {});
    else if (msg.type === 'config') window.loadConns();
    else if (msg.type === 'userfx') window.applyUserFx(msg);
    else if (msg.type === 'ads') window.applyAdsInfo(msg);
    else if (msg.type === 'presets') {
      window.PRESETS = msg.names || [];
      var sel = document.getElementById('presetSel');
      window.renderPresetList(sel ? sel.value : '');
    }
  };
  ws.onclose = function () { setTimeout(window.connectWS, 2000); };
  ws.onerror = function () { try { ws.close(); } catch (e) {} };
};

/* ======================================================================================
   5) GRAFIK ISKELETI
   ====================================================================================== */
window.newChartState = function (i) {
  return {
    i: i,
    range: '5m',
    interval: '1s',
    fine: 0,                                     /* 0 = varsayilan, 1 = M, 2 = F */
    series: [],                                  /* [{sensor_id, name, unit, axis:'y1'|'y2', color}] */
    yman: { y1: { min: null, max: null }, y2: { min: null, max: null } },
    live: false,                                 /* HER GRAFIK KENDI canli akisini yonetir */
    auto: { y1: true, y2: true },                /* HER EKSEN icin AYRI otomatik genisleme */
    timer: null,
    u: null, busy: false, ro: null
  };
};

window.rangeOptionsHtml = function () {
  return window.RANGES.map(function (r) {
    return '<option value="' + r.key + '">' + r.label + '</option>';
  }).join('');
};

window.yGroupHtml = function (i, key) {
  var K = key.toUpperCase();
  return '<span class="ygrp"><b>' + K + '</b>' +
    '<input type="number" step="any" placeholder="min" title="' + K + ' Min (bos = otomatik)" id="' + key + 'min' + i + '" ' +
      'onchange="window.onYInput(' + i + ',\'' + key + '\',\'min\',this.value)">' +
    '<input type="number" step="any" placeholder="max" title="' + K + ' Max (bos = otomatik)" id="' + key + 'max' + i + '" ' +
      'onchange="window.onYInput(' + i + ',\'' + key + '\',\'max\',this.value)">' +
    '<button class="btn sm" title="' + K + ': gosterilen verinin min-max araligina otur (%10 pay + duzgun yuvarlama)" ' +
      'onclick="window.fitAxis(' + i + ',\'' + key + '\')">FIT</button>' +
    '<button class="btn sm tg on" id="auto' + key + i + '" ' +
      'title="' + K + ' AUTO: canli akista veri ' + K + ' limitini asarsa SADECE ' + K + ' ekseni genisler" ' +
      'onclick="window.toggleAuto(' + i + ',\'' + key + '\')">A</button>' +
    '</span>';
};

/* GROUP BY rozeti + 2 kademe cozunurluk artisi (M = yarisi, F = ceyregi) */
window.intervalGroupHtml = function (i) {
  return '<span class="igrp">' +
    '<span class="ivl" id="ivl' + i + '" title="InfluxQL GROUP BY araligi">1s</span>' +
    '<button class="btn sm tg" id="fm' + i + '" onclick="window.setFine(' + i + ',1)" ' +
      'title="M (Medium): varsayilan GROUP BY degerinin YARISI">M</button>' +
    '<button class="btn sm tg" id="ff' + i + '" onclick="window.setFine(' + i + ',2)" ' +
      'title="F (Fine): varsayilan GROUP BY degerinin CEYREGI">F</button>' +
    '</span>';
};

window.buildLayout = function () {
  var grid = document.getElementById('grid');
  grid.innerHTML = '';
  grid.classList.remove('solo');
  window.FULL = -1;
  for (var i = 0; i < window.CHART_COUNT; i++) {
    if (window.CHARTS[i] && window.CHARTS[i].timer) clearInterval(window.CHARTS[i].timer);
    window.CHARTS[i] = window.newChartState(i);
    var card = document.createElement('div');
    card.className = 'card';
    card.id = 'card' + i;
    card.innerHTML =
      '<div class="chead">' +
        '<span class="ctitle">CH' + (i + 1) + '</span>' +
        '<button class="btn sm live off" id="live' + i + '" onclick="window.toggleChartLive(' + i + ')" ' +
          'title="Bu grafigin canli akisi (X eksenini de sifirlar)">&#9646;&#9646; PAUSE</button>' +
        '<select id="rng' + i + '" onchange="window.onRangeChange(' + i + ', this.value)">' + window.rangeOptionsHtml() + '</select>' +
        window.intervalGroupHtml(i) +
        window.yGroupHtml(i, 'y1') +
        window.yGroupHtml(i, 'y2') +
        '<button class="btn sm fitb" id="fit' + i + '" style="margin-left:auto" onclick="window.fitToggle(' + i + ')" ' +
          'title="Egim / egilim: grafikte 2-4 veri noktasina tiklayin. 2 nokta: egim + dogru, ' +
          '3-4 nokta: egri. Ileriye tahmin gosterilir. Esc: secimi bitir, X: kaldir">&#8599; Egim</button>' +
        '<button class="btn sm ex" onclick="window.exportCsv(' + i + ')" ' +
          'title="Gorunen araligi CSV olarak indir (Excel uyumlu)">CSV</button>' +
        '<button class="btn sm ex" onclick="window.exportPng(' + i + ')" ' +
          'title="Bu grafigi PNG resim olarak indir">PNG</button>' +
        '<button class="btn sm fs" id="fs' + i + '" onclick="window.toggleFull(' + i + ')" ' +
          'title="Tam ekran: bu grafigi tek basina goster (GROUP BY bir kademe incelir)">&#9633;</button>' +
        '<button class="btn sm" onclick="window.zoomX(' + i + ', 0.7)" title="Zoom In">+</button>' +
        '<button class="btn sm" onclick="window.zoomX(' + i + ', 1.45)" title="Zoom Out">&#8722;</button>' +
      '</div>' +
      '<div class="chips" id="chips' + i + '"></div>' +
      '<div class="infobar" id="info' + i + '"><span class="k">X:</span> --  <span class="k">Y1:</span> --  <span class="k">Y2:</span> --</div>' +
      '<div class="plot" id="plot' + i + '"></div>';
    grid.appendChild(card);

    (function (idx, cardEl) {
      cardEl.addEventListener('dragover', function (ev) { ev.preventDefault(); cardEl.classList.add('dragover'); });
      cardEl.addEventListener('dragleave', function () { cardEl.classList.remove('dragover'); });
      cardEl.addEventListener('drop', function (ev) {
        ev.preventDefault();
        cardEl.classList.remove('dragover');
        var sid = ev.dataTransfer.getData('text/plain');
        if (sid) window.addSeries(idx, sid);
      });
    })(i, card);

    window.renderChips(window.CHARTS[i]);
    window.buildChart(window.CHARTS[i]);
  }
};

/* ======================================================================================
   6) SERI YONETIMI (Drag&Drop, Y1<->Y2, tekil silme)
   ====================================================================================== */
window.addSeries = function (chartIdx, sensorId) {
  var C = window.CHARTS[chartIdx];
  if (!C) return;
  for (var k = 0; k < C.series.length; k++) {
    if (C.series[k].sensor_id === sensorId) return;   /* ayni grafikte tekrar etmesin */
  }
  C.series.push({
    sensor_id: sensorId,
    name: window.poolName(sensorId),
    unit: window.poolUnit(sensorId),
    axis: 'y1',
    color: window.colorFor(sensorId)      /* GLOBAL renk -- tum grafiklerde ayni */
  });
  window.renderChips(C);
  window.buildChart(C);
  window.fetchChart(C, true);
};

window.removeSeries = function (chartIdx, sensorId) {
  var C = window.CHARTS[chartIdx];
  if (!C) return;
  C.series = C.series.filter(function (s) { return s.sensor_id !== sensorId; });
  window.renderChips(C);
  window.buildChart(C);
  window.fetchChart(C, true);
};

window.toggleAxis = function (chartIdx, sensorId) {
  var C = window.CHARTS[chartIdx];
  if (!C) return;
  C.series.forEach(function (s) { if (s.sensor_id === sensorId) s.axis = (s.axis === 'y1' ? 'y2' : 'y1'); });
  window.renderChips(C);
  window.buildChart(C);
  window.fetchChart(C, false);
};

window.renderChips = function (C) {
  var box = document.getElementById('chips' + C.i);
  if (!box) return;
  box.innerHTML = '';
  /* Seri kumesi degisti: alarm cercevesi bayatlamasin. alarmTick alarm KUMESI
     degismediginde DOM'a dokunmaz, bu yuzden cerceveyi burada tazeliyoruz.
     classList.toggle var olan sinifi yeniden eklemedigi icin yanip sonen
     kartlarin animasyon fazi bundan etkilenmez. */
  if (typeof window.applyAlarmClasses === 'function') window.applyAlarmClasses();
  if (!C.series.length) {
    box.innerHTML = '<span class="chipsEmpty">Sensor karti surukleyip birakin...</span>';
    return;
  }
  C.series.forEach(function (s) {
    var chip = document.createElement('span');
    chip.className = 'chip';
    chip.innerHTML =
      '<span class="dot" style="background:' + window.colorFor(s.sensor_id) + '"></span>' +
      '<span>' + window.sensorLabel(s) + '</span>' +
      '<button class="ax' + (s.axis === 'y2' ? ' a2' : '') + '" title="Ekseni degistir">' +
        (s.axis === 'y1' ? 'Y1' : 'Y2') + '</button>' +
      '<button class="xbtn" title="Seriyi kaldir">&#10005;</button>';
    chip.querySelector('.ax').addEventListener('click', function () { window.toggleAxis(C.i, s.sensor_id); });
    chip.querySelector('.xbtn').addEventListener('click', function () { window.removeSeries(C.i, s.sensor_id); });
    box.appendChild(chip);
  });
};

/* ======================================================================================
   7) uPLOT INSASI  --  BELLEK DONGUSU: her yapi degisiminde destroy()
   ====================================================================================== */
/* Eksen araligi: elle girilen min/max HER ZAMAN kazanir; sadece biri girildiyse
   digeri veriden otomatik hesaplanir. Bu fonksiyon setData sonrasi da calistigi
   icin canli akista elle girilen limitler KORUNUR. */
window.mkRange = function (C, key) {
  return function (u, dataMin, dataMax) {
    var m = C.yman[key];
    var lo, hi;
    if (dataMin == null || dataMax == null || !isFinite(dataMin) || !isFinite(dataMax)) {
      lo = 0; hi = 1;
    } else if (dataMin === dataMax) {
      lo = dataMin - 1; hi = dataMax + 1;
    } else {
      /* AUTO (elle limit girilmemis eksen) FIT ile TAMAMEN AYNI formulu kullanir:
         alt = min - 0.1*(max-min) asagiya, ust = max + 0.1*(max-min) yukariya yuvarlanir. */
      var r = window.fitRange(dataMin, dataMax) || uPlot.rangeNum(dataMin, dataMax, 0.1, true);
      lo = r[0]; hi = r[1];
    }
    if (m.min != null && isFinite(m.min)) lo = m.min;
    if (m.max != null && isFinite(m.max)) hi = m.max;
    if (!(hi > lo)) hi = lo + 1e-6;
    return [lo, hi];
  };
};

window.wheelPlugin = function (C) {
  return {
    hooks: {
      ready: function (u) {
        var over = u.over;
        over.addEventListener('wheel', function (e) {
          e.preventDefault();
          var factor = e.deltaY < 0 ? 0.78 : 1.28;
          if (e.ctrlKey || e.metaKey) {
            window.zoomYBy(C, factor);
          } else {
            var rect = over.getBoundingClientRect();
            var cursorVal = u.posToVal(e.clientX - rect.left, 'x');
            var xmin = u.scales.x.min, xmax = u.scales.x.max;
            if (xmin == null || xmax == null) return;
            window.pauseChart(C);
            window.SUPPRESS++;
            u.setScale('x', {
              min: cursorVal - (cursorVal - xmin) * factor,
              max: cursorVal + (xmax - cursorVal) * factor
            });
            window.SUPPRESS--;
          }
        }, { passive: false });

        /* Shift + surukle (veya orta tus) = PAN. Global dinleyiciler tek sefer
           baglanir (window.initGlobalPan), burada sadece aktif grafik isaretlenir. */
        over.addEventListener('mousedown', function (e) {
          if (!e.shiftKey && e.button !== 1) return;
          e.preventDefault();
          window.PAN.u = u;
          window.PAN.C = C;
          window.PAN.lastX = e.clientX;
        });
      }
    }
  };
};

/* Pan icin TEK global dinleyici -- grafik yeniden insa edilse de birikmez */
window.PAN = { u: null, C: null, lastX: 0 };

window.initGlobalPan = function () {
  if (window.PAN.ready) return;
  window.PAN.ready = true;
  document.addEventListener('mousemove', function (e) {
    var u = window.PAN.u;
    if (!u) return;
    var dxPix = e.clientX - window.PAN.lastX;
    window.PAN.lastX = e.clientX;
    var xmin = u.scales.x.min, xmax = u.scales.x.max;
    if (xmin == null || xmax == null || !u.bbox || !u.bbox.width) return;
    var perPix = (xmax - xmin) / u.bbox.width * (window.devicePixelRatio || 1);
    window.pauseChart(window.PAN.C);
    window.SUPPRESS++;
    try { u.setScale('x', { min: xmin - dxPix * perPix, max: xmax - dxPix * perPix }); } catch (err) {}
    window.SUPPRESS--;
  });
  document.addEventListener('mouseup', function () { window.PAN.u = null; window.PAN.C = null; });
};

window.buildChart = function (C) {
  var host = document.getElementById('plot' + C.i);
  if (!host) return;

  /* --- BELLEK TEMIZLIGI --- */
  if (C.u) { try { C.u.destroy(); } catch (e) {} C.u = null; }
  if (C.ro) { try { C.ro.disconnect(); } catch (e) {} C.ro = null; }
  host.innerHTML = '';

  var w = Math.max(120, host.clientWidth);
  var h = Math.max(80, host.clientHeight);

  var series = [{}];
  C.series.forEach(function (s) {
    s.color = window.colorFor(s.sensor_id);    /* renk daima global haritadan gelir */
    series.push({
      label: s.sensor_id,
      scale: s.axis,
      stroke: s.color,
      width: 1.6,
      spanGaps: true,
      points: { show: false }
    });
  });

  var opts = {
    width: w,
    height: h,
    legend: { show: false },
    padding: [8, 8, 0, 0],
    cursor: {
      drag: { x: true, y: false, setScale: true },
      focus: { prox: 24 }
    },
    scales: {
      x: { time: true },
      y1: { auto: true, range: window.mkRange(C, 'y1') },
      y2: { auto: true, range: window.mkRange(C, 'y2') }
    },
    axes: [
      { scale: 'x', stroke: '#8a93a6', font: '11px Consolas, monospace',
        grid: { stroke: '#222a3b', width: 1 }, ticks: { stroke: '#2b3448' } },
      { scale: 'y1', side: 3, stroke: '#8a93a6', size: 58, font: '11px Consolas, monospace',
        grid: { stroke: '#222a3b', width: 1 }, ticks: { stroke: '#2b3448' } },
      { scale: 'y2', side: 1, stroke: '#8a93a6', size: 58, font: '11px Consolas, monospace',
        grid: { show: false }, ticks: { stroke: '#2b3448' } }
    ],
    series: series,
    plugins: [window.wheelPlugin(C)],
    hooks: {
      draw: [function (u) { window.drawLimits(C, u); window.drawFit(C, u); }],
      setCursor: [function (u) { window.updateInfo(C, u); }],
      setScale: [function (u, key) {
        if (key === 'y1' || key === 'y2') window.syncYInputs(C);
        if (key === 'x' && window.SUPPRESS === 0) window.pauseChart(C);
      }],
      setSelect: [function () { window.pauseChart(C); }]
    }
  };

  /* SUPPRESS: uPlot ilk kurulumda setScale kancalarini tetikler,
     bu tetikleme canli akisi yanlislikla PAUSE etmemeli. */
  window.SUPPRESS++;
  try {
    C.u = new uPlot(opts, window.emptyData(C), host);
  } catch (e) {
    window.SUPPRESS--;
    window.showError('uPlot olusturulamadi (Chart ' + (C.i + 1) + '): ' + e.message);
    return;
  }
  window.SUPPRESS--;

  C.ro = new ResizeObserver(function () {
    if (!C.u) return;
    var nw = Math.max(120, host.clientWidth), nh = Math.max(80, host.clientHeight);
    window.SUPPRESS++;
    try { C.u.setSize({ width: nw, height: nh }); } catch (e) {}
    window.SUPPRESS--;
  });
  C.ro.observe(host);
  window.syncYInputs(C);
  window.bindFit(C);
  window.fitSyncBtn(C);
  window.renderFitBadge(C);       /* host.innerHTML temizlendi: rozet yeniden kurulsun */
};

window.emptyData = function (C) {
  var d = [[]];
  for (var k = 0; k < C.series.length; k++) d.push([]);
  return d;
};

/* ======================================================================================
   8) IMLEC OKUMALARI  (X / Y1 / Y2 -- milisaniye hassasiyetli)
   ====================================================================================== */
window.updateInfo = function (C, u) {
  var bar = document.getElementById('info' + C.i);
  if (!bar) return;
  var left = u.cursor.left, top = u.cursor.top;
  if (left == null || left < 0 || top == null || top < 0) {
    bar.innerHTML = '<span class="k">X:</span> --  <span class="k">Y1:</span> --  <span class="k">Y2:</span> --';
    return;
  }
  var xv = u.posToVal(left, 'x');
  var y1 = u.posToVal(top, 'y1');
  var y2 = u.posToVal(top, 'y2');
  var html = '<span class="k">X:</span> ' + window.fmtDateTimeMs(xv) +
             '   <span class="k">Y1:</span> ' + window.fmtNum(y1) +
             '   <span class="k">Y2:</span> ' + window.fmtNum(y2);
  var idx = u.cursor.idx;
  if (idx != null && u.data[0] && u.data[0].length) {
    C.series.forEach(function (s, k) {
      var arr = u.data[k + 1];
      var v = arr ? arr[idx] : null;
      var nm = (s.name || '').trim() || s.sensor_id;
      html += '   <span style="color:' + window.colorFor(s.sensor_id) + '">&#9679; ' + window.esc(nm) +
              ' ' + s.axis.toUpperCase() + ': ' + window.fmtNum(v) + (s.unit ? ' ' + window.esc(s.unit) : '') + '</span>';
    });
  }
  bar.innerHTML = html;
};

/* ======================================================================================
   9) Y1 / Y2  MIN-MAX KUTULARI
   ====================================================================================== */
/* Elle girilen limitleri uygula: setData -> _rangeY -> mkRange zincirini tetikler.
   resetScales=false verildigi icin X ekseni ve dolayisiyla LIVE durumu BOZULMAZ. */
window.applyY = function (C) {
  if (!C || !C.u) return;
  window.SUPPRESS++;
  try { C.u.setData(C.u.data, false); } catch (e) {}
  window.SUPPRESS--;
  window.syncYInputs(C);
};

window.onYInput = function (chartIdx, axisKey, side, raw) {
  var C = window.CHARTS[chartIdx];
  if (!C) return;
  var v = (raw === '' || raw == null || String(raw).trim() === '') ? null : parseFloat(raw);
  C.yman[axisKey][side] = (v == null || !isFinite(v)) ? null : v;

  /* min > max girildiyse sessizce yer degistir */
  var m = C.yman[axisKey];
  if (m.min != null && m.max != null && m.min > m.max) {
    var t = m.min; m.min = m.max; m.max = t;
  }
  window.applyY(C);
};

/* Elle kilitli kutulari vurgula; kilitli olmayanlara guncel otomatik degeri yaz */
window.syncYInputs = function (C) {
  if (!C || !C.u) return;
  ['y1', 'y2'].forEach(function (k) {
    var sc = C.u.scales[k];
    if (!sc) return;
    var hasData = window.axisDataRange(C, k) !== null;
    ['min', 'max'].forEach(function (side) {
      var el = document.getElementById(k + side + C.i);
      if (!el) return;
      var locked = C.yman[k][side] != null;
      el.classList.toggle('man', locked);
      if (document.activeElement === el) return;
      if (locked) el.value = window.fmtBox(C.yman[k][side]);
      else el.value = hasData ? window.fmtBox(sc[side]) : '';   /* veri yoksa bos birak */
    });
  });
};

/* Verinin (gorunur X penceresindeki) gercek min/max degeri */
window.axisDataRange = function (C, key) {
  if (!C || !C.u || !C.u.data) return null;
  var xs = C.u.data[0] || [];
  var xmin = C.u.scales.x.min, xmax = C.u.scales.x.max;
  var lo = null, hi = null;
  C.series.forEach(function (s, k) {
    if (s.axis !== key) return;
    var arr = C.u.data[k + 1];
    if (!arr) return;
    for (var i = 0; i < arr.length; i++) {
      if (xmin != null && (xs[i] < xmin || xs[i] > xmax)) continue;
      var v = arr[i];
      if (v == null || !isFinite(v)) continue;
      if (lo === null || v < lo) lo = v;
      if (hi === null || v > hi) hi = v;
    }
  });
  return (lo === null) ? null : [lo, hi];
};

/* FIT: ekseni  [min - 0.1*(max-min) , max + 0.1*(max-min)]  araligina kilitler,
   alt sinir asagiya / ust sinir yukariya duzgun bir degere yuvarlanir. */
window.fitAxis = function (chartIdx, key) {
  var C = window.CHARTS[chartIdx];
  if (!C || !C.u) return;
  var r = window.axisDataRange(C, key);
  if (!r) {   /* o eksende veri yok -> otomatige don */
    C.yman[key] = { min: null, max: null };
    window.applyY(C);
    return;
  }
  var pr = window.fitRange(r[0], r[1]);
  if (!pr) return;
  C.yman[key] = { min: pr[0], max: pr[1] };
  window.applyY(C);
};

/* AUTO: canli akista veri o EKSENIN limitini asarsa SADECE o ekseni genislet.
   Y1 ve Y2 birbirinden tamamen bagimsizdir. */
window.autoExpand = function (C) {
  if (!C || !C.u) return false;
  var changed = false;
  ['y1', 'y2'].forEach(function (key) {
    if (!C.auto || !C.auto[key]) return;            /* bu eksende AUTO kapali */
    var m = C.yman[key];
    if (m.min == null && m.max == null) return;     /* zaten tam otomatik */
    var r = window.axisDataRange(C, key);
    if (!r) return;
    var lo = (m.min != null) ? m.min : r[0];
    var hi = (m.max != null) ? m.max : r[1];
    if (r[0] >= lo && r[1] <= hi) return;           /* limit asilmamis */
    var pr = window.fitRange(Math.min(r[0], lo), Math.max(r[1], hi));
    if (!pr) return;
    if (m.min != null) m.min = pr[0];
    if (m.max != null) m.max = pr[1];
    changed = true;
  });
  return changed;
};

window.syncAutoBtns = function (C) {
  ['y1', 'y2'].forEach(function (key) {
    var b = document.getElementById('auto' + key + C.i);
    if (b) b.className = 'btn sm tg' + ((C.auto && C.auto[key]) ? ' on' : '');
  });
};

window.toggleAuto = function (chartIdx, key) {
  var C = window.CHARTS[chartIdx];
  if (!C) return;
  if (!C.auto) C.auto = { y1: true, y2: true };
  C.auto[key] = !C.auto[key];
  window.syncAutoBtns(C);
  if (C.auto[key] && window.autoExpand(C)) window.applyY(C);
};

window.zoomYBy = function (C, factor) {
  if (!C.u) return;
  window.pauseChart(C);
  ['y1', 'y2'].forEach(function (k) {
    var sc = C.u.scales[k];
    if (!sc || sc.min == null || sc.max == null) return;
    var c = (sc.min + sc.max) / 2, half = (sc.max - sc.min) / 2 * factor;
    C.yman[k].min = c - half;
    C.yman[k].max = c + half;
  });
  window.applyY(C);
};

/* ======================================================================================
   10) GRAFIK BUTON KONTROLLERI
   ====================================================================================== */
window.zoomX = function (chartIdx, factor) {
  var C = window.CHARTS[chartIdx];
  if (!C || !C.u) return;
  var sc = C.u.scales.x;
  if (sc.min == null || sc.max == null) return;
  var c = (sc.min + sc.max) / 2, half = (sc.max - sc.min) / 2 * factor;
  window.pauseChart(C);
  window.SUPPRESS++;
  try { C.u.setScale('x', { min: c - half, max: c + half }); } catch (e) {}
  window.SUPPRESS--;
};

window.onRangeChange = function (chartIdx, key) {
  var C = window.CHARTS[chartIdx];
  if (!C) return;
  C.range = key;
  window.fetchChart(C, true);
};

/* ---------------------------------------------------------------------------------------
   TAM EKRAN (SOLO)
   Secilen grafik 4'lu izgarayi kaplar; butonlar / kutular / davranis birebir aynidir.
   Ekran buyudugu icin GROUP BY bir kademe incelir (10 Saat: 30s -> 15s).
   --------------------------------------------------------------------------------------- */
window.resizeAllCharts = function () {
  window.CHARTS.forEach(function (C) {
    var host = document.getElementById('plot' + C.i);
    if (!C.u || !host) return;
    window.SUPPRESS++;
    try { C.u.setSize({ width: Math.max(120, host.clientWidth), height: Math.max(80, host.clientHeight) }); }
    catch (e) {}
    window.SUPPRESS--;
  });
};

window.toggleFull = function (chartIdx) {
  var grid = document.getElementById('grid');
  if (!grid) return;
  var on = (window.FULL !== chartIdx);
  window.FULL = on ? chartIdx : -1;

  for (var k = 0; k < window.CHART_COUNT; k++) {
    var card = document.getElementById('card' + k);
    if (card) card.classList.toggle('full', on && k === chartIdx);
    var b = document.getElementById('fs' + k);
    if (b) {
      var active = (on && k === chartIdx);
      b.className = 'btn sm fs' + (active ? ' on' : '');
      b.innerHTML = active ? '&#9635;' : '&#9633;';
      b.title = active ? 'Tam ekrandan cik (4 grafik gorunumu)'
                       : 'Tam ekran: bu grafigi tek basina goster (GROUP BY bir kademe incelir)';
    }
  }
  grid.classList.toggle('solo', on);

  /* yerlesim oturduktan sonra boyutlandir ve YENI cozunurlukle tazele */
  setTimeout(function () {
    window.resizeAllCharts();
    var C = window.CHARTS[chartIdx];
    if (C) window.fetchChart(C, false);
  }, 60);
};

/* ---------------------------------------------------------------------------------------
   COZUNURLUK KADEMESI
   Sunucudaki varsayilan GROUP BY degerinin uzerine 2 kademe inceltme:
     M = varsayilanin yarisi     F = varsayilanin ceyregi
   Tam ekran bunlarin uzerine 1 kademe daha ekler (toplam en fazla 3 kademe).
   --------------------------------------------------------------------------------------- */
window.effFine = function (C) {
  var f = (C.fine || 0) + (window.FULL === C.i ? 1 : 0);
  return Math.max(0, Math.min(3, f));
};

window.syncFineBtns = function (C) {
  var m = document.getElementById('fm' + C.i);
  var f = document.getElementById('ff' + C.i);
  if (m) m.className = 'btn sm tg' + (C.fine === 1 ? ' on' : '');
  if (f) f.className = 'btn sm tg' + (C.fine === 2 ? ' on' : '');
};

window.setFine = function (chartIdx, level) {
  var C = window.CHARTS[chartIdx];
  if (!C) return;
  C.fine = (C.fine === level) ? 0 : level;   /* ayni tusa tekrar basmak varsayilana dondurur */
  window.syncFineBtns(C);
  window.fetchChart(C, false);
};

/* ======================================================================================
   11) VERI CEKME  (InfluxQL -> [[ts...],[val...]])
   ====================================================================================== */
window.fetchChart = function (C, resetScales) {
  if (!C) return Promise.resolve();
  if (!C.series.length) {
    if (C.u) {
      window.SUPPRESS++;
      try { C.u.setData(window.emptyData(C), true); } catch (e) {}
      window.SUPPRESS--;
    }
    return Promise.resolve();
  }
  if (C.busy) return Promise.resolve();
  C.busy = true;

  /* HESAP sensorleri InfluxDB'de yoktur: sunucudan yalnizca BAGIMLILIKLARI istenir,
     formul sonucu yanit gelince tarayicida uretilir (window.fxFillSeries). */
  var plan = window.fxPlan(C.series.map(function (s) { return s.sensor_id; }));
  if (plan.err) window.showError('Formul: ' + plan.err);

  var url = '/api/data?range=' + encodeURIComponent(C.range) +
            '&fine=' + window.effFine(C) +
            '&sensors=' + encodeURIComponent(plan.fetch.join(','));

  return fetch(url).then(function (r) {
    if (!r.ok) throw new Error('HTTP ' + r.status);
    return r.json();
  }).then(function (j) {
    C.busy = false;
    window.fxFillSeries(j, plan.order);
    if (j.error) {
      window.setDbStatus(false, 'InfluxDB: ' + j.error.substring(0, 60));
    } else {
      window.setDbStatus(true, 'InfluxDB OK | ' + j.points + ' nokta / ' + j.interval);
    }
    C.interval = j.interval || C.interval;
    var ivl = document.getElementById('ivl' + C.i);
    if (ivl) {
      ivl.textContent = C.interval;
      var lvl = j.fine || 0;
      var tag = lvl === 0 ? 'varsayilan' : (lvl === 1 ? 'M (1 kademe ince)' :
                (lvl === 2 ? 'F (2 kademe ince)' : '3 kademe ince'));
      ivl.title = 'InfluxQL: GROUP BY time(' + C.interval + ')\n' +
                  'Varsayilan: ' + (j.base_interval || '?') + '  |  Su an: ' + tag +
                  (window.FULL === C.i ? '  (+1 kademe: tam ekran)' : '');
    }

    if (!C.u || (C.u.series.length - 1) !== C.series.length) window.buildChart(C);
    if (!C.u) return;

    var data = [j.t || []];
    C.series.forEach(function (s) { data.push((j.series && j.series[s.sensor_id]) || []); });

    window.SUPPRESS++;
    try { C.u.setData(data, resetScales !== false); } catch (e) { window.showError('setData: ' + e.message); }
    window.SUPPRESS--;
    if (C.fit) { window.extendForFit(C); window.renderFitBadge(C); }   /* TAHMIN alani korunsun */

    /* AUTO: yeni veri elle girilen limiti astiysa ekseni genislet */
    if (window.autoExpand(C)) window.applyY(C);
    else window.syncYInputs(C);

    /* ALARM hizli yolu: bu grafikteki serilerin son degerini aninda degerlendir
       (izleyici zaten 3 sn'de bir tum sensorleri tarar) */
    var touched = false;
    C.series.forEach(function (s, k) {
      var arr = data[k + 1] || [];
      for (var q = arr.length - 1; q >= 0; q--) {
        if (arr[q] != null && isFinite(arr[q])) { window.LASTVAL[s.sensor_id] = arr[q]; touched = true; break; }
      }
    });
    if (touched) window.evalAlarms();
  }).catch(function (e) {
    C.busy = false;
    window.setDbStatus(false, 'Veri hatasi: ' + e.message);
  });
};

window.refreshAll = function (resetScales) {
  window.CHARTS.forEach(function (C) { window.fetchChart(C, resetScales); });
};

/* ======================================================================================
   12) LIVE / PAUSE  --  HER GRAFIK ICIN AYRI (kendi timer'i, kendi durumu)
   ====================================================================================== */
window.setChartLive = function (C, on) {
  if (!C) return;
  C.live = !!on;
  var b = document.getElementById('live' + C.i);
  if (b) {
    b.className = 'btn sm live ' + (C.live ? 'on' : 'off');
    b.innerHTML = C.live ? '&#9679; LIVE' : '&#9646;&#9646; PAUSE';
  }
  if (C.timer) { clearInterval(C.timer); C.timer = null; }
  if (!C.live) return;
  /* LIVE'a basmak ayni zamanda X eksenini tam araliga geri getirir (eski "Home") */
  window.fetchChart(C, true);
  C.timer = setInterval(function () {
    if (C.live) window.fetchChart(C, true);
  }, window.REFRESH);
};

window.pauseChart = function (C) { if (C && C.live) window.setChartLive(C, false); };

window.toggleChartLive = function (chartIdx) {
  var C = window.CHARTS[chartIdx];
  if (C) window.setChartLive(C, !C.live);
};

window.setAllLive = function (on) {
  window.CHARTS.forEach(function (C) { window.setChartLive(C, on); });
};

/* Yenileme periyodu degistiginde canli grafiklerin timer'larini yeniden kur */
window.restartLiveTimers = function () {
  window.CHARTS.forEach(function (C) { if (C.live) window.setChartLive(C, true); });
};

/* ======================================================================================
   13) PRESETS  --  GLOBAL (sunucuda presets.json)
   --------------------------------------------------------------------------------------
   * Preset LISTESI ve ICERIGI sunucuda durur: hangi PC / hangi tarayici olursa olsun
     ayni presetler gorunur. Yeni kayit WebSocket ile tum ekranlara aninda yayilir.
   * Preset icindeki SENSOR HAVUZU ise yalnizca preseti acan ekrana yuklenir (PPOOL).
     Sunucudaki webhook havuzuna dokunulmaz -> baska bir PC'de preset secen biri
     kimsenin ekranindaki havuzu degistiremez.
   ====================================================================================== */
window.PRESET_KEY = 'tbm_presets_v1';   /* yalnizca eski surumden tasima icin */

window.renderPresetList = function (selected) {
  var sel = document.getElementById('presetSel');
  if (!sel) return;
  var keep = (selected != null) ? selected : sel.value;
  sel.innerHTML = '<option value="">-- Secilmedi --</option>';
  (window.PRESETS || []).forEach(function (n) {
    var o = document.createElement('option');
    o.value = n; o.textContent = n;
    sel.appendChild(o);
  });
  sel.value = (keep && window.PRESETS.indexOf(keep) >= 0) ? keep : '';
};

window.fetchPresetList = function (selected) {
  return fetch('/api/presets').then(function (r) { return r.json(); }).then(function (j) {
    window.PRESETS = j.names || [];
    window.renderPresetList(selected);
  }).catch(function (e) { window.showError('Preset listesi alinamadi: ' + e.message); });
};

/* Eski surumden kalan yerel presetleri bir defaliga sunucuya tasi */
window.migrateLocalPresets = function () {
  var ps = null;
  try { ps = JSON.parse(localStorage.getItem(window.PRESET_KEY) || 'null'); } catch (e) { ps = null; }
  if (!ps || typeof ps !== 'object' || !Object.keys(ps).length) return Promise.resolve();
  return fetch('/api/presets_import', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ presets: ps })
  }).then(function (r) { return r.json(); }).then(function (j) {
    try { localStorage.removeItem(window.PRESET_KEY); } catch (e) {}
    window.PRESETS = j.names || [];
  }).catch(function () { /* tasima basarisizsa sessizce devam */ });
};

/* Preset ICERIGI: sensor havuzu + renkler + 4 grafigin tam yerlesimi */
window.savePreset = function () {
  var name = prompt('Preset adi (tum PC\'lerde gorunur):');
  if (!name) return;
  name = name.trim();
  if (!name) return;
  if (window.PRESETS.indexOf(name) >= 0 &&
      !confirm('"' + name + '" zaten var. Uzerine yazilsin mi?')) return;

  var colors = {};
  window.allSensors().forEach(function (s) { colors[s.sensor_id] = window.colorFor(s.sensor_id); });
  window.CHARTS.forEach(function (C) {
    C.series.forEach(function (s) { colors[s.sensor_id] = window.colorFor(s.sensor_id); });
  });

  var body = {
    v: 3,
    /* havuz = webhook + preset havuzu birlikte (grafiklerdeki her seri kapsansin) */
    pool: window.allSensors().map(function (s) {
      var l = window.limitsOf(s.sensor_id);
      return {
        influx_name: s.sensor_id, name: s.name || '', unit: s.unit || '',
        min: l.min, max: l.max,         /* alarm esikleri preset ile birlikte tasinir */
        wmin: l.wmin, wmax: l.wmax,     /* uyari esikleri de */
        expr: s.expr || '',             /* hesap kartlarinin formulu de tasinir */
        manual: !!s.manual,
        /* sensor bazli kaynak: bos birakilan alan genel ayardan gelir */
        db: s.db || '', measurement: s.meas || '', influx_url: s.url || ''
      };
    }),
    colors: colors,
    charts: window.CHARTS.map(function (C) {
      return {
        range: C.range,
        fine: C.fine || 0,
        yman: C.yman,
        auto: { y1: !!(C.auto && C.auto.y1), y2: !!(C.auto && C.auto.y2) },
        live: C.live,
        series: C.series.map(function (s) {
          return { sensor_id: s.sensor_id, name: s.name || '', unit: s.unit || '', axis: s.axis };
        })
      };
    })
  };

  fetch('/api/presets/' + encodeURIComponent(name), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  }).then(function (r) {
    if (!r.ok) throw new Error('HTTP ' + r.status);
    return r.json();
  }).then(function (j) {
    window.PRESETS = j.names || [];
    window.renderPresetList(name);
  }).catch(function (e) { window.showError('Preset kaydedilemedi: ' + e.message); });
};

window.applyPresetCharts = function (charts) {
  (charts || []).forEach(function (cc, i) {
    var C = window.CHARTS[i];
    if (!C) return;
    C.range = cc.range || '5m';
    C.fine = Math.max(0, Math.min(2, parseInt(cc.fine, 10) || 0));
    C.yman = cc.yman || { y1: { min: null, max: null }, y2: { min: null, max: null } };
    /* v2 presetlerinde auto tek bir boolean idi -> her iki eksene de uygula */
    if (cc.auto && typeof cc.auto === 'object') {
      C.auto = { y1: cc.auto.y1 !== false, y2: cc.auto.y2 !== false };
    } else {
      C.auto = { y1: cc.auto !== false, y2: cc.auto !== false };
    }
    C.series = (cc.series || []).map(function (s) {
      return {
        sensor_id: s.sensor_id,
        name: (s.name != null ? s.name : window.poolName(s.sensor_id)) || '',
        unit: (s.unit != null ? s.unit : window.poolUnit(s.sensor_id)) || '',
        axis: s.axis === 'y2' ? 'y2' : 'y1',
        color: window.colorFor(s.sensor_id)
      };
    });
    var rs = document.getElementById('rng' + i);
    if (rs) rs.value = C.range;
    window.syncAutoBtns(C);
    window.syncFineBtns(C);
    window.renderChips(C);
    window.buildChart(C);
    window.setChartLive(C, cc.live !== false);
    if (!C.live) window.fetchChart(C, true);
  });
};

window.loadPreset = function (name) {
  if (!name) return;
  fetch('/api/presets/' + encodeURIComponent(name)).then(function (r) {
    if (!r.ok) throw new Error('HTTP ' + r.status);
    return r.json();
  }).then(function (res) {
    var cfg = res.preset;
    if (!cfg) return;

    /* v1 (cok eski) preset: sadece grafik dizisi tutuyordu */
    if (Array.isArray(cfg)) { window.applyPresetCharts(cfg); return; }

    /* 1) Renkler */
    if (cfg.colors) {
      Object.keys(cfg.colors).forEach(function (k) {
        if (/^#[0-9a-fA-F]{6}$/.test(cfg.colors[k])) window.SCOLORS[k] = cfg.colors[k];
      });
      window.persistColors();
    }

    /* 2) Havuz -- SADECE bu ekrana, gecici olarak. Sunucuya ASLA yazilmaz. */
    window.setPresetPool(cfg.pool || []);

    /* 2b) Kayittaki KART SIRASI: preset kartlari zaten o sirada gelir; ayni kartlar
       webhook havuzunda da varsa onlar da kaydedildigi sirayla dizilir. */
    var inPool = {};
    window.POOL.forEach(function (s) { inPool[s.sensor_id] = 1; });
    var want = (cfg.pool || []).map(function (it) {
      return String(it.influx_name || it.sensor_id || '').trim();
    }).filter(function (id) { return inPool[id]; });
    var now = window.POOL.map(function (s) { return s.sensor_id; })
      .filter(function (id) { return want.indexOf(id) >= 0; });
    if (want.length > 1 && want.join(',') !== now.join(',')) window.saveOrder(want);

    /* 3) Grafik yerlesimi */
    window.applyPresetCharts(cfg.charts);
  }).catch(function (e) { window.showError('Preset yuklenemedi: ' + e.message); });
};

window.deletePreset = function () {
  var sel = document.getElementById('presetSel');
  if (!sel || !sel.value) { alert('Once bir preset secin.'); return; }
  var name = sel.value;
  if (!confirm('"' + name + '" preseti SUNUCUDAN silinsin mi?\nTum PC\'lerden kaybolur.')) return;
  fetch('/api/presets/' + encodeURIComponent(name), { method: 'DELETE' })
    .then(function (r) { return r.json(); })
    .then(function (j) { window.PRESETS = j.names || []; window.renderPresetList(''); })
    .catch(function (e) { window.showError('Preset silinemedi: ' + e.message); });
};

/* ======================================================================================
   13b) MALZEME PENCERESI
   ====================================================================================== */
window.fmtMat = function (v) {
  if (v == null || !isFinite(v)) return '-';
  var a = Math.abs(v);
  return (a !== 0 && (a < 0.01 || a >= 1e6)) ? v.toExponential(4) : String(Math.round(v * 10000) / 10000);
};

window.renderMatList = function () {
  var box = document.getElementById('matList');
  if (!box) return;
  var names = Object.keys(window.MATERIALS).sort(function (a, b) { return a.toLowerCase() < b.toLowerCase() ? -1 : 1; });
  if (!names.length) { box.innerHTML = '<div style="color:var(--dim)">Henuz malzeme yok.</div>'; return; }
  var h = '<table><tr><th>Ad</th><th>Satir</th><th>Sicaklik araligi [degC]</th><th>Ornek</th><th></th></tr>';
  names.forEach(function (n) {
    var r = window.MATERIALS[n].rows || [];
    h += '<tr><td><b>' + window.esc(n) + '</b></td><td>' + r.length + '</td><td>' +
         (r.length ? window.fmtMat(r[0][0]) + ' .. ' + window.fmtMat(r[r.length - 1][0]) : '-') + '</td>' +
         '<td><code>' + window.esc(n) + '_dens(25)</code></td>' +
         '<td style="white-space:nowrap"><button class="btn sm" data-edit="' + window.esc(n) + '">Duzenle</button> ' +
         '<button class="btn sm" data-del="' + window.esc(n) + '">Sil</button></td></tr>';
  });
  box.innerHTML = h + '</table>';
  Array.prototype.forEach.call(box.querySelectorAll('[data-del]'), function (b) {
    b.addEventListener('click', function () { window.deleteMaterial(b.getAttribute('data-del')); });
  });
  Array.prototype.forEach.call(box.querySelectorAll('[data-edit]'), function (b) {
    b.addEventListener('click', function () { window.editMaterial(b.getAttribute('data-edit')); });
  });
};

/* Kayitli tabloyu duzenlemek icin CSV'ye geri cevir */
window.editMaterial = function (name) {
  var m = window.MATERIALS[name];
  if (!m) return;
  var lines = ['temp [degC],dens [kg/m3],cp [J/kg\u00b7K],dvis [Pa\u00b7s],cond [W/m\u00b7K]'];
  (m.rows || []).forEach(function (r) { lines.push(r.join(',')); });
  document.getElementById('matName').value = name;
  document.getElementById('matCsv').value = lines.join('\n');
  window.previewMaterial();
};

window.matMsg = function (txt, cls) {
  var el = document.getElementById('matMsg');
  el.textContent = txt;
  el.className = cls || '';
};

window.postMaterial = function (dry) {
  var name = document.getElementById('matName').value.trim();
  var csv = document.getElementById('matCsv').value;
  return fetch('/api/materials/' + encodeURIComponent(name || 'X'), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ csv: csv, dry: !!dry })
  }).then(function (r) {
    return r.json().catch(function () { return {}; }).then(function (j) {
      if (!r.ok) throw new Error(j.detail || ('HTTP ' + r.status));
      return j;
    });
  });
};

window.previewMaterial = function () {
  if (!document.getElementById('matCsv').value.trim()) { window.matMsg(''); return; }
  window.postMaterial(true).then(function (j) {
    var r = j.material.rows, last = r[r.length - 1];
    window.matMsg('Gecerli: ' + r.length + ' satir, ' + window.fmtMat(r[0][0]) + ' .. ' +
                  window.fmtMat(last[0]) + ' degC.  Ornek ilk satir: dens=' + window.fmtMat(r[0][1]) +
                  ' cp=' + window.fmtMat(r[0][2]) + ' dvis=' + window.fmtMat(r[0][3]) +
                  ' cond=' + window.fmtMat(r[0][4]), 'ok');
  }).catch(function (e) { window.matMsg('HATA: ' + e.message, 'bad'); });
};

window.saveMaterial = function () {
  var name = document.getElementById('matName').value.trim();
  if (!name) { window.matMsg('HATA: ad bos.', 'bad'); return; }
  var exists = Object.keys(window.MATERIALS).some(function (k) { return k.toLowerCase() === name.toLowerCase(); });
  if (exists && !confirm('"' + name + '" zaten var. Uzerine yazilsin mi? (tum PC\'leri etkiler)')) return;
  window.postMaterial(false).then(function (j) {
    window.applyMaterials(j.materials || {});
    window.matMsg('"' + j.name + '" kaydedildi. Formulde: ' + j.name + '_dens(x)', 'ok');
    document.getElementById('matCsv').value = '';
    document.getElementById('matFile').value = '';
  }).catch(function (e) { window.matMsg('HATA: ' + e.message, 'bad'); });
};

window.deleteMaterial = function (name) {
  if (!confirm('"' + name + '" malzemesi SUNUCUDAN silinsin mi?\nTum PC\'lerden kaybolur; onu kullanan formuller hata verir.')) return;
  fetch('/api/materials/' + encodeURIComponent(name), { method: 'DELETE' })
    .then(function (r) { return r.json(); })
    .then(function (j) { window.applyMaterials(j.materials || {}); window.matMsg('"' + name + '" silindi.', 'ok'); })
    .catch(function (e) { window.matMsg('HATA: ' + e.message, 'bad'); });
};

window.openMaterials = function () {
  window.renderMatList();
  window.matMsg('');
  document.getElementById('matMask').style.display = 'flex';
};
window.closeMaterials = function () { document.getElementById('matMask').style.display = 'none'; };

window.initMaterials = function () {
  var file = document.getElementById('matFile');
  var csv = document.getElementById('matCsv');
  var nm = document.getElementById('matName');
  file.addEventListener('change', function () {
    var f = file.files && file.files[0];
    if (!f) return;
    if (!nm.value.trim()) nm.value = f.name.replace(/\.[^.]*$/, '').replace(/[^A-Za-z0-9_]/g, '_').replace(/^[^A-Za-z]+/, '');
    var rd = new FileReader();
    rd.onload = function () {
      var txt = String(rd.result || '');
      /* Excel bazen ANSI (cp1254) kaydeder: UTF-8 bozuksa yeniden oku */
      if (txt.indexOf('\ufffd') >= 0) {
        var r2 = new FileReader();
        r2.onload = function () { csv.value = String(r2.result || ''); window.previewMaterial(); };
        r2.readAsText(f, 'windows-1254');
        return;
      }
      csv.value = txt;
      window.previewMaterial();
    };
    rd.readAsText(f, 'utf-8');
  });
  var tmr = null;
  csv.addEventListener('input', function () { clearTimeout(tmr); tmr = setTimeout(window.previewMaterial, 300); });
  fetch('/api/materials').then(function (r) { return r.json(); })
    .then(function (j) { window.applyMaterials(j.materials || {}); })
    .catch(function () {});
};

/* ======================================================================================
   13b-2) KULLANICI FONKSIYONLARI / SABITLER PENCERESI  ("f Formuller")
   --------------------------------------------------------------------------------------
   Tanimlar sunucuda (userfx.json) ve WS 'userfx' ile her ekrana gelir (applyUserFx).
   Motor tarafi: fxParse cagriyi derleme aninda govdeyle ACAR (ufxExpand); sabitler
   derlemede sayiya doner. Bu pencere yalnizca duzenleyicidir.
   ====================================================================================== */
window.UFX_SEL = null;        /* {kind:'function'|'constant', name: 'f' | null (yeni)} */
window.UFX_DIRTY = false;

window.ufxMsg = function (txt, cls) {
  var m = document.getElementById('ufxMsg');
  if (!m) return;
  m.textContent = txt || '';
  m.className = cls || '';
};

window.ufxSigText = function (name, def) {
  return name + '(' + (def.params || []).map(function (p) {
    return p.name + (p['default'] != null ? '=' + p['default'] : '');
  }).join(', ') + ')';
};

/* "f(x, y=2)" -> {name, params:[{name, default}]}. Tam yazim "f(x)=x*2" de kabul:
   o zaman govde de doner. */
window.ufxParseSig = function (text) {
  text = String(text || '').trim();
  var m = /^([A-Za-z_][A-Za-z0-9_]*)\s*\(([^)]*)\)\s*(?:=\s*([\s\S]*))?$/.exec(text);
  if (!m) throw new Error('Imza "ad(x, y)" biciminde olmali');
  var params = [], seen = {};
  var inner = m[2].trim();
  if (inner) {
    inner.split(',').forEach(function (part) {
      var pm = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:=\s*([-+]?[0-9.,eE+-]+))?\s*$/.exec(part);
      if (!pm) throw new Error('Gecersiz parametre: "' + part.trim() + '"');
      if (seen[pm[1]]) throw new Error('Parametre iki kez yazilmis: ' + pm[1]);
      seen[pm[1]] = 1;
      var dv = null;
      if (pm[2] != null) {
        dv = Number(pm[2].replace(',', '.'));
        if (!isFinite(dv)) throw new Error(pm[1] + ' icin varsayilan deger sayi olmali');
      }
      params.push({ name: pm[1], 'default': dv });
    });
  }
  /* zorunlu parametre varsayilanli olandan sonra gelemez */
  var opt = false;
  params.forEach(function (p) {
    if (p['default'] != null) opt = true;
    else if (opt) throw new Error(p.name + ': varsayilansiz parametre, varsayilanli olanlardan once yazilmali');
  });
  return { name: m[1], params: params, body: m[3] != null ? m[3].trim() : null };
};

/* Ad kurallari (sunucu da denetler; burada anlik geri bildirim icin) */
window.ufxNameErr = function (name, kind, oldName) {
  if (!/^[A-Za-z_][A-Za-z0-9_]{0,31}$/.test(name)) return 'Gecersiz ad: harf ya da _ ile baslar, A-Z a-z 0-9 _ (en fazla 32)';
  var low = name.toLowerCase();
  if (Object.prototype.hasOwnProperty.call(window.FXFUN, low) || low === 'pi' || low === 'e' ||
      low === 'main' || low === 'base') return '"' + name + '" yerlesik bir ad; baska bir ad secin';
  if (kind === 'function' && /_(dens|cp|dvis|cond)$/i.test(name)) return 'Malzeme fonksiyonu gibi gorunuyor (_dens/_cp/_dvis/_cond ile bitmesin)';
  var U = window.USERFX, hit = null;
  ['functions', 'constants'].forEach(function (k) {
    Object.keys(U[k] || {}).forEach(function (o) {
      if (o.toLowerCase() === low && !(k === kind + 's' && oldName && o.toLowerCase() === oldName.toLowerCase())) hit = o + ' (' + (k === 'functions' ? 'fonksiyon' : 'sabit') + ')';
    });
  });
  return hit ? ('"' + hit + '" zaten tanimli') : null;
};

/* Taslak fonksiyonu GECICI olarak USERFX'e koyup cb'yi calistirir (kaydetmeden kontrol / deneme) */
window.ufxWithDraft = function (draft, cb) {
  var saveU = window.USERFX, saveC = window.FXCACHE;
  var fns = {};
  Object.keys(saveU.functions || {}).forEach(function (k) {
    var sel = window.UFX_SEL;
    if (sel && sel.kind === 'function' && sel.name && k === sel.name) return;
    fns[k] = saveU.functions[k];
  });
  if (draft) fns[draft.name] = { params: draft.params, body: draft.body, desc: '' };
  window.USERFX = { functions: fns, constants: saveU.constants || {} };
  window.FXCACHE = {};
  try { return cb(); }
  finally { window.USERFX = saveU; window.FXCACHE = saveC; }
};

/* Bir formul metni verilen adi kullaniyor mu? (fonksiyon: cagri, sabit: degisken) */
window.ufxRefers = function (src, kind, name) {
  if (!src) return false;
  var probe = '\u0001UFX\u0001';
  return window.fxRename(src, name, probe, kind === 'function' ? 'call' : '') !== String(src);
};

window.ufxUses = function (kind, name) {
  var cards = [], fns = [];
  window.allSensors().forEach(function (s) {
    if (s.expr && window.ufxRefers(s.expr, kind, name)) cards.push(s.sensor_id);
  });
  var F = window.USERFX.functions || {};
  Object.keys(F).forEach(function (k) {
    if (kind === 'function' && k === name) return;
    if (window.ufxRefers(F[k].body, kind, name)) fns.push(k);
  });
  return { cards: cards, fns: fns };
};

window.ufxUsesText = function (u) {
  var p = [];
  if (u.cards.length) p.push('kartlar: ' + u.cards.join(', '));
  if (u.fns.length) p.push('fonksiyonlar: ' + u.fns.join(', '));
  return p.length ? ('Kullanildigi yerler -- ' + p.join('; ')) : 'Henuz hicbir yerde kullanilmiyor.';
};

window.renderUfxList = function () {
  var q = (document.getElementById('ufxQ').value || '').trim().toLowerCase();
  var U = window.USERFX, sel = window.UFX_SEL || {};
  var mk = function (kind, items, box, fmt) {
    var h = '';
    items.sort(function (a, b) { return a.toLowerCase() < b.toLowerCase() ? -1 : 1; }).forEach(function (k) {
      var txt = fmt(k);
      if (q && txt.toLowerCase().indexOf(q) < 0) return;
      h += '<div class="uit' + (sel.kind === kind && sel.name === k ? ' sel' : '') + '" data-kind="' + kind +
           '" data-name="' + window.esc(k) + '" title="' + window.esc(txt) + '">' + window.esc(txt) + '</div>';
    });
    document.getElementById(box).innerHTML = h || '<div class="uempty">' + (q ? 'sonuc yok' : 'henuz yok') + '</div>';
  };
  var F = U.functions || {}, C = U.constants || {};
  mk('function', Object.keys(F), 'ufxFnList', function (k) { return window.ufxSigText(k, F[k]) + ' = ' + F[k].body; });
  mk('constant', Object.keys(C), 'ufxCoList', function (k) {
    return k + ' = ' + C[k].value + (C[k].unit ? ' ' + C[k].unit : '');
  });
};

window.ufxShow = function (which) {
  document.getElementById('ufxIntro').style.display = which ? 'none' : '';
  document.getElementById('ufxFnEd').style.display = which === 'function' ? '' : 'none';
  document.getElementById('ufxCoEd').style.display = which === 'constant' ? '' : 'none';
};

window.ufxConfirmLeave = function () {
  return !window.UFX_DIRTY || confirm('Kaydedilmemis degisiklikler var. Vazgecilsin mi?');
};

window.ufxSelect = function (kind, name, force) {
  if (!force && !window.ufxConfirmLeave()) return;
  window.UFX_SEL = { kind: kind, name: name };
  window.UFX_DIRTY = false;
  window.ufxMsg('');
  var U = window.USERFX;
  if (kind === 'function') {
    var d = name ? U.functions[name] : null;
    document.getElementById('ufxSig').value = d ? window.ufxSigText(name, d) : '';
    document.getElementById('ufxBodyTx').value = d ? d.body : '';
    document.getElementById('ufxDesc').value = d ? (d.desc || '') : '';
    document.getElementById('ufxTry').value = d ? (name + '(' + (d.params || []).filter(function (p) {
      return p['default'] == null; }).map(function () { return '1'; }).join(', ') + ')') : '';
    document.getElementById('ufxTryOut').textContent = '';
    document.getElementById('ufxUses').textContent = name ? window.ufxUsesText(window.ufxUses('function', name)) : '';
    document.getElementById('ufxDel').style.display = name ? '' : 'none';
    window.ufxRefreshPick();
    window.ufxCheck();
  } else {
    var c = name ? U.constants[name] : null;
    document.getElementById('ufxCoName').value = name || '';
    document.getElementById('ufxCoVal').value = c ? c.value : '';
    document.getElementById('ufxCoUnit').value = c ? (c.unit || '') : '';
    document.getElementById('ufxCoDesc').value = c ? (c.desc || '') : '';
    document.getElementById('ufxCoUses').textContent = name ? window.ufxUsesText(window.ufxUses('constant', name)) : '';
    document.getElementById('ufxCoDel').style.display = name ? '' : 'none';
    window.ufxCoCheck();
  }
  window.ufxShow(kind);
  window.renderUfxList();
  var f = document.getElementById(kind === 'function' ? (name ? 'ufxBodyTx' : 'ufxSig') : (name ? 'ufxCoVal' : 'ufxCoName'));
  if (f) f.focus();
};

window.ufxNew = function (kind) {
  if (!window.ufxConfirmLeave()) return;
  window.ufxSelect(kind, null, true);
  if (kind === 'function') {
    var n = 1;
    while (window.ufxNameErr('f' + n, 'function', null)) n++;
    document.getElementById('ufxSig').value = 'f' + n + '(x)';
    document.getElementById('ufxBodyTx').value = '';
    window.ufxCheck();
  }
};

window.ufxRefreshPick = function () {
  var dl = document.getElementById('ufxSensors');
  if (!dl) return;
  var ids = window.allSensors().map(function (s) { return s.sensor_id; });
  Object.keys(window.USERFX.constants || {}).forEach(function (k) { ids.push(k); });
  dl.innerHTML = ids.map(function (i) { return '<option value="' + window.esc(i) + '">'; }).join('');
};

window.ufxInsertPick = function () {
  var pk = document.getElementById('ufxPick'), ta = document.getElementById('ufxBodyTx');
  var v = (pk.value || '').trim();
  if (!v) return;
  if (!/^[A-Za-z_][A-Za-z0-9_.]*$/.test(v)) v = '[' + v + ']';
  var a = ta.selectionStart != null ? ta.selectionStart : ta.value.length;
  var b = ta.selectionEnd != null ? ta.selectionEnd : a;
  ta.value = ta.value.slice(0, a) + v + ta.value.slice(b);
  ta.focus();
  ta.selectionStart = ta.selectionEnd = a + v.length;
  pk.value = '';
  window.UFX_DIRTY = true;
  window.ufxCheck();
};

/* Editordeki fonksiyonu oku; hata varsa throw */
window.ufxReadFn = function () {
  var sig = window.ufxParseSig(document.getElementById('ufxSig').value);
  var body = sig.body != null && sig.body !== '' ? sig.body : document.getElementById('ufxBodyTx').value;
  body = String(body || '').trim().replace(/^=\s*/, '');
  return { name: sig.name, params: sig.params, body: body, desc: document.getElementById('ufxDesc').value.trim() };
};

/* Canli kontrol: imza + ad + govdenin derlenmesi (parametreler 1 sayisina baglanir) */
window.ufxCheck = function () {
  var out = document.getElementById('ufxChk');
  var set = function (t, c) { out.textContent = t; out.className = 'uchk' + (c ? ' ' + c : ''); };
  var d;
  try { d = window.ufxReadFn(); } catch (e) { set('! ' + e.message, 'bad'); return null; }
  var sel = window.UFX_SEL || {};
  var ne = window.ufxNameErr(d.name, 'function', sel.name);
  if (ne) { set('! ' + ne, 'bad'); return null; }
  if (!d.body) { set('govde bos', 'bad'); return null; }
  var res = window.ufxWithDraft(d, function () {
    try {
      window.FXBIND = null; window.FXSTACK = [];
      var call = d.name + '(' + d.params.map(function () { return '1'; }).join(',') + ')';
      var ast = window.fxParse(call);
      return { deps: window.fxDeps(ast, []) };
    } catch (e) { return { err: (e && e.message) || String(e) }; }
  });
  if (res.err) { set('! ' + res.err, 'bad'); return null; }
  var bad = window.fxBadNames(res.deps);
  if (bad.length) { set('! gecersiz ad: ' + bad.join(', '), 'bad'); return null; }
  var unused = d.params.filter(function (p) { return !window.ufxRefers(d.body, 'constant', p.name); })
                       .map(function (p) { return p.name; });
  set('tamam -- ' + (res.deps.length ? 'okudugu sensorler: ' + res.deps.join(', ') : 'sensor okumaz') +
      (unused.length ? '   (kullanilmayan parametre: ' + unused.join(', ') + ')' : ''), 'ok');
  return d;
};

window.ufxCoRead = function () {
  var raw = String(document.getElementById('ufxCoVal').value || '').trim().replace(',', '.');
  return { name: document.getElementById('ufxCoName').value.trim(), value: raw === '' ? NaN : Number(raw),
           unit: document.getElementById('ufxCoUnit').value.trim(), desc: document.getElementById('ufxCoDesc').value.trim() };
};

window.ufxCoCheck = function () {
  var out = document.getElementById('ufxCoChk');
  var set = function (t, c) { out.textContent = t; out.className = 'uchk' + (c ? ' ' + c : ''); };
  var c = window.ufxCoRead();
  if (!c.name) { set('', ''); return null; }
  var ne = window.ufxNameErr(c.name, 'constant', (window.UFX_SEL || {}).name);
  if (ne) { set('! ' + ne, 'bad'); return null; }
  if (!isFinite(c.value)) { set('! deger sayi olmali', 'bad'); return null; }
  if (window.poolFind(c.name)) {
    set('tamam -- dikkat: havuzda "' + c.name + '" adli kart da var; formullerde sabit onceliklidir', 'ok');
  } else set('tamam', 'ok');
  return c;
};

/* Deneme: taslakla derle, kullandigi sensorlerin SON degerlerini cek, hesapla */
window.ufxTryRun = function () {
  var out = document.getElementById('ufxTryOut');
  var d = window.ufxCheck();
  if (!d) { out.textContent = 'once yukaridaki hatayi duzeltin'; return Promise.resolve(); }
  var src = String(document.getElementById('ufxTry').value || '').trim().replace(/^=\s*/, '');
  if (!src) { out.textContent = 'ornek bir cagri yazin: ' + d.name + '(P1, 3)'; return Promise.resolve(); }
  var comp = window.ufxWithDraft(d, function () {
    try { window.FXBIND = null; window.FXSTACK = []; var a = window.fxParse(src); return { ast: a, deps: window.fxDeps(a, []) }; }
    catch (e) { return { err: (e && e.message) || String(e) }; }
  });
  if (comp.err) { out.textContent = '! ' + comp.err; return Promise.resolve(); }
  var plan = window.fxPlan(comp.deps);
  out.textContent = 'hesaplaniyor...';
  var fin = function (values) {
    window.fxFillValues(values, plan.order);
    var v = window.ufxWithDraft(d, function () {
      return window.fxRun(comp.ast, function (k) { return values[k]; }, null);
    });
    var used = comp.deps.map(function (k) {
      var x = values[k];
      return k + '=' + ((x == null || !isFinite(x)) ? 'bos' : window.fxNum(x));
    });
    out.textContent = '= ' + ((v == null || !isFinite(v)) ? 'bos' : window.fxNum(v)) +
                      (used.length ? '    (' + used.join(', ') + ')' : '');
  };
  if (!plan.fetch.length) { fin({}); return Promise.resolve(); }
  return fetch('/api/last?sensors=' + encodeURIComponent(plan.fetch.join(',')))
    .then(function (r) { return r.json(); })
    .then(function (j) { fin((j && j.values) || {}); })
    .catch(function (e) { out.textContent = '! ' + e.message; });
};

window.ufxPost = function (url, body, method) {
  return fetch(url, { method: method || 'POST', headers: { 'Content-Type': 'application/json' },
                      body: body == null ? undefined : JSON.stringify(body) })
    .then(function (r) {
      return r.json().catch(function () { return {}; }).then(function (j) {
        if (!r.ok) throw new Error((j && j.detail) || ('HTTP ' + r.status));
        return j;
      });
    });
};

/* Ad degisimi: kullanan kart formulleri + fonksiyon govdeleri tarayicida yeniden yazilir,
   sunucuya TEK istekte gider. Preset kartlari yalnizca bu ekranda guncellenir. */
window.ufxRenameRefs = function (kind, oldName, newName) {
  var mode = kind === 'function' ? 'call' : '';
  var cards = {}, bodies = {};
  window.allSensors().forEach(function (s) {
    if (!s.expr) return;
    var ne = window.fxRename(s.expr, oldName, newName, mode);
    if (ne === s.expr) return;
    if (window.isPresetOnly(s.sensor_id)) s.expr = ne;
    else cards[s.sensor_id] = ne;
  });
  var F = window.USERFX.functions || {};
  Object.keys(F).forEach(function (k) {
    var nb = window.fxRename(F[k].body, oldName, newName, mode);
    if (nb !== F[k].body) bodies[(kind === 'function' && k === oldName) ? newName : k] = nb;
  });
  return window.ufxPost('/api/userfx/rename', { kind: kind, old: oldName, 'new': newName,
                                               card_exprs: cards, fn_bodies: bodies })
    .then(function (j) {
      /* ekranda da hemen (WS yayinini beklemeden) */
      Object.keys(cards).forEach(function (k) { var o = window.poolFind(k); if (o) o.expr = cards[k]; });
      return j;
    });
};

window.ufxSave = function () {
  var sel = window.UFX_SEL;
  if (!sel) return Promise.resolve();
  var kind = sel.kind, d, payload, name;
  if (kind === 'function') {
    d = window.ufxCheck();
    if (!d) { window.ufxMsg('Kaydedilmedi: once hatayi duzeltin.', 'bad'); return Promise.resolve(); }
    name = d.name;
    payload = { params: d.params, body: d.body, desc: d.desc };
  } else {
    d = window.ufxCoCheck();
    if (!d) { window.ufxMsg('Kaydedilmedi: ad ve sayisal deger gerekli.', 'bad'); return Promise.resolve(); }
    name = d.name;
    payload = { value: d.value, unit: d.unit, desc: d.desc };
  }
  var chain = Promise.resolve();
  if (sel.name && sel.name !== name) {
    chain = window.ufxRenameRefs(kind, sel.name, name).then(function (j) { window.applyUserFx(j); });
  }
  return chain.then(function () {
    return window.ufxPost('/api/userfx/' + kind + '/' + encodeURIComponent(name), payload);
  }).then(function (j) {
    window.applyUserFx(j);
    window.UFX_DIRTY = false;
    window.ufxSelect(kind, j.name || name, true);
    window.ufxMsg('"' + (j.name || name) + '" kaydedildi. Tum ekranlara gonderildi.', 'ok');
  }).catch(function (e) { window.ufxMsg('HATA: ' + e.message, 'bad'); });
};

window.ufxDelete = function () {
  var sel = window.UFX_SEL;
  if (!sel || !sel.name) return Promise.resolve();
  var u = window.ufxUses(sel.kind, sel.name);
  var warn = (u.cards.length || u.fns.length) ? ('\n\nDIKKAT: ' + window.ufxUsesText(u) + '\nBunlar hata verecek.') : '';
  if (!confirm('"' + sel.name + '" SUNUCUDAN silinsin mi? Tum PC\'lerden kaybolur.' + warn)) return Promise.resolve();
  return window.ufxPost('/api/userfx/' + sel.kind + '/' + encodeURIComponent(sel.name), null, 'DELETE')
    .then(function (j) {
      window.applyUserFx(j);
      window.UFX_SEL = null; window.UFX_DIRTY = false;
      window.ufxShow(null);
      window.renderUfxList();
      window.ufxMsg('"' + sel.name + '" silindi.', 'ok');
    }).catch(function (e) { window.ufxMsg('HATA: ' + e.message, 'bad'); });
};

window.openUfx = function () {
  window.renderUfxList();
  window.ufxMsg('');
  if (!window.UFX_SEL) window.ufxShow(null);
  document.getElementById('ufxMask').style.display = 'flex';
};
window.closeUfx = function () {
  if (!window.ufxConfirmLeave()) return;
  window.UFX_DIRTY = false;
  document.getElementById('ufxMask').style.display = 'none';
};

window.initUfx = function () {
  document.getElementById('ufxQ').addEventListener('input', window.renderUfxList);
  ['ufxFnList', 'ufxCoList'].forEach(function (id) {
    document.getElementById(id).addEventListener('click', function (e) {
      var it = e.target.closest('.uit');
      if (it) window.ufxSelect(it.getAttribute('data-kind'), it.getAttribute('data-name'));
    });
  });
  var tmr = null;
  var onFn = function () { window.UFX_DIRTY = true; clearTimeout(tmr); tmr = setTimeout(window.ufxCheck, 200); };
  ['ufxSig', 'ufxBodyTx', 'ufxDesc'].forEach(function (id) { document.getElementById(id).addEventListener('input', onFn); });
  ['ufxCoName', 'ufxCoVal', 'ufxCoUnit', 'ufxCoDesc'].forEach(function (id) {
    document.getElementById(id).addEventListener('input', function () { window.UFX_DIRTY = true; window.ufxCoCheck(); });
  });
  document.getElementById('ufxTry').addEventListener('keydown', function (e) { if (e.key === 'Enter') window.ufxTryRun(); });
  document.getElementById('ufxPick').addEventListener('keydown', function (e) { if (e.key === 'Enter') window.ufxInsertPick(); });
  fetch('/api/userfx').then(function (r) { return r.json(); })
    .then(function (j) { window.applyUserFx(j); })
    .catch(function () {});
};

/* ======================================================================================
   13b-3) ADS (Beckhoff TwinCAT) PENCERESI  --  SALT OKUMA
   --------------------------------------------------------------------------------------
   PLC'ler ve degiskenler sunucuda (ads.json). Sunucu her PLC'yi rate_ms'de bir toplu
   okur ve RAM'de tutar; kartlar NICK.alias adiyla (PLC.XYZSD) grafikte ve formulde
   kullanilir. Bu pencere yalnizca yapilandirma + canli durum gosterir. YAZMA YOK.
   ====================================================================================== */
window.ADSINFO = { nicks: [], vars: [] };      /* WS 'ads' -> kart etiketleri ve ad kontrolu */
window.ADS_TIMER = null;

window.applyAdsInfo = function (msg) {
  window.ADSINFO = { nicks: (msg && msg.nicks) || [], vars: (msg && msg.vars) || [] };
  window.FXCACHE = {};
  if (window.CHARTS && window.CHARTS.length) window.renderPool(true);
};

window.adsMsg = function (txt, cls) {
  var m = document.getElementById('adsMsg');
  m.textContent = txt || '';
  m.className = cls || '';
};

window.adsPlcRow = function (p) {
  p = p || {};
  var tr = document.createElement('tr');
  tr.className = 'aplc';
  tr.innerHTML =
    '<td><input class="anick" type="text" maxlength="24" spellcheck="false" placeholder="PLC"></td>' +
    '<td><input class="anetid" type="text" spellcheck="false" placeholder="169.254.108.133.1.1"></td>' +
    '<td><input class="aport" type="number" min="1" max="65535" list="adsPorts" placeholder="851"></td>' +
    '<td><input class="aip" type="text" spellcheck="false" placeholder="(bos: router)"></td>' +
    '<td><input class="arate" type="number" min="20" max="60000" step="10" placeholder="100"></td>' +
    '<td><input class="awin" type="number" min="1" max="1440" placeholder="120"></td>' +
    '<td class="ast">&mdash;</td>' +
    '<td class="aact"><button class="btn sm atest" title="Baglan, PLC durumunu ve bu PLC\'nin sembollerini oku (yazmaz)">Test</button> ' +
    '<button class="btn sm adel" title="Sil">&#10005;</button></td>';
  tr.querySelector('.anick').value = p.nick || '';
  tr.querySelector('.anetid').value = p.netid || '';
  tr.querySelector('.aport').value = p.port || 851;
  tr.querySelector('.aip').value = p.ip || '';
  tr.querySelector('.arate').value = p.rate_ms || 100;
  tr.querySelector('.awin').value = p.window_min || 120;
  tr.querySelector('.adel').onclick = function () { tr.remove(); window.adsSyncPlcSelects(); };
  tr.querySelector('.atest').onclick = function () { window.adsTestPlc(tr); };
  tr.querySelector('.anick').addEventListener('input', window.adsSyncPlcSelects);
  document.getElementById('adsPlcBody').appendChild(tr);
  return tr;
};

window.adsVarRow = function (v) {
  v = v || {};
  var tr = document.createElement('tr');
  tr.className = 'avar';
  tr.innerHTML =
    '<td><select class="aplcsel"></select></td>' +
    '<td><input class="aalias" type="text" maxlength="32" spellcheck="false" placeholder="XYZSD"></td>' +
    '<td><input class="asym" type="text" spellcheck="false" placeholder="MAIN.fTemp"></td>' +
    '<td class="aval">&mdash;</td>' +
    '<td class="aact"><button class="btn sm atest" title="Bu sembolu oku (yazmaz)">Test</button> ' +
    '<button class="btn sm aadd" title="Kaydedilmis degiskeni sol panele kart olarak ekle">+ Kart</button> ' +
    '<button class="btn sm adel" title="Sil">&#10005;</button></td>';
  tr.querySelector('.aalias').value = v.alias || '';
  tr.querySelector('.asym').value = v.symbol || '';
  tr._plc = v.plc || '';
  tr.querySelector('.adel').onclick = function () { tr.remove(); };
  tr.querySelector('.atest').onclick = function () { window.adsTestVar(tr); };
  tr.querySelector('.aadd').onclick = function () { window.adsAddCard(tr); };
  document.getElementById('adsVarBody').appendChild(tr);
  window.adsSyncPlcSelects();
  return tr;
};

window.adsPlcNicks = function () {
  return Array.prototype.map.call(document.querySelectorAll('#adsPlcBody .anick'), function (i) {
    return i.value.trim();
  }).filter(Boolean);
};

window.adsSyncPlcSelects = function () {
  var nicks = window.adsPlcNicks();
  document.querySelectorAll('#adsVarBody .avar').forEach(function (tr) {
    var sel = tr.querySelector('.aplcsel');
    var cur = sel.value || tr._plc || nicks[0] || '';
    sel.innerHTML = nicks.map(function (n) { return '<option>' + window.esc(n) + '</option>'; }).join('') +
      (cur && nicks.indexOf(cur) < 0 ? '<option>' + window.esc(cur) + '</option>' : '');
    sel.value = cur;
    tr._plc = cur;
  });
};

window.adsReadPlc = function (tr) {
  return { nick: tr.querySelector('.anick').value.trim(), netid: tr.querySelector('.anetid').value.trim(),
           port: Number(tr.querySelector('.aport').value) || 851, ip: tr.querySelector('.aip').value.trim(),
           rate_ms: Number(tr.querySelector('.arate').value) || 100,
           window_min: Number(tr.querySelector('.awin').value) || 120 };
};
window.adsReadVar = function (tr) {
  return { plc: tr.querySelector('.aplcsel').value, alias: tr.querySelector('.aalias').value.trim(),
           symbol: tr.querySelector('.asym').value.trim() };
};
window.adsCollect = function () {
  return { plcs: Array.prototype.map.call(document.querySelectorAll('#adsPlcBody .aplc'), window.adsReadPlc),
           vars: Array.prototype.map.call(document.querySelectorAll('#adsVarBody .avar'), window.adsReadVar) };
};

window.adsFill = function (j) {
  document.getElementById('adsPlcBody').innerHTML = '';
  document.getElementById('adsVarBody').innerHTML = '';
  (j.plcs || []).forEach(window.adsPlcRow);
  (j.vars || []).forEach(window.adsVarRow);
  window.ADS_SAVED = JSON.stringify({ plcs: j.plcs || [], vars: j.vars || [] });
  window.adsPaint(j.status || []);
};

window.adsFmt = function (v) {
  if (v == null) return '\u2014';
  return typeof v === 'number' ? window.fxNum(v) : String(v);
};

/* Kayitli yapilandirmanin canli durumu (saniyede bir) */
window.adsPaint = function (plcs) {
  var byNick = {};
  (plcs || []).forEach(function (s) { byNick[s.nick.toLowerCase()] = s; });
  document.querySelectorAll('#adsPlcBody .aplc').forEach(function (tr) {
    if (tr._tested && Date.now() - tr._tested < 8000) return;      /* Test sonucu bir sure kalsin */
    var s = byNick[tr.querySelector('.anick').value.trim().toLowerCase()];
    var td = tr.querySelector('.ast');
    if (!s) { td.innerHTML = '<span class="adim">kaydedilmedi</span>'; td.title = ''; return; }
    if (s.connected) {
      td.innerHTML = '<span class="' + (s.state === 5 ? 'aok' : 'awarn') + '">&#9679; ' + window.esc(s.state_name || '?') +
        '</span> <span class="adim">' + (s.rate_ms_actual != null ? s.rate_ms_actual + ' ms' : '') +
        (s.mock ? ' (deneme)' : '') + '</span>';
      td.title = s.samples + ' / ' + s.capacity + ' ornek RAM\'de';
    } else {
      td.innerHTML = '<span class="abad">&#9679; baglanti yok</span>';
      td.title = (s.error || '') + (s.hint ? '\n\n' + s.hint : '');
    }
  });
  document.querySelectorAll('#adsVarBody .avar').forEach(function (tr) {
    if (tr._tested && Date.now() - tr._tested < 8000) return;
    var d = window.adsReadVar(tr), s = byNick[(d.plc || '').toLowerCase()];
    var td = tr.querySelector('.aval');
    if (!s || !s.values || !(d.alias in s.values)) { td.innerHTML = '<span class="adim">&mdash;</span>'; td.title = ''; return; }
    var bad = (s.bad || {})[d.symbol];
    if (bad) {
      td.innerHTML = '<span class="abad">hata</span>';
      td.title = bad.error + (bad.hint ? '\n\n' + bad.hint : '');
    } else {
      td.textContent = window.adsFmt(s.values[d.alias]);
      td.title = '';
    }
  });
  var err = (plcs || []).filter(function (s) { return !s.connected && s.error; })[0];
  document.getElementById('adsHint').textContent = err ? (err.nick + ': ' + err.error + (err.hint ? '  \u2192  ' + err.hint : '')) : '';
};

window.adsPoll = function () {
  fetch('/api/ads/status').then(function (r) { return r.json(); })
    .then(function (j) { window.adsPaint(j.plcs || []); }).catch(function () {});
};

window.adsShowTest = function (td, res) {
  if (res.ok) {
    td.innerHTML = '<span class="' + (res.state === 5 ? 'aok' : 'awarn') + '">&#10003; ' + window.esc(res.state_name || '') + '</span>';
    td.title = res.warning || '';
  } else {
    td.innerHTML = '<span class="abad">&#10007; ' + window.esc(String(res.error || '').slice(0, 60)) + '</span>';
    td.title = (res.error || '') + (res.hint ? '\n\n' + res.hint : '');
  }
};

window.adsTest = function (plc, symbols) {
  return fetch('/api/ads/test', { method: 'POST', headers: { 'Content-Type': 'application/json' },
                                  body: JSON.stringify({ plc: plc, symbols: symbols }) })
    .then(function (r) { return r.json(); });
};

window.adsShowSym = function (tr, r) {
  var td = tr.querySelector('.aval');
  tr._tested = Date.now();
  if (!r) { td.innerHTML = '<span class="adim">?</span>'; return; }
  if (r.ok) {
    td.innerHTML = '<span class="aok">' + window.esc(window.adsFmt(r.value)) + '</span> <span class="adim">' + window.esc(r.type || '') + '</span>';
    td.title = '';
  } else {
    td.innerHTML = '<span class="abad">&#10007; bulunamadi</span>';
    td.title = r.error + (r.hint ? '\n\n' + r.hint : '');
  }
};

window.adsTestPlc = function (tr) {
  var plc = window.adsReadPlc(tr);
  var rows = Array.prototype.filter.call(document.querySelectorAll('#adsVarBody .avar'), function (v) {
    return window.adsReadVar(v).plc.toLowerCase() === plc.nick.toLowerCase() && window.adsReadVar(v).symbol;
  });
  var td = tr.querySelector('.ast');
  tr._tested = Date.now();
  td.innerHTML = '<span class="adim">deneniyor...</span>';
  return window.adsTest(plc, rows.map(function (v) { return window.adsReadVar(v).symbol; })).then(function (res) {
    tr._tested = Date.now();
    window.adsShowTest(td, res);
    rows.forEach(function (v) { window.adsShowSym(v, (res.symbols || {})[window.adsReadVar(v).symbol]); });
    window.adsMsg(res.ok ? (plc.nick + ': baglanti tamam' + (res.warning ? ' -- ' + res.warning : '')) :
                  (plc.nick + ': ' + res.error + (res.hint ? '  \u2192  ' + res.hint : '')), res.ok ? 'ok' : 'bad');
  }).catch(function (e) { window.adsMsg('HATA: ' + e.message, 'bad'); });
};

window.adsTestVar = function (tr) {
  var d = window.adsReadVar(tr);
  var ptr = Array.prototype.filter.call(document.querySelectorAll('#adsPlcBody .aplc'), function (p) {
    return p.querySelector('.anick').value.trim().toLowerCase() === (d.plc || '').toLowerCase();
  })[0];
  if (!ptr) { window.adsMsg('Once bir PLC ekleyin.', 'bad'); return Promise.resolve(); }
  if (!d.symbol) { window.adsMsg('ADS sembol yolu bos.', 'bad'); return Promise.resolve(); }
  tr._tested = Date.now();
  tr.querySelector('.aval').innerHTML = '<span class="adim">...</span>';
  return window.adsTest(window.adsReadPlc(ptr), [d.symbol]).then(function (res) {
    if (!res.ok) {
      tr._tested = Date.now();
      tr.querySelector('.aval').innerHTML = '<span class="abad">&#10007; PLC</span>';
      tr.querySelector('.aval').title = res.error + (res.hint ? '\n\n' + res.hint : '');
      window.adsMsg(d.plc + ': ' + res.error + (res.hint ? '  \u2192  ' + res.hint : ''), 'bad');
      return;
    }
    var r = (res.symbols || {})[d.symbol];
    window.adsShowSym(tr, r);
    window.adsMsg(r && r.ok ? (d.symbol + ' = ' + window.adsFmt(r.value)) :
                  (d.symbol + ': ' + (r ? r.error + (r.hint ? '  \u2192  ' + r.hint : '') : '?')), r && r.ok ? 'ok' : 'bad');
  }).catch(function (e) { window.adsMsg('HATA: ' + e.message, 'bad'); });
};

window.adsDirty = function () {
  return JSON.stringify(window.adsCollect()) !== JSON.stringify(JSON.parse(window.ADS_SAVED || '{"plcs":[],"vars":[]}'));
};

window.adsAddCard = function (tr) {
  var d = window.adsReadVar(tr);
  if (window.adsDirty()) { window.adsMsg('Once Kaydet: kart yalnizca kayitli degiskenden eklenir.', 'bad'); return Promise.resolve(); }
  var sid = d.plc + '.' + d.alias;
  return fetch('/api/webhook/sensor?manual=1&src=' + encodeURIComponent(d.plc) + '&influx_name=' + encodeURIComponent(d.alias) +
               '&name=' + encodeURIComponent(d.alias))
    .then(function (r) { return r.json().then(function (j) { if (!r.ok) throw new Error(j.detail || r.status); return j; }); })
    .then(function () {
      window.adsMsg(sid + ' sol panele eklendi. Grafige surukleyin ya da formulde ' + sid + ' yazin.', 'ok');
      return fetch('/api/sensors').then(function (r) { return r.json(); })
        .then(function (j) { if (j && j.sensors) window.applyPool(j.sensors); });
    }).catch(function (e) { window.adsMsg('HATA: ' + e.message, 'bad'); });
};

window.adsSave = function () {
  var body = window.adsCollect();
  body.vars = body.vars.filter(function (v) { return v.alias || v.symbol; });
  return fetch('/api/ads', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) })
    .then(function (r) { return r.json().then(function (j) { if (!r.ok) throw new Error(j.detail || ('HTTP ' + r.status)); return j; }); })
    .then(function (j) {
      window.adsFill(j);
      window.applyAdsInfo({ nicks: (j.plcs || []).map(function (p) { return p.nick; }),
                            vars: (j.vars || []).map(function (v) { return v.plc + '.' + v.alias; }) });
      window.adsMsg('Kaydedildi. Sunucu okumaya basladi.', 'ok');
    }).catch(function (e) { window.adsMsg('HATA: ' + e.message, 'bad'); });
};

window.openAds = function () {
  window.adsMsg('');
  document.getElementById('adsHint').textContent = '';
  return fetch('/api/ads').then(function (r) { return r.json(); }).then(function (j) {
    window.adsFill(j);
    document.getElementById('adsMask').style.display = 'flex';
    clearInterval(window.ADS_TIMER);
    window.ADS_TIMER = setInterval(window.adsPoll, 1000);
  }).catch(function (e) { window.showError('ADS ayarlari okunamadi: ' + e.message); });
};
window.closeAds = function () {
  if (window.adsDirty() && !confirm('Kaydedilmemis ADS degisiklikleri var. Kapatilsin mi?')) return;
  clearInterval(window.ADS_TIMER);
  document.getElementById('adsMask').style.display = 'none';
};

window.initAds = function () {
  fetch('/api/ads').then(function (r) { return r.json(); }).then(function (j) {
    window.applyAdsInfo({ nicks: (j.plcs || []).map(function (p) { return p.nick; }),
                          vars: (j.vars || []).map(function (v) { return v.plc + '.' + v.alias; }) });
  }).catch(function () {});
};

/* ======================================================================================
   13c) FORMUL YARDIMI
   --------------------------------------------------------------------------------------
   FXDOC her formul fonksiyonunu anlatir. Yeni bir FXFUN eklenince buraya da bir satir
   eklenmeli: test_help.js FXFUN'daki HER adin burada oldugunu denetler.
   [grup, imza, aciklama, birim / parametre, ornek]
   ====================================================================================== */
window.FXDOC = [
  ['Matematik', 'sqrt(x)', 'Karekök', 'x ≥ 0', '=sqrt(P1)'],
  ['Matematik', 'abs(x)', 'Mutlak değer', '', '=abs(P1 - P2)'],
  ['Matematik', 'sign(x)', 'İşaret: -1, 0 ya da 1', '', '=sign(Q1)'],
  ['Matematik', 'exp(x)', 'e üzeri x', '', '=exp(0.1*T1)'],
  ['Matematik', 'ln(x)', 'Doğal logaritma', 'x > 0', '=ln(P1)'],
  ['Matematik', 'log(x [, taban])', 'Logaritma; taban verilmezse 10', 'x > 0', '=log(P1, 2)'],
  ['Matematik', 'log10(x)', '10 tabanında logaritma', 'x > 0', '=log10(P1)'],
  ['Matematik', 'log2(x)', '2 tabanında logaritma', 'x > 0', '=log2(N1)'],
  ['Matematik', 'pow(x, y)', 'x üzeri y (x^y ile aynı)', '', '=pow(Q1, 2)'],
  ['Matematik', 'mod(x, y)', 'Bölümden kalan; y = 0 ise boş', '', '=mod(N1, 60)'],
  ['Matematik', 'hypot(a, b, ...)', 'Karelerin toplamının karekökü', '', '=hypot(Vx, Vy, Vz)'],
  ['Matematik', 'round(x [, basamak])', 'Yuvarla; basamak 0..10 (varsayılan 0)', '', '=round(P1, 2)'],
  ['Matematik', 'floor(x)', 'Aşağı yuvarla', '', '=floor(T1)'],
  ['Matematik', 'ceil(x)', 'Yukarı yuvarla', '', '=ceil(T1)'],
  ['Matematik', 'trunc(x)', 'Ondalık kısmı at (sıfıra doğru)', '', '=trunc(T1)'],
  ['Matematik', 'clamp(x, alt, üst)', 'x\'i [alt, üst] aralığına sıkıştır', '', '=clamp(P1, 0, 250)'],
  ['Matematik', 'deg(x)', 'Radyan → derece', 'x: rad', '=deg(atan2(Vy, Vx))'],
  ['Matematik', 'rad(x)', 'Derece → radyan', 'x: derece', '=sin(rad(A1))'],
  ['Trigonometri', 'sin(x)', 'Sinüs', 'x: radyan', '=sin(rad(A1))'],
  ['Trigonometri', 'cos(x)', 'Kosinüs', 'x: radyan', '=cos(rad(A1))'],
  ['Trigonometri', 'tan(x)', 'Tanjant', 'x: radyan', '=tan(rad(A1))'],
  ['Trigonometri', 'asin(x)', 'Ters sinüs; sonuç radyan', '-1 ≤ x ≤ 1', '=deg(asin(R1))'],
  ['Trigonometri', 'acos(x)', 'Ters kosinüs; sonuç radyan', '-1 ≤ x ≤ 1', '=deg(acos(R1))'],
  ['Trigonometri', 'atan(x)', 'Ters tanjant; sonuç radyan', '', '=deg(atan(R1))'],
  ['Trigonometri', 'atan2(y, x)', 'Açı (dört bölge); sonuç radyan', '', '=deg(atan2(Vy, Vx))'],
  ['İstatistik', 'min(a, b, ...)', 'En küçük (aynı andaki değerler)', '', '=min(T1, T2, T3)'],
  ['İstatistik', 'max(a, b, ...)', 'En büyük (aynı andaki değerler)', '', '=max(T1, T2, T3)'],
  ['İstatistik', 'sum(a, b, ...)', 'Toplam', '', '=sum(Q1, Q2)'],
  ['İstatistik', 'avg(a, b, ...)', 'Ortalama (mean ile aynı)', '', '=avg(T1, T2, T3)'],
  ['İstatistik', 'mean(a, b, ...)', 'Ortalama (avg ile aynı)', '', '=mean(T1, T2)'],
  ['Mantık', 'if(koşul, doğruysa, yanlışsa)', 'Koşul 0 değilse 2., 0 ise 3. argüman', 'koşul: < > <= >= == !=', '=if(P1 > 200, 1, 0)'],
  ['Mantık', 'coalesce(a, b, ...)', 'Boş olmayan ilk değer (yedek sensör)', '', '=coalesce(P1, P1_yedek)'],
  ['Filtre / zaman', 'ma(x, n)', 'Hareketli ortalama: son n ÖRNEK. Pencere dolana kadar boş', 'n: örnek sayısı (grafikte 1 kova, alarmda 1 yoklama)', '=ma(P1, 10)'],
  ['Filtre / zaman', 'lpf(x, τ)', 'Alçak geçiren (1. derece RC): gürültüyü yumuşatır. Kesim frekansı 1/(2πτ)', 'τ: saniye', '=lpf(P1, 5)'],
  ['Filtre / zaman', 'hpf(x, τ)', 'Yüksek geçiren: yavaş kaymayı/ofseti atar, hızlı değişimi gösterir', 'τ: saniye', '=hpf(P1, 30)'],
  ['Filtre / zaman', 'median(x, n)', 'Ortanca: son n örneğin ortancası; tekil sıçramaları (spike) siler', 'n: örnek sayısı (tek sayı önerilir)', '=median(P1, 5)'],
  ['Filtre / zaman', 'deriv(x)', 'Değişim hızı (türev)', 'sonuç: x birimi / saniye', '=lpf(deriv(P1), 5) * 60'],
  ['Soğutucu', 'r1233zde_satTemp(P)', 'R1233zd(E) doyma sıcaklığı (sıvı = buhar). CoolProp tablosu, çevrimdışı', 'P: bar MUTLAK → °C. Aralık 0,01 .. 35,83 bar', '=r1233zde_satTemp(P1 + 1.01325)'],
  ['Soğutucu', 'r1233zde_satPre(T)', 'R1233zd(E) doyma basıncı', 'T: °C → bar MUTLAK. Aralık -64,1 .. 165,7 °C', '=r1233zde_satPre(T1)'],
  ['Malzeme', 'AD_dens(x)', 'Yoğunluk; "Malzemeler" penceresindeki tablodan ara değer', 'x: °C → kg/m3', '=SU_dens(T1)'],
  ['Malzeme', 'AD_cp(x)', 'Özgül ısı', 'x: °C → J/kg·K', '=SU_cp(T1)'],
  ['Malzeme', 'AD_dvis(x)', 'Dinamik viskozite', 'x: °C → Pa·s', '=SU_dvis(T1)'],
  ['Malzeme', 'AD_cond(x)', 'Isıl iletkenlik', 'x: °C → W/m·K', '=SU_cond(T1)']
];

window.HELP_RULES =
  '<h4>Yazım kuralları</h4><ul class="rules">' +
  '<li>Formül <code>=</code> ile başlar. Düz ad yazılırsa (<code>P1</code>) kart o InfluxDB alanını izler.</li>' +
  '<li>İşlemler: <code>+ - * / %</code>, üs <code>^</code> ya da <code>**</code>, parantez. Karşılaştırma ' +
    '<code>&lt; &gt; &lt;= &gt;= == !=</code> sonucu 1 / 0.</li>' +
  '<li>Sensör adı doğrudan yazılır: <code>P1</code>. Özel karakterli ad köşeli parantezle: <code>[YAG-SIC]</code>. ' +
    'Havuzda kartı olmayan ad da kullanılabilir; InfluxDB\'den okunur.</li>' +
  '<li><b>Birden fazla veritabanı:</b> <code>TAKMA_AD.alan</code> o bağlantıdan okur (<code>LCS10.AKS</code>, ' +
    '<code>ACM.T3</code>). Önek yoksa ya da <code>main.</code> / <code>base.</code> ise main bağlantı. ' +
    'Bağlantılar Ayarlar penceresinde tanımlanır. Ad o bağlantıda yoksa kartın altında uyarı çıkar.</li>' +
  '<li><b>Beckhoff ADS:</b> <b>ADS</b> penceresinde tanımlanan PLC değişkenleri <code>PLC.AD</code> adıyla ' +
    'okunur (<code>=PLC.XYZSD * 2</code>). Sunucu RAM\'de tutar; PLC\'ye yazılmaz.</li>' +
  '<li><b>Kendi fonksiyonların:</b> üst çubuktaki <b>ƒ Formüller</b> penceresinde <code>f(x, y=2) = x + y*x - g(y)</code> ' +
    've sabitler (<code>K_POMPA = 0.5</code>) tanımlanır; her formülde <code>=f(P1, 3)</code> diye çağrılır. ' +
    'Sabiti değiştirmek onu kullanan tüm kartları hemen günceller.</li>' +
  '<li>Hesap kartları <code>CALC_&lt;AD&gt;</code> adıyla başka formüllerde kullanılır; kart adı değişince her yerde güncellenir.</li>' +
  '<li>Sabitler: <code>pi</code>, <code>e</code>. Fonksiyon adlarında büyük/küçük harf önemsiz.</li>' +
  '<li><b>Boş değer:</b> girdilerden biri boşsa (veri yok, aralık dışı, 0\'a bölme) sonuç boştur; ' +
    '<code>coalesce</code> ve <code>if</code> hariç.</li>' +
  '<li><b>Birim dönüşümü yapılmaz:</b> fonksiyon hangi birimi istiyorsa o birimde verin ' +
    '(ör. gösterge basıncı için <code>P1 + 1.01325</code>).</li>' +
  '<li>Grafikte filtreler yalnızca görünen aralıkta hesaplanır: sol başta yaklaşık 3τ boyunca oturmamış görünebilir.</li>' +
  '</ul>';

window.renderHelp = function () {
  var box = document.getElementById('helpBody');
  if (!box) return;
  var q = (document.getElementById('helpQ').value || '').trim().toLowerCase();
  var groups = {}, order = [];
  window.FXDOC.forEach(function (d) {
    if (q && (d.join(' ').toLowerCase().indexOf(q) < 0)) return;
    if (!groups[d[0]]) { groups[d[0]] = []; order.push(d[0]); }
    groups[d[0]].push(d);
  });
  var h = q ? '' : window.HELP_RULES;
  order.forEach(function (g) {
    h += '<h4>' + window.esc(g) + '</h4><table>';
    groups[g].forEach(function (d) {
      h += '<tr><td class="sig"><code>' + window.esc(d[1]) + '</code></td><td>' + window.esc(d[2]) +
           '</td><td class="un">' + window.esc(d[3]) + '</td><td class="ex"><code>' + window.esc(d[4]) + '</code></td></tr>';
    });
    h += '</table>';
    if (g === 'Malzeme') {
      var mats = Object.keys(window.MATERIALS || {});
      h += '<div class="ex" style="margin-top:4px">AD yerine malzeme adı yazılır. Kayıtlı malzemeler: ' +
           (mats.length ? mats.map(function (m) { return '<code>' + window.esc(m) + '</code>'; }).join(' ') : 'henüz yok') +
           '. Tablo aralığı dışında sonuç boştur.</div>';
    }
  });
  var U = window.USERFX || {}, uh = '';
  Object.keys(U.functions || {}).sort().forEach(function (k) {
    var d = U.functions[k], sig = window.ufxSigText(k, d);
    if (q && (sig + ' ' + d.body + ' ' + (d.desc || '')).toLowerCase().indexOf(q) < 0) return;
    uh += '<tr><td class="sig"><code>' + window.esc(sig) + '</code></td><td>' + window.esc(d.desc || '') +
          '</td><td class="un"></td><td class="ex"><code>= ' + window.esc(d.body) + '</code></td></tr>';
  });
  Object.keys(U.constants || {}).sort().forEach(function (k) {
    var c = U.constants[k];
    if (q && (k + ' ' + (c.desc || '') + ' ' + (c.unit || '')).toLowerCase().indexOf(q) < 0) return;
    uh += '<tr><td class="sig"><code>' + window.esc(k) + '</code></td><td>' + window.esc(c.desc || 'sabit') +
          '</td><td class="un">' + window.esc(c.unit || '') + '</td><td class="ex"><code>' + window.esc(String(c.value)) + '</code></td></tr>';
  });
  if (uh) { h += '<h4>Kullanıcı tanımlı (ƒ Formüller)</h4><table>' + uh + '</table>'; order.push('ufx'); }
  if (!order.length) h += '<div class="ex" style="margin-top:12px">"' + window.esc(q) + '" için sonuç yok.</div>';
  box.innerHTML = h;
};

window.openHelp = function () {
  window.renderHelp();
  document.getElementById('helpMask').style.display = 'flex';
  var q = document.getElementById('helpQ');
  if (q) q.focus();
};
window.closeHelp = function () { document.getElementById('helpMask').style.display = 'none'; };

/* ======================================================================================
   14) SETTINGS MODAL
   ====================================================================================== */
window.CONNS = [];          /* /api/config -> connections (sifresiz). Kart etiketleri ve ad kontrolu icin */

window.loadConns = function () {
  return fetch('/api/config').then(function (r) { return r.json(); }).then(function (c) {
    window.CONNS = c.connections || [];
    window.POOLSIG = '';                       /* kart etiketleri yeniden cizilsin */
    window.renderPool(true);
    return c;
  }).catch(function () {});
};

/* 'LCS10.AKS' -> 'LCS10'; main ya da tanimsiz onek -> '' */
window.connOf = function (sid) {
  var i = String(sid || '').indexOf('.');
  if (i <= 0) return '';
  var head = sid.slice(0, i).toLowerCase();
  if (head === 'main' || head === 'base') return 'main';
  var an = (window.ADSINFO && window.ADSINFO.nicks) || [];
  for (var a = 0; a < an.length; a++) if (an[a].toLowerCase() === head) return an[a];
  for (var k = 0; k < window.CONNS.length; k++) {
    var c = window.CONNS[k];
    if (c.nick && c.nick.toLowerCase() === head) return c.main ? 'main' : c.nick;
  }
  return '';
};

window.connRowHtml = function () {
  return '<div class="crow">' +
      '<label class="mainsel"><input type="radio" name="connMain" class="cmain"> main</label>' +
      '<label>Takma ad<input class="cnick" type="text" maxlength="24" spellcheck="false" placeholder="ör. LCS10 (main icin istege bagli)"></label>' +
      '<label class="narrow">Tur<select class="ckind"><option value="influx1">Influx 1</option><option value="influx2">Influx 2</option></select></label>' +
      '<button class="btn sm cdel" title="Bu baglantiyi sil">&#10005;</button>' +
    '</div>' +
    '<div class="crow">' +
      '<label>Adres<input class="curl" type="text" spellcheck="false" placeholder="http://10.10.2.6:8086"></label>' +
      '<label class="narrow"><span class="dblab">Veritabani</span><input class="cdb" type="text" spellcheck="false" placeholder="lc_100"></label>' +
      '<label class="narrow">Measurement<input class="cmeas" type="text" spellcheck="false" placeholder="telemetry"></label>' +
    '</div>' +
    '<div class="crow">' +
      '<label class="v1">Kullanici<input class="cuser" type="text" autocomplete="off"></label>' +
      '<label class="v1">Sifre<input class="cpass" type="password" autocomplete="new-password"></label>' +
      '<label class="v2">Token<input class="ctok" type="password" autocomplete="new-password"></label>' +
      '<button class="btn sm ctbtn">Test et</button><span class="ctest"></span>' +
    '</div>';
};

window.syncConnRow = function (row) {
  var v2 = row.querySelector('.ckind').value === 'influx2';
  Array.prototype.forEach.call(row.querySelectorAll('.v1'), function (e) { e.style.display = v2 ? 'none' : ''; });
  Array.prototype.forEach.call(row.querySelectorAll('.v2'), function (e) { e.style.display = v2 ? '' : 'none'; });
  row.querySelector('.dblab').textContent = v2 ? 'Bucket' : 'Veritabani';
  row.classList.toggle('ismain', row.querySelector('.cmain').checked);
};

window.addConnRow = function (c) {
  c = c || { kind: 'influx1', measurement: 'telemetry' };
  var list = document.getElementById('connList');
  var row = document.createElement('div');
  row.className = 'conn';
  row.innerHTML = window.connRowHtml();
  var q = function (k) { return row.querySelector(k); };
  q('.cmain').checked = !!c.main;
  q('.cnick').value = c.nick || '';
  q('.ckind').value = c.kind === 'influx2' ? 'influx2' : 'influx1';
  q('.curl').value = c.url || '';
  q('.cdb').value = c.db || '';
  q('.cmeas').value = c.measurement || 'telemetry';
  q('.cuser').value = c.username || '';
  row._had = { password: !!c.has_password, token: !!c.has_token };
  q('.cpass').placeholder = c.has_password ? '(kayitli - degistirmek icin yazin)' : '';
  q('.ctok').placeholder = c.has_token ? '(kayitli - degistirmek icin yazin)' : 'Influx 2 API token';
  q('.ckind').addEventListener('change', function () { window.syncConnRow(row); });
  q('.cmain').addEventListener('change', function () {
    Array.prototype.forEach.call(list.querySelectorAll('.conn'), window.syncConnRow);
  });
  q('.cdel').addEventListener('click', function () {
    if (q('.cmain').checked) { window.connMsg('main baglanti silinemez; once baska birini main yapin.', 'bad'); return; }
    row.remove();
  });
  q('.ctbtn').addEventListener('click', function () { window.testConnRow(row); });
  list.appendChild(row);
  window.syncConnRow(row);
  return row;
};

window.readConnRow = function (row) {
  var q = function (k) { return row.querySelector(k); };
  var c = {
    main: q('.cmain').checked, nick: q('.cnick').value.trim(), kind: q('.ckind').value,
    url: q('.curl').value.trim(), db: q('.cdb').value.trim(),
    measurement: q('.cmeas').value.trim() || 'telemetry',
    username: q('.cuser').value, password: q('.cpass').value, token: q('.ctok').value
  };
  return c;
};

window.testConnRow = function (row) {
  var out = row.querySelector('.ctest');
  out.className = 'ctest'; out.textContent = 'deneniyor...';
  fetch('/api/connections/test', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(window.readConnRow(row))
  }).then(function (r) { return r.json(); }).then(function (j) {
    if (j.ok) {
      out.className = 'ctest ' + (j.warning ? 'warn' : 'ok');
      out.textContent = 'OK' + (j.version ? ' (InfluxDB ' + j.version + ')' : '') + (j.warning ? ' - ' + j.warning : '');
    } else {
      out.className = 'ctest bad';
      out.textContent = 'HATA: ' + (j.error || 'bilinmeyen');
    }
  }).catch(function (e) { out.className = 'ctest bad'; out.textContent = 'HATA: ' + e.message; });
};

window.connMsg = function (t, cls) {
  var m = document.getElementById('mmsg');
  m.style.color = cls === 'bad' ? 'var(--bad)' : (cls === 'ok' ? 'var(--ok)' : 'var(--dim)');
  m.textContent = t;
};

window.openSettings = function () {
  fetch('/api/config').then(function (r) { return r.json(); }).then(function (c) {
    var list = document.getElementById('connList');
    list.innerHTML = '';
    (c.connections || []).forEach(function (x) { window.addConnRow(x); });
    if (!list.children.length) window.addConnRow({ main: true });
    document.getElementById('cfgRefresh').value = c.refresh_ms || 1000;
    document.getElementById('cfgVol').value = Math.round(window.ALARM_VOL * 100);
    window.connMsg('');
    document.getElementById('mask').style.display = 'flex';
  }).catch(function (e) { window.showError('Ayarlar okunamadi: ' + e.message); });
};

window.closeSettings = function () { document.getElementById('mask').style.display = 'none'; };

window.collectSettings = function () {
  var rows = document.querySelectorAll('#connList .conn');
  return {
    refresh_ms: parseInt(document.getElementById('cfgRefresh').value, 10) || 1000,
    connections: Array.prototype.map.call(rows, window.readConnRow)
  };
};

window.saveSettings = function () {
  /* Ses seviyesi SUNUCUYA gitmez: her ekranin kendi ortam gurultusu farklidir */
  var v = parseFloat(document.getElementById('cfgVol').value);
  if (isFinite(v)) {
    window.ALARM_VOL = Math.max(0, Math.min(1, v / 100));
    try { localStorage.setItem('tbm_alarm_vol', String(window.ALARM_VOL)); } catch (e) {}
  }
  fetch('/api/config', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(window.collectSettings())
  }).then(function (r) {
    return r.json().catch(function () { return {}; }).then(function (j) {
      if (!r.ok) throw new Error(j.detail || ('HTTP ' + r.status));
      return j;
    });
  }).then(function (c) {
    window.REFRESH = c.refresh_ms || 1000;
    window.CONNS = c.connections || [];
    window.POOLSIG = '';
    window.connMsg('Kaydedildi.', 'ok');
    window.restartLiveTimers();
    window.refreshAll(true);
    window.renderPool(true);
    setTimeout(window.closeSettings, 700);
  }).catch(function (e) { window.connMsg('HATA: ' + e.message, 'bad'); });
};

/* ======================================================================================
   15) BOOT
   ====================================================================================== */
window.boot = function () {
  if (typeof uPlot === 'undefined') {
    window.showError('Cizim motoru yuklenemedi (beklenmedik durum).');
    return;
  }
  window.loadColors();
  window.initGlobalPan();
  window.initPoolReorder();
  document.addEventListener('keydown', function (e) {
    if (e.key !== 'Escape') return;
    var hm = document.getElementById('helpMask');
    if (hm && hm.style.display === 'flex') { window.closeHelp(); return; }
    var am = document.getElementById('adsMask');
    if (am && am.style.display === 'flex') { window.closeAds(); return; }
    var um = document.getElementById('ufxMask');
    if (um && um.style.display === 'flex') { window.closeUfx(); return; }
    window.CHARTS.forEach(function (C) { if (C && C.fitMode) window.fitSetMode(C, false); });
  });
  window.initMaterials();
  window.initUfx();
  window.initAds();
  window.loadConns();
  document.getElementById('helpQ').addEventListener('input', window.renderHelp);
  document.getElementById('helpMask').addEventListener('click', function (e) {
    if (e.target === this) window.closeHelp();          /* disariya tik kapatir */
  });
  document.addEventListener('keydown', function (e) {
    if (e.ctrlKey && e.shiftKey && (e.key === 'M' || e.key === 'm')) {
      e.preventDefault();
      window.triggerMock();
    }
  });

  /* --- ALARM: ses tercihi + izleyici ------------------------------------------------- */
  try { window.MUTED = localStorage.getItem('tbm_muted') === '1'; } catch (e) {}
  window.syncMuteBtn();

  /* Tarayicilar ilk kullanici etkilesimi olmadan ses calmaya izin vermez:
     ilk tiklamada ses baglamini uyandir (sessiz, tek seferlik). */
  var wake = function () {
    var ctx = window.audioCtx();
    if (ctx && ctx.state === 'suspended') { try { ctx.resume(); } catch (e) {} }
    document.removeEventListener('click', wake);
    document.removeEventListener('keydown', wake);
  };
  document.addEventListener('click', wake);
  document.addEventListener('keydown', wake);

  try {
    var v = parseFloat(localStorage.getItem('tbm_alarm_vol'));
    if (isFinite(v)) window.ALARM_VOL = Math.max(0, Math.min(1, v));
  } catch (e) {}

  /* Esigi olan sensorleri grafiklerden BAGIMSIZ izle (3 sn'de bir, cok hafif) */
  setInterval(window.alarmWatch, 3000);
  /* Tutma sureleri dolanlari serbest birak (veri cekmez, sadece sayac suzer) */
  setInterval(window.alarmTick, 300);

  fetch('/api/meta').then(function (r) { return r.json(); }).then(function (meta) {
    window.RANGES = meta.ranges || [];
    window.APP_VERSION = meta.version || 'dev';
    var av = document.getElementById('appver');
    if (av) av.textContent = 'v' + window.APP_VERSION;
    document.title = 'Bench Monitor v' + window.APP_VERSION;
    window.REFRESH = meta.refresh_ms || 1000;
    window.buildLayout();
    return window.migrateLocalPresets();
  }).then(function () {
    return window.fetchPresetList('');
  }).then(function () {
    return fetch('/api/sensors');
  }).then(function (r) { return r.json(); }).then(function (j) {
    window.POOL = j.sensors || [];
    window.renderPool();
    window.connectWS();
    window.setAllLive(true);
    window.alarmWatch();
  }).catch(function (e) {
    window.showError('Baslatma hatasi: ' + e.message);
  });

  window.addEventListener('resize', function () { window.resizeAllCharts(); });
};

if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', window.boot);
else window.boot();
</script>
</body>
</html>
"""

# ==========================================================================================
# 8) FASTAPI APP
# ==========================================================================================

app = FastAPI(title="Industrial Test Bench Monitor", version="1.0.0")

os.makedirs(VENDOR_DIR, exist_ok=True)
app.mount("/vendor", StaticFiles(directory=VENDOR_DIR), name="vendor")


class SensorIn(BaseModel):
    """Webhook govdesi.
       influx_name : InfluxDB'deki alan adi   -> ZORUNLU
       name        : Arayuzde gorunecek ad    -> opsiyonel
       unit        : Olcu birimi              -> opsiyonel
       sensor_id   : eski surum takma adi (influx_name ile ayni is) -> opsiyonel"""
    influx_name: Optional[str] = None
    name: Optional[str] = None
    unit: Optional[str] = ""
    sensor_id: Optional[str] = None
    min: Optional[Any] = None          # ALARM alt esigi (opsiyonel)
    max: Optional[Any] = None          # ALARM ust esigi (opsiyonel)
    wmin: Optional[Any] = None         # UYARI alt esigi (opsiyonel, ikinci kademe)
    wmax: Optional[Any] = None         # UYARI ust esigi (opsiyonel)
    expr: Optional[str] = None         # HESAP sensoru formulu (opsiyonel, '=' olmadan)
    # --- SENSOR BAZLI KAYNAK (her biri opsiyonel ve BIRBIRINDEN BAGIMSIZ) ---
    db: Optional[str] = None           # verilmezse genel ayardaki db
    measurement: Optional[str] = None  # verilmezse genel ayardaki measurement
    meas: Optional[str] = None         # measurement icin kisa takma ad
    influx_url: Optional[str] = None   # verilmezse genel ayardaki influx_url
    url: Optional[str] = None          # influx_url icin kisa takma ad
    src: Optional[str] = None          # BAGLANTI takma adi (yoksa main): src=LCS10

    def resolved_influx(self) -> str:
        return (self.influx_name or self.sensor_id or "").strip()

    def resolved_meas(self) -> Optional[str]:
        return self.measurement if self.measurement is not None else self.meas

    def resolved_url(self) -> Optional[str]:
        return self.influx_url if self.influx_url is not None else self.url


class BulkSensorsIn(BaseModel):
    sensors: List[SensorIn] = []
    replace: bool = True


class ConfigIn(BaseModel):
    influx_url: Optional[str] = None
    db: Optional[str] = None
    measurement: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    refresh_ms: Optional[int] = None
    connections: Optional[List[Dict[str, Any]]] = None     # TAM liste (biri main)


class ConnTestIn(BaseModel):
    nick: Optional[str] = ""
    kind: Optional[str] = "influx1"
    url: Optional[str] = ""
    db: Optional[str] = ""
    measurement: Optional[str] = "telemetry"
    username: Optional[str] = ""
    password: Optional[str] = ""
    token: Optional[str] = ""
    main: Optional[bool] = False


def vendor_tags() -> str:
    """/vendor icinde GERCEK uPlot varsa onu yukle; yoksa hicbir dis istek yapilmaz
    ve gomulu cizim motoru devreye girer (404/CDN bekleme olmaz)."""
    tags = []
    if os.path.exists(os.path.join(VENDOR_DIR, "uPlot.min.css")):
        tags.append('<link rel="stylesheet" href="/vendor/uPlot.min.css">')
    if os.path.exists(os.path.join(VENDOR_DIR, "uPlot.iife.min.js")):
        tags.append('<script src="/vendor/uPlot.iife.min.js"></script>')
    return "\n".join(tags)


@app.get("/", response_class=HTMLResponse)
async def index() -> HTMLResponse:
    return HTMLResponse(INDEX_HTML.replace("<!--VENDOR-->", vendor_tags()))


@app.get("/api/meta")
async def api_meta() -> JSONResponse:
    return JSONResponse({
        "ranges": [{"key": r["key"], "label": r["label"], "interval": auto_interval(r["seconds"])} for r in RANGE_TABLE],
        "refresh_ms": CONFIG.get("refresh_ms", 1000),
        "measurement": CONFIG.get("measurement", "telemetry"),
        "version": APP_VERSION,
    })


# ---------------------------------- SENSOR POOL -------------------------------------------

@app.get("/api/sensors")
async def api_sensors() -> JSONResponse:
    return JSONResponse({"sensors": state["pool_sensors"]})


def upsert_sensor(sid: str, name: str, unit: str,
                  amin: Any = KEEP, amax: Any = KEEP, expr: Any = KEEP,
                  manual: Any = KEEP,
                  db: Any = KEEP, meas: Any = KEEP, url: Any = KEEP,
                  top: bool = False,
                  wmin: Any = KEEP, wmax: Any = KEEP) -> bool:
    """Havuza ekler/gunceller. True donerse YENI kayittir.
       amin/amax    = KEEP verilirse mevcut ALARM esiklerine DOKUNULMAZ.
       wmin/wmax    = UYARI esikleri (ikinci kademe); ayni KEEP / None kurali.
       expr         = KEEP verilirse mevcut formule DOKUNULMAZ, None ise SILINIR.
       manual       = kart arayuzden olusturuldu (formul satiri gosterilir).
       db/meas/url  = sensor bazli kaynak; KEEP dokunmaz, None gecersiz kilmayi
                      KALDIRIR (genel ayara doner). Ucu birbirinden bagimsizdir.
       top          = YENI kayit listenin BASINA eklenir (arayuzden eklenen kartlar);
                      HMI webhook'u ve preset yuklemesi sona ekler (sira korunur)."""
    for item in state["pool_sensors"]:
        if item["sensor_id"] == sid:
            if name:
                item["name"] = name
            if unit:
                item["unit"] = unit
            if amin is not KEEP:
                item["amin"] = amin
            if amax is not KEEP:
                item["amax"] = amax
            if wmin is not KEEP:
                item["wmin"] = wmin
            if wmax is not KEEP:
                item["wmax"] = wmax
            if expr is not KEEP:
                item["expr"] = expr
            if manual is not KEEP:
                item["manual"] = bool(manual)
            if db is not KEEP:
                item["db"] = db
            if meas is not KEEP:
                item["meas"] = meas
            if url is not KEEP:
                item["url"] = url
            item.setdefault("amin", None)
            item.setdefault("amax", None)
            item.setdefault("wmin", None)
            item.setdefault("wmax", None)
            item.setdefault("expr", None)
            item.setdefault("manual", False)
            item.setdefault("db", None)
            item.setdefault("meas", None)
            item.setdefault("url", None)
            item["ts"] = time.time()
            return False
    rec = {
        "sensor_id": sid, "name": name, "unit": unit,
        "amin": None if amin is KEEP else amin,
        "amax": None if amax is KEEP else amax,
        "wmin": None if wmin is KEEP else wmin,
        "wmax": None if wmax is KEEP else wmax,
        "expr": None if expr is KEEP else expr,
        "manual": False if manual is KEEP else bool(manual),
        "db": None if db is KEEP else db,
        "meas": None if meas is KEEP else meas,
        "url": None if url is KEEP else url,
        "ts": time.time(),
    }
    if top:
        state["pool_sensors"].insert(0, rec)
    else:
        state["pool_sensors"].append(rec)
    return True


async def _add_sensor(sid: str, name: str, unit: str,
                      raw_min: Any = KEEP, raw_max: Any = KEEP,
                      raw_expr: Any = KEEP, manual: Any = KEEP,
                      raw_db: Any = KEEP, raw_meas: Any = KEEP,
                      raw_url: Any = KEEP,
                      raw_wmin: Any = KEEP, raw_wmax: Any = KEEP,
                      src: str = "") -> Dict[str, Any]:
    """POST ve GET webhook'larinin ORTAK govdesi."""
    sid = (sid or "").strip()
    if not sid:
        raise HTTPException(status_code=400, detail="influx_name zorunludur.")
    if not valid_sensor(sid):
        raise HTTPException(status_code=400, detail="Gecersiz influx_name (izinli: A-Z a-z 0-9 _ . -)")
    try:
        sid = canonical_sid(sid, src or "")       # src=LCS10 -> 'LCS10.AKS'; main -> 'AKS'
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    name = (name or "").strip()
    unit = (unit or "").strip()
    expr = parse_expr(raw_expr)
    if expr is not KEEP and expr and manual is KEEP:
        manual = True          # formul gelmisse kart her zaman arayuz kartidir
    created = upsert_sensor(sid, name, unit,
                            parse_limit(raw_min), parse_limit(raw_max), expr, manual,
                            parse_source(raw_db),
                            parse_source(raw_meas),
                            parse_source(raw_url, is_url=True),
                            top=manual is True,
                            wmin=parse_limit(raw_wmin), wmax=parse_limit(raw_wmax))
    await publish_pool()
    rec = next((s for s in state["pool_sensors"] if s["sensor_id"] == sid), {})
    eff_url, eff_db, eff_meas = sensor_source(sid)
    conn, field = resolve_sid(sid)
    return {
        "ok": True, "created": created,
        "influx_name": sid, "sensor_id": sid, "field": field,
        "source": "main" if conn.get("main") else conn["nick"],
        "name": name, "unit": unit,
        "min": rec.get("amin"), "max": rec.get("amax"),
        "wmin": rec.get("wmin"), "wmax": rec.get("wmax"),
        "expr": rec.get("expr"), "manual": rec.get("manual", False),
        # kartin KENDI gecersiz kilmasi (bos = genel ayar kullaniliyor)
        "db": rec.get("db"), "measurement": rec.get("meas"), "influx_url": rec.get("url"),
        # bu sensor icin GERCEKTEN kullanilacak kaynak
        "effective": {"influx_url": eff_url, "db": eff_db, "measurement": eff_meas},
        "count": len(state["pool_sensors"]),
        "sensors": state["pool_sensors"],
    }


@app.post("/api/webhook/sensor")
async def api_webhook(payload: SensorIn) -> JSONResponse:
    return JSONResponse(await _add_sensor(
        payload.resolved_influx(), payload.name or "", payload.unit or "",
        KEEP if payload.min is None else payload.min,
        KEEP if payload.max is None else payload.max,
        KEEP if payload.expr is None else payload.expr,
        KEEP,
        KEEP if payload.db is None else payload.db,
        KEEP if payload.resolved_meas() is None else payload.resolved_meas(),
        KEEP if payload.resolved_url() is None else payload.resolved_url(),
        KEEP if payload.wmin is None else payload.wmin,
        KEEP if payload.wmax is None else payload.wmax,
        payload.src or "",
    ))


@app.get("/api/webhook/sensor")
async def api_webhook_get(
    influx_name: str = "",
    sensor_id: str = "",
    id: str = "",
    name: str = "",
    unit: str = "",
    min: Optional[str] = None,
    max: Optional[str] = None,
    expr: Optional[str] = None,
    manual: Optional[int] = None,
    db: Optional[str] = None,
    measurement: Optional[str] = None,
    meas: Optional[str] = None,
    influx_url: Optional[str] = None,
    url: Optional[str] = None,
    wmin: Optional[str] = None,
    wmax: Optional[str] = None,
    src: Optional[str] = None,
) -> JSONResponse:
    """GOVDESIZ webhook -- her sey query string'de. Parametrelerin SIRASI ve SAYISI
       onemsizdir; verilmeyen alana dokunulmaz.

       BAGLANTI (istege bagli): src=TAKMA_AD  -> kart 'TAKMA_AD.influx_name' olur ve o
       baglantidan okunur. src yoksa (ya da src=main / base) main baglantisi kullanilir.

       http://SUNUCU:8989/api/webhook/sensor?influx_name=P1&name=Pompa&unit=Bar&min=0&max=250

       HESAP sensoru (arayuzdeki '+ Yeni' kartinin formul satiri):
       ...?influx_name=CALC_GUC&name=Guc&unit=kW&expr=P1*N5/9550

       SENSOR BAZLI KAYNAK -- db / measurement / influx_url:
       ...?influx_name=P1&db=hat2                      -> yalnizca db degisir
       ...?influx_name=P1&measurement=press            -> yalnizca measurement degisir
       ...?influx_name=P1&db=hat2&measurement=press    -> ikisi birden
       ...?influx_name=P1&influx_url=http://10.0.0.9:8086
       Gonderilmeyen alan GENEL AYARDAN okunmaya devam eder; ucu birbirini
       BEKLEMEZ. Bos gondermek (db=) o gecersiz kilmayi KALDIRIR.
       'meas' ve 'url' kisa takma adlari da kabul edilir.

       Content-Type header'i GEREKMEZ; link dogrudan tarayiciya yazilabilir."""
    return JSONResponse(await _add_sensor(
        influx_name or sensor_id or id, name, unit, min, max, expr,
        KEEP if manual is None else bool(manual),
        KEEP if db is None else db,
        KEEP if (measurement is None and meas is None) else (measurement if measurement is not None else meas),
        KEEP if (influx_url is None and url is None) else (influx_url if influx_url is not None else url),
        wmin, wmax, src or "",
    ))


@app.get("/api/sensors/{sensor_id}/source")
@app.post("/api/sensors/{sensor_id}/source")
async def api_set_source(sensor_id: str,
                         db: Optional[str] = None,
                         measurement: Optional[str] = None,
                         meas: Optional[str] = None,
                         influx_url: Optional[str] = None,
                         url: Optional[str] = None) -> JSONResponse:
    """Mevcut bir kartin kaynagini degistirir (esikler gibi, tek tek).
       Parametre HIC verilmezse o alana dokunulmaz; BOS verilirse gecersiz
       kilma kalkar ve genel ayara donulur.
         /api/sensors/P1/source?db=hat2        -> sadece db
         /api/sensors/P1/source?measurement=   -> sadece measurement'i sifirla"""
    if not valid_sensor(sensor_id):
        raise HTTPException(status_code=400, detail="Gecersiz sensor adi.")
    if not any(s["sensor_id"] == sensor_id for s in state["pool_sensors"]):
        raise HTTPException(status_code=404, detail="Sensor havuzda yok.")
    m = measurement if measurement is not None else meas
    u = influx_url if influx_url is not None else url
    upsert_sensor(sensor_id, "", "", KEEP, KEEP, KEEP, KEEP,
                  parse_source(KEEP if db is None else db),
                  parse_source(KEEP if m is None else m),
                  parse_source(KEEP if u is None else u, is_url=True))
    await publish_pool()
    rec = next((s for s in state["pool_sensors"] if s["sensor_id"] == sensor_id), {})
    eff_url, eff_db, eff_meas = sensor_source(sensor_id)
    return JSONResponse({
        "ok": True, "sensor_id": sensor_id,
        "db": rec.get("db"), "measurement": rec.get("meas"), "influx_url": rec.get("url"),
        "effective": {"influx_url": eff_url, "db": eff_db, "measurement": eff_meas},
        "sensors": state["pool_sensors"],
    })


@app.get("/api/sensors/{sensor_id}/expr")
@app.post("/api/sensors/{sensor_id}/expr")
async def api_set_expr(sensor_id: str, expr: Optional[str] = None) -> JSONResponse:
    """Mevcut bir kartin formulunu degistirir. expr='' formulu siler."""
    if not valid_sensor(sensor_id):
        raise HTTPException(status_code=400, detail="Gecersiz sensor adi.")
    rec = next((s for s in state["pool_sensors"] if s["sensor_id"] == sensor_id), None)
    if rec is None:
        raise HTTPException(status_code=404, detail="Sensor havuzda yok.")
    parsed = parse_expr(expr)
    if parsed is not KEEP:
        rec["expr"] = parsed
        rec["manual"] = True
        rec["ts"] = time.time()
        await publish_pool()
    return JSONResponse({"ok": True, "sensor_id": sensor_id, "expr": rec.get("expr"),
                         "sensors": state["pool_sensors"]})


BULK_KEYS = ("influx_name", "sensor_id", "id", "name", "unit", "min", "max", "wmin", "wmax",
             "db", "measurement", "meas", "influx_url", "url", "src", "expr")
BULK_POSITIONAL = ("influx_name", "name", "unit", "min", "max", "db", "measurement", "influx_url")
_BULK_KV = re.compile(r"^\s*([A-Za-z_]+)\s*=(.*)$", re.S)


def parse_bulk_entry(chunk: str) -> Dict[str, str]:
    """Toplu webhook'taki TEK kayit. Iki yazim:
       ISIMLI (sira ve sayi serbest):  src=LCS10|influx_name=AKS|unit=Bar|max=250
       SIRALI (eski, sira zorunlu):    AKS|Aks Basinci|Bar|0|250|db|measurement|influx_url
       Bir kayitta en az bir 'anahtar=' varsa kayit ISIMLI sayilir."""
    parts = chunk.split("|")
    named = [(_BULK_KV.match(p), p) for p in parts]
    if any(m and m.group(1).lower() in BULK_KEYS for m, _ in named):
        out: Dict[str, str] = {}
        for m, raw in named:
            if not raw.strip():
                continue
            if not m or m.group(1).lower() not in BULK_KEYS:
                raise ValueError("bilinmeyen alan: '{0}' (izinli: {1})".format(raw.strip(), ", ".join(BULK_KEYS)))
            out[m.group(1).lower()] = m.group(2).strip()
        return out
    return {k: v.strip() for k, v in zip(BULK_POSITIONAL, parts)}


@app.get("/api/webhook/sensors")
async def api_webhook_get_bulk(s: str = "", replace: int = 0) -> JSONResponse:
    """TEK URL ile COKLU sensor ekleme. Kayitlar ',' ile, alanlar '|' ile ayrilir.

       ONERILEN -- ISIMLI alanlar (sira ve sayi serbest, verilmeyen alana dokunulmaz):
       /api/webhook/sensors?s=influx_name=P1|name=Pompa|unit=Bar|max=250,src=LCS10|influx_name=AKS
       Alanlar: influx_name name unit min max wmin wmax src db measurement influx_url expr

       ESKI -- SIRALI (geriye uyum; sira zorunlu, sondakiler atlanabilir):
       /api/webhook/sensors?s=P1|Pompa Basinci|Bar|0|250,T3|Yag Sicakligi|C|-10|120
       Sira: influx_name | name | unit | min | max | db | measurement | influx_url
       replace=1 verilirse havuz once tamamen temizlenir."""
    if replace:
        state["pool_sensors"] = []
    added: List[str] = []
    skipped: List[str] = []
    errors: List[str] = []
    for chunk in (s or "").split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        sid = ""
        try:
            f = parse_bulk_entry(chunk)
            sid = (f.get("influx_name") or f.get("sensor_id") or f.get("id") or "").strip()
            if not valid_sensor(sid):
                raise ValueError("gecersiz ya da eksik influx_name")
            sid = canonical_sid(sid, f.get("src", ""))
        except ValueError as exc:
            skipped.append(sid or chunk)
            errors.append("{0}: {1}".format(chunk, exc))
            continue
        get = lambda k: f[k] if k in f else KEEP      # noqa: E731  (verilmeyen = dokunma)
        meas = f.get("measurement", f.get("meas"))
        url = f.get("influx_url", f.get("url"))
        expr = parse_expr(get("expr"))
        upsert_sensor(
            sid, f.get("name", ""), f.get("unit", ""),
            parse_limit(get("min")), parse_limit(get("max")),
            expr, True if (expr is not KEEP and expr) else KEEP,
            parse_source(get("db")),
            parse_source(KEEP if meas is None else meas),
            parse_source(KEEP if url is None else url, is_url=True),
            wmin=parse_limit(get("wmin")), wmax=parse_limit(get("wmax")),
        )
        added.append(sid)
    await publish_pool()
    body = {"ok": not errors, "added": added, "skipped": skipped,
            "count": len(state["pool_sensors"]), "sensors": state["pool_sensors"]}
    if errors:
        body["errors"] = errors
    return JSONResponse(body)


@app.get("/api/sensors/{sensor_id}/limits")
@app.post("/api/sensors/{sensor_id}/limits")
async def api_set_limits(sensor_id: str,
                         min: Optional[str] = None,
                         max: Optional[str] = None,
                         wmin: Optional[str] = None,
                         wmax: Optional[str] = None) -> JSONResponse:
    """ALARM (min/max) ve UYARI (wmin/wmax) esiklerini ayarlar.
       Parametre HIC verilmezse o esige dokunulmaz; BOS verilirse esik kaldirilir.
       /api/sensors/P1/limits?min=0&max=250   -> ikisini de ayarla
       /api/sensors/P1/limits?min=            -> SADECE alt esigi kaldir"""
    if not valid_sensor(sensor_id):
        raise HTTPException(status_code=400, detail="Gecersiz sensor adi.")
    found = any(s["sensor_id"] == sensor_id for s in state["pool_sensors"])
    if not found:
        raise HTTPException(status_code=404, detail="Sensor havuzda yok.")
    upsert_sensor(sensor_id, "", "", parse_limit(min), parse_limit(max),
                  wmin=parse_limit(wmin), wmax=parse_limit(wmax))
    await publish_pool()
    rec = next((s for s in state["pool_sensors"] if s["sensor_id"] == sensor_id), {})
    return JSONResponse({"ok": True, "sensor_id": sensor_id,
                         "min": rec.get("amin"), "max": rec.get("amax"),
                         "wmin": rec.get("wmin"), "wmax": rec.get("wmax"),
                         "sensors": state["pool_sensors"]})


@app.post("/api/sensors/bulk")
async def api_bulk_sensors(payload: BulkSensorsIn) -> JSONResponse:
    """Preset yuklemede havuzu topluca geri yukler."""
    if payload.replace:
        state["pool_sensors"] = []
    skipped: List[str] = []
    for item in payload.sensors:
        sid = item.resolved_influx()
        if not valid_sensor(sid):
            skipped.append(sid)
            continue
        try:
            sid = canonical_sid(sid, item.src or "")
        except ValueError:
            skipped.append(sid)
            continue
        expr = parse_expr(item.expr)
        upsert_sensor(sid, (item.name or "").strip(), (item.unit or "").strip(),
                      parse_limit(item.min), parse_limit(item.max), expr,
                      True if (expr is not KEEP and expr) else KEEP,
                      parse_source(KEEP if item.db is None else item.db),
                      parse_source(KEEP if item.resolved_meas() is None else item.resolved_meas()),
                      parse_source(KEEP if item.resolved_url() is None else item.resolved_url(),
                                   is_url=True),
                      wmin=parse_limit(item.wmin), wmax=parse_limit(item.wmax))
    await publish_pool()
    return JSONResponse({"ok": True, "sensors": state["pool_sensors"], "skipped": skipped})


@app.delete("/api/sensors/{sensor_id}")
async def api_delete_sensor(sensor_id: str) -> JSONResponse:
    before = len(state["pool_sensors"])
    state["pool_sensors"] = [s for s in state["pool_sensors"] if s["sensor_id"] != sensor_id]
    await publish_pool()
    return JSONResponse({
        "ok": True,
        "removed": before - len(state["pool_sensors"]),
        "sensors": state["pool_sensors"],
    })


@app.get("/api/sensors/order")
@app.post("/api/sensors/order")
async def api_order_sensors(ids: str = "") -> JSONResponse:
    """Sol paneldeki kart SIRASI (surukle-birak). ids=A,B,C verilen sirayla basa
       dizilir; listede olmayan kartlar mevcut siralariyla arkaya eklenir."""
    wanted = [s.strip() for s in ids.split(",") if s.strip()]
    by_id = {s["sensor_id"]: s for s in state["pool_sensors"]}
    head = []
    for sid in wanted:
        rec = by_id.pop(sid, None)
        if rec is not None:
            head.append(rec)
    tail = [s for s in state["pool_sensors"] if s["sensor_id"] in by_id]
    state["pool_sensors"] = head + tail
    await publish_pool()
    return JSONResponse({"ok": True, "sensors": state["pool_sensors"]})


class RenameIn(BaseModel):
    to: str = ""
    name: Optional[str] = None
    unit: Optional[str] = None
    expr: Optional[str] = None                   # None = formule dokunma, "" = sil
    exprs: Optional[Dict[str, str]] = None       # baska kartlarin GUNCELLENMIS formulleri


@app.post("/api/sensors/{sensor_id}/rename")
async def api_rename_sensor(sensor_id: str, payload: RenameIn) -> JSONResponse:
    """Kartin KIMLIGINI yerinde degistirir (sira, esik, kaynak korunur).
       Hesap karti adi degisince degisken adi da degisir; bu kimligi kullanan
       diger formuller arayuzde yeniden yazilip 'exprs' ile AYNI istekte gelir,
       boylece tum ekranlar tek bir guncelleme gorur."""
    new_id = (payload.to or "").strip()
    if not valid_sensor(sensor_id) or not valid_sensor(new_id):
        raise HTTPException(status_code=400, detail="Gecersiz ad (izinli: A-Z a-z 0-9 _ . -)")
    rec = next((s for s in state["pool_sensors"] if s["sensor_id"] == sensor_id), None)
    if rec is None:
        raise HTTPException(status_code=404, detail="Sensor havuzda yok.")
    if new_id != sensor_id and any(s["sensor_id"] == new_id for s in state["pool_sensors"]):
        raise HTTPException(status_code=409, detail='"{0}" zaten havuzda.'.format(new_id))
    rec["sensor_id"] = new_id
    if payload.name is not None:
        rec["name"] = payload.name.strip()
    if payload.unit is not None:
        rec["unit"] = payload.unit.strip()
    expr = parse_expr(payload.expr)
    if expr is not KEEP:
        rec["expr"] = expr
        rec["manual"] = True
    rec["ts"] = time.time()
    for sid, text in (payload.exprs or {}).items():
        other = next((s for s in state["pool_sensors"] if s["sensor_id"] == sid), None)
        parsed = parse_expr(text)
        if other is not None and parsed is not KEEP:
            other["expr"] = parsed
    await publish_pool()
    return JSONResponse({"ok": True, "sensor_id": new_id, "sensors": state["pool_sensors"]})


@app.post("/api/sensors/clear")
async def api_clear_sensors() -> JSONResponse:
    state["pool_sensors"] = []
    await publish_pool()
    return JSONResponse({"ok": True, "sensors": []})


MOCK_POOL = [
    ("MOCK_PRESSURE_P1", "Pompa Basinci", "Bar"),
    ("MOCK_FLOW_Q2", "Debi", "L/min"),
    ("MOCK_TEMP_T3", "Yag Sicakligi", "C"),
    ("MOCK_TORQUE_M4", "Tork", "Nm"),
    ("MOCK_RPM_N5", "Devir", "rpm"),
    ("MOCK_VIBRATION_V6", "Titresim", "mm/s"),
]


@app.post("/api/mock/trigger")
async def api_mock_trigger() -> JSONResponse:
    existing = {s["sensor_id"] for s in state["pool_sensors"]}
    added = []
    for sid, name, unit in MOCK_POOL:
        if sid not in existing:
            upsert_sensor(sid, name, unit)
            added.append(sid)
        if len(added) >= 3:
            break
    if not added:  # hepsi zaten havuzdaysa tek bir rastgele yeni tanimla
        sid = "MOCK_AUX_" + str(random.randint(100, 999))
        upsert_sensor(sid, "Yardimci Kanal", "V")
        added.append(sid)
    await publish_pool()
    return JSONResponse({"ok": True, "added": added, "sensors": state["pool_sensors"]})


# ---------------------------------- CONFIG ------------------------------------------------

@app.get("/api/config")
async def api_get_config() -> JSONResponse:
    """Sifre ve token'lar GONDERILMEZ (has_password / has_token)."""
    return JSONResponse(public_config())


@app.post("/api/config")
async def api_set_config(payload: ConfigIn) -> JSONResponse:
    global CONFIG
    data = {k: getattr(payload, k, None) for k in
            ("influx_url", "db", "measurement", "username", "password", "refresh_ms", "connections")}
    data = {k: v for k, v in data.items() if v is not None}
    try:
        CONFIG = save_config(data)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    _FIELD_CACHE.clear()
    await hub.broadcast({"type": "config"})
    return JSONResponse(public_config())


DBRP_HINT = ("Influx 2 bu bucket'i InfluxQL ile tanimiyor. PLC PC'de bir kez: "
             "influx v1 dbrp create --db {db} --rp autogen --bucket-id <BUCKET_ID> --default")


@app.post("/api/connections/test")
async def api_conn_test(payload: ConnTestIn) -> JSONResponse:
    """Bir baglantiyi KAYDETMEDEN dener: /ping + 'SHOW MEASUREMENTS' (kimlik bilgisiyle).
       Bos sifre/token, ayni takma adla kayitli baglantininkiyle denenir."""
    c = _norm_conn({k: getattr(payload, k, None) for k in
                    ("nick", "kind", "url", "db", "measurement", "username", "password", "token")})
    prev = conn_by_nick(c["nick"]) if c["nick"] else (main_conn() if payload.main else None)
    for key in ("password", "token"):
        if not c[key] and prev is not None:
            c[key] = prev.get(key, "")
    out: Dict[str, Any] = {"ok": False, "url": c["url"], "db": c["db"], "kind": c["kind"]}
    if not c["url"]:
        out["error"] = "Adres (URL) bos."
        return JSONResponse(out)
    ping = await _ping(c["url"])
    out["version"] = ping.get("version", "")
    if not ping.get("ok"):
        out["error"] = "Sunucuya ulasilamadi: " + str(ping.get("error") or ping.get("status"))
        return JSONResponse(out)
    try:
        resp = await http_client().get(c["url"] + "/query", params={"db": c["db"], "q": "SHOW MEASUREMENTS"},
                                       **auth_kwargs(c))
        if resp.status_code in (401, 403):
            out["error"] = "Yetki reddedildi ({0}): {1} hatali/eksik.".format(
                resp.status_code, "token" if c["kind"] == "influx2" else "kullanici adi / sifre")
            return JSONResponse(out)
        data = resp.json()
        res = (data.get("results") or [{}])[0]
        err = res.get("error") or data.get("error") or (data.get("message") if resp.status_code >= 400 else None)
        if err:
            msg = str(err)
            if c["kind"] == "influx2" and ("not found" in msg.lower() or "dbrp" in msg.lower()):
                msg += " -- " + DBRP_HINT.format(db=c["db"])
            out["error"] = msg
            return JSONResponse(out)
        meas = [v[0] for blk in (res.get("series") or []) for v in (blk.get("values") or [])]
        out["measurements"] = meas[:50]
        out["has_measurement"] = c["measurement"] in meas
        out["ok"] = True
        if not out["has_measurement"]:
            out["warning"] = "'{0}' measurement'i bu veritabaninda yok.".format(c["measurement"])
    except Exception as exc:
        out["error"] = "{0}: {1}".format(type(exc).__name__, exc)
    return JSONResponse(out)


# Ad kontrolu icin alan listesi onbellegi: (url, db, meas) -> (zaman, set(alan))
_FIELD_CACHE: Dict[Tuple[str, str, str], Tuple[float, Any]] = {}
FIELD_TTL = 60.0


async def fields_of(url: str, db: str, meas: str) -> Optional[set]:
    key = (url, db, meas)
    hit = _FIELD_CACHE.get(key)
    if hit and time.time() - hit[0] < FIELD_TTL:
        return hit[1]
    try:
        raw = await influx_query('SHOW FIELD KEYS FROM "{0}"'.format(meas), url, db)
        res = (raw.get("results") or [{}])[0]
        if res.get("error"):
            raise RuntimeError(res["error"])
        names = {v[0] for blk in (res.get("series") or []) for v in (blk.get("values") or [])}
    except Exception:
        names = None                                   # bilinmiyor (sunucu yok vb.)
    _FIELD_CACHE[key] = (time.time(), names)
    return names


@app.get("/api/resolve")
async def api_resolve(names: str = "") -> JSONResponse:
    """Ad kontrolu: her ad hangi baglantiya gidiyor, orada var mi, yoksa nerede var.
       exists: true / false / null (sunucuya ulasilamadi)."""
    out: Dict[str, Any] = {}
    for name in [n.strip() for n in names.split(",") if n.strip()][:50]:
        if not valid_sensor(name):
            continue
        hit = ADS.lookup(name)
        if hit is not None:
            out[name] = {"source": hit[0], "field": hit[1] or name.split(".", 1)[1], "kind": "ads",
                         "exists": hit[1] is not None, "found_in": []}
            continue
        conn, field = resolve_sid(name)
        rec = {"source": "main" if conn.get("main") else conn["nick"], "field": field,
               "exists": None, "found_in": []}
        if field.startswith("MOCK_"):
            rec["exists"] = True
            out[name] = rec
            continue
        url, db, meas = sensor_source(name)
        got = await fields_of(url, db, meas)
        rec["exists"] = None if got is None else (field in got)
        if rec["exists"] is False:
            for c in all_conns():
                if c is conn or (c["url"] == conn["url"] and c["db"] == conn["db"]):
                    continue
                other = await fields_of(c["url"], c["db"], c["measurement"])
                if other and field in other:
                    rec["found_in"].append("main" if c.get("main") else c["nick"])
        out[name] = rec
    return JSONResponse({"names": out})


async def _ping(root: str) -> Dict[str, Any]:
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(str(root).rstrip("/") + "/ping")
        return {"url": root, "ok": resp.status_code in (200, 204),
                "status": resp.status_code,
                "version": resp.headers.get("X-Influxdb-Version", "")}
    except Exception as exc:
        return {"url": root, "ok": False,
                "error": "{0}: {1}".format(type(exc).__name__, exc)}


@app.get("/api/health")
async def api_health() -> JSONResponse:
    """Genel ayardaki sunucu + havuzdaki sensorlerin KENDI sunuculari.
       Boylece bir sensor baska bir InfluxDB'ye bakiyorsa ve O sunucu duserse
       durum cubugu bunu gorebilir."""
    main_url = str(CONFIG["influx_url"]).rstrip("/")
    extra = []
    names = {}
    for c in extra_conns():
        if c["url"] and c["url"] != main_url and c["url"] not in extra:
            extra.append(c["url"])
            names[c["url"]] = c["nick"]
    for s in state["pool_sensors"]:
        u = str(s.get("url") or "").rstrip("/")
        if u and u != main_url and u not in extra:
            extra.append(u)

    primary = await _ping(main_url)
    primary["nick"] = CONFIG.get("main_nick") or "main"
    body: Dict[str, Any] = dict(primary)
    if extra:
        others = []
        for u in extra:
            r = await _ping(u)
            r["nick"] = names.get(u, "")
            others.append(r)
        body["sources"] = [primary] + others
        body["all_ok"] = all(x.get("ok") for x in body["sources"])
    if ADS.nicks():
        body["ads"] = [{"nick": x["nick"], "ok": bool(x.get("connected")), "state": x.get("state_name", ""),
                        "error": x.get("error", "")} for x in ADS.status()["plcs"]]
    body["app_version"] = APP_VERSION          # "version" alani InfluxDB'nin surumu
    return JSONResponse(body)


# ---------------------------------- GLOBAL PRESETS ----------------------------------------
# Presetler SUNUCUDA presets.json icinde tutulur. Boylece hangi PC / hangi tarayici
# olursa olsun ayni preset listesi gorunur. Preset icerigindeki sensor havuzu ise
# istemcide GECICI olarak kullanilir; sunucudaki webhook havuzuna ASLA yazilmaz.

@app.get("/api/presets")
async def api_presets_list() -> JSONResponse:
    return JSONResponse({"names": preset_names()})


@app.get("/api/presets/{name}")
async def api_preset_get(name: str) -> JSONResponse:
    data = load_presets()
    if name not in data:
        raise HTTPException(status_code=404, detail="Preset bulunamadi: " + name)
    return JSONResponse({"ok": True, "name": name, "preset": data[name]})


@app.post("/api/presets/{name}")
async def api_preset_save(name: str, payload: Dict[str, Any]) -> JSONResponse:
    name = (name or "").strip()
    if not valid_preset_name(name):
        raise HTTPException(status_code=400, detail="Gecersiz preset adi.")
    with _PRESET_LOCK:
        data = load_presets()
        data[name] = payload
        write_presets(data)
    await hub.broadcast(preset_payload())
    return JSONResponse({"ok": True, "name": name, "names": preset_names()})


@app.delete("/api/presets/{name}")
async def api_preset_delete(name: str) -> JSONResponse:
    with _PRESET_LOCK:
        data = load_presets()
        existed = name in data
        if existed:
            del data[name]
            write_presets(data)
    await hub.broadcast(preset_payload())
    return JSONResponse({"ok": True, "removed": existed, "names": preset_names()})


class MaterialIn(BaseModel):
    csv: str = ""
    dry: bool = False          # True: yalnizca dogrula / onizle, kaydetme


@app.get("/api/materials")
async def api_materials() -> JSONResponse:
    return JSONResponse({"materials": load_materials(),
                         "columns": [{"col": c, "unit": u} for c, u in MAT_COLS]})


@app.post("/api/materials/{name}")
async def api_material_save(name: str, payload: MaterialIn) -> JSONResponse:
    """CSV'den malzeme tablosu. Ad formulde onek olur: <ad>_dens(sicaklik)."""
    name = (name or "").strip()
    if not MAT_NAME_RE.match(name):
        raise HTTPException(status_code=400, detail="Gecersiz ad: harfle baslamali; izinli A-Z a-z 0-9 _ (en fazla 32).")
    try:
        rows = parse_material_csv(payload.csv)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    rec = {"cols": [c for c, _ in MAT_COLS], "rows": rows, "ts": time.time()}
    if payload.dry:
        return JSONResponse({"ok": True, "name": name, "material": rec})
    with _MAT_LOCK:
        data = load_materials()
        for old in [k for k in data if k.lower() == name.lower()]:
            del data[old]                      # ayni ad (buyuk/kucuk harf farki) -> uzerine yaz
        data[name] = rec
        write_materials(data)
    await hub.broadcast(material_payload())
    return JSONResponse({"ok": True, "name": name, "material": rec, "materials": load_materials()})


@app.delete("/api/materials/{name}")
async def api_material_delete(name: str) -> JSONResponse:
    with _MAT_LOCK:
        data = load_materials()
        removed = [k for k in data if k.lower() == (name or "").strip().lower()]
        for k in removed:
            del data[k]
        if removed:
            write_materials(data)
    await hub.broadcast(material_payload())
    return JSONResponse({"ok": True, "removed": len(removed), "materials": load_materials()})


class UfxFunctionIn(BaseModel):
    params: List[Dict[str, Any]] = []      # [{"name": "x", "default": null | sayi}]
    body: str = ""
    desc: str = ""


class UfxConstantIn(BaseModel):
    value: Any = None
    unit: str = ""
    desc: str = ""


class UfxRenameIn(BaseModel):
    kind: str = "function"                 # function | constant
    old: str = ""
    new: str = ""
    card_exprs: Dict[str, str] = {}        # yeniden yazilmis kart formulleri (tarayici hesaplar)
    fn_bodies: Dict[str, str] = {}         # yeniden yazilmis fonksiyon govdeleri


@app.get("/api/userfx")
async def api_userfx() -> JSONResponse:
    d = load_userfx()
    return JSONResponse({"functions": d["functions"], "constants": d["constants"], "reserved": list(BUILTIN_FX)})


@app.post("/api/userfx/function/{name}")
async def api_userfx_function(name: str, payload: UfxFunctionIn) -> JSONResponse:
    name = (name or "").strip()
    params: List[Dict[str, Any]] = []
    seen = set()
    for raw in (payload.params or []):
        pn = str((raw or {}).get("name") or "").strip()
        if not UFX_NAME_RE.match(pn):
            raise HTTPException(status_code=400, detail="Gecersiz parametre adi '{0}'.".format(pn))
        if pn in seen:
            raise HTTPException(status_code=400, detail="Parametre iki kez yazilmis: {0}".format(pn))
        seen.add(pn)
        dv = (raw or {}).get("default")
        if dv is not None and dv != "":
            try:
                dv = float(dv)
                if not math.isfinite(dv):
                    raise ValueError
            except (TypeError, ValueError):
                raise HTTPException(status_code=400, detail="{0} icin varsayilan deger sayi olmali.".format(pn))
        else:
            dv = None
        params.append({"name": pn, "default": dv})
    body = (payload.body or "").strip()
    if body.startswith("="):
        body = body[1:].strip()
    if not body:
        raise HTTPException(status_code=400, detail="Fonksiyon govdesi bos.")
    if len(body) > UFX_BODY_MAX:
        raise HTTPException(status_code=400, detail="Govde en fazla {0} karakter.".format(UFX_BODY_MAX))
    with _UFX_LOCK:
        data = load_userfx()
        existing = next((k for k in data["functions"] if k.lower() == name.lower()), None)
        err = ufx_name_error(name, "function", data, old=existing or "")
        if err:
            raise HTTPException(status_code=400, detail=err)
        if existing and existing != name:
            del data["functions"][existing]
        data["functions"][name] = {"params": params, "body": body, "desc": (payload.desc or "").strip()[:200]}
        write_userfx(data)
    await hub.broadcast(userfx_payload())
    return JSONResponse({"ok": True, "name": name, **{k: v for k, v in userfx_payload().items() if k != "type"}})


@app.post("/api/userfx/constant/{name}")
async def api_userfx_constant(name: str, payload: UfxConstantIn) -> JSONResponse:
    name = (name or "").strip()
    try:
        val = float(str(payload.value).replace(",", "."))
        if not math.isfinite(val):
            raise ValueError
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Sabitin degeri sayi olmali.")
    with _UFX_LOCK:
        data = load_userfx()
        existing = next((k for k in data["constants"] if k.lower() == name.lower()), None)
        err = ufx_name_error(name, "constant", data, old=existing or "")
        if err:
            raise HTTPException(status_code=400, detail=err)
        if existing and existing != name:
            del data["constants"][existing]
        data["constants"][name] = {"value": val, "unit": (payload.unit or "").strip()[:24],
                                   "desc": (payload.desc or "").strip()[:200]}
        write_userfx(data)
    await hub.broadcast(userfx_payload())
    return JSONResponse({"ok": True, "name": name, **{k: v for k, v in userfx_payload().items() if k != "type"}})


@app.delete("/api/userfx/{kind}/{name}")
async def api_userfx_delete(kind: str, name: str) -> JSONResponse:
    key = "functions" if kind == "function" else "constants"
    with _UFX_LOCK:
        data = load_userfx()
        gone = [k for k in data[key] if k.lower() == (name or "").lower()]
        for k in gone:
            del data[key][k]
        if gone:
            write_userfx(data)
    await hub.broadcast(userfx_payload())
    return JSONResponse({"ok": True, "removed": len(gone), **{k: v for k, v in userfx_payload().items() if k != "type"}})


@app.post("/api/userfx/rename")
async def api_userfx_rename(payload: UfxRenameIn) -> JSONResponse:
    """Fonksiyon / sabit adini degistirir; onu kullanan kart formulleri ve fonksiyon
       govdeleri AYNI istekte guncellenir (yeniden yazim tarayicida, formul cozumleyicisiyle)."""
    key = "functions" if payload.kind == "function" else "constants"
    old, new = (payload.old or "").strip(), (payload.new or "").strip()
    with _UFX_LOCK:
        data = load_userfx()
        cur = next((k for k in data[key] if k.lower() == old.lower()), None)
        if cur is None:
            raise HTTPException(status_code=404, detail="'{0}' bulunamadi.".format(old))
        err = ufx_name_error(new, payload.kind, data, old=cur)
        if err:
            raise HTTPException(status_code=400, detail=err)
        data[key][new] = data[key].pop(cur)
        for fname, body in (payload.fn_bodies or {}).items():
            if fname in data["functions"] and body:
                data["functions"][fname]["body"] = str(body)[:UFX_BODY_MAX]
        write_userfx(data)
    changed = 0
    for sid, text in (payload.card_exprs or {}).items():
        rec = next((x for x in state["pool_sensors"] if x["sensor_id"] == sid), None)
        parsed = parse_expr(text)
        if rec is not None and parsed is not KEEP and parsed:
            rec["expr"] = parsed
            changed += 1
    if changed:
        await publish_pool()
    await hub.broadcast(userfx_payload())
    return JSONResponse({"ok": True, "name": new, "cards": changed,
                         **{k: v for k, v in userfx_payload().items() if k != "type"}})


class PresetImportIn(BaseModel):
    presets: Dict[str, Any] = {}


@app.post("/api/presets_import")
async def api_preset_import(payload: PresetImportIn) -> JSONResponse:
    """Eski surumden kalan localStorage presetlerini bir defaliga sunucuya tasir.
       Ayni isimde sunucu preseti varsa DOKUNMAZ (veri kaybi olmaz)."""
    added: List[str] = []
    with _PRESET_LOCK:
        data = load_presets()
        for key, val in (payload.presets or {}).items():
            key = (key or "").strip()
            if not valid_preset_name(key) or key in data:
                continue
            data[key] = val
            added.append(key)
        if added:
            write_presets(data)
    if added:
        await hub.broadcast(preset_payload())
    return JSONResponse({"ok": True, "added": added, "names": preset_names()})


# ---------------------------------- DATA (InfluxQL) ---------------------------------------

# ---------------------------------- ADS (salt okuma) -------------------------------------

class AdsConfigIn(BaseModel):
    plcs: List[Dict[str, Any]] = []
    vars: List[Dict[str, Any]] = []


class AdsTestIn(BaseModel):
    plc: Dict[str, Any] = {}
    symbols: List[str] = []


@app.get("/api/ads")
async def api_ads_get() -> JSONResponse:
    return JSONResponse({"plcs": ADS.cfg.get("plcs") or [], "vars": ADS.cfg.get("vars") or [],
                         "status": ADS.status()["plcs"]})


@app.get("/api/ads/status")
async def api_ads_status() -> JSONResponse:
    return JSONResponse(ADS.status())


@app.post("/api/ads")
async def api_ads_set(payload: AdsConfigIn) -> JSONResponse:
    try:
        cfg = validate_ads({"plcs": getattr(payload, "plcs", []) or [], "vars": getattr(payload, "vars", []) or []})
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    with _ADS_LOCK:
        write_ads(cfg)
        ADS.apply(cfg)
    await hub.broadcast(ads_payload())
    return JSONResponse({"ok": True, "plcs": cfg["plcs"], "vars": cfg["vars"], "status": ADS.status()["plcs"]})


def _ads_test_sync(plc: Dict[str, Any], symbols: List[str]) -> Dict[str, Any]:
    """Kaydetmeden dener: baglan + read_state + her sembol icin get_symbol/read. YAZMAZ.
       Ayni takma adli PLC zaten calisiyorsa ONUN baglantisi kullanilir (tek baglanti)."""
    out: Dict[str, Any] = {"ok": False, "symbols": {}}
    running = ADS.poller(plc.get("nick", ""))
    same = running is not None and all(str(running.plc.get(k)) == str(plc.get(k)) for k in ("netid", "port", "ip"))
    tmp = None
    try:
        if same and running.conn is not None:
            pl = running
        else:
            tmp = AdsPoller(plc, [])
            with tmp.io_lock:
                tmp._open()
            pl = tmp
        with pl.io_lock:
            st = pl._state()
        out["state"], out["state_name"] = st[0], ADS_STATES.get(st[0], str(st[0]))
        out["ok"] = True
        if st[0] != 5:
            out["warning"] = "PLC RUN durumunda degil ({0}); degerler degismeyebilir.".format(out["state_name"])
        out["symbols"] = pl.read_symbols([s for s in symbols if s][:50])
    except Exception as exc:
        msg = _ads_err(exc)
        out["error"], out["hint"] = msg, ads_hint(msg)
    finally:
        if tmp is not None:
            with tmp.io_lock:
                tmp._close()
    return out


@app.post("/api/ads/test")
async def api_ads_test(payload: AdsTestIn) -> JSONResponse:
    raw = dict(getattr(payload, "plc", {}) or {})
    try:
        cfg = validate_ads({"plcs": [dict(raw, nick=raw.get("nick") or "TEST")], "vars": []})
    except ValueError as exc:
        if "InfluxDB" not in str(exc) and "ayrilmis" not in str(exc):
            return JSONResponse({"ok": False, "error": str(exc), "hint": ""})
        cfg = validate_ads({"plcs": [dict(raw, nick="TEST")], "vars": []})
    plc = dict(cfg["plcs"][0], nick=str(raw.get("nick") or "TEST"))
    syms = [str(s).strip() for s in (getattr(payload, "symbols", []) or []) if str(s).strip()]
    res = await asyncio.get_event_loop().run_in_executor(None, _ads_test_sync, plc, syms)
    return JSONResponse(res)


@app.get("/api/data")
async def api_data(sensors: str = "", range: str = "5m", fine: int = 0) -> JSONResponse:
    range_key = range if range in RANGE_MAP else "5m"
    seconds = RANGE_MAP[range_key]["seconds"]
    base_ms = auto_interval_ms(seconds)
    interval_ms = fine_interval_ms(base_ms, fine)
    interval = fmt_interval(interval_ms)
    interval_sec = interval_ms / 1000.0
    fine_level = max(0, min(FINE_MAX, int(fine or 0)))

    requested = [s.strip() for s in sensors.split(",") if s.strip()]
    requested = [s for s in requested if valid_sensor(s)]
    if not requested:
        return JSONResponse({"t": [], "series": {}, "interval": interval, "base_interval": fmt_interval(base_ms),
                             "fine": fine_level, "range": range_key, "points": 0})

    ads_ids = [s for s in requested if ADS.lookup(s) is not None]
    real = [s for s in requested if s not in ads_ids and not field_of(s).startswith("MOCK_")]
    mocks = [s for s in requested if s not in ads_ids and field_of(s).startswith("MOCK_")]
    real_or_ads = bool(real or ads_ids)

    out_t: List[float] = []
    out_series: Dict[str, List[Optional[float]]] = {s: [] for s in requested}
    error: Optional[str] = None
    query_text = ""

    if real_or_ads:
        # Sensorler (url, db, measurement) ucluIsune gore gruplanir: ayni kaynagi
        # paylasanlar TEK sorguda toplanir, farkli kaynaklar ayri sorgulara boluner.
        # GROUP BY time() kovalari mutlak epoch'a hizalandigi icin ayri sorgularin
        # zaman damgalari BIREBIR ortusur -> birlesim guvenle yapilabilir.
        buckets: Dict[float, Dict[str, Optional[float]]] = {}
        queries: List[str] = []
        errors: List[str] = []
        for (src_url, src_db, src_meas), sids in group_by_source(real).items():
            q = build_influxql(sids, range_key, interval, src_meas)
            queries.append(q)
            try:
                raw = await influx_query(q, src_url, src_db)
                results = (raw.get("results") or [{}])[0]
                if results.get("error"):
                    raise RuntimeError(results["error"])
                series_blocks = results.get("series") or []
                if not series_blocks:
                    continue
                block = series_blocks[0]
                columns = block.get("columns") or []
                values = block.get("values") or []
                name_to_idx = {name: idx for idx, name in enumerate(columns) if idx > 0}
                for row in values:
                    epoch = iso_to_epoch(row[0])
                    if epoch is None:
                        continue
                    slot = buckets.setdefault(epoch, {})
                    for sid in sids:
                        idx = name_to_idx.get(sid)
                        val = row[idx] if (idx is not None and idx < len(row)) else None
                        try:
                            slot[sid] = float(val) if val is not None else None
                        except (TypeError, ValueError):
                            slot[sid] = None
            except Exception as exc:
                errors.append("{0}/{1}: {2}: {3}".format(
                    src_db, src_meas, type(exc).__name__, exc))

        # ADS: RAM tamponu, ayni mutlak kova hizasiyla (floor(t / ivl) * ivl)
        t0 = time.time() - seconds
        for sid in ads_ids:
            hit = ADS.lookup(sid)
            if not hit or not hit[1]:
                errors.append("ADS {0}: degisken tanimli degil (ADS penceresi)".format(sid))
                continue
            pl = ADS.poller(hit[0])
            if pl is not None and not pl.status.get("connected") and pl.status.get("error"):
                errors.append("ADS {0}: {1}".format(hit[0], pl.status["error"]))
            for ts, v in ADS.bucketed(sid, t0, interval_sec):
                buckets.setdefault(ts, {})[sid] = v
            queries.append("ADS {0} <- {1}".format(sid, next(
                (x["symbol"] for x in pl.vars if x["alias"] == hit[1]), "?") if pl else "?"))

        query_text = "\n".join(queries)
        if errors:
            error = " | ".join(sorted(set(errors), key=errors.index))
        out_t = sorted(buckets)
        for sid in real + ads_ids:
            out_series[sid] = [buckets[ts].get(sid) for ts in out_t]

    if mocks:
        gen = {sid: mock_series(sid, seconds, interval_sec) for sid in mocks}
        if not out_t:
            first = gen[mocks[0]]
            out_t = first["t"]
            for sid in mocks:
                out_series[sid] = gen[sid]["v"][:len(out_t)]
        else:
            # gercek zaman eksenine en yakin ornegi hizala (basit ileri arama)
            for sid in mocks:
                g = gen[sid]
                aligned: List[Optional[float]] = []
                j = 0
                for tv in out_t:
                    while j + 1 < len(g["t"]) and g["t"][j + 1] <= tv:
                        j += 1
                    aligned.append(g["v"][j] if g["t"] else None)
                out_series[sid] = aligned

    # her serinin uzunlugunu zaman eksenine esitle (uPlot katı format ister)
    n = len(out_t)
    for sid in requested:
        arr = out_series.get(sid) or []
        if len(arr) < n:
            arr = arr + [None] * (n - len(arr))
        elif len(arr) > n:
            arr = arr[:n]
        out_series[sid] = arr

    body: Dict[str, Any] = {
        "t": out_t,
        "series": out_series,
        "interval": interval,
        "base_interval": fmt_interval(base_ms),
        "fine": fine_level,
        "range": range_key,
        "points": n,
        "query": query_text,
    }
    if error:
        body["error"] = error
    return JSONResponse(body)


@app.get("/api/last")
async def api_last(sensors: str = "") -> JSONResponse:
    """ALARM IZLEYICI icin cok hafif uc nokta: sensor basina SADECE son deger.
       Grafik verisinden bagimsizdir; grafikte olmayan / PAUSE edilmis
       sensorlerin esikleri de boylece izlenmeye devam eder."""
    requested = [s.strip() for s in sensors.split(",") if s.strip()]
    requested = [s for s in requested if valid_sensor(s)]
    if not requested:
        return JSONResponse({"values": {}})

    values: Dict[str, Optional[float]] = {s: None for s in requested}
    error: Optional[str] = None

    ads_ids = [s for s in requested if ADS.lookup(s) is not None]
    for sid in ads_ids:
        values[sid] = ADS.last(sid)
    real = [s for s in requested if s not in ads_ids and not field_of(s).startswith("MOCK_")]
    for sid in (s for s in requested if s not in ads_ids and field_of(s).startswith("MOCK_")):
        gen = mock_series(sid, 10, 1.0)
        values[sid] = gen["v"][-1] if gen["v"] else None

    if real:
        # /api/data ile ayni kaynak gruplamasi: her (url, db, measurement) icin bir sorgu
        errors: List[str] = []
        for (src_url, src_db, src_meas), sids in group_by_source(real).items():
            selects = ", ".join('last("{0}") AS "{1}"'.format(field_of(s), s) for s in sids)
            query = 'SELECT {sel} FROM "{meas}" WHERE time > now() - 10m'.format(
                sel=selects, meas=src_meas)
            try:
                raw = await influx_query(query, src_url, src_db)
                results = (raw.get("results") or [{}])[0]
                if results.get("error"):
                    raise RuntimeError(results["error"])
                blocks = results.get("series") or []
                if not blocks:
                    continue
                columns = blocks[0].get("columns") or []
                rows = blocks[0].get("values") or []
                if not rows:
                    continue
                row = rows[-1]
                for idx, col in enumerate(columns):
                    if idx == 0 or col not in values:
                        continue
                    try:
                        values[col] = float(row[idx]) if row[idx] is not None else None
                    except (TypeError, ValueError):
                        values[col] = None
            except Exception as exc:
                errors.append("{0}/{1}: {2}: {3}".format(
                    src_db, src_meas, type(exc).__name__, exc))
        if errors:
            error = " | ".join(errors)

    body: Dict[str, Any] = {"values": values}
    if error:
        body["error"] = error
    return JSONResponse(body)


# ---------------------------------- WEBSOCKET ---------------------------------------------

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await hub.connect(ws)
    try:
        await ws.send_text(json.dumps(pool_payload()))
        await ws.send_text(json.dumps(preset_payload()))
        await ws.send_text(json.dumps(material_payload()))
        await ws.send_text(json.dumps(userfx_payload()))
        await ws.send_text(json.dumps(ads_payload()))
        while True:
            await ws.receive_text()   # ping/keepalive; icerik onemli degil
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        await hub.disconnect(ws)


# ==========================================================================================
# 9) ENTRYPOINT
# ==========================================================================================

class _LogStream(object):
    """print()/stderr ciktilarini log dosyasina yonlendirir (--noconsole'da stdout None)."""

    def __init__(self, logger: logging.Logger, level: int) -> None:
        self.logger, self.level, self._buf = logger, level, ""

    def write(self, text: str) -> int:
        self._buf += text
        while "\n" in self._buf:
            line, self._buf = self._buf.split("\n", 1)
            if line.strip():
                self.logger.log(self.level, line.rstrip())
        return len(text)

    def flush(self) -> None:
        pass

    def isatty(self) -> bool:
        return False


def setup_file_logging() -> None:
    """Konsol yoksa (exe / Windows servisi) tum loglari LOG_DIR altina doner dosyaya yaz."""
    os.makedirs(LOG_DIR, exist_ok=True)
    handler = logging.handlers.RotatingFileHandler(
        os.path.join(LOG_DIR, "benchmonitor.log"),
        maxBytes=5 * 1024 * 1024, backupCount=5, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)
    logging.captureWarnings(True)
    sys.stdout = _LogStream(logging.getLogger("stdout"), logging.INFO)
    sys.stderr = _LogStream(logging.getLogger("stderr"), logging.ERROR)


def listen_sockets(port: int) -> List[socket.socket]:
    """IPv4 (0.0.0.0) + varsa IPv6 (::). Yalnizca IPv4 dinlenirse tarayici
       'localhost'u once ::1 olarak dener; Windows'ta reddedilen bu deneme her yeni
       baglantida gecikme (300 ms .. 2 sn) yaratir. IPv6 soketi V6ONLY acilir ki
       IPv4 soketiyle cakismasin."""
    socks: List[socket.socket] = []
    targets = [(socket.AF_INET, "0.0.0.0")]
    if socket.has_ipv6:
        targets.append((socket.AF_INET6, "::"))
    for family, host in targets:
        sock = None
        try:
            sock = socket.socket(family, socket.SOCK_STREAM)
            if sys.platform != "win32":      # Windows'ta REUSEADDR ayni portu ikinci surece de acar
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if family == socket.AF_INET6:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind((host, port))
            sock.set_inheritable(True)
            socks.append(sock)
        except OSError as exc:            # IPv6 kapali makinede soket hic olusmayabilir
            if sock is not None:
                sock.close()
            if family == socket.AF_INET:
                raise                          # IPv4 acilamiyorsa (port dolu) baslamasin
            print("[NET] IPv6 dinlenemedi, yalnizca IPv4:", exc)
    return socks


if __name__ == "__main__":
    file_logging = FROZEN or sys.stdout is None or sys.stderr is None
    if file_logging:
        setup_file_logging()
    port = get_port()
    print("=" * 78)
    print(" TEST BENCH MONITOR  v{0}  ->  http://0.0.0.0:{1}".format(APP_VERSION, port))
    print(" InfluxDB : {0}  |  db={1}  |  measurement={2}".format(
        CONFIG["influx_url"], CONFIG["db"], CONFIG.get("measurement")))
    print(" Data     : {0}".format(BASE_DIR))
    print("=" * 78)
    opts: Dict[str, Any] = {"host": "0.0.0.0", "port": port, "log_level": "info", "ws_ping_interval": 20}
    if file_logging:
        # log_config=None: uvicorn kendi (konsol) handler'larini kurmaz, kok logger'a akar.
        # access_log kapali: her yoklama bir satir olur, log dosyasini bogar.
        opts.update(log_config=None, access_log=False)
    uvicorn.Server(uvicorn.Config(app, **opts)).run(sockets=listen_sockets(port))
