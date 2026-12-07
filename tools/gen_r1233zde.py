# -*- coding: utf-8 -*-
"""R1233zd(E) doyma tablosunu CoolProp ile uretir ve main.py icine gomer.

Calisma aninda CoolProp GEREKMEZ: tablo main.py'nin icindedir (cevrimdisi).
Tabloyu yenilemek / baska nokta sayisiyla uretmek icin:

    pip install CoolProp
    python tools/gen_r1233zde.py

Formulde:  r1233zde_satTemp(P)  ->  P [bar, MUTLAK] icin doyma sicakligi [degC].
R1233zd(E) saf akiskandir: ayni basincta doymus sivi ve doymus buhar sicakligi
aynidir (kabarcik = ciy noktasi), bu yuzden tek fonksiyon yeterlidir.
Tarayici 1/T ile ln(P) arasinda dogrusal ara deger alir (Clausius-Clapeyron);
400 noktada CoolProp'a gore en kotu hata ~0.002 K."""
import math
import os
import re

import CoolProp
import CoolProp.CoolProp as CP

FLUID = "R1233zd(E)"
N = 400
P_MIN = 0.01e5                                   # 0.01 bar(a)  (~ -64 degC)
P_MAX = CP.PropsSI("pcrit", FLUID) * (1 - 1e-6)  # kritik noktanin hemen alti

lnp = [math.log(P_MIN) + (math.log(P_MAX) - math.log(P_MIN)) * i / (N - 1) for i in range(N)]
P = [math.exp(x) for x in lnp]
T = [CP.PropsSI("T", "P", p, "Q", 0, FLUID) for p in P]

body = (
    "/* @@R1233ZDE_TABLE_BEGIN@@ -- tools/gen_r1233zde.py uretti, elle duzenlemeyin.\n"
    "   CoolProp {ver}, {fluid}, {n} nokta, P [bar mutlak] -> Tsat [K] */\n"
    "window.R1233ZDE_SAT = {{\n"
    "  P: [{p}],\n"
    "  T: [{t}]\n"
    "}};\n"
    "/* @@R1233ZDE_TABLE_END@@ */"
).format(ver=CoolProp.__version__, fluid=FLUID, n=N,
         p=",".join("%.8g" % (x / 1e5) for x in P),
         t=",".join("%.6f" % x for x in T))

path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "main.py")
with open(path, "r", encoding="utf-8") as fh:
    src = fh.read()
pat = re.compile(r"/\* @@R1233ZDE_TABLE_BEGIN@@.*?@@R1233ZDE_TABLE_END@@ \*/", re.S)
if not pat.search(src):
    raise SystemExit("main.py icinde @@R1233ZDE_TABLE_BEGIN@@ isaretleri bulunamadi")
src = pat.sub(lambda m: body, src)
with open(path, "w", encoding="utf-8") as fh:
    fh.write(src)
print("Tablo yazildi: %d nokta, %.4f .. %.4f bar, %.2f .. %.2f degC"
      % (N, P[0] / 1e5, P[-1] / 1e5, T[0] - 273.15, T[-1] - 273.15))
