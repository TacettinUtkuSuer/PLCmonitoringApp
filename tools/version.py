# -*- coding: utf-8 -*-
"""Surum kodu:  YY.AA.GG.N   (ornek 26.12.09.1)

* Tarih: HEAD commit'inin (main'de birlestirme commit'i) Turkiye saatine gore gunu.
* N    : o gun main'e yapilan kacinci degisiklik (her gun 1'den baslar).
* Yalnizca main'in ANA ZINCIRI (--first-parent) sayilir: PR/test calistirmalari,
  yeniden denemeler ve dal commit'leri numarayi ETKILEMEZ. Ayni commit her zaman
  ayni numarayi alir.
* Turkiye 2016'dan beri sabit UTC+3 (yaz saati yok); Windows'ta saat dilimi
  veritabani gerekmesin diye sabit ofset kullanilir.

Kullanim:  python tools/version.py [repo_klasoru]   -> stdout'a surumu yazar
Tam gecmis gerekir (CI'da actions/checkout fetch-depth: 0)."""
import subprocess
import sys
from datetime import datetime, timedelta, timezone

TR = timezone(timedelta(hours=3))


def compute(repo: str = ".") -> str:
    out = subprocess.check_output(
        ["git", "-C", repo, "log", "--first-parent", "--format=%ct", "HEAD"], text=True)
    days = [datetime.fromtimestamp(int(x), TR).date() for x in out.split()]
    if not days:
        raise SystemExit("git gecmisi bos")
    head = days[0]                                  # en yeni commit
    n = sum(1 for d in days if d == head)
    return "{0:02d}.{1:02d}.{2:02d}.{3}".format(head.year % 100, head.month, head.day, n)


if __name__ == "__main__":
    print(compute(sys.argv[1] if len(sys.argv) > 1 else "."))
