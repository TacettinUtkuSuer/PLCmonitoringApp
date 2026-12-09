# -*- coding: utf-8 -*-
"""tools/version.py (YY.AA.GG.N) testleri: gecici bir git deposunda tarihleri elle vererek."""
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tools"))
import version  # noqa: E402

PASS, FAIL = [], []


def chk(name, cond, extra=""):
    (PASS if cond else FAIL).append(name)
    print(("  OK   " if cond else "  FAIL ") + name + ("" if cond else "  -> " + str(extra)))


repo = tempfile.mkdtemp()
ENV = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t",
           GIT_COMMITTER_EMAIL="t@t")


def git(*a, when=None):
    env = dict(ENV)
    if when:
        env["GIT_AUTHOR_DATE"] = env["GIT_COMMITTER_DATE"] = when
    return subprocess.check_output(["git", "-C", repo] + list(a), env=env, text=True)


def commit(msg, when):
    git("commit", "--allow-empty", "-q", "-m", msg, when=when)
    return version.compute(repo)


git("init", "-q", "-b", "main")
print("\n=== Gunluk sayac (Turkiye saati) ===")
chk("ilk degisiklik", commit("a", "2026-12-07T09:00:00+03:00") == "26.12.07.1")
chk("ayni gun 2.", commit("b", "2026-12-07T15:00:00+03:00") == "26.12.07.2")
chk("ayni gun 3. (UTC'de 20:59 = TR 23:59)", commit("c", "2026-12-07T20:59:00+00:00") == "26.12.07.3")
v = commit("d", "2026-12-07T21:01:00+00:00")
chk("UTC 21:01 = TR 00:01 -> ERTESI GUN, sayac 1", v == "26.12.08.1", v)
chk("aylarca ara sonra", commit("e", "2027-02-03T10:00:00+03:00") == "27.02.03.1")

print("\n=== Dal commit'leri sayilmaz (yalnizca main'in ana zinciri) ===")
git("checkout", "-q", "-b", "ozellik")
commit("dal 1", "2027-02-03T11:00:00+03:00")
commit("dal 2", "2027-02-03T11:30:00+03:00")
git("checkout", "-q", "main")
git("merge", "--no-ff", "-q", "-m", "PR birlestir", "ozellik", when="2027-02-03T12:00:00+03:00")
v = version.compute(repo)
chk("birlestirme = gunun 2. degisikligi (dal commit'leri yok)", v == "27.02.03.2", v)

print("\n=== Bicim ===")
import re  # noqa: E402
chk("YY.AA.GG.N bicimi (tek basamaklar sifirli)", re.match(r"^\d\d\.\d\d\.\d\d\.\d+$", v) is not None, v)
chk("ayni commit -> ayni numara (tekrar hesap)", version.compute(repo) == v)

print("\n" + "=" * 62)
print("SURUM TESTI:  %d gecti,  %d kaldi" % (len(PASS), len(FAIL)))
print("=" * 62)
sys.exit(1 if FAIL else 0)
