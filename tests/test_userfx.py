# -*- coding: utf-8 -*-
"""KULLANICI FONKSIYONLARI / SABITLER (userfx.json) testleri: ad kurallari, dogrulama,
kayit, silme, ad degisiminde kart formullerinin guncellenmesi ve yerlesik ad listesinin
(BUILTIN_FX) tarayicidaki FXFUN ile ayni olmasi."""
import sys, os, re, asyncio, importlib, json

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import serve_test  # noqa: F401  (shim'ler + gecici pool.json / userfx.json)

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


def fn(params, body, desc=""):
    return main.UfxFunctionIn(params=params, body=body, desc=desc)


def reset():
    if os.path.exists(main.USERFX_PATH):
        os.remove(main.USERFX_PATH)
    main.state["pool_sensors"] = []


print('=== 1) Yerlesik ad listesi tarayiciyla ayni ===')
src = open(main.__file__, encoding='utf-8').read()
blk = src[src.index('window.FXFUN = {'):]
blk = blk[:blk.index('\n};')]
js_keys = set(re.findall(r'^\s{2}([A-Za-z_][A-Za-z0-9_]*)\s*:', blk, re.M))
LATE_RE = r'FXFUN(?:\.([A-Za-z0-9_]+)|\[[\'"]([A-Za-z0-9_]+)[\'"]\])\s*='   # FXFUN.ma = ..., FXFUN["if"] = ...
js_keys |= {a or b for a, b in re.findall(LATE_RE, src)}
chk('FXFUN anahtarlari bulundu', len(js_keys) > 20, len(js_keys))
chk('BUILTIN_FX == FXFUN', set(main.BUILTIN_FX) == {k.lower() for k in js_keys},
    sorted(set(main.BUILTIN_FX) ^ {k.lower() for k in js_keys}))

print('\n=== 2) Fonksiyon kaydi ===')
reset()
r = run(main.api_userfx_function("f", fn([{"name": "x"}, {"name": "y", "default": 2}], "= x + y*x + PS04_T - g(y)", "deneme")))
d = run(main.api_userfx()).content
chk('kaydedildi', "f" in d["functions"], d)
chk('basindaki = atildi', d["functions"]["f"]["body"] == "x + y*x + PS04_T - g(y)", d["functions"]["f"])
chk('varsayilan sayi', d["functions"]["f"]["params"] == [{"name": "x", "default": None}, {"name": "y", "default": 2.0}])
chk('reserved listesi doner', "sqrt" in d["reserved"] and "ma" in d["reserved"])
with open(main.USERFX_PATH, encoding='utf-8') as fh:
    chk('diske yazildi', "f" in json.load(fh)["functions"])
chk('ayni ad farkli harf -> uzerine yazar', run(main.api_userfx_function("F", fn([{"name": "x"}], "x*3"))).content["ok"])
d = run(main.api_userfx()).content
chk('tek kayit kaldi (F)', list(d["functions"]) == ["F"] and d["functions"]["F"]["body"] == "x*3", d["functions"])

print('\n=== 3) Ad / govde kurallari ===')
reset()
chk('yerlesik ad (sqrt) reddedilir', (err_of(main.api_userfx_function("SQRT", fn([{"name": "x"}], "x"))) or (0,))[0] == 400)
chk('pi reddedilir', (err_of(main.api_userfx_constant("pi", main.UfxConstantIn(value=3))) or (0,))[0] == 400)
chk('malzeme son eki reddedilir', (err_of(main.api_userfx_function("SU_dens", fn([{"name": "x"}], "x"))) or (0,))[0] == 400)
chk('gecersiz ad', (err_of(main.api_userfx_function("1f", fn([], "1"))) or (0,))[0] == 400)
chk('bos govde', (err_of(main.api_userfx_function("g", fn([], "  "))) or (0,))[0] == 400)
chk('gecersiz parametre adi', (err_of(main.api_userfx_function("g", fn([{"name": "a-b"}], "1"))) or (0,))[0] == 400)
chk('tekrarlanan parametre', (err_of(main.api_userfx_function("g", fn([{"name": "a"}, {"name": "a"}], "a"))) or (0,))[0] == 400)
chk('sayi olmayan varsayilan', (err_of(main.api_userfx_function("g", fn([{"name": "a", "default": "x"}], "a"))) or (0,))[0] == 400)
run(main.api_userfx_constant("K_POMPA", main.UfxConstantIn(value="0,5", unit="bar")))
chk('virgullu sabit kabul', run(main.api_userfx()).content["constants"]["K_POMPA"]["value"] == 0.5)
e = err_of(main.api_userfx_function("k_pompa", fn([], "1")))
chk('sabitle ayni ad fonksiyon olamaz', e and e[0] == 400 and "zaten" in e[1], e)
chk('sayi olmayan sabit', (err_of(main.api_userfx_constant("Z", main.UfxConstantIn(value="abc"))) or (0,))[0] == 400)

print('\n=== 4) Silme ===')
run(main.api_userfx_function("g", fn([{"name": "y"}], "y * K_POMPA")))
r = run(main.api_userfx_delete("function", "G")).content
chk('harf farkiyla silinir', r["removed"] == 1 and "g" not in r["functions"], r)
r = run(main.api_userfx_delete("constant", "yok")).content
chk('olmayan silme -> 0', r["removed"] == 0)

print('\n=== 5) Ad degisimi: kartlar + govdeler ayni istekte ===')
reset()
run(main.api_userfx_function("f", fn([{"name": "x"}], "x*2")))
run(main.api_userfx_function("g", fn([{"name": "y"}], "f(y)+1")))
main.state["pool_sensors"] = [
    {"sensor_id": "CALC_A", "name": "A", "unit": "", "expr": "f(P1) + 1"},
    {"sensor_id": "P1", "name": "", "unit": ""},
]
r = run(main.api_userfx_rename(main.UfxRenameIn(kind="function", old="F", new="h",
                                               card_exprs={"CALC_A": "h(P1) + 1", "YOK": "h(1)"},
                                               fn_bodies={"g": "h(y)+1"}))).content
d = run(main.api_userfx()).content
chk('fonksiyon yeni adla', "h" in d["functions"] and "f" not in d["functions"], d["functions"])
chk('govde guncellendi', d["functions"]["g"]["body"] == "h(y)+1")
chk('kart formulu guncellendi', main.state["pool_sensors"][0]["expr"] == "h(P1) + 1")
chk('yalniz var olan kart sayildi', r["cards"] == 1, r)
with open(main.POOL_PATH, encoding='utf-8') as fh:
    chk('pool.json guncel', json.load(fh)[0]["expr"] == "h(P1) + 1")
chk('olmayani yeniden adlandirma -> 404', (err_of(main.api_userfx_rename(main.UfxRenameIn(kind="function", old="zz", new="q"))) or (0,))[0] == 404)
e = err_of(main.api_userfx_rename(main.UfxRenameIn(kind="function", old="h", new="g")))
chk('var olan ada cakisma -> 400', e and e[0] == 400, e)

print('\n=== 6) Bozuk dosya ===')
with open(main.USERFX_PATH, 'w', encoding='utf-8') as fh:
    fh.write('{bozuk')
d = run(main.api_userfx()).content
chk('bozuk userfx.json -> bos liste, cokmez', d["functions"] == {} and d["constants"] == {}, d)
reset()

print('\n' + '=' * 62)
print('KULLANICI FONKSIYONU TESTI:  %d gecti,  %d kaldi' % (len(PASS), len(FAIL)))
print('=' * 62)
sys.exit(1 if FAIL else 0)
