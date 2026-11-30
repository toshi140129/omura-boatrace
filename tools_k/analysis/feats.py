import pickle, sys
sys.path.insert(0, "..")
import omura_verify as V
rows = [x for x in pickle.load(open("rows.pkl","rb")) if x.get("b") and x["outcome"] in ("hit","miss")]
n = V.num
def g(x, w, k):
    return x["b"].get(w, {}).get(k)
def gn(x, w, k):
    v = g(x, w, k)
    return n(v) if isinstance(v, str) else v
def rank_of(x, w, k, low_better=True):
    vals = {ww: gn(x, ww, k) for ww in x["b"]}
    vals = {a: v for a, v in vals.items() if v is not None}
    if w not in vals or len(vals) < 5: return None
    if low_better: return 1 + sum(1 for a, v in vals.items() if a != w and v < vals[w])
    return 1 + sum(1 for a, v in vals.items() if a != w and v > vals[w])
def stexh(x, w):
    v = g(x, w, "展示ST")
    if not v: return None
    if "F" in v: return -n(v)
    return n(v)
def favparts(x):
    f = x.get("fav")
    if not f or not f.startswith("1-"): return None
    return f.split("-")[1], f.split("-")[2]
def ratio(a, b):
    return a / b if b else None
F = {}
def feat(name):
    def deco(fn): F[name] = fn; return fn
    return deco
# --- A. 1号艇の選手（予想サイトで言われる「イン負け」要因）
F["A1 1号艇F持ち"] = lambda x: (gn(x,"1","F数") or 0) >= 1
F["A2 1号艇平均ST0.17以上(遅い)"] = lambda x: (gn(x,"1","平均ST") or 0) >= 0.17
F["A3 1号艇平均STが2〜4号艇の誰かより0.03以上遅い"] = lambda x: gn(x,"1","平均ST") is not None and any((gn(x,w,"平均ST") or 9) <= gn(x,"1","平均ST") - 0.03 for w in "234")
F["A4 1号艇年齢25歳以下"] = lambda x: (gn(x,"1","年齢") or 99) <= 25
F["A5 1号艇年齢50歳以上"] = lambda x: (gn(x,"1","年齢") or 0) >= 50
F["A6 1号艇体重55kg以上"] = lambda x: (gn(x,"1","体重") or 0) >= 55
F["A7 1号艇全国2連率40%未満"] = lambda x: (gn(x,"1","全国2連率") or 99) < 40
F["A8 1号艇当地2連率40%未満(当地0除く)"] = lambda x: 0 < (gn(x,"1","当地2連率") or 0) < 40
F["A9 1号艇モーター2連率が6艇中4位以下"] = lambda x: (rank_of(x,"1","モーター2連率",False) or 0) >= 4
F["A10 1号艇ボート2連率が6艇中4位以下"] = lambda x: (rank_of(x,"1","ボート2連率",False) or 0) >= 4
F["A11 1号艇展示ST0.20以上orF"] = lambda x: stexh(x,"1") is not None and (stexh(x,"1") >= 0.20 or stexh(x,"1") < 0)
F["A12 1号艇展示STが6艇中4位以下"] = lambda x: (lambda s: s is not None and len(s)>=5 and 1+sum(1 for a,v in s.items() if a!="1" and v < s["1"])>=4)({w: abs(stexh(x,w)) for w in x["b"] if stexh(x,w) is not None} if stexh(x,"1") is not None else None)
F["A13 1号艇部品交換あり"] = lambda x: bool(g(x,"1","部品交換"))
F["A14 1号艇L持ち"] = lambda x: (gn(x,"1","L数") or 0) >= 1
F["A15 1号艇が地元(長崎)以外かつ当地2連率<全国2連率"] = lambda x: g(x,"1","支部") != "長崎" and (gn(x,"1","当地2連率") or 0) > 0 and gn(x,"1","当地2連率") < (gn(x,"1","全国2連率") or 0)
# --- H. 選手の大村での過去実績（日付より前だけで計算、10〜12R）
F["H1 1号艇の大村イン過去1着率60%未満(イン5走以上)"] = lambda x: (g(x,"1","h_in_n") or 0) >= 5 and g(x,"1","h_in_win")/g(x,"1","h_in_n") < 0.6
F["H2 1号艇の大村イン経験2走以下"] = lambda x: (g(x,"1","h_in_n") or 0) <= 2
F["H3 1号艇の大村10-12R過去3連対率50%未満(10走以上)"] = lambda x: (g(x,"1","h_n") or 0) >= 10 and g(x,"1","h_top3")/g(x,"1","h_n") < 0.5
F["H4 1号艇の大村本番平均ST0.17以上(5走以上)"] = lambda x: g(x,"1","h_st") is not None and (g(x,"1","h_n") or 0) >= 5 and g(x,"1","h_st") >= 0.17
F["H5 1号艇が大村でF経験あり"] = lambda x: (g(x,"1","h_f") or 0) >= 1
F["H6 1号艇の今節10-12R平均着順3.0以上(2走以上)"] = lambda x: (g(x,"1","s_n") or 0) >= 2 and g(x,"1","s_avg") >= 3.0
F["H7 1号艇の今節前走が4着以下"] = lambda x: g(x,"1","s_last") is not None and g(x,"1","s_last") >= 4
F["H8 1号艇の今節10-12R出走なし"] = lambda x: (g(x,"1","s_n") or 0) == 0
# --- B. 他艇（まくり・差しの脅威）
F["B1 2号艇の全国勝率が1号艇以上"] = lambda x: (gn(x,"2","全国勝率") or 0) >= (gn(x,"1","全国勝率") or 99)
F["B2 3号艇か4号艇がA1"] = lambda x: g(x,"3","級別") == "A1" or g(x,"4","級別") == "A1"
F["B3 2〜4号艇に平均ST0.13以下がいる"] = lambda x: any((gn(x,w,"平均ST") or 9) <= 0.13 for w in "234")
F["B4 展示STで2〜4号艇が1号艇より0.05以上速い"] = lambda x: stexh(x,"1") is not None and any(stexh(x,w) is not None and abs(stexh(x,w)) <= abs(stexh(x,"1")) - 0.05 for w in "234")
F["B5 展示タイム1位が2〜4号艇(単独)"] = lambda x: (lambda t: len(t)>=5 and min(t.values()) < sorted(t.values())[1] and min(t, key=t.get) in "234")({w: gn(x,w,"展示タイム") for w in x["b"] if gn(x,w,"展示タイム") is not None})
F["B6 モーター2連率1位が2〜4号艇"] = lambda x: (lambda t: len(t)>=5 and max(t, key=t.get) in "234")({w: gn(x,w,"モーター2連率") for w in x["b"] if gn(x,w,"モーター2連率") is not None})
F["B7 A1が4人以上"] = lambda x: sum(1 for w in x["b"] if g(x,w,"級別")=="A1") >= 4
F["B8 2〜6号艇にF持ちが2人以上(外がST控える)"] = lambda x: sum(1 for w in "23456" if (gn(x,w,"F数") or 0) >= 1) >= 2
F["B9 4号艇の平均STが1〜3号艇全員より速い(カド)"] = lambda x: gn(x,"4","平均ST") is not None and all(gn(x,"4","平均ST") < (gn(x,w,"平均ST") or 9) for w in "123")
F["B10 2号艇の大村過去3連対率60%以上(10走以上)"] = lambda x: (g(x,"2","h_n") or 0) >= 10 and g(x,"2","h_top3")/g(x,"2","h_n") >= 0.6
F["B11 2〜6号艇に長崎支部が2人以上"] = lambda x: sum(1 for w in "23456" if g(x,w,"支部")=="長崎") >= 2
# --- C. 1番人気の2着・3着艇（来る来ない）
def cpart(fn):
    def f(x):
        p = favparts(x)
        return None if p is None else fn(x, p[0], p[1])
    return f
F["C1 1番人気の2着艇がB級"] = cpart(lambda x,a,b: (g(x,a,"級別") or "").startswith("B"))
F["C2 1番人気の3着艇がB級"] = cpart(lambda x,a,b: (g(x,b,"級別") or "").startswith("B"))
F["C3 1番人気の2・3着艇の全国3連率が両方50%未満"] = cpart(lambda x,a,b: (gn(x,a,"全国3連率") or 99) < 50 and (gn(x,b,"全国3連率") or 99) < 50)
F["C4 1番人気の2着艇の展示タイム4位以下"] = cpart(lambda x,a,b: (rank_of(x,a,"展示タイム") or 0) >= 4)
F["C5 1番人気の3着艇の展示タイム4位以下"] = cpart(lambda x,a,b: (rank_of(x,b,"展示タイム") or 0) >= 4)
F["C6 1番人気の2着艇のモーター2連率4位以下"] = cpart(lambda x,a,b: (rank_of(x,a,"モーター2連率",False) or 0) >= 4)
F["C7 1番人気の2・3着艇の大村過去3連対率がどちらか40%未満(10走以上)"] = cpart(lambda x,a,b: any((g(x,w,"h_n") or 0) >= 10 and g(x,w,"h_top3")/g(x,w,"h_n") < 0.4 for w in (a,b)))
F["C8 1番人気の2着艇より全国勝率が高い艇が圏外(4〜6着扱い)にいる"] = cpart(lambda x,a,b: any((gn(x,w,"全国勝率") or 0) > (gn(x,a,"全国勝率") or 99) for w in "23456" if w not in (a,b)))
F["C9 1番人気が1-2-3以外"] = cpart(lambda x,a,b: (a,b) != ("2","3"))
F["C10 1番人気の2着艇が4〜6号艇"] = cpart(lambda x,a,b: a in "456")
F["C11 1番人気の2・3着艇に今節前走4着以下がいる"] = cpart(lambda x,a,b: any(g(x,w,"s_last") is not None and g(x,w,"s_last") >= 4 for w in (a,b)))
# --- M. 市場
F["M1 12R1番人気オッズ4.0倍未満"] = lambda x: x.get("fodds") is not None and x["fodds"] < 4.0
F["M2 12R1番人気オッズ8.0倍以上"] = lambda x: x.get("fodds") is not None and x["fodds"] >= 8.0
F["M3 2番人気とのオッズ差0.5倍以内(混戦)"] = lambda x: x.get("odds2") is not None and x["odds2"] - x["fodds"] <= 0.5
F["M4 1頭の支持率65%未満"] = lambda x: x.get("p_head1") is not None and x["p_head1"] < 0.65
F["M5 1頭の支持率80%以上"] = lambda x: x.get("p_head1") is not None and x["p_head1"] >= 0.80
# --- R. レース
F["R1 12R風速5m以上"] = lambda x: (x.get("wind") or 0) >= 5
F["R2 11R払戻3000円以上(荒れ日)"] = lambda x: (x.get("pay11") or 0) >= 3000
F["R3 12Rが優勝戦以外の初日〜2日目"] = lambda x: str(x.get("setsu_day")) in ("1","2")
F["R4 波高5cm以上"] = lambda x: (x.get("wave") or 0) >= 5
