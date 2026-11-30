"""data_k（全国成績K・ファン手帳）から、12R各艇の追加の値を作る。全部「その日の12Rより前に分かる」ものだけ。"""
import glob, gzip, os, numpy as np, pandas as pd
from datetime import date
DK = os.environ.get("DATA_K", "/home/user/omura-boatrace/data_k")
EXTRA_VARS = [("全国直近10走平均着順",0),("全国直近10走3連対率",1),("全国直近30日1着率",1),("全国1コース1着率(1年)",1),
              ("全国1コース平均ST(1年)",0),("全国直近20走平均ST",0),("F後日数",1),("今節平均着順(全R)",0),("今節平均ST(全R)",0),
              ("今節1着数",1),("当日前走着順",0),("当日出走数",0),("自艇コースの1着率(1年)",1),("自艇コースの平均ST(1年)",0),
              ("期別1コース1着率",1),("期別1コース複勝率",1),("期別1コース平均ST",0),("期別1コース平均スタート順位",0),
              ("期別自艇コース1着率",1),("期別自艇コース複勝率",1),("期別自艇コース平均スタート順位",0),("期別能力指数",1),
              ("能力指数の上昇",1),("期別勝率の上昇",1),("期別出走回数",1),("期別優出回数",1)]
def chaku_num(s):
    s = str(s).strip()
    return int(s) if s.isdigit() and 1 <= int(s) <= 6 else (6 if s[:1] in ("F","L","K","S") else np.nan)
def load_k():
    fs = sorted(glob.glob(DK + "/k_*.csv.gz"))
    df = pd.concat([pd.read_csv(f, dtype=str) for f in fs], ignore_index=True)
    df["dn"] = pd.to_datetime(df["日付"]).map(lambda t: t.toordinal())
    df["R"] = pd.to_numeric(df["R"], errors="coerce")
    df["c"] = df["着"].map(chaku_num)
    df["isF"] = df["着"].astype(str).str.startswith("F") | df["ST"].astype(str).str.startswith("F")
    st = df["ST"].astype(str).str.replace("F","").str.replace("L","")
    df["stn"] = pd.to_numeric(st, errors="coerce").where(~df["isF"])
    df["co"] = pd.to_numeric(df["進入"], errors="coerce")
    df["om"] = df["場"] == "24"
    df = df.sort_values(["登番","dn","R"])
    G = {}
    for tb, g in df.groupby("登番", sort=False):
        G[tb] = {k: g[k].to_numpy() for k in ("dn","R","c","isF","stn","co","om")}
    return G
FAN = {}
def fan_rows(code):
    if code in FAN: return FAN[code]
    p = f"{DK}/fan/fan{code}.bin.gz"; d = {}
    if os.path.exists(p):
        raw = gzip.open(p, "rb").read()
        for ln in raw.split(b"\n"):
            ln = ln.rstrip(b"\r")
            if len(ln) < 400 or not ln[:4].isdigit(): continue
            def f(a, b, sc=1.0):
                s = ln[a:b].strip()
                try: return int(s) / sc
                except: return None
            r = {"勝率": f(58,62,100), "出走": f(72,75), "優出": f(75,77), "能力今": f(170,174,100), "能力前": f(166,170,100)}
            for c in range(1, 7):
                o = 82 + (c-1)*13
                r[f"c{c}n"] = f(o,o+3); r[f"c{c}fuku"] = f(o+3,o+7,10); r[f"c{c}st"] = f(o+7,o+10,100); r[f"c{c}sr"] = f(o+10,o+13,100)
                o2 = 198 + (c-1)*34
                r[f"c{c}w"] = f(o2,o2+3)
            d[ln[:4].decode()] = r
    FAN[code] = d; return d
def fan_code(dt, back=0):
    y, m = dt.year, dt.month
    seq = (y - 1, "10") if m <= 6 else (y, "04")   # 1〜6月は前年後期(10)、7〜12月は当年前期(04)
    for _ in range(back):
        seq = (seq[0], "04") if seq[1] == "10" else (seq[0] - 1, "10")
    return f"{seq[0] % 100:02d}{seq[1]}"
def racer_feats(G, tb, dn, waku):
    out = {}
    g = G.get(tb)
    if g is None: return out
    # その日より前 + 当日の大村の11R以前
    i = np.searchsorted(g["dn"], dn, "left"); j = np.searchsorted(g["dn"], dn, "right")
    today = np.arange(i, j); today = today[(g["om"][today]) & (g["R"][today] < 12)]
    idx = np.concatenate([np.arange(max(0, i-400), i), today])
    if len(idx) == 0: return out
    c, st, co, F, dd, om = g["c"][idx], g["stn"][idx], g["co"][idx], g["isF"][idx], g["dn"][idx], g["om"][idx]
    last10 = c[-10:]; last10 = last10[~np.isnan(last10)]
    if len(last10) >= 5:
        out["全国直近10走平均着順"] = last10.mean(); out["全国直近10走3連対率"] = (last10 <= 3).mean()
    m30 = dd >= dn - 30
    if m30.sum() >= 5: out["全国直近30日1着率"] = (c[m30] == 1).mean()
    y1 = dd >= dn - 365
    m = y1 & (co == 1)
    if m.sum() >= 5: out["全国1コース1着率(1年)"] = (c[m] == 1).mean()
    s1 = st[m]; s1 = s1[~np.isnan(s1)]
    if len(s1) >= 5: out["全国1コース平均ST(1年)"] = s1.mean()
    s = st[-20:]; s = s[~np.isnan(s)]
    if len(s) >= 8: out["全国直近20走平均ST"] = s.mean()
    fi = np.where(F)[0]
    out["F後日数"] = min(365, dn - dd[fi[-1]]) if len(fi) else 365
    m = y1 & (co == int(waku))
    if m.sum() >= 5:
        out["自艇コースの1着率(1年)"] = (c[m] == 1).mean()
        s2 = st[m]; s2 = s2[~np.isnan(s2)]
        if len(s2) >= 5: out["自艇コースの平均ST(1年)"] = s2.mean()
    # 今節: 大村で、日付が連続している直近の出走（最大7日前まで）
    k = len(idx) - 1; seq = []
    while k >= 0 and om[k] and dd[k] >= dn - 7:
        if seq and dd[seq[-1]] - dd[k] > 1: break
        seq.append(k); k -= 1
    if seq:
        cs = c[seq]; cs = cs[~np.isnan(cs)]
        if len(cs): out["今節平均着順(全R)"] = cs.mean(); out["今節1着数"] = (cs == 1).sum()
        ss = st[seq]; ss = ss[~np.isnan(ss)]
        if len(ss): out["今節平均ST(全R)"] = ss.mean()
    else:
        out["今節1着数"] = 0
    tm = dd == dn
    out["当日出走数"] = int(tm.sum())
    if tm.sum(): out["当日前走着順"] = c[np.where(tm)[0][-1]]
    return out
def fan_feats(tb, dt, waku):
    out = {}
    r = fan_rows(fan_code(dt)).get(tb); rp = fan_rows(fan_code(dt, 1)).get(tb)
    if not r: return out
    def rate(a, b): return a / b if (a is not None and b) else None
    if (r.get("c1n") or 0) >= 3:
        out["期別1コース1着率"] = rate(r["c1w"], r["c1n"]); out["期別1コース複勝率"] = r["c1fuku"]; out["期別1コース平均ST"] = r["c1st"] or None; out["期別1コース平均スタート順位"] = r["c1sr"] or None
    w = int(waku)
    if (r.get(f"c{w}n") or 0) >= 3:
        out["期別自艇コース1着率"] = rate(r[f"c{w}w"], r[f"c{w}n"]); out["期別自艇コース複勝率"] = r[f"c{w}fuku"]; out["期別自艇コース平均スタート順位"] = r[f"c{w}sr"] or None
    out["期別能力指数"] = r["能力今"] or None
    if r["能力今"] and r["能力前"]: out["能力指数の上昇"] = r["能力今"] - r["能力前"]
    if rp and r["勝率"] and rp["勝率"]: out["期別勝率の上昇"] = r["勝率"] - rp["勝率"]
    out["期別出走回数"] = r["出走"]; out["期別優出回数"] = r["優出"]
    return out
def attach(rows):
    G = load_k(); miss = 0; tot = 0
    for x in rows:
        dt = date.fromisoformat(x["d"]); dn = dt.toordinal()
        for w, b in x["b"].items():
            tot += 1
            f = racer_feats(G, b["登録番号"], dn, w); f.update(fan_feats(b["登録番号"], dt, w))
            if "全国直近10走平均着順" not in f: miss += 1
            b.update(f)
    print(f"追加の値: {tot}艇中 全国直近成績なし {miss}")
