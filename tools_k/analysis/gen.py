"""約500〜800通りの条件を機械的に作る。値の区切り（下位15%/30%・上位30%/15%）は2023年以降の分布で先に決める。"""
import pickle, math, numpy as np
import omura_verify as V
n = V.num
def load(extra_vars=None):
    rows = [x for x in pickle.load(open("rows.pkl","rb")) if x.get("b") and x["outcome"] in ("hit","miss") and x.get("p_fav")]
    return rows
def val(x, w, k):
    b = x["b"].get(w)
    if not b: return None
    v = b.get(k)
    if isinstance(v, str):
        if k == "展示ST":
            if not v.strip(): return None
            vv = n(v)
            return None if vv is None else (abs(vv) if "F" not in v else 0.0)
        return n(v)
    return v
# 派生（選手ごと）
def derive(x):
    for w, b in x["b"].items():
        zw, tw = n(b.get("全国勝率")), n(b.get("当地勝率"))
        b["当地−全国勝率"] = (tw - zw) if (zw is not None and tw) else None
        b["大村イン1着率"] = b["h_in_win"]/b["h_in_n"] if b.get("h_in_n", 0) >= 3 else None
        b["大村3連対率"] = b["h_top3"]/b["h_n"] if b.get("h_n", 0) >= 5 else None
        b["大村平均ST"] = b["h_st"] if b.get("h_n", 0) >= 3 else None
        b["今節平均着順"] = b.get("s_avg")
        b["今節前走着順"] = b.get("s_last")
        b["F数n"] = n(b.get("F数")) if b.get("F数") not in (None, "") else None
        b["チルトn"] = n(b.get("チルト"))
# 変数: (名前, 大きいほど良いか)
VARS = [("全国勝率",1),("全国2連率",1),("全国3連率",1),("当地勝率",1),("当地2連率",1),("当地3連率",1),
        ("モーター2連率",1),("モーター3連率",1),("ボート2連率",1),("ボート3連率",1),("展示タイム",0),("平均ST",0),
        ("展示ST",0),("チルトn",0),("年齢",0),("体重",0),("F数n",0),("当地−全国勝率",1),("大村イン1着率",1),("大村3連対率",1),
        ("大村平均ST",0),("今節平均着順",0),("今節前走着順",0)]
def favparts(x):
    f = x.get("fav")
    if not f or not f.startswith("1-"): return None
    return f.split("-")[1], f.split("-")[2]
def role_values(x, k, hib):
    """各役割の値を返す: 1号艇, 2着艇, 3着艇, 1号艇の順位(1=最良), 1号艇−他艇最良, 2〜4号艇の最良"""
    vals = {w: val(x, w, k) for w in "123456"}
    ok = {w: v for w, v in vals.items() if v is not None}
    fp = favparts(x)
    r = {}
    r["1号艇"] = vals["1"]
    r["1番人気の2着艇"] = vals[fp[0]] if fp else None
    r["1番人気の3着艇"] = vals[fp[1]] if fp else None
    if vals["1"] is not None and len(ok) >= 5:
        better = [w for w, v in ok.items() if w != "1" and ((v > vals["1"]) if hib else (v < vals["1"]))]
        r["1号艇の順位"] = 1 + len(better)
        others = [v for w, v in ok.items() if w != "1"]
        best = max(others) if hib else min(others)
        r["1号艇−他艇最良"] = (vals["1"] - best) if hib else (best - vals["1"])  # 正=1号艇が上
    else:
        r["1号艇の順位"] = None; r["1号艇−他艇最良"] = None
    inner = [ok[w] for w in "234" if w in ok]
    r["2〜4号艇の最良"] = (max(inner) if hib else min(inner)) if len(inner) == 3 else None
    return r
ROLES = ["1号艇","1番人気の2着艇","1番人気の3着艇","1号艇の順位","1号艇−他艇最良","2〜4号艇の最良"]
def race_vars(x):
    r = x["res_vars"] = {}
    r["12R1番人気オッズ"] = x["fodds"]; r["1頭支持率"] = x.get("p_head1"); r["2番人気との差"] = (x["odds2"] - x["fodds"]) if x.get("odds2") else None
    r["12R風速"] = x.get("wind"); r["12R波高"] = x.get("wave"); r["11R払戻"] = x.get("pay11"); r["10R払戻"] = x.get("pay10")
    r["A1人数"] = sum(1 for w in x["b"] if x["b"][w].get("級別") == "A1")
    r["B級人数"] = sum(1 for w in x["b"] if (x["b"][w].get("級別") or "").startswith("B"))
    r["F持ち人数(2-6)"] = sum(1 for w in "23456" if (val(x, w, "F数n") or 0) >= 1)
    r["チルト0以上の人数"] = sum(1 for w in "23456" if (val(x, w, "チルトn") or -9) >= 0)
    try: r["節日数"] = int(x.get("setsu_day") or 0)
    except: r["節日数"] = None
    return r
RACE_VARS = ["12R1番人気オッズ","1頭支持率","2番人気との差","12R風速","12R波高","11R払戻","10R払戻","A1人数","B級人数","F持ち人数(2-6)","チルト0以上の人数","節日数"]
def build(rows, extra_vars=()):
    vars_ = VARS + list(extra_vars)
    for x in rows: derive(x)
    new = [x for x in rows if x["d"] >= "2023"]
    names, cols = [], []
    def add_cont(label, getter, hib_good=True):
        vs = [getter(x) for x in rows]
        disc = np.array([v for v, x in zip(vs, rows) if v is not None and x["d"] >= "2023"], float)
        if len(disc) < 100 or len(set(disc.tolist())) < 3: return
        qs = {"下位15%": np.quantile(disc, .15), "下位30%": np.quantile(disc, .30), "上位30%": np.quantile(disc, .70), "上位15%": np.quantile(disc, .85)}
        for tag, q in qs.items():
            low = tag.startswith("下位")
            col = np.array([(-1 if v is None else (1 if ((v <= q) if low else (v >= q)) else 0)) for v in vs], np.int8)
            on = (col == 1).sum()
            if on < 40 or on > len(rows) - 40: continue
            names.append(f"{label} {tag}({'≤' if low else '≥'}{q:.3g})"); cols.append(col)
    for k, hib in vars_:
        for role in ROLES:
            g = (lambda x, k=k, hib=hib, role=role: role_values(x, k, hib)[role])
            if role == "1号艇の順位":
                vs = [g(x) for x in rows]
                for tag, f in (("1位", lambda v: v == 1), ("2位以下", lambda v: v >= 2), ("4位以下", lambda v: v >= 4), ("最下位", lambda v: v >= 6)):
                    col = np.array([(-1 if v is None else int(f(v))) for v in vs], np.int8)
                    if 40 <= (col == 1).sum() <= len(rows) - 40:
                        names.append(f"{k}: 1号艇が{tag}（{'大きい' if hib else '小さい'}ほど良い）"); cols.append(col)
            else:
                add_cont(f"{k}: {role}", g)
    for k in RACE_VARS:
        add_cont(f"レース: {k}", lambda x, k=k: race_vars(x)[k])
    return names, np.array(cols)
