import sys, os, csv, pickle
from collections import defaultdict
S = os.path.dirname(os.path.abspath(__file__)) + "/../"
sys.path.insert(0, S)
import omura_verify as V
D = S + "d/"
def rd(name):
    out = []
    for p in ("data_2016_2021_", "data_2022_", "new_"):
        f = D + p + name
        if os.path.exists(f) and os.path.getsize(f) > 0:
            out += V.read_csv(f)
    return out
# merged folder for V.Data
M = S + "merged/"; os.makedirs(M, exist_ok=True)
for n in ["omura_results.csv","omura_daily_extra.csv","omura_racers.csv","omura_racers_extra.csv","omura_12r_odds.csv","omura_meta.csv","omura_races.csv"]:
    rows = rd(n)
    keys = list(rows[0].keys())
    seen = set(); uniq = []
    for r in rows:
        k = (r["日付"], r.get("R",""), r.get("枠",""))
        if k in seen: continue
        seen.add(k); uniq.append(r)
    uniq.sort(key=lambda r: (r["日付"], int(r.get("R") or 0), int(r.get("枠") or 0)))
    with open(M+n, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, keys, extrasaction="ignore"); w.writeheader(); w.writerows(uniq)
data = V.Data(M)
racers = V.read_csv(M+"omura_racers.csv")
extra = defaultdict(dict)
for r in V.read_csv(M+"omura_racers_extra.csv"):
    extra[(r["日付"], r["R"])][r["枠"]] = r
meta = {r["日付"]: r for r in V.read_csv(M+"omura_meta.csv")}
byday = defaultdict(lambda: defaultdict(dict))
for r in racers:
    byday[r["日付"]][r["R"]][r["枠"]] = r
# rolling racer history (only strictly earlier dates)
H = defaultdict(lambda: {"n":0,"top3":0,"win":0,"in_n":0,"in_win":0,"st_sum":0.0,"st_n":0,"f":0,"in_top3":0})
SETSU = defaultdict(list)  # (節名,登録番号) -> list of 着順 earlier in 節
dates = sorted(data.res)
prev_meta = None; setsu_id = 0
rows = []
for d in dates:
    mt = meta.get(d, {}).get("節名", "")
    if mt != prev_meta: setsu_id += 1; prev_meta = mt
    r = data.res[d]
    boats = byday[d].get("12", {})
    row = {"d": d, "c1": V.cond1(r), "c2": V.cond2(r), "has12": V.has12(r)}
    if V.has12(r) and boats:
        sg = V.correct_signs(r, boats)
        row["signs"] = sg
        row["go"] = row["c1"] and row["c2"] and not any(v is True for v in sg.values())
        oc = V.outcome(data, d)
        row["outcome"], row["pay"] = oc
        fav = None; fodds = None
        o = data.odds.get(d)
        if o:
            fav = V.favorite(data, d); fodds = o[fav]
            srt = sorted(o.values())
            row["odds2"] = srt[1]
            p = {c: 0.75/v for c, v in o.items()}
            tot = sum(p.values())
            row["p_head1"] = sum(v for c, v in p.items() if c.startswith("1-"))/tot
            row["p_fav"] = p[fav]/tot
        row["fav"] = fav; row["fodds"] = fodds
        row["weather"] = r.get("12R_天気",""); row["wind"] = V.num(r.get("12R_風速")); row["wdir"] = r.get("12R_風向")
        row["wave"] = V.num(r.get("12R_波高")); row["kind"] = r.get("開催種別"); row["grade"] = meta.get(d,{}).get("グレード","")
        row["setsu_day"] = r.get("節日数")
        row["res12"] = "-".join(V.trio(r,12))
        row["pay11"] = V.num(r.get("11R_払戻")); row["pay10"] = V.num(r.get("10R_払戻"))
        row["pop11"] = r.get("11R_人気"); row["trio11"] = "-".join(V.trio(r,11)); row["trio10"] = "-".join(V.trio(r,10))
        b = {}
        for w, x in boats.items():
            reg = x["登録番号"]; h = H[reg]
            ex = extra[(d,"12")].get(w, {})
            st_list = SETSU[(setsu_id, reg)]
            b[w] = dict(x)
            b[w].update({"支部": ex.get("支部",""), "部品交換": ex.get("部品交換",""), "プロペラ": ex.get("プロペラ",""),
                "h_n": h["n"], "h_top3": h["top3"], "h_win": h["win"], "h_in_n": h["in_n"], "h_in_win": h["in_win"], "h_in_top3": h["in_top3"],
                "h_st": (h["st_sum"]/h["st_n"]) if h["st_n"] else None, "h_f": h["f"],
                "s_n": len(st_list), "s_avg": (sum(st_list)/len(st_list)) if st_list else None,
                "s_last": st_list[-1] if st_list else None})
        row["b"] = b
    rows.append(row)
    # update history with today's 10-12R
    for R, bb in byday[d].items():
        for w, x in bb.items():
            reg = x["登録番号"]; h = H[reg]
            ch = x.get("着順","")
            try: c = int(ch)
            except: c = None
            st = x.get("本番ST","")
            if "F" in st: h["f"] += 1
            stv = V.num(st)
            if stv is not None and "F" not in st and "L" not in st: h["st_sum"] += stv; h["st_n"] += 1
            if c is None and not ch: continue
            h["n"] += 1
            if c == 1: h["win"] += 1
            if c is not None and c <= 3: h["top3"] += 1
            if x.get("本番進入") == "1" or (not x.get("本番進入") and w == "1"):
                h["in_n"] += 1
                if c == 1: h["in_win"] += 1
                if c is not None and c <= 3: h["in_top3"] += 1
            SETSU[(setsu_id, reg)].append(c if c is not None else 6)
pickle.dump(rows, open(S+"w/rows.pkl","wb"))
n = [x for x in rows if x.get("b")]
print(len(rows), len(n), sum(1 for x in n if x["fav"]), sum(1 for x in n if x["go"]), sum(1 for x in n if x["c1"] and x["c2"]))
import collections
print(collections.Counter(x["outcome"] for x in n))
print("fav head1", collections.Counter(x["fav"][:1] for x in n if x["fav"]))
cov = [x for x in n if x["d"]>="2018"]
print("h_in_n>0 for b1", sum(1 for x in cov if x["b"].get("1",{}).get("h_in_n",0)>0)/len(cov))
print("s_n>0 for b1", sum(1 for x in cov if x["b"].get("1",{}).get("s_n",0)>0)/len(cov))
