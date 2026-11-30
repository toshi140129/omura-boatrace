import sys, math
from feats import F, rows
def per(x): return "old" if x["d"] < "2023" else "new"
def run(U, label):
    base = {}
    for p in ("new","old"):
        rs = [x for x in U if per(x)==p]
        base[p] = sum(1 for x in rs if x["outcome"]=="hit")/sum(x["p_fav"] for x in rs)
    out = []
    for k, fn in F.items():
        z = {}; info = {}
        for p in ("new","old"):
            on = []
            for x in U:
                if per(x)!=p: continue
                try: v = fn(x)
                except Exception: v = None
                if v: on.append(x)
            H = sum(1 for x in on if x["outcome"]=="hit")
            q = [min(0.95, x["p_fav"]*base[p]) for x in on]
            E = sum(q); V = sum(a*(1-a) for a in q)
            z[p] = (H-E)/math.sqrt(V) if V else 0
            roi = sum(x["pay"] for x in on if x["outcome"]=="hit")/len(on) if on else 0
            info[p] = f"{len(on):4d}日 的中{H:3d}(期待{E:5.1f}) 回収{roi:5.0f}% z{z[p]:+.1f}"
        out.append((z["new"]+z["old"], k, info, z))
    out.sort()
    print(f"### {label}  基準(実/市場期待) new {base['new']:.2f} old {base['old']:.2f}")
    for s, k, info, z in out:
        mark = "★" if z["new"] < -1 and z["old"] < -1.65 else ("☆" if z["new"] > 1 and z["old"] > 1.65 else "")
        print(f"{mark:1s}{k[:44]:46s} 2023〜 {info['new']} | 〜2022 {info['old']}")
U = [x for x in rows if x.get("p_fav")]
run(U, "全日")
run([x for x in U if x["go"]], "買う日（確定方針）")
