import math
from collections import defaultdict
from feats import rows
U = [x for x in rows if x.get("p_fav") and "1" in x["b"]]
def per(x): return "old" if x["d"] < "2023" else "new"
# 1) 選手ごと: 12R 1号艇のときの 1番人気 実/期待（旧期間）→ 新期間で再現するか
st = defaultdict(lambda: {"old":[0,0.0,0], "new":[0,0.0,0]})
for x in U:
    reg = x["b"]["1"]["登録番号"]; s = st[reg][per(x)]
    s[0] += x["outcome"]=="hit"; s[1] += x["p_fav"]; s[2] += 1
both = [(r, v) for r, v in st.items() if v["old"][2] >= 4 and v["new"][2] >= 4]
print("両期間で12R1号艇4回以上の選手:", len(both))
import statistics
xs = [v["old"][0]/v["old"][1] for r, v in both]; ys = [v["new"][0]/v["new"][1] for r, v in both]
mx, my = statistics.mean(xs), statistics.mean(ys)
cov = sum((a-mx)*(b-my) for a,b in zip(xs,ys)); r = cov/math.sqrt(sum((a-mx)**2 for a in xs)*sum((b-my)**2 for b in ys))
print(f"旧期間の比 と 新期間の比 の相関 r={r:+.2f}")
lo = [v for _, v in both if v["old"][0]/v["old"][1] < 0.6]; hi = [v for _, v in both if v["old"][0]/v["old"][1] >= 1.5]
for lab, g in (("旧で来なかった選手(比<0.6)", lo), ("旧でよく来た選手(比≥1.5)", hi)):
    H = sum(v["new"][0] for v in g); E = sum(v["new"][1] for v in g); n = sum(v["new"][2] for v in g)
    print(f"  {lab}: {len(g)}人 → 新期間 {n}回 的中{H} 期待{E:.1f} 比{H/E:.2f}")
# 逆向き（新→旧）
lo = [v for _, v in both if v["new"][0]/v["new"][1] < 0.6]; hi = [v for _, v in both if v["new"][0]/v["new"][1] >= 1.5]
for lab, g in (("新で来なかった選手(比<0.6)", lo), ("新でよく来た選手(比≥1.5)", hi)):
    H = sum(v["old"][0] for v in g); E = sum(v["old"][1] for v in g); n = sum(v["old"][2] for v in g)
    print(f"  {lab}: {len(g)}人 → 旧期間 {n}回 的中{H} 期待{E:.1f} 比{H/E:.2f}")
# 2) 日付順に、その日より前の「その選手が12R1号艇のときの1番人気 実−期待」で分ける（ローリング）
hist = defaultdict(lambda: [0, 0.0, 0])
buckets = defaultdict(lambda: {"old":[0,0.0,0], "new":[0,0.0,0]})
for x in sorted(U, key=lambda x: x["d"]):
    reg = x["b"]["1"]["登録番号"]; h = hist[reg]
    if h[2] >= 3:
        ratio = h[0]/h[1]
        b = "過去比<0.5" if ratio < 0.5 else "過去比0.5〜1.2" if ratio < 1.2 else "過去比≥1.2"
    else: b = "過去2回以下"
    s = buckets[b][per(x)]; s[0] += x["outcome"]=="hit"; s[1] += x["p_fav"]; s[2] += 1
    h[0] += x["outcome"]=="hit"; h[1] += x["p_fav"]; h[2] += 1
print("ローリング（その日より前の、同じ選手が12R1号艇だったときの1番人気 実/期待）")
for b in ("過去2回以下","過去比<0.5","過去比0.5〜1.2","過去比≥1.2"):
    s = " | ".join(f"{p} {buckets[b][p][2]}回 的中{buckets[b][p][0]} 比{buckets[b][p][0]/buckets[b][p][1]:.2f}" for p in ("old","new"))
    print(f"  {b}: {s}")
