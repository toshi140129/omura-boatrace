import math, numpy as np
from feats import F, rows
from sklearn.linear_model import LogisticRegression
U = [x for x in rows if x.get("p_fav")]
keys = [k for k in F if not k.startswith(("A14",))]
def vec(x):
    v = []
    for k in keys:
        try: a = F[k](x)
        except Exception: a = None
        v.append(1.0 if a else 0.0)
    v.append(math.log(x["p_fav"]/(1-x["p_fav"])))
    return v
X = np.array([vec(x) for x in U]); y = np.array([x["outcome"]=="hit" for x in U]); old = np.array([x["d"]<"2023" for x in U])
go = np.array([bool(x["go"]) for x in U]); pay = np.array([x["pay"] if x["outcome"]=="hit" else 0 for x in U]); pf = np.array([x["p_fav"] for x in U])
for tr_name, tr, te in (("2023〜で学習→〜2022で検証", ~old, old), ("〜2022で学習→2023〜で検証", old, ~old)):
    m = LogisticRegression(C=0.3, max_iter=2000).fit(X[tr], y[tr])
    p = m.predict_proba(X[te])[:,1]
    # 市場だけのモデル
    m0 = LogisticRegression(C=1e6, max_iter=2000).fit(X[tr][:, -1:], y[tr]); p0 = m0.predict_proba(X[te][:, -1:])[:,1]
    ll = lambda q: -np.mean(y[te]*np.log(q)+(1-y[te])*np.log(1-q))
    print(f"## {tr_name}: 対数損失 全項目 {ll(p):.4f} / オッズだけ {ll(p0):.4f}（小さいほど良い）")
    edge = p/p0
    for lab, mask in (("全日", np.ones(te.sum(), bool)), ("買う日", go[te])):
        e = edge[mask]; yy = y[te][mask]; pp = pay[te][mask]
        qs = np.quantile(e, [0.2])
        low = e <= qs[0]
        f = lambda s: f"{s.sum()}日 的中{yy[s].mean()*100:.1f}% 回収{pp[s].mean():.0f}%"
        print(f"  {lab}: モデルが『来にくい』と見た下位20% {f(low)} / 残り {f(~low)}")
