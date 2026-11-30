import sys, math, pickle, numpy as np
sys.path.insert(0, "..")
import gen
rows = gen.load()
extra = []
if len(sys.argv) > 1 and sys.argv[1] == "extra":
    import extra_feats; extra_feats.attach(rows); extra = extra_feats.EXTRA_VARS
names, M = gen.build(rows, extra)
print("条件数", len(names), "日数", M.shape[1])
old = np.array([x["d"] < "2023" for x in rows]); go = np.array([bool(x["go"]) for x in rows])
hit = np.array([x["outcome"] == "hit" for x in rows], float); pf = np.array([x["p_fav"] for x in rows]); pay = np.array([x["pay"] if x["outcome"]=="hit" else 0 for x in rows], float)
def zs(M, hit, mask_univ, pf=pf, pay=pay):
    out = {}
    for p, pm in (("new", ~old), ("old", old)):
        m = mask_univ & pm
        base = hit[m].sum() / pf[m].sum()
        q = np.minimum(pf * base, 0.95)
        on = (M == 1) & m[None, :]
        H = on @ hit; E = on @ q; Vv = on @ (q * (1 - q)); N = on.sum(1)
        out[p] = ((H - E) / np.sqrt(np.maximum(Vv, 1e-9)), N, H, E, (on @ pay) / np.maximum(N, 1))
    return out
results = {}
for uname, um in (("全日", np.ones(len(rows), bool)), ("買う日", go)):
    r = zs(M, hit, um); results[uname] = r
    zn, zo = r["new"][0], r["old"][0]
    ok = (r["new"][1] >= 15) & (r["old"][1] >= 15)
    rep_bad = ok & (zn <= -1.5) & (zo <= -1.5); rep_good = ok & (zn >= 1.5) & (zo >= 1.5)
    # 偶然との比較: 日付ごとの結果（的中・払戻・オッズ）を期間内でシャッフル
    rng = np.random.default_rng(0); nb, ng = [], []; minz = []
    for it in range(200):
        h2 = hit.copy(); p2 = pf.copy(); y2 = pay.copy()
        for pm in (~old & um, old & um):
            idx = np.where(pm)[0]; perm = rng.permutation(idx); h2[idx] = hit[perm]; p2[idx] = pf[perm]; y2[idx] = pay[perm]
        rr = zs(M, h2, um, p2, y2)
        a, b = rr["new"][0], rr["old"][0]
        nb.append((ok & (a <= -1.5) & (b <= -1.5)).sum()); ng.append((ok & (a >= 1.5) & (b >= 1.5)).sum())
    print(f"\n### {uname}: 両期間で『来ない』(z≤−1.5) {rep_bad.sum()}本（偶然なら平均{np.mean(nb):.1f}本、95%で{np.quantile(nb,.95):.0f}本まで） / 両期間で『よく来る』 {rep_good.sum()}本（偶然 平均{np.mean(ng):.1f}本、95%で{np.quantile(ng,.95):.0f}本）")
    for lab, sel in (("来ない", rep_bad), ("よく来る", rep_good)):
        idx = np.where(sel)[0]; idx = idx[np.argsort(zn[idx] + zo[idx])] if lab == "来ない" else idx[np.argsort(-(zn[idx] + zo[idx]))]
        for i in idx[:40]:
            print(f"  [{lab}] {names[i]}  2023〜 {r['new'][1][i]}日 的中{int(r['new'][2][i])}(期待{r['new'][3][i]:.1f}) 回収{r['new'][4][i]:.0f}% z{zn[i]:+.1f} | 〜2022 {r['old'][1][i]}日 的中{int(r['old'][2][i])}(期待{r['old'][3][i]:.1f}) 回収{r['old'][4][i]:.0f}% z{zo[i]:+.1f}")
pickle.dump((names, results), open("res500.pkl", "wb"))
