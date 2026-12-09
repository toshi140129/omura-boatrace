"""尼崎で、赤字の年が出にくい買い方を広く探す（分析用・実際の投票はしない）。
条件（前のレース・天候・勝率差・展示・②・風・波・1号艇の級）と、券種・点数（人気上位から k 点）を組み合わせる。
2016-04〜2023-12（探す期間）だけで選び、2024-01〜（確かめる期間）は確認にだけ使う。
賭け金は仮に 1点100円。赤字の年の確率は、探す期間の選定では正規近似、最終の確認ではまねる（2万回）で出す。
※勝率差 = 12R の1号艇の全国勝率 − 12R のほかの5艇の全国勝率の最高（search_buy.py と同じ）。
使い方: python search_amagasaki.py <data_b> <data_k> <出力フォルダ>
"""
import sys, glob, itertools, os
import numpy as np, pandas as pd
B, K, OUT = sys.argv[1:4]; os.makedirs(OUT, exist_ok=True)
NAME = {1:'桐生',2:'戸田',3:'江戸川',4:'平和島',5:'多摩川',6:'浜名湖',7:'蒲郡',8:'常滑',9:'津',10:'三国',11:'びわこ',12:'住之江',
        13:'尼崎',14:'鳴門',15:'丸亀',16:'児島',17:'宮島',18:'徳山',19:'下関',20:'若松',21:'芦屋',22:'福岡',23:'唐津',24:'大村'}
SPLIT = '2024-01-01'

kr = pd.read_csv(f'{K}/k_race.csv.gz', dtype={'3連単組番': str})
kb = pd.concat([pd.read_csv(f, dtype={'着': str}) for f in sorted(glob.glob(f'{K}/k_boat_*.csv.gz'))])
bb = pd.concat([pd.read_csv(f, usecols=['日付', '場', 'R', '艇', '級', '全国勝率']) for f in sorted(glob.glob(f'{B}/b_boat_*.csv.gz'))])

# 10R・11R の 1〜3着
top = kb[kb['着'].isin(['1', '2', '3'])].pivot_table(index=['日付', '場', 'R'], columns='着', values='艇', aggfunc='first').reset_index()
top.columns = ['日付', '場', 'R', 'c1', 'c2', 'c3']
t10 = top[top['R'] == 10].drop(columns='R').add_suffix('_10').rename(columns={'日付_10': '日付', '場_10': '場'})
t11 = top[top['R'] == 11].drop(columns='R').add_suffix('_11').rename(columns={'日付_11': '日付', '場_11': '場'})

r12 = kr[(kr['R'] == 12) & (kr['不成立'] != 1)][['日付', '場', '天候', '風速', '波高', '3連単組番', '3連単払戻', '3連単人気']].copy()
b12 = bb[bb['R'] == 12]
w1 = b12[b12['艇'] == 1][['日付', '場', '級', '全国勝率']].rename(columns={'級': '級1', '全国勝率': '勝率1'})
wmax = b12[b12['艇'] != 1].groupby(['日付', '場'])['全国勝率'].max().rename('他艇最高').reset_index()
k12 = kb[kb['R'] == 12].copy()
k12['展示'] = pd.to_numeric(k12['展示'], errors='coerce')
k12['展示順位'] = k12.groupby(['日付', '場'])['展示'].rank(method='min')
e1 = k12[k12['艇'] == 1][['日付', '場', '展示順位']]
# 参考: 実際の進入が枠なりか（スタート展示の代わり。レース後に分かる情報なので条件には使わない）
k12['進入n'] = pd.to_numeric(k12['進入'], errors='coerce')
waku = k12.groupby(['日付', '場']).apply(lambda x: bool((x.sort_values('艇')['進入n'].diff().dropna() > 0).all()), include_groups=False).rename('枠なり').reset_index()

df = r12.merge(t10, on=['日付', '場'], how='left').merge(t11, on=['日付', '場'], how='left') \
        .merge(w1, on=['日付', '場'], how='left').merge(wmax, on=['日付', '場'], how='left') \
        .merge(e1, on=['日付', '場'], how='left').merge(waku, on=['日付', '場'], how='left')
df['場名'] = df['場'].map(NAME)
df['的中'] = (df['3連単人気'] == 1).astype(int)
df['払戻'] = np.where(df['的中'] == 1, df['3連単払戻'], 0)
df['11R1号艇1着'] = df['c1_11'] == 1
df['②'] = (df['c1_10'] == df['c1_11']) & (df['c2_10'] == df['c2_11']) & (df['c3_10'] == df['c3_11'])
df['勝率差'] = (df['勝率1'] - df['他艇最高']).round(2)
df['雨曇'] = df['天候'].astype(str).str.contains('雨|雪|曇')
df['期間'] = np.where(df['日付'] < SPLIT, '探す', '確かめる')

import math
def _cdf(z): return 0.5 * (1 + math.erf(z / math.sqrt(2)))
STAKE = 100; SIMS = 20000; MIN_N = 150
r12x = kr[(kr['R'] == 12) & (kr['不成立'] != 1)][['日付', '場', '単勝組番', '単勝払戻', '2連単払戻', '2連単人気', '2連複払戻', '2連複人気', '3連複払戻', '3連複人気']]
d = df[df['場'] == 13].merge(r12x, on=['日付', '場'], how='left').reset_index(drop=True)
d['10R1号艇1着'] = d['c1_10'] == 1
BETS = {  # 名前: (人気の列, 払戻の列, 点数)
    '3連単1番人気1点': ('3連単人気', '3連単払戻', 1), '3連単人気上位2点': ('3連単人気', '3連単払戻', 2),
    '3連単人気上位3点': ('3連単人気', '3連単払戻', 3), '3連単人気上位5点': ('3連単人気', '3連単払戻', 5),
    '3連複1番人気1点': ('3連複人気', '3連複払戻', 1), '3連複人気上位2点': ('3連複人気', '3連複払戻', 2),
    '2連単1番人気1点': ('2連単人気', '2連単払戻', 1), '2連単人気上位2点': ('2連単人気', '2連単払戻', 2),
    '2連複1番人気1点': ('2連複人気', '2連複払戻', 1), '単勝1号艇1点': (None, '単勝払戻', 1),
}
NET = {}; COST = {}
for b, (pc, vc, k) in BETS.items():
    hit = (d['単勝組番'].astype(str) == '1') if pc is None else (d[pc] <= k)
    pay = np.where(hit, d[vc].fillna(0), 0.0)
    NET[b] = pay - STAKE * k; COST[b] = STAKE * k
OPTS = {  # 条件をかけない選択肢を先に置く（同じレースを選ぶ条件のうち一番短いものを残すため）
    '前のレース': ['毎日', '11R1号艇1着', '10Rと11R1号艇1着'],
    '天候': ['どれでも', '雨曇以外', '晴のみ'],
    '勝率差': [None, -1.0, 0.0, 0.5, 1.0],
    '展示順位': [None, 1, 2, 3],
    '②で見送り': [False, True],
    '風速上限': [None, 2, 3, 4, 5],
    '波高上限': [None, 2],
    '1号艇の級': [None, 'A1', 'A級'],
}
def mask(o):
    m = np.ones(len(d), bool)
    if o['前のレース'] == '11R1号艇1着': m &= d['11R1号艇1着'].to_numpy()
    elif o['前のレース'] == '10Rと11R1号艇1着': m &= (d['11R1号艇1着'] & d['10R1号艇1着']).to_numpy()
    if o['天候'] == '晴のみ': m &= (d['天候'] == '晴').to_numpy()
    elif o['天候'] == '雨曇以外': m &= (~d['雨曇']).to_numpy()
    if o['勝率差'] is not None: m &= (d['勝率差'] > o['勝率差']).to_numpy()
    if o['展示順位'] is not None: m &= (d['展示順位'] <= o['展示順位']).to_numpy()
    if o['②で見送り']: m &= (~d['②']).to_numpy()
    if o['風速上限'] is not None: m &= (d['風速'] <= o['風速上限']).to_numpy()
    if o['波高上限'] is not None: m &= (d['波高'] <= o['波高上限']).to_numpy()
    if o['1号艇の級'] == 'A1': m &= (d['級1'] == 'A1').to_numpy()
    elif o['1号艇の級'] == 'A級': m &= d['級1'].isin(['A1', 'A2']).to_numpy()
    return m
def label(o):
    p = [o['前のレース']]
    if o['天候'] != 'どれでも': p.append(o['天候'])
    if o['勝率差'] is not None: p.append(f"勝率差>{o['勝率差']:+.1f}")
    if o['展示順位'] is not None: p.append(f"展示{o['展示順位']}位以内")
    if o['②で見送り']: p.append('②見送り')
    if o['風速上限'] is not None: p.append(f"風{o['風速上限']}m以下")
    if o['波高上限'] is not None: p.append(f"波{o['波高上限']}cm以下")
    if o['1号艇の級']: p.append(f"1号艇{o['1号艇の級']}")
    return '・'.join(p)
dt = pd.to_datetime(d['日付'])
tr = (d['期間'] == '探す').to_numpy(); te = ~tr
Y_TR = ((pd.Timestamp(SPLIT) - dt.min()).days) / 365.25
Y_TE = ((dt.max() - pd.Timestamp(SPLIT)).days + 1) / 365.25
def summary(net, cost, years):
    n = len(net)
    if n == 0: return dict(件数=0)
    lam = n / years; mu = lam * net.mean(); sd = math.sqrt(lam * (net ** 2).mean())
    return dict(件数=n, 年間回数=round(lam, 1), 的中率=round((net > 0).mean() * 100, 1),
                回収率=round((net.sum() + cost * n) / (cost * n) * 100, 1), 年間収支=round(mu), 赤字の年_近似=round(_cdf(-mu / sd) * 100, 1) if sd > 0 else 0.0)
keys = list(OPTS); combos = [dict(zip(keys, v)) for v in itertools.product(*OPTS.values())]
rows = []; seen = set()
h1 = tr & (dt < '2020-01-01').to_numpy(); h2 = tr & ~h1  # 探す期間の前半(2016-04〜2019)と後半(2020〜2023)
for o in combos:
    m = mask(o); mt = m & tr
    if mt.sum() < MIN_N: continue
    key = hash(m.tobytes())
    if key in seen: continue  # 同じレースを選ぶ条件は1つにまとめる（短い方が先に来る）
    seen.add(key)
    for b in BETS:
        s = summary(NET[b][mt], COST[b], Y_TR)
        a1, a2 = NET[b][m & h1], NET[b][m & h2]
        rows.append(dict(条件=label(o), 券種=b, _o=o, **{f'探す_{k}': v for k, v in s.items()},
                         探す_前半回収率=round((a1.sum() + COST[b] * len(a1)) / (COST[b] * len(a1)) * 100, 1) if len(a1) else np.nan,
                         探す_後半回収率=round((a2.sum() + COST[b] * len(a2)) / (COST[b] * len(a2)) * 100, 1) if len(a2) else np.nan))
cand = pd.DataFrame(rows)
print('試した組み合わせ', len(combos) * len(BETS), '件数条件を満たした', len(cand))
rng = np.random.default_rng(2)
def sim(net, years):
    if len(net) == 0: return np.full(SIMS, np.nan)
    lam = len(net) / years; n = rng.poisson(lam, SIMS); idx = rng.integers(0, len(net), n.sum())
    cs = np.r_[0, np.cumsum(net[idx])]; e = np.cumsum(n); s = np.r_[0, e[:-1]]
    return cs[e] - cs[s]
def check(sel, how):
    out = []
    for _, r in sel.iterrows():
        m = mask(r['_o']); b = r['券種']; net = NET[b]
        s2 = summary(net[m & te], COST[b], Y_TE); sm = sim(net[m & te], Y_TE)
        out.append(dict(選び方=how, 条件=r['条件'], 券種=b, **{k: v for k, v in r.items() if k.startswith('探す_')},
                        **{f'確かめる_{k}': v for k, v in s2.items()},
                        確かめる_収支下5pct=round(np.nanpercentile(sm, 5)), 確かめる_収支上95pct=round(np.nanpercentile(sm, 95)),
                        確かめる_赤字の年=round(np.nanmean(sm < 0) * 100, 1)))
    return out
res = []
# 今の条件（基準）
cur = cand[(cand['条件'] == '11R1号艇1着・勝率差>+0.0・風3m以下') & (cand['券種'] == '3連単1番人気1点')]
res += check(cur, '今の尼崎の条件')
res += check(cand.sort_values('探す_回収率', ascending=False).head(10), '探す期間の回収率が高い順')
res += check(cand.sort_values('探す_赤字の年_近似').head(10), '探す期間で赤字の年が出にくい順')
both = cand[(cand['探す_前半回収率'] > 100) & (cand['探す_後半回収率'] > 100)]
res += check(both.sort_values('探す_赤字の年_近似').head(10), '前半・後半とも100%超えで赤字の年が出にくい順')
out = pd.DataFrame(res)
out.to_csv(f'{OUT}/amagasaki_search.csv', index=False)
# 選んだ上位の確かめる期間での全体の傾向（選び方の甘さ）
for how in ['探す期間の回収率が高い順', '探す期間で赤字の年が出にくい順', '前半・後半とも100%超えで赤字の年が出にくい順']:
    x = out[out['選び方'] == how]
    print(how, '確かめる回収率 中央', x['確かめる_回収率'].median(), '100超え', (x['確かめる_回収率'] > 100).sum(), '/', len(x))
# 参考: 今の条件の年ごとの収支
cm = mask(cur.iloc[0]['_o'])
yy = pd.DataFrame({'年': dt.dt.year, 'net': NET['3連単1番人気1点'], 'm': cm})
yy = yy[yy['m']].groupby('年')['net'].agg(['count', 'sum']).rename(columns={'count': '件数', 'sum': '収支_1点100円'})
yy.to_csv(f'{OUT}/amagasaki_by_year.csv')
pd.set_option('display.width', 350); pd.set_option('display.max_columns', 40); pd.set_option('display.max_colwidth', 60)
print(yy.T.to_string())
print(out.drop(columns=[c for c in out.columns if c in ('探す_年間回数',)]).to_string())
print(Y_TR, Y_TE)
