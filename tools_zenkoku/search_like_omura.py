"""大村の条件はそのままにして、ほかの場で同じ型の条件を探す（分析用・実際の投票はしない）。
型: 前のレースの結果や1号艇の強さを見て、12R の 3連単1番人気を1点買う（大村と同じ）。
選び方は 2016-04〜2023-12 だけで決める: 150件以上、かつ前半(〜2019)と後半(2020〜2023)の両方で回収率100%超え。
その中で「悪い方の半分の回収率」が一番高い条件を場ごとに1つ選ぶ。悪い方の半分でも105%以上なら採用候補。
2024-01〜 は確かめるだけに使う。賭け金は仮に1点100円。
使い方: python search_like_omura.py <data_b> <data_k> <出力フォルダ>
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

STAKE = 100; SIMS = 20000; MIN_N = 150; ADOPT = 105.0
df['10R1号艇1着'] = df['c1_10'] == 1
df = df.reset_index(drop=True)
dt = pd.to_datetime(df['日付'])
tr = (df['期間'] == '探す').to_numpy(); te = ~tr
h1 = tr & (dt < '2020-01-01').to_numpy(); h2 = tr & ~h1
Y_TE = ((dt.max() - pd.Timestamp(SPLIT)).days + 1) / 365.25
NET = (df['払戻'] - STAKE).to_numpy(float)
OPTS = {
    '前のレース': ['毎日', '11R1号艇1着', '10Rと11R1号艇1着'],
    '天候': ['どれでも', '雨曇以外', '晴のみ'],
    '勝率差': [None, -1.0, 0.0, 0.5],
    '展示順位': [None, 2, 3],
    '②で見送り': [False, True],
    '風速上限': [None, 3, 5],
    '1号艇の級': [None, 'A1', 'A級'],
}
M = {('前のレース', '毎日'): np.ones(len(df), bool), ('前のレース', '11R1号艇1着'): df['11R1号艇1着'].to_numpy(bool),
     ('前のレース', '10Rと11R1号艇1着'): (df['11R1号艇1着'] & df['10R1号艇1着']).to_numpy(bool),
     ('天候', 'どれでも'): np.ones(len(df), bool), ('天候', '雨曇以外'): (~df['雨曇']).to_numpy(bool), ('天候', '晴のみ'): (df['天候'] == '晴').to_numpy(bool),
     ('②で見送り', False): np.ones(len(df), bool), ('②で見送り', True): (~df['②']).to_numpy(bool),
     ('1号艇の級', None): np.ones(len(df), bool), ('1号艇の級', 'A1'): (df['級1'] == 'A1').to_numpy(bool), ('1号艇の級', 'A級'): df['級1'].isin(['A1', 'A2']).to_numpy(bool)}
for v in OPTS['勝率差']: M[('勝率差', v)] = np.ones(len(df), bool) if v is None else (df['勝率差'] > v).to_numpy(bool)
for v in OPTS['展示順位']: M[('展示順位', v)] = np.ones(len(df), bool) if v is None else (df['展示順位'] <= v).to_numpy(bool)
for v in OPTS['風速上限']: M[('風速上限', v)] = np.ones(len(df), bool) if v is None else (df['風速'] <= v).to_numpy(bool)
keys = list(OPTS); combos = [dict(zip(keys, v)) for v in itertools.product(*OPTS.values())]
def mask(o):
    m = np.ones(len(df), bool)
    for k in keys: m &= M[(k, o[k])]
    return m
def label(o):
    p = [o['前のレース']]
    if o['天候'] != 'どれでも': p.append(o['天候'])
    if o['勝率差'] is not None: p.append(f"勝率差>{o['勝率差']:+.1f}")
    if o['展示順位'] is not None: p.append(f"展示{o['展示順位']}位以内")
    if o['②で見送り']: p.append('②見送り')
    if o['風速上限'] is not None: p.append(f"風{o['風速上限']}m以下")
    if o['1号艇の級']: p.append(f"1号艇{o['1号艇の級']}")
    return '・'.join(p)
roi = lambda x: (x.sum() + STAKE * len(x)) / (STAKE * len(x)) * 100 if len(x) else np.nan
CM = [mask(o) for o in combos]
VEN = {j: (df['場'] == j).to_numpy() for j in NAME}
rng = np.random.default_rng(3)
def sim(nets_list):  # 1年分をまねる（場ごとにポアソン×払戻の無作為抽出）
    tot = np.zeros(SIMS)
    for net in nets_list:
        if len(net) == 0: continue
        n = rng.poisson(len(net) / Y_TE, SIMS); idx = rng.integers(0, len(net), n.sum())
        cs = np.r_[0, np.cumsum(net[idx])]; e = np.cumsum(n); s = np.r_[0, e[:-1]]
        tot += cs[e] - cs[s]
    return tot
def boot_lo(net, reps=2000):
    if len(net) < 20: return np.nan
    s = rng.choice(net, size=(reps, len(net)), replace=True).mean(axis=1)
    return round((s.mean() * 0 + np.percentile(s, 5) + STAKE) / STAKE * 100, 1)
rows = []; pick_mask = {}
for j in NAME:
    v = VEN[j]; best = None
    if j == 24:
        o = None; m = v & df['11R1号艇1着'].to_numpy(bool) & (~df['雨曇']).to_numpy(bool) & (df['勝率差'] > -1.0).to_numpy(bool) & (df['展示順位'] <= 3).to_numpy(bool) & (~df['②']).to_numpy(bool)
        best = (np.nan, '今の大村の条件（そのまま）', m)
    else:
        for o, cm in zip(combos, CM):
            m = v & cm
            if (m & tr).sum() < MIN_N: continue
            a1, a2 = roi(NET[m & h1]), roi(NET[m & h2])
            if not (a1 > 100 and a2 > 100): continue
            sc = min(a1, a2)
            if best is None or sc > best[0]: best = (sc, label(o), m)
    if best is None:
        rows.append(dict(場=j, 場名=NAME[j], 条件='（前半・後半とも100%超えの条件なし）', 採用候補=False)); continue
    sc, lb, m = best
    ntr, nte = NET[m & tr], NET[m & te]
    sm = sim([nte])
    adopt = (j == 24) or (sc >= ADOPT)
    rows.append(dict(場=j, 場名=NAME[j], 条件=lb, 採用候補=adopt, 探す_件数=len(ntr), 探す_回収率=round(roi(ntr), 1),
                     探す_悪い方の半分=round(sc, 1) if sc == sc else np.nan,
                     確かめる_件数=len(nte), 確かめる_年間日数=round(len(nte) / Y_TE, 1), 確かめる_的中率=round((nte > 0).mean() * 100, 1) if len(nte) else np.nan,
                     確かめる_回収率=round(roi(nte), 1), 確かめる_回収率の下限90=boot_lo(nte),
                     確かめる_年間収支=round(nte.sum() / Y_TE), 確かめる_赤字の年=round((sm < 0).mean() * 100, 1),
                     少なすぎ注意=len(nte) < 60))
    pick_mask[j] = (m, adopt)
res = pd.DataFrame(rows)
res.to_csv(f'{OUT}/like_omura_by_venue.csv', index=False)
# まとめ買いの見込み（2024〜 の成績が続くと仮定）
def portfolio(js, name):
    m = np.zeros(len(df), bool)
    for j in js: m |= pick_mask[j][0]
    x = df[m & te]; net = NET[m & te]
    sm = sim([NET[pick_mask[j][0] & te] for j in js])
    return dict(組み合わせ=name, 場の数=len(js), 年間の買う回数=round(len(x) / Y_TE, 1), 年間の買える日数=round(x['日付'].nunique() / Y_TE, 1),
                回収率=round(roi(net), 1), 年間収支=round(net.sum() / Y_TE), 収支_下5pct=round(np.percentile(sm, 5)), 収支_上95pct=round(np.percentile(sm, 95)),
                赤字の年=round((sm < 0).mean() * 100, 1), 参考_1点2万円の年間収支=round(net.sum() / Y_TE * 200))
# 参考: 尼崎の今の条件（PROJECTION.md の条件）
pick_mask['尼崎今'] = (VEN[13] & df['11R1号艇1着'].to_numpy(bool) & (df['勝率差'] > 0).to_numpy(bool) & (df['風速'] <= 3).to_numpy(bool), False)
adopted = [j for j in pick_mask if pick_mask[j][1] and j not in (24, '尼崎今')]
good = [j for j in adopted if res.set_index('場').loc[j, '確かめる_回収率'] > 100]
pf = [portfolio([24], '大村だけ'), portfolio([24] + adopted, '大村＋採用候補ぜんぶ（2016〜2023だけで決めた）'),
      portfolio([24] + good, '大村＋採用候補のうち2024〜も100%超え（甘め）'),
      portfolio([24, '尼崎今'], '参考: 大村＋尼崎の今の条件')]
pf = pd.DataFrame(pf); pf.to_csv(f'{OUT}/like_omura_portfolio.csv', index=False)
pd.set_option('display.width', 350); pd.set_option('display.max_columns', 30); pd.set_option('display.max_colwidth', 50)
print(res.to_string()); print(pf.to_string())
print('採用候補', [NAME[j] for j in adopted]); print('うち2024〜も100%超え', [NAME[j] for j in good])
