"""過去の成績がこの先も続くと仮定した年間の見込み（分析用・実際の投票はしない）。
買い方は search_buy.py と同じ（12R 3連単1番人気を1点）。賭け金は仮に 1点100円。
回収率は 2024-01〜（確かめる期間）と 全期間 の2通りで計算する。
運の振れ幅: 1年の買う回数をポアソン分布で、1回ごとの払戻をその期間の実績から無作為に選んで1年分を何万回もまねる。
使い方: python project_buy.py <data_b> <data_k> <出力フォルダ>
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

STAKE = 100  # 仮の賭け金（1点）
REAL = 20000  # 参考: 今の大村の1点の額
SIMS = 20000
RULES = {
    13: ('尼崎', lambda d: d['11R1号艇1着'] & (d['勝率差'] > 0) & (d['風速'] <= 3)),
    3:  ('江戸川', lambda d: d['11R1号艇1着'] & (d['天候'] == '晴') & (d['展示順位'] <= 2) & (d['風速'] <= 5)),
    23: ('唐津', lambda d: (d['天候'] == '晴') & (d['展示順位'] <= 3) & ~d['②'] & (d['風速'] <= 3)),
    14: ('鳴門', lambda d: (d['天候'] == '晴') & (d['勝率差'] > 0) & (d['展示順位'] <= 2) & ~d['②'] & (d['風速'] <= 5) & (d['級1'] == 'A1')),
    17: ('宮島', lambda d: d['11R1号艇1着'] & (d['天候'] == '晴') & (d['勝率差'] > 0) & (d['展示順位'] <= 2) & (d['風速'] <= 3)),
    24: ('大村', lambda d: d['11R1号艇1着'] & ~d['雨曇'] & (d['勝率差'] > -1.0) & (d['展示順位'] <= 3) & ~d['②']),
}
dt = pd.to_datetime(df['日付'])
end = dt.max()
YEARS = {'確かめる': ((end - pd.Timestamp(SPLIT)).days + 1) / 365.25,
         '全期間': ((end - dt.min()).days + 1) / 365.25}
rng = np.random.default_rng(1)
pick = {}
for j, (nm, f) in RULES.items():
    d = df[df['場'] == j]
    d = d[f(d).fillna(False)]
    pick[j] = {'確かめる': d[d['期間'] == '確かめる']['払戻'].to_numpy(float), '全期間': d['払戻'].to_numpy(float)}

def sim_year(js, per):
    tot = np.zeros(SIMS)
    for j in js:
        p = pick[j][per]; lam = len(p) / YEARS[per]
        n = rng.poisson(lam, SIMS)
        idx = rng.integers(0, len(p), n.sum())
        pay = np.add.reduceat(p[idx], np.r_[0, np.cumsum(n)[:-1]]) if n.sum() else np.zeros(SIMS)
        pay = np.where(n > 0, pay, 0)
        tot += pay - STAKE * n
    return tot

rows = []
groups = [([j], RULES[j][0]) for j in RULES] + [([24, 13], '大村＋尼崎')]
for js, nm in groups:
    for per in ['確かめる', '全期間']:
        n_all = sum(len(pick[j][per]) for j in js); pay_all = sum(pick[j][per].sum() for j in js)
        hits = sum((pick[j][per] > 0).sum() for j in js)
        per_year = n_all / YEARS[per]; roi = pay_all / (STAKE * n_all)
        stake_y = per_year * STAKE; pay_y = stake_y * roi
        s = sim_year(js, per)
        rows.append(dict(対象=nm, 回収率の元=per, 元の件数=n_all, 的中率=round(hits / n_all * 100, 1), 回収率=round(roi * 100, 1),
                         年間の買う回数=round(per_year, 1), 年間投票額=round(stake_y), 年間払戻=round(pay_y), 年間収支=round(pay_y - stake_y),
                         収支_下5pct=round(np.percentile(s, 5)), 収支_中央=round(np.median(s)), 収支_上95pct=round(np.percentile(s, 95)),
                         赤字の年の確率=round((s < 0).mean() * 100, 1),
                         参考_1点2万円の年間収支=round((pay_y - stake_y) * REAL / STAKE),
                         参考_1点2万円の下5pct=round(np.percentile(s, 5) * REAL / STAKE), 参考_1点2万円の上95pct=round(np.percentile(s, 95) * REAL / STAKE)))
out = pd.DataFrame(rows)
out.to_csv(f'{OUT}/buy_projection.csv', index=False)
pd.set_option('display.width', 300); pd.set_option('display.max_columns', 30)
print(YEARS); print(out.to_string())
