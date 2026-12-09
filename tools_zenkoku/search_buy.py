"""買える場と条件を探す（分析用・実際の投票はしない）。
大村の今の買い方（omura_line_notify.py の favorite モード）を全場に当てはめ、場ごとに回収率が出る条件を探す。
  買い方: 11R で 1号艇が1着の日に、12R の 3連単 1番人気を1点買う
  見送り: 12R が雨・雪・曇り / 1号艇の全国勝率が他艇最高より1.0以上低い / 1号艇の展示タイムが4位以下 / 10Rと11Rの1〜3着が完全一致（②）
  ※チルトとスタート展示の進入は公式ファイルに無いので入れていない
的中 = 確定時の 3連単1番人気が当たり（確定の人気順で数える）。回収率 = 払戻 ÷ 投票額（1点100円換算）。
条件は 2016-04〜2023-12（探す期間）で選び、2024-01〜2026-11（確かめる期間）は選ぶのに使わない。
使い方: python search_buy.py <data_b> <data_k> <出力フォルダ>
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

def stats(x):
    n = len(x)
    if n == 0: return dict(件数=0, 的中率=np.nan, 回収率=np.nan)
    return dict(件数=n, 的中率=round(x['的中'].mean() * 100, 1), 回収率=round(x['払戻'].sum() / (100 * n) * 100, 1))

def boot_ci(x, reps=2000, seed=0):
    if len(x) < 20: return (np.nan, np.nan)
    r = np.random.default_rng(seed); p = x['払戻'].to_numpy()
    s = r.choice(p, size=(reps, len(p)), replace=True).mean(axis=1) / 100 * 100
    return (round(np.percentile(s, 5), 1), round(np.percentile(s, 95), 1))

# ---- 1) 大村の今の条件をそのまま全場に ----
def omura_rule(d):
    return d[d['11R1号艇1着'] & ~d['雨曇'] & (d['勝率差'] > -1.0) & (d['展示順位'] <= 3) & ~d['②']]
rows = []
for j, d in df.groupby('場'):
    for per in ['探す', '確かめる']:
        x = d[d['期間'] == per]
        rows.append(dict(場=j, 場名=NAME[j], 期間=per, 条件='12R全部', **stats(x)))
        rows.append(dict(場=j, 場名=NAME[j], 期間=per, 条件='大村の今の条件', **stats(omura_rule(x))))
base = pd.DataFrame(rows)
base.to_csv(f'{OUT}/buy_omura_rule_all.csv', index=False)

# ---- 2) 場ごとに条件を探す（探す期間だけで選ぶ） ----
OPTS = {
    '11R1号艇1着': [True, False],
    '天候': ['晴のみ', '雨曇以外', 'どれでも'],
    '勝率差': [-1.0, 0.0, None],
    '展示順位': [2, 3, None],
    '②で見送り': [True, False],
    '風速上限': [3, 5, None],
    '1号艇の級': ['A1', 'A級', None],
}
def apply(d, o):
    m = pd.Series(True, index=d.index)
    if o['11R1号艇1着']: m &= d['11R1号艇1着']
    if o['天候'] == '晴のみ': m &= d['天候'] == '晴'
    elif o['天候'] == '雨曇以外': m &= ~d['雨曇']
    if o['勝率差'] is not None: m &= d['勝率差'] > o['勝率差']
    if o['展示順位'] is not None: m &= d['展示順位'] <= o['展示順位']
    if o['②で見送り']: m &= ~d['②']
    if o['風速上限'] is not None: m &= d['風速'] <= o['風速上限']
    if o['1号艇の級'] == 'A1': m &= d['級1'] == 'A1'
    elif o['1号艇の級'] == 'A級': m &= d['級1'].isin(['A1', 'A2'])
    return d[m]
def label(o):
    p = []
    p.append('11R1号艇1着の日' if o['11R1号艇1着'] else '毎日')
    if o['天候'] != 'どれでも': p.append(o['天候'])
    if o['勝率差'] is not None: p.append(f"勝率差>{o['勝率差']:+.1f}")
    if o['展示順位'] is not None: p.append(f"展示{o['展示順位']}位以内")
    if o['②で見送り']: p.append('②見送り')
    if o['風速上限'] is not None: p.append(f"風{o['風速上限']}m以下")
    if o['1号艇の級']: p.append(f"1号艇{o['1号艇の級']}")
    return '・'.join(p)
keys = list(OPTS)
combos = [dict(zip(keys, v)) for v in itertools.product(*OPTS.values())]
MIN_N = 150  # 探す期間で最低これだけ買う日がある条件だけ
res = []
for j, d in df.groupby('場'):
    tr, te = d[d['期間'] == '探す'], d[d['期間'] == '確かめる']
    cand = []
    for o in combos:
        x = apply(tr, o)
        if len(x) < MIN_N: continue
        s = stats(x); cand.append((s['回収率'], o, s))
    cand.sort(key=lambda t: -t[0])
    for rank, (roi, o, s) in enumerate(cand[:3], 1):
        y = apply(te, o); s2 = stats(y); lo, hi = boot_ci(y)
        res.append(dict(場=j, 場名=NAME[j], 順位=rank, 条件=label(o), 探す_件数=s['件数'], 探す_的中率=s['的中率'], 探す_回収率=s['回収率'],
                        確かめる_件数=s2['件数'], 確かめる_的中率=s2['的中率'], 確かめる_回収率=s2['回収率'], 確かめる_回収率90区間=f'{lo}〜{hi}',
                        候補数=len(cand)))
rules = pd.DataFrame(res)
rules.to_csv(f'{OUT}/buy_rules_by_venue.csv', index=False)

# 大村の今の条件の詳細（参考: 進入が枠なりのときだけ）
om = df[df['場'] == 24]
ref = []
for per in ['探す', '確かめる', '全期間']:
    x = om if per == '全期間' else om[om['期間'] == per]
    a = omura_rule(x)
    ref.append(dict(期間=per, 条件='大村の今の条件', **stats(a)))
    ref.append(dict(期間=per, 条件='＋実際の進入が枠なり（参考）', **stats(a[a['枠なり'] == True])))
pd.DataFrame(ref).to_csv(f'{OUT}/buy_omura_detail.csv', index=False)

pd.set_option('display.width', 250)
print(base.pivot_table(index=['場', '場名'], columns=['条件', '期間'], values=['件数', '回収率']).to_string())
print(pd.DataFrame(ref).to_string())
print(rules[rules['順位'] == 1].to_string())
