"""場ごとの集計（分析用）: 1号艇の勝ち方、風、潮の満ち引き。
使い方: python analyze_venue.py <data_b のあるフォルダ> <data_k のあるフォルダ> <data_tide のあるフォルダ> <出力フォルダ>
  data_b … PR #16 の番組表 CSV、data_k … 競走成績 CSV、data_tide … 気象庁の潮位テキストと venue_station.csv
1号艇 = 1枠（進入ではなく枠番）。不成立レースは除く。1号艇の勝ち = 1号艇の着が 1。
「補正後の差」は、季節・レース番号・1号艇の級の偏りを除くため、同じ（場・月・R・1号艇の級）の平均からのずれを条件ごとに平均したもの。
"""
import sys, glob, gzip, os
import numpy as np, pandas as pd
B, K, T, OUT = sys.argv[1:5]; os.makedirs(OUT, exist_ok=True)
NAME = {1:'桐生',2:'戸田',3:'江戸川',4:'平和島',5:'多摩川',6:'浜名湖',7:'蒲郡',8:'常滑',9:'津',10:'三国',11:'びわこ',12:'住之江',
        13:'尼崎',14:'鳴門',15:'丸亀',16:'児島',17:'宮島',18:'徳山',19:'下関',20:'若松',21:'芦屋',22:'福岡',23:'唐津',24:'大村'}

br = pd.read_csv(f'{B}/b_race.csv.gz')
kr = pd.read_csv(f'{K}/k_race.csv.gz', dtype={'3連単組番': str})
kb = pd.concat([pd.read_csv(f, dtype={'着': str}) for f in sorted(glob.glob(f'{K}/k_boat_*.csv.gz'))])
b1 = pd.concat([pd.read_csv(f, usecols=['日付', '場', 'R', '艇', '級', '全国勝率']) for f in sorted(glob.glob(f'{B}/b_boat_*.csv.gz'))])
b1 = b1[b1['艇'] == 1].drop(columns='艇').rename(columns={'級': '1号艇級', '全国勝率': '1号艇勝率'})
k1 = kb[kb['艇'] == 1][['日付', '場', 'R', '着', '進入', 'ST']].rename(columns={'着': '1号艇着', '進入': '1号艇進入', 'ST': '1号艇ST'})
win = kb[kb['着'] == '1'][['日付', '場', 'R', '艇']].rename(columns={'艇': '1着艇'})
df = kr.merge(br[['日付', '場', 'R', '締切', '固定']], on=['日付', '場', 'R'], how='left') \
       .merge(k1, on=['日付', '場', 'R'], how='left').merge(win, on=['日付', '場', 'R'], how='left') \
       .merge(b1, on=['日付', '場', 'R'], how='left')
df = df[df['不成立'] != 1].copy()
df['1号艇勝ち'] = (df['1号艇着'] == '1').astype(int)
df['場名'] = df['場'].map(NAME)

# ---- 潮位（締切時刻の推算潮位） ----
vs = pd.read_csv(f'{T}/venue_station.csv', dtype=str)
st_of = {int(r['場']): r['地点記号'] for _, r in vs.iterrows() if isinstance(r['地点記号'], str)}
tide = {}  # (地点, 日付) -> 24時間の潮位(cm)
for code in set(st_of.values()):
    for f in glob.glob(f'{T}/{code}_*.txt.gz'):
        for line in gzip.open(f, 'rt', encoding='utf-8', errors='replace'):
            if len(line) < 80: continue
            try:
                h = [int(line[i:i + 3]) for i in range(0, 72, 3)]
                y, m, d = int(line[72:74]), int(line[74:76]), int(line[76:78])
            except ValueError:
                continue
            tide[(code, f'20{y:02d}-{m:02d}-{d:02d}')] = h
def tide_at(row):
    code = st_of.get(row['場'])
    if not code or not isinstance(row['締切'], str): return (np.nan, np.nan, np.nan)
    day = tide.get((code, row['日付']))
    if day is None: return (np.nan, np.nan, np.nan)
    nxt = tide.get((code, (pd.Timestamp(row['日付']) + pd.Timedelta(days=1)).strftime('%Y-%m-%d')))
    hh = day + ([nxt[0]] if nxt else [day[-1]])
    hm = row['締切'].split(':'); t = int(hm[0]) + int(hm[1]) / 60 + 0.05  # 締切の約3分後に発走
    t = min(t, 23.99)
    i = int(t); fr = t - i
    lv = hh[i] + (hh[i + 1] - hh[i]) * fr
    slope = hh[i + 1] - hh[i]              # cm/時
    return (lv, slope, max(day) - min(day))
tv = df.apply(tide_at, axis=1, result_type='expand'); tv.columns = ['潮位', '潮の速さ', '干満差']
df = pd.concat([df, tv], axis=1)
def phase(s):
    if np.isnan(s): return np.nan
    return '上げ潮' if s >= 10 else ('下げ潮' if s <= -10 else '潮止まり前後')
df['潮'] = df['潮の速さ'].map(phase)
for col, lab in (('潮位', ['潮位低', '潮位中', '潮位高']), ('干満差', ['小潮寄り', '中潮寄り', '大潮寄り'])):
    df[col + '帯'] = df.groupby('場')[col].transform(lambda s: pd.qcut(s, 3, labels=lab) if s.notna().sum() > 300 else np.nan)

# 季節・レース番号・1号艇の級の偏りを除いた差を見るため、同じ（場・月・R・1号艇の級）の平均からのずれを使う
df['月'] = df['日付'].str[5:7]
df['期待'] = df.groupby(['場', '月', 'R', '1号艇級'], dropna=False)['1号艇勝ち'].transform('mean')
df['ずれ'] = df['1号艇勝ち'] - df['期待']

# ---- 風 ----
df['風速帯'] = pd.cut(df['風速'], [-1, 1, 3, 5, 99], labels=['0-1m', '2-3m', '4-5m', '6m以上'])
# 風向は風の強さと重なるので、風向だけは風速帯もそろえた平均からのずれを使う
df['ずれ風'] = df['1号艇勝ち'] - df.groupby(['場', '月', 'R', '1号艇級', '風速帯'], dropna=False, observed=True)['1号艇勝ち'].transform('mean')

# ---- 場ごとの基本 ----
g = df.groupby(['場', '場名'])
base = pd.DataFrame({
    'レース数': g.size(),
    '1号艇1着率': g['1号艇勝ち'].mean() * 100,
    '1号艇の逃げ率': g.apply(lambda x: ((x['1着艇'] == 1) & (x['決まり手'] == '逃げ')).mean() * 100),
    '1号艇A級率': g['1号艇級'].apply(lambda s: s.isin(['A1', 'A2']).mean() * 100),
    '1号艇ST平均': g['1号艇ST'].apply(lambda s: pd.to_numeric(s, errors='coerce').mean()),
    '3連単配当中央値': g['3連単払戻'].median(),
    '3連単1万円以上率': g['3連単払戻'].apply(lambda s: (s >= 10000).mean() * 100),
})
km = df.groupby('場')['決まり手'].value_counts(normalize=True).unstack().fillna(0) * 100
base = base.join(km[['逃げ', '差し', 'まくり', 'まくり差し', '抜き', '恵まれ']].add_prefix('決まり手_'), on='場')
yr = df.assign(期=np.where(df['日付'] < '2021-06-01', '前半(〜2021/5)', '後半(2021/6〜)')).groupby(['場', '期'])['1号艇勝ち'].mean().unstack() * 100
base = base.join(yr.add_prefix('1号艇1着率_'), on='場')
base = base.round(2).reset_index()
base.to_csv(f'{OUT}/venue_base.csv', index=False)

# ---- 条件別（場 × 条件）: 1号艇1着率と場の平均との差 ----
def by(col, name, adj='ずれ'):
    t = df.dropna(subset=[col]).groupby(['場', '場名', col], observed=True).agg(size=('1号艇勝ち', 'size'), mean=('1号艇勝ち', 'mean'), adj=(adj, 'mean')).reset_index()
    t.columns = ['場', '場名', '条件', 'レース数', '1号艇1着率', '補正後の差']
    t['補正後の差'] *= 100
    t['1号艇1着率'] *= 100
    avg = df.groupby('場')['1号艇勝ち'].mean() * 100
    t['場平均との差'] = t['1号艇1着率'] - t['場'].map(avg)
    se = np.sqrt(t['場'].map(avg / 100 * (1 - avg / 100)) / t['レース数']) * 100
    t['目立つ'] = np.where((t['補正後の差'].abs() >= 3) & (t['補正後の差'].abs() >= 2.5 * se) & (t['レース数'] >= 500), '◎', '')
    t.insert(2, '条件の種類', name)
    return t.round(2)
cond = pd.concat([by('風速帯', '風速'), by('風向', '風向（風速もそろえた差）', 'ずれ風'), by('潮', '潮の動き'), by('潮位帯', '潮位'), by('干満差帯', '干満差'), by('天候', '天候')])
cond.to_csv(f'{OUT}/venue_conditions.csv', index=False)
print(base.to_string())
print(cond[cond['目立つ'] == '◎'].sort_values('補正後の差').to_string())
