"""競走成績（K ファイルをまとめたテキスト k_*.txt.gz）→ レース結果と艇ごとの着順の CSV（分析用）。
使い方: python parse_k.py <k_*.txt.gz のあるフォルダ> <出力フォルダ>
出力:
  k_race.csv.gz      1行=1レース: 距離・天候・風・波・決まり手・各賭式の組番/払戻/人気
  k_boat_YYYY.csv.gz 1行=1艇: 着・登番・モーター・ボート・展示・進入・ST・レースタイム
番組表（data_b/、PR #16）とは「日付・場・R・艇」で突き合わせられる。
着は 1〜6 の数字のほか、F（フライング）L0/L1（出遅れ）K0/K1（欠場）S0〜S2（失格）などの記号がそのまま入る。
全艇フライングなどでレースが不成立のときは k_race の「不成立」が 1 になる。
"""
import sys, re, gzip, glob, csv, os
src, out = sys.argv[1], sys.argv[2]; os.makedirs(out, exist_ok=True)
Z = str.maketrans('０１２３４５６７８９ＦＬＫＳ．', '0123456789FLKS.')
HEAD = re.compile(r'^\s*(\d{1,2})R\s+(.*?)\s*H(\d+)m\s+(\S+)\s+風\s+(\S+)\s+(\d+)m\s+波\s+(\d+)cm')
PAY = re.compile(r'^\s+(単勝|２連単|２連複|３連単|３連複)\s+(\S+)\s+(\d+)(?:\s+人気\s+(\d+))?')
KINDS = ['単勝', '２連単', '２連複', '３連単', '３連複']
RH = ['日付', '場', 'R', 'レース名', '距離', '天候', '風向', '風速', '波高', '決まり手', '不成立']
for k in KINDS:
    n = k.replace('２', '2').replace('３', '3')
    RH += [n + '組番', n + '払戻', n + '人気']
BH = ['日付', '場', 'R', '艇', '着', '登番', 'モーター', 'ボート', '展示', '進入', 'ST', 'レースタイム']

fr = gzip.open(out + '/k_race.csv.gz', 'wt', encoding='utf-8', newline=''); wr = csv.writer(fr); wr.writerow(RH)
fbs = {}
def wb(year):
    if year not in fbs:
        f = gzip.open(f'{out}/k_boat_{year}.csv.gz', 'wt', encoding='utf-8', newline=''); w = csv.writer(f); w.writerow(BH); fbs[year] = (f, w)
    return fbs[year][1]

nr = nb = bad = 0; seen = set()
race = None
def flush():
    global race, nr
    if race:
        wr.writerow(race['row'] + sum((race['pay'].get(k, ['', '', '']) for k in KINDS), [])); nr += 1
    race = None

for f in sorted(glob.glob(src + '/**/k_*.txt.gz', recursive=True)):
    d = jcd = None
    for line in gzip.open(f, 'rt', encoding='utf-8'):
        line = line.rstrip('\n')
        if line.startswith('#FILE'):
            flush(); m = re.search(r'k(\d\d)(\d\d)(\d\d)', line); d = f'20{m.group(1)}-{m.group(2)}-{m.group(3)}'; jcd = None; continue
        m = re.match(r'^(\d\d)KBGN', line)
        if m:
            flush(); jcd = int(m.group(1))
            if (d, jcd) in seen: jcd = None
            else: seen.add((d, jcd))
            continue
        if re.match(r'^\d\dKEND', line): flush(); jcd = None; continue
        if jcd is None: continue
        m = HEAD.match(line)
        if m:
            flush()
            g = m.groups()
            race = {'row': [d, jcd, int(g[0]), g[1].replace('　', '').strip(), int(g[2]), g[3].replace('　', ''), g[4].replace('　', ''), int(g[5]), int(g[6]), '', 0], 'pay': {}, 'last': None}
            continue
        if race is None: continue
        if line.lstrip().startswith('着 艇'):
            race['row'][9] = line[line.find('ﾚｰｽﾀｲﾑ') + 6:].replace('　', '').strip() if 'ﾚｰｽﾀｲﾑ' in line else ''
            continue
        if 'レース不成立' in line:
            race['row'][10] = 1
            continue
        if re.match(r'^  \S.  [1-6] \d{4} ', line):
            # 固定幅で読む（欠場やフライングでは空欄や記号が入るため）
            def cell(a, b):
                v = line[a:b].strip()
                return v if any(c.isdigit() for c in v) or v in ('K', 'L', 'F') else ''
            chaku = line[2:4].translate(Z).strip()
            if chaku.isdigit(): chaku = str(int(chaku))
            st = line[40:48].strip()
            if not any(c.isdigit() for c in st) and st not in ('K', 'L'): st = ''
            wb(d[:4]).writerow([d, jcd, race['row'][2], int(line[6]), chaku, line[8:12],
                                cell(21, 25), cell(25, 30), cell(30, 36), cell(36, 40), st, cell(48, 60)]); nb += 1
            continue
        m = PAY.match(line)
        if m and m.group(1) not in race['pay']:
            race['pay'][m.group(1)] = [m.group(2), int(m.group(3)), m.group(4) or '']
flush()
fr.close()
for f, _ in fbs.values(): f.close()
print('レース', nr, '艇', nb)
