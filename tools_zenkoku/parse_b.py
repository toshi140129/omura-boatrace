"""番組表（B ファイルをまとめたテキスト b_*.txt.gz）→ レース表と艇表の CSV（分析用）。
使い方: python parse_b.py <b_*.txt.gz のあるフォルダ> <出力フォルダ>
出力: b_race.csv.gz（1行=1レース: 締切時刻・進入固定・節名）、b_boat_YYYY.csv.gz（1行=1艇: 勝率・モーター2連率・今節成績など）
"""
import sys, re, gzip, glob, csv, os
src, out = sys.argv[1], sys.argv[2]; os.makedirs(out, exist_ok=True)
Z = str.maketrans('０１２３４５６７８９：', '0123456789:')
HEAD = re.compile(r'^\s*(\d{1,2})Ｒ\s+(\S+)\s*(.*?)Ｈ(\d+)ｍ\s+電話投票締切予定\s*(\d{1,2}):(\d{2})')
BOAT = re.compile(r'^([1-6]) (\d{4})(.{4})(\d{2})(.{2})(\d{2})([AB][12])\s*(\d+\.\d\d)\s*(\d+\.\d\d)\s*(\d+\.\d\d)\s*(\d+\.\d\d)\s*(\d+)\s+(\d+\.\d\d)\s*(\d+)\s+(\d+\.\d\d)(.*)$')
fr = gzip.open(out + '/b_race.csv.gz', 'wt', encoding='utf-8', newline=''); wr = csv.writer(fr)
wr.writerow(['日付', '場', 'R', '種別B', '固定', '締切', '節名'])
BH = ['日付', '場', 'R', '艇', '登番', '級', '全国勝率', '全国2率', '当地勝率', '当地2率', 'モーター', 'モーター2率', 'ボート', 'ボート2率', '今節', '早見']
fbs = {}
def wb(year):
    if year not in fbs:
        f = gzip.open(f'{out}/b_boat_{year}.csv.gz', 'wt', encoding='utf-8', newline=''); w = csv.writer(f); w.writerow(BH); fbs[year] = (f, w)
    return fbs[year][1]
nr = nb = bad = 0; seen = set()
for f in sorted(glob.glob(src + '/**/b_*.txt.gz', recursive=True)):
    d = jcd = R = None; title = ''
    for line in gzip.open(f, 'rt', encoding='utf-8'):
        line = line.rstrip('\n')
        if line.startswith('#FILE'):
            m = re.search(r'b(\d\d)(\d\d)(\d\d)', line); d = f'20{m.group(1)}-{m.group(2)}-{m.group(3)}'; jcd = None; continue
        m = re.match(r'^(\d\d)BBGN', line)
        if m:
            jcd = int(m.group(1)); R = None; title = ''
            if (d, jcd) in seen: jcd = None
            else: seen.add((d, jcd))
            continue
        if re.match(r'^\d\dBEND', line): jcd = None; continue
        if jcd is None: continue
        if not title and line.startswith('ボートレース'):
            p = re.split(r' {2,}', line.strip()); title = p[2] if len(p) > 2 else ''
        t = line.translate(Z)
        m = HEAD.match(t)
        if m:
            R = int(m.group(1)); wr.writerow([d, jcd, R, m.group(2), int('進入固定' in m.group(3)), f'{int(m.group(5)):02d}:{m.group(6)}', title]); nr += 1; continue
        if R and line[:1] in '123456' and line[1:2] == ' ':
            m = BOAT.match(line)
            if m:
                g = m.groups(); tail = g[15]
                wb(d[:4]).writerow([d, jcd, R, g[0], g[1], g[6]] + list(g[7:15]) + [tail[:-2].rstrip() if len(tail) > 2 else '', tail[-2:].strip()]); nb += 1
            else:
                bad += 1
                if bad <= 20: print('読めない行:', d, jcd, R, line)
fr.close()
for f, _ in fbs.values(): f.close()
print('レース', nr, '艇', nb, '読めない行', bad)
