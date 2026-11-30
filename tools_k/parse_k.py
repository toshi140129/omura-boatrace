"""kcache/ の K ファイルとファン手帳を展開して、分析用の小さい CSV にする。
使い方: python parse_k.py kcache data_k
出力:
- data_k/k_YYYY.csv.gz: 1行=1艇（日付,場,R,日目,種別,着,艇,登番,モーター,ボート,展示,進入,ST,レースタイム）
- data_k/fan/fanYYMM.txt.gz: ファン手帳の中身（UTF-8 に変換しただけ）
- data_k/samples/: K ファイルの見本3日分と、読めなかった行の例
"""
import os, sys, re, gzip, csv, subprocess, tempfile, unicodedata, glob, shutil
src, out = sys.argv[1], sys.argv[2]
os.makedirs(out + "/fan", exist_ok=True); os.makedirs(out + "/samples", exist_ok=True)

def extract(lzh):
    with tempfile.TemporaryDirectory() as t:
        subprocess.run(["lha", "-xqw=" + t, lzh], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        texts = []
        for p in sorted(glob.glob(t + "/**/*", recursive=True)):
            if os.path.isfile(p):
                texts.append(open(p, "rb").read().decode("cp932", errors="replace"))
        return "\n".join(texts)

# ファン手帳
for p in sorted(glob.glob(src + "/fan/*.lzh")):
    txt = extract(p)
    if txt:
        with gzip.open(out + "/fan/" + os.path.basename(p).replace(".lzh", ".txt.gz"), "wt", encoding="utf-8") as f:
            f.write(txt)

RACE = re.compile(r"^\s*(\d{1,2})R\s+(\S+)")
LINE = re.compile(r"^\s*(\S{1,2})\s+([1-6])\s+(\d{4})\s+(.+?)\s+(\d{1,3})\s+(\d{1,3})\s+(\d\.\d\d|\.|-)?\s*([1-6])?\s+([FL]?\d?\.\d\d|[FLKS]\S*|\.)?\s*(\d\.\d\d\.\d|\.|\S*)?\s*$")
bad = []
samples = {"231130", "190615", "170301"}
years = {}
files = sorted(glob.glob(src + "/k/*.lzh"))
for i, p in enumerate(files):
    ymd = os.path.basename(p)[1:7]
    d = f"20{ymd[:2]}-{ymd[2:4]}-{ymd[4:]}"
    txt = extract(p)
    if not txt: continue
    if ymd in samples:
        open(f"{out}/samples/k{ymd}.txt", "w", encoding="utf-8").write(txt)
    w = years.get(d[:4])
    if w is None:
        f = gzip.open(f"{out}/k_{d[:4]}.csv.gz", "wt", encoding="utf-8", newline="")
        w = csv.writer(f); w.writerow(["日付","場","R","日目","種別","着","艇","登番","モーター","ボート","展示","進入","ST","レースタイム"])
        years[d[:4]] = (f, w); w = (f, w)
    f, w = w
    jcd = ""; rno = ""; kind = ""; day = ""; in_race = False
    for raw in txt.splitlines():
        line = unicodedata.normalize("NFKC", raw)
        m = re.match(r"^(\d\d)KBGN", line)
        if m: jcd = m.group(1); day = ""; continue
        m = re.search(r"第\s*(\d+)日", line)
        if m and jcd and not rno: day = m.group(1)
        m = RACE.match(line)
        if m and ("H" in line or "m" in line):
            rno, kind = m.group(1), m.group(2); in_race = True; continue
        if re.match(r"^(\d\d)KEND", line): jcd = rno = ""; continue
        if not (jcd and rno): continue
        t = line.split()
        if len(t) >= 4 and re.fullmatch(r"[1-6]", t[1] if len(t) > 1 else "") and re.fullmatch(r"\d{4}", t[2]) and re.fullmatch(r"\S{1,2}", t[0]):
            mm = LINE.match(line)
            if mm:
                g = mm.groups()
                w.writerow([d, jcd, rno, day, kind, g[0], g[1], g[2], g[4], g[5], g[6] or "", g[7] or "", g[8] or "", g[9] or ""])
            else:
                if len(bad) < 300: bad.append(raw)
    if i % 300 == 0: print(f"{i}/{len(files)}", flush=True)
for f, w in years.values(): f.close()
open(out + "/samples/bad_lines.txt", "w", encoding="utf-8").write("\n".join(bad))
print("読めなかった行:", len(bad))
