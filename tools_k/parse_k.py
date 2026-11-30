"""K ファイル（競走成績）とファン手帳を、分析用の小さい CSV にする。
使い方: python parse_k.py <lzh を置いたフォルダ> <出力フォルダ>
出力:
- k_YYYY.csv.gz: 1行=1艇（日付,場,R,日目,種別,着,艇,登番,モーター,ボート,展示,進入,ST,レースタイム）
- fan/fanYYMM.bin.gz: ファン手帳（固定長・Shift_JIS のまま）
"""
import os, sys, re, gzip, csv, subprocess, tempfile, glob

def extract_bytes(lzh):
    with tempfile.TemporaryDirectory() as t:
        subprocess.run(["lha", "-xqw=" + t, lzh], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return b"".join(open(p, "rb").read() for p in sorted(glob.glob(t + "/**/*", recursive=True)) if os.path.isfile(p))

RACE = re.compile(r"^\s{1,4}(\d{1,2})R\s+(\S+)")
DAY = re.compile(r"第\s*(\d+)日")

def parse_text(txt, d, w, bad):
    jcd = rno = kind = day = ""
    for line in txt.splitlines():
        m = re.match(r"^(\d\d)KBGN", line)
        if m: jcd, rno, day = m.group(1), "", ""; continue
        if re.match(r"^(\d\d)KEND", line): jcd = rno = ""; continue
        if not jcd: continue
        if not day:
            m = DAY.search(line)
            if m: day = m.group(1)
        m = RACE.match(line)
        if m and ("H1" in line or "m " in line):
            rno, kind = m.group(1), m.group(2).replace("　", ""); continue
        if not rno or len(line) < 30: continue
        if line[8:12].isdigit() and line[6] in "123456" and line[:2] == "  ":
            chaku = line[2:4].strip(); rest = line[21:].split()
            try:
                motor, boat = rest[0], rest[1]
                if len(rest) >= 5 and rest[2] != "K":
                    tenji, course, st = rest[2], rest[3], rest[4]
                    rt = rest[5] if len(rest) > 5 else ""
                else:
                    tenji = course = st = rt = ""
                w.writerow([d, jcd, rno, day, kind, chaku, line[6], line[8:12], motor, boat, tenji, course, st, rt if re.fullmatch(r"\d\.\d\d\.\d", rt) else ""])
            except Exception:
                if len(bad) < 300: bad.append(line)

if __name__ == "__main__":
    src, out = sys.argv[1], sys.argv[2]
    os.makedirs(out + "/fan", exist_ok=True)
    for p in sorted(glob.glob(src + "/fan/*.lzh")):
        b = extract_bytes(p)
        if b:
            with gzip.open(out + "/fan/" + os.path.basename(p).replace(".lzh", ".bin.gz"), "wb") as f: f.write(b)
    bad, years = [], {}
    files = sorted(glob.glob(src + "/k/*.lzh"))
    for i, p in enumerate(files):
        ymd = os.path.basename(p)[1:7]; d = f"20{ymd[:2]}-{ymd[2:4]}-{ymd[4:]}"
        b = extract_bytes(p)
        if not b: continue
        if d[:4] not in years:
            f = gzip.open(f"{out}/k_{d[:4]}.csv.gz", "wt", encoding="utf-8", newline="")
            wr = csv.writer(f); wr.writerow(["日付","場","R","日目","種別","着","艇","登番","モーター","ボート","展示","進入","ST","レースタイム"])
            years[d[:4]] = (f, wr)
        parse_text(b.decode("cp932", errors="replace"), d, years[d[:4]][1], bad)
        if i % 300 == 0: print(f"{i}/{len(files)}", flush=True)
    for f, wr in years.values(): f.close()
    open(out + "/bad_lines.txt", "w", encoding="utf-8").write("\n".join(bad))
    print("読めなかった行:", len(bad), " ファイル:", len(files))
