"""K ファイル（競走成績）から、全場・全レースの払戻金・人気・天候・決まり手を1行=1レースのCSVにする（分析用）。
使い方: python parse_pay.py <K の lzh か txt を置いたフォルダ> <出力 csv.gz>
"""
import os, sys, re, gzip, csv, glob, subprocess, tempfile

COLS = ["日付","場","R","日目","種別","距離","天候","風向","風速","波高","決まり手",
        "単勝艇","単勝","複勝1艇","複勝1","複勝2艇","複勝2",
        "2連単目","2連単","2連単人気","2連複目","2連複","2連複人気",
        "拡1目","拡1","拡1人気","拡2目","拡2","拡2人気","拡3目","拡3","拡3人気",
        "3連単目","3連単","3連単人気","3連複目","3連複","3連複人気"]

def extract_text(p):
    if p.endswith(".txt"):
        b = open(p, "rb").read()
    else:
        with tempfile.TemporaryDirectory() as t:
            subprocess.run(["lha", "-xqw=" + t, p], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            b = b"".join(open(q, "rb").read() for q in sorted(glob.glob(t + "/**/*", recursive=True)) if os.path.isfile(q))
    try:
        return b.decode("utf-8")
    except UnicodeDecodeError:
        return b.decode("cp932", errors="replace")

HEAD = re.compile(r"^\s{1,4}(\d{1,2})R\s+(\S+)\s+.*?H(\d+)m\s+(\S+)\s+風\s+(\S+)\s+(\d+)m\s+波\s+(\d+)cm")
DAY = re.compile(r"第\s*(\d+)日")
PAY = re.compile(r"^\s+(単勝|複勝|２連単|２連複|拡連複|３連単|３連複)?\s+(.*)$")
KIM = ("逃げ","差し","まくり差し","まくり","抜き","恵まれ")

def parse(txt, d, w):
    jcd = day = ""; cur = None; last = None
    def flush():
        if cur: w.writerow([cur.get(c, "") for c in COLS])
    for line in txt.splitlines():
        line = line.replace("　", " ")
        m = re.match(r"^(\d\d)KBGN", line)
        if m:
            flush(); cur = None; jcd, day = m.group(1), ""; continue
        if re.match(r"^\d\dKEND", line):
            flush(); cur = None; jcd = ""; continue
        if not jcd: continue
        if not day:
            m = DAY.search(line)
            if m: day = m.group(1)
        m = HEAD.match(line)
        if m:
            flush()
            cur = {"日付": d, "場": jcd, "R": m.group(1), "日目": day, "種別": m.group(2), "距離": m.group(3),
                   "天候": m.group(4), "風向": m.group(5), "風速": m.group(6), "波高": m.group(7)}
            last = None; continue
        if cur is None: continue
        if "ﾚｰｽﾀｲﾑ" in line:
            tail = line.split("ﾚｰｽﾀｲﾑ")[-1].strip()
            cur["決まり手"] = tail; continue
        if line[:2] == "  " and len(line) > 12 and line[6:7] in "123456" and line[8:12].isdigit():
            continue
        m = PAY.match(line)
        if not m or not line.startswith("        "): continue
        kind, rest = m.group(1), m.group(2).split()
        if kind: last = kind
        elif last != "拡連複": continue
        k = last
        if k == "単勝" and len(rest) >= 2: cur["単勝艇"], cur["単勝"] = rest[0], rest[1]
        elif k == "複勝":
            if len(rest) >= 2: cur["複勝1艇"], cur["複勝1"] = rest[0], rest[1]
            if len(rest) >= 4: cur["複勝2艇"], cur["複勝2"] = rest[2], rest[3]
        elif k in ("２連単","２連複","３連単","３連複") and len(rest) >= 2:
            key = {"２連単":"2連単","２連複":"2連複","３連単":"3連単","３連複":"3連複"}[k]
            if key + "目" not in cur:
                cur[key + "目"], cur[key] = rest[0], rest[1]
                cur[key + "人気"] = rest[3] if len(rest) >= 4 and rest[2] == "人気" else ""
        elif k == "拡連複" and len(rest) >= 2:
            for i in (1, 2, 3):
                if f"拡{i}目" not in cur:
                    cur[f"拡{i}目"], cur[f"拡{i}"] = rest[0], rest[1]
                    cur[f"拡{i}人気"] = rest[3] if len(rest) >= 4 and rest[2] == "人気" else ""
                    break
    flush()

if __name__ == "__main__":
    src, out = sys.argv[1], sys.argv[2]
    files = sorted(glob.glob(src + "/**/k*.lzh", recursive=True) + glob.glob(src + "/**/k*.txt", recursive=True))
    with gzip.open(out, "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f); w.writerow(COLS)
        for i, p in enumerate(files):
            ymd = re.search(r"k(\d{6})", os.path.basename(p)).group(1)
            parse(extract_text(p), f"20{ymd[:2]}-{ymd[2:4]}-{ymd[4:]}", w)
            if i % 300 == 0: print(f"{i}/{len(files)}", flush=True)
    print("ファイル:", len(files))
