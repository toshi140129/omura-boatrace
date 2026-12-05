"""分析用: 気象庁の潮位表（推算値）を、ボートレース場の近くの地点について取ってくる。
使い方: python fetch_tide.py data_tide
地点記号は気象庁の地点一覧ページから地点名で探す（一覧も保存する）。
"""
import os, sys, re, time, gzip, urllib.request
out = sys.argv[1]; os.makedirs(out, exist_ok=True)
UA = "Mozilla/5.0 (compatible; data-research)"
def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read()
WANT = ["東京", "芝浦", "千葉", "舞阪", "名古屋", "鬼崎", "鳥羽", "大阪", "神戸", "小松島", "高松", "宇野", "広島", "呉",
        "徳山", "下関", "弟子待", "長府", "門司", "青浜", "博多", "長崎", "佐世保", "三国", "唐津", "仮屋", "松山", "多度津", "与島"]
codes = {}
for u in ("https://www.data.jma.go.jp/kaiyou/db/tide/suisan/station.php", "https://www.data.jma.go.jp/kaiyou/db/tide/suisan/station2026.php"):
    try:
        html = get(u).decode("utf-8", errors="replace")
        open(f"{out}/station_{os.path.basename(u)}.html", "w", encoding="utf-8").write(html)
        cells = re.findall(r"<td[^>]*>\s*(.*?)\s*</td>", html, re.S)
        cells = [re.sub(r"<[^>]+>", "", c).strip() for c in cells]
        for i in range(len(cells) - 1):
            if re.fullmatch(r"[A-Z0-9]{2}", cells[i]) and cells[i + 1] in WANT:
                codes.setdefault(cells[i + 1], cells[i])
        print(u, "地点", len(codes), flush=True)
    except Exception as e:
        print("一覧取得失敗", u, e, flush=True)
# 一覧から取れなかったときの予備（気象庁の地点記号）
for name, c in {"東京": "TK", "名古屋": "NG", "鳥羽": "TB", "舞阪": "MI", "小松島": "KM", "高松": "TA", "宇野": "UN", "広島": "Q8",
                "徳山": "TY", "博多": "QF", "長崎": "NS", "大阪": "OS", "神戸": "KB", "門司": "MO", "下関": "SM"}.items():
    codes.setdefault(name, c)
open(f"{out}/stations.txt", "w", encoding="utf-8").write("\n".join(f"{k},{v}" for k, v in codes.items()))
print(codes, flush=True)
ok = miss = 0
for name, c in codes.items():
    for y in range(2016, 2027):
        try:
            b = get(f"https://www.data.jma.go.jp/kaiyou/data/db/tide/suisan/txt/{y}/{c}.txt")
            if len(b) < 1000 or b[:1] == b"<": raise ValueError("短い")
            with gzip.open(f"{out}/{c}_{y}.txt.gz", "wb") as f: f.write(b)
            ok += 1
        except Exception as e:
            miss += 1; print("なし", name, c, y, e, flush=True)
        time.sleep(0.5)
print("潮位: 取得", ok, "なし", miss)
