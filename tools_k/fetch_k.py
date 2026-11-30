"""分析用: 全国の競走成績（K ファイル、全場・全レース）とファン手帳（期別成績）を取ってくる。
使い方: python fetch_k.py 2016-04-01 2026-11-29 kcache
- 取ったファイルは kcache/ に置く（GitHub Actions のキャッシュで使い回す。既にあるファイルは取り直さない）。
- 同時3接続・1件ごとに0.3秒待つ。拒否されたら待って再試行。
"""
import os, sys, time, threading, urllib.request, urllib.error
from datetime import date, timedelta
from concurrent.futures import ThreadPoolExecutor

start, end = (date.fromisoformat(s) for s in sys.argv[1:3])
out = sys.argv[3]
os.makedirs(out + "/k", exist_ok=True); os.makedirs(out + "/fan", exist_ok=True)
UA = "Mozilla/5.0 (compatible; data-research)"
lock = threading.Lock(); st = {"ok": 0, "miss": 0, "skip": 0, "fail": []}

def get(url, path):
    if os.path.exists(path) and os.path.getsize(path) > 0:
        with lock: st["skip"] += 1
        return
    for a in range(5):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=60) as r:
                b = r.read()
            if b[:2] == b"<!" or b[:5].lower() == b"<html":
                with lock: st["miss"] += 1
                return
            with open(path, "wb") as f: f.write(b)
            with lock: st["ok"] += 1
            time.sleep(0.3)
            return
        except urllib.error.HTTPError as e:
            if e.code == 404:
                with lock: st["miss"] += 1
                return
            print(f"HTTP {e.code} {url} 待機", flush=True); time.sleep(30 * (a + 1))
        except Exception as e:
            time.sleep(5 * (a + 1))
    with lock: st["fail"].append(url)

jobs = []
d = start
while d <= end:
    jobs.append((f"https://www1.mbrace.or.jp/od2/K/{d:%Y%m}/k{d:%y%m%d}.lzh", f"{out}/k/k{d:%y%m%d}.lzh"))
    d += timedelta(days=1)
for y in (range(start.year - 1, end.year + 1) if os.environ.get('FAN', '1') == '1' else []):
    for m in ("04", "10"):
        jobs.append((f"https://www.boatrace.jp/static_extra/pc_static/download/data/kibetsu/fan{y % 100:02d}{m}.lzh", f"{out}/fan/fan{y % 100:02d}{m}.lzh"))
with ThreadPoolExecutor(int(os.environ.get('CONN', '3'))) as ex:
    for i, _ in enumerate(ex.map(lambda j: get(*j), jobs)):
        if i % 200 == 0:
            print(f"{i}/{len(jobs)} {st['ok']} 取得 {st['skip']} 既存 {st['miss']} なし {len(st['fail'])} 失敗", flush=True)
print(f"完了: {st['ok']} 取得 {st['skip']} 既存 {st['miss']} なし {len(st['fail'])} 失敗", flush=True)
with open(out + "/fail.txt", "w") as f: f.write("\n".join(st["fail"]))
