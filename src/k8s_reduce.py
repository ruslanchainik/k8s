import csv
import gzip
import os
import pickle
import sys
import time
from collections import Counter

import config
import mapreduce
import s3io

NAMES = {1: "навыки", 2: "пары", 3: "тройки"}


def hw3_top(level, n):
    with open(f"/app/hw3_results/top100_{level}.csv", encoding="utf-8", newline="") as f:
        rows = list(csv.reader(f))[1:n + 1]
    return [(tuple(r[:-1]) if level > 1 else r[0], int(r[-1])) for r in rows]


def main():
    parts = int(os.getenv("PARTS", "8"))
    prefix = os.getenv("PARTIALS_PREFIX", "k8s/partials")
    out_prefix = os.getenv("RESULTS_PREFIX", "results/k8s")
    t0 = time.time()
    s3 = s3io.client()
    total = [Counter(), Counter(), Counter()]
    rows = analysts = 0
    for i in range(parts):
        key = f"{prefix}/part-{i:02d}.pkl.gz"
        d = pickle.loads(gzip.decompress(s3.get_object(Bucket=config.BUCKET, Key=key)["Body"].read()))
        for level in range(3):
            total[level].update(d["counts"][level])
        rows += d["rows"]
        analysts += d["analysts"]
        print(f"прочитана часть {i + 1}/{parts}: s3://{config.BUCKET}/{key}", flush=True)
    c1, c2, c3 = total
    print(f"\nСтрок: {rows:,}, вакансий аналитиков: {analysts:,}")
    print(f"Уникальных: навыков {len(c1):,}, пар {len(c2):,}, троек {len(c3):,}, "
          f"вхождений пар {sum(c2.values()):,}")

    tops = {}
    os.makedirs("/tmp/out", exist_ok=True)
    for level, counter in ((1, c1), (2, c2), (3, c3)):
        path = f"/tmp/out/k8s_{level}.csv"
        tops[level] = mapreduce.write_counts(counter, level, path)
        s3.upload_file(path, config.BUCKET, f"{out_prefix}/k8s_{level}.csv")
        print(f"Результат записан: s3://{config.BUCKET}/{out_prefix}/k8s_{level}.csv")

    print("\nТоп-10 пар навыков (Kubernetes)          | ДЗ 3")
    hw3 = hw3_top(2, 10)
    for (k, cnt), (hk, hcnt) in zip(tops[2][:10], hw3):
        mark = "=" if (k, cnt) == (hk, hcnt) else "≠"
        print(f"  {cnt:6d}  {' + '.join(k):<45s} {mark} {hcnt:6d}  {' + '.join(hk)}")
    ok10 = [(k, c) for k, c in tops[2][:10]] == hw3
    print(f"\nТОП-10 ПАР СОВПАДАЕТ С ДЗ 3: {'ДА' if ok10 else 'НЕТ'}")
    for level in (1, 2, 3):
        ok = [(k, c) for k, c in tops[level][:100]] == hw3_top(level, 100)
        print(f"  топ-100 {NAMES[level]:7s}: {'совпадает' if ok else 'РАСХОЖДЕНИЕ'}")
    print(f"Время reduce: {time.time() - t0:.1f} c")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
