import argparse
import csv
import io
import os
import sys
import time
from collections import Counter
from itertools import combinations
from math import comb
from multiprocessing import Pool

import config
import s3io

EXTEND_BYTES = 64 * 1024
_s3 = None


def _client():
    global _s3
    if _s3 is None:
        _s3 = s3io.client()
    return _s3


def read_header(s3) -> list[str]:
    head = s3io.get_range(s3, 0, EXTEND_BYTES - 1)
    first_line = head[: head.index(b"\n")].decode("utf-8")
    return next(csv.reader([first_line]))


def read_split(s3, start: int, end: int, size: int) -> bytes:
    fetch_from = start - 1 if start > 0 else 0
    buf = s3io.get_range(s3, fetch_from, end - 1)
    if start > 0:
        nl = buf.find(b"\n")
        if nl == -1:
            return b""
        buf = buf[nl + 1:]
    pos = end
    while pos < size and buf and not buf.endswith(b"\n"):
        more = s3io.get_range(s3, pos, min(pos + EXTEND_BYTES, size) - 1)
        nl = more.find(b"\n")
        if nl != -1:
            buf += more[: nl + 1]
            break
        buf += more
        pos += len(more)
    return buf


def map_split(task):
    n, start, end, size, i_role, i_skills = task
    t0 = time.perf_counter()
    data = read_split(_client(), start, end, size)
    lines = data.decode("utf-8").splitlines()
    if start == 0:
        lines = lines[1:]
    roles = set(config.ANALYST_ROLES)
    c1, c2, c3 = Counter(), Counter(), Counter()
    ks = Counter()
    rows = analysts = 0
    for row in csv.reader(lines):
        rows += 1
        if row[i_role] not in roles:
            continue
        analysts += 1
        skills = config.parse_skills(row[i_skills])
        ks[len(skills)] += 1
        c1.update(skills)
        c2.update(combinations(skills, 2))
        c3.update(combinations(skills, 3))
    stats = dict(n=n, start=start, end=end, bytes=len(data), rows=rows,
                 analysts=analysts, ks=ks, sec=time.perf_counter() - t0, pid=os.getpid())
    return (c1, c2, c3), stats


def reduce_counts(partials):
    total = [Counter(), Counter(), Counter()]
    for part in partials:
        for level in range(3):
            total[level].update(part[level])
    return total


def make_splits(size: int, chunk: int):
    return [(start, min(start + chunk, size)) for start in range(0, size, chunk)]


def write_counts(counter: Counter, level: int, path: str):
    items = sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow([f"skill_{i}" for i in range(1, level + 1)] + ["count"])
        for key, cnt in items:
            w.writerow(([key] if level == 1 else list(key)) + [cnt])
    return items


GROUPS = ((0, 0), (1, 1), (2, 2), (3, 3), (4, 6), (7, 10), (11, 20), (21, 30))


def growth_table(ks: Counter, path: str) -> list[tuple]:
    rows = []
    for lo, hi in GROUPS:
        sel = {k: n for k, n in ks.items() if lo <= k <= hi}
        rows.append((f"{lo}" if lo == hi else f"{lo}-{hi}", sum(sel.values()),
                     sum(k * n for k, n in sel.items()),
                     sum(comb(k, 2) * n for k, n in sel.items()),
                     sum(comb(k, 3) * n for k, n in sel.items())))
    rows.append(("всего", *[sum(r[i] for r in rows) for i in range(1, 5)]))
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["skills_in_vacancy", "vacancies", "skills", "pairs", "triples"])
        w.writerows(rows)
    return rows


def print_growth(rows, c1, c2, c3, log):
    log("\nРост числа сочетаний: вакансия с k навыками даёт k навыков, C(k,2) пар и C(k,3) троек")
    log(f"  {'k':>6}  {'вакансий':>9}  {'навыков':>9}  {'пар':>10}  {'троек':>11}")
    for g, n, s1, s2, s3 in rows:
        log(f"  {g:>6}  {n:>9,}  {s1:>9,}  {s2:>10,}  {s3:>11,}")
    tot = rows[-1]
    log(f"Вхождений: {tot[2]:,} -> {tot[3]:,} -> {tot[4]:,} "
        f"(x{tot[3] / tot[2]:.1f}, x{tot[4] / tot[3]:.1f})")
    log(f"Уникальных: {len(c1):,} -> {len(c2):,} -> {len(c3):,} "
        f"(x{len(c2) / len(c1):.1f}, x{len(c3) / len(c2):.1f})")


def run(chunk_mb: int, workers: int, out_prefix: str, quiet: bool = False, upload: bool = True):
    t0 = time.perf_counter()
    s3 = _client()
    size = s3io.object_size(s3)
    header = read_header(s3)
    i_role, i_skills = header.index("role"), header.index("key_skills")
    splits = make_splits(size, chunk_mb * 1024 * 1024)
    tasks = [(n, s, e, size, i_role, i_skills) for n, (s, e) in enumerate(splits, 1)]
    log = (lambda *a: None) if quiet else print
    log(f"s3://{config.BUCKET}/{config.KEY}: {size:,} байт, сплитов: {len(splits)} "
        f"по {chunk_mb} МБ, map-воркеров: {workers}")

    partials, rows, analysts, ks = [], 0, 0, Counter()

    def collect(result):
        nonlocal rows, analysts
        part, st = result
        partials.append(part)
        rows += st["rows"]
        analysts += st["analysts"]
        ks.update(st["ks"])
        log(f"  map {st['n']:3d}/{len(tasks)}  байты {st['start']:>11,}-{st['end']:>11,}  "
            f"строк {st['rows']:6d}  аналитиков {st['analysts']:5d}  {st['sec']:5.2f} c  pid {st['pid']}")

    if workers == 1:
        for t in tasks:
            collect(map_split(t))
    else:
        with Pool(workers) as pool:
            for result in pool.imap_unordered(map_split, tasks):
                collect(result)
    t_map = time.perf_counter() - t0

    c1, c2, c3 = reduce_counts(partials)
    t_reduce = time.perf_counter() - t0 - t_map

    tops, paths = [], []
    for level, counter in ((1, c1), (2, c2), (3, c3)):
        paths.append(f"{out_prefix}_{level}.csv")
        tops.append(write_counts(counter, level, paths[-1]))
    growth = growth_table(ks, f"{out_prefix}_growth.csv")
    paths.append(f"{out_prefix}_growth.csv")
    t_write = time.perf_counter() - t0 - t_map - t_reduce
    keys = s3io.upload_results(s3, paths, "mapreduce") if upload else []
    total = time.perf_counter() - t0
    log(f"Строк: {rows:,}, вакансий аналитиков: {analysts:,}")
    log(f"Уникальных: навыков {len(c1):,}, пар {len(c2):,}, троек {len(c3):,}")
    print_growth(growth, c1, c2, c3, log)
    for key in keys:
        log(f"Результат записан: {key}")
    log(f"Время: map {t_map:.2f} c, reduce {t_reduce:.2f} c, запись {t_write:.2f} c, всего {total:.2f} c")
    return dict(rows=rows, analysts=analysts, n1=len(c1), n2=len(c2), n3=len(c3),
                total=total, tops=tops)


def print_tops(tops, k=10):
    names = {1: "навыки", 2: "пары навыков", 3: "тройки навыков"}
    for level, items in enumerate(tops, 1):
        print(f"\nТоп-{k}: {names[level]}")
        for key, cnt in items[:k]:
            label = key if level == 1 else " + ".join(key)
            print(f"  {cnt:7d}  {label}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--chunk-mb", type=int, default=32)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--out", default=os.path.join(config.RESULTS_DIR, "mapreduce"))
    ap.add_argument("--top", type=int, default=10)
    ap.add_argument("--no-upload", action="store_true")
    args = ap.parse_args()
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    sys.stdout.reconfigure(encoding="utf-8")
    res = run(args.chunk_mb, args.workers, args.out, upload=not args.no_upload)
    print_tops(res["tops"], args.top)
