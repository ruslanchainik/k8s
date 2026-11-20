import gzip
import os
import pickle
import sys
import time
from collections import Counter

import config
import mapreduce
import s3io


def main():
    idx = int(os.environ["JOB_COMPLETION_INDEX"])
    parts = int(os.getenv("PARTS", "8"))
    chunk = int(os.getenv("CHUNK_MB", "16")) * 1024 * 1024
    prefix = os.getenv("PARTIALS_PREFIX", "k8s/partials")
    t0 = time.time()
    s3 = s3io.client()
    size = s3io.object_size(s3)
    header = mapreduce.read_header(s3)
    i_role, i_skills = header.index("role"), header.index("key_skills")
    lo, hi = size * idx // parts, size * (idx + 1) // parts
    print(f"часть {idx + 1}/{parts}: s3://{config.BUCKET}/{config.KEY} байты {lo:,}-{hi:,} "
          f"({(hi - lo) / 2**20:.0f} МБ), под {os.getenv('HOSTNAME')}", flush=True)

    total = [Counter(), Counter(), Counter()]
    rows = analysts = 0
    for n, start in enumerate(range(lo, hi, chunk), 1):
        end = min(start + chunk, hi)
        part, st = mapreduce.map_split((n, start, end, size, i_role, i_skills))
        for level in range(3):
            total[level].update(part[level])
        rows += st["rows"]
        analysts += st["analysts"]
        print(f"  сплит {n}: байты {start:,}-{end:,}, строк {st['rows']}, аналитиков {st['analysts']}, "
              f"{st['sec']:.2f} c", flush=True)

    key = f"{prefix}/part-{idx:02d}.pkl.gz"
    body = gzip.compress(pickle.dumps(dict(counts=total, rows=rows, analysts=analysts)), compresslevel=1)
    s3.put_object(Bucket=config.BUCKET, Key=key, Body=body)
    print(f"часть {idx + 1}/{parts} готова: строк {rows:,}, аналитиков {analysts:,}, пар {len(total[1]):,}; "
          f"записано s3://{config.BUCKET}/{key} ({len(body) / 2**20:.1f} МБ), {time.time() - t0:.1f} c", flush=True)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    main()
