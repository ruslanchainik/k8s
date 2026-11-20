import os
import subprocess
import sys
import time


def cgroup_mib(name):
    try:
        with open(f"/sys/fs/cgroup/{name}") as f:
            raw = f.read().strip()
        return "max" if raw == "max" else f"{int(raw) / 2**20:.0f} MiB"
    except OSError:
        return "n/a"


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    script, *args = sys.argv[1:]
    print(f"[entrypoint] pod={os.getenv('HOSTNAME')} скрипт={script} аргументы={args} "
          f"предел памяти (memory.max)={cgroup_mib('memory.max')}", flush=True)
    t0 = time.time()
    rc = subprocess.call([sys.executable, os.path.join("/app", script), *args])
    print(f"[entrypoint] код завершения {rc}, время {time.time() - t0:.1f} c, "
          f"ПИК ПАМЯТИ КОНТЕЙНЕРА (memory.peak) = {cgroup_mib('memory.peak')}", flush=True)
    sys.exit(rc)
