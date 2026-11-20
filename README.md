# ДЗ 5. Управление ресурсами в Kubernetes

Отчёт: **[REPORT.pdf](REPORT.pdf)** (исходник — [report/report.tex](report/report.tex), сборка: `cd report && xelatex report.tex` дважды).

Программа расчёта пар навыков из ДЗ 3 ([MapReducehw](https://github.com/ruslanchainik/MapReducehw)) в кластере kind:

| Шаг | Манифесты | Результат |
|---|---|---|
| Job с заявками и пределами | `k8s/10-job-oom.yaml`, `11-job-measure.yaml`, `12-job-tuned.yaml` | 256Mi → **OOMKilled** (137); пик 1000 MiB (`memory.peak`); предел **1200Mi** → Completed |
| S3 из ДЗ 2 в кластере | `k8s/20-s3-rustfs.yaml`, `21-s3-upload-job.yaml` | RustFS: Deployment + PVC 10Gi + Service `s3`, CSV + 10 000 JSON |
| Параллельный расчёт | `k8s/30-map-indexed-job.yaml`, `31-reduce-job.yaml` | Indexed Job 8 частей × 4 параллельно; **топ-10 пар = ДЗ 3** ([results/](results)) |
| Нехватка CPU | `k8s/40-cpu-wait-job.yaml` | третий под Pending: `Insufficient cpu` |
| Приоритеты | `k8s/50-priorityclasses.yaml`, `51-…`, `52-…` | `batch-high` вытесняет `batch-low`: **Preempted** |
| Квота | `k8s/60-quota.yaml`, `61-quota-job.yaml` | `exceeded quota`: 3 пода из 8 одновременно |

Журналы подов, `describe` и события — в [logs/](logs), выводы команд — в [outputs/](outputs), снимки — в [screenshots/](screenshots).

## Воспроизведение (WSL2 + Docker)

```bash
kind create cluster --config k8s/kind-cluster.yaml      # data/ с CSV и hh/ монтируется в узел
docker build -t hh-skills:1.0 . && kind load docker-image hh-skills:1.0 --name hh
# шаг 1: внешний S3 как в ДЗ 2
docker run -d --name s3-hw2 --network kind -e RUSTFS_ACCESS_KEY=rustfsadmin -e RUSTFS_SECRET_KEY=rustfsadmin \
  -e RUSTFS_ADDRESS=:9000 -e RUSTFS_VOLUMES=/data -v s3-hw2-data:/data rustfs/rustfs:1.0.4 rustfs /data
kubectl apply -f k8s/00-namespace.yaml -f k8s/10-job-oom.yaml    # затем 11-, 12-
kubectl apply -f k8s/20-s3-rustfs.yaml -f k8s/21-s3-upload-job.yaml
kubectl apply -f k8s/30-map-indexed-job.yaml   # после завершения: k8s/31-reduce-job.yaml
kubectl apply -f k8s/40-cpu-wait-job.yaml
kubectl apply -f k8s/50-priorityclasses.yaml -f k8s/51-low-priority-job.yaml   # затем 52-
kubectl apply -f k8s/60-quota.yaml -f k8s/61-quota-job.yaml
```
