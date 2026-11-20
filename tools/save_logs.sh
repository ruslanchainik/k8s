#!/bin/bash
export PATH=~/bin:$PATH; cd /mnt/c/lab5k8s
for ns in "$@"; do
  mkdir -p logs/$ns
  for p in $(kubectl get pods -n $ns -o name); do
    n=${p#pod/}; kubectl logs -n $ns $n > logs/$ns/$n.log 2>&1
  done
  kubectl get jobs,pods -n $ns -o wide > logs/$ns/_get_$(date +%H%M%S).txt 2>&1
  kubectl describe jobs -n $ns > logs/$ns/_describe_jobs_$(date +%H%M%S).txt 2>&1
  kubectl get events -n $ns --sort-by=.lastTimestamp > logs/$ns/_events_$(date +%H%M%S).txt 2>&1
  echo "$ns: $(ls logs/$ns | wc -l) файлов"
done
