#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
out=${OUT:-"$root/bench/runs/qualification"};mkdir -p "$out"
name=wq-qual-$$; volume="$name-data"; network="$name-net"
clean(){ docker rm -f "$name" >/dev/null 2>&1 || true; docker volume rm "$volume" >/dev/null 2>&1 || true; }
trap 'clean; docker network rm "$network" >/dev/null 2>&1 || true' EXIT
docker network create --subnet "${BENCH_SUBNET:-10.249.72.0/28}" "$network" >/dev/null
py=${PYTHON:-python3}
arch=$(docker info --format '{{.Architecture}}');case "$arch" in aarch64) arch=arm64;;x86_64) arch=amd64;;esac
image=debian:bookworm-slim
bin="$root/target/queue-linux-bench"
if [[ "${VM:-1}" = 1 ]]; then
 docker build -t wq-qualification-vm tests/vm
 docker run -d --name "$name" -e "VM_ENGINE=${VM_ENGINE:-sqlite}" -p 127.0.0.1:19325:9324 -v "$bin:/candidate:ro" wq-qualification-vm >/dev/null
 "$py" tests/crash.py --port 19325 --vm "$name" --report "$out/hard-vm.json" || { docker exec "$name" tail -40 /fixture/serial.log || true;exit 1; }
 clean
fi
(cd bench && CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go build -o ../target/backlog ./cmd/backlog)
for mode in ${MODES:-sqlite segments};do
 extra=();if [[ $mode = segments ]];then extra+=(--segments);elif [[ $mode = journal ]];then extra+=(--journal);fi
 if [[ "${FULL_DISK:-1}" = 1 ]];then
 docker run -d --name "$name" -p 127.0.0.1:19326:9324 --tmpfs /data:size=8m -v "$bin:/wq:ro" -e WEENY_QUEUE_ACCESS_KEY=bench -e WEENY_QUEUE_SECRET_KEY=bench-secret "$image" sh -c 'dd if=/dev/zero of=/data/test-reserve bs=1M count=2 && exec /wq serve --listen 0.0.0.0:9324 --public-url http://127.0.0.1:19326 --data-dir /data "$@"' -- ${extra[@]+"${extra[@]}"} >/dev/null
 sleep 1
 "$py" tests/diskfull.py "$name" 19326 | tee "$out/$mode-disk-full.json"
 clean
 fi
 if [[ "${BACKLOG:-1}" = 1 ]];then
 docker volume create "$volume" >/dev/null
 docker run -d --name "$name" --network "$network" --network-alias broker --cpus 2 --memory 1g --memory-swap 1g -v "$volume:/data" -v "$bin:/wq:ro" -e WEENY_QUEUE_ACCESS_KEY=bench -e WEENY_QUEUE_SECRET_KEY=bench-secret "$image" /wq serve --listen 0.0.0.0:9324 --public-url http://broker:9324 --data-dir /data ${extra[@]+"${extra[@]}"} >/dev/null
 (while docker inspect "$name" >/dev/null 2>&1; do
   printf '%s ' "$(date +%s)";docker exec "$name" sh -c 'du -sk /data | cut -f1 | tr "\n" " ";cat /sys/fs/cgroup/memory.current';sleep 3
 done) >"$out/$mode-resources.txt" 2>/dev/null &
 probe=$!
 docker run --rm --network "$network" -v "$root/target/backlog:/backlog:ro" -v "$out:/out" "$image" /backlog -messages "${MESSAGES:-1000000}" -output "/out/$mode-backlog.json"
 clean;wait "$probe" || true
 fi
done

