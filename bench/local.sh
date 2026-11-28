#!/usr/bin/env bash
# Run isolated, tagged Docker fixtures. Each broker gets a new local volume.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
out=${OUT:-"$root/bench/runs/$(date -u +%Y%m%dT%H%M%SZ)"}
mkdir -p "$out"
suffix=$$; network=wq-net-$suffix; broker=wq-broker-$suffix; volume=wq-data-$suffix
cleanup(){ docker rm -f "$broker" >/dev/null 2>&1 || true; docker volume rm "$volume" >/dev/null 2>&1 || true; }
finish(){ cleanup; docker network rm "$network" >/dev/null 2>&1 || true; }
trap finish EXIT
docker network create --subnet "${BENCH_SUBNET:-10.249.71.0/28}" "$network" >/dev/null
if [[ "$(uname -s)" = Linux ]];then
  { uname -srmo; lscpu; lsblk -o NAME,ROTA,MODEL,SIZE,TYPE,MOUNTPOINTS; findmnt -T /var/lib/docker; } > "$out/linux-host.txt"
fi
git -C "$root" rev-parse HEAD > "$out/source.txt"
docker info --format '{{.OperatingSystem}} {{.Architecture}} {{.NCPU}} {{.MemTotal}} {{.ServerVersion}}' > "$out/host.txt"
runner=debian:bookworm-slim
docker image inspect "$runner" >/dev/null 2>&1 || docker pull "$runner"
for mode in ${MODES:-sqlite segments rabbitmq lavinmq}; do
  flags=(--name "$broker" --network "$network" --network-alias broker --cpus 2 --memory 1g --memory-swap 1g)
  docker volume create "$volume" >/dev/null
  docker run --rm -v "$volume:/probe" -v "$root/target/queue-bench-linux:/usr/local/bin/bench:ro" "$runner" bench -probe-file /probe/wq-sync-probe >"$out/$mode-fsync.csv"
  queue_type=classic
  case "$mode" in
    sqlite|segments|journal)
      extra=(); if [[ $mode = segments ]]; then extra+=(--segments); elif [[ $mode = journal ]]; then extra+=(--journal); fi
      kind=sqs; endpoint=http://broker:9324
      docker run -d "${flags[@]}" -v "$root/target/queue-linux-bench:/usr/local/bin/wq:ro" -v "$volume:/data" -e WEENY_QUEUE_ACCESS_KEY=bench -e WEENY_QUEUE_SECRET_KEY=bench-secret "$runner" wq serve --data-dir /data --listen 0.0.0.0:9324 --public-url "$endpoint" ${extra[@]+"${extra[@]}"} >/dev/null
      ;;
    rabbitmq|quorum)
      if [[ $mode = quorum ]]; then queue_type=quorum; fi
      kind=amqp; endpoint=amqp://bench:bench-secret@broker:5672/
      docker run -d "${flags[@]}" -v "$volume:/var/lib/rabbitmq" -e RABBITMQ_DEFAULT_USER=bench -e RABBITMQ_DEFAULT_PASS=bench-secret rabbitmq:4.4.1 >/dev/null
      ;;
    lavinmq)
      kind=amqp; endpoint=amqp://guest:guest@broker:5672/
      docker run -d "${flags[@]}" -v "$volume:/var/lib/lavinmq" cloudamqp/lavinmq:2.11.2 --default-user-only-loopback=false >/dev/null
      ;;
  esac
  docker inspect "$broker" --format '{{.Image}} {{.HostConfig.Memory}} {{.HostConfig.NanoCpus}}' > "$out/$mode-environment.txt"
  bench(){ docker run --rm --network "$network" --cpus 4 -v "$root/target/queue-bench-linux:/usr/local/bin/bench:ro" -v "$out:/out" "$runner" sh -ec 'bench "$@"; cat /sys/fs/cgroup/cpu.stat' -- -broker "$kind" -queue-type "$queue_type" -endpoint "$endpoint" "$@"; }
  ready=false; for attempt in {1..12};do if bench -rate 2 -seconds 1 -warmup 0 -concurrency 1 -output /tmp/smoke.csv >>"$out/$mode-ready.log" 2>&1;then ready=true;break;fi;sleep 1;done
  if ! $ready;then docker logs --tail 15 "$broker";tail -4 "$out/$mode-ready.log";exit 1;fi
  if [[ ${UPSTREAM_ONLY:-0} = 1 ]];then

    for size in 16 1024; do
      case "$mode" in
        lavinmq) docker run --rm --network "$network" --cpus 4 --entrypoint lavinmqperf cloudamqp/lavinmq:2.11.2 amqp throughput --uri="$endpoint" -x 1 -y 1 -s "$size" -z 120 >"$out/lavinmq-upstream-$size.txt";;
        journal) bench -unlimited -concurrency 1 -size "$size" -seconds 120 >"$out/journal-upstream-$size.txt";;
        *) echo "UPSTREAM_ONLY supports journal and lavinmq"; exit 1;;
      esac
    done
    cleanup
    continue
  fi
  rates=${RATES:-100 1000}
  if [[ $mode = journal || $mode = lavinmq ]];then rates="$rates ${HIGH_RATES:-}"; fi
  for rep in $(seq "${REPS:-5}");do
   for rate in $rates; do
    tag="$mode-$rate-$rep"; echo "$tag"
    bench -batch-size "${BATCH_SIZE:-1}" -rate "$rate" -seconds "${SECONDS_PER_RUN:-10}" -warmup 2 -output "/out/$tag.csv" | tee "$out/$tag.log"
    gzip "$out/$tag.csv"
    docker exec "$broker" cat /sys/fs/cgroup/memory.current >"$out/$tag.memory" || true
    docker exec "$broker" cat /sys/fs/cgroup/memory.stat >"$out/$tag.memory-stat"
    docker exec "$broker" cat /proc/1/smaps_rollup >"$out/$tag.smaps"
   done
  done
  docker exec "$broker" sh -c 'cat /sys/fs/cgroup/cpu.stat; cat /sys/fs/cgroup/memory.peak;cat /sys/fs/cgroup/io.stat' > "$out/$mode-cgroup.txt" || true
  if [[ ${EXTRAS:-1} = 1 ]];then
    mkdir -p "$out/saturation"
    for pressure in 2000 5000 10000;do
      if ! bench -rate "$pressure" -seconds 3 -warmup 1 -output "/out/saturation/$mode-$pressure-1.csv" >"$out/saturation/$mode-$pressure-1.log" 2>&1;then echo "load did not complete" >> "$out/saturation/$mode-$pressure-1.log"; break;fi
      gzip "$out/saturation/$mode-$pressure-1.csv"
    done
    case "$mode" in
      lavinmq) docker run --rm --network "$network" --entrypoint lavinmqperf cloudamqp/lavinmq:2.11.2 amqp throughput --uri="$endpoint" -p -a 1 -c 32 -s 1024 --prefetch=1 -z 10 -l >"$out/lavinmq-native.txt";;
      rabbitmq) docker run --rm --network "$network" pivotalrabbitmq/perf-test:2.26.0 --uri "${endpoint}%2f" --flag persistent --confirm 32 --qos 1 --size 1024 --time 10 >"$out/rabbitmq-native.txt";;
    esac
  fi
  cleanup
done

