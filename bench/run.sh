#!/usr/bin/env bash
# ducktails against Loki's querier, over the same corpus.
#
#   bench/run.sh generate [SIZE]   write the corpus (needs a Loki checkout)
#   bench/run.sh compact           make the corpus readable by a deployment
#   bench/run.sh export            write the corpus as Parquet (needs the index)
#   bench/run.sh up                start the read paths
#   bench/run.sh compare           phase 1: do the two agree? (needs querytee)
#   bench/run.sh diff [SHAPE]      the same question without querytee
#   bench/run.sh calibrate         how many lines each shape reads
#   bench/run.sh measure [SHAPE]   phase 2: throughput, CPU and memory
#   bench/run.sh down
#
# Phase 1 goes through querytee, which fans each query to both paths and
# compares the answers. Phase 2 does not: querytee waits for every backend, so
# under load the two engines share queueing and neither saturates alone. Each
# engine is measured on its own, one after the other.
set -euo pipefail

cd "$(dirname "$0")"

LOKI_REPO="${LOKI_REPO:-$HOME/src/loki}"
SIZE="${SIZE:-2147483648}"        # 2 GiB, which fits in RAM: this is the CPU comparison
# `fake`, not a name of our choosing: with `auth_enabled: false` dskit injects
# that tenant whatever the X-Scope-OrgID header says, so a corpus written under
# any other name is invisible to both engines — they ask for `fake` and find
# nothing.
TENANT="${TENANT:-fake}"
FRONTEND_A="${FRONTEND_A:-http://localhost:3101}"
FRONTEND_B="${FRONTEND_B:-http://localhost:3102}"
# Path C has no frontend: ducktails answers the HTTP API itself.
PARQUET_C="${PARQUET_C:-http://localhost:3103}"
QUERYTEE="${QUERYTEE:-http://localhost:8080}"

SHAPES=(selector line_filter logfmt_filter count_over_time sum_by)

# The corpus is a fixed window: `pkg/logql/bench` writes 24 hours from
# 2024-01-01, ten times denser at 10:00 and 15:00. Querying `now` would compare
# two engines returning nothing.
START="${START:-1704067200}"   # 2024-01-01T00:00:00Z
END="${END:-1704153600}"       # 2024-01-02T00:00:00Z
# A narrower window for the comparison: both sides must return *everything* for
# a set comparison to mean anything, and the whole day exceeds any sane limit.
DIFF_START="${DIFF_START:-1704103200}"
DIFF_END="${DIFF_END:-1704103800}"
SELECTOR="${SELECTOR:-{env=\"prod\"\}}" 

generate() {
  [ -d "$LOKI_REPO" ] || { echo "no Loki checkout at $LOKI_REPO; set LOKI_REPO" >&2; exit 1; }
  echo "generating ${1:-$SIZE} bytes into $PWD/data (tenant $TENANT)"
  # Loki's own generator writes real chunks *and* a real TSDB index straight into
  # a filesystem store. Nothing is ingested, so there is no flush to wait for and
  # no 15 minute head rotation before the index gateway can see it.
  ( cd "$LOKI_REPO" && go run ./pkg/logql/bench/cmd/generate \
      -size "${1:-$SIZE}" -dir "$OLDPWD/data" -tenant "$TENANT" )
  du -sh data/storage
}

# The measured services only. `querytee` is started by `compare`, because it is
# published for amd64 alone and a failed pull would otherwise take the whole
# stack down with it.
#
# Path A (Loki), and path C (ducktails over Parquet, alone). Path B, ducktails
# over Loki's chunks behind its own frontend, is the earlier comparison and only
# starts with WITH_CHUNKS=1.
MEASURED=(index-gateway scheduler-a frontend-a querier-a ducktails-parquet)
if [ -n "${WITH_CHUNKS:-}" ]; then
  MEASURED+=(scheduler-b frontend-b ducktails)
fi

# The generator writes its index in the *multitenant* layout — one file per
# table, holding every tenant's series — which is what an ingester produces and
# what a compactor then splits into `<table>/<tenant>/`. A read path looks in the
# per-tenant place, so a freshly generated corpus is invisible to Loki's querier
# and to ducktails alike until a compactor has run over it once.
#
# One pass is enough: the second reports "listed files count=0".
compact() {
  # No network: a compactor over a filesystem store talks to nothing, and
  # requiring the compose network would mean the stack had to be up first.
  docker run --rm -d --name bench-compactor --user 0 --security-opt label=disable \
    -v "$PWD/loki.yaml:/etc/loki/loki.yaml:ro" \
    -v "$PWD/data/storage:/store" \
    --tmpfs /loki:mode=1777 \
    grafana/loki:3.5.8 \
    -config.file=/etc/loki/loki.yaml -target=compactor -compactor.compaction-interval=10s >/dev/null
  echo "compacting (the index moves to index_<table>/$TENANT/…)"
  timeout 180 bash -c "until find data/storage/index -path '*/$TENANT/*' -name '*compactor*' | grep -q .; do sleep 5; done" \
    || { echo "  nothing compacted; see: docker logs bench-compactor" >&2; }
  docker rm -f bench-compactor >/dev/null 2>&1 || true
  find data/storage/index -type f | sed 's/^/  /'
}

# The corpus as one Parquet file, for path C.
#
# Read through the index and the chunks exactly as path B does, so the two
# formats hold the same lines: the point is to change the format and nothing
# else. Stream labels become columns, and so does each structured metadata key,
# because a chunk stores those per entry and the Parquet catalog treats every
# column but `timestamp` and `line` as a label.
#
# The sort order is the layout. `timestamp` alone lets a time window skip row
# groups; putting a label first (`SORT_BY=env,timestamp`) lets a selector skip
# them too, at the price of the window no longer being contiguous.
export_parquet() {
  local binary="${DUCKTAILS:-../target/release/ducktails}"
  if [ ! -x "$binary" ]; then
    echo "no ducktails binary at $binary; run \`cargo build --release\` or set DUCKTAILS" >&2
    exit 1
  fi
  require_corpus
  plan_cpus
  docker compose up -d index-gateway
  timeout 60 bash -c 'until (echo > /dev/tcp/127.0.0.1/9195) 2>/dev/null; do sleep 1; done'

  local out="data/${PARQUET_DIR:-parquet}/logs.parquet"
  mkdir -p "$(dirname "$out")"
  rm -f "$out"
  "$binary" export \
    "loki://127.0.0.1:9195?chunks=file://$PWD/data/storage&tenant=$TENANT&labels_since=1095d" \
    "$out" \
    --from "${EXPORT_FROM:-2024-01-01T00:00:00Z}" --to "${EXPORT_TO:-2024-01-02T00:00:00Z}" \
    ${METADATA:+--metadata "$METADATA"} \
    --sort-by "${SORT_BY:-timestamp}" \
    --row-group-rows "${ROW_GROUP_ROWS:-131072}"
  du -sh "data/${PARQUET_DIR:-parquet}"
}

# Who gets which cores.
#
# Pinning the two queriers is the point — neither engine should win by spawning
# more threads than the other, and both runtimes size themselves from the
# affinity mask, so `cpuset` sets DataFusion's `target_partitions` and Go's
# `GOMAXPROCS` alike. But pinning only those two leaves the load generator and
# the frontends free to run on the cores of the engine they are measuring, which
# is a quick way to measure the wrong thing: a frontend decodes and re-encodes
# every response, and k6's appetite grows with the request rate.
#
# So four disjoint sets, sized from the machine: half the cores to each querier,
# one to the shared services, one to k6. Override any of them; the ranges are
# checked against what exists, because Docker's own message for a core that is
# not there does not say which container asked for it.
plan_cpus() {
  local total
  total=$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 0)
  if [ "${total:-0}" -lt 4 ]; then
    echo "this needs four cores to divide; found ${total:-none}" >&2
    exit 1
  fi

  # Two reserved, the rest split evenly. An odd core goes to neither engine,
  # since a querier with one more than the other is the asymmetry this exists to
  # prevent.
  local each=$(( (total - 2) / 2 ))
  : "${CPUSET_A:=0-$((each - 1))}"
  : "${CPUSET_B:=$each-$((2 * each - 1))}"
  : "${CPUSET_SHARED:=$((2 * each))}"
  : "${CPUSET_LOAD:=$((2 * each + 1))}"
  export CPUSET_A CPUSET_B CPUSET_SHARED CPUSET_LOAD

  local set highest
  for set in "$CPUSET_A" "$CPUSET_B" "$CPUSET_SHARED" "$CPUSET_LOAD"; do
    highest=${set##*-}
    if [ "$highest" -ge "$total" ]; then
      echo "cpuset $set asks for core $highest, and this machine has $total" >&2
      exit 1
    fi
  done

  echo "cores: querier-a=$CPUSET_A ducktails=$CPUSET_B" \
       "shared=$CPUSET_SHARED k6=$CPUSET_LOAD (of $total)"
}

# Nothing below means anything without data, and the ways of having none are
# quiet: `docker compose` creates an absent bind-mount directory rather than
# complaining, and an uncompacted index makes both engines answer `success` with
# zero rows. A run that measures an empty corpus still prints a plausible row,
# which is worse than an error.
require_corpus() {
  if [ -z "$(find data/storage -type f -name '*.tsdb.gz' 2>/dev/null | head -1)" ]; then
    echo "no corpus in $PWD/data/storage — run \`./run.sh generate\`" >&2
    exit 1
  fi
  if [ -z "$(find data/storage/index -path "*/$TENANT/*" -name '*compactor*' 2>/dev/null | head -1)" ]; then
    echo "the index is not compacted, so both engines will answer with no rows" >&2
    echo "  run \`./run.sh compact\`" >&2
    exit 1
  fi
}

# Path C reads a directory of Parquet files and nothing else, so an empty one
# answers `success` with no rows, like every other way of having no data.
require_parquet() {
  if [ -z "$(find "data/${PARQUET_DIR:-parquet}" -name '*.parquet' 2>/dev/null | head -1)" ]; then
    echo "no Parquet in $PWD/data/parquet — run \`./run.sh export\`" >&2
    exit 1
  fi
}

up() {
  require_corpus
  require_parquet
  plan_cpus
  docker compose up -d --build "${MEASURED[@]}"
  echo "waiting for the read paths"
  local targets=("$FRONTEND_A" "$PARQUET_C")
  [ -n "${WITH_CHUNKS:-}" ] && targets+=("$FRONTEND_B")
  for target in "${targets[@]}"; do
    timeout 120 bash -c "until curl -sf $target/ready >/dev/null; do sleep 2; done"
  done
  echo "ready: A=$FRONTEND_A (loki) C=$PARQUET_C (ducktails on parquet)"
}

down() { docker compose down -v; }

# The same shapes the load script runs, so the comparison and the measurement
# ask the same questions.
query_for() {
  case "$1" in
    selector)        echo "$SELECTOR" ;;
    line_filter)     echo "$SELECTOR |= \"error\"" ;;
    logfmt_filter)   echo "$SELECTOR | logfmt | level=\"error\"" ;;
    count_over_time) echo "count_over_time($SELECTOR[5m])" ;;
    sum_by)          echo "sum by (env) (count_over_time($SELECTOR | logfmt [5m]))" ;;
    *) echo "unknown shape $1" >&2; exit 1 ;;
  esac
}

ask() {   # ask <base-url> <shape>
  curl -sf -G "$1/loki/api/v1/query_range" \
    --data-urlencode "query=$(query_for "$2")" \
    --data-urlencode "start=${START}000000000" --data-urlencode "end=${END}000000000" \
    --data-urlencode "limit=${LIMIT:-1000}" --data-urlencode "step=60"
}

# How many lines a shape reads, from Loki's own statistics — both engines read
# the same chunks for the same query, so the volume is a property of the data.
# ducktails reports zeros until it collects statistics of its own, so this comes
# from path A and is given to both runs.
calibrate() {
  : > lines.env
  for shape in "${SHAPES[@]}"; do
    local lines
    lines=$(ask "$FRONTEND_A" "$shape" \
      | python3 -c 'import json,sys; print(int(json.load(sys.stdin)["data"]["stats"]["summary"]["totalLinesProcessed"]))' \
      2>/dev/null || echo 0)
    echo "$shape=$lines" >> lines.env
    printf "  %-16s %12s lines\n" "$shape" "$lines"
  done
  echo "written to bench/lines.env"
}

lines_for() { grep "^$1=" lines.env 2>/dev/null | cut -d= -f2 || echo 0; }

compare() {
  echo "== phase 1: do the two paths agree?"
  if ! docker compose up -d querytee 2>&1 | tail -1; then
    echo "  querytee did not start — it is published for amd64 only." >&2
    echo "  Run the comparison on the benchmark box." >&2
    exit 1
  fi
  timeout 60 bash -c "until curl -sf $QUERYTEE/ready >/dev/null 2>&1 || curl -sf ${QUERYTEE%:*}:9900/metrics >/dev/null 2>&1; do sleep 2; done" || true
  for shape in "${SHAPES[@]}"; do
    ask "$QUERYTEE" "$shape" > /dev/null || { echo "  $shape: FAILED"; continue; }
    printf "  %-16s asked\n" "$shape"
  done
  echo
  echo "querytee's verdict:"
  curl -sf "${QUERYTEE%:*}:9900/metrics" \
    | grep -E "^cortex_querytee_responses_compared_total" \
    | sed 's/^/  /'
  echo
  echo "a 'success' count equal to the number of queries means the answers match;"
  echo "anything under 'fail' is a difference to explain before trusting a timing."
}

# Cumulative CPU and *anonymous* memory for a container, from the Docker API
# rather than `docker stats`: the API's CPU counter is cumulative, which is what
# "CPU for this run" needs, and it works for a distroless image with no shell in
# it.
#
# `memory_stats.usage` is the wrong number and it is the obvious one: on cgroup
# v2 it is anonymous memory *plus the page cache charged to the cgroup*. Two
# engines reading the same corpus then report almost the same memory, because
# most of it is the same cached chunks. A container that writes 200MB and does
# nothing else reports `usage` 216MB, `stats.anon` 0.05MB.
#
# `max_usage` is absent on cgroup v2 and `stats.peak` is not surfaced here, so
# there is no peak to read: `measure` samples instead.
usage() {  # usage <container> -> "<cpu nanoseconds> <anonymous bytes>"
  curl -s --unix-socket "${DOCKER_SOCK:-/var/run/docker.sock}" \
    "http://localhost/containers/$1/stats?stream=false" \
  | python3 -c '
import json, sys
s = json.load(sys.stdin)
cpu = s["cpu_stats"]["cpu_usage"]["total_usage"]          # nanoseconds, cumulative
stats = s["memory_stats"].get("stats", {})
# Anonymous memory: heap and stacks, which is the engine. Falls back to `usage`
# only on cgroup v1, where `rss` is the equivalent.
anon = stats.get("anon", stats.get("rss", s["memory_stats"].get("usage", 0)))
# The podman API omits stats, so usage (page cache included) would be reported.
# Read the cgroup of the container directly when it is visible.
import glob, subprocess
cid = subprocess.run(["docker", "inspect", "-f", "{{.Id}}", sys.argv[1]],
                     capture_output=True, text=True).stdout.strip()
if cid and "anon" not in stats:
    # Podman also has a scope for the monitor process, which matches the same id
    # and reports nothing: take the largest, which is the container itself.
    found = 0
    for f in glob.glob(f"/sys/fs/cgroup/**/*{cid}*/memory.stat", recursive=True):
        for line in open(f):
            if line.startswith("anon "):
                found = max(found, int(line.split()[1]))
    if found:
        anon = found
print(f"{cpu} {anon}")' "$1"
}

# Samples anonymous memory while a run is in flight and writes the high water
# mark, since neither the API nor cgroup v2 hands us a peak.
sample_memory() {  # sample_memory <container> <outfile>
  local peak=0 now
  while :; do
    now=$(usage "$1" | cut -d' ' -f2)
    [ -n "$now" ] && [ "$now" -gt "$peak" ] 2>/dev/null && peak=$now
    echo "$peak" > "$2"
    sleep 1
  done
}

# querytee compares responses for us, but it is published for amd64 only. This
# asks the same question anywhere, and says separately whether the *lines* agree
# and whether the two sides grouped them alike — which they do not, and should
# not: Loki's stream labels include structured metadata that ducktails does not
# implement.
diff() {
  local shapes=("$@")
  [ ${#shapes[@]} -gt 0 ] || shapes=("${SHAPES[@]}")

  for shape in "${shapes[@]}"; do
    echo "== $shape: $(query_for "$shape")"
    # The second path is C unless chunks are being compared, which is B.
    B_PORT="${B_PORT:-${WITH_CHUNKS:+3102}}" B_PORT="${B_PORT:-3103}" \
    python3 compare.py "$(query_for "$shape")" "$DIFF_START" "$DIFF_END" \
      "${LIMIT:-5000}" "${STEP:-60}"
  done
}

measure() {
  require_corpus
  plan_cpus
  if [ ! -s lines.env ]; then
    echo "no lines.env — run \`./run.sh calibrate\`, or the per-line figures are nan" >&2
    exit 1
  fi
  local shapes=("$@")
  [ ${#shapes[@]} -gt 0 ] || shapes=("${SHAPES[@]}")

  printf "\n%-16s %-10s %10s %12s %10s %10s %12s %24s\n" \
    shape engine "req/s" "Mlines/s" "p95 ms" "cpu s" "cpu s/Mline" \
    "anon MB idle→peak→after"

  for shape in "${shapes[@]}"; do
    # a = Loki's querier behind its frontend; b = ducktails over chunks behind
    # one; c = ducktails over Parquet, with nothing in front of it.
    for engine in ${ENGINES:-a c}; do
      local container
      case "$engine" in
        a) container="ducktails-bench-querier-a-1" ;;
        b) container="ducktails-bench-ducktails-1" ;;
        c) container="ducktails-bench-ducktails-parquet-1" ;;
      esac

      # Page cache dropped between passes, so neither engine inherits the
      # other's warm store. Needs a privileged container; on a kernel that
      # refuses, the numbers are warm-cache for both, which is still paired.
      docker run --rm --privileged --pid=host alpine:3.21 \
        sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches' >/dev/null 2>&1 || true

      # Three readings, because one hides the interesting part: what the engine
      # idles at, what the work costs it, and what it gives back afterwards.
      read -r cpu_before anon_before <<<"$(usage "$container")"

      local peak_file="/tmp/peak-$shape-$engine"
      echo 0 > "$peak_file"
      sample_memory "$container" "$peak_file" &
      local sampler=$!

      # Inside the compose network the frontends are reachable by service name,
      # so the load generator adds no host round trip.
      local inside
      case "$engine" in
        a) inside="http://frontend-a:3100" ;;
        b) inside="http://frontend-b:3100" ;;
        c) inside="http://ducktails-parquet:3100" ;;
      esac

      # On its own cores: a load generator that shares them with the engine is
      # measuring itself as much as the engine.
      docker run --rm -i --network ducktails-bench_default \
        --security-opt label=disable \
        --cpuset-cpus "$CPUSET_LOAD" \
        -v "$PWD/k6:/scripts:ro" \
        -e TARGET="$inside" \
        -e SHAPE="$shape" \
        -e SELECTOR="$SELECTOR" \
        -e START="$START" -e END="$END" \
        -e LINES_PER_QUERY="$(lines_for "$shape")" \
        -e PEAK_RATE="${PEAK_RATE:-32}" \
        -e WARMUP="${WARMUP:-}" -e RAMP="${RAMP:-}" -e HOLD="${HOLD:-}" \
        grafana/k6:0.58.0 run --quiet /scripts/query.js \
        > "/tmp/k6-$shape-$engine.json" 2> "/tmp/k6-$shape-$engine.err" || true

      kill "$sampler" 2>/dev/null || true
      read -r cpu_after anon_after <<<"$(usage "$container")"
      local peak
      peak=$(cat "$peak_file")

      python3 - "$shape" "$engine" "$cpu_before" "$cpu_after" "$anon_before" \
        "$peak" "$anon_after" "/tmp/k6-$shape-$engine.json" <<'PY'
import json, sys
shape, engine, before, after, anon_before, peak, anon_after, path = sys.argv[1:]
try:
    summary = json.load(open(path))
    metrics = summary.get("metrics", {})
    # `handleSummary` nests the numbers under `values`, unlike the old
    # `--summary-export`.
    rate = metrics.get("http_reqs", {}).get("values", {}).get("rate", 0.0)
    p95 = metrics.get("http_req_duration", {}).get("values", {}).get("p(95)", 0.0)
    lines = metrics.get("lines_scanned", {}).get("values", {}).get("rate", 0.0)
    # k6 counts a non-2xx as a failure; a run with any is not a measurement, and
    # the row would otherwise look like a very fast engine.
    failed = metrics.get("http_req_failed", {}).get("values", {}).get("rate", 0.0)
    if failed:
        print(f"{shape:<16} {engine:<10} {failed:>9.0%} of requests failed — not a measurement")
        raise SystemExit(0)
except SystemExit:
    raise
except Exception:
    rate, p95, lines = 0.0, 0.0, 0.0
cpu = (int(after) - int(before)) / 1e9
million_lines = lines / 1e6 if lines else 0.0
per_million = cpu / million_lines if million_lines else float("nan")
print(
    f"{shape:<16} {engine:<10} {rate:>10.1f} {lines/1e6:>12.2f} {p95:>10.1f}"
    f" {cpu:>10.2f} {per_million:>12.2f}"
    f" {int(anon_before)/1e6:>8.0f} →{int(peak)/1e6:>6.0f} →{int(anon_after)/1e6:>6.0f}"
)
PY
    done
  done
}

case "${1:-}" in
  generate) shift; generate "$@" ;;
  compact)  compact ;;
  export)   export_parquet ;;
  up)       up ;;
  down)     down ;;
  compare)  compare ;;
  calibrate) calibrate ;;
  diff)     shift; diff "$@" ;;
  measure)  shift; measure "$@" ;;
  *) sed -n '2,12p' "$0" ;;
esac
