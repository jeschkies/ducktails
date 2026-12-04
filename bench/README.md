# ducktails against Loki's querier

Two read paths over one corpus, so the only variable is the querier.

```
k6 / curl ─▶ querytee ─┬─▶ frontend-a ─ scheduler-a ─ loki querier  ─┐
                       └─▶ frontend-b ─ scheduler-b ─ ducktails     ─┴─ one index
                                                                       one store
```

That is the first comparison (path A against path B): the same chunks, read by
two queriers. The second drops Loki's machinery from the ducktails side and
changes its format:

```
k6 / curl ─▶ frontend-a ─ scheduler-a ─ loki querier ─ index gateway ─ chunks   (A)
k6 / curl ─▶ ducktails serve ─────────────────────────────── one Parquet file   (C)
```

Path C has no frontend, no scheduler and no index: the Parquet file is the whole
read path, and ducktails answers the HTTP API itself. It is built from the same
corpus by `./run.sh export`, so the two hold the same 6,219,310 lines. It is *not*
like for like, deliberately. Path A pays for a frontend that decodes and
re-encodes every response, on a core of its own, and path C has no equivalent;
and it is a different storage format, which is the thing being asked about.

## Running it

You need Docker with compose v2, a Go toolchain, a Loki checkout, about 6GB of
disk for a 2GiB corpus, and eight cores to spare for the default pinning. Linux:
the page-cache drop between passes needs a real kernel, and
`grafana/loki-query-tee` has no arm64 image.

```sh
git clone --depth 1 https://github.com/grafana/loki ~/src/loki
export LOKI_REPO=~/src/loki

cd bench
./run.sh generate     # ~5 min: 2GiB of chunks and a TSDB index
./run.sh compact      # ~1 min, and required — see below
./run.sh export       # seconds: the same lines as one Parquet file (needs `cargo build --release`)
./run.sh up           # builds the ducktails image, starts Loki's path and ducktails on Parquet
./run.sh diff         # correctness first: every shape should say IDENTICAL
./run.sh calibrate    # how many lines each shape reads, for the rate figures
./run.sh measure      # ~25 min: five shapes, two engines, ramped
./run.sh down
```

`./run.sh compare` additionally runs the queries through `querytee`, which
compares the responses itself and reports per-backend latency. `diff` answers
the same question without it and works anywhere, so start there and reach for
`compare` when something disagrees.

Knobs worth knowing:

| variable | default | |
|---|---|---|
| `CPUSET_A`, `CPUSET_B` | half the cores each | disjoint cores per querier, so neither wins by out-threading the other |
| `CPUSET_SHARED` | one core | gateway, schedulers, frontends — a frontend re-encodes every response, which is work |
| `CPUSET_LOAD` | one core | k6, which must not share cores with the engine it is measuring |
| `SIZE` | 2GiB | corpus size in bytes |
| `ENGINES` | `a c` | which paths `measure` runs: `a` Loki, `b` ducktails over chunks, `c` ducktails over Parquet |
| `WITH_CHUNKS` | unset | also start path B (its own scheduler and frontend) |
| `SORT_BY` | `timestamp` | the Parquet sort order, which is the layout: it decides which row groups a filter can skip |
| `METADATA` | every key found | structured metadata keys to write as columns |
| `ROW_GROUP_ROWS` | 131072 | rows per row group, the unit statistics pruning skips |
| `PEAK_RATE` | 32 | requests a second at the top of the ramp |
| `START`, `END` | the corpus' 24 hours | the window queries cover |
| `DIFF_START`, `DIFF_END` | a 10 minute slice | narrow enough that neither side truncates, so `diff` compares whole answers |

`up` and `measure` print the core plan and refuse impossible ones — four
disjoint sets sized from `nproc`, so a sixteen-core box gives each querier
seven. Both runtimes take their parallelism from the affinity mask, so this sets
DataFusion's `target_partitions` and Go's `GOMAXPROCS` alike.

They also refuse to run without a corpus, without a compacted index, and
without `lines.env`, and `measure` prints "not a measurement" rather than a row
when k6 reports any failed request. Each of those produced a plausible-looking
table once: an empty bind mount reads as 7ms queries over no data.

If `measure` reports `0.0 req/s`, the k6 container could not reach the frontend:
check `docker compose ps` and that the project network is
`ducktails-bench_default`.

## The corpus is preloaded, not ingested

`pkg/logql/bench/cmd/generate` is Loki's own benchmark generator: it writes real
chunks *and* a real TSDB index straight into a filesystem store. Nothing goes
through a distributor, so there is no flush to wait for and no 15 minute TSDB
head rotation before the index gateway can see anything — which is what makes a
run repeatable.

Two things about it are not obvious, and cost an afternoon each:

- **It must be compacted before anything can read it.** The generator writes its
  index in the *multitenant* layout — one file per table holding every tenant's
  series, which is what an ingester produces. A read path looks under
  `index_<table>/<tenant>/`, and it is the **compactor** that moves it there,
  naming the file with the time range and a checksum. Until that has run, Loki's
  own querier returns `success` with zero rows, and so does ducktails.
- **The tenant must be `fake`.** With `auth_enabled: false`, dskit injects that
  tenant whatever the `X-Scope-OrgID` header says, so a corpus generated under
  any other name is invisible: both engines ask for `fake` and find nothing. The
  giveaway is `index_<table>/fake/` appearing in the gateway's cache while the
  corpus sits under its own name.

Two properties of that corpus matter for the queries:

- **It is a fixed historical window**: 24 hours from 2024-01-01, ten times
  denser at 10:00 and 15:00. Querying `now` would compare two engines agreeing
  that there is no data.
- **Its labels are** `cluster`, `namespace`, `service`, `pod`, `container`,
  `env`, `region`, `datacenter`, `service_name`, and its lines come in several
  formats including logfmt. `{env="prod"}` is about a third of it.

## Phase 1 is correctness, phase 2 is speed

`querytee` fans each query to both paths and compares the answers — that is what
it is for, and a throughput number for a wrong answer is worth nothing. It is
*not* used for the measurement: it waits for every backend, so under load the two
engines share queueing and neither saturates on its own.

Phase 2 drives each path separately, one engine at a time, with the page cache
dropped between passes.

## What is pinned, and why

Every knob in `loki.yaml` exists to remove a difference between the paths:

| knob | without it |
|---|---|
| `query_ingesters_within: 0` | Loki's querier also asks the ingesters — strictly more work than ducktails does. There are no ingesters here anyway. |
| `tsdb_max_query_parallelism: 1`, `parallelise_shardable_queries: false` | ducktails answers `/index/stats` with zero so the frontend never shards it; Loki's querier would get sharded sub-queries and several times the parallelism. |
| `split_queries_by_interval: 0` | One sub-query per query, so this compares engines rather than frontend fan-out. |
| `cache_results: false`, no chunk cache | Whichever engine ran second would look instant. |
| `max_concurrent: 4` on both | The same number of queries in flight per querier. |
| `cpuset` per querier container | Neither engine can win by spawning more threads than the other. |
| the index gateway, shared | Both do the same index lookups over the same hop. |

## A first result, for shape only

200 MB on a laptop, an arrival rate of 8/s, one shape — a smoke test, not a
measurement, and the box is a Docker Desktop VM with a CPU cap:

```
shape            engine          req/s     Mlines/s     p95 ms      cpu s  cpu s/Mline
line_filter      a (loki)          5.7         0.45      313.8     204.99       460.07
line_filter      b (ducktails)     5.7         0.45      145.5      85.47       191.49
```

Both engines were held to the same arrival rate, so `req/s` says nothing here;
what the run does show is latency and CPU at that rate. Read it as "the harness
produces paired numbers", not as a finding. The memory column from that run is
left out on purpose: it was `memory_stats.usage`, which is mostly page cache —
see above.

## The numbers

```
shape            engine         req/s     Mlines/s     p95 ms      cpu s  cpu s/Mline   peak MB
```

- **`req/s`** is k6's `http_reqs` rate at the top of the ramp.
- **`Mlines/s`** is the throughput that travels: lines a second, from a counter
  of what each query reads. The per-query volume comes from Loki's own
  `totalLinesProcessed` (`run.sh calibrate`), because both engines read the same
  chunks for the same query and ducktails reports zeros until it collects
  statistics of its own.
- **`cpu s/Mline`** is the figure to compare. Wall time hides thread counts: a
  Vortex spike in this repo once reported 5.9x that was really 1.45x per core
  plus four threads, and Loki's querier parallelises per chunk where ducktails
  parallelises per DataFusion partition.
- **`anon MB`** is the high water mark of *anonymous* memory — heap and stacks —
  sampled each second while the run is in flight. Not `memory_stats.usage`, which
  is the obvious field and the wrong one: on cgroup v2 it counts the page cache
  charged to the cgroup, so two engines reading the same corpus report almost the
  same memory because most of it is the same cached chunks. A container that
  writes 200MB and does nothing else reports `usage` 216MB against `stats.anon`
  0.05MB. There is no peak to read either — `max_usage` is cgroup v1 only — hence
  the sampling.

## Known asymmetries, to report rather than hide

- ducktails reads chunks **as the rows are pulled**, one per partition at a
  time. It did not at first — it fetched every chunk a query touched while
  planning — and this harness is what showed the cost: 374MB resident at idle
  against 18MB after the fix.
- ducktails reads **gzip and uncompressed chunks only**; the generator writes
  gzip, so this corpus is fine.
- ducktails has **no caching of any kind**, which is why the caches are off on
  both sides rather than on.
- Only `/loki/api/v1/query_range` is compared: it is the route both paths
  implement and the one querytee knows how to diff.
- **All five shapes agree**, series, entries and values, which `run.sh diff`
  checks. Getting there took reading structured metadata — the labels Loki
  attaches to an entry — and it was worth the trouble: before, the same 2817
  lines arrived in 94 streams here against Loki's 2059, and
  `| logfmt | level="error"` returned 204 lines against 710, because `level` is
  metadata on entries whose lines are not logfmt at all.

  It is not free. Building a label list per entry cost `line_filter` about 45%
  more CPU and doubled its memory, and on `logfmt_filter` ducktails is now a
  fifth *slower* per line than Loki, because a filter after a parser stage reads
  the list rather than the line. Reading the line first and the list only on a
  miss is the obvious next move.

- `run.sh calibrate` reports **zero lines for `count_over_time`**, because Loki's
  `totalLinesProcessed` is not populated the same way for metric queries. Until
  that is sorted, the per-line figures for metric shapes are not meaningful —
  their `req/s`, latency and CPU still are.

## Running it somewhere trustworthy

Linux, with the containers pinned to disjoint cores. On Docker Desktop for macOS
everything runs inside a VM with a CPU cap, and `grafana/loki-query-tee` has no
arm64 image — treat anything measured there as relative at best.
