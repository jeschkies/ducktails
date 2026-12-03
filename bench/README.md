# ducktails against Loki's querier

Two read paths over one corpus, so the only variable is the querier.

```
k6 / curl ─▶ querytee ─┬─▶ frontend-a ─ scheduler-a ─ loki querier  ─┐
                       └─▶ frontend-b ─ scheduler-b ─ ducktails     ─┴─ one index
                                                                       one store
```

```sh
export LOKI_REPO=~/src/loki
bench/run.sh generate      # 2 GiB of chunks and a TSDB index, written directly
bench/run.sh compact       # ← required; see below
bench/run.sh up
bench/run.sh compare       # phase 1: do the two paths agree?
bench/run.sh calibrate     # how many lines each shape reads
bench/run.sh measure       # phase 2: throughput, CPU, memory
bench/run.sh down
```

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
- **Structured metadata is the whole of the difference**, and `run.sh diff`
  measures it. Over a ten minute window the two paths return:

  | shape | lines | grouping |
  |---|---|---|
  | `{env="prod"}` | identical, 2817 | 2059 streams vs 94 |
  | `{env="prod"} \|= "error"` | identical, 689 | 491 vs 79 |
  | `{env="prod"} \| logfmt \| level="error"` | **differ: 710 vs 204** | 539 vs 204 |
  | `sum by (env) (count_over_time(…[5m]))` | identical | identical |
  | `sum by (env) (count_over_time(… \| logfmt [5m]))` | identical | identical |

  The generator attaches `level`, `detected_level`, `trace_id`, `span_id` and
  `resource_*` to every entry as structured metadata, and in Loki those are part
  of a stream's labels. So Loki splits the same lines across many more streams,
  and — the one that costs results — a label filter can match them: Loki returns
  506 lines we do not, including syslog lines like `<14>host-70 systemd[9652]:
  Starting service...` where `| logfmt | level="error"` matches metadata rather
  than anything in the line. ducktails skips those symbols by their length while
  decoding, so it parses no `level` and drops the entry.

  On raw data — selectors, line filters, and any aggregate with an explicit
  `by (…)` — the two agree exactly, values included.

  The grouping on the `| logfmt` row was once 28 streams against Loki's 539,
  which looked like more structured metadata and was not: we were extracting the
  parsed labels and then not rendering them, so every line landed in its
  catalog-labelled stream. One line per stream is what Loki does with per-line
  fields like `msg` and `caller`, and it is what `streams_result` reports now.
- `run.sh calibrate` reports **zero lines for `count_over_time`**, because Loki's
  `totalLinesProcessed` is not populated the same way for metric queries. Until
  that is sorted, the per-line figures for metric shapes are not meaningful —
  their `req/s`, latency and CPU still are.

## Running it somewhere trustworthy

Linux, with the containers pinned to disjoint cores. On Docker Desktop for macOS
everything runs inside a VM with a CPU cap, and `grafana/loki-query-tee` has no
arm64 image — treat anything measured there as relative at best.
