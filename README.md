# ducktails
Like DuckDB but for logs.

```
ducktails '/var/log/*.log' '{filename=~".*/app\.log"} |= "error" | logfmt | status>=500'
```

## Trying it with Grafana

```
docker compose up --build
open http://localhost:3000/explore
```

A log generator writes a line a second, ducktails serves it on Loki's port, and
Grafana comes with the datasource provisioned. Explore and log panels work;
metric panels answer 501 until a metric query over a range is built, and "Save &
test" reports an error because Grafana's health check sends
`vector(1)+vector(1)`.

## Roadmap

### Fix first

- [x] An unknown parser stage is a parse error rather than being silently
      swallowed, so `{} | json` no longer answers as if it were bare `{}`.
- [ ] `__error__` and `__error_details__`. Nothing sets them, so a row kept
      because its label would not parse cannot be filtered out again, which is
      the `| __error__=""` idiom Loki users reach for.
- [x] Timestamps, read as an RFC3339 prefix of the line, falling back to ingest
      time as lambda-promtail does. Still to do: other formats, a
      `--timestamp-format` flag, and a line index so lines sharing a timestamp
      keep file order.
- [x] Labels resolve against the catalog's schema: any column that is not
      `timestamp`/`line`/`labels`/`value` is a stream label, in the selector, in
      label filters and as a metric query's series key. `filename` is no longer
      special-cased anywhere.
- [ ] Real stream labels, which needs a catalog that has some — see below.

### Log queries

Parsers:

- [x] `| logfmt`
- [ ] `| logfmt --strict`, `--keep-empty`, and label expressions
- [ ] `| json`, including label expressions and nested paths
- [ ] `| regexp "(?P<name>…)"`
- [ ] `| pattern "<_> <method> <path>"`
- [ ] `| unpack`

Line filters:

- [x] `|=`, `!=`, `|~`, `!~`
- [ ] `|>` and `!>`, pattern line filters — the scanner already tokenizes both
- [ ] `or` chaining: `|= "a" or "b"`
- [ ] `ip("…")` matching

Label filters:

- [x] string, number, duration and byte size comparisons
- [ ] composition: `,`, `and`, `or`, parentheses
- [ ] `==` as a numeric equality operator distinct from `=`
- [ ] `ip("…")` and CIDR matching

Formatting and label manipulation:

- [ ] `| line_format "{{.status}} {{.msg}}"` — Go templates, sprig functions
- [ ] `| label_format new=old, new="{{.foo}}"`
- [ ] `| drop` and `| keep`
- [ ] `| decolorize`

Syntax:

- [ ] `#` comments

### Metric queries

Log range aggregations:

- [x] `count_over_time`, `rate`, `bytes_over_time`, `bytes_rate`, over
      `(now - range, now]`, as an instant or at every step across a window
- [ ] `absent_over_time` — the one function that has to invent a sample where a
      window held nothing, which is the opposite of what everything else does

Unwrapped range aggregations:

- [ ] `| unwrap label`, with `duration()`, `duration_seconds()` and `bytes()`
- [ ] `rate`, `rate_counter`, `sum_over_time`, `avg_over_time`, `min_over_time`,
      `max_over_time`, `first_over_time`, `last_over_time`, `stdvar_over_time`,
      `stddev_over_time`, `quantile_over_time`

Aggregation operators:

- [x] `sum`, `avg`, `min`, `max`, `count`
- [ ] `stddev`, `stdvar`
- [ ] `topk`, `bottomk`, `approx_topk`, `sort`, `sort_desc` — these need an
      ordering and a cut per instant, which is a different shape from the rest
- [x] `by` and `without` grouping. `by` names its labels, so each becomes a
      column; `without` cannot, so the series is keyed on the label set with
      those names removed and the output renders it from there.

Operators and literals:

- [ ] arithmetic: `+`, `-`, `*`, `/`, `%`, `^`
- [ ] comparison, with and without the `bool` modifier
- [ ] logical: `and`, `or`, `unless`
- [ ] `vector(0)`, scalar literals, `label_replace()`. Grafana's datasource
      health check sends `vector(1)+vector(1)`, so this is also what makes "Save
      & test" pass — Explore works without it.
- [ ] `offset` modifier

### Engine

- [x] Range selectors `[5m]`, and an absolute window: `--from`/`--to`, where
      `--to` doubles as the instant a metric query is evaluated at. Unset means
      the whole of the data, not `logcli`'s last hour — a file is not a live
      store.
- [x] `limit` and direction, defaulting to Loki's 100 and backward. A log query
      is ordered by the plan, since "the newest hundred lines" needs it.
- [x] Range queries: `--from`/`--to`/`--step` over a grid of instants. Each row
      computes which instants' windows cover it and the aggregate keys on that,
      so overlapping windows need no `GROUP BY` trickery and an empty window
      yields no sample, as in Loki. Capped at Loki's 11,000 points.
- [ ] Step and interval for range queries

### Server mode

`ducktails serve` answers enough of Loki's HTTP API to browse logs in Grafana,
and `ducktails querier` stands in for Loki's querier: it registers on Loki's
query-scheduler and answers the queries a frontend queues there.

- [x] `/ready`, `/status/buildinfo`, `/labels`, `/label/{name}/values`
- [x] `/query` and `/query_range` for log queries — `streams`, which the output
      layer already emits. GET and form POST, since Grafana sends both.
- [x] `/query_range` for metric queries: `matrix`, a sample per step
- [x] A distroless image (`gcr.io/distroless/cc-debian12`) and a compose
      environment with Grafana, a log generator and the datasource provisioned
- [x] The gRPC querier protocol: `SchedulerForQuerier.QuerierLoop` to take work,
      `FrontendForQuerier.QueryResult` to return it to the frontend address each
      query names, and `NotifyQuerierShutdown` on the way out. A static scheduler
      address avoids needing dskit's ring. What arrives is a serialised HTTP
      request — `frontend.encoding` defaults to `json` — so the work runs through
      the same router `serve` exposes, which needs no socket to be called.
- [x] `/index/stats`, answering zero: the frontend's sharding middleware asks
      before it plans, and a 404 there fails the whole query. Zero means one
      shard, which is honest while `__shard__` selectors are unimplemented.
- [x] `compose.loki.yaml`: Loki with no querier of its own — `write` ingesting,
      `backend` running the scheduler, a query-frontend for Grafana to talk to,
      and ducktails registered as the only querier.
- [ ] `frontend.encoding=protobuf`: `queryrange.QueryRequest` and
      `QueryResponse` instead of the HTTP envelope, which is the path Loki is
      moving to. Answered 501 today, by name, rather than misread.
- [ ] `stats.Stats` in the result, so the frontend's `summary` reflects what was
      actually read rather than zeroes.
- [ ] `/series`, `/index/volume`, `/index/volume_range` and the pattern
      endpoints, which Grafana and the frontend ask for in richer setups. The
      router names the path it does not serve, which is how the first two were
      found.

### Instrumentation

Deferred on purpose: the server works without it, and every OTel layer sits on
top of these two crates anyway.

- [ ] `tracing` and `tracing-subscriber` with `EnvFilter`, replacing the
      `eprintln!`s. DataFusion instruments with `log` rather than `tracing`, so
      the bridge is what surfaces planner diagnostics.
- [ ] Spans around opening a catalog, planning and execution — where a slow
      query's time actually goes, which a benchmark cannot tell you.
- [ ] OTLP export and `/metrics`. The `opentelemetry` crates are all 0.x and
      must move together: a mismatched pair gives two registries and spans that
      silently go nowhere.

### Catalogs

A catalog is where lines come from. Each one is a DataFusion `TableProvider`
presenting the same contract — `timestamp`, `line`, `labels`, plus a column per
stream label — so the planner resolves labels the same way whatever it is reading
(see the labels item under "Fix first").

- [x] **Files**: a path or glob, one `filename` label, timestamps read from the
      line.
- [x] **Parquet**, locally, via a `file://` URL. The dataset needs `timestamp`
      and `line` columns; every other column is a stream label, so a selector
      matches on it and a metric query groups by it. Both are cast into the
      shapes the engine works in, so a `Utf8` line and a millisecond timestamp
      read fine. Built on `ListingTable` with `ParquetFormat`, so listing,
      statistics pruning, projection and predicate pushdown come from DataFusion.
- [x] **Loki's index**, through its index gateway: `loki://gateway:9095` asks
      `LabelNamesForMetricName` and `LabelValuesForMetricName` what labels exist,
      so `/labels` reports Loki's own rather than a file name. `GetChunkRef` and
      `GetStats` are there for the read path below. The gateway only sees
      *uploaded* index files and `head_manager.go` hardcodes a 15 minute
      rotation, so freshly written streams take that long to appear — a querier
      normally covers the gap by asking the ingesters, which is out of scope.
- [x] **Loki's chunks**: `?chunks=file:///loki/chunks` reads the objects those
      refs point at — the storage envelope, the block index, gzip blocks, and
      lines as `Utf8View` into the decompressed block. The stream's labels come
      from the object's own JSON header, since a `GetChunkRef` answer carries
      fingerprints and no labels. A chunk is one partition, which is the unit the
      index hands out.
- [x] **Structured metadata**: labels Loki attaches to an *entry* rather than a
      stream. The chunk's symbol table is read once and every entry's references
      resolve into the `labels` column as views into it, so a label costs sixteen
      bytes however often it repeats. From there the engine needed nothing new —
      `labels` is what a parser stage writes too — beyond two rules for a catalog
      that fills it: a filter after a parser stage reads the list as well as the
      line, and an ungrouped range aggregation keys on the whole set. That is
      what made all five benchmark shapes agree with Loki exactly.
- [ ] Reading a filter's label from the *line* when it is there and the list only
      when it is not. Today a catalog with structured metadata gives up the line
      fast path entirely, which costs about a fifth more CPU per line than Loki
      on `| logfmt | level="error"` where ducktails is otherwise ahead of it.
- [ ] `_extracted` suffixing, so a parsed label colliding with a stream label or
      with metadata does not silently replace it. Loki keeps both.
- [ ] Chunks beyond gzip, snappy and none: Loki can also write zstd, flate and
      four sizes of lz4, which name themselves in the error until someone
      configures one.
- [ ] Streaming chunks rather than fetching them while planning, which is what
      `LogTable` does for files too — a query currently holds every chunk it
      touches in memory at once.
- [ ] Chunks from object storage, once credentials come from catalog config
      rather than a URL.
- [ ] **Vortex** (`spikes/vortex`), measured before being believed — and then
      measured again, because the first answer was wrong. On 200k log rows it
      looks 5.9x faster than uncompressed Parquet on a line filter, but it is
      spending 4.46ms of CPU against Parquet's 6.45ms to do it: the win is four
      threads of its own, which `target_partitions` does not constrain. Per core
      it is 1.45x, which is real but not on its own worth the DataFusion 56
      upgrade it would need.
- [ ] **Parquet from object storage** — `s3://` and friends, once the object
      store is registered from catalog config.
- [ ] Hive-partitioned layouts (`env=prod/service=api/…`) as label columns, which
      prune whole directories before a byte is read — the fastest selector we can
      have. `ListingOptions::with_table_partition_cols` is the hook; it is not
      set yet, so such a layout currently exposes no labels for the partitions.
- [ ] A column mapping, for tables whose columns are not already called
      `timestamp` and `line`.
- [ ] **Loki HTTP API**: query another Loki instance. The selector and line
      filters translate back into LogQL and push down through
      `supports_filters_pushdown`, so the remote does the work.
      `/loki/api/v1/labels` and `/series` give the label names to advertise as
      columns — treated as a hint, since the set is time-scoped: an unknown name
      still falls back to the `labels` list rather than failing.
- [ ] **Loki index and storage**: read Loki's own TSDB index and chunks from
      object storage directly, without a Loki to ask. The index is the selector's
      pruning structure, which is the whole point of going underneath the API.
- [ ] **journald**, whose fields (`_SYSTEMD_UNIT`, `PRIORITY`, …) are its labels.
- [ ] **Iceberg** for file listing only: its manifests carry per-file partition
      values and column statistics, so files can be pruned from metadata rather
      than by listing directories. The reading stays with DataFusion's Parquet
      support. Blocked on versions for now — `iceberg-datafusion` 0.11 wants
      DataFusion 54 and Arrow 58, against our 55 and 59.

Configuration, still to design:

- [ ] The source argument accepts a path or glob, a URI (`s3://…`,
      `loki+https://…`, `journal:`), or a name looked up in a catalogs file.
- [ ] `catalogs.yaml` for what does not fit a flag: credentials by environment
      reference, and the column mapping for Parquet and other column-mapped
      tables — which column is the timestamp, which is the line, which columns
      are labels.
- [ ] An async catalog-resolution step before planning: register object stores,
      infer or read schemas, build the `TableSource`. `plan()` stays synchronous
      and does no I/O.
- [ ] Per-catalog defaults for `--now`: the newest record for an archive, wall
      clock for a live store, instead of one global rule.

A catalog is deliberately **not** a stream label. `{catalog=~"prod-.*"}` would
make the planner resolve data sources from a regex, and `{catalog!="files"}` has
no sensible meaning at all. Loki keeps the tenant out of the selector too — it
travels in `X-Scope-OrgID` — and this follows that. Once several catalogs can be
queried at once, exposing `catalog` as an ordinary column to *filter* on is fine;
choosing the source with the selector is what is not.

### Performance, once correctness is there

Measured, not guessed: `benches/query.rs` reports allocations beside timings, and
`scripts/alloc-flamegraph.sh` attributes them. Note which of the two a change is
meant to move — the allocation *count* is dominated by planning (thousands of
23–90 byte `Expr` nodes), while the *bytes* are a handful of multi-kilobyte Arrow
buffers, and the two barely overlap.

- [ ] Every label operation is row-at-a-time, because `List<Struct<key, value>>`
      can only be read per row: `label_value`, `label_set`, `labels_fingerprint`,
      `labels_without`, `label_compare` and the duration and byte parsers all
      loop. Promoting labels to *columns* as early as possible — which
      `label_expr` already prefers when a column exists — would turn five of
      those into Arrow kernels for the common query. This buys CPU, not memory:
      the loops themselves barely allocate.
- [ ] The parses that remain are inherently scalar (a logfmt line, a Go
      duration), so the lever there is avoiding re-work rather than
      vectorising — `label_compare` already fuses lookup, parse and compare into
      one pass, and real logs repeat a handful of distinct duration strings.

- [ ] `label_duration` re-parses per row, so `| duration>10ms` costs about twice
      `| status>=500`, which uses a vectorized `try_cast`
- [ ] `filename` is copied per row (`TODO: can save memory here`)
      worth attributing with a heap profiler
