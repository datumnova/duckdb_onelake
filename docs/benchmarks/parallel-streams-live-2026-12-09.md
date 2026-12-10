# Live OneLake parallel streams: 1 versus 16 workers

On 2026-12-09, the same Table API query completed in **450.875 seconds with one
worker** and **379.524 seconds with 16 workers**: **71.351 seconds saved, 15.8%
less elapsed time, or a 1.19x observed speedup**. The parallel run opened all
16 service-allocated streams concurrently.

This is **one successful execution per setting**, not a median, statistical
significance claim, or general guarantee of faster reads. The
[sanitized JSON evidence](parallel-streams-live-2026-12-09.json) retains exact
timings, resource measurements, result counts, stream counters, and provenance.

## Workload and results

```sql
SELECT COUNT(*) AS matching_rows
FROM lake.dbo.store_returns
WHERE sr_return_amt > 1000;
```

The projected source column, `sr_return_amt`, is nullable `DECIMAL(7,2)`.
OneLake supplies the column projection; DuckDB applies this predicate and
computes the count locally. This is a full projected Table API read, not a
service-side filtered count.

| DuckDB threads / worker cap | Query elapsed (s) | Query CPU (s) | Process peak working set (MiB) | Allocated streams | Peak open streams |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 450.875 | 30.203125 | 225.1 | 16 | 1 |
| 16 | 379.524 | 41.609375 | 765.6 | 16 | 16 |

Both executions:

- Returned exactly **81,728,635 matching rows**.
- Delivered **288,009,578 source rows** in 135 Arrow batches, consuming
  **4,644,177,552 response-body bytes** (approximately 4.33 GiB).
- Used one execution allocation and exactly 16 stream GETs, with one reader
  completion and zero reader errors.
- Made zero schema-phase read allocations or stream requests.

The row counts above are observed reader/query results, not an independently
verified total storage-table row count. The comparison checks the filtered count
and delivered row/byte totals; it is not an exact full-row multiset comparison.

## Performance and resource trade-offs

The observed latency reduction cost **37.8% more query CPU time** and **3.40x
process peak working set**. Parallel consumption did not reduce the bytes read.
CPU time sums user and system process CPU, including all worker threads; it is
not the query's wall-clock duration.

Concurrency is controlled by `threads`, not `memory_limit`. The reader uses
`min(threads, allocated streams)` workers, so 16 threads allowed all 16 streams
to remain open together. OneLake determines the allocated stream count; raising
the client thread setting does not request more streams.

Worker IPC frames, dictionaries, and batches consume memory outside DuckDB's
`memory_limit`. Each worker has at most one decoding-in-flight or queued batch
credit, plus its frame/dictionary state. Increasing `memory_limit` is neither
necessary nor sufficient to increase stream concurrency. Native conversion and
cache encoding remain serial; stream parallelism does not parallelize every
query stage. LIMIT queries can also incur extra stream opens and discarded
prefetch, although this full-scan workload does not measure that trade-off.

Peak open streams includes bodies waiting on the network or backpressure; it
does not prove that all streams were transferring bytes or decoding at the same
instant. Because `threads` also affects DuckDB's execution budget, this is a
same-binary thread-setting comparison, not an isolated measurement of Rust
worker scheduling alone.

For comparison, the separate
[local synthetic benchmark](parallel-streams-synthetic-2026-11-18.md) achieved
5.96x speedup with eight balanced streams under controlled loopback conditions.
That result is not a prediction of live service scaling.

## Method and limitations

The serial query ran first, followed by the parallel query in a fresh DuckDB
process, using the same shell binary, configured caller, target, SQL, and settings:

| Setting | Value |
| --- | --- |
| Read mode | `TABLE_API`, `READ_ONLY` |
| Table API result cache | `OFF` |
| DuckDB external file cache | `false` |
| DuckDB memory limit | `4GB` |
| Read metrics | Enabled |
| Explicit PREPARE / profiling | Neither |
| Warm-ups / measured executions | Zero / one per thread setting |

SQL timing includes binding and execution, excluding credential acquisition,
initial ATTACH, and subsequent metrics collection. OS process counters provide
CPU and memory measurements. The nominal query sampling interval was 20 ms, with
zero failed samples; sampled query peaks can still miss short spikes. The table
reports the OS process peak working set, including startup/setup, rather than a
DuckDB-managed memory counter.

The Windows host had 14 logical processors. No competing benchmark or agent
build/test was launched during this pair, but other host activity was not
controlled. OS/service caches were not flushed. Runs were not interleaved or
randomized, and network, service load, upstream caching and source snapshots
were not controlled. Identical counts are not proof of a shared source snapshot.
Response-body bytes exclude HTTP/TLS overhead and are not wire-byte measurements.

A credential-lifetime guard stopped the initially planned 16-thread attempt
before a child process or read allocation started. The unrun configuration was
then launched separately after adjusting the local harness's token-lifetime
checks: Storage retained its 600-second minimum; Fabric, used during
setup/binding rather than the long stream transfer, used 120 seconds. Token
acquisition is outside SQL timing. This was not a failed SQL query or a retry of
a partially consumed allocation.

Earlier direct-file and eight-thread diagnostic measurements are not pooled
into this pair. There is no live scaling curve, confidence interval, production
memory bound, or independently qualified security-policy result here.

## Provenance

- Reader changes: `79004c8f3b241c279e6b4435383f378538ec79f5`
  (`Distinguish stream body failures from Arrow decoding errors`).
- The shell was rebuilt earlier in the session from those working-tree reader
  changes, before their commit; no new parallel scheduling change was made for
  this comparison.
- Measured shell SHA-256:
  `32a43f81b33e10d875c998d2824b0a69d1dfd262939617cd56bbd4e08a9bacba`.
- The harness verified that OneLake was statically linked in each measured child.
- A local, one-shot harness reused `MeasuredChild` from
  `test\benchmark_process.py` and the parsing/metrics helpers in
  `test\benchmark_parallel_reads.py`.
- Original session-report filenames and SHA-256 hashes are retained in the JSON.
  Those local reports are not bundled. The repository evidence omits credentials,
  identities, target GUIDs, headers, raw service responses and absolute local paths.

## Reproduce the settings

Use an explicitly approved target and a trusted compatible shell. Supply
`AZURE_STORAGE_TOKEN` and `FABRIC_API_TOKEN` through the process environment for
the same caller, never SQL text or command-line arguments. These full reads may
incur service charges.

Run this in a fresh native DuckDB shell, then repeat in another fresh process
with `SET threads=16`:

```sql
LOAD azure;
LOAD onelake;
SET threads=1;
SET memory_limit='4GB';
SET enable_external_file_cache=false;
SET onelake_enable_read_metrics=true;
CREATE SECRET bench (TYPE ONELAKE, PROVIDER credential_chain, CHAIN 'env');
ATTACH '<workspace-id>/<item-id>' AS lake
    (TYPE ONELAKE, READ_MODE 'TABLE_API', READ_CACHE 'OFF', READ_ONLY);

.timer on
SELECT COUNT(*) AS matching_rows
FROM lake.dbo.store_returns
WHERE sr_return_amt > 1000;
.timer off
SELECT * FROM onelake_read_metrics();
```

Check result equality, completion/error counters, allocated streams, GET count,
and peak open streams before interpreting timings. A new allocation may return
a different number of streams. Multiple alternating repetitions would be needed
to estimate a repeatable live performance benefit.
