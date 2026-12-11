# Isolated ordered OCC executor

All OCC code lives in this directory. This is a **standalone Cargo workspace**,
not a member of the repository's original workspace. The benchmark now consumes
it through a path dependency and a thin adapter in
`bench-sendeth/src/common/occ_adapter.rs`. The original FAFO cache handoff,
scheduler, thread allocation, metrics, and workload reader are left untouched.

## Build and test

Use the repository's Linux/WSL development environment and Rust toolchain:

```bash
cargo check --manifest-path occ/Cargo.toml
cargo test --manifest-path occ/Cargo.toml
cargo clippy --manifest-path occ/Cargo.toml --lib
```

Benchmark builds include OCC; standalone OCC builds use its own `Cargo.lock`.
Its release profile matches the original workspace's release settings.

## Benchmark adapter

The benchmark selects `--executor fafo|occ|serial` (default `fafo`) and uses this dependency:

```toml
fafo-occ = { path = "../occ" }
```

The adapter reuses the existing `AdsWrap<ExeTask>`, `Vec<Vec<Box<Tx>>>`, `Block`,
and optional bytecode setup. It selects exactly one executor at construction:

```rust,ignore
use fafo_occ::{OccConfig, OccExecutor};

let mut executor = OccExecutor::new(ads, database_dir, OccConfig::default())?;
// If applicable: executor.insert_code(&contract_address, bytecode)?;
for (task_in, block) in blocks {
    let output = executor.run_block(task_in, block)?;
    // Results are in input order. Record output.stats only for this mode.
}
executor.flush()?; // wait for QMDB persistence/Merkleization before stopping timing
```

The FAFO branch continues calling the original `ExePipe::run_block_with_sim`
and passing its original cache argument. The OCC branch calls
`run_block` without a cache argument, because OCC owns its inter-block overlay.
It does not instantiate an unused FAFO executor or call its simulator/framer.
`Block.env.number` supplies OCC's block height; the current benchmark already
sets it to the same height as the private block header. Heights must be consecutive.

The adapter shares input preparation and timing boundaries, waits for the
selected executor's final `flush`, and keeps FAFO-only framer metrics conditional.
OCC emits no global metrics and does not change the existing metric recorder.
Its returned statistics count finalized transactions, attempts, validation
failures, applied change sets, final errors, and QMDB persistence tasks.

`--executor serial` is a separate benchmark adapter using `workers = 1,
window = 1`. It executes transactions one at a time in input order, with inline
persistence submission and unchanged QMDB background processing. It retains
OCC's read tracking, validation, versioned state and handoff overhead. It is a
sequential OCC reference, rather than an optimized direct-loop serial executor.
Serial counters and replay directories are separate from normal OCC and FAFO.

For the usual helper script, run the same command with either executor:

```bash
bash bench-sendeth/run.sh --size fast --token eth --executor fafo
bash bench-sendeth/run.sh --size fast --token eth --executor occ
```

The direct Cargo command also accepts the flag before or after `replay-workload`:

```bash
cargo run --release -p bench-sendeth --bin bench-sendeth -- \
  --workload eth --executor occ replay-workload \
  --blocks-workload-filename /path/to/blocks.dat
```

Supply the same database directory and sizing flags used to initialize and
prepare that workload. Both modes use the same reference database and workload
file. FAFO retains its `_run` directory and default metric filenames; OCC uses
`_run_occ` and an `occ_` metrics filename prefix to avoid overwriting FAFO runs.
An explicit `--output` still selects the requested metrics file in either mode.
OCC statistics use `occ.*`; common throughput/duration metrics keep their names.
Final OCC executor errors fail the benchmark; EVM reverts remain normal results.

The default allocation is 100 speculative workers, one ordered persistence
worker, and the calling coordinator: 102 scheduler threads, matching the
original FAFO scheduler's peak total
(64 execution, 16 simulation, 12 warmup, four scanners, four simulator shards,
one framer, and one coordinator). Shared QMDB/CodeDB workers are additional.
`OccConfig::with_thread_budget(total)` changes that total without altering FAFO.
`workers` remains the background-thread budget; one slot is reserved for
persistence when it is at least two. With `workers = 1`, persistence runs inline
on the coordinator and the single execution worker remains available.
`execution_workers()` and `persistence_workers()` expose the allocation.
Explicit allocations use `OccConfig::with_worker_counts(execution, persistence)`.
This preserves the legacy meaning of `workers`; `persistence_worker_count: None`
keeps the old automatic reservation. An explicit zero submits inline while
retaining the requested execution parallelism.
Use the same process affinity/container limits for later comparisons. This
crate does not alter CPU affinity or impose a memory quota on either executor.

The Rust CLI, `run.sh`, `run_benchmarks.py`, `run_contention_sweep.py`, and
`run_ram_contention_sweeps.py` accept `--occ-execution-workers N` (alias
`--occ-workers`) and `--occ-persistence-workers N`. Execution counts must be
positive; persistence counts may be zero. Omitted values retain the original
100 execution / 1 persistence defaults. The coordinator and QMDB threads are
additional; specifying more persistence workers does not implicitly reduce the
explicit execution count. For a fixed background budget of nine, compare 8/1,
7/2 and 6/3. These options require OCC; combined RAM sweeps apply them to OCC
only. Serial and FAFO allocation are unaffected. Effective counts are logged
and recorded as `occ.execution_workers` / `occ.persistence_workers` gauges.

With multiple persistence workers, bytecode append and task registration pass
through a FIFO preparation gate; each worker then fetches previous entries and
submits its registered task independently. Only accepted changes enter this
path. QMDB's existing out-of-order task readiness handling preserves update
order. The queue remains bounded, and every worker is joined before end-block
submission or overlay compaction, including on scheduler errors. A preparation
failure cancels and wakes gate waiters. The one-worker default retains FIFO
submission without the extra gate. Timing stages are summed across persistence
workers and overlap each other, so they must not be added to block elapsed time.

## Execution and state

Optional wall-clock diagnostics are enabled through
`OccExecutor::set_timings_enabled(true)` or `OCC_TIMINGS=1` when using the
benchmark. `OccStats.timings` then contains the per-block breakdown; it is
`None` by default. `flush_with_timings()` provides the final drain breakdown
without changing the existing `flush()` API. The benchmark records additive
`occ.timing.*` counters in its existing JSON output and prints a short timing
line per block.

Worker timers and read-lock counters are accumulated locally per attempt and
merged by the coordinator, including rejected attempts and failed executions.
Coordinator retries have separate read-lock counters. No shared atomic timing
counter is updated for each read. Disabled diagnostics perform no clock reads.
Enabled diagnostics add clock/aggregation overhead and can change scheduling
and retry rates, so collect baseline throughput with diagnostics disabled too.

The scheduler breakdown separates ordered-result waits, job submission,
validation lock acquisition and hold/work time, publication lock acquisition
and hold/work time, synchronous retries, and commit callbacks. Unattributed
scheduler time includes bookkeeping, measurement overhead and scoped-worker
teardown. Retry time includes snapshot reads, execution and conversion;
retry read-lock times are subsets of that total. Rejected-attempt destruction
and accepted read-set cleanup run on the persistence worker.
Worker attempt wall times include snapshot acquisition and execution and are
summed across workers, so they overlap each other and coordinator time.

Lock acquisition time includes uncontended lock overhead and scheduling delays;
it does not count only contended acquisitions. Hold time includes all operations
performed while holding the guard, including base reads. Account decoding and
bytecode lookup run after releasing the value shard guard. Lock counts now count
individual shard acquisitions, not transactions. Snapshot capture takes no lock.
It is wall time, not thread CPU time. Compaction is a subset of block finalize
time. Result destruction is timed by the adapter after `run_block` returns;
final flush is also outside block timing. Setup includes QMDB block admission
and durability pruning. These counters do not include database copying or ADS
construction, unlike the external CPU-utilization measurement.

Persistence timings separate queue-send time (a subset of callback time), final
worker drain (a subset of finalize time), CodeDB writes, task build/registration,
previous-entry prefetch, updater submission, and retired-attempt cleanup.
Persistence-worker sums overlap the scheduler in background mode; do not add
them to block time. Queue-send time includes both channel overhead and any
backpressure. The report helper also reads older timing files, but rejects
mixing files from the old and new pipeline in one report.

See `bench-sendeth/readme.md` for commands and the timing report helper.

Workers execute private attempts against a versioned committed snapshot and
record actual account/storage reads, including absence reads and storage dust
metadata. A snapshot is acquired when the worker starts, not when work is queued.
After change-set encoding, the same execution worker prepares attempt-private
publication buffers: owned new/baseline values, shard indexes, and immutable
bytecode hashes. Preparation takes no overlay locks and publishes nothing.
After successful validation the coordinator moves those buffers into the
version histories, retaining the two-entry initial history capacity, and advances
the watermark only after every write is installed. Hash-map insertion and
history allocation/growth remain coordinator work. The original change set is
unchanged and still goes to QMDB through the existing persistence path.
Unused baseline buffers and preparation containers are retired with read sets
on persistence workers; rejected attempts retain their private buffers until
retirement. Preparing baselines speculatively can allocate buffers that turn out
to be unnecessary, so performance and memory tradeoffs should also be measured
under contention. Synchronous retries prepare fresh buffers on the coordinator,
as part of their existing retry cost; they never reuse stale preparation.

With timings enabled, `worker_preparation_ns` is a subset of worker attempt
time (including rejected attempts), and `retry_preparation_ns` is a subset of
coordinator retry time. The report helper displays both when present and still
accepts older metrics without these counters. Compare publication plus execution
costs and end-to-end throughput; moving work does not eliminate its CPU cost.

The coordinator validates and commits in input transaction order. A stale head
is discarded and reexecuted against the current committed state while later
commits wait, ensuring progress. Failed attempts are validated too: a previous
transfer may make an initially missing or underfunded caller valid.

The overlay has 512 independently locked shards using FAFO's byte-cache
partitioning. The sole publisher installs every accepted write and immutable
bytecode, then advances an atomic committed-version watermark. Attempts keep
the snapshot captured at worker start; a partially installed later publication
remains invisible. Baseline values are installed before persistence can alter
QMDB. Validation still checks actual full-key versions in input order.

Accepted batches enter a bounded FIFO persistence queue after publication.
By default the reserved worker appends bytecode, registers the original QMDB
task, fetches previous entries, and submits it in FIFO order. Multiple workers
retain ordered preparation but can submit readiness out of order. The queue
holds at most `ceil(window / persistence_batch_size)` batches (at least one),
plus one in progress per persistence worker. All workers are joined before end-block
submission, compaction, or return, including when scheduling fails. The final
flush still drains QMDB. Created bytecode and QMDB changes are submitted only
after validation. Storage deletions retain versioned tombstones. Old snapshot versions are reclaimed after workers finish.
Latest values remain available across blocks while QMDB catches up, then their
overlay entries are removed when QMDB reports those blocks complete. `flush`
drains storage and releases the remaining overlay. Give OCC exclusive ownership
of the database writing path; external writers bypass its validation metadata.

Validation/retry granularity is one transaction. Persistence batches up to four
finalized transactions per task by default, using the original `ExeTask` as a
change-set container. `persistence_batch_size` changes only storage batching.
`workers = 1, window = 1` is a sequential reference using the same semantics.
Result mailboxes are reused across the submission window; their allocation
count depends on the window rather than the number of transactions. Compaction
reuses history allocations within the overlay; final flush releases the maps.

Persistence handoff batches recycle their effects and retired-attempt vectors
through a bounded pool sized by the queue capacity and persistence-worker count.
The coordinator passes complete accepted encoder effects to a persistence worker,
which appends bytecode in task order, builds the QMDB change-set vector, and
destroys unused encoder metadata and retired attempts before returning empty
buffers. QMDB retains ownership of its change-set vector, so that vector is
allocated by the persistence worker rather than recycled prematurely. Inline
persistence reuses the same buffers on the calling thread. Queue-send timing
includes obtaining a replacement batch from the pool; the existing worker-stage
counters include the moved construction and cleanup work. The pool adds no threads
and preserves transaction order and persistence task boundaries.

Retries remain synchronous to guarantee progress in input order. Dispatching a
retry and immediately waiting for it would add a handoff without overlapping
later commits. Scheduling remains per transaction: grouping speculative jobs
could reduce available parallelism for expensive contracts. REVM context reuse
is also left unchanged because it requires additional reset/lifetime guarantees.

## What is reused without modification

- Original transaction/block types and QMDB task interfaces.
- REVM's existing `run_tx` handler/configuration.
- Account/storage encoding and `get_change_set`, including dust accounting.
- CodeDB and QMDB persistence/Merkleization.

FAFO's `ExecutorProxy` enforces predicted access sets, so OCC does not call it.
Instead its own REVM database adapter records actual reads. After execution,
OCC derives write permissions from the actual REVM result solely to invoke the
unchanged change-set encoder. Those short hashes are not used for validation;
OCC validates full key hashes and versions. Supplied `Tx.crw_sets` predictions
are ignored. There is no simulation pass or speculative-write forwarding.

This retains the repository's current nonce-check and beneficiary-reward
settings, and the supported state-conversion semantics of its existing encoder.
OCC returns REVM errors without invoking FAFO's unimplemented error handler;
EVM reverts are normal results with their appropriate accepted state changes.
It is a baseline for this repository, not a claim of complete Ethereum protocol
validation or support for every account-lifecycle behavior beyond that encoder.

An operational failure after block registration poisons the executor because
already accepted writes cannot be rolled back on that instance. Recover the
database before resuming. In release builds, the original abort-on-panic profile
also applies; worker panic recovery is only possible in unwind builds.
