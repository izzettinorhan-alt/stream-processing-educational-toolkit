# Stream Processing Educational Toolkit (Orhan Engineering Labs)
**v0.21.0-rc.1 — MIT-licensed educational release candidate.** Companion to BOOK74, *Stream Processing Systems*, by İzzettin Orhan. Tested on Linux with Python 3.12 and SQLite. No external Python dependencies. It contains the executable local laboratories only; optional native integration designs are described in the book.
Run from this directory:
```sh
python3 streamlab.py
python3 -m unittest -v
```
Synthetic telemetry; deterministic integer-second timestamps and integer watt-hour values. The identity ledger assumes globally unique IDs and keeps all accepted events in memory. This is a finite teaching oracle, not a distributed runtime. The initial streamlab module does not implement these features. Separate later modules model watermarks, windows, checkpoints and transactional recovery; none is a distributed Kafka or Flink runtime.
The original source code, tests, fixtures, and included documentation are MIT licensed (see LICENSE and NOTICE). The textbook, master, EPUB, and cover are not included in this license or repository. Premium Knowledge. Accessible Prices.

## Install and verify
Extract the ZIP into a new directory. On Linux with Python 3.12 installed, enter the extracted directory and run `python3 verify_release.py`. No pip installation or broker is needed for the local suite. The verifier checks all 15 demo outputs against bundled fixtures, then executes all unit tests. The SIGKILL laboratory requires Linux and only terminates its own disposable child processes. Native Kafka/Flink integration is not included or claimed as tested.


## Historical development notes
The following notes describe earlier private checkpoints. References to native candidates and preflight reports are historical: those materials are preserved separately in the private recovery archive, not shipped in this reader toolkit.

## v0.02
Run `python3 dataflow.py` and `python3 -m unittest -v`. The incremental operator emits replacement totals. The partition experiment uses CRC32-based routing and a global local-memory ledger before sharding, then combines partial integer sums. Neither actual worker concurrency nor distributed state migration is implemented. The recorded even distribution is fixture-specific, not a general guarantee.

## v0.03
Run `python3 eventtime.py`. The model separates apparent event-to-receiver and receiver-to-processing delays. The exclusive frontier is advanced from a minimum over active inputs, with an optional explicit idle timeout. It cannot regress after reactivation. A timestamp behind that frontier is classified, not automatically dropped. No actual engine timers, persistence, window cleanup, connector or network operation.

## v0.04
Run `python3 windows.py`. The prototype includes aligned half-open window membership, finite session recomputation with an inclusive gap, change-set tombstones, a fixed-window exclusive-frontier correction/expiry model, and an in-memory revision-aware replacement sink. Distinguish the explicit model rules from native engine semantics. No durable store, bounded identity retention, real engine integration, source payload correction or atomic multi-key change delivery.

## v0.05
Run `python3 state_agg.py`. The exact integer moment model returns rational means and population variances and merges disjoint partial states. The device tracker requires explicit provisioning and retirement, consecutive transitions and generation fences, and reports gaps for caller-managed retry. It retains only the latest transition per active key and indefinitely retains generation fences. It has no durable state, replay protocol, transactional effects, concurrent writers or native engine integration.

## v0.06
Run `python3 checkpoint_lab.py`. Explicit dual-domain timers, fixed write-based TTL with entry cap, and an aligned single-epoch sum snapshot. The finite model distinguishes received and processed offsets, buffers post-barrier records, captures immutable state and next positions, and restores/replays the selected suffix. No durable checkpoints, coordinator, external sink effects, unaligned checkpoint implementation, or actual distributed runtime.

## v0.07
Run `python3 recovery.py`. Verified local JSON snapshot with operator/schema checks and finite retained-log replay. Real SQLite transaction couples effects, receipts and progress in one DB; injected exceptions explore precommit rollback and postcommit acknowledgment loss. The local tests do not simulate power loss, replicated runtime failover, or native stream engine transactions. No external exactly-once effects are claimed.

## v0.08
Run `python3 fault_source.py` on Linux. Two isolated child processes are terminated using SIGKILL at either side of a real SQLite commit; reopened DB state and retry outcome are checked. The harness requires a fresh temporary DB. Never run termination experiments against production. A finite Kafka-inspired sparse-log model demonstrates committed/uncommitted visibility, control records and position advancement. No native broker/consumer/Streams implementation is claimed.

## v0.09
Run `python3 joins.py`. Stable SHA-256 teaching routing (not Kafka partitioning), current and versioned reference lookup, interval inner join with explicit exclusive input frontiers. No native engine semantics, durable storage, distributed execution, identity deduplication, or outer joins implemented. Reference history is unbounded and scans are linear; finite teaching fixtures only.

## v0.10
Run `python3 finality.py`. Single-task finite final-only example, strict entry capacity with atomic local rejection, and committed replacement-history recovery oracle. No physical persistence or broker transaction in this module. An uncompiled native Java design was retained privately; it is not included here.

## v0.11
Run `python3 flink_lab.py`. Finite local key-group assignment example (SHA-256 teaching hash not native), explicit periodic pulses, inclusive integer-millisecond watermarks, manual idleness, window initial/late replacement output and cleanup. It does not implement native Flink, automatic idleness, distributed state migration, durable checkpointing or side outputs. Native Flink integration remains outside the validated local scope.

## v0.12
Run `python3 process_lab.py`. Keyed silence-monitor oracle (explicit inclusive watermark, latest observation and one active deadline), reference-completeness gate with bounded pending queue and full retained history. No actual native timers, Flink SQL, durable state, side outputs, or distributed runtime. Rejects late events/versions under its strict fixture policy; correction and historical pruning are not implemented.

## v0.13
Run `python3 epoch_lab.py`. Single-writer SQLite oracle: separate prepare, durable decision, and publication commits; reopen resolves pending decisions and idempotently publishes completed outputs. Single database, no native distributed protocol, network failure simulation or power loss. An uncompiled native Java design was retained privately; it is not included here.

## v0.14
Run `python3 operations_lab.py`. Discrete credit-limited pipeline preserves offered record count; 729 two-tick exhaustive combinations included in one test. Multiset reconciliation detects missing/excess immutable facts even with equal totals; invalid or reset counter deltas handled. It does not benchmark native engines, collect actual native metrics, or implement durable reconciliation.

## v0.15
Run `python3 capstone.py`, `python3 -m unittest -v test_capstone test_evolution`, and the full discovery suite. The finite SQLite capstone couples contiguous synthetic progress, receipts, identities, active totals and finalized output in one transaction. Checks inject exceptions on both sides of all nine fixture commits and compare recovered outcomes against the clean result. Chapter 29 definition changes use the existing aggregate and reconciliation oracles. No native integration, distributed scaling, actual power-loss experiment or independent sink is implemented here. Identity receipts and output grow without a retention policy. Native deployment remains unverified; this educational toolkit is a pre-release.
