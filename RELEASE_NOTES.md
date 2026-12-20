# v0.21.0-rc.1

First proposed public pre-release of the BOOK74 companion; MIT license approved
by the author on 2026-12-20. Preserves the v0.21.0 reader candidate Python code,
test suite and deterministic expected-output fixtures.

Scope: 15 local teaching demonstrations covering time, watermarks, window
membership, state, recovery, joins, delivery boundaries and real-time analytics.
Real local SQLite transactions and isolated subprocess interruption tests are
included. Verification: on Linux, Python 3.12, run `python3 verify_release.py`.
Expected 15 exact-output demos and 325 unit tests; see actual validation evidence.

Native Kafka/Flink deployment, distributed failover, production performance and
Windows/macOS full-suite verification are not established. This is deliberately
a pre-release, not a production stream processing engine. Do not use the fault
laboratories against production resources.
