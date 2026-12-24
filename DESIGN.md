# Design notes (starter; complete before submission)

## Concurrency and balance
Ledger serializes its in-memory state-changing RPC handlers on the service instance monitor. Reserve checks `balance - reserved` and increments `reserved` atomically; Commit reduces both balance and reserved; Release reduces reserved. This simple global lock favors correctness and clarity over parallelism across accounts. A per-account lock would allow unrelated accounts to proceed concurrently.

## Unknown-outcome timeout (F5)
Current implementation returns UNAVAILABLE when Reserve's result is unknown, but does not run reconciliation. Therefore F5 is NOT guaranteed yet. A production-grade approach needs a durable Intake pending record and deterministic Ledger idempotency key, then retry/query reconciliation until a definitive reservation outcome is known before exposing ACCEPTED/REJECTED. Worst case client waits/retries while operation is unresolved. This is a known gap.

## Events and backpressure
Current code retains tenant event history in memory and broadcasts to live observers. It does not yet implement bounded queues or atomic replay/live registration; slow consumer handling and gapless replay require a per-tenant sequenced event log and bounded subscriber queue with explicit overflow/disconnect policy. F6/F7 remain incomplete.

## Threading
grpc-java owns RPC dispatch threads; Spring Boot owns embedded Tomcat threads. Current service state is protected by synchronization. At 10x load, measure first, then use per-account synchronization and bounded event publisher queues.

## Contract issues / assumptions
- Seed CSV path is configurable; tenant and account form the account key.
- Reservation IDs are generated UUIDs.
- All amounts use int64 minor units.
- The supplied frozen protos are copied byte-for-byte.

## One more week
Complete timeout reconciliation, exact idempotency fingerprints and durable storage, event replay/backpressure, JSON structured logs, integration/concurrency/fault tests, load tool and measured run, then document contract edge cases.
