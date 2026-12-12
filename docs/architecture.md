# Architecture and contracts

[Return to README](../README.md)

## Two processing paths

```mermaid
flowchart TD
    CSV[15,000 frozen source events] --> Plan[14,934 scenario events]
    Plan --> Producer[Two publication sessions]
    Producer --> Kafka[14,937 acknowledged messages]
    Kafka --> Bronze[14,937 raw Bronze records]
    Bronze --> Silver[14,934 unique Silver records]
    Bronze --> Q[2 invalid quarantine records]
    Bronze --> Dup[1 duplicate excluded]
    Silver --> Gold[6,980 Gold rows]
    Gold --> Score[25,920 score observations]
    Score --> Alert[290 all-scope alerts]
    Silver --> Cloud[Typed bounded Delta snapshot]
    Gold --> Cloud
    Bronze --> Cloud
```

The source event grain is one synthetic order event. Kafka keys are order IDs and receipts record partition, offset and digest. The producer uses acknowledgements and explicit metadata validation; the two-partition historical scenario is processed in controlled stages with native persistent checkpoint state. Raw Bronze retains malformed messages for audit. Silver validates the nineteen-field event envelope, including genuine integer quantity (booleans rejected), currency representations, event timestamp and allowed domains. Duplicate keys use `(replay_run_id, event_id)`; finite historical deduplication is not claimed as unbounded streaming state.

The Gold grain is `(window_start, scope)`. Each valid event contributes to ALL and one regional scope. Seven additive integer metrics are computed: valid, successful and failed orders; quantity; total, successful and failed value in paise. All/region totals reconcile separately. Empty, unknown and incomplete windows are distinguished by coverage for scoring; the 25,920 score grid rows are not all physical nonempty Gold rows.

## Live path and lifecycle

```mermaid
stateDiagram-v2
    [*] --> Armed: launcher initializes
    Armed --> Running: Start
    Running --> Paused: Pause
    Paused --> Running: Resume same run
    Running --> Draining: Stop
    Paused --> Draining: Stop
    Draining --> Stopped: acknowledged offsets drained
    Stopped --> Armed: Restart new run
    Stopped --> [*]: Close launcher
```

The bounded run reads the frozen historical plan subset. Continuous generation uses source templates with unique identities and an accelerated event clock. Both consume real Kafka data through Spark micro-batches and use incremental driver-side validation, aggregation and publication. This live adapter is separate from the full historical Parquet Medallion path. Atomic JSON snapshots carry cumulative metrics, finalized windows, stable alert identities and observation evidence. The dashboard reads snapshots using a five-second fragment refresh. Online analytical state is bounded; disk evidence, Kafka retention and checkpoints still require an operational retention policy. The continuous producer has a 999,999-event safety cap and exclusive partition ownership assumptions.

The launcher owns its own Spark container, runs Docker operations as root inside the existing WSL distribution, and leaves shared Kafka running. It rejects an unfinished/failed prior run, stale control requests and duplicate launchers. Local services are loopback-oriented; Kafka internal traffic is plaintext. Do not expose these services to untrusted networks.
