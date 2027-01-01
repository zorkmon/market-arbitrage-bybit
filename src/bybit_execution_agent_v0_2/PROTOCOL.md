# Scanner ↔ execution-agent protocol

The legacy file bridge and one-shot executor remain in `binance_rest_triangle_purchase_v0_1`
for reference and rollback comparison. They are not a fallback for this protocol.

## Startup, handshake and idle-only heartbeat

```mermaid
sequenceDiagram
    participant S as Scanner
    participant E as Execution agent
    S->>E: HELLO(seq, scanner_id, environment, UTC)
    E-->>S: READY(seq, agent_id, environment, UTC)
    S->>E: TEST(seq, correlation_id, UTC)
    E-->>S: TEST_ACK(seq, agent_id, UTC)
    Note over S,E: Normal messages reset the idle timer
    Note over S,E: Only after an idle interval
    S->>E: HEARTBEAT(seq, heartbeat_seq, UTC)
    E-->>S: HEARTBEAT_ACK(seq, heartbeat_seq, UTC)
```

## Accepted opportunity

```mermaid
sequenceDiagram
    participant M as Binance WebSocket market data
    participant S as Scanner
    participant C as Scanner route cache
    participant E as Selected execution agent
    participant I as Agent ID cache
    participant R as Binance REST depth
    M->>S: bookTicker/depth updates
    S->>S: Existing scanner gates 1–3
    S->>E: OPPORTUNITY(seq, opportunity_id, sent UTC, expires UTC, payload)
    E->>I: Atomically reserve opportunity_id
    I-->>E: Reserved
    E-->>S: ACK ACCEPTED(seq, opportunity_id, agent_id, UTC)
    S->>C: Store opportunity_id → agent_id → ACK seq/time
    E->>R: Existing parallel REST depth gate
    R-->>E: Three fresh order books
    E->>E: Existing quantity/slippage/fee/rules/profit logic
    E-->>S: RESULT(seq, opportunity_id, PASS/FAIL, timings, UTC)
```

## Multiple agents, busy rejection and no stale queue

```mermaid
sequenceDiagram
    participant S as Scanner pool
    participant E1 as Executor 1
    participant E2 as Executor 2
    S->>E1: OPPORTUNITY A
    E1-->>S: ACK REJECTED EXECUTOR_BUSY
    S->>E2: OPPORTUNITY A
    E2-->>S: ACK ACCEPTED(agent_id=executor-2)
    Note over S,E2: Scanner must never send A to another agent after ACCEPTED
    Note over S,E2: ACK timeout is ambiguous: fail closed, do not reroute
```

## Duplicate and unavailable paths

```mermaid
sequenceDiagram
    participant S as Scanner
    participant E as Execution agent
    S->>E: OPPORTUNITY A
    E-->>S: ACK ACCEPTED A
    S->>E: OPPORTUNITY A (duplicate)
    E-->>S: ACK REJECTED DUPLICATE_OPPORTUNITY
    E-xS: Connection unavailable
    Note over S: Record EXECUTOR_UNAVAILABLE
    Note over S: No file fallback and no delayed execution
```

## Reconciliation invariant

For every accepted opportunity, the following must match exactly:

`scanner route cache opportunity_id + execution_agent_id`

`=`

`agent accepted-ID cache opportunity_id + configured agent_id`

Any mismatch is a sanity-test failure and blocks promotion.

Transport TTL is independent from REST-book freshness. The agent rejects an
expired envelope as `MESSAGE_EXPIRED` before ID reservation or business logic.
