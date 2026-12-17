The biggest architectural difference is that Kine implements an etcd compatibility layer over a SQL event log, while Dovetail implements a revision-coordinated MVCC datastore backed by SQL.

Even if Kine only supported PostgreSQL, these would still be substantially different architectures.

I compared the current Dovetail checkout (86dcd17) against upstream Kine (https://github.com/k3s-io/kine/tree/6083c49bef4974085f93696bb80e4dc0afaa9de7) (6083c49) because ~/kine wasn't present in this environment.

## 1. Architectural overview

Kine

             etcd gRPC API
                   │
          Compatibility layer
                   │
          Log-structured store
                   │
                SQLLog
                   │
             SQL dialect
                   │
              Database
             ┌─────────┐
             │  kine   │
             └─────────┘

Dovetail

                etcd gRPC API
                      │
            ┌─────────┴─────────┐
            │                   │
       Reads / Watches      Mutations
            │                   │
            │             Ready leader
            │                   │
            │           Revision coordinator
            │                   │
            │           Transaction engine
            │                   │
            └─────────┬─────────┘
                      │
                 PostgreSQL
          ┌───────────┼───────────┐
          │           │           │
       Events    Latest index   Leases
          │                       │
          └──── Revision state ───┘

Kine delegates much of its ordering and concurrency control to the database. Dovetail explicitly manages those concerns at the application layer, with PostgreSQL enforcing durability and fencing.

## 2. Side-by-side comparison

| Architectural concern | Kine | Dovetail |
|---|---|---|
| Storage model | Single log-structured table | Event history plus materialized latest-key index |
| Revision allocation | Database-generated IDs | Application-managed revision allocator |
| Revision visibility | Derived from database rows | Explicit published revision boundary |
| Write coordination | Independent SQL writers | Fenced leader coordinating writes |
| Concurrency control | Optimistic inserts and unique constraints | Coordinated transaction execution and database guards |
| Transactions | Recognized Kubernetes transaction patterns | General multi-operation and nested transactions |
| Watch delivery | Shared SQL polling and broadcasting | Shared event tailer, publication tracking and historical replay |
| Revision gaps | Detect, retry, fill or skip | Explicitly track completion and abandonment |
| Leases | TTL-based emulation | Persistent lease objects and key associations |
| Compaction | SQL log cleanup | Logical compaction followed by physical reclamation |
| Multi-instance HA | Database-mediated coordination | Explicit leadership, forwarding and fenced takeover |
| Storage optimization | Generic SQL dialect abstraction | Specialized read, write and maintenance paths |
| Primary design target | Kubernetes storage compatibility | Broader etcd storage semantics |

## 3. Revision management is the fundamental difference

This is arguably Dovetail's most important architectural distinction.

### Kine

Kine uses the database-generated row ID as the revision.

Consider two concurrent transactions.

Writer A obtains revision 41
Writer B obtains revision 42

Writer B commits
Writer A is still executing

The database can now contain revision 42 while revision 41 is absent.

Kine's watch polling logic explicitly handles this situation. It detects missing revisions, retries, attempts to insert filler records, and can eventually skip gaps.

This introduces complexity around distinguishing delayed transactions from abandoned revisions.

Kine SQLLog implementation (https://github.com/k3s-io/kine/blob/6083c49bef4974085f93696bb80e4dc0afaa9de7/pkg/logstructured/sqllog/sql.go#L549-L730)

### Dovetail

Dovetail separates three concepts.

- Allocated revision — a writer has received a revision.
- Committed revision — the database transaction has completed.
- Published revision — the revision is safe for clients to observe.

Using the same example:

Revision       40         41         42
Status      Committed   In-flight  Committed
                ▲
          Visible boundary

Revision       40         41         42
Status      Committed   Committed  Committed
                                      ▲
                                Visible boundary

Dovetail can execute writes concurrently while withholding publication until earlier revisions have been resolved.

This gives Dovetail an explicit mechanism for ensuring that the contents of an already published revision cannot subsequently change.

It also introduces a trade-off. A slow earlier transaction can delay publication of later completed transactions.

See Revision consistency and fencing.

## 4. Storage engine

### Kine

Kine's core schema is approximately:

kine (
    id,
    name,
    created,
    deleted,
    create_revision,
    prev_revision,
    lease,
    value,
    old_value
)

Every mutation appends another row. Current state is determined by finding the latest applicable row for each key.

A unique constraint on (name, prev_revision) provides optimistic concurrency control by preventing competing successors to the same version.

Kine PostgreSQL schema (https://github.com/k3s-io/kine/blob/6083c49bef4974085f93696bb80e4dc0afaa9de7/pkg/drivers/pgsql/pgsql.go#L37-L55)

### Dovetail

Dovetail separates storage responsibilities.

| Table | Responsibility |
|---|---|
| kv_events | Immutable versions, values and tombstones |
| kv_latest | Current key metadata and event references |
| kv_leases | Lease identity, TTL and expiration |
| kv_key_leases | Key-to-lease associations |
| kv_compaction | Logical history boundary |
| watch_registry_ack | Compaction coordination between instances |
| Revision metadata tables | Ownership, fencing and revision reservations |

A write atomically inserts an event and updates the latest-key index.

This separation allows Dovetail to optimize current-state queries independently of historical queries. It also allows metadata-only operations to avoid fetching values.

The cost is additional write amplification, schema complexity and maintenance responsibilities.

See Dovetail data model.

## 5. Transaction semantics

This is probably the most significant client-facing difference.

Kine recognizes specific etcd transaction shapes and translates them into backend operations such as create, update and delete.

Its transaction handler effectively follows this pattern:

if isCreate(txn) {
    return create(...)
}
if isDelete(txn) {
    return delete(...)
}
if isUpdate(txn) {
    return update(...)
}

Kine LimitedServer (https://github.com/k3s-io/kine/blob/6083c49bef4974085f93696bb80e4dc0afaa9de7/pkg/server/limited.go)

Dovetail has a substantially more general transaction execution engine.

For example, Dovetail can express:

IF
    version("/a") == 3
    AND value("/b") == "ready"
THEN
    PUT "/a" = "updated"
    PUT "/c" = "created"
    DELETE "/d"
ELSE
    RANGE "/a"
    RANGE "/b"

All three successful mutations share a single revision.

Dovetail also supports nested transactions, multiple comparison targets and mutations in failure branches.

That difference is reflected directly in the storage design. Dovetail supports multiple events per revision, ordered by (revision, event_id). Kine's SQL log fundamentally associates a revision with an individual log row.

See Dovetail transactions and transaction handlers.

## 6. High availability and horizontal scaling

### Kine

  Kine A       Kine B       Kine C
     │            │            │
     └────────────┼────────────┘
                  │
              Database

Multiple Kine instances can independently perform writes against the same database. The database provides the shared coordination mechanism.

### Dovetail

  Dovetail A          Dovetail B
    Leader              Follower
       │◄── forwarded writes ──┤
       │                       │
       │                 Reads / Watches
       │                       │
       └───────────┬───────────┘
                   │
               PostgreSQL

Dovetail explicitly implements:

- Leader election and ownership claims
- Epoch-based fencing
- Revision block reservations
- Internal gRPC forwarding
- Leadership takeover and recovery
- Protection against stale writers

A new leader establishes a database-enforced barrier that prevents the previous leader from subsequently committing writes into a retired revision range.

Dovetail does not implement Raft. PostgreSQL remains the durable authority.

The trade-off is that Dovetail introduces a write coordination point and a leadership failover path. Kine has a simpler application-tier availability model.

See Dovetail architecture overview and revision fencing.

## 7. Watch architecture

Both systems share database event readers across subscriptions. The distinction is how they establish ordering and manage delivery.

| Capability | Kine | Dovetail |
|---|---|---|
| Shared event reader | Yes | Yes |
| Historical replay | Yes | Yes |
| In-memory fan-out | Yes | Yes |
| Explicit published revision boundary | No | Yes |
| Multiple events per revision | No | Yes |
| Dedicated replay admission and backpressure | More limited | Yes |
| Revision-aware delivery boundaries | Sequential log processing | Explicit revision grouping |
| Cross-instance compaction progress tracking | Different SQL-based mechanism | Explicit acknowledgements |

Kine's watch implementation has to reconcile database insertion order with commit visibility.

Dovetail establishes the safe visibility boundary upstream of watch delivery. Its watch system consumes that boundary.

Relevant implementations:

- Kine SQLLog (https://github.com/k3s-io/kine/blob/6083c49bef4974085f93696bb80e4dc0afaa9de7/pkg/logstructured/sqllog/sql.go)
- Dovetail watch tailer
- Dovetail watch frontier
- Dovetail replay admission

## 8. Lease implementation

Kine's lease implementation is particularly illustrative of the different design goals.

Its LeaseGrant returns the requested TTL as the lease ID. A background TTL worker handles expiration. Operations such as keepalive and revoke are unimplemented in its gRPC lease handler.

Kine lease implementation (https://github.com/k3s-io/kine/blob/6083c49bef4974085f93696bb80e4dc0afaa9de7/pkg/server/lease.go)

Dovetail treats leases as first-class persistent objects.

It supports:

- Independent lease identities
- Multiple keys attached to a lease
- Keepalive streams
- Explicit revocation
- Remaining TTL queries
- Lease enumeration
- Atomic deletion of attached keys at a shared revision

See Dovetail leases.

This makes Dovetail applicable to a broader set of etcd clients that use leases for coordination and ephemeral state.

## 9. Performance philosophy

The architectural differences suggest different performance characteristics.

| Workload | Potential architectural advantage |
|---|---|
| Simple, low-volume writes | Kine's shorter coordination path |
| Large current-state range queries | Dovetail's latest-key index |
| Large key histories | Dovetail's separation of current state and history |
| Concurrent write throughput | Depends on coordination, batching and database contention |
| Multi-key atomic operations | Dovetail |
| High watch fan-out | Dovetail's specialized delivery infrastructure |
| Large-scale history reclamation | Dovetail's partition retirement capabilities |
| Application-tier simplicity | Kine |
| Operational simplicity | Kine |

These are architectural expectations. Establishing actual performance superiority would require equivalent benchmarks.

## 10. Where Dovetail sits relative to etcd

I would characterize the three systems this way.

|  | Kine | Dovetail | etcd |
|---|---|---|---|
| Kubernetes storage compatibility | Yes | Yes | Native |
| General MVCC transaction engine | Limited | Yes | Yes |
| Explicit revision coordination | Database-derived | Application-managed | Raft/MVCC-managed |
| Persistent lease management | Limited | Yes | Yes |
| Application-level leadership | No requirement | Yes | Yes |
| Distributed consensus | External database | External database | Raft |
| Storage engine | SQL log | Specialized SQL MVCC | bbolt |
| Full etcd API | No | No | Yes |

## My assessment

Dovetail is architecturally closer to an etcd storage-engine reimplementation using PostgreSQL for durability and coordination than it is to a PostgreSQL-specific fork of Kine.

The three strongest differentiators are:

1. Explicit revision publication and fencing, which address ordering and consistency across concurrent transactions and leader failures.
2. A general-purpose MVCC transaction engine, which enables multi-key atomic operations and richer etcd semantics.
3. Separation of current state, historical events and lease state, which enables independent optimization of those workloads.

Kine's strongest advantage is simplicity. Dovetail takes on considerably more distributed systems complexity to provide stronger control over revision visibility, richer transaction semantics and more specialized storage behavior.

That complexity is also Dovetail's biggest engineering liability. Its revision coordinator, fencing protocol and leadership recovery must all remain correct under failure for those architectural benefits to hold.
