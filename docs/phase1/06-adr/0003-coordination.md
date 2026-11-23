# ADR 0003 — Coordination: PostgreSQL as source of truth, etcd as liveness/lease layer

**Status:** accepted (Phase 1)
**Deciders:** platform architecture
**Affects:** Phase 3, Phase 5

## Context

Sable needs two very different kinds of shared state:

1. **Durable, transactional metadata** — tenants, users, roles, index grants, the bucket
   catalog, saved searches, alert rules and history, audit. Needs joins, constraints,
   migrations, time travel via backups, and reporting SQL.
2. **Ephemeral, low-latency coordination** — node membership, heartbeats, bucket primary
   leases, leader election for the scheduler and lifecycle manager, and watch notifications.

Using one system for both is tempting but wrong in both directions: etcd is a small
key-value store with a 1.5 MB request budget and no joins; PostgreSQL advisory locks are
not a cluster-wide lease primitive with watch semantics.

## Decision

- **PostgreSQL 16** is the single source of truth for all durable state. The bucket
  catalog (`buckets`, `bucket_replicas`) lives here, so placement decisions and retention
  are ordinary transactions with CAS via `manifest_epoch`.
- **etcd 3.5** holds only:
  - `/sable/nodes/<id>` — lease-backed registration (TTL 10 s),
  - `/sable/leases/bucket/<bucket_id>` — write leases for HOT buckets (TTL 15 s),
  - `/sable/leader/{scheduler,cluster}` — singleton election,
  - `/sable/revoked/<forwarder_id>` — fast propagation of token revocation.
- **No etcd value exceeds 1 KiB.** Anything larger belongs in PostgreSQL.
- On etcd quorum loss the cluster degrades to **read-only**: searches continue from the
  catalog, ingestion is rejected at the gateway, and forwarders spool.

## Alternatives considered

1. **etcd only.** Would require reimplementing relational queries for the RBAC/alert UI
   and losing transactional consistency between a bucket's state and its replicas.
2. **PostgreSQL only (advisory locks + `LISTEN/NOTIFY`).** Simpler operations, but
   `LISTEN/NOTIFY` is not durable across reconnects, advisory locks are session-scoped and
   do not survive a network partition cleanly, and a PostgreSQL failover would drop every
   lease at once — causing a thundering-herd re-election instead of a graceful re-lease.
3. **Consul.** Equivalent capability; etcd chosen for its gRPC-native client, watch
   semantics, and alignment with the Kubernetes deployment target.
4. **Raft embedded in each service.** Reimplements etcd with more bugs and no operational
   tooling.

## Consequences

- Two stateful dependencies, but each with a narrow, documented role and separate failure
  modes. A PostgreSQL outage stops metadata writes but not in-flight searches; an etcd
  outage stops ingestion but not reads.
- A bucket's *bytes* live in S3, its *metadata* in PostgreSQL, and its *write lease* in
  etcd — three systems. The seal sequence in the storage spec is written so each step is
  idempotent and recoverable from any of the three being briefly unavailable.
- Backup story is clean: `pg_dump`/PITR for metadata, object-store versioning for bytes,
  and etcd is disposable (it rebuilds from heartbeats).

## Verification

- Chaos test `test/chaos/network_partition_test.go` partitions etcd from one indexer and
  asserts: searches still served, that indexer stops accepting writes, its HOT bucket
  lease expires, a replica promotes, and forwarders spool without data loss.
- Chaos test kills the etcd leader mid-seal and asserts the seal either completes or is
  rolled back, never half-registered.
