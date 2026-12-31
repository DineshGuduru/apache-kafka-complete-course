# Part 10 — Production Security, Monitoring (Kafka UI + Prometheus + Grafana), Outage Playbook & MirrorMaker 2

Day-2 production operations lab covering observability (**Kafka UI + Prometheus + Grafana**), zero-trust security (**TLS + SASL_SCRAM_SHA_512 + StandardAuthorizer ACLs**), partition sizing, outage triage, and multi-region disaster recovery with **MirrorMaker 2**.

## Files

- [`docker-compose.yml`](./docker-compose.yml) — Apache Kafka (KRaft `:9092`, JMX port `:9101`), Kafka UI (`http://localhost:8080`), Prometheus (`http://localhost:9090`), and Grafana (`http://localhost:3000`)
- [`prometheus.yml`](./prometheus.yml) — Prometheus scrape configuration for Kafka metrics and Prometheus self-monitoring
- [`server.properties`](./server.properties) — Production broker security reference (`SASL_SSL`, `SCRAM-SHA-512`, `StandardAuthorizer`, `allow.everyone.if.no.acl.found=false`, `super.users=User:admin`)
- [`kafka-acls.sh`](./kafka-acls.sh) — Least-privilege ACL grants for `User:orders-producer` (Write) and `User:orders-consumer` (Read + Group)
- [`mm2.properties`](./mm2.properties) — Multi-region MirrorMaker 2 disaster recovery config (`us-east -> us-west`, offset sync & checkpoints enabled, `replication.factor=3`)

## Step-by-Step Laptop Commands

```bash
# 1. Start Kafka + Kafka UI + Prometheus + Grafana
docker compose up -d

# 2. Open the observability dashboards
# - Kafka UI:   http://localhost:8080
# - Prometheus: http://localhost:9090
# - Grafana:    http://localhost:3000  (default login: admin / admin)
```

## Day-2 Production Operations Playbook

### Critical JMX Alerts (Page On-Call Immediately)
- `UnderReplicatedPartitions > 0` (sustained > 2 min): Broker degraded, network partition, or disk saturation.
- `OfflinePartitionsCount > 0` (instant SEV-1): Active leader lost with no eligible ISR; reads/writes blocked.
- `Consumer Group Lag` growing continuously: Consumer crash loop, slow downstream DB, or hot-key partition skew.
- `RequestHandlerAvgIdlePercent < 0.30`: Broker CPU / I/O threads saturated.

### Partition Sizing Formula
```text
Partitions >= max(Target_Throughput / Producer_Throughput_Per_Partition,
                  Target_Throughput / Consumer_Throughput_Per_Partition)
```
Always pick a partition count divisible by your planned consumer replica counts (e.g., `12`, `24`, `36`), and avoid over-partitioning (> 4,000 partitions/broker increases failover recovery time).

### Hot-Key Skew Mitigation
- Add a bounded random salt suffix to hot keys (e.g., `merchant-42#0`..`merchant-42#7`) when strict global ordering is not required, or isolate VIP tenants to dedicated high-throughput topics.

### MirrorMaker 2 Failover Checklist
1. Freeze producers in `us-east` (or drain in-flight traffic).
2. Verify MirrorMaker 2 `emit.checkpoints.enabled=true` and `sync.group.offsets.enabled=true` have caught up on `us-west`.
3. Point consumers to `us-west` (using translated checkpoint offsets) and resume producers against `us-west`.

---

*Disclaimer: All views, code examples, and architecture demonstrations in this repository are strictly my own personal experience and opinions.*
