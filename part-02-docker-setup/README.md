# Part 2 — Install Apache Kafka Using Docker & Docker Compose (KRaft)

Video walkthrough: https://www.youtube.com/watch?v=8A11dX9bpPI

## Quick Start

```bash
docker compose up -d
docker ps
```

- Single-node KRaft broker config: [`docker-compose.yml`](./docker-compose.yml) (exposes `localhost:9092`, no ZooKeeper)
- Mac / Linux terminal commands: [`commands-mac.sh`](./commands-mac.sh)
- Windows PowerShell commands: [`commands-windows.ps1`](./commands-windows.ps1)

To stop and remove the single broker before moving to Part 4's 3-broker cluster:

```bash
docker compose down
```
