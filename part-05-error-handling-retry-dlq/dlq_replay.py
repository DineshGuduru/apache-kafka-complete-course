#!/usr/bin/env python3
"""File 4: DLQ Inspector (--inspect), Safe Patchable Replay (--replay --patch-file --rate), and Lab Seeder (--seed-demo)."""
import argparse
import json
import time
from confluent_kafka import Consumer, Producer, TopicPartition

BROKERS = "localhost:9092,localhost:9094,localhost:9096"
MAIN_TOPIC = "order-events"
DLQ_TOPIC = "order-events-dlq"


def headers_to_dict(raw_headers) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in (raw_headers or []):
        if v is None:
            continue
        out[k] = v.decode("utf-8", errors="replace") if isinstance(v, (bytes, bytearray)) else str(v)
    return out


def cmd_seed_demo() -> None:
    p = Producer({"bootstrap.servers": BROKERS, "acks": "all", "enable.idempotence": True})
    for i in range(1, 11):
        oid = f"ORD-{200 + i}"
        p.produce(MAIN_TOPIC, key=oid.encode(), value=json.dumps({"order_id": oid, "customer": f"u{i}", "amount": 50 + i * 10}).encode())
    # 1 Transient 503 order (fails attempt 1, auto-recovers on retry-5s)
    p.produce(MAIN_TOPIC, key=b"ORD-211", value=json.dumps({"order_id": "ORD-211", "customer": "u11", "amount": 250, "simulate_503": True}).encode())
    # 1 Permanent Poison-Pill malformed JSON (routes straight to order-events-dlq)
    p.produce(MAIN_TOPIC, key=b"ORD-212", value=b'{"order_id": "ORD-212", "amount": "BAD_JSON!!')
    p.flush(10.0)
    print("✓ Seeded 12 demo messages into order-events (10 valid, 1 transient 503 ORD-211, 1 poison pill ORD-212).")


def cmd_inspect() -> None:
    c = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": f"dlq-inspector-readonly-{int(time.time())}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    })
    md = c.list_topics(DLQ_TOPIC, timeout=5.0)
    parts = [TopicPartition(DLQ_TOPIC, pid, 0) for pid in md.topics[DLQ_TOPIC].partitions]
    c.assign(parts)
    print(f"--- INSPECTING '{DLQ_TOPIC}' (read-only, no offsets committed) ---")
    empty_polls = 0
    found = 0
    try:
        while empty_polls < 3:
            msg = c.poll(0.8)
            if msg is None:
                empty_polls += 1
                continue
            empty_polls = 0
            if msg.error():
                continue
            found += 1
            hdrs = headers_to_dict(msg.headers())
            key = (msg.key() or b"").decode("utf-8", errors="replace")
            raw = (msg.value() or b"").decode("utf-8", errors="replace")
            print(
                f"[{found}] p{msg.partition()}@{msg.offset()} key={key} | "
                f"reason={hdrs.get('error-reason')} | retry={hdrs.get('retry-count')} | "
                f"replay={hdrs.get('replay-count', '0')} | raw={raw}"
            )
    finally:
        c.close()
    print(f"--- Total DLQ records inspected: {found} ---")


def cmd_replay(patch_file: str | None, max_replays: int, rate: float) -> None:
    patches = json.load(open(patch_file, encoding="utf-8")) if patch_file else {}
    c = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": "orders-dlq-replayer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    })
    p = Producer({"bootstrap.servers": BROKERS, "acks": "all", "enable.idempotence": True})
    c.subscribe([DLQ_TOPIC])
    replayed, skipped, empty_polls = 0, 0, 0
    try:
        while empty_polls < 4:
            msg = c.poll(1.0)
            if msg is None:
                empty_polls += 1
                continue
            empty_polls = 0
            if msg.error():
                continue
            hdrs = headers_to_dict(msg.headers())
            replay_count = int(hdrs.get("replay-count", "0"))
            key_str = (msg.key() or b"").decode("utf-8", errors="replace")
            if replay_count >= max_replays:
                skipped += 1
                c.commit(msg, asynchronous=False)
                print(f"⊘ SKIPPED {key_str} (replay-count={replay_count} >= max_replays={max_replays} — boomerang loop blocked!)")
                continue
            payload = json.dumps(patches[key_str]).encode("utf-8") if key_str in patches else msg.value()
            hdrs["replayed-from-dlq"] = "true"
            hdrs["replay-count"] = str(replay_count + 1)
            hdrs["retry-count"] = "0"
            target = hdrs.get("original-topic", MAIN_TOPIC)
            ok = False

            def on_del(err, _m):
                nonlocal ok
                ok = err is None

            p.produce(target, key=msg.key(), value=payload, headers=[(k, v.encode("utf-8")) for k, v in hdrs.items()], callback=on_del)
            if p.flush(10.0) != 0 or not ok:
                raise RuntimeError(f"Replay delivery failed for {key_str}")
            c.commit(msg, asynchronous=False)
            replayed += 1
            patched_tag = " [PATCHED]" if key_str in patches else ""
            print(f"✓ REPLAYED {key_str}{patched_tag} -> {target} (replay-count={hdrs['replay-count']})")
            if rate > 0:
                time.sleep(1.0 / rate)
    finally:
        c.close()
    print(f"Done. Replayed={replayed} | Skipped={skipped}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Kafka Video 5 DLQ Inspector, Safe Replayer & Lab Seeder")
    ap.add_argument("--seed-demo", action="store_true", help="Send 12 test messages (10 valid, 1 transient 503, 1 poison pill)")
    ap.add_argument("--inspect", action="store_true", help="Read-only inspection of order-events-dlq headers & payloads")
    ap.add_argument("--replay", action="store_true", help="Replay DLQ records safely with loop guard & rate limit")
    ap.add_argument("--patch-file", default=None, help="JSON map of key -> corrected order object for immutable malformed payloads")
    ap.add_argument("--max-replays", type=int, default=1, help="Boomerang loop guard limit")
    ap.add_argument("--rate", type=float, default=50.0, help="Max replayed messages per second")
    args = ap.parse_args()
    if args.seed_demo:
        cmd_seed_demo()
    elif args.inspect:
        cmd_inspect()
    elif args.replay:
        cmd_replay(args.patch_file, args.max_replays, args.rate)
    else:
        ap.print_help()


if __name__ == "__main__":
    main()
