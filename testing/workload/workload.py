"""Workload for the Kafka MAT test lab, built on Confluent's own client.

It is independent of Kafka MAT on purpose: what it counts is compared with what Kafka MAT shows.
Every message carries a number from 1 to N, so a lost or repeated message is noticed.
"""
import argparse
import json
import multiprocessing as mp
import os
import signal
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.schema_registry.json_schema import JSONDeserializer, JSONSerializer
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer, ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

import user_metadata_pb2 as pb

BOOTSTRAP = os.environ["BOOTSTRAP"]
REGISTRY = os.environ["REGISTRY"]
RESULTS = Path("/results")

# topic: (format, partitions, messages, consumer group, consumers)
TOPICS = {
    "Order.processing": ("json", 5, 300_000, "order-processing-service", 5),
    "user.loyalty": ("avro", 4, 100_000, "user-loyalty-service", 4),
    "user.metadata": ("protobuf", 4, 150_000, "user-metadata-service", 4),
    "payment.floating.information": ("jsonschema", 5, 250_000, "payment-information-service", 5),
    "final.check.out.status": ("text", 5, 200_000, "checkout-status-service", 5),
}


def schema_text(name):
    return Path("schemas", name).read_text()


def registry():
    return SchemaRegistryClient({"url": REGISTRY})


def pick(options, n):
    return options[n % len(options)]


def make(topic, n):
    """Key and contents of message n."""
    if topic == "Order.processing":
        return f"ORD-{n % 50_000:06d}", {"seq": n, "orderId": f"ORD-{n % 50_000:06d}", "status": pick(["CREATED", "PAID", "PACKED", "SHIPPED"], n), "items": n % 7 + 1, "total": round(n % 9000 + 0.99, 2)}
    if topic == "user.loyalty":
        return f"user-{n % 20_000}", {"seq": n, "userId": f"user-{n % 20_000}", "tier": pick(["BRONZE", "SILVER", "GOLD", "PLATINUM"], n), "points": n % 10_000, "referrer": None if n % 3 else f"user-{n % 500}"}
    if topic == "user.metadata":
        return f"user-{n % 20_000}", pb.UserMetadata(seq=n, user_id=f"user-{n % 20_000}", country=pick(["IN", "US", "DE", "GB"], n), device=pick(["ios", "android", "web"], n), marketing_consent=n % 2 == 0)
    if topic == "payment.floating.information":
        return f"PAY-{n}", {"seq": n, "paymentId": f"PAY-{n}", "amount": round(n % 5000 + 0.5, 2), "currency": pick(["INR", "USD", "EUR", "GBP"], n), "method": pick(["CARD", "UPI", "WALLET", "BANK"], n)}
    return None, f"seq={n}|order=ORD-{n % 50_000:06d}|status={pick(['CONFIRMED', 'FAILED', 'REFUNDED'], n)}"


def encoder(topic):
    kind = TOPICS[topic][0]
    ctx = SerializationContext(topic, MessageField.VALUE)
    if kind == "json":
        return lambda v: json.dumps(v, separators=(",", ":")).encode()
    if kind == "text":
        return str.encode
    if kind == "avro":
        s = AvroSerializer(registry(), schema_text("user_loyalty.avsc"))
    elif kind == "protobuf":
        s = ProtobufSerializer(pb.UserMetadata, registry(), {"use.deprecated.format": False})
    else:
        s = JSONSerializer(schema_text("payment.json"), registry())
    return lambda v: s(v, ctx)


def decoder(topic):
    """Returns the number of the message, which only works if the whole message can be decoded."""
    kind = TOPICS[topic][0]
    ctx = SerializationContext(topic, MessageField.VALUE)
    if kind == "json":
        return lambda b: json.loads(b)["seq"]
    if kind == "text":
        return lambda b: int(b.split(b"|", 1)[0][4:])
    if kind == "avro":
        d = AvroDeserializer(registry())
        return lambda b: d(b, ctx)["seq"]
    if kind == "protobuf":
        d = ProtobufDeserializer(pb.UserMetadata, {"use.deprecated.format": False})
        return lambda b: d(b, ctx).seq
    d = JSONDeserializer(schema_text("payment.json"), schema_registry_client=registry())
    return lambda b: d(b, ctx)["seq"]


def save(name, data):
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / f"{name}.json").write_text(json.dumps(data, indent=2) + "\n")
    print(json.dumps(data))


def percentiles(values):
    values.sort()
    at = lambda p: round(values[min(len(values) - 1, int(len(values) * p))], 1) if values else None
    return {"p50": at(0.5), "p95": at(0.95), "p99": at(0.99), "max": at(1)}


def ends(topic):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "lab-offsets"})
    try:
        return [c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in range(TOPICS[topic][1])]
    finally:
        c.close()


def committed(topic):
    c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": TOPICS[topic][3]})
    try:
        return [max(p.offset, 0) for p in c.committed([TopicPartition(topic, p) for p in range(TOPICS[topic][1])], timeout=10)]
    finally:
        c.close()


def setup(_):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    made = admin.create_topics([NewTopic(t, num_partitions=v[1], replication_factor=3) for t, v in TOPICS.items()])
    for topic, future in made.items():
        try:
            future.result()
            print("created", topic)
        except Exception as e:
            print(topic, e)
    r = registry()
    for topic, text, kind in [
        ("user.loyalty", schema_text("user_loyalty.avsc"), "AVRO"),
        ("user.metadata", schema_text("user_metadata.proto"), "PROTOBUF"),
        ("payment.floating.information", schema_text("payment.json"), "JSON"),
    ]:
        print("schema", topic, kind, r.register_schema(f"{topic}-value", Schema(text, kind)))
    time.sleep(2)
    # Each group starts at the beginning, so Kafka MAT sees it before the first message is read.
    for topic, (_, partitions, _, group, _) in TOPICS.items():
        c = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group})
        c.commit(offsets=[TopicPartition(topic, p, 0) for p in range(partitions)], asynchronous=False)
        c.close()
        print("group", group, "at the start of", topic)


def produce(topic, count, rate=0, seconds=0, first=1, quiet=False):
    """Sends messages, at `rate` a second if given, and waits until all of them are stored on two brokers or more."""
    encode = encoder(topic)
    failed, sizes, delays = [0], [0], []
    p = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "compression.type": "lz4", "linger.ms": 20, "queue.buffering.max.messages": 500_000})

    def report(sent):
        def done(err, _):
            if err:
                failed[0] += 1
            else:
                delays.append((time.perf_counter() - sent) * 1000)
        return done

    begin = time.perf_counter()
    n = 0
    while (n < count) if not seconds else (time.perf_counter() - begin < seconds):
        key, value = make(topic, first + n)
        data = encode(value)
        sizes[0] += len(data)
        while True:
            try:
                p.produce(topic, value=data, key=key, on_delivery=report(time.perf_counter()))
                break
            except BufferError:
                p.poll(0.05)
        n += 1
        if n % 500 == 0:
            p.poll(0)
        if rate:
            ahead = n / rate - (time.perf_counter() - begin)
            if ahead > 0.005:
                p.poll(ahead)
    left = p.flush(60)
    took = time.perf_counter() - begin
    return {
        "topic": topic, "format": TOPICS[topic][0], "sent": n, "stored": len(delays), "failed": failed[0] + left, "seconds": round(took, 3),
        "messagesPerSecond": round(n / took), "bytes": sizes[0], "averageBytes": round(sizes[0] / max(n, 1), 1), "megabytesPerSecond": round(sizes[0] / took / 1e6, 2),
        "storeDelayMs": percentiles(delays),
    }


def load(a):
    results = []
    for topic, (_, _, count, _, _) in TOPICS.items():
        if a.topic and topic != a.topic:
            continue
        r = produce(topic, a.count or count)
        r["offsets"] = {p: high for p, (_, high) in enumerate(ends(topic))}
        r["onTopic"] = sum(r["offsets"].values())
        results.append(r)
        print(json.dumps(r))
    save(a.name or "produce", results)


def member(topic, number, stop_at_end, delay_ms, seconds, out, go):
    """One consumer. Decodes every message and notes its number."""
    group = TOPICS[topic][3]
    decode = decoder(topic)
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP, "group.id": group, "client.id": f"{group}-{number}", "auto.offset.reset": "earliest",
        "auto.commit.interval.ms": 1000, "enable.partition.eof": True, "partition.assignment.strategy": "range",
    })
    running = [True]
    signal.signal(signal.SIGTERM, lambda *_: running.__setitem__(0, False))
    c.subscribe([topic])
    seen, delays, at_end, last = [], [], set(), None
    begin = time.time()
    while running[0] and not (seconds and time.time() - begin > seconds):
        m = c.poll(0.5)
        if m is None:
            if stop_at_end and at_end and len(at_end) >= len(c.assignment()):
                break
            continue
        if m.error():
            if m.error().code() == KafkaError._PARTITION_EOF:
                at_end.add(m.partition())
                if stop_at_end and len(at_end) >= len(c.assignment()):
                    break
                continue
            raise RuntimeError(m.error())
        at_end.discard(m.partition())
        seen.append(decode(m.value()))
        last = time.time()
        if len(seen) == 1:
            go.append(last)
        delays.append(last * 1000 - m.timestamp()[1])
        if delay_ms:
            time.sleep(delay_ms / 1000)
    c.close()
    out.append({"seen": seen, "last": last, "delays": delays})


def run_group(topic, consumers, stop_at_end=True, delay_ms=0, seconds=0):
    with mp.Manager() as m:
        out, go = m.list(), m.list()
        crew = [mp.Process(target=member, args=(topic, i + 1, stop_at_end, delay_ms, seconds, out, go)) for i in range(consumers)]
        for p in crew:
            p.start()
        for p in crew:
            p.join()
        out, began = list(out), min(go, default=None)
    seen = [n for o in out for n in o["seen"]]
    delays = [d for o in out for d in o["delays"]]
    took = max((o["last"] for o in out if o["last"]), default=0) - (began or 0)
    return {
        "topic": topic, "group": TOPICS[topic][3], "consumers": consumers, "read": len(seen), "different": len(set(seen)), "highest": max(seen, default=0),
        "repeated": len(seen) - len(set(seen)), "seconds": round(took, 3), "messagesPerSecond": round(len(seen) / took) if took > 0 else 0, "perConsumer": [len(o["seen"]) for o in out],
        "endToEndMs": percentiles(delays),
    }


def consume(a):
    results = []
    for topic, (_, _, _, _, crew) in TOPICS.items():
        if a.topic and topic != a.topic:
            continue
        before = sum(committed(topic))
        r = run_group(topic, a.consumers or crew, not a.seconds, a.delay_ms, a.seconds)
        r["missing"] = sum(high for _, high in ends(topic)) - before - r["different"]
        results.append(r)
        print(json.dumps(r))
    save(a.name or "consume", results)


def flow_one(topic, a, first, out):
    out.append(produce(topic, 0, rate=a.rate, seconds=a.seconds, first=first))


def flow(a):
    """All topics and groups at the same time for a while, like a shop at work. Optionally one group is slow."""
    topics = [a.topic] if a.topic else list(TOPICS)
    with mp.Manager() as m:
        sent, read = m.list(), m.list()

        def reader(topic):
            slow = topic == a.slow
            read.append(run_group(topic, a.consumers or TOPICS[topic][4], False, a.delay_ms if slow else 0, a.seconds + a.drain))

        jobs = [mp.Process(target=reader, args=(t,)) for t in topics if t != a.unread]
        for j in jobs:
            j.start()
        time.sleep(3)
        makers = [mp.Process(target=flow_one, args=(t, a, sum(h for _, h in ends(t)) + 1, sent)) for t in topics]
        for j in makers + jobs:
            if j in makers:
                j.start()
        for j in makers + jobs:
            j.join()
        save(a.name or "flow", {"rate": a.rate, "seconds": a.seconds, "produced": list(sent), "consumed": list(read)})


def lag(_):
    """Offsets straight from the brokers, to compare with Kafka MAT."""
    out = {}
    for topic, (_, _, _, group, _) in TOPICS.items():
        rows = [{"partition": p, "committed": done, "end": high} for p, (done, (_, high)) in enumerate(zip(committed(topic), ends(topic)))]
        out[topic] = {"group": group, "partitions": rows, "messages": sum(r["end"] for r in rows), "lag": sum(r["end"] - r["committed"] for r in rows)}
    print(json.dumps(out))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    s = p.add_subparsers(required=True)
    for name, run, text in [
        ("setup", setup, "create the topics, schemas and groups"),
        ("load", load, "publish each topic's messages as fast as possible"),
        ("consume", consume, "read everything that waits, or whatever arrives for --seconds, and check that nothing is missing"),
        ("flow", flow, "publish and read all topics at a steady rate"),
        ("lag", lag, "print offsets and lag straight from the brokers"),
    ]:
        c = s.add_parser(name, help=text)
        c.set_defaults(run=run)
        c.add_argument("--topic", choices=TOPICS)
        c.add_argument("--count", type=int, default=0)
        c.add_argument("--consumers", type=int, default=0)
        c.add_argument("--delay-ms", type=float, default=0, help="time each message takes, to imitate slow processing")
        c.add_argument("--seconds", type=float, default=0)
        c.add_argument("--drain", type=float, default=0, help="keep reading this long after publishing ends")
        c.add_argument("--rate", type=float, default=500, help="messages a second for each topic")
        c.add_argument("--slow", choices=TOPICS, help="topic whose group is slowed by --delay-ms")
        c.add_argument("--unread", choices=TOPICS, help="topic that nobody reads")
        c.add_argument("--name", help="file name for the results")
    a = p.parse_args()
    a.run(a)


if __name__ == "__main__":
    main()
