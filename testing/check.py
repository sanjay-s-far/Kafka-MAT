"""Compares what Kafka MAT says with the brokers and the database, for every topic and group of the lab.

Run with ./testing/lab.sh check, about a minute after the last message, when the counts have been stored.
"""
import json
import subprocess
import sys
import urllib.request

brokers = json.loads(sys.stdin.read().strip().splitlines()[-1])
snap = json.load(urllib.request.urlopen("http://127.0.0.1:8787/api/clusters/lab/snapshot"))
sql = "SELECT DISTINCT ON (metric) metric, value FROM kmat_metrics WHERE cluster = 'lab' AND metric ~ '^(topic.count|group.count|group.lag):' ORDER BY metric, ts DESC"
rows = subprocess.run([*sys.argv[1:], "psql", "-U", "kafka_mat", "-Atc", sql], capture_output=True, text=True, check=True).stdout
stored = {m: round(float(v)) for m, v in (line.rsplit("|", 1) for line in rows.splitlines())}

bad = 0
print(f"{'':42}{'brokers':>12}{'Kafka MAT':>12}{'database':>12}")
for topic, b in brokers.items():
    t = next(x for x in snap["topics"] if x["name"] == topic)
    g = next(x for x in snap["groups"] if x["name"] == b["group"])
    mine = {p["id"]: p for x in g["topics"] if x["topic"] == topic for p in x["partitions"]}
    for name, *values in [
        (f"written {topic}", b["messages"], sum(p["end"] for p in t["partitions"]), stored.get(f"topic.count:{topic}")),
        (f"read {g['name']}", b["messages"] - b["lag"], sum(p["committed"] for p in mine.values()), stored.get(f"group.count:{g['name']}")),
        (f"waiting {g['name']}", b["lag"], g["lag"], stored.get(f"group.lag:{g['name']}")),
    ]:
        same = len(set(values)) == 1
        bad += not same
        print(f"{name:42}" + "".join(f"{v:>12,}" if v is not None else f"{'-':>12}" for v in values), "same" if same else "DIFFERENT")
    if any(mine[p["partition"]]["committed"] != p["committed"] or mine[p["partition"]]["end"] != p["end"] for p in b["partitions"]):
        bad += 1
        print(f"  partitions of {topic} DIFFER")
sys.exit(bad and f"{bad} differences")
