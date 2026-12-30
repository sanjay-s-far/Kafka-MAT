"""Opens zip files made by Utility > Consumer and checks every message in them: python3 testing/check_zip.py FILE.zip"""
import csv
import io
import json
import sys
import zipfile
from collections import Counter

csv.field_size_limit(10**9)


def rows(name, text):
    if name.endswith(".jsonl"):
        return [json.loads(line) for line in text.splitlines()]
    return json.loads(text) if name.endswith(".json") else list(csv.DictReader(io.StringIO(text, newline="")))


bad = 0
for path in sys.argv[1:]:
    with zipfile.ZipFile(path) as z:
        damaged = z.testzip()
        manifest = json.loads(z.read("manifest.json"))
        files = {n: rows(n, z.read(n).decode()) for n in z.namelist() if n != "manifest.json"}
    places = Counter((r["topic"], int(r["partition"]), int(r["offset"])) for f in files.values() for r in f)
    parts = Counter((t, p) for t, p, _ in places)
    checks = {
        "the zip is not damaged": damaged is None,
        "no message is there twice": max(places.values(), default=1) == 1,
        "every file but the last holds the full number": all(len(f) == manifest["messagesPerFile"] for f in list(files.values())[:-1]),
        "the total matches the manifest": sum(map(len, files.values())) == manifest["messages"],
        "each partition matches the manifest": parts == Counter({(p["topic"], p["partition"]): p["messages"] for p in manifest["partitions"]}),
    }
    print(f"{path}: {sum(map(len, files.values())):,} messages in {len(files)} files")
    for text, ok in checks.items():
        bad += not ok
        print("  ok    " if ok else "  WRONG ", text)
sys.exit(bad and 1)
