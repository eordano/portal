"""Split synthetic records into train / calibration / development, stratified
by label, and stamp the real decisions' conversation as their group so no
conversation is scored on both sides of anything."""

import argparse
import collections
import json
import random


def load(path):
    return [json.loads(l) for l in open(path) if l.strip()]


def write(path, rows):
    with open(path, "w") as o:
        for r in rows:
            r = {k: v for k, v in r.items() if k not in ("conv", "ts", "source")}
            o.write(json.dumps(r, ensure_ascii=False) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--synth", nargs="+", default=["synth.jsonl"])
    ap.add_argument("--real", default="real.jsonl")
    ap.add_argument("--out", default="data")
    ap.add_argument("--cal", type=float, default=0.15)
    ap.add_argument("--dev", type=float, default=0.15)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    seen, synth = set(), []
    for p in a.synth:
        for r in load(p):
            if r["state"] not in seen:
                seen.add(r["state"])
                synth.append(r)
    by = collections.defaultdict(list)
    for r in synth:
        by[r["questions"]["tool"]["label"]].append(r)
    parts = {"train": [], "calibration": [], "development": []}
    for rows in by.values():
        rng.shuffle(rows)
        nc, nd = round(len(rows) * a.cal), round(len(rows) * a.dev)
        parts["calibration"] += rows[:nc]
        parts["development"] += rows[nc:nc + nd]
        parts["train"] += rows[nc + nd:]
    import os
    os.makedirs(a.out, exist_ok=True)
    for name, rows in parts.items():
        rng.shuffle(rows)
        for i, r in enumerate(rows):
            r["_meta"] = {"group_id": f"synth/{name}/{i}"}
        write(f"{a.out}/{name}.jsonl", rows)
    real = load(a.real)
    for r in real:
        r["_meta"] = {"group_id": "real/" + r["conv"]}
    write(f"{a.out}/real.jsonl", real)
    print({k: len(v) for k, v in parts.items()}, "real", len(real))


if __name__ == "__main__":
    main()
