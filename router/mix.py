"""Build one Kev training mix from several record files.

Each --source is PATH[:CAP]; CAP samples that many records by --seed. From
every source --holdout records (a fraction below 1, a count above) are set
aside for the temperature fit, plus any whole --calibration files, so the
fitted temperature sees the mix it serves. Tool-choice questions use the
same no-call key and instructions as Portal's System One request."""

import argparse
import json
import random


ROUTER_INSTRUCTIONS = ("A voice assistant just heard the user's latest message. "
                       "Which tool should it call first to handle it? Choose none "
                       "if it should just answer.")
ROUTER_NONE_DESC = "No tool: answer or chat directly from what is already known."
NO_CALL = {"none", "no_tool"}


def canonicalize(row):
    q = row.get("questions", {}).get("tool")
    if not isinstance(q, dict) or q.get("type") != "choice":
        return row
    criteria = q.get("criteria")
    if not isinstance(criteria, dict) or not NO_CALL.intersection(criteria):
        return row
    q["criteria"] = {"none": ROUTER_NONE_DESC,
                     **{k: v for k, v in criteria.items() if k not in NO_CALL}}
    q["instructions"] = ROUTER_INSTRUCTIONS
    if q.get("label") in NO_CALL:
        q["label"] = "none"
    return row


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", action="append", required=True, help="PATH[:CAP]")
    ap.add_argument("--calibration", action="append", default=[], help="files that go to calibration whole")
    ap.add_argument("--holdout", type=float, default=0.03)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    train, cal = [], []
    for spec in a.source:
        path, _, cap = spec.partition(":")
        rows = [canonicalize(json.loads(l)) for l in open(path) if l.strip()]
        rng.shuffle(rows)
        if cap:
            rows = rows[:int(cap)]
        k = int(a.holdout) if a.holdout >= 1 else round(len(rows) * a.holdout)
        cal += rows[:k]
        train += rows[k:]
        print(f"{path}: {len(rows) - k} train, {k} calibration")
    for path in a.calibration:
        cal += [canonicalize(json.loads(l)) for l in open(path) if l.strip()]
    for name, rows in (("train", train), ("calibration", cal)):
        rng.shuffle(rows)
        with open(f"{a.out}/{name}.jsonl", "w") as o:
            o.writelines(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
        print(name, len(rows))


if __name__ == "__main__":
    main()
