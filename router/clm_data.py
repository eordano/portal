"""Convert labeled System One JSONL into CLM's local typed-choice parquet data."""

import argparse
import hashlib
import json
from pathlib import Path

from mix import canonicalize


def clm_question(row):
    """Match Portal's CLM request: CLM embeds descriptions, not option keys."""
    row = canonicalize(row)
    questions = row.get("questions") or {}
    if len(questions) != 1 or "tool" not in questions:
        raise ValueError("expected one tool question")
    q = questions["tool"]
    if q.get("type") != "choice":
        raise ValueError("expected a tool choice")
    label, criteria = q.get("label"), q.get("criteria")
    if not isinstance(criteria, dict) or label not in criteria:
        raise ValueError("label missing from criteria")
    options = {key: f"{key}: {desc}" if desc else key
               for key, desc in criteria.items()}
    question = {"type": "choice", "instructions": q["instructions"],
                "criteria": options}
    return {"state": row["state"], "questions": {"tool": question},
            "gold": {"tool": {"label": label}}}


def convert_rows(path):
    rows, seen = [], {}
    with open(path) as source:
        for line_no, line in enumerate(source, 1):
            if not line.strip():
                continue
            try:
                item = clm_question(json.loads(line))
            except (KeyError, ValueError, TypeError) as exc:
                raise ValueError(f"{path}:{line_no}: {exc}") from exc
            identity = json.dumps((item["state"], item["questions"]),
                                  ensure_ascii=False, sort_keys=True)
            digest = hashlib.sha256(identity.encode()).hexdigest()
            if digest in seen and seen[digest] != item["gold"]:
                raise ValueError(f"{path}:{line_no}: conflicting labels for one decision")
            if digest in seen:
                continue
            seen[digest] = item["gold"]
            rows.append({"id": digest, "workflow": "all", "state": item["state"],
                         "questions": json.dumps(item["questions"], ensure_ascii=False),
                         "gold": json.dumps(item["gold"], ensure_ascii=False)})
    return rows, set(seen)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train", required=True)
    parser.add_argument("--test", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    train, train_ids = convert_rows(args.train)
    test, test_ids = convert_rows(args.test)
    overlap = train_ids & test_ids
    if overlap:
        raise SystemExit(f"train/test overlap: {len(overlap)} identical decisions")
    if len(train) < 2 or not test:
        raise SystemExit("need at least two training and one test decision")
    import pyarrow as pa
    import pyarrow.parquet as pq
    dest = Path(args.out) / "all"
    dest.mkdir(parents=True, exist_ok=True)
    for split, rows in (("train", train), ("test", test)):
        pq.write_table(pa.Table.from_pylist(rows), dest / f"{split}-000.parquet")
        print(f"{split}: {len(rows)} -> {dest / (split + '-000.parquet')}")


if __name__ == "__main__":
    main()
