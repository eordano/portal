"""Compare Kev and CLM through the same /v1/systemone choice API."""

import argparse
import json
import math
from pathlib import Path
from urllib.request import Request, urlopen

from clm_data import clm_question
from mix import canonicalize


def score_row(row, response):
    (qid, q), = row["questions"].items()
    keys = list(q["criteria"])
    probs = response["answers"][qid]["probabilities"]
    if set(probs) != set(keys) or any(not math.isfinite(float(probs[k])) or float(probs[k]) < 0 for k in keys):
        raise ValueError("invalid probability distribution")
    if abs(sum(float(probs[k]) for k in keys) - 1) > 0.01:
        raise ValueError("probabilities do not sum to one")
    label = q["label"]
    pick = max(keys, key=lambda k: probs[k])
    pmax = float(probs[pick])
    confidence = 1.0 if len(keys) == 1 else (pmax - 1 / len(keys)) / (1 - 1 / len(keys))
    return {"label": label, "pick": pick, "keys": keys,
            "p": [float(probs[k]) for k in keys], "confidence": confidence,
            "source": (row.get("_meta") or {}).get("source", "?")}


def summarize(rows):
    n = len(rows)
    if not n:
        raise ValueError("no scored rows")
    no_call = {"none", "no_tool"}
    tools = [r for r in rows if r["label"] not in no_call]
    return {"n": n, "acc": sum(r["pick"] == r["label"] for r in rows) / n,
            "nll": -sum(math.log(max(r["p"][r["keys"].index(r["label"])], 1e-12)) for r in rows) / n,
            "brier": sum(sum((p - (key == r["label"])) ** 2
                             for key, p in zip(r["keys"], r["p"])) for r in rows) / n,
            "whether": sum((r["pick"] in no_call) == (r["label"] in no_call) for r in rows) / n,
            "which_tool": sum(r["pick"] == r["label"] for r in tools) / len(tools) if tools else None,
            "tool_n": len(tools)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--provider", choices=("kev", "clm"), required=True)
    parser.add_argument("--data", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--timeout", type=float, default=30)
    args = parser.parse_args()
    scored = []
    with open(args.data) as data:
        for line in data:
            if not line.strip():
                continue
            row = canonicalize(json.loads(line))
            if args.provider == "clm":
                body = clm_question(row)
                body.pop("gold")
            else:
                body = {"state": row["state"], "questions": {
                    qid: {k: v for k, v in q.items() if k != "label"}
                    for qid, q in row["questions"].items()}}
            body["model"] = args.model
            req = Request(args.url.rstrip("/") + "/v1/systemone",
                          data=json.dumps(body).encode(),
                          headers={"Content-Type": "application/json"})
            with urlopen(req, timeout=args.timeout) as response:
                scored.append(score_row(row, json.load(response)))
    result = {"model": args.model, "provider": args.provider, "data": args.data,
              "metrics": summarize(scored), "rows": scored}
    Path(args.out).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result["metrics"]))


if __name__ == "__main__":
    main()
