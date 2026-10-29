"""Score a Kev checkpoint on tool-routing records at a long context.

kev.benchmark scores at Kev's 384-token training state; cccp records carry up
to 7,552, so this builds the predictor with training_context(--max_state) and
reports overall accuracy, whether-to-call (none vs any tool), which-tool on
the turns that called one, and the share answered at p >= 0.8 with its
accuracy -- per _meta.source and overall. "none" and "no_tool" are both the
no-call option. Writes <out>.json with the metrics and per-record picks."""

import argparse
import json
import sys
from collections import defaultdict

NO_CALL = {"none", "no_tool"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--data", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--kev", default=".")
    ap.add_argument("--max_state", type=int, default=7552)
    ap.add_argument("--dtype", default="bf16", choices=["bf16", "fp32"])
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    sys.path.insert(0, a.kev)
    import torch
    from kev.checkpoint import LoadOptions
    from kev.model import training_context
    from kev.predictors import LocalPredictor
    pred = LocalPredictor(a.run, "cuda", LoadOptions(dtype=torch.bfloat16 if a.dtype == "bf16" else torch.float32),
                          context=training_context(a.max_state))
    rows = [json.loads(l) for l in open(a.data) if l.strip()]
    if a.limit:
        rows = rows[:a.limit]
    picks, by = [], defaultdict(list)
    for r in rows:
        (qid, q), = r["questions"].items()
        try:
            p = pred({"state": r["state"], "questions": {qid: {**q, "src": q.get("src", "eval")}}})["probabilities"][qid]
        except Exception as e:
            picks.append({"error": str(e)[:200]})
            continue
        choice = max(p, key=p.get)
        rec = {"source": (r.get("_meta") or {}).get("source", "?"), "label": q["label"], "pick": choice, "p": p[choice]}
        picks.append(rec)
        by[rec["source"]].append(rec)
        by["all"].append(rec)

    def metrics(rs):
        n = len(rs)
        tool = [x for x in rs if x["label"] not in NO_CALL]
        hi = [x for x in rs if x["p"] >= 0.8]
        return {"n": n, "acc": round(sum(x["pick"] == x["label"] for x in rs) / n, 4),
                "whether": round(sum((x["pick"] in NO_CALL) == (x["label"] in NO_CALL) for x in rs) / n, 4),
                "which_tool": round(sum(x["pick"] == x["label"] for x in tool) / len(tool), 4) if tool else None,
                "tool_n": len(tool), "p>=0.8": round(len(hi) / n, 3),
                "acc@p>=0.8": round(sum(x["pick"] == x["label"] for x in hi) / len(hi), 4) if hi else None}
    out = {"run": a.run, "data": a.data, "max_state": a.max_state, "dtype": a.dtype,
           "errors": sum("error" in x for x in picks), "metrics": {k: metrics(v) for k, v in sorted(by.items())}}
    json.dump({**out, "picks": picks}, open(a.out + ".json", "w"))
    print(json.dumps(out))


if __name__ == "__main__":
    main()
