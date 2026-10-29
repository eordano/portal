"""Portal-router view of a kev.benchmark run: overall accuracy, the
whether-to-call decision (none vs any tool), which-tool accuracy on turns
that did call one, and the always-none floor."""

import json
import sys


def score(run, data=None, forced=None):
    rows = [r for l in open(f"{run}/predictions.jsonl") for r in json.loads(l)["rows"]]
    if data is not None:
        flags = [json.loads(l).get("forced", False) for l in open(data) if l.strip()]
        rows = [r for r in rows if flags[int(r["id"].rsplit("/", 1)[1])] == forced]
    if not rows:
        return {"n": 0}, []
    n = len(rows)
    gold = [r["keys"][r["label"]] for r in rows]
    pred = [r["keys"][max(range(len(r["p"])), key=r["p"].__getitem__)] for r in rows]
    conf = [max(r["p"]) for r in rows]
    acc = sum(g == p for g, p in zip(gold, pred)) / n
    whether = sum((g == "none") == (p == "none") for g, p in zip(gold, pred)) / n
    tooled = [(g, p) for g, p in zip(gold, pred) if g != "none"]
    which = sum(g == p for g, p in tooled) / len(tooled) if tooled else float("nan")
    floor = gold.count("none") / n
    hi = [(g == p) for g, p, c in zip(gold, pred, conf) if c >= 0.8]
    out = {"n": n, "acc": round(acc, 3), "whether": round(whether, 3),
           "which_tool": round(which, 3), "n_tool": len(tooled), "always_none": round(floor, 3),
           "p>=0.8": f"{len(hi)}/{n} at {sum(hi) / len(hi):.3f}" if hi else "0"}
    misses = sorted({f"{g}->{p}" for g, p in zip(gold, pred) if g != p})
    return out, misses


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        run, _, data = arg.partition(":")
        for forced in ([None] if not data else [False, True]):
            out, misses = score(run, data or None, forced)
            print(run + ("" if forced is None else " forced" if forced else " unforced"), out)
            print("  misses:", ", ".join(misses))
