"""Summarize kev.benchmark runs in Kev's standard metrics plus System One confidence.

Reads <dir>/report.json and rows.json for each run directory given. Kev's own
headline metrics come straight from report.json ("clean": acc, nll, brier,
ece, confident_error_rate, coverage_at_5pct_error, aurc). Thresholds are
applied to System One's confidence, the field a /v1/systemone client sees:
(p_max - 1/K) / (1 - 1/K) for a K-option choice (1 when K = 1). Tool-routing
runs also split whether-to-call (none/no_tool vs any tool) from which-tool."""

import json
import sys
from pathlib import Path

HEADLINE = ("n", "acc", "nll", "brier", "ece", "confident_error_rate", "coverage_at_5pct_error", "aurc")
THRESHOLDS = (0.5, 0.8, 0.9)
NO_CALL = {"none", "no_tool"}


def s1_confidence(p):
    k = len(p)
    return 1.0 if k == 1 else (max(p) - 1 / k) / (1 - 1 / k)


def summarize(run):
    report = json.loads((run / "report.json").read_text())
    rows = json.loads((run / "rows.json").read_text())
    out = {k: report["clean"].get(k) for k in HEADLINE}
    out["rejected"] = report["coverage"]["rejected_records"]
    for t in THRESHOLDS:
        kept = [r for r in rows if s1_confidence(r["p"]) >= t]
        out[f"s1conf>={t}"] = {"coverage": round(len(kept) / len(rows), 3),
                               "acc": round(sum(max(range(len(r["p"])), key=r["p"].__getitem__) == r["label"] for r in kept) / len(kept), 4) if kept else None}
    if any(set(r.get("keys") or []) & NO_CALL for r in rows):
        pick = lambda r: r["keys"][max(range(len(r["p"])), key=r["p"].__getitem__)]
        gold = lambda r: r["keys"][r["label"]]
        tool = [r for r in rows if gold(r) not in NO_CALL]
        out["whether"] = round(sum((pick(r) in NO_CALL) == (gold(r) in NO_CALL) for r in rows) / len(rows), 4)
        out["which_tool"] = round(sum(pick(r) == gold(r) for r in tool) / len(tool), 4) if tool else None
    return out


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        print(json.dumps({"run": Path(arg).name, **summarize(Path(arg))}))
