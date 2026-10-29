"""Fit a Kev checkpoint's temperature on long-context calibration records.

scripts/calibrate_checkpoint.py fits on kev.benchmark rows, which admit
states up to 384 tokens and so reject most cccp records. This scores the
calibration file at training_context(--max_state) on raw logits and fits
with Kev's own fit_temperature(**TEMPERATURE_FIT) -- the method every released
temperature used -- then writes it into head.pt. Argmax never changes."""

import argparse
import dataclasses
import json
import sys


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--data", required=True)
    ap.add_argument("--kev", default=".")
    ap.add_argument("--max_state", type=int, default=7552)
    a = ap.parse_args()
    sys.path.insert(0, a.kev)
    import torch
    from kev.checkpoint import LoadOptions, read_meta, write_meta
    from kev.metrics import TEMPERATURE_FIT, TEMPERATURE_FIT_METHOD, fit_temperature, nll_at_temperature
    from kev.model import training_context
    from kev.predictors import LocalPredictor
    pred = LocalPredictor(a.run, "cuda", LoadOptions(dtype=torch.bfloat16, temperature=1.0),
                          context=training_context(a.max_state))
    rows = []
    for line in open(a.data):
        if not line.strip():
            continue
        r = json.loads(line)
        (qid, q), = r["questions"].items()
        try:
            out = pred({"state": r["state"], "questions": {qid: {**q, "src": "cal"}}})
        except Exception:
            continue
        z, p = out["logits"][qid], out["probabilities"][qid]
        keys = list(z)
        src = (r.get("_meta") or {}).get("source", "?")
        rows.append({"logits": [z[k] for k in keys], "p": [p[k] for k in keys], "label": keys.index(q["label"]),
                     "variant": "clean", "source": src, "task": src})
    t = fit_temperature(rows, **TEMPERATURE_FIT)
    raw = sum(nll_at_temperature(r, 1.0) for r in rows) / len(rows)
    fit = sum(nll_at_temperature(r, t) for r in rows) / len(rows)
    meta = read_meta(a.run)
    extra = {**meta.extra, "temperature_fit": {"rows": a.data, "n": len(rows), "method": TEMPERATURE_FIT_METHOD,
                                               "max_state": a.max_state, "nll_raw": raw, "nll_fitted": fit}}
    write_meta(a.run, dataclasses.replace(meta, temperature=t, extra=extra))
    print(json.dumps({"temperature": t, "n": len(rows), "nll_raw": round(raw, 4), "nll_fitted": round(fit, 4)}))


if __name__ == "__main__":
    main()
