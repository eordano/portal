"""Serving cost of a router checkpoint: load it the way kev.serve does and time
the real routing requests, reporting latency and the memory it holds."""

import argparse
import json
import resource
import statistics
import sys
import time
from dataclasses import replace

sys.path.insert(0, "kev")
import torch  # noqa: E402

from kev.checkpoint import Checkpoint, LoadOptions  # noqa: E402
from kev.api import SystemOneRequest, to_record  # noqa: E402
from kev.serve import Server  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", required=True)
    ap.add_argument("--data", default="real.jsonl")
    ap.add_argument("--device", default="cuda")
    ap.add_argument("--dtype", default="bf16")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--n", type=int, default=30)
    a = ap.parse_args()
    torch.set_num_threads(a.threads)
    if a.device == "cpu":
        import importlib.util
        if importlib.util.find_spec("fla") is not None:
            sys.exit("fla is installed: on CPU its Triton kernels fail; use the .venv-cpu from setup.sh cpu")
    opts = replace(LoadOptions.from_env(), dtype=torch.bfloat16 if a.dtype == "bf16" else torch.float32)
    if a.device == "cuda":
        torch.cuda.reset_peak_memory_stats()
    t0 = time.time()
    ck = Checkpoint(a.run)
    tok, model = ck.load(a.device, opts)
    load_s = time.time() - t0
    if a.device == "cuda":
        import gc; gc.collect(); torch.cuda.empty_cache()
        load_peak = torch.cuda.max_memory_allocated()
        resident = torch.cuda.memory_allocated()
        torch.cuda.reset_peak_memory_stats()
    srv = Server(ck, tok, model, a.device, release_date="-")
    recs = [json.loads(l) for l in open(a.data)][:a.n]
    lat = []
    for r in recs:
        rec = {"state": r["state"], "questions": {k: {kk: vv for kk, vv in q.items() if kk in ("type", "instructions", "criteria")}
                                                   for k, q in r["questions"].items()}}
        rr, _ = to_record(SystemOneRequest(**rec, model="kev-latest"))
        t = time.perf_counter()
        srv.probs(rr)
        lat.append(1000 * (time.perf_counter() - t))
    warm = lat[3:] or lat
    out = {"run": a.run, "device": a.device, "dtype": a.dtype, "threads": a.threads, "load_s": round(load_s, 1),
           "median_ms": round(statistics.median(warm)), "p90_ms": round(sorted(warm)[int(0.9 * (len(warm) - 1))]),
           "rss_gb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20, 2)}
    if a.device == "cuda":
        out["gpu_load_peak_gb"] = round(load_peak / 2**30, 2)
        out["gpu_resident_gb"] = round(resident / 2**30, 2)
        out["gpu_infer_peak_gb"] = round(torch.cuda.max_memory_allocated() / 2**30, 2)
    print(json.dumps(out))


if __name__ == "__main__":
    main()
