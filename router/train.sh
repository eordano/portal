#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-$HOME/kev-portal}
name=$1 size=${2:-kev-4b}
case $size in
  kev-0.8b) base=Qwen/Qwen3.5-0.8B-Base rev=dc7cdfe2ee4154fa7e30f5b51ca41bfa40174e68 ;;
  kev-4b) base=Qwen/Qwen3.5-4B-Base rev=1001bb4d826a52d1f399e183466143f4da7b741b ;;
  kev-9b) base=Qwen/Qwen3.5-9B-Base rev=${KEV_9B_REV:?set KEV_9B_REV to the 9B base revision} ;;
esac
cd "$WORK"
python3 "$here/split.py" --synth ${SYNTH:-synth.jsonl} --real real.jsonl --out "data-$name"
run=$WORK/runs/$name
kev() { (cd "$WORK/kev" && nix-shell "$here/shell.nix" --run ".venv/bin/python $*"); }
kev -m kev.train --data "$WORK/data-$name/train.jsonl" --base $base --base_revision $rev \
  --init_from jaredpalmer/$size --epochs ${EPOCHS:-2} --lr ${LR:-2e-5} --batch 1 --accum 8 \
  --dtype bf16 --checkpointing 1 --device cuda --out "$run"
kev -m kev.benchmark --run "$run" --data "$WORK/data-$name/calibration.jsonl" --out "$run-calibration" --device cuda
kev scripts/calibrate_checkpoint.py --run "$run" --rows "$run-calibration/rows.json"
for d in development real; do
  kev -m kev.benchmark --run "$run" --data "$WORK/data-$name/$d.jsonl" --out "$run-$d" --device cuda
done
python3 "$here/score.py" "$run-development" "$run-real" "$run-real:$WORK/data-$name/real.jsonl"
