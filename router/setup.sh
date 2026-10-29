#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-$HOME/kev-portal}
KEV_REV=${KEV_REV:-557598fced1dada75dfbf36ed144dce309ac6ceb}
target=${1:-gpu}
case $target in
  gpu) venv=.venv ;;
  cpu) venv=.venv-cpu ;;
  *) echo "usage: setup.sh [gpu|cpu]" >&2; exit 2 ;;
esac
mkdir -p "$WORK" && chmod 700 "$WORK"
[ -d "$WORK/kev/.git" ] || git clone -q https://github.com/jaredpalmer/kev "$WORK/kev"
git -C "$WORK/kev" checkout -q "$KEV_REV"
cd "$WORK/kev"
UV_PROJECT_ENVIRONMENT=$venv nix-shell "$here/shell.nix" --run "uv sync --extra serve"
if [ "$target" = gpu ]; then
  nix-shell "$here/shell.nix" --run '
    uv pip install --python .venv/bin/python flash-linear-attention "triton>=3.7.1"
    ld=$(cat $NIX_CC/nix-support/dynamic-linker)
    for f in .venv/lib/python3.13/site-packages/triton/backends/nvidia/bin/*; do patchelf --set-interpreter "$ld" "$f"; done
    .venv/bin/python -c "import torch; assert torch.cuda.is_available(); print(torch.cuda.get_device_name(0))"'
else
  CUDA_VISIBLE_DEVICES= nix-shell "$here/shell.nix" --run '
    .venv-cpu/bin/python -c "import importlib.util as u, torch; assert u.find_spec(\"fla\") is None; assert not torch.cuda.is_available(); print(\"cpu venv ok\")"'
fi
