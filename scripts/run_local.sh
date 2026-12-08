#!/usr/bin/env bash
# Run the full pipeline locally for every sample date, oldest first (late updates need order).
#   usage: ./scripts/run_local.sh            # all sample dates, all layers
#          ./scripts/run_local.sh 2026-12-05 # one date
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=src
PY="${PYTHON:-python}"

if [[ ! -d sample_data/landing/orders ]]; then
  "$PY" scripts/generate_sample_data.py
fi

if [[ $# -gt 0 ]]; then
  dates=("$@")
else
  mapfile -t dates < <(ls sample_data/landing/orders | sed 's/dt=//' | sort)
fi

for d in "${dates[@]}"; do
  echo "================ $d ================"
  "$PY" jobs/main.py --layer all --run-date "$d" --env local
done
echo "Done. Output under _local_lake/. Try: python scripts/show_gold.py"
