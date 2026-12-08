#!/bin/bash
# Runs on every EMR node at provisioning time (before any step).
# Keep it small: anything slow here delays cluster start on every run.
# EMR 7.13+ runs PySpark on Python 3.11 while plain `python3` is 3.9, so install into both.
set -euo pipefail
for py in python3 python3.11; do
  if command -v "$py" >/dev/null 2>&1; then
    sudo "$py" -m pip --version >/dev/null 2>&1 || sudo "$py" -m ensurepip --upgrade || sudo dnf install -y "${py}-pip"
    sudo "$py" -m pip install --quiet "pyyaml>=6.0" "boto3>=1.34"
  fi
done
