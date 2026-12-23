#!/bin/bash
set -euo pipefail
mkdir -p /logs/custom-harness /opt/custom-harness
cp harness.py /opt/custom-harness/harness.py
python3 --version
