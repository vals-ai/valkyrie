#!/bin/bash
set -euo pipefail
mkdir -p /logs/verifier
if python3 /tests/test_solution.py; then
  echo 1 > /logs/verifier/reward.txt
else
  echo 0 > /logs/verifier/reward.txt
fi
