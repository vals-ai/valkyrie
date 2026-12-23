FROM python:3.12-slim

WORKDIR /workspace
RUN mkdir -p /workspace/input && printf '%s\n' \
  '[' \
  '  {"id": "t1", "score": 0.95, "passed": true},' \
  '  {"id": "t2", "score": 1.4, "passed": true},' \
  '  {"id": "", "score": 0.5, "passed": false},' \
  '  {"id": "t4", "score": 0.0, "passed": false},' \
  '  {"id": "t5", "score": 0.8, "passed": "yes"}' \
  ']' \
  > /workspace/input/records.json
