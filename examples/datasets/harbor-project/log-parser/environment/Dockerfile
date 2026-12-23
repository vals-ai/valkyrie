FROM python:3.12-slim

WORKDIR /workspace
RUN mkdir -p /workspace/data && printf '%s\n' \
  '{"level":"INFO","service":"auth","latency_ms":12}' \
  '{"level":"ERROR","service":"billing","latency_ms":240}' \
  '{"level":"ERROR","service":"auth","latency_ms":85}' \
  '{"level":"WARN","service":"billing","latency_ms":60}' \
  '{"level":"ERROR","service":"billing","latency_ms":310}' \
  > /workspace/data/events.jsonl
