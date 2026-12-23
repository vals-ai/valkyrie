#!/bin/bash
set -uo pipefail

problem="$1"
model="$2"
variant="${3:-}"

opencode="/opt/opencode/opencode"
jq="/opt/opencode/jq"
logs="/logs/opencode"
mkdir -p "$logs"

export OPENCODE_DISABLE_AUTOUPDATE=1

gateway="${MODEL_GATEWAY_URL:-}"
gateway="${gateway%/}"
if [[ -n "$gateway" && -n "${MODEL_GATEWAY_API_KEY:-}" && "$model" == */?* ]]; then
  provider="${model%%/*}"
  case "$provider" in
    anthropic) base="$gateway/passthrough/anthropic/v1" ;;
    openai) base="$gateway/passthrough/openai/v1" ;;
    google) base="$gateway/passthrough/google/v1beta" ;;
    openrouter) base="$gateway/passthrough/openrouter/api/v1" ;;
    *) base="" ;;
  esac
  if [ -n "$base" ]; then
    model_id="${model#*/}"
    OPENCODE_CONFIG_CONTENT="$("$jq" -n \
      --arg provider "$provider" \
      --arg model "$model" \
      --arg model_id "$model_id" \
      --arg base "$base" \
      '{small_model: $model, provider: {($provider): {options: {baseURL: $base, apiKey: "{env:MODEL_GATEWAY_API_KEY}"}, models: {($model_id): {name: $model_id, status: "active"}}}}}')" || exit 1
    export OPENCODE_CONFIG_CONTENT
  fi
fi

args=(run -m "$model" --auto --format json --print-logs --log-level WARN)
if [ -n "$variant" ]; then
  args+=(--variant "$variant")
fi

"$opencode" "${args[@]}" > "$logs/events.jsonl" 2> "$logs/stderr.log" < "$problem"
rc=$?

session_id="$("$jq" -n -R -r 'first(inputs | fromjson? | objects | .sessionID | strings | select(test("^[A-Za-z0-9_][A-Za-z0-9_-]*$")))' "$logs/events.jsonl")" || session_id=""
if [ -n "$session_id" ]; then
  "$opencode" export "$session_id" > "$logs/session.json" 2>> "$logs/stderr.log" < /dev/null || rm -f "$logs/session.json"
fi

outcome="completed"
if [ "$rc" -ne 0 ]; then
  outcome="error"
fi

"$jq" -n \
  --arg model "$model" \
  --arg outcome "$outcome" \
  --argjson code "$rc" \
  '{agent: "opencode", model: $model, outcome: $outcome, exit_code: $code}' \
  > "$logs/summary.json"

if [ "$rc" -ne 0 ] && [ -n "${VALKYRIE_ERROR_PATH:-}" ]; then
  printf 'AgentError: opencode exited with code %s\n' "$rc" > "$VALKYRIE_ERROR_PATH"
fi

exit "$rc"
