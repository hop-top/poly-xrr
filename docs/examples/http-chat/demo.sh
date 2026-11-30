#!/bin/sh
# Records client.py against upstream.py, stops the upstream, replays offline.
# Needs xrr and python3 on PATH. Run from this directory.
set -eu
tmp=$(mktemp -d)
trap 'kill $up 2>/dev/null || true; rm -rf "$tmp"' EXIT

python3 upstream.py >"$tmp/port" & up=$!
while [ ! -s "$tmp/port" ]; do sleep 0.1; done
export OPENAI_API_KEY=sk-demo-key-0123456789abcdefghijklmnop

xrr run --config xrr.yaml --mode record --cassettes "$tmp/cassettes" \
  --http --http-upstream "http://127.0.0.1:$(cat "$tmp/port")" \
  --http-base-url-env OPENAI_BASE_URL -- python3 client.py | tee "$tmp/recorded.txt"

kill $up; wait $up 2>/dev/null || true   # the upstream is gone

xrr run --config xrr.yaml --cassettes "$tmp/cassettes" \
  --http --http-base-url-env OPENAI_BASE_URL -- python3 client.py | tee "$tmp/replayed.txt"

cmp "$tmp/recorded.txt" "$tmp/replayed.txt" && echo "identical"
grep -rl "$OPENAI_API_KEY" "$tmp/cassettes" && { echo "key leaked"; exit 1; } || echo "no key in cassettes"
