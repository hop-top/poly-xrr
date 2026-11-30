# xrr http — record/replay HTTP for clients that know nothing about xrr

[`xrr run`](xrr-run.md) records and replays external CLIs through PATH shims.
`xrr http` and `xrr run --http` do the same for HTTP: a local proxy answers the
client's requests from cassettes (replay), or forwards them to the real
service and saves the answers (record). The client is not modified; it only
needs a configurable base URL, or to honour `HTTP_PROXY`.

Cassettes are the standard cross-language format (adapter `http`, files
`http-<fingerprint>.{req,resp}.yaml`; streams as `sse-*`), so the in-process
ports replay what the proxy recorded, subject to the matching notes below.

## When to use which

| Seam | Use when | How |
|------|----------|-----|
| Reverse proxy | the client's base URL is configurable (an OpenAI-compatible SDK, `API_URL=...`) | point the base URL at the proxy |
| Forward proxy | the URL is fixed but the client honours `HTTP_PROXY` | set `HTTP_PROXY` to the proxy; plain `http://` only |
| `xrr run --http` | you want one command: proxy for the lifetime of a child, env wired in, run report and exit code | `xrr run --http ... -- <cmd>` |
| `xrr http serve` | a long-running proxy without a child process (shared by several processes, started by a harness) | `xrr http serve ...` |

Both proxy forms are served by the same listener: origin-form requests are
reverse-proxy requests, absolute-URI requests are forward-proxy requests.

## Quick start

```sh
# record against the real service, once
xrr run --mode record --cassettes cass --http --http-upstream https://api.example.com \
  --http-base-url-env OPENAI_BASE_URL -- python eval.py

# replay: offline, deterministic; the upstream is never contacted
xrr run --cassettes cass --http --http-base-url-env OPENAI_BASE_URL -- python eval.py
```

A runnable offline demo (fake upstream, chat client, matching rules) is in
[`docs/examples/http-chat/`](examples/http-chat) (`demo.sh`).

## Commands

```
xrr http serve [--mode record|replay|passthrough] [--cassettes DIR]
               [--upstream URL] [--listen ADDR] [--hosts GLOB,...]
               [--timing drop|keep] [--request-log FILE] [--strict[=false]]
               [--report-file FILE] [--config FILE]

xrr http fingerprint [--config FILE] [--ordinal N] [--field NAME] [FILE|-]

xrr run  ... --http [--http-upstream URL] [--http-base-url-env NAME,...]
             [--http-proxy] [--http-hosts GLOB,...] [--http-timing drop|keep]
             [--http-request-log FILE]
```

All other `run` flags (`--mode`, `--cassettes`, `--strict`, `--report-file`,
`--config`) keep their meaning; cassettes are shared with exec shims (distinct
file names). `--shim` is not required when `--http` is on.

| Flag (serve / run) | Meaning |
|------|---------|
| `--mode` | `record`, `replay` (default), `passthrough` (forward only, nothing saved). |
| `--upstream` / `--http-upstream` | Base URL the reverse proxy forwards to in record and passthrough. A path prefix is kept (`https://h/api` + `/v1/x` -> `/api/v1/x`). Never contacted in replay. |
| `--hosts` / `--http-hosts` | Hosts (globs, `host` or `host:port`) the forward proxy may forward to. See [Safe defaults](#safe-defaults). |
| `--listen` | Address to listen on. Default `127.0.0.1:0` (loopback, free port). `run` always uses the configured/default address. |
| `--timing` / `--http-timing` | SSE replay: `drop` (default) delivers events as fast as the client reads; `keep` waits out the recorded gaps. |
| `--request-log` / `--http-request-log` | One JSON line per request, file truncated at start. See [Request log](#request-log). |
| `--strict` | Default on. A request asked for more often than it was recorded is a miss and fails the run. `--strict=false` repeats the last answer and does not fail the run (misses are still answered with the miss error and listed). |
| `--http` | `run` only: start the listener for the child. |
| `--http-base-url-env` | `run` only: env vars set to the proxy base URL (`http://127.0.0.1:PORT`), repeatable. |
| `--http-proxy` | `run` only: set `HTTP_PROXY` and `http_proxy` to the proxy. |

`run` always exports `XRR_HTTP_URL` and `XRR_HTTP_ADDR` to the child as well.

### Standalone server

`serve` prints exactly one line on stdout once it listens, so a harness can read
the port chosen by `--listen 127.0.0.1:0`:

```
{"listen":"127.0.0.1:43521","url":"http://127.0.0.1:43521","mode":"replay"}
```

Everything else goes to stderr. SIGINT/SIGTERM stops it and prints the report.

### Report and exit codes

Same contract as exec shims. HTTP requests appear in the run report beside
shimmed calls:

```
xrr run: replay, 3 shimmed call(s)
  replayed     2
  miss         1
  miss: POST api.local/v1/chat/completions (fingerprint 1f2e3d4c) - route chat miss
  miss detail (key, ordinal, nearest recorded requests): in the 424 body, the request log and the --report-file JSON
```

The `--report-file` JSON has one entry per request in `calls`; a miss entry
also carries `miss`, the same object as the 424 body's `xrr` (see
[Misses](#misses)):

```json
{"cmd": "http", "argv": ["POST", "api.local/v1/chat/completions"], "outcome": "miss",
 "fingerprint": "1f2e3d4c", "exit_code": 424, "detail": "route chat miss",
 "miss": {"route": "chat", "method": "POST", "path": "/v1/chat/completions",
          "key": "{\"key\":{\"assistant_turns\":2,\"case\":\"7\"}}",
          "fingerprint": "1f2e3d4c", "ordinal": 0, "exhausted": false,
          "nearest": [{"key": "{...}", "fingerprint": "ab12cd34", "answers": 1, "differs": 1}]}}
```

| Outcome | Meaning | Fails the run |
|---------|---------|---------------|
| `recorded` / `replayed` / `passthrough` | served as asked | no |
| `miss` | no recorded answer (see [Misses](#misses)) | yes; with `--strict=false` listed but not failing |
| `denied` | CONNECT, or a forward-proxy host not allowed | yes |
| `error` | upstream unreachable, cassette write failed, bad cassette | yes |

Exit codes as in `xrr run`: the child's code wins, `3` for a failing request
with a passing child, `2` for usage/config errors. `serve` exits `3` after a
SIGINT/SIGTERM if any request failed, else `0`.

## Misses

A miss never hangs. The proxy answers **HTTP 424** with header
`X-Xrr-Outcome: miss` and a JSON body:

```json
{"error": {"message": "xrr: cassette miss on route \"chat\" ...", "type": "xrr_cassette_miss", "code": "miss"},
 "xrr": {"route": "chat", "method": "POST", "path": "/v1/chat/completions",
         "key": "{\"key\":{\"assistant_turns\":2,\"case\":\"7\"}}",
         "fingerprint": "1f2e3d4c", "ordinal": 0, "exhausted": false,
         "nearest": [{"key": "{...}", "fingerprint": "ab12cd34", "answers": 1, "differs": 1}]}}
```

`code` is `exhausted` when the fingerprint was recorded but asked for more
often than it has answers (strict only). `nearest` lists up to three recorded
requests on the same route, fewest differing key entries first. 424 is not
retried by common HTTP clients, so a miss is not multiplied. The same `xrr`
object is written as `miss` on the miss's [request log](#request-log) line and
its `--report-file` entry, so a harness can show it after the run without
asking the proxy again.

Other statuses the proxy itself produces (all carry `X-Xrr-Outcome`):
`403` refused (CONNECT, or host not allowed), `502` upstream unreachable or a
bad cassette.

### Request log

One JSON object per line, one line per request, written when it is answered:

```json
{"time": "2026-01-01T00:00:00.123Z", "route": "chat", "method": "POST", "host": "api.local",
 "path": "/v1/chat/completions", "key": "{\"key\":{\"assistant_turns\":2,\"case\":\"7\"}}",
 "fingerprint": "1f2e3d4c", "ordinal": 0, "outcome": "miss", "hit": false, "status": 424,
 "detail": "miss", "miss": {"route": "chat", "...": "...", "nearest": [...]}}
```

| Field | Meaning |
|-------|---------|
| `time` | when the request arrived, RFC 3339 UTC |
| `route`, `method`, `host`, `path` | the matched route and the request |
| `key` | the match key of a route with a key (omitted for exact-body matching) |
| `fingerprint`, `ordinal` | the cassette slot asked for |
| `outcome`, `hit`, `status` | `recorded`, `replayed`, `passthrough`, `miss`, `refused` (`denied` in the report) or `error`; whether a recorded answer was used; the status sent |
| `stream` | `true` for a server-sent-events answer |
| `detail` | `miss` / `exhausted` on a miss; the reason on refused and error lines |
| `miss` | on a miss only: the 424 body's `xrr` object (key, ordinal, exhausted, nearest) |

Keys appear in their display form only: header values are digests (see [Matching](#matching)).

## Matching

By default a request is matched exactly like the in-process `http` adapter:
method, path and query, and a hash of the exact body. Headers and host do not
take part. Routes in the config change that for the requests they select.

### Config reference

```yaml
http:
  upstream: https://api.example.com    # env XRR_HTTP_UPSTREAM
  listen: 127.0.0.1:0                  # env XRR_HTTP_LISTEN
  timing: drop                         # drop | keep      env XRR_HTTP_TIMING
  request_log: req.jsonl               # relative: the file's dir   env XRR_HTTP_REQUEST_LOG
  hosts: [api.example.com]             # forward proxy       env XRR_HTTP_HOSTS
  enabled: true                        # run: start listener  env XRR_HTTP
  proxy: true                          # run: set HTTP_PROXY  env XRR_HTTP_PROXY
  base_url_env: [OPENAI_BASE_URL]      # run: env vars        env XRR_HTTP_BASE_URL_ENV
  routes:
    - name: chat                       # required, unique; not "default"
      host: "*.example.com"            # glob; empty = any
      path: /v1/chat/completions       # glob: * within a segment, ** across
      methods: [POST]                  # empty = any
      headers: [X-Tenant]              # headers that take part (default none)
      body:
        ignore: [/request_id, /items/*/id]     # JSON pointers removed, rest matched
        key:                                    # OR: match ONLY on these parts
          - {name: case, pointer: /messages/0/content, regex: 'CASE-(\d+)'}
          - {name: assistant_turns, count: /messages, where: {field: role, equals: assistant}}
          - {name: model, pointer: /model}
```

Precedence and merging follow [xrr run](xrr-run.md#configuration): flags, then
`XRR_*` environment, then `./.xrr.yaml` (or `--config`), then the user file.
Scalars: highest layer wins; lists (`hosts`, `base_url_env`): union. `routes`
come from files only; a higher layer's routes are tried first and replace a
lower route of the same name. Unknown keys and invalid routes are usage errors.

**Route selection.** Routes are tried in order; the first whose host, path and
methods all match wins. No match: the default exact matching above. On the
reverse proxy the request host is the configured upstream's host (the client's
own `Host` is the proxy's address, which is meaningless). With no upstream
configured the host is a placeholder, so a route with a `host` pattern only
matches when the same `upstream` is configured in replay as in record.

**Headers.** Listed headers (case-insensitive) take part in the key.
**Header values are matched by digest and never shown**: the key holds
`sha256:` plus the first 16 hex chars of the value's SHA-256, for every listed
header. The request log, miss bodies, the `fingerprint` output, the report and
the saved cassette request therefore never contain a header value, whatever
the header is called. Unlisted headers do not take part and are not saved.
`Host` can be listed (it is the forward-proxy way to tell hosts apart; the
default http fingerprint ignores the host).

**What a cassette holds.** Request header values are never saved, on any
route. Every header still reaches the upstream unchanged when recording.

| Route | Request file (`http-*.req.yaml`, `sse-*.req.yaml`) | Response file |
|-------|-----------------------------------------------------|---------------|
| default (no route matched), or a route with no `headers`/`body` rules | `method`, `url`, the exact `body`; no headers | `status`, `headers`, `body` (or the stream frames) |
| route with rules | `method`, `url`, the match key as `body`; `headers` only for the listed headers, as digests | same |

Response headers are saved as the upstream sent them, because replay sends
them back, except `Content-Length`, `Content-Encoding`, `Date` and hop-by-hop
headers (recomputed or volatile). Cassette redaction then replaces
credential-bearing ones (`Set-Cookie`, API key headers) with a placeholder.
Other response headers, such as `Server`, request ids or a provider's
organisation header, are kept verbatim: review them before publishing
cassettes.

Cassettes recorded by earlier versions may hold request header values in the
request file; they still replay, since no header ever took part in the
default fingerprint. Delete the `headers` block from those files to scrub
them.

**Body.** For a JSON body, either:

- `ignore`: JSON pointers (RFC 6901) removed before matching; everything else
  still takes part, whitespace and key order do not. A `*` token matches every
  member or element at that step (`/items/*/id`).
- `key`: the key is built only from the listed parts. A part is one of:

  | Part | Value |
  |------|-------|
  | `pointer: P` | the JSON value at `P` (`null` if missing) |
  | `pointer: P` + `regex: R` | capture of `R` in the string at `P`; `group: N` picks the group (default 1 if `R` has groups, else 0); `null` if absent, not a string, or no match |
  | `count: P` | number of elements of the array at `P` (0 if missing) |
  | `count: P` + `where: {field: F, equals: V}` | only the elements that are objects whose `F` equals `V` |

  `name` defaults to the pointer (`count:<pointer>` for counts) and must be
  unique within the route. `ignore` and `key` are alternatives.

A body that is not valid JSON falls back to the exact body. A route with no
`headers` and no `body` rules is a pure path/method selector (used to scope
`methods`/`path` without changing matching).

**Body-derived parts are displayed redacted.** A part that is matched on its
real value but looks like a credential (its name is credential-like, such as
`api_key`, or its value has a vendor-token shape) appears as its digest
(`sha256:...`) wherever a key is displayed: request log, miss bodies,
`fingerprint` output. Matching still uses the real value, so a secret part can
be matched but not read back from logs. The saved request file passes through
the usual cassette redaction.

**Cassette compatibility.** The rules rewrite the request that is
fingerprinted and saved: with rules active the request's body in the cassette
is the canonical match key, and the fingerprint is the http adapter's over
`{method, path+query, hash(key)}`. Cassettes of routes without active rules
are what the in-process adapter writes, without the optional request
`headers`, and replay in every port.
Cassettes of rule routes replay in another port only if it fingerprints the
same key; use them via the proxy.

## Repeated requests

Identical requests with different answers (a retry, a repeated run) are kept
in order and replayed in order, per fingerprint, per proxy process: the n-th
request gets the n-th answer. See
[Repeated Requests](../spec/cassette-format-v1.md#repeated-requests-ordinals)
for the on-disk files (`http-<fp>.<n>.{req,resp}.yaml`) and the exhaustion
rule: strict (the default) makes an extra request a miss; `--strict=false`
repeats the last answer. A stepwise chat grows its message list, so each step
is a different key; identical bodies (retries, repeat runs) rely on ordinals.

Ordinals are counted per proxy process. Two processes recording into the same
directory each start at 0; keep their keys disjoint. Recording a request at
ordinal 0 removes the higher ordinals an earlier recording left behind.
Concurrent identical requests get ordinals in arrival order; sequence them if
the order matters.

## Authored cassettes

Cassettes can be written by a program with no recording. For each answer:

1. Describe the request to `xrr http fingerprint` (YAML or JSON on stdin or in
   a file; the shape of a cassette request payload) under the same config the
   proxy will use. A URL with no host is taken as the path the client sends to
   the proxy.
2. Write the two files it names.

```sh
$ cat request.yaml
method: POST
url: /v1/chat/completions
body: '{"model":"m","messages":[{"role":"user","content":"CASE-7: hi"}]}'

$ xrr http fingerprint --config xrr.yaml request.yaml
{"files":{"req":"http-a9cc8116.req.yaml","resp":"http-a9cc8116.resp.yaml"},"fingerprint":"a9cc8116","key":"{\"key\":{\"assistant_turns\":0,\"case\":\"7\"}}","ordinal":0,"route":"chat","stream_files":{"req":"sse-8a8cc75e.req.yaml","resp":"sse-8a8cc75e.resp.yaml"}}
```

`http-a9cc8116.req.yaml`:

```yaml
xrr: "1"
adapter: http
fingerprint: "a9cc8116"
recorded_at: "2026-01-01T00:00:00Z"
payload: {}
```

`http-a9cc8116.resp.yaml`:

```yaml
xrr: "1"
adapter: http
fingerprint: "a9cc8116"
recorded_at: "2026-01-01T00:00:00Z"
payload:
  status: 200
  headers: {Content-Type: application/json}
  body: '{"choices":[{"message":{"role":"assistant","content":"scripted"}}]}'
```

Minimum: both files must exist. What the replayer reads: the resp file's
`payload` (`status`, default 200; `headers`, optional; `body`, optional string)
and, if present, a resp-level `error` (the request is answered `502` with that
text). The req file's `payload` is only read to suggest nearest keys in miss
bodies; `{}` is accepted, and giving the real `method`, `url` and `body` (the
key) makes misses more helpful. `xrr`, `adapter` and `fingerprint` are
required by the format and `recorded_at` must be present for strict readers
(any RFC 3339 time; it carries no meaning for authored files). The
fingerprint cannot be computed by hand reasonably, hence the subcommand.

Several answers for one request: run the subcommand with `--ordinal N` and
write `http-<fp>.N.{req,resp}.yaml` (`ordinal: N` in the envelope is
informational). Pass `--field fingerprint` for a bare value in scripts.

## Streaming (server-sent events)

A `text/event-stream` upstream response is relayed event by event while being
recorded as a streamed cassette pair (`sse-<fingerprint>.{req,resp}.yaml`, the
[streaming format](../spec/cassette-format-streaming.md), type `server`). One
frame is one event's raw bytes including its blank line; replay is
byte-faithful. A frame that is valid UTF-8 is saved as a readable
`message_text` string (line breaks, CR/LF included, kept exactly), any other
frame as `message_b64`; readers accept both. The answer shares the ordinal sequence of its request, so a
retry that failed with a 503 before a stream succeeded replays in order.
Recorded `at_ms` offsets are used only with `--timing keep`; by default replay
drops them. A stream the upstream breaks mid-way is saved with its error as the
terminal. Frames are not scrubbed: a stream carrying secrets needs a
stream scrub hook in-process.

Authored streams: `xrr http fingerprint` prints `stream_files` for the
ordinal; the file schema is in the streaming spec (a `stream:` block with
`frames` of `message_text`).

## Safe defaults

- `serve` listens on loopback unless `--listen` says otherwise.
- Replay never forwards anything, whatever the config.
- Forward-proxy requests are served only for hosts matching `hosts`. With an
  empty list they are refused in record/passthrough (nothing may be forwarded
  blindly) and served in replay (nothing is forwarded). A non-empty list also
  refuses other hosts in replay, so the run report shows what escaped the list.
- Request header values never reach a cassette: unlisted headers are not
  saved, listed ones are digests (see [Matching](#matching)). Redaction is on
  by default and unchanged: `Authorization`, cookies and API key headers are
  replaced by a placeholder wherever they are saved (see the main README).
- Upstream errors: an upstream that answered with status >= 400 is recorded
  like any answer. One that could not be reached is reported (`502`, outcome
  `error`), not recorded, and does not consume an ordinal.

## Request log

JSON lines, one per request, in arrival order:

```json
{"time":"2026-01-01T12:00:00.123456789Z","route":"chat","method":"POST","host":"127.0.0.1:8000","path":"/v1/chat/completions","key":"{\"key\":{...}}","fingerprint":"1f2e3d4c","ordinal":0,"outcome":"replayed","hit":true,"status":200}
```

`outcome` is `recorded`, `replayed`, `passthrough`, `miss`, `refused` or
`error`; `hit` is true for `replayed`; `stream` is true for SSE; `key` is the
displayed match key (empty on routes without rules).

## Limits

- **No HTTPS interception.** `CONNECT` is refused (403, body names the
  reason). Intercepting TLS needs a local CA and trusting it in the client; xrr
  does not do that. Use the reverse proxy with an `http://` base URL (the
  proxy itself may forward to an `https://` upstream), or a plain-http client.
  `--http-proxy` sets only `HTTP_PROXY`; `HTTPS_PROXY` is left alone, so
  https traffic of the child goes to the real network unrecorded.
- Go's `net/http` and some clients skip `HTTP_PROXY` for loopback targets.
- HTTP/1.1 only; no WebSocket or upgrade.
- Matching ignores the host in the default exact mode (as the adapter does);
  list `Host` under `headers` on a route to tell hosts apart.
- Response bodies are stored as YAML strings; binary bodies are not a goal.
- Number formatting in keys is not pinned across ports (see the format spec).
