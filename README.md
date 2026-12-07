# sparkRelay

A small, stateless relay that sits in front of a self-hosted inference engine and
turns the engine's own refusals into **one published, versioned vocabulary** —
plus a capacity endpoint callers can estimate from instead of guessing.

One static binary. No runtime. No state. Under 20 MB of image and under 25 MiB of
resident memory, including its metric sampler.

```
      client                     sparkRelay                    engine
        │                            │                           │
        ├── POST /v1/chat/completions ──▶ proxy ─────────────────▶│
        │                            │                           │
        │◀── 429 + X-SparkRelay-Refusal: max_inflight ──────────────────┤
        │                            │                           │
        ├── GET /v1/capacity ────────▶│  (answered from a 1 Hz
        │◀── lanes, queue, prefill ───┤   in-memory snapshot)
```

## Why this exists

Almost every self-hosted engine already knows exactly why it refused a request.
But the reason usually arrives as **English prose in a JSON body**, so every
consumer ends up pattern-matching sentences:

```python
if "too many model requests in progress" in body:   # breaks on any rewording
    ...
```

One upstream rewording silently downgrades a capacity refusal into a generic
`429`, which the caller retries, which stalls the request until its own timeout.
The failure is invisible in logs and looks like slowness, not like a contract
breach.

sparkRelay replaces the sentence with a header:

```
X-SparkRelay-Refusal: max_inflight
X-SparkRelay-Refusal-Dynamic: true
Retry-After: 34
X-SparkRelay-Version: 1.2.0
```

## The one rule

> **Static facts → the relay MAY refuse. Dynamic pressure → the relay MUST NOT
> synthesise a refusal.**

* **Static** — is this model served here? is `max_tokens` over the configured
  cap? Cheap, deterministic, free to check, and wrong answers are impossible.
  The relay refuses these itself, before the request touches the wire.
* **Dynamic** — are the slots full? is memory tight? is the queue deep? The
  engine is the only authority. The relay **translates and annotates**; it never
  invents a refusal from its own (by definition slightly stale) view.

Get this wrong and you have two admission controllers on one resource, disagreeing
with each other, with the second one always 5–15 seconds behind. That is worse
than no relay at all.

Consequence: sparkRelay is **not a scheduler**. It does not queue, order, batch,
prioritise or hold requests. If you want a queue, put it in the caller, where the
scheduling policy belongs.

## Quick start

```bash
docker run -d --name sparkrelay \
  -p 18301:18301 \
  --memory 64m \
  sparkrelay:latest \
  --backend http://127.0.0.1:18300 \
  --host-metrics http://127.0.0.1:9400/metrics
```

Point your client at `http://host:18301/v1` instead of the engine directly, and
read `X-SparkRelay-Refusal` from any error response.

```bash
curl -s localhost:18301/v1/capacity | jq
```

## The vocabulary

These eleven classes are the public contract. A consumer that has never heard of a
class still knows what to do with one, because **unknown classes mean "fail over,
do not retry, do not queue"**.

| class | meaning | HTTP | dynamic |
|---|---|---|---|
| `max_inflight` | engine is at its concurrency cap; work is running, this one was refused | 429 | yes |
| `memory_pressure` | engine is shedding to reclaim memory | 503 | yes |
| `admission_capacity` | engine's admission controller refused the request | 503 | yes |
| `rate_limited` | per-key or per-second limit hit | 429 | yes |
| `engine_draining` | engine is shutting down and refusing new work | 503 | yes |
| `prompt_too_large` | request exceeds the model's context | 413 | no |
| `model_absent` | model is not served by this endpoint | 404 | no |
| `engine_unavailable` | relay could not reach the engine | 502 | no |
| `invalid_request` | malformed, unauthorised, or over the configured cap | 400 | no |
| `upstream_error` | the engine failed for a reason this relay does not classify | 502 | no |
| `unauthorized` | the caller presented no valid key; the engine never saw the request | 401 | no |

`unauthorized` is the one refusal the relay makes about something other than the
request body, and it is the only one it can honestly claim: the engine never
receives the request, so it can never answer for it. Every refusal carries
`X-SparkRelay-Origin: relay` or `engine` so a caller knows whose problem it is —
they have different owners and different fixes.

**`dynamic` is the field that matters to a caller.** A dynamic refusal means the
condition may pass — waiting is a legitimate strategy, and `Retry-After` says for
how long. A static refusal means waiting will never help.

The distinction carries a non-obvious operational rule: **never queue on
`memory_pressure`.** Full slots get better with waiting. Low memory gets worse,
and the queue is itself additional pressure. Fail over instead.

### Retry-After is computed, not constant

A constant is wrong for almost every caller: a 5k-token request and a 209k-token
request wait very different amounts of time behind the same queue depth.

```
rounds  = ceil((queue_depth + 1) / lanes)
service = (queue rounds) × (mean observed request seconds)
prefill = prompt_tokens / (measured prefill tokens per second)
retry   = max(service, prefill), clamped to [1, --retry-after-max]
```

Prefill throughput is measured from the engine's own counters — prompt tokens per
second *actually spent prefilling*, so idle time between requests does not dilute
it. If the engine supplies its own `Retry-After`, the relay preserves it verbatim.

`memory_pressure` deliberately returns a small constant: the engine is reclaiming
bytes and cannot honestly predict when it will finish. Pretending to know would be
worse than saying "shortly".

## `GET /v1/capacity`

What a caller needs to estimate a wait rather than discover one.

```json
{
  "ok": true,
  "relay":  { "version": "0.2.6", "snapshot_age_seconds": 0.4 },
  "engine": {
    "adapter": "tensorfold",
    "running": 3,
    "waiting": 0,
    "lanes": { "total": 8, "free": 5 },
    "kv":    { "available_tokens": 1200000, "capacity_tokens": 2000000 },
    "prefill_tokens_per_second": 812.5,
    "avg_request_seconds": 41.0,
    "service_seconds_p90": 47.5,
    "refusals": { "max_inflight_exceeded": 177, "memory_pressure": 0 }
  },
  "host": {
    "mem_available_bytes": 7633014784,
    "mem_total_bytes": 130663231488,
    "mem_available_ratio": 0.0584,
    "swap_free_bytes": 17060831232,
    "source": "exporter"
  },
  "memory_guard_declared": "armed",
  "memory_pressure_observed": 0,
  "estimated_wait_seconds": 0
}
```

Three deliberate choices:

* **Unknown is `null`, never `0`.** A zero reads as "nothing available" and would
  make a well-behaved caller refuse work the engine would happily accept.
* **The estimate uses the tail, not the mean.** `service_seconds_p90` is read
  from the engine's own latency histogram. Measured on the Spark 2026-12-07: mean
  2.3 s, p90 near 5 s, and a caller that budgeted the mean gave up while slots
  were still held — one second of patience would have avoided the failover. An
  engine that publishes only sums and counts gets `null` here and the mean is
  used as the fallback; nothing is invented.
* **A free lane is not a free admission.** `estimated_wait_seconds` is `0` only
  when nothing is queued AND the engine's admission gate has not refused a
  request in the last 15 s. With `--max-inflight 4` and 8 lanes, six concurrent
  streams produced two 429s while the engine reported 8 of 8 lanes free: the lane
  gauge described a limit that was not the binding one. The relay timestamps
  every admission refusal it samples and reports one service time while the gate
  is still closed.
* **Declared and observed are two different fields.** `memory_guard_declared` is
  what the operator told the relay at startup (`--memory-guard`); a relay started
  with `armed` keeps saying so after the governor is switched off underneath it.
  `memory_pressure_observed` is the engine's own counter for the governor actually
  refusing work — and it is `null`, not `0`, when the engine is unreachable. The
  pair is what makes drift visible: `declared: armed` with
  `observed: null` means "I cannot see the engine", and both fields present with
  `observed` frozen at 0 means "the governor has never fired".
* **A 401 from the engine is `unauthorized`, never `invalid_request`.** The relay
  strips the caller's credential and injects its own, so the engine never sees the
  caller's key; an engine 401 is always the relay's upstream credential. Publishing
  it as `invalid_request` blamed every caller for a fault on this side and never
  tripped a breaker.

## Configuration

Every endpoint is a flag. The binary makes no assumption about where it runs,
what it fronts, or what that engine calls its metrics.

| flag | default | meaning |
|---|---|---|
| `--listen` | `:18301` | address to listen on |
| `--backend` | `http://127.0.0.1:18300` | engine base URL |
| `--engine-metrics` | `<backend>/metrics` | engine metrics URL |
| `--host-metrics` | *(unset)* | host exporter metrics URL; enables the `host` block |
| `--adapter` | `auto` | `auto`, `tensorfold`, `vllm`, `openai` |
| `--sample-interval` | `1s` | metrics sampling interval |
| `--discovery-interval` | `60s` | how often to re-read the engine's model list |
| `--response-header-timeout` | `0` | upstream header timeout; `0` disables (recommended) |
| `--api-key` | *(unset)* | credential the relay presents to the engine |
| `--client-key` | *(unset)* | key a caller may present; repeatable, enables inbound auth |
| `--client-keys-file` | *(unset)* | file of caller keys, one per line; `# name: <label>` names the next key |
| `--protect-read` | `false` | require a key for `/v1/capacity` and `/metrics` too |
| `--max-body-bytes` | `8388608` | maximum request body size |
| `--max-tokens-cap` | `0` | refuse `max_tokens` above this; `0` disables |
| `--retry-after-max` | `120` | upper bound for a computed `Retry-After` |
| `--memory-guard` | `unknown` | `armed` / `off` / `unknown`, reported by `/v1/capacity` |
| `--trace` | `false` | log every refusal at info level |

Other endpoints: `GET /healthz` (is the snapshot fresh?), `GET /metrics`
(Prometheus: refusals by class, in-flight, upstream errors, snapshot age, auth
failures).

## Authentication

The relay sits between callers and an engine, so it is the right place to hold
the engine's credential. Two different keys, two different jobs:

- **caller → relay**: `--client-key`, repeatable, or `--client-keys-file`, or
  `SPARKRELAY_CLIENT_KEYS` (comma-separated). Any configured key enables the
  gate. **With no keys configured the gate is open** and the relay logs a
  warning at startup — fronting an engine that authenticates on its own is a
  legitimate deployment, so it is not an error, but it is never silent.
- **relay → engine**: `--api-key`. Once inbound auth is on, the caller's
  credential is **stripped before proxying** and this one is injected instead.
  That is the point of putting the relay there: the engine's key exists in one
  place, the relay's key exists in another, and revoking one does not require
  touching the other.

Both header shapes are accepted from callers, because the ecosystems disagree:
`Authorization: Bearer <key>` (OpenAI-style clients) and `x-api-key: <key>`
(the LCP pipeline). A `Basic` or other scheme is **not** accepted — treating an
unrecognised `Authorization` header as valid would be authentication by header
presence.

### One key per consumer, with a name

A key file may name each caller, and should:

```
# name: lcp
<key>

# name: dashboard
<key>

# or on one line:
probe: <key>
```

A bare key still works and is named after its own hash (`key-1a2b3c4d`), so a
file written before labels existed loads unchanged and gains a stable identity.

**Why the name matters.** Without one the relay knows only "this key is valid",
which cannot answer the two questions asked during an incident: *which* consumer
is producing this load, and *can I revoke just that one*? A revoke used to break
every consumer at once, and one misbehaving client looked exactly like general
traffic. With labels, `sparkrelay_requests_by_consumer_total{consumer="lcp"}`
separates them, and the startup log lists the names it will accept.

The label is metadata, never a credential — it is not hashed and admits nothing
by itself. A key that is configured but has never called is deliberately **absent**
from the metric: that absence is the signal that the credential is unused and safe
to revoke.

Keys are stored as SHA-256 digests and compared with `subtle.ConstantTimeCompare`,
so comparison time does not depend on how much of the key matched, and the
plaintext is not retained in memory. Every configured key is compared even after a
match, so the number of comparisons does not reveal which one won. `/healthz` stays public — a probe that needs
a credential gets its credential copied everywhere. `/v1/capacity` and `/metrics`
stay public by default because they carry no credential and aggregating them is
what monitoring does; `--protect-read` closes them.

```bash
sparkrelay   --backend http://127.0.0.1:18300   --api-key "$ENGINE_KEY"   --client-keys-file /etc/sparkrelay/clients   # 0600, one key per line
```

A rejected request gets `401` with the same typed vocabulary as everything else:

```
HTTP/1.1 401 Unauthorized
X-SparkRelay-Refusal: unauthorized
X-SparkRelay-Refusal-Dynamic: false
X-SparkRelay-Origin: relay
X-SparkRelay-Version: 0.2.0
WWW-Authenticate: Bearer realm="sparkrelay"

{"error":{"code":"unauthorized","type":"sparkrelay_refusal","message":"..."}}
```

Failures are counted in `sparkrelay_auth_failures_total` and logged at most once
per ten seconds, with the peer address and whether a credential was present —
never the credential, and never a fragment of it.

## Adapters

The relay's core knows no metric names. All of them live in `profile.go`, one
block per engine, and `--adapter auto` picks the profile whose metric families
actually appear in the scrape.

| adapter | detects on |
|---|---|
| `tensorfold` | `tensorfold:requests_running`, `tensorfold:device_memory_bytes` |
| `vllm` | `vllm:num_requests_running`, `vllm:gpu_cache_usage_perc` |
| `openai` | fallback — classification and proxying still work, capacity is `null` |

Adding an engine means adding one struct literal. Nothing else changes.

**Host metrics are not tied to any vendor either.** `--host-metrics` is scanned for a
fixed list of candidate names, first match wins:
`zgx_unified_memory_available_bytes`, `node_memory_MemAvailable_bytes`,
`host_memory_available_bytes` — and the matching total/swap names alongside. A plain
`node_exporter` works with no configuration; an exporter with unusual names reports the
`host` block as `null` and everything else keeps working. The `zgx_*` entries are simply
the names one exporter happened to choose, not a dependency of the relay.

## Design notes

**The hot path never parses metrics.** A 1 Hz sampler folds the engine's and the
exporter's metric endpoints into an in-memory `Snapshot`; a request reads that
struct and otherwise only inspects headers and a bounded prefix of the body. Cost
is therefore independent of traffic, and a slow or hanging scrape can never slow a
completion.

**A successful response is untouched.** `ModifyResponse` returns immediately for
any status below 400, and the proxy streams with `FlushInterval: -1`. A healthy
completion is byte-identical to talking to the engine directly — including SSE
framing and chunk timing.

**Fail closed.** If the engine is unreachable the caller gets
`engine_unavailable` (502) within milliseconds, never a hang. A transport timeout
that hangs is indistinguishable from a slow model, which is why it must not be
this relay's default.

**Prompt length is not pre-flighted.** Computing it honestly requires the model's
tokenizer, which is the engine's job; shipping a tokenizer copy would put a large
dependency on the hot path for a check the engine already performs. The engine
emits `prompt_too_large`; the relay translates it.

**Don't depend on a dashboard.** A UI that re-serves the metrics is a convenient
consumer, not a provider. Putting one in the admission path imports its release
cycle, its token and its uptime into the critical path of every completion.

## Failure behaviour

| situation | what the caller sees |
|---|---|
| engine healthy, request served | unmodified response, plus `X-SparkRelay-Version` |
| engine refuses | engine's body verbatim, plus `X-SparkRelay-Refusal` and `Retry-After` |
| engine unreachable | `502`, `X-SparkRelay-Refusal: engine_unavailable` |
| relay's metric scrape fails | nothing — capacity fields go stale/`null`; requests unaffected |
| model provably not served | `404`, `model_absent`, refused before the wire |
| `max_tokens` over cap | `400`, `invalid_request`, refused before the wire |

## Deployment

`deploy/docker-compose.example.yml` is the shape this runs in: same host as the
engine, `mem_limit: 64m`, restart always, both credentials as read-only files.

Three things bite on a first install, all of them checked in practice:

1. **The image must be built for the engine's architecture.** DGX Spark is
   `aarch64`; a default `docker build` on an x86 box produces an image that dies
   with `exec format error`. Build with `--platform linux/arm64`, or natively on
   the box. The Dockerfile cross-compiles via `$BUILDPLATFORM`/`$TARGETARCH`, so
   this is a fast build, not an emulated one.
2. **The container is `65534:65534`.** Secret files owned `root:root 0600` fail
   with `permission denied` and the container restart-loops. `chown 65534:65534`
   and `chmod 400`.
3. **There is no healthcheck.** The image is `FROM scratch`, so there is no shell
   for Docker to run one in. Probe `GET /healthz` from outside.

## Building

```bash
make test          # go vet + go test
make image         # multi-stage build, scratch final image
```

Or directly:

```bash
docker build -t sparkrelay:dev .
```

Cross-compile for an ARM or amd64 target anywhere:

```bash
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -ldflags="-s -w" -o sparkrelay-arm64 .
```

## Non-goals

* It is not a queue, a scheduler, a load balancer, or a router.
* It does not authenticate end users or manage per-consumer quotas (yet).
* It does not cache, rewrite or retry anything.
* It does not replace the engine's own admission control; it makes that control
  legible.

## Licence

MIT. See [LICENSE](LICENSE).
