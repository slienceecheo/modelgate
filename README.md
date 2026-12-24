# ModelGate

A unified access gateway for large language models: one OpenAI-compatible endpoint in front of any number of
upstream providers. Requests are routed to a configured endpoint, translated by a protocol adapter, and the
response — streaming or not — comes back in the OpenAI wire format, so existing SDKs work unchanged.

Current milestone: **M5, the console and the numbers.** One OpenAI-compatible endpoint in front of four
upstream protocols (OpenAI, Anthropic, Gemini, Ollama), with per-call metrics and an async call history, a
read-only/administrative HTTP API, and a Vue 3 console served from the jar at `/admin/index.html`. A load
test report with measured gateway overhead and sustained streaming concurrency is under `docs/loadtest/`.
`ARCHITECTURE.md` is the one-page map of the whole system.

## Rate limiting

Five algorithms, chosen per rule by name:

| Name | Where | Notes |
| --- | --- | --- |
| `sliding-window` | local | Exact; keeps one timestamp per admitted request |
| `token-bucket` | local | Bursts up to the limit, refilled at `limit / window` |
| `leaky-bucket` | local | No burst credit; drains at `limit / window` |
| `redis-sliding-window` | Redis | Exact across replicas, one sorted-set member per request |
| `redis-sub-bucket` | Redis | Approximate; constant memory instead of one member per request |

A rule is `{scope, target, algorithm, limit, windowMs, warmupMs}`. `scope` is `instance` (target: an instance
name or `*`) or `api_key` (target: a key identity or `*`). The api-key identity is the first sixteen hex
characters of the request's `X-Api-Key` SHA-256 — never the raw secret, which must not appear in a Redis key
name. A request with no `X-Api-Key` skips api-key rules entirely.

**Warm-up.** `warmupMs > 0` wraps the limiter in a decorator that scales the limit down until the window has
elapsed: at time `t` after the rule's first request the effective limit is `floor(limit * t / warmupMs)`, at
least 1, reaching the configured value at `t = warmupMs`. The point is a cold start — a freshly added instance
should not take full traffic the instant it becomes eligible. The ramp is measured from the first request for
that rule (not process start), and a refusal during the ramp still reports the configured limit in
`x-ratelimit-limit-requests`. The decorator wraps any of the five algorithms.

**Order and cost.** api-key rules are evaluated before instance rules. A refusal returns `429` with
`Retry-After`, and **charges already made are not rolled back**: a request rejected by an instance rule has
still consumed its caller's api-key budget. Buffering charges to roll them back needs a compensating write per
refusal and can race with concurrent requests on the same key; the chosen trade-off errs toward sending fewer
requests upstream.

**Two things that are deliberately different from a naive implementation:**

- **The Lua scripts read `redis.call('TIME')`, not the caller's clock.** Application clocks drift between
  replicas, so a window boundary computed locally is a different instant on each one; the effective window then
  stretches by the skew. Redis server time is one clock for all replicas.
- **A refusal never returns `-1`.** The scripts answer `>= 0` (admitted, remaining quota), `<= -2` (refused,
  retry after `-value - 1` ms), and `-1` only ever comes from the Java side when the Redis call itself failed.
  The first draft returned `-wait`, which collided with that failure sentinel whenever the wait rounded to 1 ms
  — a refusal would have been read as "Redis is down" and let through.

`gateway.redis.enabled` decides whether the Redis algorithms run at all. An explicit switch, not "is a
template bean present": Spring Boot auto-configuration always supplies one when the starter is on the classpath,
even with no server behind it. With Redis off, the Redis algorithm names fall back to the local sliding window
and log a warning; with Redis on but unreachable at runtime, the limiters fail open (allow) rather than turn a
dependency outage into a site-wide `429`.

## The control plane

`config_version` is the single source of truth for the topology: one row is one complete payload (services,
instances, routes, rate limits, tunables), and rows are only ever appended.

- **Startup** loads the newest row into the snapshot. An empty table means the `gateway.bootstrap` configuration
  runs as-is and no row is written for it.
- **Writing** is `INSERT version = max + 1` inside a transaction, then a `PUBLISH` on `gateway:config`.
- **Subscribing** replicas reload on a message only when it names a *newer* version than they have applied; an
  older or duplicate message must not pull a replica backwards.
- **A reconciler** compares the database's newest version to the applied version every five seconds. That is
  the safety net for a lost broadcast, a replica that started between two messages, or Redis being off
  entirely.
- **Rollback appends.** It reads an old payload and writes it as the newest version; nothing is deleted, so the
  history stays auditable and rolling back a rollback is just another rollback.
- `api_key` is a separate table that is **not** part of the version history, so a rollback never resurrects or
  removes a key.

| Method | Path | Notes |
| --- | --- | --- |
| GET | `/admin/api/versions` | Every version, newest fields inline, `current` flagged |
| POST | `/admin/api/versions` | Publish a payload; optional `description`. Broadcasts |
| POST | `/admin/api/versions/{v}/rollback` | Append version `v` as the newest. Broadcasts |
| GET | `/admin/api/applied-version` | What this replica is running, plus what the database holds |

`X-Admin-Token` guards `/admin/api/**` when `gateway.admin.token` is set (`/admin/index.html` is public so the
console can load and ask for the token). The audit trail records a hash of the token, never the token.

## Protocols

Four adapters, one SPI (`ProtocolAdapter`). A service's `adapter-type` picks one; the core never references a
concrete protocol.

| `adapter-type` | Upstream path | Credential header | Shape notes |
| --- | --- | --- | --- |
| `openai` | `POST /v1/chat/completions` | `Authorization` | Baseline |
| `anthropic` | `POST /v1/messages` | `x-api-key` | system prompt is a top-level field, not a message role; `max_tokens` required |
| `gemini` | `POST /v1beta/models/{model}:generateContent` | `x-goog-api-key` | model in the path; role `assistant` → `model`; system → `systemInstruction` |
| `ollama` | `POST /api/chat` | — | NDJSON stream; `done:true` ends it |

Adding a protocol is a new class in `modelgate-adapters` plus a config change; the core does not change. Not
modelled: tool calling, multimodal content parts, `response_format`, `n`. Tool calling in particular is
deliberately out of scope — its mapping across four protocols is a large amount of protocol detail and little
of the backend depth this gateway is about.

## Observability

Micrometer meters, scrapable at `/actuator/prometheus`. Names below are the Micrometer form; Prometheus
appends `_seconds` to timers and `_total` to counters (`gateway.request.duration` → `gateway_request_duration_seconds`).

| Meter | Tags | Notes |
| --- | --- | --- |
| `gateway.request.duration` | `service`, `instance`, `adapter`, `stream`, `outcome` | per-instance drilldown; `outcome` ∈ `success` / `failure` / `rejected` / `cancelled` |
| `gateway.request.latency` | — | every request in one untagged timer, so its percentiles are the gateway-wide ones |
| `gateway.requests` | `outcome` | one counter per outcome; totals are sums, and an outcome that never happened is simply absent |
| `gateway.ttft` | `model` | streaming time to first token |
| `gateway.tokens` | `model`, `type` | `type` ∈ `prompt` / `completion` |
| `gateway.ratelimit.rejected` | `scope` | |
| `gateway.client.disconnect` | — | |
| `gateway.call_record.dropped` | — | a full call-record queue drops rather than blocks |

**Why three request meters.** The tagged timer answers "which instance is slow" but cannot answer "how slow is
the gateway": a percentile cannot be summed, and the median over per-tag timers is not the latency of the
traffic — one slow failure timer beside a thousand fast success timers would win. `gateway.request.latency` is
the untagged roll-up whose own percentiles are the real ones, and `gateway.requests` is the counter whose sums
are the real totals.

An instance that was never selected (a 503 or a 429) carries `instance=""` and `adapter=""`, not a null — the
empty string is how "not applicable" is said, and Micrometer does not accept null.

`gateway.circuit_state` and `gateway_fallback` are **not** implemented yet: circuit state is a pull-type gauge
with a different collection model, and fallback does not exist (the breaker refuses a request, it does not
route it somewhere else).

**Call history.** `call_record` gets one row per completed call, written by a background flusher — a bounded
queue (4096) flushed every 500 ms in batches of up to 200. When the queue is full the record is dropped and
`gateway.call_record.dropped` is incremented: losing an audit row is cheaper than blocking a request behind a
slow database. `GET /admin/api/calls?offset=&limit=` pages the rows; `totalCost` is `SUM(cost)` over the whole
table, not just the page.

**Pricing.** `model_price` is per million tokens. The table is cached in memory at startup and refreshed on
every `PUT /admin/api/pricing/{model}`; `cost` is stamped onto the `call_record` at write time, so a later price
change never rewrites history. Editing the table by hand does not take effect until the next admin write or a
restart. An unpriced model costs zero — a gateway that refused to answer over a missing price would be worse
than one that records zero.

## The governance chain

```
model alias → service → candidate endpoints → filter → balance → send → record
```

1. **Resolve.** A route maps a public alias onto one service; the service names the protocol and the balancing
   policy; the instances behind it are the candidates.
2. **Filter.** An instance is skipped when its health says `DOWN`. Circuit state is *not* filtered here, and that
   is deliberate — see below.
3. **Balance.** The configured policy picks one: `swrr` (smooth weighted round-robin, the default),
   `least-in-flight`, or `rendezvous` (sticky by `X-Affinity-Key`).
4. **Acquire.** The chosen instance's breaker is asked for a permit. This is the only call that migrates an
   `OPEN` breaker whose timeout has elapsed into `HALF_OPEN`, and the only call that hands out the single probe
   permit. If it refuses — another request already holds the probe — the instance is dropped and the policy
   picks again.
5. **Record.** The exchange's outcome feeds the breaker and the in-flight counter. A request that fails because
   the *client* went away is not an upstream fault and is not counted.

### Circuit breaker: rate, not streak

The breaker trips on the failure **rate** over a sliding window, and only when the window holds at least
`circuit-min-requests` requests. Ten thousand healthy calls followed by five failures is a 0.05% error rate,
and the breaker stays closed; a breaker that counted consecutive failures would have tripped on it. That
distinction is the point of the design, not an implementation detail.

`HALF_OPEN` admits exactly one probe. The permit is released by the probe's outcome, by an explicit release, or
by `circuit-probe-timeout-ms` elapsing — the last one matters because a probe stuck on a half-open TCP
connection would otherwise stall the breaker forever.

### Health is the probe's job

A failed request does not mark an instance `DOWN`; it only feeds the breaker. Letting both react would remove
the instance from the candidate list after a handful of failures — before the breaker could reach its own
minimum volume — so the instance would be excluded by a mechanism the operator never configured, and the
breaker would never trip. Active probing (`health-path`) answers "is this endpoint reachable"; a failed request
answers "this call failed". An instance with no `health-path` is not probed at all.

## Modules

| Module | Responsibility |
| --- | --- |
| `modelgate-spi` | The contracts: canonical chat models and the `ProtocolAdapter` interface. No framework. |
| `modelgate-core` | Everything between the wire and the upstream: access layer, routing, circuit, health, balancing, pipeline, error handling. |
| `modelgate-adapters` | Protocol implementations. New provider = new adapter here, core untouched. |
| `modelgate-boot` | The Spring Boot application: configuration, wiring, end-to-end tests. |

Dependency direction is fixed: `boot → core → spi` and `boot → adapters → spi`. Core never compiles against
an adapter, which is what makes adding a protocol a one-module change.

## Build and test

Requires JDK 17. On this machine the default `JAVA_HOME` points at an unrelated JDK 8, so the wrapper script
sets it:

```powershell
.\scripts\mvn.ps1 test                # all modules
.\scripts\mvn.ps1 -pl modelgate-core -am test
```

## Configuration

The topology comes from `gateway.bootstrap`. A service is a protocol plus a set of endpoints; a route is a
public model alias pointing at one service.

```yaml
gateway:
  bootstrap:
    services:
      - name: local
        adapter-type: openai
        load-balancer: swrr
        enabled: true
    instances:
      - name: local-1
        service: local
        base-url: http://127.0.0.1:11434
        model-name: llama3.1
        weight: 1
        enabled: true
        health-path: /health
        headers:
          Authorization: "Bearer not-needed-for-local"
    routes:
      - model-alias: llama3.1
        service: local
        priority: 1
        enabled: true
    tunables:
      first-token-timeout-ms: 30000
      idle-timeout-ms: 60000
      circuit-window-ms: 10000
      circuit-min-requests: 20
      circuit-failure-rate: 0.5
      circuit-open-ms: 30000
      circuit-probe-timeout-ms: 2000
      health-interval-ms: 5000
      health-failure-threshold: 3
      retry-max-attempts: 2
```

Defaults: `enabled` `true`, `weight` `1`, `priority` `0`, `headers` empty, `load-balancer` `swrr`, `health-path`
unset (no active probing). The `tunables` defaults are the values above.

**The two streaming budgets are enforced.** `first-token-timeout-ms` bounds the wait for the first streamed
chunk; `idle-timeout-ms` bounds the gap between chunks once the stream is under way. Exceeding either closes
the stream with `504` and an error code of `upstream_timeout` or `upstream_idle_timeout`. A timeout counts as
an upstream fault — the breaker sees it the same way it sees a 502, because an upstream that goes silent is at
fault, not the caller. Both are read from the snapshot in force at call time, so a config change applies to the
**Retries are on, for the non-streaming path only.** `retry-max-attempts` is the total number of attempts (2
= one try plus one retry). A retry is only allowed when the failure was before any bytes reached the caller and
the upstream is at fault: a connection failure, a 5xx, or our own stream timeout. A 4xx is not retried (it is
the caller's mistake), nor is a 429 (a quota refusal), nor a decode failure. **Streaming is never retried**: a
stream that has emitted one chunk has already shown the caller the start of an answer. Each retry moves to an
instance not yet tried for this request; a retried-then-succeeded request is counted once, as a success, and
`gateway.request.retry` counts the attempts that were retried.

`health-failure-threshold` is part of the schema but has no effect today — health is decided by the active
probe (see below).

`X-Affinity-Key` on a request pins it to one endpoint under the `rendezvous` policy; without it that policy
behaves like `swrr`.

**Data-plane authentication is opt-in.** `gateway.auth.enabled` defaults to `false`, which is the behaviour
every earlier version had: `X-Api-Key` is optional and only feeds the `api_key`-scoped rate-limit rules. With it
on, `/v1/**` requires an `X-Api-Key` whose identity (the same 16-hex SHA-256 truncation the limiter uses) is a
registered, enabled row in `api_key`; anything else is `401 invalid_api_key`. Keys registered through
`POST /admin/api/apikeys` are usable on the next request — the allow-list is a snapshot refreshed on every
admin write, not a per-request database lookup.

## Running

```powershell
.\scripts\mvn.ps1 -pl modelgate-boot -am package "-DskipTests"
java -jar modelgate-boot\target\modelgate-boot-0.1.0-SNAPSHOT.jar
```

`scripts\run-local-smoke.ps1` starts a throwaway upstream on port 19999 (Python), packages the gateway, and
runs it against that upstream with profile `smoke` on port 18080 — so the two paths below work with no model
and no API key. Ctrl+C stops both.

`-am` on `spring-boot:run` would also try to launch the parent POM, which has no main class; that is why the
smoke script goes through the jar.

**Two replicas.** `scripts\run-cluster-demo.ps1` starts a shared H2 over TCP, a Redis container, a stub
upstream and two gateway JVMs (profile `cluster`, ports 18081 / 18082), then checks the three things that only
a real multi-replica setup shows: a config version published on one replica reaches the other through the
Redis broadcast; with Redis stopped the reconciler still converges; and request counters are per replica. The
record of one run is in [`docs/cluster-demo.md`](docs/cluster-demo.md).

Non-streaming:

```bash
curl http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama3.1","messages":[{"role":"user","content":"hi"}]}'
```

Streaming:

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama3.1","messages":[{"role":"user","content":"hi"}],"stream":true}'
```

List the aliases this gateway serves:

```bash
curl http://127.0.0.1:8080/v1/models
```

The three commands above assume the default profile on port `8080`. The smoke profile listens on `18080`
instead — substitute the port when running it.

## Console

A Vue 3 + Vite + TypeScript SPA, built into `modelgate-boot/src/main/resources/static/admin`, so it ships in the
jar and is served at `/admin/index.html` (`/admin` redirects there). The token is typed into the header of the
page and held in `sessionStorage`; it is sent as `X-Admin-Token` on every `/admin/api` call. The page has to load
before a token can be entered, so the token filter guards `/admin/api/**` only.

```powershell
cd console
npm install
npm run build      # writes the bundle into modelgate-boot's static/admin
npm run dev        # port 5174, proxies /admin/api to 127.0.0.1:8080
```

Eight pages, each fed only by the API below — no hard-coded numbers:

| Page | Shows |
| --- | --- |
| Overview | QPS, error rate, P50/P95/P99, active instances, open circuits, calls and cost; health pie and instances-per-service bar |
| Services | Services with their protocol, balancer and instances; per-instance health and circuit state |
| Routes | Every model alias → service mapping, priority, enabled |
| Rate limits | Every rule: scope, target, algorithm, limit, window, warm-up |
| Circuits & health | Per-instance breaker state, failure rate, window counts, opened-at; health |
| API keys | Register (hashed on arrival, never stored raw), list, delete |
| Call history | Paged `call_record` rows: status, tokens, cost, duration, TTFT, error code |
| Usage & billing | Price table with upsert, config versions, applied vs latest, rollback |

## Load test

`scripts/loadtest/StubUpstream.java` (a 200-thread `com.sun.net.httpserver` with paced SSE frames) and
`scripts/loadtest/LoadTest.java` (a single-file JDK 17 client, fixed-request and streaming modes) measure what the
gateway costs. The measured numbers, the machine they were measured on, and the reproduction commands are in
[`docs/loadtest/2026-12-24-loadtest.md`](docs/loadtest/2026-12-24-loadtest.md). Headline, on loopback:

- **fixed cost, measured at 1–20 in flight: p50 +2 to +4 ms.** Both legs against the same multi-threaded stub,
  so neither side's queue explains the other.
- at 50 in flight the delta grows to +13 to +18 ms and throughput halves (2075 → 1084 req/s): two HTTP
  exchanges in flight instead of one, on one machine. That is the extra hop, not CPU.
- the gateway's own JSON + metric arithmetic is **~5.4 µs per request** (probe in
  `modelgate-boot/src/test/java/com/modelgate/perf/`), so it is not what the milliseconds are made of.
- streaming, 10 concurrent: time to first token p50 +3 ms (1 → 4 ms), throughput within noise
- sustained streaming concurrency (success ≥ 99%): **200 streams**; 400 drops to 4.7% errors with p50 at 613 ms
- gateway working set ≈ 540–556 MB with default heap, moves ~15 MB under 200 concurrent requests

The profile `loadtest` (`application-loadtest.yml`) raises the breaker thresholds so the measurement is of the
gateway, not of the breaker tripping.

## Endpoints

| Method | Path | Notes |
| --- | --- | --- |
| POST | `/v1/chat/completions` | Streaming and non-streaming, OpenAI request and response shape |
| GET | `/v1/models` | Every enabled route alias |
| GET | `/actuator/prometheus` | Micrometer meters, Prometheus text format |
| GET | `/admin/index.html` | The console bundle (public; `/admin` redirects here) |
| GET | `/admin/api/overview` | Topology counts, open circuits, down instances, calls, cost, and the headline metrics: `requestCount`, `errorCount`, `errorRate`, `cancelledCount`, `qps`, `p50Ms`, `p95Ms`, `p99Ms` |
| GET | `/admin/api/services` | Services with instances, health and circuit state |
| GET | `/admin/api/routes` | Model alias → service, priority, enabled |
| GET | `/admin/api/ratelimits` | Every rule |
| GET | `/admin/api/circuits` | Per-instance breaker snapshot |
| GET | `/admin/api/apikeys` | Registered keys (identity only, never the raw key) |
| POST | `/admin/api/apikeys` | Register `{name, key}`; hashed to a 16-hex identity |
| DELETE | `/admin/api/apikeys/{id}` | Remove a registration |
| GET | `/admin/api/calls` | Call history, `offset`/`limit`; `{records, total, totalCost}` |
| GET | `/admin/api/pricing` | Every price in the cache |
| PUT | `/admin/api/pricing/{model}` | Upsert a price: `{inputPerMtok, outputPerMtok, currency}` |

The overview's QPS / error rate / latency numbers come from the meters, not from `call_record`: a 429 or a 503
never reaches an upstream and is never written to history, so a database aggregate would report a healthier
error rate than the gateway served. `requestCount` / `errorCount` / `cancelledCount` are sums over
`gateway.requests` (failures and rejections are errors; a client disconnect is reported on its own);
`p50Ms` / `p95Ms` / `p99Ms` are the percentiles of `gateway.request.latency`; `qps` is the average over the
process uptime, not an instantaneous rate.

`/admin/api/overview` responds with `requestCount`, `errorCount`, `errorRate`, `cancelledCount`, `qps`,
`p50Ms`, `p95Ms`, `p99Ms` alongside the topology counts and `appliedVersion` / `latestVersion` (the applied
version and the newest row in the database — they differ when a replica has fallen behind).

Errors use the OpenAI envelope: `{"error":{"message","type","code"}}`. Status codes: `400` invalid request,
`404` unknown model, `429` rate limited (with `Retry-After` and `x-ratelimit-*`), `502` upstream failure,
`503` no reachable endpoint.

## What this gateway does not do

- No login page or user model: one shared token, held in `sessionStorage`. No RBAC.
- No authentication unless you turn it on: `gateway.auth.enabled=false` by default, in which case `X-Api-Key`
  is optional. Set it to `true` and `/v1/**` requires a registered key (`401 invalid_api_key` otherwise).
- No retries on streaming: `retry-max-attempts` applies to the non-streaming path only, because a stream that
  has emitted a chunk cannot be replayed.
- No warm-up *beyond* the rate limiter: `warmupMs` ramps a rule's limit up from 1 over its window, but there
  is no connection-pool or JIT pre-warm of an instance, and the ramp is client-side (it does not coordinate
  across replicas).
- No fallback routing: the breaker refuses a request, it does not send it to another instance.
- No `gateway.circuit_state` / `gateway_fallback` meters (see Observability).
- No tools, multimodal content parts, `response_format`, or `n`. A content array is rejected with a clear
  message rather than silently flattened.
