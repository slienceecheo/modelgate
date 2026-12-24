# ModelGate architecture

One OpenAI-compatible endpoint in front of four upstream protocols, with the routing, protection and
observation a gateway owes its callers. This page is the map: what the pieces are, how a request travels, and
which decisions are the interesting ones.

## Modules

```
modelgate-spi        contracts — canonical chat models + ProtocolAdapter. No framework.
modelgate-core       access, routing, circuit/health, balancing, rate limiting, pipeline, control plane, observe
modelgate-adapters   OpenAI / Anthropic / Gemini / Ollama protocol implementations
modelgate-boot       Spring Boot application, configuration, Flyway migrations, integration tests
console/             Vue 3 + Vite admin console, built into modelgate-boot/src/main/resources/static/admin
```

Dependency direction is fixed: `boot → core → spi` and `boot → adapters → spi`. Core never compiles against an
adapter — adding a protocol is a new class in `modelgate-adapters` plus a config entry, nothing else.

## Data plane — one request

```
POST /v1/chat/completions
  │
  ├─ RequestIdWebFilter     assigns/echoes X-Request-Id, records the start timestamp
  ├─ DataPlaneAuthFilter    when gateway.auth.enabled: X-Api-Key must be a registered identity, else 401
  ├─ ApiKeyIdentity         X-Api-Key → 16-hex identity (used by api_key rate-limit rules)
  │
  ├─ RouteResolver          model alias → service → candidate instance views
  ├─ CandidateSelector      filter health → pick (load balancer) → tryAcquire the circuit permit
  ├─ RateLimitChain         api_key rules first, then instance rules; refusal costs quota already charged
  ├─ ProtocolAdapter.encode canonical → the upstream's wire request
  ├─ UpstreamClient         WebClient POST (streaming or not); non-2xx → UpstreamException(502)
  ├─ ProtocolAdapter.decode / decodeStream → canonical chunks
  ├─ retry (non-streaming)  5xx / transport / timeout, to an instance not yet tried, up to retryMaxAttempts
  ├─ stream timeouts        firstTokenTimeoutMs for the first chunk, idleTimeoutMs between chunks
  │                         → UpstreamTimeoutException(504, upstream_timeout / upstream_idle_timeout)
  ├─ OpenAiSseBridge        canonical chunks → OpenAI-compatible SSE frames, terminal data: [DONE]
  └─ OutcomeRecorder        breaker, health, in-flight counters
     MetricsRecorder        gateway.request.duration{...}, gateway.request.latency, gateway.requests, ttft, tokens
     CallRecorder           bounded queue → batched call_record rows
     PricingService         cost from the in-memory price table
```

A response is encoded, decoded and re-encoded the same way whatever protocol sits behind it.

### The governance chain

```
model alias → service → candidate instances → filter → balance → send → record
```

1. **Resolve.** A route maps a public alias to one service; the service names the protocol and the balancing
   policy; its instances are the candidates.
2. **Filter** on health only — a `DOWN` instance is skipped.
3. **Balance** with `swrr` (smooth weighted round-robin, the default), `least-in-flight`, or `rendezvous`
   (sticky by `X-Affinity-Key`).
4. **Acquire.** Call `tryAcquire()` on the chosen instance's breaker. That call is the only thing that moves an
   expired `OPEN` breaker to `HALF_OPEN`, and the only thing that hands out the single probe permit. If it
   refuses (someone else holds the probe), drop that instance and pick again.
5. **Record** the outcome. Client cancellations are not upstream faults.

### Decisions worth knowing

**Breaker on failure *rate*, with a minimum volume.** Ten thousand healthy calls followed by five failures is
a 0.05 % error rate and the breaker stays closed; a streak counter would have tripped on the fifth. It opens only
once the window holds at least `circuitMinRequests` requests. `HALF_OPEN` admits exactly one probe, whose
permit is released by the outcome, by `release()`, or by `circuitProbeTimeoutMs` elapsing.

**Health is the probe's answer, not a failed request's.** A passive failure counter would take an instance out
of rotation after a few failures — before the breaker could collect enough requests to reach its own minimum
volume — so the breaker would never trip and the instance would be excluded by a mechanism nobody configured.
Active probing (`healthPath`) answers "is this endpoint reachable"; failed requests answer "this call failed".

**Rate limiting: the Lua scripts read `redis.call('TIME')`, not the caller's clock.** Application clocks drift
between replicas; a window boundary computed locally is a different instant on each one, which stretches the
effective window by the skew. The scripts are also careful about their return value: `>= 0` admitted,
`<= -2` refused (`retryAfter = -value - 1`), and `-1` **only** ever produced by the Java side when the Redis
call failed — a refusal is `-(wait + 1)` so it can never collide with that sentinel.

**Sub-bucket sliding window.** The sorted-set window keeps one member per admitted request — 1000 requests/s
means 1000 members per key. The bucketed variant keeps a fixed number of counters per key (10 by default)
and weights the oldest bucket by how much of it is still in the window; the error is bounded by one bucket and
memory is constant. Both are offered; the exact one stays for comparison.

**No rollback on refusal.** api-key rules run before instance rules. A request refused by an instance rule
has still consumed its caller's api-key budget. Buffering charges to roll them back needs a compensating
write per refusal and can race with concurrent requests on the same key; the trade-off errs toward sending
fewer requests upstream.

**Fallback to local when Redis is off.** `gateway.redis.enabled=false` makes the two Redis algorithms run as
the local sliding window and logs a warning. Redis being unreachable at runtime is different: the limiters
fail **open** and the error is counted.

## Control plane

`config_version` is the single source of truth for the topology: one row is one complete payload (services,
instances, routes, rate limits, tunables), and rows are only ever appended.

- **Startup** loads the newest row into an immutable `ConfigSnapshot` held in an `AtomicReference`; the data
  plane reads it lock-free. An empty table means the `gateway.bootstrap` config runs as-is and no row is
  written for it.
- **Writing** is `INSERT version = max + 1`, then `PUBLISH gateway:config`. Both the append and the publish
  retry on a version collision.
- **Subscribing** replicas reload only when a message names a newer version than the one they applied.
- **A reconciler** compares the database's newest version with the applied version every 5 s — the safety net
  for a lost broadcast, a replica that started between two messages, or Redis being off.
- **Rollback appends.** It reads an old payload and writes it as the newest version; nothing is deleted.
- On a snapshot swap, listeners reconcile the breaker and health registries: vanished instances lose their
  state, new ones get a fresh breaker.

`api_key` is a separate table, not part of the version history, so a rollback never touches a key.

## Observation

Micrometer meters, scrapable at `/actuator/prometheus`:

| Meter | Tags |
| --- | --- |
| `gateway.request.duration` | `service`, `instance`, `adapter`, `stream`, `outcome` (`success` / `failure` / `rejected` / `cancelled`) |
| `gateway.request.latency` | none — one untagged timer, so its percentiles are the gateway-wide percentiles |
| `gateway.requests` | `outcome` — one counter per outcome, the source of the overview's totals |
| `gateway.ttft` | `model` |
| `gateway.tokens` | `model`, `type` (`prompt` / `completion`) |
| `gateway.ratelimit.rejected` | `scope` |
| `gateway.client.disconnect` | — |
| `gateway.call_record.dropped` | — |

A rejected request carries empty `instance`/`adapter` — Micrometer does not accept null tag values, and an
instance that was never chosen has no name.

**Call history** is written by a background flusher: a bounded queue (4096) drained every 500 ms in batches of
200. A full queue **drops** the record and increments `gateway.call_record.dropped` — losing an audit row is
cheaper than blocking a request behind a slow database. `GET /admin/api/calls?offset=&limit=` pages it.

**Pricing** is per million tokens, cached in memory at startup and refreshed on every admin write. Cost is
stamped onto the `call_record` at write time, so a later price change never rewrites history. An unpriced
model costs zero.

**The numbers on the overview page** come from the meters, not from `call_record`: a 429 or a 503 never
reaches an upstream and is therefore never written to the history, so a database aggregate would report a
healthier error rate than the gateway served.

Which meters, though, is not incidental. The tagged timer answers "which instance is slow" but cannot give the
gateway's own percentiles: a percentile cannot be summed, and the median over per-tag timers lets one slow
failure timer outvote a thousand fast successes. So there are three request meters — the tagged timer for
drilldown, `gateway.request.latency` (untagged) whose percentiles are the real distribution, and
`gateway.requests` (counter, tagged by outcome) whose sums are the real totals. `cancelled` is counted and
reported separately: a client hanging up is not a gateway error.

## Console

A Vue 3 + Vite + TypeScript SPA served from the jar at `/admin/index.html` (boot's static resources).
Hash routing (`/#/overview`) — no SPA fallback needed. `X-Admin-Token` is typed into the page, kept in
sessionStorage, and sent on every `/admin/api` call. `AdminTokenFilter` guards `/admin/api/**` only, since the
page has to load before a token can be entered, and it decides with the same `PathPattern` the router uses
rather than a prefix test on the raw path: a prefix test misses matrix-parameter paths like
`/admin;x/api/overview`, which Spring routes to the guarded handler all the same. Eight pages: overview,
services, routes, rate limits, circuits & health, API keys, call history, usage & billing.

## Deliberately not done

- **Retries on streaming.** `retryMaxAttempts` applies to the non-streaming path only: once a stream has
  emitted a chunk the caller has seen the start of an answer, and replaying it would duplicate or contradict
  that. The streaming budgets *are* enforced (see "one request" above).
- **Warm-up beyond the rate limiter.** `warmupMs` ramps a rule's limit from 1 up to the configured value over
  its window, starting at the rule's first request; there is no connection-pool or JIT pre-warm, and the ramp
  is client-side (it does not coordinate across replicas).
- **`gateway.circuit_state` and `gateway.fallback` meters.** Circuit state is a pull-type gauge with a
  different collection model, and there is no fallback routing (the breaker refuses a request, it does not
  send it elsewhere).
- **Tool calling, multimodal content parts, `response_format`, `n`.** Out of scope per the design; a content
  array is rejected with a clear message rather than silently flattened.
- **Authentication on the data plane by default.** It exists but is off (`gateway.auth.enabled=false`), which
  is the documented default; turn it on and `/v1/**` demands a registered key. What is not there is any
  per-key quota or billing — the identity is used for rate-limit scoping only.
- **PII, audit log, RBAC, Kubernetes operator.**
