# ModelGate

A unified access gateway for large language models: one OpenAI-compatible endpoint in front of any number of
upstream providers. Requests are routed to a configured endpoint, translated by a protocol adapter, and the
response — streaming or not — comes back in the OpenAI wire format, so existing SDKs work unchanged.

Current milestone: **M2, governance chain.** Requests are filtered by health and circuit state, then balanced
across the survivors. Rate limiting, the control-plane persistence layer, and the admin console follow.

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
`circuit-min-requests` requests. Ten thousand healthy calls followed by five failures is a 0.83% error rate,
and the breaker stays closed; a breaker that counted consecutive failures would have tripped on 0.05%. That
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
unset (no active probing). The `tunables` defaults are the values above. `first-token-timeout-ms` and
`idle-timeout-ms` are the streaming budgets the pipeline will honour once the streaming timeouts land;
`retry-max-attempts` is reserved for the same step. `health-failure-threshold` is part of the schema but has no
effect today — health is decided by the active probe (see below).

`X-Affinity-Key` on a request pins it to one endpoint under the `rendezvous` policy; without it that policy
behaves like `swrr`.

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

## Endpoints

| Method | Path | Notes |
| --- | --- | --- |
| POST | `/v1/chat/completions` | Streaming and non-streaming, OpenAI request and response shape |
| GET | `/v1/models` | Every enabled route alias |

Errors use the OpenAI envelope: `{"error":{"message","type","code"}}`. Status codes: `400` invalid request,
`404` unknown model, `502` upstream failure, `503` no reachable endpoint.

## What M2 does not do

- One protocol (`openai`). Anthropic, Gemini, and Ollama adapters come next.
- No rate limiting yet: the circuit breaker is the only load shedder.
- No persistence: the topology is whatever `gateway.bootstrap` says at startup. Circuit and health state live
  in memory and reset on restart.
- No admin console and no metrics endpoint.
- No tools, multimodal content parts, `response_format`, or `n`. A content array is rejected with a clear
  message rather than silently flattened.
