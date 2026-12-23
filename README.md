# ModelGate

A unified access gateway for large language models: one OpenAI-compatible endpoint in front of any number of
upstream providers. Requests are routed to a configured endpoint, translated by a protocol adapter, and the
response — streaming or not — comes back in the OpenAI wire format, so existing SDKs work unchanged.

Current milestone: **M1, OpenAI-compatible passthrough.** Routing rules, rate limiting, circuit breaking, and
the admin console follow.

## Modules

| Module | Responsibility |
| --- | --- |
| `modelgate-spi` | The contracts: canonical chat models and the `ProtocolAdapter` interface. No framework. |
| `modelgate-core` | Everything between the wire and the upstream: access layer, routing, pipeline, error handling. |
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
        enabled: true
    instances:
      - name: local-1
        service: local
        base-url: http://127.0.0.1:11434
        model-name: llama3.1
        weight: 1
        enabled: true
        headers:
          Authorization: "Bearer not-needed-for-local"
    routes:
      - model-alias: llama3.1
        service: local
        priority: 1
        enabled: true
```

`enabled` defaults to `true`, `weight` to `1`, `priority` to `0`, and `headers` to empty.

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

## What M1 does not do

- One protocol (`openai`). Anthropic, Gemini, and Ollama adapters come next.
- No rate limiting, circuit breaking, or load balancing: the first configured endpoint wins.
- No persistence: the topology is whatever `gateway.bootstrap` says at startup.
- No tools, multimodal content parts, `response_format`, or `n`. A content array is rejected with a clear
  message rather than silently flattened.
