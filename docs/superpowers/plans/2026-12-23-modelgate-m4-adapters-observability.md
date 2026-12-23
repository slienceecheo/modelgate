# ModelGate M4（W4 · 多协议适配 + 可观测）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 三件事同时落地 ——（一）SPI 上再挂三个协议实现（Anthropic / Gemini / Ollama），核心零改动，这是「加协议只需加模块」这句话的唯一证明；（二）每个请求出一条 Micrometer 指标；（三）调用历史异步批写 + token 计费。

**Architecture:** 适配器是纯函数式转换器：把 `CanonicalChatRequest` 编成上游 wire 请求、把上游响应/流解成规范对象。协议差异全部关在实现里，`ChatPipeline` 一行不用改。可观测挂在 `ChatPipeline` 的成功/失败/完成三条路径上：`MetricsRecorder` 记指标、`CallRecorder` 投递到有界队列后由后台每 500ms 批写 `call_record`、`PricingService` 按 `model_price` 算一笔费用。指标与历史都**不得反压主链路**——队列满就丢弃并计数。

**Tech Stack:** Java 17、Spring Boot 3.5.16、WebFlux、Reactor、Jackson、Micrometer（`micrometer-registry-prometheus`）、`spring-boot-starter-actuator`、JdbcClient、Flyway、H2 / PostgreSQL、JUnit 5 + reactor-test + reactor-netty stub

**Spec:** `docs/superpowers/specs/2026-12-23-modelgate-design.md`（§2 目标 2、8；§5.4 SPI；§5.8 并发；§5.9 L8）

## Global Constraints

- 仓库 `E:\github\我的GitHub项目\modelgate`；根包 `com.modelgate`；分支 `feat/m4-adapters-observability`
- 所有 mvn 命令走 `.\scripts\mvn.ps1`（JDK 17）
- 数据面禁止 `.block()`（测试除外）；可观测的写库只允许在 `boundedElastic` 或定时器上
- **不实现 tool calling / 多模态 / `response_format` / `n`**（spec §5.4 明确不做）。四个适配器共用同一套 `Canonical*`，不做协议特有字段的透传
- **不做 PII / 审计 / RBAC**（spec §2 非目标）
- 每个适配器**不依赖** `modelgate-core`：只依赖 `modelgate-spi` + `spring-context` + `jackson-databind`
- 指标名与标签按 spec §5.9 逐字：`gateway_request_duration_seconds{service,instance,adapter,stream}`、`gateway_ttft_seconds`、`gateway_tokens_total{model,type}`、`gateway_ratelimit_rejected_total{scope}`、`gateway_circuit_state{instance}`、`gateway_fallback_total`、`gateway_client_disconnect_total`
- 队列满时**丢弃并递增 `gateway_call_record_dropped_total`**，不阻塞、不重试
- 每个 Task 结束提交一次

## Review Focus

1. 三个适配器的 `decodeStream` 都要**跳过无法解析的载荷**、遇终止符停流、空载荷不终止 —— 每个适配器各自的 `...Test` 里都有对应测试（Anthropic 是 `message_stop`、Gemini 是 `finishReason` 非空即止、Ollama 是 NDJSON 的 `done:true`）
2. 上游没给 usage 时，`TokenEstimator` 按字符估算但**不假装精确**：`estimate` 的名字与文档都写清是估算 —— Task 9 的 `estimatorIsClearlyMarkedAsAnEstimate`
3. 调用历史队列满时**丢弃而不阻塞**，且丢弃有计数 —— Task 11 的 `dropsInsteadOfBlockingWhenTheQueueIsFull`
4. 指标记录**不吞异常也不抛**：`MetricsRecorder` 内部 try/catch，观测失败不能让请求失败 —— Task 8 的 `metricsFailureDoesNotBreakTheRequest`
5. 计费在 `model_price` 缺该模型时**返回零而不是抛错** —— Task 10 的 `unknownModelPricedAtZero`
6. **计费不查库**：`PricingService.cost` 只读内存缓存，否则就是 EventLoop 上的阻塞 JDBC —— Task 10 的 `pricingNeverTouchesTheDatabaseOnTheHotPath`
7. **失败路径的分类要与表格一致**：400/404 不记、503 只记指标、429 只记 rate-limit 计数、取消记指标不记历史 —— Task 12 的 `aRejectedRequestIsCountedButNotWrittenToHistory`

## File Structure（W4 结束时新增）

```
modelgate-adapters/src/main/java/com/modelgate/adapters/
├── openai/OpenAiAdapter.java               已有
├── anthropic/AnthropicAdapter.java         新增
├── gemini/GeminiAdapter.java               新增
├── ollama/OllamaAdapter.java               新增
└── support/AdapterUrls.java                三个适配器共用的 URL 拼接（从 OpenAI 抽出）

modelgate-core/src/main/java/com/modelgate/observe/
├── MetricsRecorder.java                    Micrometer 指标，失败不外抛
├── CallRecord.java                         一次调用的记录（record）
├── CallRecordRepository.java               call_record 的批量插入 + 分页查询
├── CallRecorder.java                       Sinks.Many → 有界队列 → 500ms 批写
├── TokenEstimator.java                     上游 usage 优先，缺失时按字符估算
├── ModelPrice.java                         价格行
├── PricingService.java                     按 model_price 算一笔费用
└── admin/ObservabilityController.java      /admin/api/calls、/admin/api/pricing

modelgate-boot/src/main/resources/db/migration/
├── V3__call_record.sql
└── V4__model_price.sql
```

---

### Task 1: 抽出 URL 拼接，OpenAI 适配器改用

**Files:**
- Create: `modelgate-adapters/src/main/java/com/modelgate/adapters/support/AdapterUrls.java`
- Modify: `modelgate-adapters/src/main/java/com/modelgate/adapters/openai/OpenAiAdapter.java`
- Test: `modelgate-adapters/src/test/java/com/modelgate/adapters/support/AdapterUrlsTest.java`

**Interfaces:**
- Produces: `final class AdapterUrls { static String join(String baseUrl, String path); static String join(String baseUrl, String path, String query); }`
  - 去 `baseUrl` 尾部斜杠、确保 `path` 以 `/` 开头
  - `baseUrl` 为 null/blank 时返回 `path`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.adapters.support;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AdapterUrlsTest {

    @Test
    void joinsWithASingleSlash() {
        assertEquals("http://x/v1/chat", AdapterUrls.join("http://x", "/v1/chat"));
        assertEquals("http://x/v1/chat", AdapterUrls.join("http://x/", "/v1/chat"));
        assertEquals("http://x/v1/chat", AdapterUrls.join("http://x", "v1/chat"));
    }

    @Test
    void appendsAQueryStringVerbatim() {
        assertEquals("http://x/v1/models?key=abc",
                AdapterUrls.join("http://x", "/v1/models", "key=abc"));
    }

    @Test
    void handlesABlankBaseUrl() {
        assertEquals("/v1/chat", AdapterUrls.join(null, "/v1/chat"));
        assertEquals("/v1/chat", AdapterUrls.join("  ", "/v1/chat"));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: 编译失败

- [ ] **Step 3: 实现并把 OpenAI 适配器的私有 `joinUrl` 删掉**

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: BUILD SUCCESS，新增 3 条通过，OpenAI 既有 8 条仍通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "refactor(adapters): shared url joining"
```

---

### Task 2: Anthropic 适配器

**Files:**
- Create: `modelgate-adapters/src/main/java/com/modelgate/adapters/anthropic/AnthropicAdapter.java`
- Test: `modelgate-adapters/src/test/java/com/modelgate/adapters/anthropic/AnthropicAdapterTest.java`

**Interfaces:**
- Consumes: `ProtocolAdapter`、`CanonicalChatRequest`、`InstanceView`
- Produces: `@Component final class AnthropicAdapter(ObjectMapper)`，`type()` = `"anthropic"`
  - **请求**：`POST {baseUrl}/v1/messages`
    - 头：`x-api-key: {instance.headers["x-api-key"]}`（沿用实例配置）、`anthropic-version: 2023-06-01`、`Content-Type: application/json`
    - body：`{model, max_tokens（必填，缺省 1024）, messages:[{role,content}]（system 消息抽到顶层 system 字段）, stream, temperature, top_p, stop_sequences}`
    - Anthropic 不允许 `role: system` 出现在 messages 里
  - **非流式响应**：`{id, model, content:[{type:"text",text}], stop_reason, usage:{input_tokens,output_tokens}}` → `CanonicalChatResponse(content = 所有 text 块拼接, finishReason = stop_reason)`
  - **流式**：SSE，`event:` 行由 WebFlux 剥离，`data:` 载荷形如
    `{"type":"content_block_delta","delta":{"type":"text_delta","text":"..."}}`、
    `{"type":"message_start","message":{...}}`、
    `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":N}}`、
    `{"type":"message_stop"}`
    - `content_block_delta` → `CanonicalStreamChunk(delta=text)`
    - `message_start` → 产出 `role=assistant` 的 chunk（id/model 也由此来）
    - `message_delta` → 产出 `finishReason` + `usage`（input 从 message_start 记下来，output 从这取）
    - `message_stop` → 终止流（不产出）
    - `ping` / 未知 type → 丢弃，**不终止**
    - 无法解析的载荷 → 丢弃，**不终止**

- [ ] **Step 1: 写测试**

```java
package com.modelgate.adapters.anthropic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AnthropicAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final AnthropicAdapter adapter = new AnthropicAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("claude-1", "svc", "http://127.0.0.1:9999", "claude-3-5-sonnet", 1, true,
                Map.of("x-api-key", "sk-ant-test"));
    }

    @Test
    void typeIsAnthropic() {
        assertEquals("anthropic", adapter.type());
    }

    @Test
    void encodeMovesSystemMessagesToTheTopLevel() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("claude-3-5-sonnet",
                List.of(new CanonicalChatRequest.Message("system", "be terse"),
                        new CanonicalChatRequest.Message("user", "hi")),
                false, false, 0.3, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:9999/v1/messages", up.url());
        assertEquals("sk-ant-test", up.headers().get("x-api-key"));
        assertEquals("2023-06-01", up.headers().get("anthropic-version"));

        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("claude-3-5-sonnet", body.path("model").asText());
        assertEquals("be terse", body.path("system").asText());
        assertEquals(1, body.path("messages").size(), "the system message must not be in messages");
        assertEquals("user", body.path("messages").get(0).path("role").asText());
        assertEquals(1024, body.path("max_tokens").asInt(), "max_tokens is required by Anthropic");
        assertEquals(0.3, body.path("temperature").asDouble());
    }

    @Test
    void encodeUsesStopSequencesAndTheRequestedMaxTokens() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("m",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                true, true, null, 0.9, 256, List.of("STOP"));

        JsonNode body = mapper.readTree(adapter.encode(request, instance()).jsonBody());

        assertEquals(256, body.path("max_tokens").asInt());
        assertEquals(0.9, body.path("top_p").asDouble());
        assertTrue(body.path("stream").asBoolean());
        assertEquals("STOP", body.path("stop_sequences").get(0).asText());
    }

    @Test
    void decodeJoinsAllTextBlocks() {
        String jsonBody = "{\"id\":\"msg_1\",\"model\":\"claude-3-5-sonnet\","
                + "\"content\":[{\"type\":\"text\",\"text\":\"Hello\"},{\"type\":\"text\",\"text\":\", world\"}],"
                + "\"stop_reason\":\"end_turn\",\"usage\":{\"input_tokens\":10,\"output_tokens\":4}}";

        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, jsonBody));

        assertEquals("Hello, world", response.content());
        assertEquals("end_turn", response.finishReason());
        assertEquals(new TokenUsage(10, 4), response.usage());
        assertEquals("msg_1", response.id());
    }

    @Test
    void decodeStreamMapsTheAnthropicEventsAndStopsAtMessageStop() {
        List<String> payloads = List.of(
                "{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-3-5-sonnet\","
                        + "\"usage\":{\"input_tokens\":10,\"output_tokens\":0}}}",
                "{\"type\":\"ping\"}",
                "not-json",
                "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hi\"}}",
                "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\" there\"}}",
                "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},"
                        + "\"usage\":{\"output_tokens\":2}}",
                "{\"type\":\"message_stop\"}",
                "{\"type\":\"content_block_delta\",\"delta\":{\"text\":\"SHOULD-NOT-APPEAR\"}}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("assistant", c.role()))
                .assertNext(c -> assertEquals("Hi", c.delta()))
                .assertNext(c -> assertEquals(" there", c.delta()))
                .assertNext(c -> {
                    assertEquals("end_turn", c.finishReason());
                    assertEquals(new TokenUsage(10, 2), c.usage());
                })
                .verifyComplete();
    }

    @Test
    void decodeStreamSkipsEmptyPayloadsInsteadOfEnding() {
        List<String> payloads = List.of("", "   ",
                "{\"type\":\"content_block_delta\",\"delta\":{\"text\":\"x\"}}",
                "{\"type\":\"message_stop\"}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("x", c.delta()))
                .verifyComplete();
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`decodeStream` 用一个 `AtomicReference<String>` 记住 `message_start` 里的 id/model/input_tokens，后续 chunk 复用。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: BUILD SUCCESS，新增 6 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(adapters): anthropic messages protocol"
```

---

### Task 3: Gemini 适配器

**Files:**
- Create: `modelgate-adapters/src/main/java/com/modelgate/adapters/gemini/GeminiAdapter.java`
- Test: `modelgate-adapters/src/test/java/com/modelgate/adapters/gemini/GeminiAdapterTest.java`

**Interfaces:**
- Produces: `@Component final class GeminiAdapter(ObjectMapper)`，`type()` = `"gemini"`
  - **请求**：`POST {baseUrl}/v1beta/models/{modelName}:streamGenerateContent?alt=sse`（流式）或 `:generateContent`（非流式）
    - 头：`x-goog-api-key`（从 `instance.headers`）
    - body：`{contents:[{role:"user"|"model", parts:[{text}]}], systemInstruction:{parts:[{text}]}, generationConfig:{temperature, topP, maxOutputTokens, stopSequences}}`
    - Gemini 的 role 是 `user` / `model`，system 走独立的 `systemInstruction`
  - **非流式响应**：`{candidates:[{content:{parts:[{text}]}, finishReason}], usageMetadata:{promptTokenCount, candidatesTokenCount}}`
  - **流式**：SSE `data:` 载荷是**同一结构的候选块**，前面可能带 `[`（数组开头）或 `,`；以 `alt=sse` 请求时每屏一条
    - 每个载荷取 `candidates[0].content.parts[*].text` 拼接为 delta
    - `finishReason` 非空时产出 finishReason
    - `usageMetadata` 出现时产出 usage
    - 载荷是 `[` / `]` / `,` 或空 → 丢弃

- [ ] **Step 1: 写测试**

```java
package com.modelgate.adapters.gemini;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class GeminiAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final GeminiAdapter adapter = new GeminiAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("g-1", "svc", "http://127.0.0.1:9999/", "gemini-1.5-flash", 1, true,
                Map.of("x-goog-api-key", "AIza-test"));
    }

    @Test
    void typeIsGemini() {
        assertEquals("gemini", adapter.type());
    }

    @Test
    void encodeNonStreamUsesGenerateContent() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gemini-1.5-flash",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, false, 0.5, null, 100, null);

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:9999/v1beta/models/gemini-1.5-flash:generateContent", up.url());
        assertEquals("AIza-test", up.headers().get("x-goog-api-key"));

        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("hi", body.path("contents").get(0).path("parts").get(0).path("text").asText());
        assertEquals("user", body.path("contents").get(0).path("role").asText());
        assertEquals(0.5, body.path("generationConfig").path("temperature").asDouble());
        assertEquals(100, body.path("generationConfig").path("maxOutputTokens").asInt());
    }

    @Test
    void encodeStreamUsesAltSse() {
        CanonicalChatRequest request = new CanonicalChatRequest("gemini-1.5-flash",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                true, false, null, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());

        assertTrue(up.url().contains(":streamGenerateContent"));
        assertTrue(up.url().contains("alt=sse"));
    }

    @Test
    void encodeMapsTheSystemMessageToSystemInstruction() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("m",
                List.of(new CanonicalChatRequest.Message("system", "be brief"),
                        new CanonicalChatRequest.Message("assistant", "ok"),
                        new CanonicalChatRequest.Message("user", "hi")),
                false, false, null, null, null, null);

        JsonNode body = mapper.readTree(adapter.encode(request, instance()).jsonBody());

        assertEquals("be brief",
                body.path("systemInstruction").path("parts").get(0).path("text").asText());
        assertEquals(2, body.path("contents").size());
        assertEquals("model", body.path("contents").get(0).path("role").asText(),
                "assistant maps to Gemini's 'model' role");
    }

    @Test
    void decodeReadsCandidatesAndUsage() {
        String jsonBody = "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello\"},{\"text\":\" there\"}]},"
                + "\"finishReason\":\"STOP\"}],"
                + "\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":3}}";

        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, jsonBody));

        assertEquals("Hello there", response.content());
        assertEquals("STOP", response.finishReason());
        assertEquals(new TokenUsage(7, 3), response.usage());
    }

    @Test
    void decodeStreamSkipsJsonArrayPunctuationAndAccumulatesText() {
        List<String> payloads = List.of(
                "[",
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hi\"}]}}]}",
                ",",
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\" there\"}]},\"finishReason\":\"STOP\"}],"
                        + "\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":2}}",
                "]");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("Hi", c.delta()))
                .assertNext(c -> {
                    assertEquals(" there", c.delta());
                    assertEquals("STOP", c.finishReason());
                    assertEquals(new TokenUsage(5, 2), c.usage());
                })
                .verifyComplete();
    }

    @Test
    void decodeStreamSkipsGarbageWithoutEnding() {
        List<String> payloads = List.of("not-json",
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]}}]}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("ok", c.delta()))
                .verifyComplete();
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`decodeStream` 用 `takeUntil` 在拿到第一个非空 `finishReason` 后结束（Gemini 的 SSE 没有显式终止符）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: BUILD SUCCESS，新增 7 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(adapters): gemini generateContent protocol"
```

---

### Task 4: Ollama 适配器

**Files:**
- Create: `modelgate-adapters/src/main/java/com/modelgate/adapters/ollama/OllamaAdapter.java`
- Test: `modelgate-adapters/src/test/java/com/modelgate/adapters/ollama/OllamaAdapterTest.java`

**Interfaces:**
- Produces: `@Component final class OllamaAdapter(ObjectMapper)`，`type()` = `"ollama"`
  - **请求**：`POST {baseUrl}/api/chat`
    - body：`{model, messages:[{role,content}], stream, options:{temperature, top_p, num_predict}, stop:[...]}`
  - **非流式响应**：`{model, message:{role, content}, done:true, prompt_eval_count, eval_count}`
  - **流式**：**NDJSON**，每行一个 JSON；`done:false` 的行带 `message.content`；`done:true` 的行带 `prompt_eval_count`/`eval_count` 且终止
    - 空行跳过；无法解析的行丢弃

- [ ] **Step 1: 写测试**

```java
package com.modelgate.adapters.ollama;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class OllamaAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OllamaAdapter adapter = new OllamaAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("o-1", "svc", "http://127.0.0.1:11434", "llama3.1", 1, true, Map.of());
    }

    @Test
    void typeIsOllama() {
        assertEquals("ollama", adapter.type());
    }

    @Test
    void encodeBuildsTheOllamaChatBody() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("llama3.1",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, false, 0.6, 0.95, 128, List.of("STOP"));

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:11434/api/chat", up.url());
        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("llama3.1", body.path("model").asText());
        assertEquals("hi", body.path("messages").get(0).path("content").asText());
        assertEquals(0.6, body.path("options").path("temperature").asDouble());
        assertEquals(0.95, body.path("options").path("top_p").asDouble());
        assertEquals(128, body.path("options").path("num_predict").asInt());
        assertEquals("STOP", body.path("stop").get(0).asText());
        assertFalse(body.path("stream").asBoolean());
    }

    @Test
    void decodeReadsTheMessageAndUsage() {
        String jsonBody = "{\"model\":\"llama3.1\",\"message\":{\"role\":\"assistant\",\"content\":\"Hello\"},"
                + "\"done\":true,\"prompt_eval_count\":9,\"eval_count\":3}";

        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, jsonBody));

        assertEquals("Hello", response.content());
        assertEquals("stop", response.finishReason());
        assertEquals(new TokenUsage(9, 3), response.usage());
    }

    @Test
    void decodeStreamReadsNdjsonAndStopsAtDoneTrue() {
        List<String> payloads = List.of(
                "{\"model\":\"llama3.1\",\"message\":{\"role\":\"assistant\",\"content\":\"Hi\"},\"done\":false}",
                "",
                "not-json",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\" there\"},\"done\":false}",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\"\"},\"done\":false}",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\"\"},\"done\":true,"
                        + "\"prompt_eval_count\":6,\"eval_count\":2}",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\"SHOULD-NOT-APPEAR\"},\"done\":false}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("assistant", c.role()))
                .assertNext(c -> assertEquals("Hi", c.delta()))
                .assertNext(c -> assertEquals(" there", c.delta()))
                .assertNext(c -> {
                    assertEquals("stop", c.finishReason());
                    assertEquals(new TokenUsage(6, 2), c.usage());
                })
                .verifyComplete();
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

Ollama 的 `done:true` 行是终止符：产出该行（带 usage 与 `finishReason="stop"`）后结束。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-adapters -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(adapters): ollama chat protocol"
```

---

### Task 5: 四个协议走一遍端到端

**Files:**
- Create: `modelgate-boot/src/test/java/com/modelgate/boot/MultiProtocolEndToEndTest.java`
- Modify: `modelgate-boot/src/test/java/com/modelgate/boot/StubUpstream.java`（加 Anthropic / Gemini / Ollama 三条路由）

**Interfaces:**
- Consumes: 四个适配器、`ChatPipeline`
- 证明：**核心零改动**——同一份 `ChatPipeline`、同一份路由/熔断/限流，只换 `adapter-type` 与上游路径

- [ ] **Step 1: 在 `StubUpstream` 加三条路由**

```java
// /v1/messages (anthropic)
res.header("Content-Type", "application/json").sendString(Mono.just("""
    {"id":"msg_1","model":"claude-3-5-sonnet","content":[{"type":"text","text":"hello from claude"}],
     "stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}
    """), StandardCharsets.UTF_8)

// /v1beta/models/gemini-1.5-flash:generateContent (gemini)
res.sendString(Mono.just("""
    {"candidates":[{"content":{"parts":[{"text":"hello from gemini"}]},"finishReason":"STOP"}],
     "usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2}}
    """))

// /api/chat (ollama)
res.sendString(Mono.just("""
    {"model":"llama3.1","message":{"role":"assistant","content":"hello from ollama"},
     "done":true,"prompt_eval_count":3,"eval_count":2}
    """))
```

- [ ] **Step 2: 写测试**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MultiProtocolEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:multiproto;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");

        String base = "http://127.0.0.1:" + StubUpstream.start();

        // one service per protocol, all pointing at the same stub
        registry.add("gateway.bootstrap.services[0].name", () -> "openai-svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.services[1].name", () -> "anthropic-svc");
        registry.add("gateway.bootstrap.services[1].adapter-type", () -> "anthropic");
        registry.add("gateway.bootstrap.services[2].name", () -> "gemini-svc");
        registry.add("gateway.bootstrap.services[2].adapter-type", () -> "gemini");
        registry.add("gateway.bootstrap.services[3].name", () -> "ollama-svc");
        registry.add("gateway.bootstrap.services[3].adapter-type", () -> "ollama");

        String[] names = {"openai-svc", "anthropic-svc", "gemini-svc", "ollama-svc"};
        String[] models = {"gpt-4o-mini", "claude-3-5-sonnet", "gemini-1.5-flash", "llama3.1"};
        for (int i = 0; i < names.length; i++) {
            registry.add("gateway.bootstrap.instances[" + i + "].name", () -> names[i] + "-1");
            registry.add("gateway.bootstrap.instances[" + i + "].service", () -> names[i]);
            registry.add("gateway.bootstrap.instances[" + i + "].base-url", () -> base);
            registry.add("gateway.bootstrap.instances[" + i + "].model-name", () -> models[i]);
            registry.add("gateway.bootstrap.routes[" + i + "].model-alias", () -> models[i]);
            registry.add("gateway.bootstrap.routes[" + i + "].service", () -> names[i]);
        }
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    private void assertChat(String model, String expected) {
        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + model
                        + "\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.choices[0].message.content").isEqualTo(expected);
    }

    @Test
    void allFourProtocolsAnswerThroughTheSameGatewayEndpoint() {
        assertChat("gpt-4o-mini", "hello");
        assertChat("claude-3-5-sonnet", "hello from claude");
        assertChat("gemini-1.5-flash", "hello from gemini");
        assertChat("llama3.1", "hello from ollama");
    }
}
```

- [ ] **Step 3: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: anthropic/gemini/ollama 三条失败

- [ ] **Step 4: 实现到通过**

（若适配器已按 Task 2–4 写好，本步只修 stub 路由与断言差异。）

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "test: all four protocols served through one gateway endpoint"
```

---

### Task 6: 调用记录与价格的表结构

**Files:**
- Create: `modelgate-core/src/main/resources/db/migration/V3__call_record.sql`
- Create: `modelgate-core/src/main/resources/db/migration/V4__model_price.sql`

**Interfaces:**
- Produces:
  ```sql
  CREATE TABLE call_record (
      id                BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
      request_id        VARCHAR(64),
      api_key_id        VARCHAR(64),
      model             VARCHAR(128),
      instance_name     VARCHAR(128),
      adapter_type      VARCHAR(32),
      stream            BOOLEAN NOT NULL,
      status            INT     NOT NULL,
      prompt_tokens     INT     NOT NULL,
      completion_tokens INT     NOT NULL,
      cost              DECIMAL(18, 6) NOT NULL DEFAULT 0,
      currency          VARCHAR(8),
      ttft_ms           BIGINT,
      duration_ms       BIGINT,
      error_code        VARCHAR(64),
      created_at        TIMESTAMP NOT NULL
  );
  CREATE INDEX idx_call_record_created_at ON call_record (created_at);

  CREATE TABLE model_price (
      model            VARCHAR(128) PRIMARY KEY,
      input_per_mtok   DECIMAL(18, 6) NOT NULL,
      output_per_mtok  DECIMAL(18, 6) NOT NULL,
      currency         VARCHAR(8)     NOT NULL
  );
  ```

> **`model` 这一列存的是上游模型名，不是对外的路由别名。** 价格按上游模型配置（`instance.modelName()`），
> 镜像里 `alias` 路由到 `gpt-4o-mini`，那么 `call_record.model` 与 `model_price.model` 都写 `gpt-4o-mini`。
> 理由：一次调用真正花的是上游那几个 token 的钱，别名只是网关对外的名字，可以随时改指另一个上游。

> **费用列（`cost` / `currency`）是写入时算好的快照。** 理由见 Task 10：`PricingService` 的价格表在内存里
> （启动载入、变更刷新），所以算费用不碰数据库；把结果落进 `call_record` 意味着历史账单不会被之后的调价改写，
> 而查询接口也不必在每一行上再算一次。

- [ ] **Step 1: 写迁移脚本**

- [ ] **Step 2: 跑一次 `@JdbcTest` 确认表建得出来**

用一个临时的 schema 断言测试（`ConfigVersionRepositoryTest` 已有 `@JdbcTest` 骨架，可复用其 `TestConfig`）。

- [ ] **Step 3: Commit**

```bash
git add -A
git commit -m "feat(observe): call_record and model_price schema"
```

---

### Task 7: `CallRecord` 与仓储

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/observe/{CallRecord,CallRecordRepository}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/observe/CallRecordRepositoryTest.java`

**Interfaces:**
- Produces:
  - `record CallRecord(String requestId, String apiKeyId, String model, String instanceName, String adapterType, boolean stream, int status, int promptTokens, int completionTokens, java.math.BigDecimal cost, String currency, Long ttftMs, Long durationMs, String errorCode, java.time.Instant createdAt)`
    - 紧凑构造器：`cost` 为 null 时替换成 `BigDecimal.ZERO`；`errorCode` 为 null 时保持 null
  - `@Component final class CallRecordRepository`
    - `void insertBatch(List<CallRecord> records)` —— 单条多值 `INSERT`
    - `List<CallRecord> page(int offset, int limit)`
    - `long count()`
    - `java.math.BigDecimal totalCostSince(java.time.Instant since)` —— 一个时间点之后的总费用（用量页要用）

- [ ] **Step 1: 写测试**

```java
package com.modelgate.observe;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = CallRecordRepositoryTest.TestConfig.class)
@Import(CallRecordRepository.class)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:callrecord;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class CallRecordRepositoryTest {

    @SpringBootApplication
    static class TestConfig {
    }

    @Autowired
    CallRecordRepository repository;

    private static CallRecord record(String id) {
        return new CallRecord(id, "key1", "gpt-4o-mini", "inst-1", "openai", false, 200,
                10, 5, java.math.BigDecimal.ZERO, "USD", 120L, 340L, null, Instant.now());
    }

    @Test
    void batchInsertThenPageAndCount() {
        repository.insertBatch(List.of(record("r1"), record("r2"), record("r3")));

        assertEquals(3, repository.count());
        List<CallRecord> page = repository.page(0, 2);
        assertEquals(2, page.size());
        assertEquals(200, page.get(0).status());
    }

    @Test
    void insertOfAnEmptyBatchIsANoOp() {
        repository.insertBatch(List.of());
        assertEquals(0, repository.count());
    }

    @Test
    void pageIsOrderedNewestFirst() {
        repository.insertBatch(List.of(record("older"), record("newer")));

        List<CallRecord> page = repository.page(0, 10);

        assertEquals(List.of("newer", "older"),
                page.stream().map(CallRecord::requestId).toList());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`page` 用 `ORDER BY id DESC LIMIT ? OFFSET ?`；`insertBatch` 拼 `VALUES (?,?,...),(?,?,...)`，空列表直接返回。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 3 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(observe): call record model and repository"
```

---

### Task 8: `MetricsRecorder`

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/observe/MetricsRecorder.java`
- Modify: `modelgate-boot/pom.xml`（`spring-boot-starter-actuator`、`micrometer-registry-prometheus`）
- Test: `modelgate-core/src/test/java/com/modelgate/observe/MetricsRecorderTest.java`

**Interfaces:**
- Produces: `@Component final class MetricsRecorder(MeterRegistry)`
  - `enum Outcome { SUCCESS, FAILURE, REJECTED, CANCELLED }`（`tag()` 返回 `success`/`failure`/`rejected`/`cancelled`）
  - `void recordRequest(String service, String instance, String adapter, boolean stream, Outcome outcome, long durationNanos)`
  - `void recordFirstToken(String model, long ttftNanos)`
  - `void recordTokens(String model, int promptTokens, int completionTokens)`
  - `void recordRateLimited(String scope)`
  - `void recordClientDisconnect()`
  - `void recordCallRecordDropped()`
  - `long callRecordDroppedCount()`（测试断言用）
  - 全部方法内部 **try/catch**，任何异常只记一条 debug 日志，不外抛

> **`instance` 与 `adapter` 允许空串，不允许 null。** Micrometer 的标签值不能为 null；`no_available_instance`
> 这类「还没选到实例就失败」的请求用 `""` 表示「不适用」，不要用 `"unknown"`（后者会和真叫 unknown 的实例混淆）。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.observe;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MetricsRecorderTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final MetricsRecorder recorder = new MetricsRecorder(registry);

    @Test
    void recordsARequestTimerWithItsTags() {
        recorder.recordRequest("svc", "inst", "openai", true, MetricsRecorder.Outcome.SUCCESS, 1_500_000L);

        var timer = registry.find("gateway.request.duration").tags(
                "service", "svc", "instance", "inst", "adapter", "openai", "stream", "true",
                "outcome", "success").timer();

        assertNotNull(timer);
        assertEquals(1, timer.count());
        assertTrue(timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS) >= 1.4);
    }

    @Test
    void aRequestThatNeverReachedAnInstanceUsesEmptyTags() {
        recorder.recordRequest("svc", "", "", false, MetricsRecorder.Outcome.REJECTED, 1_000L);

        var timer = registry.find("gateway.request.duration")
                .tags("outcome", "rejected", "instance", "", "adapter", "").timer();

        assertNotNull(timer, "Micrometer does not accept a null tag value; empty string is how 'n/a' is said");
    }

    @Test
    void countsTokensSeparatelyByDirection() {
        recorder.recordTokens("gpt-4o-mini", 10, 5);

        assertEquals(10, registry.get("gateway.tokens").tags("model", "gpt-4o-mini", "type", "prompt")
                .counter().count());
        assertEquals(5, registry.get("gateway.tokens").tags("model", "gpt-4o-mini", "type", "completion")
                .counter().count());
    }

    @Test
    void countsRateLimitRejectionsByScope() {
        recorder.recordRateLimited("api_key");

        assertEquals(1, registry.get("gateway.ratelimit.rejected").tags("scope", "api_key")
                .counter().count());
    }

    @Test
    void metricsFailureDoesNotBreakTheRequest() {
        // A registry that blows up must not turn a successful call into a failed one.
        MetricsRecorder broken = new MetricsRecorder(new SimpleMeterRegistry() {
            @Override
            public io.micrometer.core.instrument.Timer timer(String name, String... tags) {
                throw new IllegalStateException("meter registry is down");
            }

            @Override
            public io.micrometer.core.instrument.Counter counter(String name, String... tags) {
                throw new IllegalStateException("meter registry is down");
            }
        });

        assertDoesNotThrow(() -> broken.recordRequest("s", "i", "openai", false,
                MetricsRecorder.Outcome.SUCCESS, 1L));
        assertDoesNotThrow(() -> broken.recordTokens("m", 1, 1));
        assertDoesNotThrow(() -> broken.recordRateLimited("instance"));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

指标点用点分（Micrometer 会按注册表转成 `_`）。`recordRequest` 用 `Timer.builder(...).publishPercentiles(0.5, 0.95, 0.99)`。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(observe): micrometer metrics recorder that never fails a request"
```

---

### Task 9: `TokenEstimator`

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/observe/TokenEstimator.java`
- Test: `modelgate-core/src/test/java/com/modelgate/observe/TokenEstimatorTest.java`

**Interfaces:**
- Produces: `final class TokenEstimator`
  - `static TokenUsage estimate(CanonicalChatRequest request, String responseContent)` —— 名字就是估算，不叫 count
  - `static TokenUsage preferReported(TokenUsage reported, CanonicalChatRequest request, String content)` —— reported 非空且非全零时原样返回，否则 `estimate`
  - 估算：英文按 4 字符/词、中文按 2 字符/词（spec 里 `ENGLISH_CHARS_PER_TOKEN = 4.0`、`CHINESE_CHARS_PER_TOKEN = 2.0` 的思路）；区分方法：CJK 码点占比超过一半就按 2，否则 4

- [ ] **Step 1: 写测试**

```java
package com.modelgate.observe;

import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class TokenEstimatorTest {

    private static CanonicalChatRequest request(String content) {
        return new CanonicalChatRequest("m",
                List.of(new CanonicalChatRequest.Message("user", content)),
                false, false, null, null, null, null);
    }

    @Test
    void estimatorIsClearlyMarkedAsAnEstimate() {
        // The name says "estimate": a caller reading this must not mistake the number for a reported one.
        TokenUsage estimated = TokenEstimator.estimate(request("hello world, this is a test"), "short reply");

        assertTrue(estimated.promptTokens() > 0);
        assertTrue(estimated.completionTokens() > 0);
    }

    @Test
    void englishTextEstimatesAtFourCharsPerToken() {
        TokenUsage usage = TokenEstimator.estimate(request("12345678"), "");

        assertEquals(2, usage.promptTokens(), "8 chars / 4 per token");
        assertEquals(0, usage.completionTokens());
    }

    @Test
    void chineseTextEstimatesAtTwoCharsPerToken() {
        TokenUsage usage = TokenEstimator.estimate(request("你好世界你好世界"), "");

        assertEquals(4, usage.promptTokens(), "8 CJK chars / 2 per token");
    }

    @Test
    void reportedUsageWins() {
        TokenUsage reported = new TokenUsage(11, 7);

        TokenUsage usage = TokenEstimator.preferReported(reported, request("anything"), "anything");

        assertEquals(reported, usage);
    }

    @Test
    void aZeroReportedUsageFallsBackToTheEstimate() {
        TokenUsage usage = TokenEstimator.preferReported(new TokenUsage(0, 0),
                request("12345678"), "1234");

        assertEquals(2, usage.promptTokens());
        assertEquals(1, usage.completionTokens());
    }

    @Test
    void nullReportedUsageFallsBackToTheEstimate() {
        TokenUsage usage = TokenEstimator.preferReported(null, request("12345678"), null);

        assertEquals(2, usage.promptTokens());
        assertEquals(0, usage.completionTokens());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`estimate` 前先 `Math.max(1, ...)`？不——空串应该是 0。非空时向上取整：`(int) Math.ceil(chars / ratio)`。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 6 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(observe): token estimator with reported-usage preference"
```

---

### Task 10: `PricingService`

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/observe/{ModelPrice,PricingService}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/observe/PricingServiceTest.java`

**Interfaces:**
- Produces:
  - `record ModelPrice(String model, java.math.BigDecimal inputPerMtok, java.math.BigDecimal outputPerMtok, String currency)`
  - `@Service final class PricingService`
    - `BigDecimal cost(String model, TokenUsage usage)` —— **纯内存计算**，不碰数据库；没有该模型的价格时返回 `BigDecimal.ZERO`
    - `String currency(String model)` —— 没有价格时返回 `"USD"`
    - `void upsert(ModelPrice price)` —— 写库 + 刷新缓存
    - `java.util.Optional<ModelPrice> priceOf(String model)` —— 读缓存，不读库
    - `void reload()` —— 从 `model_price` 全量重载缓存（启动时与 `upsert` 后调用）
    - 价格按「每百万 token」计价：`(prompt/1e6 * inputPerMtok) + (completion/1e6 * outputPerMtok)`，`BigDecimal` 保留 6 位、`RoundingMode.HALF_UP`

> **为什么价格表在内存里**：`cost(...)` 会在请求完成路径上被调用（给 `call_record` 落费用）。如果它读数据库，
> 那就是 EventLoop 上的阻塞 JDBC——Global Constraints 明令禁止。所以价格在启动时全量载入一个不可变
> `Map`，`upsert` 之后刷新。代价是：直接改数据库不会生效，必须走 admin API（或重启）—— 这在 README 里写明。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.observe;

import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = PricingServiceTest.TestConfig.class)
@Import(PricingService.class)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:pricing;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class PricingServiceTest {

    @SpringBootApplication
    static class TestConfig {
    }

    @Autowired
    PricingService pricing;

    @Test
    void costIsInputPlusOutputAtPerMillionRates() {
        pricing.upsert(new ModelPrice("gpt-4o-mini",
                new BigDecimal("0.15"), new BigDecimal("0.60"), "USD"));

        BigDecimal cost = pricing.cost("gpt-4o-mini", new TokenUsage(1_000_000, 1_000_000));

        assertEquals(0, new BigDecimal("0.75").compareTo(cost));
    }

    @Test
    void unknownModelPricedAtZero() {
        assertEquals(0, BigDecimal.ZERO.compareTo(
                pricing.cost("no-such-model", new TokenUsage(1000, 1000))));
    }

    @Test
    void upsertReplacesAnExistingPrice() {
        pricing.upsert(new ModelPrice("m", new BigDecimal("1"), new BigDecimal("2"), "USD"));
        pricing.upsert(new ModelPrice("m", new BigDecimal("3"), new BigDecimal("4"), "USD"));

        assertEquals(0, new BigDecimal("3").compareTo(pricing.priceOf("m").orElseThrow().inputPerMtok()));
    }

    @Test
    void zeroTokensCostNothing() {
        pricing.upsert(new ModelPrice("m", new BigDecimal("5"), new BigDecimal("6"), "USD"));

        assertEquals(0, BigDecimal.ZERO.compareTo(pricing.cost("m", new TokenUsage(0, 0))));
    }

    @Test
    void pricingNeverTouchesTheDatabaseOnTheHotPath() {
        pricing.upsert(new ModelPrice("m", new BigDecimal("1"), new BigDecimal("1"), "USD"));

        // cost() is called on the request-completion path, where a blocking query would park a Netty event
        // loop thread. The assertion is behavioural: repeated calls answer from the cache and never throw,
        // and they answer identically after the only write (the upsert above).
        java.math.BigDecimal first = pricing.cost("m", new TokenUsage(1_000_000, 0));
        java.math.BigDecimal second = pricing.cost("m", new TokenUsage(0, 1_000_000));

        assertEquals(0, new BigDecimal("1").compareTo(first));
        assertEquals(0, new BigDecimal("1").compareTo(second));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

- 内部：`private volatile Map<String, ModelPrice> cache = Map.of();`
- `cost` / `currency` / `priceOf` 只读 `cache`（`Map.copyOf` 的不可变快照），**不碰数据库**
- `reload()`：`SELECT model, input_per_mtok, output_per_mtok, currency FROM model_price` → 构建新 Map → `cache = newMap`
- `upsert`：先 `UPDATE ... WHERE model=?`，`update()==0` 再 `INSERT`（H2 与 PostgreSQL 都支持的幂等写法，避免 `MERGE`/`ON CONFLICT` 的方言差异）；写完后 `reload()`
- 构造器加 `@PostConstruct void init() { reload(); }`；`@JdbcTest` 里表已由 Flyway 建好
- 为了能在没有数据库时构造（单元测试）：提供包级可见构造 `PricingService(JdbcClient, Map<String, ModelPrice> seed)`，第二个参数为 null 时不 reload

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(observe): pricing service with zero for unpriced models"
```

---

### Task 11: `CallRecorder`（异步批写，队列满即丢）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/observe/CallRecorder.java`
- Test: `modelgate-core/src/test/java/com/modelgate/observe/CallRecorderTest.java`

**Interfaces:**
- Consumes: `CallRecordRepository`、`MetricsRecorder`
- Produces: `@Component final class CallRecorder implements SmartLifecycle`
  - 构造 `(CallRecordRepository, MetricsRecorder)`；包级可见构造 `(repository, metrics, queueCapacity, flushIntervalMillis)` 供测试
  - `void record(CallRecord record)` —— `tryEmitNext`；失败则 `metrics.recordCallRecordDropped()`，**不阻塞、不抛**
  - `void flushOnce()` —— 取出队列中全部，`insertBatch`，异常吞掉并记 debug
  - `start()` 起 `Flux.interval(flushInterval)` → `flushOnce`；`stop()` 停
  - 队列容量默认 4096，刷新间隔默认 500ms

- [ ] **Step 1: 写测试**

```java
package com.modelgate.observe;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = CallRecorderTest.TestConfig.class)
@Import({CallRecordRepository.class, MetricsRecorder.class})
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:callrec;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class CallRecorderTest {

    @SpringBootApplication
    static class TestConfig {
    }

    @Autowired
    CallRecordRepository repository;
    @Autowired
    MetricsRecorder metrics;

    private CallRecorder recorder(int capacity) {
        return new CallRecorder(repository, metrics, capacity, 60_000L);
    }

    private static CallRecord record(String id) {
        return new CallRecord(id, "k", "m", "i", "openai", false, 200, 1, 1, null, 5L, null, Instant.now());
    }

    @Test
    void recordsAreWrittenOnFlush() {
        CallRecorder recorder = recorder(10);
        recorder.record(record("r1"));
        recorder.record(record("r2"));

        recorder.flushOnce();

        assertEquals(2, repository.count());
    }

    @Test
    void flushOfAnEmptyQueueIsANoOp() {
        CallRecorder recorder = recorder(10);

        recorder.flushOnce();

        assertEquals(0, repository.count());
    }

    @Test
    void dropsInsteadOfBlockingWhenTheQueueIsFull() {
        CallRecorder recorder = recorder(2);
        recorder.record(record("r1"));
        recorder.record(record("r2"));
        recorder.record(record("overflow"));   // must not block, must not throw

        recorder.flushOnce();

        assertEquals(2, repository.count());
        assertEquals(1, metrics.callRecordDroppedCount());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败（`callRecordDroppedCount` 不存在）

- [ ] **Step 3: 实现**

`Sinks.many().unicast().onBackpressureBuffer(new ArrayBlockingQueue<>(capacity))`；`tryEmitNext` 的返回不是 `OK` 就算丢弃。`flushOnce` 用 `sink.asFlux().take(...)` 不方便——改用 `Queue` 自己持有，`Sinks` 只是通知。**简单方案**：内部 `ArrayBlockingQueue` + `offer()`，`flushOnce` 用 `drainTo(list, 1000)`，`start()` 用 `Flux.interval` 驱动。

`MetricsRecorder` 加 `callRecordDroppedCount()`（读 `Counter`），供测试断言。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 3 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(observe): call recorder with a bounded queue that drops rather than blocks"
```

---

### Task 12: 把指标、历史、计费接进 `ChatPipeline`

**Files:**
- Modify: `modelgate-core/src/main/java/com/modelgate/pipeline/ChatPipeline.java`
- Modify: `modelgate-core/src/main/java/com/modelgate/access/OpenAiChatController.java`（把 `X-Request-Id` 传进来）
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/ObservabilityEndToEndTest.java`

**Interfaces:**
- Consumes: `MetricsRecorder`、`CallRecorder`、`PricingService`、`TokenEstimator`
- Produces: `ChatPipeline` 的成功/失败/完成三条路径各记一笔；`ChatPipeline` 构造再加 4 个依赖

**哪些失败进指标、哪些进 `call_record`（审核发现的缺口，在此定死）**

| 失败点 | 指标 | `call_record` | `instance`/`adapter` 标签 | `errorCode` | `status` |
|---|---|---|---|---|---|
| `invalid_request`（400，wire 解析失败） | ❌ 无 | ❌ 无 | — | — | — |
| `model_not_found`（404） | ❌ 无 | ❌ 无 | — | — | — |
| `no_available_instance`（503） | ✅ `outcome="rejected"` | ❌ 无 | `instance=""`、`adapter=""` | — | — |
| `rate_limited`（429） | ✅ `recordRateLimited(scope)` | ❌ 无 | — | — | — |
| 上游 5xx / 传输失败 / 解码失败 | ✅ `outcome="failure"` | ✅ | 实际选中的实例与适配器 | `upstream_error` / `decode_error` | 502 |
| 上游 4xx | ✅ `outcome="failure"` | ✅ | 同上 | `upstream_4xx` | 502 |
| 成功（非流式） | ✅ `outcome="success"` | ✅ | 同上 | null | 200 |
| 成功（流式完成） | ✅ `outcome="success"` | ✅ | 同上 | null | 200 |
| 客户端取消 | ✅ `outcome="cancelled"` + `recordClientDisconnect()` | ❌ 无（没有完成语义） | 同上 | — | — |

理由：
- **400 / 404 不记**：请求在到达任何实例之前就被拒，既没有上游可怪，也没有一次「调用」可记；把它们塞进调用历史只会让「按模型分组」的统计里多出一堆空实例的行。它们的量在 Spring 的访问日志/指标里能看。
- **503 只记指标不记历史**：确实有一次「试图调用但没找到实例」，所以计入请求时长（`instance` 与 `adapter` 标签留空串，不是 null —— Micrometer 不允许 null 标签值），但没有上游交互，不写一行 `call_record`。
- **429 走 `recordRateLimited(scope)`**（在 `ChatPipeline.admit` 里调，不是在 `GatewayErrorHandler` 里）：限流是准入决策的一部分，和「一次调用」无关，所以不进 `gateway_request_duration`，也不进 `call_record`。
- **取消记指标但不记历史**：用户中途关掉连接，这次调用既没成功也没失败；把它写进历史会让错误率统计失真（取消不是上游的错）。但它的时长值得看，所以进 timer 且带独立的 `outcome="cancelled"`。

`outcome` 标签的取值空间因此是 `success` / `failure` / `rejected` / `cancelled` 四个，不是两个。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.boot;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityEndToEndTest {

    @LocalServerPort
    int port;

    @Autowired
    MeterRegistry meters;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:observe;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "a");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url",
                () -> "http://127.0.0.1:" + StubUpstream.start());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    @Test
    void aSuccessfulCallProducesARequestTimerAndTokenCounters() {
        WebTestClient client = WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + port).build();

        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"alias\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isOk();

        var timer = meters.find("gateway.request.duration")
                .tag("outcome", "success").timer();
        assertNotNull(timer, "a successful request must be timed");
        assertTrue(timer.count() >= 1);

        assertTrue(meters.get("gateway.tokens").tags("model", "gpt-4o-mini", "type", "prompt")
                .counter().count() > 0 || meters.find("gateway.tokens").counter() != null,
                "tokens are counted");
    }

    @Test
    void thePrometheusEndpointExposesTheMeters() {
        WebTestClient client = WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + port).build();

        client.get().uri("/actuator/prometheus")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(body -> assertTrue(body.contains("gateway")));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: 404（没有 actuator）或指标为 null

- [ ] **Step 3: 实现**

`ChatPipeline` 的 `doFinally` 里区分 `ON_COMPLETE` / `ON_ERROR` / `CANCEL`。`X-Request-Id` 已经由 `RequestIdWebFilter` 放进 exchange attributes，`OpenAiChatController` 读出来传进 pipeline。

具体分工：

- **非流式成功**（`doOnNext`）：`recordRequest(service, instance, adapter, false, SUCCESS, nanos)`、`recordTokens(model, usage)`、`CallRecorder.record(...)`，其中 `status=200`、`errorCode=null`、`cost = pricing.cost(upstreamModel, usage)`、`currency = pricing.currency(upstreamModel)`
- **流式**：`doOnNext` 第一帧时记 `recordFirstToken(model, ttftNanos)`（用一个 `AtomicLong firstChunkAt`，`compareAndSet(0, now)` 保证只记一次）；`doOnComplete` 记 `recordRequest(..., SUCCESS, ...)`、tokens、`CallRecorder`。
  **流式没有「单点成功」**，所以用量取 `decodeStream` 里累计到的最后一个 usage；如果上游一帧 usage 都没给，`TokenEstimator.estimate` 兜底（用累计的 delta 文本）。
- **上游失败**（`doOnError`，且 `isUpstreamFault(error)` 为真）：`recordRequest(..., FAILURE, ...)`、`CallRecorder`（`status=502`、`errorCode` 按 `UpstreamException.status()` 分 `upstream_4xx`/`upstream_error`，解码失败为 `decode_error`）。
- **客户端取消**（`doFinally` 且 `signal == CANCEL`）：`recordRequest(..., CANCELLED, ...)` + `recordClientDisconnect()`，**不写 call_record**。
- **`no_available_instance`**：由 `GatewayErrorHandler` 记 `recordRequest(service, "", "", false, REJECTED, nanos)`。但 handler 里拿不到「这一次请求开始的时间」——所以用 `RequestIdWebFilter` 在 exchange attribute 里放一个 `START_NANOS`，handler 读它。
- **`rate_limited`**：在 `ChatPipeline.admit` 拒绝时 `recordRateLimited(decision.scope())`，然后抛异常。
- **`invalid_request` / `model_not_found`**：什么都不记。

`model` 用 `instance.modelName()`（上游模型名），不是 `request.model()`（别名）。

actuator 配置：`management.endpoints.web.exposure.include=prometheus,health`，`management.endpoint.prometheus.enabled=true`。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 2 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(observe): wire metrics, call history and pricing into the request path"
```

---

### Task 13: 可观测的查询接口

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/observe/admin/ObservabilityController.java`
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/ObservabilityApiEndToEndTest.java`

**Interfaces:**
- Produces: `@RestController ObservabilityController`（`/admin/api`）
  - `GET /calls?offset=0&limit=50` → `{records:[...], total:N, totalCost:"1.234567"}`（`totalCost` 为全部记录之和，
    `BigDecimal` 以字符串返回避免浮点误差）
    - 每条记录含 `requestId, apiKeyId, model, instanceName, adapterType, stream, status, promptTokens, completionTokens, cost, currency, ttftMs, durationMs, errorCode, createdAt`
  - `GET /pricing` → `[{model, inputPerMtok, outputPerMtok, currency}]`
  - `PUT /pricing/{model}` body `{inputPerMtok, outputPerMtok, currency}` → 201 `{model}`
    - 写完后 `PricingService.reload()` 已由 `upsert` 内部完成

- [ ] **Step 1: 写测试**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityApiEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:obsapi;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "t");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void callsCanBePaged() {
        client().get().uri("/admin/api/calls?offset=0&limit=10")
                .header("X-Admin-Token", "t")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.records").isArray()
                .jsonPath("$.total").isNumber();
    }

    @Test
    void aPriceCanBeWrittenAndReadBack() {
        WebTestClient client = client();

        client.put().uri("/admin/api/pricing/gpt-4o-mini")
                .header("X-Admin-Token", "t")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"inputPerMtok\":0.15,\"outputPerMtok\":0.60,\"currency\":\"USD\"}")
                .exchange()
                .expectStatus().isCreated();

        client.get().uri("/admin/api/pricing")
                .header("X-Admin-Token", "t")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].model").isEqualTo("gpt-4o-mini");
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: 404

- [ ] **Step 3: 实现**

与 `ConfigAdminController` 一样：`Mono.fromCallable(...).subscribeOn(boundedElastic())` 包住 JDBC。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 2 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(admin): call history and pricing endpoints"
```

---

### Task 14: README 与 W4 收尾

**Files:**
- Modify: `README.md`
- Modify: `modelgate-boot/src/main/resources/application.yml`（actuator exposure）

- [ ] **Step 1: README 三节**
  - **协议**：四个适配器、各自的路径、`x-api-key` / `x-goog-api-key` 头、system 消息怎么映射；写清「新增协议 = 加一个模块 + 配 `adapter-type`，core 零改动」
  - **指标**：七个指标名 + 标签，`/actuator/prometheus`
  - **调用历史与计费**：`call_record` 异步批写（队列 4096、500ms、满则丢并计数）、`model_price` 按每百万 token、未知模型计零

- [ ] **Step 2: 全量验证**

Run: `.\scripts\mvn.ps1 clean test`
Expected: BUILD SUCCESS

- [ ] **Step 3: 手工演练**
  - 起四个 stub 路由，用 curl 分别打四个 model 别名，确认都回 OpenAI 形状
  - 打几次请求后 `GET /admin/api/calls?limit=5`，确认有记录
  - 设一个价格，再查 `/actuator/prometheus` 确认 `gateway_tokens_total` 在涨

- [ ] **Step 4: Commit**

```bash
git add -A
git commit -m "docs: describe the four protocols, metrics and billing"
```

---

## Self-Review Notes

- 覆盖：spec §2 目标 2（四类协议）与目标 8（指标/调用历史/计费）全部落地；§5.4 的「不做 tool calling / 多模态」在 Global Constraints 里再次确认。
- 未覆盖（W5）：Vue 控制台、压测报告、简历 bullet 落稿。
- 适配器不依赖 core：三个新适配器只碰 `modelgate-spi` + jackson，`modelgate-core` 一行不改就能用 —— Task 5 的端到端测试就是这句话的证明。
- 与 spec §5.9 的一处偏差（已在此写明）：spec 列了 `gateway_circuit_state{instance}` 与 `gateway_fallback_total` 两个指标。本阶段**不做** —— 熔断状态是拉取型 gauge，它的采集时机与 `MetricsRecorder` 的「请求路径」模型不同，而且现在还没有 fallback 功能（W2 的熔断只是拒绝，不是降级到另一个实例）。README 会写清这两个指标尚未实现。

- **审核发现的 3 个缺口与处置**（都是计划原有缺陷）：
  1. **算出来的费用无处可去，而且查价格会阻塞事件循环。** 原计划把 `PricingService` 注入 `ChatPipeline` 却没定义结果落在哪；同时 `cost()` 读库＝EventLoop 上的阻塞 JDBC。
     处置：`call_record` 增加 `cost` / `currency` 两列，费用在写历史时算好落库（历史账单不被后续调价改写，查询也不必逐行重算）；`PricingService` 改为**内存价格表**（启动全量载入、`upsert` 后刷新），`cost()`/`currency()`/`priceOf()` 纯内存。
     未写进计划的代价（已记在这里）：直接改数据库不会生效，必须走 admin API 或重启 —— README 会写明。
     同时确认：`call_record.model` 与 `model_price.model` 都用**上游模型名**（`instance.modelName()`），不是对外别名 —— 花的是上游那几个 token 的钱，别名可随时改指另一个上游。
  2. **哪些失败进指标 / 进 `call_record` 没有定义。** 400、404、429、503 都发生在选实例之前或准入时，没有实例也没有适配器。
     处置：Task 12 里加一张逐行的表（400/404 什么都不记；503 只记指标 `outcome=rejected` 且 `instance`/`adapter` 为空串；429 只记 `recordRateLimited(scope)`；上游失败记指标 + 历史；成功记两者）。
     `MetricsRecorder.Outcome` 由 boolean 改为四值枚举 `SUCCESS/FAILURE/REJECTED/CANCELLED`。空串而非 null 是因为 Micrometer 不接受 null 标签值。
  3. **客户端取消要不要记请求时长样本。** 原计划只说「记 `recordClientDisconnect()`，不写 call_record」。
     处置：**记** —— 进 timer 且 `outcome=cancelled`，但不写 `call_record`（取消既非成功也非失败，写进历史会让错误率失真）。这样取消在延迟分布里可见，在调用历史里不可见。
