# ModelGate M1（W1 · 端到端直通）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 一个能真正转发 OpenAI 兼容请求的最小闭环——`POST /v1/chat/completions`（流式 + 非流式）与 `GET /v1/models`，经 OpenAI 协议适配器打到任意兼容上游。

**Architecture:** 多模块 Maven（spi / core / adapters / boot）；core 只认 `ProtocolAdapter` SPI；W1 的配置来自 `application.yml` 的 `gateway.bootstrap`（控制面版本化 / 广播在 W3 接入）；HTTP 写出用 `ServerHttpResponse` 直写，避开 `Mono<ResponseEntity<?>>` 的类型擦除坑。

**Tech Stack:** Java 17、Spring Boot 3.5.16、WebFlux、Reactor、Jackson、JUnit 5 + reactor-test、reactor-netty（测试内 stub 上游）

**Spec:** `docs/superpowers/specs/2026-12-23-modelgate-design.md`

## Global Constraints

- 仓库：`E:\github\我的GitHub项目\modelgate`；根包 `com.modelgate`；模块 `modelgate-spi` / `modelgate-core` / `modelgate-adapters` / `modelgate-boot`
- JDK 17 固定为 `C:\Users\xly18\.jdks\ms-17.0.19`；**所有 mvn 命令走 `.\scripts\mvn.ps1`**（它设置 JAVA_HOME，本机默认是 JDK 8）
- Spring Boot **3.5.16**（不要 4.x）；Java `17`
- 数据面全程非阻塞，禁止 `.block()`（测试代码除外）
- 错误响应 OpenAI 形状：`{"error":{"message","type","code"}}`
- 不复制 JAiRouter 的包名 / 作者头 / issue 编号 / 注释；不写任何指向该项目的引用
- 每个 Task 结束提交一次（conventional commits）
- 每个 Task 的验证命令都从仓库根执行

## Review Focus

1. 客户端流式中途断开 → 上游 Flux 被取消（Task 7 的 `propagatesCancellationToUpstreamFlux`；整条链路 W6 覆盖）
2. 上游返回非 2xx → 网关回 OpenAI 形状错误而不是挂起（Task 10 的 `upstreamFailureReturns502WithErrorShape`；Task 8 的 `postStreamEmitsErrorOnNon2xx`）
3. 上游流里混入无法解析的载荷 → 忽略该条、不断流（Task 6 的 `decodeStreamParsesSsePayloadsAndStopsAtDone`）
4. 上游流没发 `[DONE]` 就结束 → 桥仍补发 `[DONE]`（Task 7 的 `appendsDoneEvenWhenUpstreamCompletesWithoutFinishReason`）
5. `stream_options` 只在显式 `include_usage=true` 时才写到上游（Task 5 的 `encodeOmitsStreamOptionsWhenNotRequested`；`stream=false` 带 stream_options 按非流式处理）

## File Structure（W1 结束时的地图）

```
E:\github\我的GitHub项目\modelgate\
├── pom.xml                                   parent（boot 3.5.16, java 17）
├── scripts\mvn.ps1                           JAVA_HOME=JDK17 → mvn
├── .gitignore
├── modelgate-spi\src\main\java\com\modelgate\spi\
│   ├── ProtocolAdapter.java                  上游协议 SPI
│   ├── CanonicalChatRequest.java             规范请求（含 Message）
│   ├── CanonicalChatResponse.java            规范非流式响应
│   ├── CanonicalStreamChunk.java             规范流式事件
│   ├── TokenUsage.java                       prompt/completion 计数
│   ├── InstanceView.java                     实例视图（SPI 入参）
│   ├── UpstreamRequest.java                  上游请求（url/headers/json body）
│   └── UpstreamResponse.java                 上游非流式响应（status/body）
├── modelgate-core\src\main\java\com\modelgate\
│   ├── control\ConfigSnapshot.java           不可变配置快照（含 4 个嵌套 record）
│   ├── control\BootstrapProperties.java      gateway.bootstrap 的绑定记录
│   ├── control\BootstrapConfigLoader.java    绑定 → 快照（补默认值）
│   ├── control\SnapshotHolder.java           AtomicReference 持有当前快照
│   ├── control\ControlPlaneConfiguration.java 快照 bean
│   ├── route\RoutingPlan.java                adapterType + 候选实例
│   ├── route\ModelNotFoundException.java     404
│   ├── route\NoAvailableInstanceException.java 无可用实例
│   ├── route\RouteResolver.java              model 别名 → RoutingPlan
│   ├── pipeline\AdapterRegistry.java         type → ProtocolAdapter
│   ├── pipeline\UpstreamClient.java          WebClient 封装（post / postStream）
│   ├── pipeline\UpstreamException.java       上游非 2xx
│   ├── pipeline\HttpClientConfiguration.java WebClient bean
│   ├── pipeline\ChatPipeline.java            complete / streamFrames 编排
│   ├── pipeline\OpenAiSseBridge.java         规范 chunk → SSE 帧（+ [DONE]）
│   ├── access\OpenAiWire.java                入站解析 + 非流式出站格式
│   ├── access\InvalidRequestException.java   400
│   ├── access\OpenAiChatController.java      POST /v1/chat/completions
│   ├── access\OpenAiModelController.java     GET /v1/models
│   ├── access\RequestIdWebFilter.java        X-Request-Id 生成/回显
│   ├── access\GatewayErrorHandler.java       @RestControllerAdvice 错误形状
│   └── access\ResponseWriter.java            JSON / SSE 直写
├── modelgate-adapters\src\main\java\com\modelgate\adapters\openai\
│   └── OpenAiAdapter.java                    OpenAI 上游协议实现（@Component）
└── modelgate-boot\
    ├── src\main\java\com\modelgate\boot\ModelGateApplication.java
    ├── src\main\resources\application.yml
    └── src\test\java\com\modelgate\boot\
        ├── ApplicationContextTest.java
        ├── StubUpstream.java                 测试内 reactor-netty 上游
        └── GatewayEndToEndTest.java          全链路（非流式 + 流式）
```

---

### Task 1: Maven 多模块骨架 + Boot 启动

**Files:**
- Create: `pom.xml`, `.gitignore`, `scripts/mvn.ps1`
- Create: `modelgate-{spi,core,adapters,boot}/pom.xml`
- Create: `modelgate-boot/src/main/java/com/modelgate/boot/ModelGateApplication.java`
- Create: `modelgate-boot/src/main/resources/application.yml`
- Create: `modelgate-boot/src/test/java/com/modelgate/boot/ApplicationContextTest.java`

**Interfaces:**
- Produces: 四个模块可被 `.\scripts\mvn.ps1 -pl <module> -am test` 构建；`com.modelgate.boot.ModelGateApplication` 启动类（`scanBasePackages = "com.modelgate"`）

- [ ] **Step 1: 写 `.gitignore`、`scripts/mvn.ps1`、parent `pom.xml`**

`.gitignore`：`target/`、`.idea/`、`*.iml`、`.DS_Store`、`node_modules/`、`dist/`、`.env`

`scripts/mvn.ps1`：
```powershell
$env:JAVA_HOME = 'C:\Users\xly18\.jdks\ms-17.0.19'
& mvn @args
```

parent `pom.xml`：
```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.5.16</version>
        <relativePath/>
    </parent>
    <groupId>com.modelgate</groupId>
    <artifactId>modelgate-parent</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <packaging>pom</packaging>
    <modules>
        <module>modelgate-spi</module>
        <module>modelgate-core</module>
        <module>modelgate-adapters</module>
        <module>modelgate-boot</module>
    </modules>
    <properties>
        <java.version>17</java.version>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>
</project>
```

- [ ] **Step 2: 写四个模块 pom（parent 均指向 `com.modelgate:modelgate-parent:0.1.0-SNAPSHOT`，`<relativePath>../pom.xml</relativePath>`）**

依赖清单（版本全部由 Boot parent 管理，不写 version）：
- `modelgate-spi`：`jackson-annotations`、`io.projectreactor:reactor-core`；test：`spring-boot-starter-test`、`jackson-databind`
- `modelgate-core`：`modelgate-spi`、`spring-boot-starter-webflux`；test：`spring-boot-starter-test`、`io.projectreactor:reactor-test`
- `modelgate-adapters`：`modelgate-spi`、`spring-context`、`jackson-databind`；test：`spring-boot-starter-test`、`io.projectreactor:reactor-test`
- `modelgate-boot`：`modelgate-core`、`modelgate-adapters`、`spring-boot-starter-webflux`；test：`spring-boot-starter-test`、`reactor-test`；build 加 `spring-boot-maven-plugin`

- [ ] **Step 3: 写启动类与 `application.yml`**

```java
package com.modelgate.boot;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = "com.modelgate")
public class ModelGateApplication {
    public static void main(String[] args) {
        SpringApplication.run(ModelGateApplication.class, args);
    }
}
```

`application.yml`：
```yaml
spring:
  application:
    name: modelgate

server:
  address: 127.0.0.1
  port: 8080
```

- [ ] **Step 4: 写 context 测试并运行（应失败：模块尚未被聚合构建/或 class缺失）**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest
class ApplicationContextTest {
    @Test
    void contextLoads() {
    }
}
```

Run: `.\scripts\mvn.ps1 -q -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，`Tests run: 1`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "chore: maven multi-module skeleton with boot app"
```

---

### Task 2: SPI 规范模型

**Files:**
- Create: `modelgate-spi/src/main/java/com/modelgate/spi/{ProtocolAdapter,CanonicalChatRequest,CanonicalChatResponse,CanonicalStreamChunk,TokenUsage,InstanceView,UpstreamRequest,UpstreamResponse}.java`
- Test: `modelgate-spi/src/test/java/com/modelgate/spi/CanonicalModelTest.java`

**Interfaces:**
- Produces（后续任务全部依赖这些名字，不得改名）:
  - `CanonicalChatRequest(String model, List<Message> messages, boolean stream, boolean includeUsage, Double temperature, Double topP, Integer maxTokens, List<String> stop)`，嵌套 `record Message(String role, String content)`
  - `CanonicalChatResponse(String id, String model, String content, String finishReason, TokenUsage usage)`
  - `CanonicalStreamChunk(String id, String model, String role, String delta, String finishReason, TokenUsage usage)`
  - `TokenUsage(int promptTokens, int completionTokens)`，方法 `int totalTokens()`
  - `InstanceView(String name, String service, String baseUrl, String modelName, int weight, boolean enabled, Map<String,String> headers)`
  - `UpstreamRequest(String url, Map<String,String> headers, String jsonBody)`
  - `UpstreamResponse(int status, String body)`
  - `interface ProtocolAdapter { String type(); UpstreamRequest encode(CanonicalChatRequest, InstanceView); CanonicalChatResponse decode(UpstreamResponse); Flux<CanonicalStreamChunk> decodeStream(Flux<String> upstreamPayloads); }`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.spi;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CanonicalModelTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void chatRequestRoundTripsThroughJson() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest(
                "gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "你好")),
                true, true, 0.7, 1.0, 256, List.of("\n\n"));
        String json = mapper.writeValueAsString(request);
        assertEquals(request, mapper.readValue(json, CanonicalChatRequest.class));
    }

    @Test
    void tokenUsageTotals() {
        assertEquals(150, new TokenUsage(100, 50).totalTokens());
    }
}
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-spi test`
Expected: 编译失败（类不存在）

- [ ] **Step 3: 写 8 个 SPI 类型（record 如上 Interfaces；`ProtocolAdapter` 的 `decodeStream` 语义注释一句：入参是上游 SSE 的 data 载荷（`data:` 前缀已由 WebFlux 剥掉）或 NDJSON 的每一行）**

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-spi test`
Expected: BUILD SUCCESS，`Tests run: 2`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(spi): canonical chat models and protocol adapter spi"
```

---

### Task 3: 配置快照 + bootstrap 绑定

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/control/{ConfigSnapshot,BootstrapProperties,BootstrapConfigLoader,SnapshotHolder,ControlPlaneConfiguration}.java`
- Modify: `modelgate-boot/src/main/java/com/modelgate/boot/ModelGateApplication.java`（加 `@ConfigurationPropertiesScan("com.modelgate")`）
- Test: `modelgate-core/src/test/java/com/modelgate/control/BootstrapConfigLoaderTest.java`

**Interfaces:**
- Produces:
  - `ConfigSnapshot(List<ServiceDef> services, List<InstanceDef> instances, List<RouteDef> routes, Tunables tunables)`
    - `ServiceDef(String name, String adapterType, boolean enabled)`
    - `InstanceDef(String name, String service, String baseUrl, String modelName, int weight, boolean enabled, String healthPath, Map<String,String> headers)`
    - `RouteDef(String modelAlias, String service, int priority, boolean enabled)`
    - `Tunables(long firstTokenTimeoutMs, long idleTimeoutMs, long circuitWindowMs, int circuitMinRequests, double circuitFailureRate, long circuitOpenMs, long circuitProbeTimeoutMs, long healthIntervalMs, int healthFailureThreshold, int retryMaxAttempts)` + `static Tunables defaults()`
  - `BootstrapProperties`（`@ConfigurationProperties("gateway.bootstrap")` record；嵌套 `ServiceProps(String, String, Boolean)`、`InstanceProps(String,String,String,String,Integer,Boolean,String,Map)`、`RouteProps(String,String,Integer,Boolean)`、`TunablesProps(Long,Long,Long,Integer,Double,Long,Long,Long,Integer,Integer)`）
  - `BootstrapConfigLoader(BootstrapProperties).load(): ConfigSnapshot`
  - `SnapshotHolder(ConfigSnapshot).current()/replace(ConfigSnapshot)`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.control;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class BootstrapConfigLoaderTest {

    @Test
    void mapsBootstrapPropertiesIntoSnapshot() {
        BootstrapProperties props = new BootstrapProperties(
                List.of(new BootstrapProperties.ServiceProps("stub", "openai", null)),
                List.of(new BootstrapProperties.InstanceProps("stub-1", "stub",
                        "http://127.0.0.1:9999", "gpt-4o-mini", null, null, null, null)),
                List.of(new BootstrapProperties.RouteProps("gpt-4o-mini", "stub", null, null)),
                null);

        ConfigSnapshot snapshot = new BootstrapConfigLoader(props).load();

        assertEquals(1, snapshot.services().size());
        assertTrue(snapshot.services().get(0).enabled());
        assertEquals(1, snapshot.instances().size());
        assertEquals(1, snapshot.instances().get(0).weight());
        assertTrue(snapshot.instances().get(0).enabled());
        assertEquals(Map.of(), snapshot.instances().get(0).headers());
        assertTrue(snapshot.routes().get(0).enabled());
        assertEquals(ConfigSnapshot.Tunables.defaults(), snapshot.tunables());
    }

    @Test
    void emptyBootstrapYieldsEmptySnapshotWithDefaultTunables() {
        ConfigSnapshot snapshot = new BootstrapConfigLoader(
                new BootstrapProperties(null, null, null, null)).load();
        assertTrue(snapshot.services().isEmpty());
        assertTrue(snapshot.instances().isEmpty());
        assertEquals(ConfigSnapshot.Tunables.defaults(), snapshot.tunables());
    }
}
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

- `ConfigSnapshot.Tunables.defaults()` = `new Tunables(30_000, 60_000, 10_000, 20, 0.5, 30_000, 2_000, 5_000, 3, 2)`
- 默认值规则：`enabled` 为 null → true；`weight` 为 null → 1；`priority` 为 null → 0；`headers` 为 null → `Map.of()`；列表 null → `List.of()`；`TunablesProps` 为 null 或字段为 null → 对应默认值
- `SnapshotHolder`：`AtomicReference<ConfigSnapshot>`，提供 `current()` / `replace()`
- `BootstrapConfigLoader`：`@Component`，构造注入 `BootstrapProperties`
- `ControlPlaneConfiguration`：`@Configuration`；`@Bean SnapshotHolder snapshotHolder(BootstrapConfigLoader loader) { return new SnapshotHolder(loader.load()); }`
- `ModelGateApplication` 上加 `@ConfigurationPropertiesScan("com.modelgate")`

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: BUILD SUCCESS，`Tests run: 2`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(control): immutable config snapshot fed by gateway.bootstrap properties"
```

---

### Task 4: 路由解析

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/route/{RoutingPlan,ModelNotFoundException,NoAvailableInstanceException,RouteResolver}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/route/RouteResolverTest.java`

**Interfaces:**
- Produces:
  - `RoutingPlan(String adapterType, List<InstanceView> candidates)`
  - `ModelNotFoundException extends RuntimeException`（message `"unknown model: " + alias`）
  - `NoAvailableInstanceException extends RuntimeException`
  - `@Component RouteResolver(SnapshotHolder).resolve(String modelAlias)` —— 抛 `ModelNotFoundException` / `NoAvailableInstanceException`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.route;

import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.SnapshotHolder;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RouteResolverTest {

    private static ConfigSnapshot snapshot(boolean instanceEnabled) {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("stub", "openai", true)),
                List.of(new ConfigSnapshot.InstanceDef("stub-1", "stub", "http://127.0.0.1:9999",
                        "gpt-4o-mini", 1, instanceEnabled, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("gpt-4o-mini", "stub", 1, true)),
                ConfigSnapshot.Tunables.defaults());
    }

    @Test
    void resolvesModelAliasToBackendInstances() {
        RouteResolver resolver = new RouteResolver(new SnapshotHolder(snapshot(true)));
        RoutingPlan plan = resolver.resolve("gpt-4o-mini");
        assertEquals("openai", plan.adapterType());
        assertEquals(1, plan.candidates().size());
        assertEquals("http://127.0.0.1:9999", plan.candidates().get(0).baseUrl());
    }

    @Test
    void unknownAliasThrows() {
        RouteResolver resolver = new RouteResolver(new SnapshotHolder(snapshot(true)));
        assertThrows(ModelNotFoundException.class, () -> resolver.resolve("nope"));
    }

    @Test
    void disabledInstanceIsNotACandidate() {
        RouteResolver resolver = new RouteResolver(new SnapshotHolder(snapshot(false)));
        assertThrows(NoAvailableInstanceException.class, () -> resolver.resolve("gpt-4o-mini"));
    }
}
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现 `RouteResolver.resolve`**

逻辑：在当前快照找 `enabled && modelAlias.equals(alias)` 的 `RouteDef`；没有 → `ModelNotFoundException`。找 `service` 同名且 enabled 的 `ServiceDef`；没有 → `ModelNotFoundException`。候选 = 该 service 下 `enabled` 的 `InstanceDef` 转 `InstanceView`（headers null → `Map.of()`）；空 → `NoAvailableInstanceException`。

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: BUILD SUCCESS，`Tests run: 5`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(route): resolve model aliases to candidate instances from the snapshot"
```

---

### Task 5: OpenAI 适配器 —— encode + decode

**Files:**
- Create: `modelgate-adapters/src/main/java/com/modelgate/adapters/openai/OpenAiAdapter.java`
- Test: `modelgate-adapters/src/test/java/com/modelgate/adapters/openai/OpenAiAdapterTest.java`

**Interfaces:**
- Produces: `@Component OpenAiAdapter(ObjectMapper)` implements `ProtocolAdapter`；`type()` = `"openai"`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.adapters.openai;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class OpenAiAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OpenAiAdapter adapter = new OpenAiAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("stub-1", "stub", "http://127.0.0.1:9999/", "gpt-4o-mini", 1, true,
                Map.of("Authorization", "Bearer sk-test"));
    }

    @Test
    void typeIsOpenai() {
        assertEquals("openai", adapter.type());
    }

    @Test
    void encodeBuildsUpstreamRequest() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                true, true, 0.7, null, 256, List.of("\n"));

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:9999/v1/chat/completions", up.url());
        assertEquals("Bearer sk-test", up.headers().get("Authorization"));
        assertEquals("application/json", up.headers().get("Content-Type"));

        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("gpt-4o-mini", body.path("model").asText());
        assertEquals("user", body.path("messages").get(0).path("role").asText());
        assertEquals("hi", body.path("messages").get(0).path("content").asText());
        assertTrue(body.path("stream").asBoolean());
        assertTrue(body.path("stream_options").path("include_usage").asBoolean());
        assertEquals(0.7, body.path("temperature").asDouble());
        assertEquals(256, body.path("max_tokens").asInt());
        assertEquals("\n", body.path("stop").get(0).asText());
        assertFalse(body.has("top_p"));
    }

    @Test
    void encodeOmitsStreamOptionsWhenNotRequested() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, false, null, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());
        JsonNode body = mapper.readTree(up.jsonBody());
        assertFalse(body.path("stream").asBoolean());
        assertFalse(body.has("stream_options"));
    }

    @Test
    void decodeParsesNonStreamResponse() {
        String json = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\",\"model\":\"gpt-4o-mini\"," +
                "\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"hello\"},\"finish_reason\":\"stop\"}]," +
                "\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}";
        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, json));
        assertEquals("hello", response.content());
        assertEquals("stop", response.finishReason());
        assertEquals(new TokenUsage(10, 2), response.usage());
        assertEquals("chatcmpl-1", response.id());
    }
}
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-adapters -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

- `encode`：URL = 去掉 baseUrl 尾部 `/` + `/v1/chat/completions`；headers = 复制 `instance.headers()`，`putIfAbsent("Content-Type","application/json")`；body 用 Jackson `ObjectNode`/`Map` 构造：`model` = `instance.modelName()`，`messages` = `[{role, content}]`，`stream`，非空才写 `temperature` / `top_p` / `max_tokens`，`stop` 非空才写；仅当 `stream && includeUsage` 写 `stream_options.include_usage=true`
- `decode`：读 `choices[0].message.content`、`choices[0].finish_reason`、`usage.prompt_tokens` / `usage.completion_tokens`、`id`、`model`；字段缺失时给空串/0 而不是抛异常
- `decodeStream` 本 task 先返回 `Flux.error(new UnsupportedOperationException())`（Task 6 实现）

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-adapters -am test`
Expected: BUILD SUCCESS，`Tests run: 4`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(adapters): openai protocol adapter encode and decode"
```

---

### Task 6: OpenAI 适配器 —— decodeStream

**Files:**
- Modify: `modelgate-adapters/src/main/java/com/modelgate/adapters/openai/OpenAiAdapter.java`
- Modify: `modelgate-adapters/src/test/java/com/modelgate/adapters/openai/OpenAiAdapterTest.java`

**Interfaces:**
- Consumes: `CanonicalStreamChunk(String id, String model, String role, String delta, String finishReason, TokenUsage usage)`
- Produces: `decodeStream(Flux<String>)` 语义 —— 载荷 `"[DONE]"` 结束流（不产出 chunk）；无法解析的载荷丢弃；`choices` 为空但带 `usage` 的 chunk 产出 usage-only 事件

- [ ] **Step 1: 在 `OpenAiAdapterTest` 增加流式测试**

```java
    @Test
    void decodeStreamParsesSsePayloadsAndStopsAtDone() {
        List<String> payloads = List.of(
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                "not-json",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你\"},\"finish_reason\":null}]}",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"好\"},\"finish_reason\":null}]}",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2}}",
                "[DONE]",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"SHOULD-NOT-APPEAR\"},\"finish_reason\":null}]}"
        );

        reactor.test.StepVerifier.create(adapter.decodeStream(reactor.core.publisher.Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("assistant", c.role()))
                .assertNext(c -> assertEquals("你", c.delta()))
                .assertNext(c -> assertEquals("好", c.delta()))
                .assertNext(c -> assertEquals("stop", c.finishReason()))
                .assertNext(c -> assertEquals(new TokenUsage(10, 2), c.usage()))
                .verifyComplete();
    }
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-adapters -am test`
Expected: FAIL（`UnsupportedOperationException`）

- [ ] **Step 3: 实现**

`decodeStream`：对每个载荷 `trim`；空串跳过；`"[DONE]"` 用 `takeWhile` 截断且不产出；JSON 解析失败 → 丢弃（记 debug 日志）；有 `choices[0]` → 产出 `CanonicalStreamChunk(id, model, delta.role 可空, delta.content 可空, finish_reason 可空, null)`；无 choices 但有 `usage` → 产出 usage-only chunk（role/delta/finishReason 为 null，`usage = new TokenUsage(prompt, completion)`）。

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-adapters -am test`
Expected: BUILD SUCCESS，`Tests run: 5`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(adapters): openai streaming payload decoding"
```

---

### Task 7: SSE 桥（规范 chunk → OpenAI SSE 帧）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/pipeline/OpenAiSseBridge.java`
- Test: `modelgate-core/src/test/java/com/modelgate/pipeline/OpenAiSseBridgeTest.java`

**Interfaces:**
- Produces: `@Component OpenAiSseBridge(ObjectMapper).toFrames(Flux<CanonicalStreamChunk>): Flux<String>` — 每个元素是一整帧（`"data: " + json + "\n\n"`，`[DONE]` 帧为 `"data: [DONE]\n\n"`），流结束必附一帧 `[DONE]`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.pipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class OpenAiSseBridgeTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OpenAiSseBridge bridge = new OpenAiSseBridge(mapper);

    private static String json(String frame) throws Exception {
        return frame.substring("data: ".length()).trim();
    }

    @Test
    void formatsChunksAsSseFramesAndAppendsDone() throws Exception {
        Flux<CanonicalStreamChunk> chunks = Flux.just(
                new CanonicalStreamChunk("c1", "gpt-4o-mini", "assistant", "", null, null),
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, "你", null, null),
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, "", "stop", null),
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, null, null, new TokenUsage(10, 2)));

        List<String> frames = new ArrayList<>(bridge.toFrames(chunks).collectList().block());

        assertEquals(5, frames.size());
        for (int i = 0; i < 4; i++) {
            assertTrue(frames.get(i).startsWith("data: "));
            assertTrue(frames.get(i).endsWith("\n\n"));
        }
        assertEquals("data: [DONE]\n\n", frames.get(4));

        JsonNode first = mapper.readTree(json(frames.get(0)));
        assertEquals("chat.completion.chunk", first.path("object").asText());
        assertEquals("assistant", first.path("choices").get(0).path("delta").path("role").asText());

        assertEquals("你", mapper.readTree(json(frames.get(1))).path("choices").get(0).path("delta").path("content").asText());
        assertEquals("stop", mapper.readTree(json(frames.get(2))).path("choices").get(0).path("finish_reason").asText());
        assertEquals(10, mapper.readTree(json(frames.get(3))).path("usage").path("prompt_tokens").asInt());
        assertEquals(12, mapper.readTree(json(frames.get(3))).path("usage").path("total_tokens").asInt());
    }

    @Test
    void appendsDoneEvenWhenUpstreamCompletesWithoutFinishReason() {
        Flux<CanonicalStreamChunk> chunks = Flux.just(
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, "hi", null, null));
        List<String> frames = bridge.toFrames(chunks).collectList().block();
        assertEquals("data: [DONE]\n\n", frames.get(frames.size() - 1));
    }

    @Test
    void propagatesCancellationToUpstreamFlux() {
        AtomicBoolean cancelled = new AtomicBoolean();
        Flux<CanonicalStreamChunk> upstream = Flux.<CanonicalStreamChunk>never()
                .doOnCancel(() -> cancelled.set(true));
        StepVerifier.create(bridge.toFrames(upstream), 0).thenCancel().verify();
        assertTrue(cancelled.get());
    }
}
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

每 chunk 构造 `ObjectNode`：`id`、`object:"chat.completion.chunk"`、`created`（epoch 秒）、`model`、`choices:[{index:0, delta:{...}, finish_reason}]`；`role` 非空 → `delta.role`；`delta` 非空 → `delta.content`；`finishReason` 非空 → `finish_reason` 值，否则 `null`（写 `NullNode`）；`usage` 非空 → 顶层 `usage:{prompt_tokens, completion_tokens, total_tokens}`，此时 `choices: []`。`map(...)` 后 `concatWith(Flux.just("data: [DONE]\n\n"))`。

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: BUILD SUCCESS，`Tests run: 8`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(pipeline): openai sse bridge with terminal done frame"
```

---

### Task 8: UpstreamClient

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/pipeline/{UpstreamClient,UpstreamException,HttpClientConfiguration}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/pipeline/UpstreamClientTest.java`

**Interfaces:**
- Produces:
  - `@Component UpstreamClient(WebClient)`：`Mono<UpstreamResponse> post(UpstreamRequest)`；`Flux<String> postStream(UpstreamRequest)`（SSE data 载荷 / NDJSON 行；非 2xx 时 `Flux.error(UpstreamException)`）
  - `UpstreamException extends RuntimeException`：`int status()`、`String body()`
  - `@Configuration HttpClientConfiguration`：`@Bean WebClient webClient(WebClient.Builder builder)`

- [ ] **Step 1: 写测试（内嵌 reactor-netty stub）**

```java
package com.modelgate.pipeline;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import org.springframework.web.reactive.function.client.WebClient;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class UpstreamClientTest {

    private final UpstreamClient client = new UpstreamClient(WebClient.builder().build());

    @Test
    void postReturnsStatusAndBody() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(r -> r.post("/v1/chat/completions", (req, res) ->
                        res.header("Content-Type", "application/json")
                                .sendString(Mono.just("{\"ok\":true}")).then()))
                .bindNow();
        try {
            UpstreamRequest request = new UpstreamRequest(
                    "http://127.0.0.1:" + server.port() + "/v1/chat/completions",
                    Map.of("Content-Type", "application/json"), "{}");
            UpstreamResponse response = client.post(request).block();
            assertNotNull(response);
            assertEquals(200, response.status());
            assertEquals("{\"ok\":true}", response.body());
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void postStreamYieldsSsePayloads() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(r -> r.post("/v1/chat/completions", (req, res) ->
                        res.header("Content-Type", "text/event-stream")
                                .sendString(Mono.just("data: {\"a\":1}\n\ndata: [DONE]\n\n")).then()))
                .bindNow();
        try {
            UpstreamRequest request = new UpstreamRequest(
                    "http://127.0.0.1:" + server.port() + "/v1/chat/completions",
                    Map.of("Content-Type", "application/json"), "{}");
            List<String> payloads = client.postStream(request).collectList().block();
            assertEquals(List.of("{\"a\":1}", "[DONE]"), payloads);
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void postStreamEmitsErrorOnNon2xx() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(r -> r.post("/v1/chat/completions", (req, res) ->
                        res.status(503).header("Content-Type", "application/json")
                                .sendString(Mono.just("{\"error\":\"busy\"}")).then()))
                .bindNow();
        try {
            UpstreamRequest request = new UpstreamRequest(
                    "http://127.0.0.1:" + server.port() + "/v1/chat/completions",
                    Map.of("Content-Type", "application/json"), "{}");
            UpstreamException ex = assertThrows(UpstreamException.class,
                    () -> client.postStream(request).collectList().block());
            assertEquals(503, ex.status());
        } finally {
            server.disposeNow();
        }
    }
}
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`post`：`webClient.post().uri(url).headers(h -> h.setAll(headers)).bodyValue(jsonBody).exchangeToMono(r -> r.bodyToMono(String.class).defaultIfEmpty("").map(b -> new UpstreamResponse(r.statusCode().value(), b)))`

`postStream`：同上但 `exchangeToFlux`；2xx → `r.bodyToFlux(String.class)`；非 2xx → `r.bodyToMono(String.class).defaultIfEmpty("").flatMapMany(b -> Flux.error(new UpstreamException(r.statusCode().value(), b)))`

若 `server.port()` 在该 reactor-netty 版本不可用，改用 `((java.net.InetSocketAddress) server.address()).getPort()`。

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: BUILD SUCCESS，`Tests run: 11`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(pipeline): webclient upstream client with streaming and status checks"
```

---

### Task 9: OpenAiWire（入站解析 + 非流式出站）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/access/{OpenAiWire,InvalidRequestException}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/access/OpenAiWireTest.java`

**Interfaces:**
- Produces:
  - `@Component OpenAiWire(ObjectMapper)`：
    - `CanonicalChatRequest parseRequest(JsonNode body)` —— 非法入参抛 `InvalidRequestException`
    - `ObjectNode formatResponse(CanonicalChatResponse response)`
  - `InvalidRequestException extends RuntimeException`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class OpenAiWireTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OpenAiWire wire = new OpenAiWire(mapper);

    @Test
    void parsesFullRequest() throws Exception {
        JsonNode node = mapper.readTree("""
                {"model":"gpt-4o-mini",
                 "messages":[{"role":"system","content":"you are a cat"},{"role":"user","content":"hi"}],
                 "stream":true,"stream_options":{"include_usage":true},
                 "temperature":0.2,"top_p":0.9,"max_tokens":128,"stop":"END"}
                """);
        CanonicalChatRequest req = wire.parseRequest(node);
        assertEquals("gpt-4o-mini", req.model());
        assertEquals(2, req.messages().size());
        assertEquals("you are a cat", req.messages().get(0).content());
        assertTrue(req.stream());
        assertTrue(req.includeUsage());
        assertEquals(0.2, req.temperature());
        assertEquals(0.9, req.topP());
        assertEquals(128, req.maxTokens());
        assertEquals(List.of("END"), req.stop());
    }

    @Test
    void defaultsApplyWhenOptionalFieldsMissing() throws Exception {
        JsonNode node = mapper.readTree("{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");
        CanonicalChatRequest req = wire.parseRequest(node);
        assertFalse(req.stream());
        assertFalse(req.includeUsage());
        assertNull(req.temperature());
        assertNull(req.topP());
        assertNull(req.maxTokens());
        assertNull(req.stop());
    }

    @Test
    void missingModelIsRejected() throws Exception {
        JsonNode node = mapper.readTree("{\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");
        assertThrows(InvalidRequestException.class, () -> wire.parseRequest(node));
    }

    @Test
    void nonTextContentIsRejected() throws Exception {
        JsonNode node = mapper.readTree(
                "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"hi\"}]}]}");
        assertThrows(InvalidRequestException.class, () -> wire.parseRequest(node));
    }

    @Test
    void formatsNonStreamResponse() {
        ObjectNode out = wire.formatResponse(new CanonicalChatResponse(
                "chatcmpl-1", "gpt-4o-mini", "hello", "stop", new TokenUsage(10, 2)));
        assertEquals("chat.completion", out.path("object").asText());
        assertEquals("hello", out.path("choices").get(0).path("message").path("content").asText());
        assertEquals("stop", out.path("choices").get(0).path("finish_reason").asText());
        assertEquals(12, out.path("usage").path("total_tokens").asInt());
    }
}
```

- [ ] **Step 2: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`parseRequest`：`model` 必填非空；`messages` 必须是数组，每项 `role` 文本（缺省 `"user"`）、`content` 必须是文本节点（数组/对象 → `InvalidRequestException`）；`stream` 默认 false；`includeUsage` = `stream_options.include_usage` 默认 false；`temperature` / `top_p` / `max_tokens` 可空；`stop` 字符串或字符串数组，否则 null。

`formatResponse`：`id`、`object:"chat.completion"`、`created`（epoch 秒）、`model`、`choices:[{index:0, message:{role:"assistant", content}, finish_reason}]`、`usage:{prompt_tokens, completion_tokens, total_tokens}`。

- [ ] **Step 4: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-core -am test`
Expected: BUILD SUCCESS，`Tests run: 16`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(access): openai-compatible request parsing and response formatting"
```

---

### Task 10: 编排 + 控制器 + 非流式端到端

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/pipeline/{AdapterRegistry,ChatPipeline}.java`
- Create: `modelgate-core/src/main/java/com/modelgate/access/{ResponseWriter,OpenAiChatController,OpenAiModelController,RequestIdWebFilter,GatewayErrorHandler}.java`
- Create: `modelgate-boot/src/test/java/com/modelgate/boot/StubUpstream.java`
- Create: `modelgate-boot/src/test/java/com/modelgate/boot/GatewayEndToEndTest.java`

**Interfaces:**
- Produces:
  - `@Component AdapterRegistry(List<ProtocolAdapter>).byType(String type)`（未知类型抛 `IllegalStateException`）
  - `@Component ChatPipeline(SnapshotHolder, RouteResolver, AdapterRegistry, UpstreamClient, OpenAiSseBridge)`:
    - `Mono<CanonicalChatResponse> complete(CanonicalChatRequest)` —— 上游非 2xx 抛 `UpstreamException`
    - `Flux<String> streamFrames(CanonicalChatRequest)` —— SSE 帧
  - `@Component ResponseWriter(ObjectMapper)`：`Mono<Void> json(ServerHttpResponse, int status, JsonNode body)`；`Mono<Void> sse(ServerHttpResponse, Flux<String> frames)`
  - `OpenAiChatController`：`POST /v1/chat/completions`（`@RequestBody Mono<JsonNode>` + `ServerHttpResponse`）
  - `OpenAiModelController`：`GET /v1/models` → `{"object":"list","data":[{"id":<alias>,"object":"model","owned_by":"modelgate"}]}`（来自快照里 enabled 的路由）
  - `RequestIdWebFilter`（`@Component`）：读取或生成 `X-Request-Id`，写回响应头
  - `GatewayErrorHandler`（`@RestControllerAdvice`）：`InvalidRequestException` → 400 `code:"invalid_request"`；`ModelNotFoundException` → 404 `code:"model_not_found"`；`NoAvailableInstanceException` → 503 `code:"no_available_instance"`；`UpstreamException` → 502 `code:"upstream_error"`；其他 `Exception` → 500 `code:"internal_error"`；body 恒为 `{"error":{"message","type","code"}}`

- [ ] **Step 1: 写 `StubUpstream`（boot 测试目录）**

```java
package com.modelgate.boot;

import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

public final class StubUpstream {

    public static final String NON_STREAM_BODY = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\"," +
            "\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"hello\"}," +
            "\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}";

    private static final DisposableServer SERVER = HttpServer.create()
            .host("127.0.0.1").port(0)
            .route(routes -> routes.post("/v1/chat/completions", (req, res) ->
                    req.receive().aggregate().asString().flatMap(body -> {
                        if (body.contains("\"content\":\"FAIL\"")) {
                            return res.status(503).header("Content-Type", "application/json")
                                    .sendString(Mono.just("{\"error\":\"upstream busy\"}")).then();
                        }
                        return res.header("Content-Type", "application/json")
                                .sendString(Mono.just(NON_STREAM_BODY)).then();
                    })))
            .bindNow();

    private StubUpstream() {
    }

    public static int port() {
        return SERVER.port();
    }

    public static void dispose() {
        SERVER.disposeNow();
    }
}
```

- [ ] **Step 2: 写端到端测试**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GatewayEndToEndTest {

    @LocalServerPort
    int port;

    private WebTestClient client;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.bootstrap.services[0].name", () -> "stub");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.services[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.instances[0].name", () -> "stub-1");
        registry.add("gateway.bootstrap.instances[0].service", () -> "stub");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:" + StubUpstream.port());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.instances[0].weight", () -> "1");
        registry.add("gateway.bootstrap.instances[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].service", () -> "stub");
        registry.add("gateway.bootstrap.routes[0].priority", () -> "1");
        registry.add("gateway.bootstrap.routes[0].enabled", () -> "true");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.dispose();
    }

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    private static final String CHAT_BODY =
            "{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

    @Test
    void nonStreamChatReturnsOpenAiShape() {
        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(CHAT_BODY)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody()
                .jsonPath("$.object").isEqualTo("chat.completion")
                .jsonPath("$.choices[0].message.content").isEqualTo("hello")
                .jsonPath("$.usage.total_tokens").isEqualTo(12);
    }

    @Test
    void unknownModelReturns404WithErrorShape() {
        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"nope\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isNotFound()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("model_not_found");
    }

    @Test
    void upstreamFailureReturns502WithErrorShape() {
        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"FAIL\"}]}")
                .exchange()
                .expectStatus().isEqualTo(502)
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("upstream_error");
    }

    @Test
    void modelsEndpointListsRoutes() {
        client.get().uri("/v1/models")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.data[0].id").isEqualTo("gpt-4o-mini");
    }

    @Test
    void requestIdIsEchoed() {
        client.post().uri("/v1/chat/completions")
                .header("X-Request-Id", "req-123")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(CHAT_BODY)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Request-Id", "req-123");
    }
}
```

- [ ] **Step 3: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-boot -am test -Dtest=GatewayEndToEndTest`
Expected: 失败（类不存在 / 无路由）

- [ ] **Step 4: 实现**

- `ChatPipeline.complete`：`Mono.defer` 内 `resolver.resolve(model)` → 取 `candidates().get(0)` → `adapters.byType(plan.adapterType())` → `adapter.encode(request, instance)` → `upstream.post(up)` → 2xx 才 `adapter.decode`，否则 `Mono.error(new UpstreamException(status, body))`
- `ChatPipeline.streamFrames`：`Flux.defer` 内同上 → `bridge.toFrames(adapter.decodeStream(upstream.postStream(up)))`
- `OpenAiChatController.chat`：`body.flatMap(node -> { req = wire.parseRequest(node); if (!req.stream()) return pipeline.complete(req).flatMap(r -> writer.json(response, 200, wire.formatResponse(r))); return writer.sse(response, pipeline.streamFrames(req)); })`
- `ResponseWriter.json`：设状态码 + `APPLICATION_JSON`，`response.writeWith(Mono.just(buffer))`；`sse`：状态 200 + `new MediaType("text","event-stream", StandardCharsets.UTF_8)` + `Cache-Control: no-cache`，`response.writeAndFlushWith(frames.map(f -> Mono.just(buf(f))))`
- `RequestIdWebFilter`：`X-Request-Id` 缺失或空则 `UUID.randomUUID().toString()`，响应头设置后 `chain.filter(exchange)`
- `GatewayErrorHandler`：`@RestControllerAdvice`，各 `@ExceptionHandler` 返回 `ResponseEntity<ObjectNode>`，状态码/`code` 见 Interfaces；`type` 取 `"invalid_request_error"`（400）、`"server_error"`（5xx）
- 若 `@RestControllerAdvice` 捕获不到异步异常，改为实现 `ErrorWebExceptionHandler`（`@Order(-2)`）并在其中做同样映射

- [ ] **Step 5: Run 通过**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，`Tests run: 6`（1 context + 5 e2e）

- [ ] **Step 6: Commit**

```bash
git add -A
git commit -m "feat: openai-compatible chat endpoint wired end to end"
```

---

### Task 11: 流式端到端

**Files:**
- Modify: `modelgate-boot/src/test/java/com/modelgate/boot/StubUpstream.java`（加 SSE 分支与 `STREAM_BODY`）
- Modify: `modelgate-boot/src/test/java/com/modelgate/boot/GatewayEndToEndTest.java`（加流式测试）

**Interfaces:**
- Consumes: Task 7 的 `data: [DONE]\n\n` 帧格式；Task 10 的 `POST /v1/chat/completions`

- [ ] **Step 1: `StubUpstream` 加 `STREAM_BODY` 与分支**

```java
    public static final String STREAM_BODY = """
            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"content":"你"},"finish_reason":null}]}

            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"content":"好"},"finish_reason":null}]}

            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

            data: [DONE]

            """;
```

分支（放在 FAIL 判断之后、非流式返回之前）：
```java
                        if (body.contains("\"stream\":true")) {
                            return res.header("Content-Type", "text/event-stream")
                                    .sendString(Mono.just(STREAM_BODY)).then();
                        }
```

- [ ] **Step 2: 加流式测试**

```java
    @Test
    void streamChatReturnsSseFramesAndDone() throws Exception {
        java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
        java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder(
                        java.net.URI.create("http://127.0.0.1:" + port + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(
                        "{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],\"stream\":true}"))
                .build();
        java.net.http.HttpResponse<String> response =
                http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());
        assertTrue(response.headers().firstValue("Content-Type").orElse("").startsWith("text/event-stream"));
        String body = response.body();
        assertTrue(body.contains("\"object\":\"chat.completion.chunk\""));
        assertTrue(body.contains("\"content\":\"你\""));
        assertTrue(body.contains("\"finish_reason\":\"stop\""));
        assertTrue(body.endsWith("data: [DONE]\n\n"));
    }
```

- [ ] **Step 3: Run 失败**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-boot -am test -Dtest=GatewayEndToEndTest`
Expected: FAIL（流式断言失败）

- [ ] **Step 4: 修到通过（预期改动仅在测试侧 stub；若网关侧有缺陷则修网关代码）**

Run: `.\scripts\mvn.ps1 -q -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，`Tests run: 7`

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "test: streaming chat end-to-end over real sse"
```

---

### Task 12: README 与 W1 收尾

**Files:**
- Create: `README.md`

**Interfaces:**
- 无代码接口

- [ ] **Step 1: 写 `README.md`**（一节就够了）
  - 一句话定位、当前里程碑（W1：OpenAI 兼容直通）
  - 模块表（spi/core/adapters/boot 各自职责）
  - 构建与测试命令（`.\scripts\mvn.ps1 test`；JDK 17 说明）
  - 配置示例：`gateway.bootstrap` 的 yml 片段（services/instances/routes）
  - 运行示例：`curl -N http://127.0.0.1:8080/v1/chat/completions` 流式与非流式各一条
  - 不写任何对 JAiRouter 的引用

- [ ] **Step 2: 全量验证**

Run: `.\scripts\mvn.ps1 -q test`
Expected: BUILD SUCCESS（全模块，所有测试通过）

- [ ] **Step 3: Commit**

```bash
git add -A
git commit -m "docs: readme for milestone 1"
```

---

## Self-Review Notes

- 覆盖：Spec §5.1 的 L1（接入）与 L6（适配）在 W1 落地；L2–L5、L7、L8 分别是 W2/W3 的任务。Spec §5.4 的 SPI 签名逐项落到 Task 2；Spec §5.6 的 payload 形状中 W1 只用 services/instances/routes/tunables，rateLimits 留到 W3。
- 与 spec 的一处小偏差：Spec 写「spi 仅依赖 jackson-annotations」，实际 `ProtocolAdapter` 用到 `Flux`，spi 另需 `reactor-core` 编译依赖。
- 类型一致性：`CanonicalStreamChunk(id, model, role, delta, finishReason, usage)` 在 Task 2/6/7 一致；`InstanceView` 由 `RouteResolver` 从 `InstanceDef` 转出，Task 5 的 `encode` 用 `instance.modelName()` 作上游 model。
- Review Focus 5 条各有测试落点（见上）。
- 比例说明：本文 Tasks 1–10 的 API / 数据结构 / 测试名与断言是首建期契约（名字一旦写进代码就无法由实现者猜出），所以代码块偏多；Task 11–12 起回归到「签名 + 断言」粒度。W2–W5 的计划待 W1 完成后单独写。
