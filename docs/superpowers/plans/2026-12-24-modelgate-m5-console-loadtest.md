# ModelGate M5（W5 · 控制台 + 压测 + 文档定稿）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把 spec 里最后三条收尾 ——（一）Vue 3 控制台 8 页，挂在 `/admin`，每页背后都是真实 admin API；（二）真实压测数字（机器规格 + 复现命令，一个数都不编）；（三）ARCHITECTURE.md 与简历 bullet 定稿。

**Architecture:** 控制台是纯静态 SPA，构建产物拷进 `modelgate-boot/src/main/resources/static/admin/`，由 Spring Boot 的静态资源处理直接从 classpath 提供；admin API 保持 `/admin/api/**` 前缀，`AdminTokenFilter` 收窄为只守 `/admin/api/**`（静态资源不需要 token，token 是 SPA 通过 `X-Admin-Token` 头自己带上的）。控制台用 hash 路由，省掉服务端 fallback。压测是一个单文件 Java 程序（JDK 17 可直接 `java LoadTest.java` 运行），对「网关 → stub 上游」与「直连 stub 上游」两种路径各测一遍，差值就是网关自身开销。

**Tech Stack:** Vue 3 + Vite + TypeScript + Element Plus + ECharts（控制台）；Java 17 `java.net.http.HttpClient`（压测）；现有 admin API。

**Spec:** `docs/superpowers/specs/2026-12-23-modelgate-design.md`（§2 目标 9、10；§5.10 控制台 8 页；§6 压测）

## Global Constraints

- 仓库 `E:\github\我的GitHub项目\modelgate`；分支 `feat/m5-console`
- 所有 mvn 命令走 `.\scripts\mvn.ps1`（JDK 17）
- **压测数字必须真实且可复现**：每个数字写清机器规格、命令、被测路径（gateway 还是 direct）
- 控制台不引入登录页（spec：token 存 sessionStorage，请求头 `X-Admin-Token`）
- `AdminTokenFilter` 只守 `/admin/api/**`；`/admin` 静态资源不需要 token
- 控制台用 hash 路由（`/#/overview`）—— 不要求服务端 fallback
- 每个 Task 结束提交一次

## Review Focus

1. `AdminTokenFilter` 收窄后，**`/v1/**` 与 `/admin` 静态资源仍然不需要 token，`/admin/api/**` 仍然需要** —— Task 3 的测试
2. 控制台页面拿到的**每个数字都来自真实 API**，没有前端写死的假数据 —— Task 5–6 的页面代码审查
3. 压测数字**可复现**：`scripts/loadtest/LoadTest.java` 一条命令能重跑出同量级数字；报告里带机器规格 —— Task 8
4. 控制台产物已进 jar：`modelgate-boot/src/main/resources/static/admin/index.html` 存在且 `/admin/index.html` 返回 200 —— Task 7 的 e2e
5. 文档承诺与代码一致：README / ARCHITECTURE 里说的每个能力都在代码里 —— Task 9
6. **总览页的五个数是 spec §5.10 那一组**（QPS / 错误率 / P95 / 活跃实例 / 熔断打开数），且它们来自 `MeterRegistry`
   而不是 `call_record`（后者不含 429/503）—— Task 1 的 `overviewCarriesTheHeadlineMetricsTheSpecAsksFor`
7. **压测的 stub 是多线程且 SSE 按帧定时**，不是 `fake-upstream.py` —— 否则并发测到的是 stub 的排队，Task 8 的第一步说明

## File Structure（W5 结束时新增）

```
modelgate-core/src/main/java/com/modelgate/
├── observe/admin/
│   ├── AdminStateController.java       GET /admin/api/overview, /services, /routes, /ratelimits, /circuits
│   └── ObservabilityController.java    已有
├── control/admin/
│   ├── ApiKeyRepository.java           api_key 表 CRUD
│   └── ApiKeyAdminController.java      GET/POST/DELETE /admin/api/apikeys
└── access/AdminTokenFilter.java        改：只守 /admin/api/**

modelgate-boot/src/main/resources/static/admin/      Vue 构建产物（index.html + assets/）
console/                                             Vue 3 + Vite + TS 源码
├── package.json, vite.config.ts, tsconfig.json, index.html
└── src/{main.ts, App.vue, api.ts, router.ts, pages/*.vue}

scripts/loadtest/LoadTest.java                       单文件压测程序
docs/loadtest/2026-12-24-loadtest.md                 压测报告（机器规格 + 命令 + 数字）
ARCHITECTURE.md                                      架构说明（能直接贴 GitHub）
```

---

### Task 1: admin 只读状态 API

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/observe/admin/AdminStateController.java`
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/AdminStateApiTest.java`

**Interfaces:**
- Consumes: `SnapshotHolder`、`HealthRegistry`、`CircuitBreakerRegistry`、`CallRecordRepository`、`PricingService`、`ConfigService`、`MeterRegistry`、`ConfigSubscriber`
- Produces（全部 `Mono<Void>` + `ServerHttpResponse` 直写，`Mono.fromCallable(...).subscribeOn(boundedElastic())`）：
  - `GET /admin/api/overview` → `{services, instances, routes, rateLimits, openCircuits, downInstances, calls, totalCost, appliedVersion, latestVersion, requestCount, errorCount, errorRate, qps, p50Ms, p95Ms, p99Ms}`
  - `GET /admin/api/services` → `[{name, adapterType, loadBalancer, enabled, instances:[{name, baseUrl, modelName, weight, enabled, health, circuitState}]}]`
  - `GET /admin/api/routes` → `[{modelAlias, service, priority, enabled}]`
  - `GET /admin/api/ratelimits` → `[{scope, target, algorithm, limit, windowMs, warmupMs}]`
  - `GET /admin/api/circuits` → `[{instance, state, failureRate, windowRequests, windowFailures, openedAtMillis, health}]`

> **QPS / 错误率 / P95 从哪来（审核发现的缺口）**：spec §5.10 把总览页定义为「QPS、错误率、P95、活跃实例、熔断打开数」，
> 而 `call_record` 里**没有** 429/503（那些请求在准入阶段就被拒，从不写历史），所以用数据库聚合会漏掉错误。
> 正确来源是 `MeterRegistry` 里的 `gateway.request.duration` timer：
> - `requestCount` = 该 timer 的 `count()`
> - `errorCount` = 所有 `outcome != success` 的 timer 的 count 之和
> - `errorRate` = errorCount / requestCount
> - `qps` = requestCount / **进程运行秒数**（`ManagementFactory.getRuntimeMXBean().getUptime()/1000`）—— 这是「平均 QPS」，
>   报告与页面都这么标注，不假装是瞬时 QPS
> - `p50Ms` / `p95Ms` / `p99Ms` = `timer.takeSnapshot().percentileValues()` 里对应分位的值（`MetricsRecorder` 已
>   `publishPercentiles(0.5, 0.95, 0.99)`）
> 注意 `MeterRegistry.find(...).timers()` 返回**每个标签组合**一个 timer（每个 instance × adapter × stream × outcome），
> 汇总时要把它们全部加总，而不是只取第一个。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AdminStateApiTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:adminstate;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "i-1");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:1");
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "m");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
        registry.add("gateway.bootstrap.rate-limits[0].scope", () -> "instance");
        registry.add("gateway.bootstrap.rate-limits[0].target", () -> "i-1");
        registry.add("gateway.bootstrap.rate-limits[0].limit", () -> "5");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void overviewReflectsTheConfiguredTopology() {
        client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.services").isEqualTo(1)
                .jsonPath("$.instances").isEqualTo(1)
                .jsonPath("$.routes").isEqualTo(1)
                .jsonPath("$.rateLimits").isEqualTo(1);
    }

    @Test
    void overviewCarriesTheHeadlineMetricsTheSpecAsksFor() {
        client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.requestCount").isNumber()
                .jsonPath("$.errorCount").isNumber()
                .jsonPath("$.errorRate").isNumber()
                .jsonPath("$.qps").isNumber()
                .jsonPath("$.p50Ms").isNumber()
                .jsonPath("$.p95Ms").isNumber()
                .jsonPath("$.p99Ms").isNumber();
    }

    @Test
    void servicesListTheirInstancesWithHealthAndCircuitState() {
        client().get().uri("/admin/api/services")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].name").isEqualTo("svc")
                .jsonPath("$[0].instances[0].name").isEqualTo("i-1")
                .jsonPath("$[0].instances[0].health").isEqualTo("UNKNOWN")
                .jsonPath("$[0].instances[0].circuitState").isEqualTo("CLOSED");
    }

    @Test
    void routesAndRateLimitsAreListed() {
        client().get().uri("/admin/api/routes")
                .exchange().expectStatus().isOk()
                .expectBody().jsonPath("$[0].modelAlias").isEqualTo("alias");

        client().get().uri("/admin/api/ratelimits")
                .exchange().expectStatus().isOk()
                .expectBody().jsonPath("$[0].limit").isEqualTo(5);
    }

    @Test
    void circuitsListEveryInstance() {
        client().get().uri("/admin/api/circuits")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].instance").isEqualTo("i-1")
                .jsonPath("$[0].state").isEqualTo("CLOSED");
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: 404

- [ ] **Step 3: 实现 `AdminStateController`**

要点：全部数据来自 `SnapshotHolder.current()` + 两个 registry 的只读视图（`snapshots()` / `of()`），**不查数据库**（无需 boundedElastic，但沿用 `Mono.fromCallable` 的写法保持一致）。`overview` 的 `calls` 和 `totalCost` 来自 `CallRecordRepository`（查库 → 需要 `subscribeOn(boundedElastic)`）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(admin): read-only state API for the console"
```

---

### Task 2: API Key 的表内 CRUD 与接口

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/control/admin/ApiKeyRepository.java`
- Create: `modelgate-core/src/main/java/com/modelgate/control/admin/ApiKeyAdminController.java`
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/ApiKeyApiTest.java`

**Interfaces:**
- Produces:
  - `record ApiKeyRow(long id, String keyHash, String name, boolean enabled)`
  - `@Component final class ApiKeyRepository`：`list()`、`create(String keyHash, String name)`、`delete(long id)`、`setEnabled(long id, boolean enabled)`
  - `@RestController ApiKeyAdminController`（`/admin/api`）：
    - `GET /apikeys` → `[{id, keyHash, name, enabled}]`
    - `POST /apikeys` body `{name, key}` → `{id, keyHash, name, enabled}`（`keyHash` 用 `ApiKeyIdentity.of(key)`）
    - `DELETE /apikeys/{id}` → 204
- **注意**：`api_key` 表存在但此前**没有任何代码用它**（W3 只建了表）。本 Task 让它真正可 CRUD —— 控制台的「API Keys」页由此有真实数据。鉴权层仍未做（spec 非目标），所以这张表目前只用于展示与预登记。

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
class ApiKeyApiTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:apikeyapi;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void aKeyCanBeCreatedListedAndDeleted() {
        WebTestClient client = client();
        String body = client.post().uri("/admin/api/apikeys")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"ci\",\"key\":\"sk-test-123\"}")
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.name").isEqualTo("ci")
                .jsonPath("$.keyHash").isNotEmpty()
                .returnResult().getResponseBody();

        client.get().uri("/admin/api/apikeys")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[?(@.name == 'ci')]").exists();
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: 404

- [ ] **Step 3: 实现**

`ApiKeyRepository` 用 `JdbcClient`。`create` 插入 `key_hash = ApiKeyIdentity.of(key)`、`name`、`enabled=true`，返回生成的 id（`SELECT id FROM api_key WHERE key_hash=?`）。`delete` 返回受影响行数。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 1 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(admin): api key CRUD over the api_key table"
```

---

### Task 3: `AdminTokenFilter` 收窄 + `/admin` 静态资源

**Files:**
- Modify: `modelgate-core/src/main/java/com/modelgate/access/AdminTokenFilter.java`
- Create: `modelgate-core/src/main/java/com/modelgate/access/ConsoleRedirect.java`
- Modify: `modelgate-core/src/main/java/com/modelgate/access/GatewayErrorHandler.java`（若需）
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/ConsoleServingTest.java`

**Interfaces:**
- `AdminTokenFilter` 只守 `/admin/api/**`（`path.startsWith("/admin/api")`）；`/admin` 下的静态资源放行
- `ConsoleRedirect`：`GET /admin` → 302 `/admin/index.html`；`GET /admin/` → 302 `/admin/index.html`
- 静态资源：`modelgate-boot/src/main/resources/static/admin/index.html`（占位，Task 7 被 Vue 构建产物覆盖）

- [ ] **Step 1: 写测试**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConsoleServingTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:console;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "secret-token");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void adminIndexIsServedWithoutAToken() {
        client().get().uri("/admin/index.html")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void adminRootRedirectsToTheIndex() {
        client().get().uri("/admin")
                .exchange()
                .expectStatus().is3xxRedirection();
    }

    @Test
    void adminApiStillRequiresTheToken() {
        client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void theDataPlaneIsNeverGuarded() {
        client().get().uri("/v1/models")
                .exchange()
                .expectStatus().isOk();
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: `/admin/index.html` 404 或 `/admin/api/overview` 401 但 `adminIndex` 也 401

- [ ] **Step 3: 实现**

- `AdminTokenFilter`：`if (!path.startsWith("/admin/api") || configuredToken.isBlank()) return chain.filter(exchange);`
- `ConsoleRedirect`：一个 `WebFilter` 或 `@Controller`：`GET /admin` 与 `/admin/` → `response.setStatusCode(HttpStatus.FOUND); response.getHeaders().setLocation(URI.create("/admin/index.html")); return Mono.empty();`
- `modelgate-boot/src/main/resources/static/admin/index.html` 写一个占位（Task 7 用真构建产物覆盖）

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(console): serve the admin SPA and narrow the token filter to /admin/api"
```

---

### Task 4: Vue 3 控制台脚手架

**Files:**
- Create: `console/package.json`, `console/vite.config.ts`, `console/tsconfig.json`, `console/index.html`
- Create: `console/src/{main.ts, App.vue, api.ts, router.ts}`
- Create: `console/src/pages/` （8 个页面文件，Task 5–6 填内容）

**Interfaces:**
- `vite.config.ts`：`base: '/admin/'`，`build.outDir: '../modelgate-boot/src/main/resources/static/admin'`，`emptyOutDir: true`
- `api.ts`：`get(path)` / `post(path, body)` / `put(path, body)` / `del(path)` —— 全部带 `X-Admin-Token`（从 `sessionStorage.getItem('mg-admin-token')` 读）
- 路由：hash 模式，8 个路由：`/overview`、`/services`、`/routes`、`/ratelimits`、`/circuits`、`/apikeys`、`/calls`、`/usage`

- [ ] **Step 1: 写 `package.json` / `vite.config.ts` / `index.html` / `main.ts` / `App.vue` / `api.ts` / `router.ts`**

依赖：`vue`、`vue-router`、`element-plus`、`echarts`；dev：`vite`、`@vitejs/plugin-vue`、`typescript`、`vue-tsc`。

`App.vue`：`el-container` + 左侧 `el-menu`（8 项，图标用 element-plus 内置）+ 右上角一个 token 输入框（输入存 sessionStorage，刷新页面保持）。

- [ ] **Step 2: `npm install` 并 `npm run build`，确认产物落到 `modelgate-boot/src/main/resources/static/admin/`**

Run: `cd console; npm install; npm run build`
Expected: `modelgate-boot/src/main/resources/static/admin/index.html` 出现

- [ ] **Step 3: 提交**

```bash
git add -A
git commit -m "feat(console): vue 3 + vite scaffold with element-plus and hash routing"
```

---

### Task 5: 控制台页 1–4（总览 / 服务与实例 / 路由规则 / 限流规则）

**Files:**
- Create: `console/src/pages/Overview.vue`, `Services.vue`, `Routes.vue`, `RateLimits.vue`

**Interfaces:**
- Consumes: `/admin/api/overview`、`/admin/api/services`、`/admin/api/routes`、`/admin/api/ratelimits`

- [ ] **Step 1: `Overview.vue`** —— 第一行是 spec §5.10 要求的五个数（QPS、错误率、P95、活跃实例、熔断打开数），
  第二行是拓扑统计（services / routes / rateLimits / calls / totalCost）；下方一张 ECharts 饼图（实例健康分布）
  与一张条形图（各服务实例数）。QPS 与 P95 旁边用小字标注「进程平均」与「P95 延迟」，不假装是瞬时值。

- [ ] **Step 2: `Services.vue`** —— `el-table` 展示服务，展开行显示实例（baseUrl / modelName / weight / health / circuitState），health 用 `el-tag`（UP 绿 / DOWN 红 / UNKNOWN 灰）
- [ ] **Step 3: `Routes.vue`** —— `el-table` 展示 modelAlias / service / priority / enabled
- [ ] **Step 4: `RateLimits.vue`** —— `el-table` 展示 scope / target / algorithm / limit / windowMs / warmupMs
- [ ] **Step 5: `npm run build` 并提交**

```bash
git add -A
git commit -m "feat(console): overview, services, routes and rate-limit pages"
```

---

### Task 6: 控制台页 5–8（熔断与健康 / API Keys / 调用历史 / 用量与计费 + 配置版本）

**Files:**
- Create: `console/src/pages/Circuits.vue`, `ApiKeys.vue`, `Calls.vue`, `Usage.vue`

**Interfaces:**
- Consumes: `/admin/api/circuits`、`/admin/api/apikeys`、`/admin/api/calls`、`/admin/api/pricing`、`/admin/api/versions`、`/admin/api/applied-version`、`/admin/api/versions/{v}/rollback`

- [ ] **Step 1: `Circuits.vue`** —— `el-table`：instance / state（tag：CLOSED 绿 / OPEN 红 / HALF_OPEN 橙）/ failureRate / windowRequests / windowFailures / health
- [ ] **Step 2: `ApiKeys.vue`** —— `el-table` + 新增表单（name + key）→ `POST /admin/api/apikeys`；删除按钮 → `DELETE`
- [ ] **Step 3: `Calls.vue`** —— 分页 `el-table`（`GET /admin/api/calls?offset=&limit=`）：requestId / model / instanceName / adapterType / stream / status / promptTokens / completionTokens / cost / currency / durationMs / errorCode / createdAt；分页器用 `el-pagination`
- [ ] **Step 4: `Usage.vue`** —— 价格表（GET + PUT `el-form` 行内编辑）；配置版本列表（`GET /admin/api/versions`）+ 「回滚到该版本」按钮（`POST /admin/api/versions/{v}/rollback`）；显示 `applied-version`
- [ ] **Step 5: `npm run build` 并提交**

```bash
git add -A
git commit -m "feat(console): circuits, api keys, call history and usage pages"
```

---

### Task 7: 控制台端到端（boot 里能打开）

**Files:**
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/ConsoleEndToEndTest.java`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConsoleEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:consolee2e;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void theBuiltConsoleIsServed() {
        client().get().uri("/admin/index.html")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(body -> org.junit.jupiter.api.Assertions.assertTrue(
                        body.contains("<div id=\"app\">") || body.contains("<script"),
                        "the served page looks like the console bundle"));
    }

    @Test
    void theConsoleAssetsAreUnderAdmin() {
        client().get().uri("/admin/assets/")
                .exchange()
                .expectStatus().value(status -> org.junit.jupiter.api.Assertions.assertTrue(
                        status < 500, "assets should be served or 404, not a server error"));
    }
}
```

- [ ] **Step 2: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 2 条通过

- [ ] **Step 3: Commit**

```bash
git add -A
git commit -m "test: built console is served from the jar"
```

---

### Task 8: 压测（真实数字）

**Files:**
- Create: `scripts/loadtest/LoadTest.java`
- Create: `scripts/loadtest/StubUpstream.java`
- Create: `docs/loadtest/2026-12-24-loadtest.md`

**Interfaces:**
- `LoadTest.java` 单文件程序（JDK 17 `java scripts/loadtest/LoadTest.java` 直接运行）：参数
  `--url`、`--requests`、`--concurrency`、`--body`、`--sse`、`--duration`；输出
  total / ok / errors / rps / p50 / p95 / p99 / ttftP95
- `StubUpstream.java` 单文件程序：**多线程**上游（`com.sun.net.httpserver.HttpServer` 自带线程池），支持
  `/v1/chat/completions` 的非流式与 SSE，SSE 模式下**按 `--frame-delay-ms` 定时发帧并保持连接**（默认 20ms × 20 帧）

> **为什么不能用 `scripts/fake-upstream.py` 压测（审核发现的坑）**：它是单线程 `HTTPServer` + HTTP/1.1 keep-alive，
> 同一时刻只能服务一个连接；并发一上来，测到的是 stub 的排队时间，不是网关的。SSE 分支更是一次性把所有帧写完
> 立刻关闭，TTFT 恒等于「读完整个响应」的时间。用它压测，`网关开销 = 网关 P99 − 直连 P99` 会被 stub 噪声淹没，
> 违反 spec 的反目标「任何压测数字是编的或不可复现」。所以压测**自带一个多线程 stub**，`fake-upstream.py` 继续
> 只服务 smoke 演练。

- [ ] **Step 1: 写 `StubUpstream.java`**

`HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0)` + `setExecutor(Executors.newFixedThreadPool(200))`。
`/v1/chat/completions`：
- body 含 `"stream":true` → `Content-Type: text/event-stream`，用 `HttpExchange.getResponseBody()` 按
  `frameDelayMs` 逐帧写出并 `flush()`，最后写 `data: [DONE]`；每次写出后 `Thread.sleep(frameDelayMs)`
- 否则 → 固定 JSON（与 `StubUpstream.NON_STREAM_BODY` 同形），`Content-Length` 显式写出

- [ ] **Step 2: 写 `LoadTest.java`**

`java.net.http.HttpClient`（`HttpClient.newBuilder().executor(...)`，连接池复用）+ 固定线程池并发。
- 非流式：`send()` 到响应体读完，记 `System.nanoTime()` 差值
- `--sse`：订阅 `BodySubscribers.ofLines()`，**读到第一帧即记 TTFT**，读完整个响应记总时长
- 排序求 p50/p95/p99；输出一行 JSON 便于贴进报告

- [ ] **Step 3: 起网关 + 多线程 stub，跑五组**

| 组 | 命令 | 测什么 |
|---|---|---|
| 1 | 直连 stub 非流式，并发 50，1000 请求 | 基线延迟（上游本身） |
| 2 | 网关非流式，同上 | 网关开销 = 组2 P99 − 组1 P99 |
| 3 | 直连 stub SSE，并发 50 | 基线 TTFT |
| 4 | 网关 SSE，并发 50 | 网关 TTFT 开销 |
| 5 | 网关 SSE，并发 **从 50 阶梯升到 400**（每级 20s，记录成功率） | **可持续并发流数**（成功率 ≥ 99% 的最高一级） |

每组之间重启网关（保证熔断/限流/内存都是干净的初始状态），并在报告里写明这一点。

**内存数字**：每组前后各取一次网关进程的 `WorkingSet64`（`Get-Process java | Select WorkingSet64`），
报告里给「起始 / 峰值 / 结束」。峰值在组 5 期间每 2 秒采一次取最大。

**机器规格**（写进报告）：
```powershell
Get-CimInstance Win32_Processor | Select-Object Name, NumberOfCores, NumberOfLogicalProcessors
[math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB, 1)
(Get-CimInstance Win32_OperatingSystem).Caption
java -version
```

- [ ] **Step 4: 写 `docs/loadtest/2026-12-24-loadtest.md`**

必须包含：机器规格、被测路径（明确 stub 是多线程的、frame delay 20ms）、五组表格、
**网关自身开销**（P99 差值与 TTFT 差值）、**可持续并发流数**、**内存起始/峰值/结束**、
每条命令的完整复现方式、以及一句诚实的边界说明（单机 loopback、stub 不是真模型、数字仅用于对比网关开销）。

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "test(load): concurrent stub, five-run load report with memory and sse concurrency"
```

---

### Task 9: ARCHITECTURE.md + README 定稿 + 简历 bullet

**Files:**
- Create: `ARCHITECTURE.md`
- Modify: `README.md`
- Modify: `docs/superpowers/specs/2026-12-23-modelgate-design.md`（标 W5 完成）

- [ ] **Step 1: `ARCHITECTURE.md`** —— 一页看懂：模块图、请求路径（含 L1–L8）、控制面、数据面、可观测、四个协议适配、关键取舍（失败率熔断 / Redis 服务端时间 / 子桶内存 / 无回滚 / 广播+对账 / 内存价格表）
- [ ] **Step 2: README** —— 补「控制台」一节（地址 `/admin`、token 从 sessionStorage、8 页；构建命令），把 W5 状态写清
- [ ] **Step 3: 简历 bullet 落稿**（写进 `docs/resume-bullet.md`，不放进仓库根）
- [ ] **Step 4: 全量验证 + 提交**

```bash
git add -A
git commit -m "docs: architecture, console docs and the résumé bullet"
```

---

## Self-Review Notes

- 覆盖：spec §2 目标 9（Vue 控制台 8 页）与 §6 压测（真实数字 + 机器规格 + 复现命令）落地；§2 目标 10 的规模数字按实际记录。
- 与 spec 的偏差（如实写进 ARCHITECTURE）：预热装饰器未实现、`gateway_circuit_state` / `gateway_fallback` 两个指标未实现 —— 这两处在 W3/W4 的 README 已写明，W5 文档不再重复承诺。
- 控制台不引登录页（spec 明确）；token 存 sessionStorage。

- **审核发现的 3 个缺口与处置**（都是计划原有缺陷）：
  1. **压测用的 stub 会毁掉数字。** `scripts/fake-upstream.py` 是单线程 `HTTPServer` + HTTP/1.1 keep-alive，
     一次只服务一个连接；SSE 分支把所有帧写完立刻关闭。用它压测，`网关开销 = 网关 P99 − 直连 P99` 会被 stub
     的排队噪声吞掉，TTFT 恒等于「读完整响应」。这直接撞上 spec 的反目标「任何压测数字是编的或不可复现」。
     **处置**：压测自带 `scripts/loadtest/StubUpstream.java` —— `com.sun.net.httpserver`（自带线程池，200 线程）、
     SSE 按 `--frame-delay-ms` 逐帧 flush 并保持连接。`fake-upstream.py` 继续只服务 smoke 演练。
  2. **总览页缺 spec §5.10 定义的三个数。** 计划的 overview payload 里没有 QPS / 错误率 / P95。
     **处置**：payload 加 `requestCount` / `errorCount` / `errorRate` / `qps` / `p50Ms` / `p95Ms` / `p99Ms`，
     数据来自 `MeterRegistry` 的 `gateway.request.duration`（**不是** `call_record` —— 429/503 从不写历史，
     用数据库聚合会漏掉错误）。`qps` 明确标注是「进程运行期平均」，不是瞬时值；P95 取 timer 的
     `takeSnapshot().percentileValues()`（`MetricsRecorder` 已 `publishPercentiles(0.5, 0.95, 0.99)`）。
     Overview 页第一行就是这五个数。
  3. **压测缺 spec §6 要求的两个数字。** 原计划只有 P99 差值与 RPS，没有「SSE 可持续并发流数」，也没有内存。
     **处置**：压测从三组扩到五组，其中第五组是 **SSE 并发阶梯**（50 → 400，每级 20s，取成功率 ≥ 99% 的最高一级）；
     内存取网关进程 `WorkingSet64` 的起始/峰值/结束（峰值在阶梯测试期间每 2s 采样）。
     报告里加一段边界说明：单机 loopback、stub 不是真模型、数字只用于对比网关开销。
