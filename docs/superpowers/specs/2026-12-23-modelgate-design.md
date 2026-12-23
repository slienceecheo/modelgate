# ModelGate · 大模型统一接入网关 —— 设计文档

- 日期：2026-12-23
- 状态：W1–W5 全部完成（M1 骨架 → M5 控制台与压测数字）
- 定位：春招 Java 后端岗个人项目（与「星矩学院」互补：广度 → 深度）
- 参考实现：JAiRouter（Apache-2.0，本地只读副本 `%TEMP%\jairouter_ref`）——**只参考设计与取舍，不复制代码**

---

## 1. 意图（为什么做它）

简历已有两条个人项目：星矩学院（16 模块微服务，偏业务广度）、AgentVerse（RAG 智能体，偏 AI 应用）。
Java 后端面试的深水区——WebFlux 并发模型、Redis Lua 原子操作、状态机、SSE 背压与取消——**没有一个项目能承接**。ModelGate 就是承接这些追问的项目。

与星矩学院的分工（两条不能撞车）：

| | 星矩学院 | ModelGate |
|---|---|---|
| 关键词 | 业务拆分、分布式事务、缓存一致性 | 并发模型、限流、熔断、背压 |
| 性质 | 广度 | 深度 |

参考而不 fork 的原因（实测证据）：

- JAiRouter 954 个主代码文件中 **481 个**带上游 issue 编号注释（`#1850`、`#2029`…），注释解释的是"别人为什么这么改"，讲不了；
- GitHub 代码搜索可按片段定位上游；954 个文件的包名替换（3,401 处）拦不住源码比对；
- 面试追问三轮即露馅，这条简历会变成负资产。

---

## 2. 目标 / 非目标 / 反目标

### 目标

1. **OpenAI 兼容入口**：`POST /v1/chat/completions`（流式 + 非流式）、`GET /v1/models`。其他端点（embeddings / rerank / image / tts / stt）**不做**。
2. **四类上游协议**：OpenAI、Anthropic、Gemini、Ollama —— 统一为内部规范模型，经 `ProtocolAdapter` SPI 接入。
3. **限流**：本地滑动窗口、Redis ZSet 滑动窗口（Lua）、Redis 子桶窗口（Lua）、令牌桶、漏桶，外加预热装饰器。维度：apiKey / 实例。
4. **熔断**：时间窗失败率（含最小请求量）、半开单探针、实例健康探活。
5. **负载均衡**：平滑加权轮询、最小在途、Rendezvous 亲和。
6. **SSE 流式**：首字超时与空闲超时分离、背压、客户端断连取消上游、**首字下发后不重放**。
7. **控制面**：配置版本化（回滚=追加新版本）、Redis pub/sub 广播 + 周期对账、数据面无锁快照。
8. **可观测**：Micrometer 指标、调用历史异步批写、token 计费。
9. **控制台**：Vue 3 SPA（8 页），挂在 `/admin`。
10. **规模**：主代码 ≈ 8,500 行、测试 ≈ 6,000 行、Vue ≈ 3,500 行（另计）。

### 非目标

- 不做 PII 脱敏 / RBAC 细粒度权限 / 审计日志 / JWT 管理台。
- 不做 8 种以上协议；不做 embeddings。
- 不做 Kubernetes operator、不做 OpenTelemetry 分布式追踪。
- 不做多租户账单体系（计费只做到"按 token 记一笔费用"）。
- 不用 Spring Boot 4.x（4.1 起 `spring-data-redis` 变 optional，本机遇过的坑；锁 3.5.16）。

### 反目标（做了就算失败）

- 与 JAiRouter 出现逐字节相同或近似相同的源码文件。
- 留下 JAiRouter 的作者头 / issue 编号 / 原注释。
- 任何压测数字是编的或不可复现。
- 面试官追问三层就卡壳（如"Lua 为什么不能直接用客户端时间"）。

---

## 3. 约束

| 项 | 值 |
|---|---|
| JDK | 17（`C:\Users\xly18\.jdks\ms-17.0.19`）。本机默认 `JAVA_HOME` 指向用友 JDK 8，**每次构建前需覆盖** |
| 构建 | Maven 3.9.12；Maven Central 可达 |
| Spring Boot | 3.5.16（本地 .m2 已有 3.4.5 可做离线兜底） |
| 响应式栈 | `spring-boot-starter-webflux` / Reactor / WebClient / `spring-boot-starter-data-redis-reactive` |
| 存储 | H2（dev/test）+ PostgreSQL（prod profile），Flyway 迁移 |
| Redis | 限流 + 控制面广播必需。本机无 Redis，Docker Desktop 已装未启动。测试两条路：Store 抽象的内存实现（默认跑）/ Testcontainers（Docker 可用时跑，`@Tag("redis")`） |
| 工期 | 5 周（2026-12-23 → 2027-01-27），之后 3 周做文档、压测与面试准备 |
| 磁盘 | 仓库计划放 `E:\github\我的GitHub项目\modelgate`（E: 127GB free；C: 仅 10.6GB） |

---

## 4. 方案与取舍（已选 T2）

| 方案 | 规模 | 工期 | 结论 |
|---|---:|---|---|
| T1 八层最小版 | 3.6k 行 | 2.5 周 | 只做 OpenAI 协议；没有控制台与持久化，「宏大」撑不起来 |
| **T2（已选）** | **8.5k + 6k 测试** | **5 周** | 深度（6 个核心层）× 广度（4 协议、控制台、观测）；春招收尾前完工 |
| T3 全功能复刻 | 16k+ | 9 周 | 吃光面试准备时间；超过"个人项目可信上限" |
| fork JAiRouter 改 | — | 半天 | 否决，见 §1 |

**本次调用的结构性决定（我的判断，非 WREN 指定）：**

- 多模块 Maven（4 个模块 + console 目录）：让"SPI × 四个实现"这件事在构建期可见——core 编译期不依赖任何具体协议实现；
- 持久化用 Spring JDBC + `JdbcClient` + Flyway，不用 JPA（避免 200 个实体/DTO 的模板代码膨胀）；
- 规范模型用 Java `record`，不引 Lombok；
- 控制台用 Vue 3 + Vite + TypeScript + Element Plus + ECharts。

---

## 5. 架构

### 5.1 总览（数据面 8 层）

```
client ──▶ POST /v1/chat/completions
        │
   L1 接入     RequestIdWebFilter → ApiKeyAuthWebFilter → OpenAiChatController
        │
   L2 路由     RuleEngine.resolve(model) ──▶ RoutingPlan { service, List<InstanceView> }
        │
   L3 限流     RateLimitChain（apiKey 维度 → 服务/实例维度）
        │
   L4 熔断     CircuitBreaker.tryAcquire() ；实例健康状态过滤
        │
   L5 均衡     LoadBalancer.pick(candidates, affinityKey)
        │
   L6 适配     adapter.encode(canonical) ──▶ WebClient ──▶ adapter.decodeStream()
        │                                                 │
        │                                          SseBridge → OpenAI 兼容 SSE
        ▼
   后置：onOutcome → 熔断/指标/调用历史（异步批写）/ token 计费

   控制面（L7）随时改配置：写 DB 新版本 → Redis pub/sub → 各副本换不可变快照
   可观测（L8）：Micrometer 指标 + 调用历史 + Pricing
```

### 5.2 模块与依赖（多模块 Maven）

```
modelgate/
├── pom.xml                  parent（packaging=pom，dependencyManagement）
├── modelgate-spi/           契约：ProtocolAdapter SPI、规范模型、TokenUsage、错误模型
│                            仅依赖 jackson-annotations
├── modelgate-core/          L1–L8 全部实现（依赖 spi）
├── modelgate-adapters/      4 个协议实现（依赖 spi；AutoConfiguration 注册）
├── modelgate-boot/          ModelGateApplication、application*.yml、Flyway 脚本、集成测试
│                            依赖 core + adapters
└── console/                 Vue 3 + Vite + TS 控制台（构建产物拷入 boot 的 static/admin）
```

依赖方向（**编译期不可逆**）：

```
boot → core → spi
boot → adapters → spi
```

- core 只认 `ProtocolAdapter` 接口；运行时通过 Spring 注入 `List<ProtocolAdapter>`；
- 新增一个上游协议 = 新增一个适配器实现 + 模块加入 classpath，**核心零改动**。

### 5.3 包结构（`com.modelgate`，core）

```
com.modelgate
├── access/        L1 接入：OpenAiChatController, OpenAiModelController,
│                  ApiKeyAuthWebFilter, RequestIdWebFilter, GatewayErrorHandler
├── route/         L2 路由：RouteRule, RuleEngine, RoutingPlan
├── ratelimit/     L3 限流：RateLimiter, RateLimitRule, RateLimitContext, RateLimitDecision, RateLimitChain
│   ├── local/     LocalSlidingWindowLimiter, TokenBucketLimiter, LeakyBucketLimiter, WarmUpLimiter
│   └── redis/     RedisZsetSlidingWindowLimiter, RedisSubBucketSlidingWindowLimiter, LuaScripts
├── circuit/       L4 熔断：CircuitBreaker, CircuitBreakerRegistry, FailureWindow,
│   │              CircuitSnapshot, CircuitState
│   └── health/    HealthRegistry, HttpHealthProbe, InstanceHealthState
├── balance/       L5 均衡：LoadBalancer, SmoothWeightedRoundRobin, LeastInFlight, RendezvousAffinity
├── pipeline/      L6 编排：FallbackExecutor, StreamPipeline, SseBridge, FirstTokenGate
├── control/       L7 控制面：ConfigSnapshot, ConfigService, ConfigVersionRepository,
│   │              ConfigBroadcaster, ConfigSubscriber, ConfigReconciler
│   └── admin/     ConfigAdminController, CircuitAdminController, ApiKeyAdminController,
│                  CallHistoryController, PricingAdminController
├── observe/       L8 观测：GatewayMetrics, CallRecord, CallRecorder, PricingService, TokenEstimator
└── support/       公共：JsonMapper, Clock 等
```

### 5.4 关键契约

```java
// modelgate-spi —— 协议适配 SPI
public interface ProtocolAdapter {
    String type();                                                     // openai | anthropic | gemini | ollama
    UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance);
    CanonicalChatResponse decode(UpstreamResponse response);
    Flux<CanonicalStreamChunk> decodeStream(Flux<String> upstreamLines); // 上游流 → 规范事件
}
```

```java
// L3 限流
public interface RateLimiter {
    RateLimitDecision tryAcquire(RateLimitContext ctx, RateLimitRule rule);
}
public record RateLimitDecision(boolean allowed, long remaining, Duration retryAfter) {}

// L4 熔断（只有 tryAcquire 与 onSuccess/onFailure 会改状态；snapshot 只读）
public interface CircuitBreaker {
    boolean tryAcquire();
    void onSuccess(long latencyNanos);
    void onFailure(Throwable cause);
    CircuitSnapshot snapshot();
}

// L5 均衡
public interface LoadBalancer {
    InstanceView pick(List<InstanceView> candidates, String affinityKey);
}
```

约定：

- 数据面**全程非阻塞**：限流 Redis 调用是 `Mono<Long>`，`RateLimitChain` 返回 `Mono<Decision>`；不能出现 `.block()`；
- 错误响应采用 OpenAI 兼容 shape：`{"error":{"message","type","code"}}`；429 带 `Retry-After` 与 `x-ratelimit-*` 头；
- 熔断状态查询与状态迁移分离：`snapshot()` 只读、不占探针。

**OpenAI 请求面（本次做的范围，我的判断）**：`model`、`messages`（`role` + 字符串 `content`）、
`stream`、`stream_options.include_usage`、`temperature`、`top_p`、`max_tokens`、`stop`。
**不做**：`tools`/function calling、多模态 content 数组、`response_format`、`n`、`seed`。
（tool calling 在 Anthropic/Gemini 上的映射会四倍放大工作量，且追问点偏协议细节而非后端深度。）

**管理端鉴权（我的判断）**：admin API（`/admin/api/**`）与数据面共用 `ApiKeyAuthWebFilter` 之外的
独立 `AdminTokenFilter`：请求头 `X-Admin-Token` 与 `application.yml` 里的 `gateway.admin.token`
（环境变量注入）比对，不匹配 401。不建用户表、不做登录页；控制台把 token 存在 sessionStorage。
网关默认监听 `127.0.0.1`。

**Redis 可选（我的判断）**：
- `dev` profile 无 Redis 也能跑：`RateLimiterFactory` 在 Redis 不可用时把两个 Redis 算法**替换**为
  本地的 `LocalSlidingWindowLimiter` 并打一条 WARN（功能等价，只是不跨副本）；
- 控制面广播不可用时，5s 周期对账是唯一同步路径（本来就靠它兜底）；
- 运行期 Redis 抖动：限流 fail-open，广播失败由对账兜住；
- 测试默认走内存 Store，`@Tag("redis")` 才用 Testcontainers。

**限流规则组合**：同一 target 允许配多条规则；`RateLimitChain` 顺序执行（先 `api_key` 维度、再实例维度），
任一拒绝即拒；**不做事后回滚**——前面已扣的计数器不退回（文档写明此取舍），并在 `x-ratelimit-*` 回传最紧的那条。

### 5.5 与 JAiRouter 的三处有意差异（也是面试卖点）

1. **时钟漂移。** 它的 `RedisSlidingWindowRateLimiter` 把应用侧 `System.currentTimeMillis()` 作为 ARGV 传进 Lua。
   多副本时钟差 δ ⇒ 窗口边界不一致：快时钟写入的 ZSet member 在慢时钟看来在"未来"，
   `ZREMRANGEBYSCORE 0 now-window` 清不掉，窗口被拉长为 window+δ。
   **我们的做法**：Lua 内 `redis.call('TIME')`（Redis ≥5 默认效果复制，TIME 合法），Redis 服务端时间是唯一时钟。

2. **ZSet 内存 O(limit)。** 每放行一个请求一个 member；limit=1000/s ⇒ 每 key 1000 member。
   **我们的做法**：`RedisSubBucketSlidingWindowLimiter` —— 10 个 100ms 子桶，窗口值 = 最近 9 个桶 + 最老桶按比例折算；
   内存 O(1)（常数 10 个计数器），误差有上界（≤ limit/N）。ZSet 精算版保留作对照与基准。

3. **熔断判据是连续失败，不是失败率。** 它的 `DefaultCircuitBreaker` / `LockFreeCircuitBreaker` 在 CLOSED 态
   每次成功后把 `failureCount` 归零 —— 10,000 次成功之后连续 5 次失败就熔断（失败率 0.05%）。
   **我们的做法**：时间窗环形桶（10×1s）+ 最小请求量 + 失败率阈值：窗口内 ≥ 20 请求且失败率 ≥ 50% 才跳闸；
   半开只放行单个探针（同它一样，探针带超时释放）。

### 5.6 数据模型（Flyway `V1__init.sql`）

`config_version.payload`（JSON）是网关拓扑（服务 / 实例 / 路由 / 限流规则 / 运行参数）的**唯一事实来源**；
运行时从最新版本 payload 构建不可变快照，启动与对账都只读这张表。原 §5.6 里的
`gateway_service` / `gateway_instance` / `route_rule` / `rate_limit_rule` 四张归一棵表**不建**（避免双写不一致）。

| 表 | 关键列 | 是否版本化 |
|---|---|---|
| `config_version` | version, payload(json), description, created_by, created_at | 是（append-only） |
| `api_key` | id, key_hash(sha256), name, enabled | **否**（直管表，回滚不触碰） |
| `call_record` | id, request_id, api_key_id, model, instance_id, stream, status, prompt_tokens, completion_tokens, ttft_ms, duration_ms, error_code, created_at | 否 |
| `model_price` | model, input_per_mtok, output_per_mtok, currency | 否 |

`payload` 结构（顶层键，均带默认值；未给则取 `application.yml` 的 bootstrap 默认值）：

```json
{
  "services": [{ "name", "adapterType", "enabled" }],
  "instances": [{ "name", "service", "baseUrl", "modelName", "weight", "enabled",
                  "healthPath", "headers", "circuit": { "override"... } }],
  "routes": [{ "modelAlias", "service", "priority", "enabled" }],
  "rateLimits": [{ "scope": "api_key|instance", "target", "algorithm", "limit", "windowMs", "warmupMs" }],
  "tunables": { "firstTokenTimeoutMs", "idleTimeoutMs",
                "circuitWindowMs", "circuitMinRequests", "circuitFailureRate",
                "circuitOpenMs", "circuitProbeTimeoutMs",
                "healthIntervalMs", "healthFailureThreshold", "retryMaxAttempts" }
}
```

写路径：admin 在事务内读当前快照 JSON → 改 → `INSERT config_version(version = max+1)`（并发冲突靠
唯一约束 + 重试）。回滚 = 读旧版本 payload 追加为新版本。`api_key` 走独立 CRUD 接口，**不进版本、不可回滚**。

Redis key 约定：`rl:{scope}:{target}`、广播频道 `gateway:config`。

### 5.7 控制面同步

- 启动：从 DB 读最大版本 → 构建**不可变** `ConfigSnapshot` → `AtomicReference`；数据面读快照，无锁。
- 写路径（admin API）：事务内 `INSERT config_version(version = max+1)` → 提交后 Redis `PUBLISH {version}`。
- 订阅：收到消息 → 比 `appliedVersion` → 更新则重载快照（幂等，乱序安全）。
- **对账兜底**：定时（5s）`SELECT max(version)` 与本地比对，丢广播也能收敛。
- 回滚 = 把旧快照**追加**为新版本（不删历史）。
- `GET /admin/api/versions` / `POST /admin/api/versions/{v}/rollback`；各副本暴露 `appliedVersion` 可查（生效回执）。

### 5.8 并发与线程模型

- 数据面：Netty EventLoop，严禁阻塞调用；
- 健康探活、配置对账、调用历史批写：`boundedElastic` / `Flux.interval`；
- 调用历史：`Sinks.Many` → 有界队列 → 批写（200 条 / 500ms 刷新），满则丢弃并计数；
- 快照与计数器：`AtomicReference`（不可变快照）、`LongAdder`。

### 5.9 可观测（L8）

Micrometer 指标：
`gateway_request_duration_seconds{service,instance,adapter,stream}`、`gateway_ttft_seconds`、
`gateway_tokens_total{model,type}`、`gateway_ratelimit_rejected_total{scope}`、
`gateway_circuit_state{instance}`（gauge）、`gateway_fallback_total`、`gateway_client_disconnect_total`。

调用历史：`CallRecorder` 异步批写 `call_record`；`GET /admin/api/calls` 分页查询。
计费：`TokenEstimator`（上游 usage 优先；缺失时按字符估算），`PricingService` 记账。

### 5.10 控制台（8 页，挂在 /admin）

1. 总览（QPS、错误率、P95、活跃实例、熔断打开数）  2. 服务与实例  3. 路由规则  4. 限流规则
5. 熔断与健康  6. API Keys  7. 调用历史  8. 用量与计费 + 配置版本

---

## 6. 验证策略与数字

- **单元测试**（JUnit 5 + reactor-test `StepVerifier`，不引 Mockito）：每种限流算法边界（恰好 limit / 窗口滑过 / 并发）、
  子桶误差上界、SWRR 序列、熔断状态迁移（失败率阈值、最小请求量、半开单探针、探针超时）、TokenEstimator、路由解析；
- **集成测试**：`@SpringBootTest(RANDOM_PORT)` + H2 + Flyway + 测试内 stub 上游（Reactor Netty `HttpServer`：
  支持正常 SSE / 503 / 慢响应 / 中途断流，无需任何真实 LLM key）；
- **Redis 专项**：`@Tag("redis")` + Testcontainers `redis:7-alpine`（需先启动 Docker Desktop）：
  Lua 原子性（并发下放行数 ≤ limit）、子桶精度、时钟漂移对照实验；
- **压测**：k6（若无则 Java WebClient 脚本）；指标：网关自身开销 P99（对比直连 stub）、单实例 RPS、
  SSE 并发连接数、内存占用；**每个数字记录机器规格与复现命令**；
- **故障演练**：停 stub 上游 → 熔断打开 → 恢复 → 半开 → 关闭；客户端断连 → 上游连接关闭（留日志证据）。

行数预算：

| 部分 | 行数 |
|---|---:|
| modelgate-spi | 700 |
| core：access 900 / route 450 / ratelimit 1,200 / circuit+health 1,000 / balance 350 / pipeline 600 / control 900 / observe 700 / support 500 | 6,600 |
| modelgate-adapters | 1,000 |
| modelgate-boot（含 Flyway） | 200 |
| **主代码合计** | **≈ 8,500** |
| 测试（单测 4,000 + 集成 2,000） | **≈ 6,000** |
| console（Vue，另计） | ≈ 3,500 |

---

## 7. 排期（5 周，2026-12-23 → 2027-01-27）

| 周 | 内容 | 里程碑 |
|---|---|---|
| W1 | 多模块骨架、H2+Flyway、OpenAI 适配器、SSE 桥 | **端到端直通**：curl 打到 stub 上游能流式回包 |
| W2 | 规则引擎、负载均衡、熔断、健康探活 | 熔断/亲和可演示 |
| W3 | 限流（本地 + Redis Lua + 子桶）、控制面版本/广播/对账 | 限流压测数字 |
| W4 | Anthropic / Gemini / Ollama 适配器、指标、调用历史、计费 | 四协议全部走通 |
| W5 | 控制台 8 页、压测、README、设计文档定稿 | 收尾 + 简历 bullet 落稿 |

---

## 8. 简历表述（拟，投 Java 后端版）

**ModelGate · 大模型统一接入网关（个人项目）**
`Java 17 · Spring Boot 3 · WebFlux · Reactor · Redis + Lua · PostgreSQL · Flyway · Micrometer · Vue 3`

- OpenAI 兼容网关，控制面/数据面分离的模块化单体；4 类上游协议（OpenAI / Anthropic / Gemini / Ollama）经 `ProtocolAdapter` SPI 接入，新增协议只需加实现、核心零改动。
- 限流六策略（本地/Redis ZSet 滑动窗口、Redis 子桶窗口、令牌桶、漏桶、预热）；Redis Lua 原子判定，脚本内取 Redis 服务端 `TIME` 消除多副本时钟漂移，fail-open；子桶实现把每 key 内存从 O(limit) 降到 O(1)。
- 滑动窗口失败率熔断（带最小请求量，区别于连续失败计数），半开仅放行单探针（带超时释放）；平滑加权轮询 + 最小在途 + Rendezvous 亲和；主动探活。
- SSE 流式透传：首字超时与空闲超时分离、背压、客户端断连自动取消上游；**首字下发后绝不重放**（重试/降级只在首字前）。
- 控制面：配置版本化（回滚=追加新版本）、Redis pub/sub 广播 + 周期对账、数据面无锁读不可变快照；Micrometer 指标 + 调用历史异步批写 + token 计费。

---

## 9. 留给构建者 / 未定事项

- 仓库位置与项目名：默认 `E:\github\我的GitHub项目\modelgate`、项目名 **ModelGate**（待 WREN 确认，可改）。
- 本次开工的"完成"定义：§7 里程碑跑通 + §6 验证项全部可复现 + README 能独立上手。
- 构建者自行决定：DTO 字段细节、Vue 组件拆分、具体错误码枚举命名、包内类划分。
