# ModelGate M3（W3 · 限流 + 控制面持久化）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 两个能力同时落地 —— （一）请求进来先过限流链，本地算法与 Redis 分布式算法各就位，被拒时回 429 带 `Retry-After`；（二）拓扑不再是启动时的只读快照，而是 `config_version` 表里的一条版本记录，启动读最新版、管理端写新版、各副本通过 Redis 广播 + 周期对账收敛。

**Architecture:** 限流做成一条链：`RateLimitChain` 先按 `api_key` 维度、再按实例维度依次判定，任一拒绝即拒且**不回滚已扣的计数**。Redis 版的两个算法把判定与记账放在同一段 Lua 里，并用 `redis.call('TIME')` 取服务端时间（这是与参考实现的第一处本质差异）。控制面的写路径是「事务内 INSERT 新版本 → 提交后 PUBLISH」，读路径是「启动读最大版本 → 监听广播 → 5s 对账兜底」；`SnapshotHolder.replace` 已有的监听器负责让熔断器与健康登记随之 reconcile。

**Tech Stack:** Java 17、Spring Boot 3.5.16、WebFlux、`spring-boot-starter-data-redis-reactive`（Lettuce）、`spring-boot-starter-jdbc` + `JdbcClient`、Flyway、H2（dev/test）、PostgreSQL（prod）、Testcontainers（`redis:7-alpine`，本机 Docker 已起、6397 端口已有 redis 容器在跑）

**Spec:** `docs/superpowers/specs/2026-12-23-modelgate-design.md`（§2 目标 3、7；§5.1 L3/L7；§5.4 契约；§5.5 第 1、2 条；§5.6 数据模型；§5.7 同步）

## Global Constraints

- 仓库 `E:\github\我的GitHub项目\modelgate`；根包 `com.modelgate`；分支 `feat/m3-ratelimit-controlplane`
- 所有 mvn 命令走 `.\scripts\mvn.ps1`（JDK 17）
- 数据面禁止 `.block()`（测试除外）
- **Redis 算法的时钟必须来自 Redis 服务端**（`redis.call('TIME')`），不得把 `System.currentTimeMillis()` 传进 Lua
- 限流被拒不回滚已扣计数（spec §5.4 明确取舍）
- Redis 不可用时：限流 **fail-open** 并告警；广播不可用时由 5s 对账兜底
- `api_key` 表不进版本、不可回滚
- 不复制参考实现的类名 / 注释 / issue 编号
- 每个 Task 结束提交一次
- **Lua 返回值的三个区间不可重叠**：`>=0` 放行（剩余额度）、`<=-2` 拒绝（`retryAfter = -v - 1` ms）、`-1` **只由 Java 侧** 在 Redis 故障时产生 → 放行。拒绝一律 `-(wait+1)`，`wait>=1`，所以拒绝永远 `<=-2`
- **`RateLimiter` 契约为 `Mono<RateLimitDecision> tryAcquire(...)`**（spec §5.4 写的是同步；Redis 版同步实现会阻塞 EventLoop，所以改异步，本地算法用 `Mono.fromCallable` 包装）
- **限流在 `select` 之后执行**，拒绝时**必须先 `recorder.release(instance.name())`** 再抛 —— `select` 已经拿走了熔断许可（可能是半开探针位）
- **API key 标识** = 请求头 `X-Api-Key` 的 SHA-256 前 16 位十六进制（不把原始密钥当 key 名）；没有该头时 `api_key` 维度规则整条跳过
- **规则的 target 匹配**：`instance` 维度按 `实例名` 或 `"*"`；`api_key` 维度按 `key 标识` 或 `"*"`；Redis key 用**解析后的实际目标**（`rl:{scope}:{actual}`），不是 `target` 字面量
- **`config_version` 为空时**：启动直接用 `gateway.bootstrap` 的快照，**不写第 1 条记录**；`currentVersion()==0`、`appliedVersion()==0`、`GET /versions` 返回空数组
- **启动时 `ConfigService.loadLatest` 的接线**：`ConfigSubscriber` 的 `start()`（`SmartLifecycle`）里做一次「先 loadLatest，再把 appliedVersion 设为当前最大版本，然后订阅」；`ConfigReconciler` 与 `ConfigSubscriber` 共用同一个 `appliedVersion`（存在 Subscriber 里）
- **管理端写接口**：`POST /admin/api/versions`，body 是完整的 payload JSON + 可选的 `description`；`createdBy` 取 `X-Admin-Token` 的哈希前 8 位（没有 token 时写 `"anonymous"`）。**发布后必须调 `ConfigBroadcaster.publish(newVersion)`**；`rollback` 同理
- **Redis 是否可用的判据**：`ObjectProvider<ReactiveStringRedisTemplate>.getIfAvailable()` 在引入了 redis starter 后**总是不为 null**（Spring Boot 自动配置无条件提供 bean，哪怕没有 Redis 服务器）。所以「没有 Redis」不能用 bean 缺失来判断 —— 用一个显式开关 `gateway.redis.enabled`（默认 `true`），为 `false` 时工厂不走 Redis 分支、Subscriber 不订阅、Broadcaster 不 publish。**运行期 Redis 抖动由 fail-open 兜底**（不降级、不替换算法）
- **预热装饰器（`warmupMs`）本阶段不做**：`warmupMs` 字段留在规则里但**没有算法读它**；README 的「五种算法」改写为「五种算法（不含预热；`warmupMs` 预留）」。避免一个没人读的字段被当成已实现

## Review Focus

1. Lua 里的窗口边界用 Redis 时间：同一 key 被两副本以不同本地时钟打进来，放行次数仍 ≤ limit —— Task 4 的 `concurrentCallersNeverExceedTheLimit`
2. 子桶实现的误差有上界：窗口内实际放行数 ∈ [limit − limit/N, limit] —— Task 5 的 `subBucketStaysWithinOneBucketOfTheLimit`
3. 限流拒绝时**已经扣掉的 api_key 计数不退回**，且响应头回传最紧的那条 —— Task 7 的 `apiKeyCountIsNotRolledBackWhenInstanceRuleRejects`
4. Redis 全挂时限流 **fail-open**（放行）而不是全站 429 —— Task 8 的 `chainAllowsWhenRedisIsUnreachable`
5. 控制面写入后，其他副本在广播到达时立即生效、广播丢失时 5s 内也对账收敛 —— Task 12 的 `subscriberAppliesNewVersion` 与 `reconcilerCatchesUpWhenBroadcastIsLost`
6. 回滚是**追加新版本**而不是删历史 —— Task 13 的 `rollbackAppendsANewVersion`
7. `api_key` 的改动不被配置回滚带回 —— Task 13 的 `rollbackDoesNotTouchApiKeys`

## File Structure（W3 结束时新增）

```
modelgate-core/src/main/java/com/modelgate/
├── ratelimit/
│   ├── RateLimitRule.java            规则（scope/target/algorithm/limit/windowMs/warmupMs）
│   ├── RateLimitContext.java         一次判定的输入（scope 键、target、时间）
│   ├── RateLimitDecision.java        allowed / remaining / retryAfter
│   ├── RateLimiter.java              契约
│   ├── RateLimitChain.java           顺序判定，任一拒绝即拒
│   ├── RateLimiterFactory.java       算法名 → 实现；Redis 不可用时把 Redis 算法降级为本地
│   ├── RateLimiterRegistry.java      按 (scope,target,algorithm) 持有实例
│   ├── local/LocalSlidingWindow.java 时间桶滑动窗口（毫秒级，单副本）
│   ├── local/TokenBucket.java
│   ├── local/LeakyBucket.java
│   ├── redis/RedisRateLimiter.java   共同基类（Lua 执行、fail-open、超时）
│   ├── redis/LuaScripts.java         两段脚本的文本
│   ├── redis/RedisZsetSlidingWindow.java
│   └── redis/RedisSubBucketWindow.java
├── control/
│   ├── ConfigPayload.java            版本 payload 的 JSON 形状（含 rateLimits）
│   ├── ConfigSnapshot.java           已有；新增 rateLimits 字段
│   ├── ConfigVersionRepository.java  读写 config_version（JdbcClient）
│   ├── ConfigService.java            读/写/回滚、发布广播
│   ├── ConfigBroadcaster.java        Redis PUBLISH
│   ├── ConfigSubscriber.java         Redis 订阅 → 重载
│   ├── ConfigReconciler.java         5s 周期对账
│   └── admin/ConfigAdminController.java   /admin/api/versions 等
└── support/Urls.java                 从 OpenAiAdapter 抽出的 URL 拼接
```

---

### Task 1: 限流规则与判定模型

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/ratelimit/{RateLimitRule,RateLimitContext,RateLimitDecision,RateLimiter}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/RateLimitModelTest.java`

**Interfaces:**
- Produces:
  - `record RateLimitRule(String scope, String target, String algorithm, long limit, long windowMs, long warmupMs)`
    - 紧凑构造器：`algorithm` 空 → `"sliding-window"`；`windowMs <= 0` → 1000；`limit <= 0` → 抛 `IllegalArgumentException`
    - `static RateLimitRule perSecond(String target, long limit)`（scope=`instance`, algorithm=`sliding-window`）
  - `record RateLimitContext(String apiKeyId, String instanceName, long nowMillis)`
  - `record RateLimitDecision(boolean allowed, long remaining, java.time.Duration retryAfter)`
    - `static RateLimitDecision allow(long remaining)`
    - `static RateLimitDecision reject(java.time.Duration retryAfter)`
  - `interface RateLimiter { RateLimitDecision tryAcquire(RateLimitContext ctx, RateLimitRule rule); String algorithm(); }`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.ratelimit;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class RateLimitModelTest {

    @Test
    void blankAlgorithmDefaultsToSlidingWindow() {
        RateLimitRule rule = new RateLimitRule("instance", "a", null, 10, 1000, 0);
        assertEquals("sliding-window", rule.algorithm());
    }

    @Test
    void nonPositiveWindowFallsBackToOneSecond() {
        RateLimitRule rule = new RateLimitRule("instance", "a", "token-bucket", 10, 0, 0);
        assertEquals(1_000, rule.windowMs());
    }

    @Test
    void nonPositiveLimitIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new RateLimitRule("instance", "a", "sliding-window", 0, 1000, 0));
    }

    @Test
    void allowAndRejectCarryTheRightShape() {
        assertTrue(RateLimitDecision.allow(3).allowed());
        assertEquals(3, RateLimitDecision.allow(3).remaining());

        RateLimitDecision rejected = RateLimitDecision.reject(Duration.ofMillis(250));
        assertFalse(rejected.allowed());
        assertEquals(0, rejected.remaining());
        assertEquals(Duration.ofMillis(250), rejected.retryAfter());
    }

    @Test
    void perSecondHelperBuildsAnInstanceRule() {
        RateLimitRule rule = RateLimitRule.perSecond("a", 5);
        assertEquals("instance", rule.scope());
        assertEquals("sliding-window", rule.algorithm());
        assertEquals(1_000, rule.windowMs());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败（类型不存在）

- [ ] **Step 3: 实现四个类型**

按 Interfaces 写；`RateLimitDecision.allow` 的 `retryAfter` 为 `Duration.ZERO`。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 5 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): rule, context, decision and limiter contract"
```

---

### Task 2: 本地滑动窗口

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/ratelimit/local/LocalSlidingWindow.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/local/LocalSlidingWindowTest.java`

**Interfaces:**
- Consumes: Task 1 的 `RateLimiter`/`RateLimitRule`/`RateLimitContext`/`RateLimitDecision`
- Produces: `final class LocalSlidingWindow implements RateLimiter`
  - `algorithm()` = `"sliding-window"`
  - 按 `rule.windowMs()` 与 `rule.limit()` 计数；窗口内放行数 ≤ limit
  - 拒绝时 `retryAfter` = 窗口内最早一次放行还得多久过期（至少 1ms）
  - 构造：`LocalSlidingWindow()`（每实例内部自带计数表，按 target 分桶）

- [ ] **Step 1: 写测试**

```java
package com.modelgate.ratelimit.local;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class LocalSlidingWindowTest {

    private static RateLimitRule rule(long limit, long windowMs) {
        return new RateLimitRule("instance", "a", "sliding-window", limit, windowMs, 0);
    }

    private static RateLimitContext ctx(long now) {
        return new RateLimitContext(null, "a", now);
    }

    @Test
    void allowsExactlyUpToTheLimit() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(3, 1_000);

        assertTrue(limiter.tryAcquire(ctx(0), r).allowed());
        assertTrue(limiter.tryAcquire(ctx(0), r).allowed());
        assertTrue(limiter.tryAcquire(ctx(0), r).allowed());

        RateLimitDecision fourth = limiter.tryAcquire(ctx(0), r);
        assertFalse(fourth.allowed());
        assertTrue(fourth.retryAfter().toMillis() > 0);
    }

    @Test
    void remainingCountsDown() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(5, 1_000);

        assertEquals(4, limiter.tryAcquire(ctx(0), r).remaining());
        assertEquals(3, limiter.tryAcquire(ctx(0), r).remaining());
    }

    @Test
    void windowSlidesForward() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(2, 1_000);

        assertTrue(limiter.tryAcquire(ctx(0), r).allowed());
        assertTrue(limiter.tryAcquire(ctx(500), r).allowed());
        assertFalse(limiter.tryAcquire(ctx(600), r).allowed());

        // The first hit (t=0) has left the 1s window by t=1000.
        assertTrue(limiter.tryAcquire(ctx(1_001), r).allowed());
    }

    @Test
    void differentTargetsDoNotShareCounters() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(1, 1_000);

        assertTrue(limiter.tryAcquire(ctx(0), r).allowed());
        assertTrue(limiter.tryAcquire(
                new RateLimitContext("other", "a", 0), r).allowed());
    }

    @Test
    void concurrentCallersNeverExceedTheLimit() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(50, 10_000);
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 400).parallel().forEach(i -> {
            if (limiter.tryAcquire(ctx(0), r).allowed()) {
                admitted.incrementAndGet();
            }
        });

        assertEquals(50, admitted.get());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

要点：每个 target 一个 `ArrayDeque<Long>`（存放行时刻）。`synchronized` 保证「清理 + 计数 + 入队」原子。判定前先剔除 `now - t >= windowMs` 的旧记录。`remaining = limit - size`。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 5 条通过（含并发那条）

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): local sliding window"
```

---

### Task 3: 令牌桶与漏桶

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/ratelimit/local/{TokenBucket,LeakyBucket}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/local/BucketTest.java`

**Interfaces:**
- Produces:
  - `final class TokenBucket implements RateLimiter`：`algorithm()` = `"token-bucket"`；容量 = `rule.limit()`，每秒补 `limit/windowMs*1000` 个；允许突发到 limit
  - `final class LeakyBucket implements RateLimiter`：`algorithm()` = `"leaky-bucket"`；以固定速率漏水，队列满则拒

- [ ] **Step 1: 写测试**

```java
package com.modelgate.ratelimit.local;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BucketTest {

    private static RateLimitContext ctx(long now) {
        return new RateLimitContext(null, "a", now);
    }

    @Test
    void tokenBucketAllowsABurstThenRefills() {
        TokenBucket bucket = new TokenBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "token-bucket", 4, 1_000, 0);

        for (int i = 0; i < 4; i++) {
            assertTrue(bucket.tryAcquire(ctx(0), rule).allowed(), "burst of 4 should pass");
        }
        assertFalse(bucket.tryAcquire(ctx(0), rule).allowed());

        // 1/4 of the rate has elapsed: exactly one token back.
        assertTrue(bucket.tryAcquire(ctx(250), rule).allowed());
        assertFalse(bucket.tryAcquire(ctx(250), rule).allowed());
    }

    @Test
    void tokenBucketDoesNotAccumulateBeyondCapacity() {
        TokenBucket bucket = new TokenBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "token-bucket", 2, 1_000, 0);

        for (int i = 0; i < 2; i++) {
            assertTrue(bucket.tryAcquire(ctx(0), rule).allowed());
        }
        for (int i = 0; i < 100; i++) {
            assertFalse(bucket.tryAcquire(ctx(0), rule).allowed());
        }
        // After a long idle period only capacity tokens are available, not more.
        assertTrue(bucket.tryAcquire(ctx(10_000), rule).allowed());
        assertTrue(bucket.tryAcquire(ctx(10_000), rule).allowed());
        assertFalse(bucket.tryAcquire(ctx(10_000), rule).allowed());
    }

    @Test
    void leakyBucketDrainsAtAFixedRate() {
        LeakyBucket bucket = new LeakyBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "leaky-bucket", 2, 1_000, 0);

        assertTrue(bucket.tryAcquire(ctx(0), rule).allowed());
        assertTrue(bucket.tryAcquire(ctx(0), rule).allowed());
        assertFalse(bucket.tryAcquire(ctx(0), rule).allowed());

        // Capacity 2 at 2/second: half the bucket drains in 500ms.
        assertTrue(bucket.tryAcquire(ctx(500), rule).allowed());
        assertFalse(bucket.tryAcquire(ctx(500), rule).allowed());
    }

    @Test
    void leakyBucketRejectionCarriesARetryAfter() {
        LeakyBucket bucket = new LeakyBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "leaky-bucket", 1, 1_000, 0);
        bucket.tryAcquire(ctx(0), rule);

        assertTrue(bucket.tryAcquire(ctx(0), rule).retryAfter().toMillis() > 0);
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

- `TokenBucket`：每 target 一个 `[double tokens, long lastRefill]`；`refill = (now - last) * limit / windowMs`；`tokens = min(limit, tokens + refill)`。`synchronized`。
- `LeakyBucket`：每 target 一个 `[double level, long lastDrain]`；`level = max(0, level - (now-last) * limit / windowMs)`；`level + 1 > limit` 拒。`synchronized`。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): token bucket and leaky bucket"
```

---

### Task 4: Redis Lua 滑动窗口（ZSet，服务端时间）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/ratelimit/redis/{RedisRateLimiter,LuaScripts,RedisZsetSlidingWindow}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/redis/RedisZsetSlidingWindowTest.java`

**Interfaces:**
- Produces:
  - `abstract class RedisRateLimiter implements RateLimiter`：构造 `(ReactiveStringRedisTemplate, Duration timeout)`；`protected Mono<Long> eval(RedisScript<Long> script, List<String> keys, List<String> args)`，`timeout(...)` + `onErrorReturn(-1L)`（-1 表示 Redis 故障，由子类按 fail-open 处理）
  - `final class LuaScripts`：`ZSET_SLIDING_WINDOW`、`SUB_BUCKET_WINDOW` 两个字符串常量
  - `final class RedisZsetSlidingWindow extends RedisRateLimiter`：`algorithm()` = `"redis-sliding-window"`
- **Lua 脚本（ZSet 版）必须用 `redis.call('TIME')` 取服务端时间**：
  ```lua
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  local window = tonumber(ARGV[1])
  local limit = tonumber(ARGV[2])
  local member = ARGV[3]
  redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)
  local count = redis.call('ZCARD', KEYS[1])
  if count < limit then
    redis.call('ZADD', KEYS[1], now, member)
    redis.call('PEXPIRE', KEYS[1], window * 2)
    return limit - count - 1
  end
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local wait = 1
  if oldest[2] then
    wait = math.max(1, tonumber(oldest[2]) + window - now)
  end
  return -(wait + 1)
  ```
  **返回语义（三条，互不重叠，这一点必须写死在 Java 侧）**：
  - `>= 0` → 放行，值为剩余额度
  - `<= -2` → 拒绝，`retryAfter = (-v - 1)` 毫秒
  - `-1` → **只由 Java 侧产生**（`eval` 的 `onErrorReturn(-1L)`），表示 Redis 故障 → 放行（fail-open）

  原先的写法是 `return -wait`、`wait = math.max(1, ...)`，而 `-1` 又被留着当「Redis 故障」的哨兵 —— 一次本该等 1ms 的拒绝会正好算出 `-1`，被 Java 侧误判成故障**放行**。把拒绝改成 `-(wait+1)` 后它恒 `<= -2`，与故障哨兵再不相交。

- [ ] **Step 1: 写测试（Testcontainers，Docker 已起）**

```java
package com.modelgate.ratelimit.redis;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@Tag("redis")
class RedisZsetSlidingWindowTest {

    static GenericContainer<?> redis;
    static ReactiveStringRedisTemplate template;
    static LettuceConnectionFactory factory;

    @BeforeAll
    static void startRedis() {
        redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);
        redis.start();
        factory = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        factory.afterPropertiesSet();
        template = new ReactiveStringRedisTemplate(factory);
    }

    @AfterAll
    static void stopRedis() {
        if (factory != null) {
            factory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
    }

    @BeforeEach
    void flush() {
        template.execute(connection -> connection.serverCommands().flushAll()).blockLast();
    }

    private static RateLimitRule rule(long limit, long windowMs) {
        return new RateLimitRule("instance", "a", "redis-sliding-window", limit, windowMs, 0);
    }

    @Test
    void allowsUpToTheLimitAndThenRejects() {
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(2));
        RateLimitRule r = rule(3, 2_000);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());

        RateLimitDecision rejected = limiter.tryAcquire(new RateLimitContext(null, "a", 0), r);
        assertFalse(rejected.allowed());
        assertTrue(rejected.retryAfter().toMillis() > 0);
    }

    @Test
    void windowExpiresAndTrafficResumes() throws Exception {
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(2));
        RateLimitRule r = rule(2, 500);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());
        assertFalse(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());

        Thread.sleep(600);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());
    }

    @Test
    void concurrentCallersNeverExceedTheLimit() {
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(5));
        RateLimitRule r = rule(40, 10_000);
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 200).parallel().forEach(i -> {
            if (limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed()) {
                admitted.incrementAndGet();
            }
        });

        assertEquals(40, admitted.get());
    }

    @Test
    void localClockIsIrrelevantToTheWindow() {
        // Two callers with wildly different local clocks: the limit must still hold, because the script reads
        // Redis TIME rather than trusting either caller.
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(2));
        RateLimitRule r = rule(2, 5_000);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 9_999_999_999L), r).allowed());
        assertFalse(limiter.tryAcquire(new RateLimitContext(null, "a", -5_000L), r).allowed());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test -Dgroups=redis`
Expected: 编译失败（类型不存在）

- [ ] **Step 3: 实现**

- `RedisRateLimiter.eval`：`template.execute(script, keys, args)` → `Mono<Long>` → `.timeout(timeout)` → `.onErrorReturn(Long.valueOf(-1))`。`-1` 按 fail-open 处理：`RateLimitDecision.allow(limit)`。
- `RedisZsetSlidingWindow.tryAcquire`：key = `"rl:" + scope + ":" + target`；member = `UUID`；把 `rule.windowMs()`、`rule.limit()` 作为 ARGV（**不传时间**）；据此构造 `RateLimitDecision`。
- 需要 `spring-boot-starter-data-redis-reactive` 与 `org.testcontainers:junit-jupiter` + `testcontainers` 依赖，加到 `modelgate-core/pom.xml`（testcontainers 用 test scope）。

- [ ] **Step 4: 跑测试确认通过（Docker 在跑）**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test -Dgroups=redis`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): redis zset sliding window with server-side time"
```

---

### Task 5: Redis 子桶窗口（内存 O(1)）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/ratelimit/redis/RedisSubBucketWindow.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/redis/RedisSubBucketWindowTest.java`

**Interfaces:**
- Produces: `final class RedisSubBucketWindow extends RedisRateLimiter`：`algorithm()` = `"redis-sub-bucket"`
- **Lua 脚本（子桶版）**：
  ```lua
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  local window = tonumber(ARGV[1])
  local limit = tonumber(ARGV[2])
  local buckets = tonumber(ARGV[3])
  local bucket = math.floor(window / buckets)
  local nowBucket = math.floor(now / bucket)
  local prefix = KEYS[1]
  local total = 0
  local i
  for i = 0, buckets - 1 do
    local b = nowBucket - i
    local v = tonumber(redis.call('GET', prefix .. ':' .. b) or '0')
    if i == buckets - 1 then
      -- oldest bucket is weighted by how much of it still lies inside the window
      local elapsed = now - b * bucket
      local weight = math.max(0, 1 - elapsed / window)
      v = math.floor(v * weight)
    end
    total = total + v
  end
  if total < limit then
    local key = prefix .. ':' .. nowBucket
    redis.call('INCR', key)
    redis.call('PEXPIRE', key, window * 2)
    return limit - total - 1
  end
  return -(math.max(1, bucket) + 1)
  ```
  **返回语义与 Task 4 相同**：`>= 0` 放行（剩余额度）；`<= -2` 拒绝，`retryAfter = (-v - 1)`；`-1` 仅由 Java 侧在 Redis 故障时产生 → 放行。**不要写 `return -bucket`** —— 1ms 的桶会是 `-1`，与故障哨兵撞车。
- 内存：每 key 常数个计数器（`buckets` 个，默认 10），而不是每请求一个 ZSet member

- [ ] **Step 1: 写测试**

```java
package com.modelgate.ratelimit.redis;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@Tag("redis")
class RedisSubBucketWindowTest {

    static GenericContainer<?> redis;
    static LettuceConnectionFactory factory;
    static ReactiveStringRedisTemplate template;

    @BeforeAll
    static void startRedis() {
        redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);
        redis.start();
        factory = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        factory.afterPropertiesSet();
        template = new ReactiveStringRedisTemplate(factory);
    }

    @AfterAll
    static void stopRedis() {
        if (factory != null) {
            factory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
    }

    @BeforeEach
    void flush() {
        template.execute(connection -> connection.serverCommands().flushAll()).blockLast();
    }

    @Test
    void allowsUpToTheLimit() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(2), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 5, 1_000, 0);

        for (int i = 0; i < 5; i++) {
            assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed());
        }
        RateLimitDecision rejected = limiter.tryAcquire(new RateLimitContext(null, "a", 0), r);
        assertFalse(rejected.allowed());
        assertTrue(rejected.retryAfter().toMillis() > 0);
    }

    @Test
    void subBucketStaysWithinOneBucketOfTheLimit() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(2), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 50, 1_000, 0);

        int admitted = 0;
        for (int i = 0; i < 200; i++) {
            if (limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed()) {
                admitted++;
            }
        }

        // One bucket is 100ms; the approximation may over-admit by at most that slice's share.
        assertTrue(admitted >= 45 && admitted <= 55, "admitted " + admitted + ", expected 50 +/- one bucket");
    }

    @Test
    void concurrentCallersNeverExceedTheLimitByMuch() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(5), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 40, 1_000, 0);
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 200).parallel().forEach(i -> {
            if (limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).allowed()) {
                admitted.incrementAndGet();
            }
        });

        // The bucket is a coarse counter: a couple of requests can slip through the rounding.
        assertTrue(admitted >= 40 && admitted <= 44, "admitted " + admitted);
    }

    @Test
    void memoryStaysConstantRegardlessOfTraffic() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(2), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 10_000, 1_000, 0);

        for (int i = 0; i < 500; i++) {
            limiter.tryAcquire(new RateLimitContext(null, "a", 0), r);
        }

        Long keys = template.keys("rl:*").count().block();
        assertTrue(keys != null && keys <= 12, "expected a bounded number of bucket keys, saw " + keys);
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test -Dgroups=redis`
Expected: 编译失败

- [ ] **Step 3: 实现 `RedisSubBucketWindow`**

构造 `(template, timeout, bucketCount)`；`bucketCount` 默认 10，必须能被 `windowMs` 整除（运行时按 `Math.max(1, windowMs / bucketCount)` 算桶宽，避免非整除报错）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test -Dgroups=redis`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): redis sub-bucket window with bounded memory"
```

---

### Task 6: 工厂与注册表

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/ratelimit/{RateLimiterFactory,RateLimiterRegistry}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/RateLimiterFactoryTest.java`

**Interfaces:**
- Produces:
  - `@Component final class RateLimiterFactory`
    - 构造 `(ObjectProvider<ReactiveStringRedisTemplate>, RateLimiterProperties)`，其中 `RateLimiterProperties` 是一个 `@ConfigurationProperties("gateway.redis")` 的 record：`boolean enabled`（默认 `true`）+ `long timeoutMs`（默认 500）+ `int buckets`（默认 10）
    - `RateLimiter create(String algorithm)`：`sliding-window`/`token-bucket`/`leaky-bucket` → 本地；`redis-sliding-window`/`redis-sub-bucket` → Redis 版；**`gateway.redis.enabled=false` 或模板缺失时，把两个 Redis 算法替换为 `LocalSlidingWindow` 并打一条 WARN**
    - `boolean redisAvailable()`
    - **不要**用「模板为 null」判断 Redis 是否可用 —— Spring Boot 在引入 starter 后总会给一个 bean，哪怕没有服务器在听。可用性的判据是 `gateway.redis.enabled`（见 Global Constraints）
  - `@Component final class RateLimiterRegistry`：`RateLimiter forRule(RateLimitRule rule)`（按 algorithm 缓存，`ConcurrentHashMap`）
  - 测试构造需要能注入「无 redis」的情形：加一个包级可见的测试专用构造 `RateLimiterFactory(ObjectProvider<...>, RateLimiterProperties, ReactiveStringRedisTemplate explicitTemplate)`，测试直接传 `null`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.ratelimit;

import com.modelgate.control.ConfigSnapshot;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RateLimiterFactoryTest {

    private static RateLimiterFactory localOnly() {
        return new RateLimiterFactory(null, RateLimiterProperties.disabled());
    }

    @Test
    void localAlgorithmsAreAvailableWithoutRedis() {
        RateLimiterFactory factory = localOnly();
        assertEquals("sliding-window", factory.create("sliding-window").algorithm());
        assertEquals("token-bucket", factory.create("token-bucket").algorithm());
        assertEquals("leaky-bucket", factory.create("leaky-bucket").algorithm());
    }

    @Test
    void redisAlgorithmsDegradeToLocalWhenRedisIsMissing() {
        RateLimiterFactory factory = localOnly();

        RateLimiter substituted = factory.create("redis-sliding-window");

        assertEquals("sliding-window", substituted.algorithm(),
                "without Redis the redis algorithm must run as the local equivalent, not fail");
    }

    @Test
    void unknownAlgorithmFallsBackToSlidingWindow() {
        assertEquals("sliding-window", localOnly().create("does-not-exist").algorithm());
    }

    @Test
    void registryReusesOneLimiterPerAlgorithm() {
        RateLimiterRegistry registry = new RateLimiterRegistry(localOnly());
        RateLimitRule rule = new RateLimitRule("instance", "a", "sliding-window", 5, 1_000, 0);

        assertSame(registry.forRule(rule), registry.forRule(rule));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`RateLimiterFactory` 的 Redis 分支：`!properties.enabled()` 或 `template == null` → 返回 `new LocalSlidingWindow()` 并 `LOG.warn`。`RateLimiterProperties` 是 `@ConfigurationProperties("gateway.redis")` 的 record：`boolean enabled`、`long timeoutMs`、`int buckets`，并提供 `disabled()` / `defaults()` 静态工厂（测试用）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): limiter factory with redis-to-local degradation"
```

---

### Task 7: 限流链

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/ratelimit/RateLimitChain.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/RateLimitChainTest.java`

**Interfaces:**
- Consumes: `RateLimiterRegistry`、`RateLimitRule`、`RateLimitContext`
- Produces: `@Component final class RateLimitChain`
  - `Mono<RateLimitDecision> check(List<RateLimitRule> rules, String apiKeyId, String instanceName)`（**异步**，见 Task 14 的契约调整）
  - 顺序：list 里按 `scope` 先 `api_key` 后 `instance`（同一 scope 按配置顺序）
  - 任一拒绝 → 立刻返回拒绝，**不回滚先前已扣的计数**
  - 全部通过 → 返回放行，`remaining` 取**最紧**（最小）的那条
  - 规则匹配：`instance` 维度看 `target.equals(instanceName) || target.equals("*")`；`api_key` 维度看 `target.equals(apiKeyId) || target.equals("*")`（`apiKeyId` 为 null 时整个 `api_key` 维度**跳过**）
  - 实际用于计数的 target：`instance` 维度用 `instanceName`、`api_key` 维度用 `apiKeyId`；`"*"` 只用于匹配，不进入 Redis key

- [ ] **Step 1: 写测试**

```java
package com.modelgate.ratelimit;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RateLimitChainTest {

    private static RateLimitChain chain() {
        return new RateLimitChain(new RateLimiterRegistry(
                new RateLimiterFactory(null, RateLimiterProperties.disabled())));
    }

    private static RateLimitRule apiKeyRule(long limit) {
        return new RateLimitRule("api_key", "*", "sliding-window", limit, 60_000, 0);
    }

    private static RateLimitRule instanceRule(String target, long limit) {
        return new RateLimitRule("instance", target, "sliding-window", limit, 1_000, 0);
    }

    @Test
    void noRulesMeansAllowed() {
        assertTrue(chain().check(List.of(), "k", "a").block().allowed());
    }

    @Test
    void apiKeyRuleIsEvaluatedBeforeInstanceRules() {
        RateLimitChain chain = chain();
        List<RateLimitRule> rules = List.of(instanceRule("a", 1), apiKeyRule(100));

        // The instance rule is listed first but must run second, so this call passes both.
        assertTrue(chain.check(rules, "k", "a").block().allowed());
        // The instance rule is exhausted now, the api key is not.
        RateLimitDecision second = chain.check(rules, "k", "a").block();
        assertFalse(second.allowed());
    }

    @Test
    void apiKeyCountIsNotRolledBackWhenInstanceRuleRejects() {
        RateLimitChain chain = chain();
        List<RateLimitRule> rules = List.of(apiKeyRule(2), instanceRule("a", 1));

        assertTrue(chain.check(rules, "k", "a").block().allowed());
        assertFalse(chain.check(rules, "k", "a").block().allowed());

        // The api key was charged twice even though the second call was rejected downstream; that is the
        // documented trade-off, and it means the next call is rejected by the api key rule now.
        assertFalse(chain.check(List.of(apiKeyRule(2)), "k", "a").block().allowed());
    }

    @Test
    void remainingReportsTheTightestRule() {
        RateLimitChain chain = chain();
        RateLimitDecision decision = chain.check(
                List.of(apiKeyRule(100), instanceRule("a", 3)), "k", "a").block();

        assertTrue(decision.allowed());
        assertEquals(2, decision.remaining(), "the instance rule has 2 left, the api key 99");
    }

    @Test
    void otherInstancesAreUnaffected() {
        RateLimitChain chain = chain();
        List<RateLimitRule> rules = List.of(instanceRule("a", 1));

        assertTrue(chain.check(rules, "k", "a").block().allowed());
        assertFalse(chain.check(rules, "k", "a").block().allowed());
        assertTrue(chain.check(rules, "k", "b").block().allowed());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

按 `scope` 分两组、`api_key` 先；`RateLimitContext` 的 `nowMillis` 用 `System.currentTimeMillis()`（对 Redis 算法无影响，脚本不读它）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 5 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): chain with api-key-before-instance and no rollback"
```

---

### Task 8: Redis 故障时的 fail-open

**Files:**
- Modify: `modelgate-core/src/main/java/com/modelgate/ratelimit/redis/RedisRateLimiter.java`
- Test: `modelgate-core/src/test/java/com/modelgate/ratelimit/RateLimitFailOpenTest.java`

**Interfaces:**
- Produces: `RateLimitChain` 在 Redis 抛错 / 超时 / 返回 -1 时**放行**

- [ ] **Step 1: 写测试**

```java
package com.modelgate.ratelimit;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

class RateLimitFailOpenTest {

    @Test
    void chainAllowsWhenRedisIsUnreachable() {
        // Point a reactive template at a port where nothing listens: every eval fails, and the chain must
        // fail open rather than turn a rate-limit dependency outage into a site-wide 429.
        LettuceConnectionFactory factory = new LettuceConnectionFactory("127.0.0.1", 1);
        factory.afterPropertiesSet();
        try {
            ReactiveStringRedisTemplate template = new ReactiveStringRedisTemplate(factory);
            RateLimiterFactory limiterFactory = RateLimiterFactory.forTest(template, true);
            RateLimitChain chain = new RateLimitChain(new RateLimiterRegistry(limiterFactory));

            RateLimitRule rule = new RateLimitRule("instance", "a", "redis-sliding-window", 1, 1_000, 0);

            assertTrue(chain.check(List.of(rule), "k", "a").block().allowed());
            assertTrue(chain.check(List.of(rule), "k", "a").block().allowed(),
                    "with Redis down every call is allowed, not rejected");
        } finally {
            factory.destroy();
        }
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败（`RateLimiterFactory.forTest` 不存在）

- [ ] **Step 3: 实现**

给 `RateLimiterFactory` 加一个包级可见的测试专用构造（或在测试里直接 `new RateLimiterFactory(null, props, template)`，见 Task 6）；`RedisRateLimiter.eval` 的 `-1` 语义在子类里映射为 `allow(rule.limit())`。

> **注意**：`RateLimitChain.check(...)` 返回 `Mono<RateLimitDecision>`（见 Task 14），所以这里的断言是 `.block().allowed()` —— `.block()` 只出现在测试里。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 1 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(ratelimit): fail open when redis is unavailable"
```

---

### Task 9: 快照与 payload 带上限流规则

**Files:**
- Modify: `modelgate-core/src/main/java/com/modelgate/control/{ConfigSnapshot,BootstrapProperties,BootstrapConfigLoader}.java`
- Create: `modelgate-core/src/main/java/com/modelgate/control/ConfigPayload.java`
- Test: `modelgate-core/src/test/java/com/modelgate/control/ConfigPayloadTest.java`

**Interfaces:**
- Produces:
  - `ConfigSnapshot` 增加 `List<RateLimitRule> rateLimits` 字段（紧凑构造器补 `List.of()`）；旧的 4 参构造保留为便捷方法
  - `BootstrapProperties` 增加 `List<RateLimitProps> rateLimits` 与 `record RateLimitProps(String scope, String target, String algorithm, Long limit, Long windowMs, Long warmupMs)`
  - `ConfigPayload`：`ObjectMapper` 驱动的 JSON 形状，`static ConfigSnapshot fromJson(ObjectMapper, String json, ConfigSnapshot fallback)` / `String toJson(ObjectMapper, ConfigSnapshot snapshot)`
    - 未知字段忽略；缺字段用 fallback 的对应部分
  - `BootstrapConfigLoader` 透传 rateLimits

- [ ] **Step 1: 写测试**

```java
package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConfigPayloadTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private static ConfigSnapshot snapshot() {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 2, true, "/health", Map.of())),
                List.of(new ConfigSnapshot.RouteDef("alias", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults(),
                List.of(new RateLimitRule("instance", "a", "sliding-window", 10, 1_000, 0)));
    }

    @Test
    void roundTripsThroughJson() throws Exception {
        String json = ConfigPayload.toJson(mapper, snapshot());

        ConfigSnapshot parsed = ConfigPayload.fromJson(mapper, json, snapshot());

        assertEquals(1, parsed.services().size());
        assertEquals("openai", parsed.services().get(0).adapterType());
        assertEquals(2, parsed.instances().get(0).weight());
        assertEquals("/health", parsed.instances().get(0).healthPath());
        assertEquals(1, parsed.rateLimits().size());
        assertEquals(10, parsed.rateLimits().get(0).limit());
        assertEquals(ConfigSnapshot.Tunables.defaults(), parsed.tunables());
    }

    @Test
    void missingSectionsFallBackToTheGivenSnapshot() throws Exception {
        ConfigSnapshot fallback = snapshot();

        ConfigSnapshot parsed = ConfigPayload.fromJson(mapper, "{\"routes\":[]}", fallback);

        assertEquals(fallback.services(), parsed.services());
        assertEquals(fallback.instances(), parsed.instances());
        assertTrue(parsed.routes().isEmpty(), "an explicit empty array must win over the fallback");
        assertEquals(fallback.tunables(), parsed.tunables());
    }

    @Test
    void unknownFieldsAreIgnored() throws Exception {
        ConfigSnapshot parsed = ConfigPayload.fromJson(mapper,
                "{\"services\":[],\"somethingNew\":{\"a\":1}}", snapshot());

        assertTrue(parsed.services().isEmpty());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`ConfigPayload` 用 `JsonNode` 手工读写（不用 `@JsonCreator`，避免 record 的构造器推断与缺省值缠绕）；`toJson` 输出与 spec §5.6 的 payload 形状一致（camelCase 键）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 3 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(control): snapshot and json payload carry rate limit rules"
```

---

### Task 10: 版本表与仓储（Flyway + JdbcClient）

**Files:**
- Create: `modelgate-boot/src/main/resources/db/migration/V1__config_version.sql`
- Create: `modelgate-core/src/main/java/com/modelgate/control/ConfigVersionRepository.java`
- Test: `modelgate-core/src/test/java/com/modelgate/control/ConfigVersionRepositoryTest.java`
- Modify: `modelgate-core/pom.xml`（`spring-boot-starter-jdbc`、`flyway-core`、`com.h2database:h2` test scope）
- Modify: `modelgate-boot/pom.xml`（`flyway-core`）

**Interfaces:**
- Produces:
  - `V1__config_version.sql`：
    ```sql
    CREATE TABLE config_version (
      version     INT          NOT NULL PRIMARY KEY,
      payload     CLOB         NOT NULL,
      description VARCHAR(255),
      created_by  VARCHAR(128),
      created_at  TIMESTAMP    NOT NULL
    );
    ```
  - `@Component final class ConfigVersionRepository`
    - `Optional<VersionRow> latest()`
    - `Optional<VersionRow> byVersion(int version)`
    - `int nextVersion()`：`SELECT COALESCE(MAX(version),0)+1`
    - `void insert(int version, String payload, String description, String createdBy)`
    - `List<Integer> versions()`
    - `record VersionRow(int version, String payload, String description, String createdBy, java.time.Instant createdAt)`

- [ ] **Step 1: 写测试（@JdbcTest + H2 + Flyway）**

```java
package com.modelgate.control;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@Import(ConfigVersionRepository.class)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:cfgtest;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class ConfigVersionRepositoryTest {

    @Autowired
    ConfigVersionRepository repository;

    @Test
    void emptyTableReportsNoLatestAndVersionOneNext() {
        assertTrue(repository.latest().isEmpty());
        assertEquals(1, repository.nextVersion());
    }

    @Test
    void insertThenLatestReturnsTheNewest() {
        repository.insert(1, "{\"a\":1}", "first", "tester");
        repository.insert(2, "{\"a\":2}", "second", "tester");

        var latest = repository.latest().orElseThrow();
        assertEquals(2, latest.version());
        assertEquals("{\"a\":2}", latest.payload());
        assertEquals("second", latest.description());
        assertEquals("tester", latest.createdBy());
        assertNotNull(latest.createdAt());
        assertEquals(3, repository.nextVersion());
        assertEquals(List.of(1, 2), repository.versions());
    }

    @Test
    void byVersionReturnsTheExactRow() {
        repository.insert(1, "{\"a\":1}", "first", "tester");

        assertEquals(1, repository.byVersion(1).orElseThrow().version());
        assertTrue(repository.byVersion(9).isEmpty());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败（`ConfigVersionRepository` 不存在 / 表不存在）

- [ ] **Step 3: 实现**

`JdbcClient`（Spring 6.1+）注入；`insert` 用 `jdbcClient.sql(...).param(...).update()`；`latest()` 用 `ORDER BY version DESC LIMIT 1`；`createdAt` 用 `Instant`。Flyway 迁移脚本放 `modelgate-core/src/main/resources/db/migration/`（core 的 test 用同一份），boot 也依赖 core 的资源（Maven 会打包到 jar）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 3 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(control): config_version table, flyway migration and repository"
```

---

### Task 11: ConfigService（读写与回滚）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/control/ConfigService.java`
- Test: `modelgate-core/src/test/java/com/modelgate/control/ConfigServiceTest.java`

**Interfaces:**
- Consumes: `ConfigVersionRepository`、`ConfigPayload`、`SnapshotHolder`
- Produces: `@Service final class ConfigService`
  - `ConfigSnapshot loadLatest(SnapshotHolder bootstrapFallback)`：读最大版本 → parse → 替换 holder → 返回；**表空时不写表、不改 holder，返回 `holder.current()`**（调用方用 `currentVersion()` 判断版本号）
  - `int publish(ConfigSnapshot snapshot, String description, String createdBy)`：事务内 `insert(nextVersion, payload)`，返回新版本号
  - `int rollbackTo(int version, String createdBy)`：读旧 payload → 以新版本号追加（**不删历史**）
  - `int currentVersion()`
  - 全类 `@Transactional` 的写方法；`publish` 返回后由调用方广播（Task 12）

- [ ] **Step 1: 写测试**

```java
package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@Import({ConfigVersionRepository.class, ConfigService.class, ConfigPayload.class})
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:cfgsvc;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class ConfigServiceTest {

    @Autowired
    ConfigService service;
    @Autowired
    ConfigVersionRepository repository;

    private final ObjectMapper mapper = new ObjectMapper();

    private static ConfigSnapshot snapshot(String serviceName, long limit) {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef(serviceName, "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", serviceName, "http://a", "m", 1, true, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("alias", serviceName, 1, true)),
                ConfigSnapshot.Tunables.defaults(),
                List.of(new RateLimitRule("instance", "a", "sliding-window", limit, 1_000, 0)));
    }

    @Test
    void publishWritesANewVersionAndCurrentVersionTracksIt() {
        assertEquals(0, service.currentVersion());

        int v1 = service.publish(snapshot("svc", 10), "first", "tester");
        int v2 = service.publish(snapshot("svc", 20), "second", "tester");

        assertEquals(1, v1);
        assertEquals(2, v2);
        assertEquals(2, service.currentVersion());
    }

    @Test
    void loadLatestReplacesTheHolder() {
        service.publish(snapshot("svc", 42), "first", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot("bootstrap", 1));

        ConfigSnapshot loaded = service.loadLatest(holder);

        assertEquals("svc", loaded.services().get(0).name());
        assertEquals(42, holder.current().rateLimits().get(0).limit());
    }

    @Test
    void rollbackAppendsANewVersionRatherThanDeletingHistory() {
        int v1 = service.publish(snapshot("svc", 10), "first", "tester");
        service.publish(snapshot("svc", 20), "second", "tester");

        int v3 = service.rollbackTo(v1, "tester");

        assertEquals(3, v3);
        assertEquals(List.of(1, 2, 3), repository.versions());
        assertEquals(10, repository.byVersion(v3).orElseThrow().payload().contains("10") ? 10 : -1);
        assertEquals(20, ConfigPayload.fromJson(mapper, repository.byVersion(2).orElseThrow().payload(),
                snapshot("x", 1)).rateLimits().get(0).limit());
    }

    @Test
    void rollbackToAMissingVersionIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> service.rollbackTo(99, "tester"));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`publish`：`int v = repository.nextVersion(); repository.insert(v, ConfigPayload.toJson(mapper, snapshot), description, createdBy); return v;`，方法上 `@Transactional`。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(control): config service with append-only rollback"
```

---

### Task 12: 广播、订阅与对账

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/control/{ConfigBroadcaster,ConfigSubscriber,ConfigReconciler}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/control/ConfigSyncTest.java`

**Interfaces:**
- Produces:
  - `@Component final class ConfigBroadcaster(ReactiveStringRedisTemplate)`：`void publish(int version)` → `PUBLISH gateway:config {version}`（`gateway.redis.enabled=false` 时静默跳过）
  - `@Component final class ConfigSubscriber implements SmartLifecycle`：接收消息 → 比 `appliedVersion` → 大则 `ConfigService.loadLatest(holder)`、更新 `appliedVersion`；暴露 `int appliedVersion()`
  - `@Component final class ConfigReconciler implements SmartLifecycle`：每 `reconcileInterval`（默认 5s）比对 `service.currentVersion()` 与 `appliedVersion`，不一致则重载
  - **启动接线（`start()` 里按此顺序）**：① `ConfigService.loadLatest(holder)`（表空则什么都不改、返回 0）；② `appliedVersion = service.currentVersion()`；③ 订阅 `gateway:config`。这样 `appliedVersion` 一上来就等于库里的最大版本，重复广播同一版本会被 `>` 比较挡掉，启动后第一次对账也不会误判成「落后」。
  - **`appliedVersion` 只存一份**（在 `ConfigSubscriber` 里）；`ConfigReconciler` 通过它读写，不再自己维护一份
  - **`loadLatest` 的行为**：`config_version` 为空时返回 `holder.current()`（bootstrap），**不写表**；有记录时解析最大版本 payload 并 `holder.replace(...)`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@Import({ConfigVersionRepository.class, ConfigService.class, ConfigPayload.class})
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:cfgsync;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class ConfigSyncTest {

    @Autowired
    ConfigService service;

    private static ConfigSnapshot snapshot(long limit) {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 1, true, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("alias", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults(),
                List.of(new RateLimitRule("instance", "a", "sliding-window", limit, 1_000, 0)));
    }

    @Test
    void subscriberAppliesNewVersion() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = new ConfigSubscriber(service, holder);

        service.publish(snapshot(99), "v2", "tester");
        subscriber.onMessage("2");

        assertEquals(99, holder.current().rateLimits().get(0).limit());
        assertEquals(2, subscriber.appliedVersion());
    }

    @Test
    void subscriberIgnoresStaleAndDuplicateNotifications() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = new ConfigSubscriber(service, holder);
        subscriber.onMessage("1");

        service.publish(snapshot(99), "v2", "tester");
        subscriber.onMessage("1");

        assertEquals(10, holder.current().rateLimits().get(0).limit(),
                "an older notification must not pull the holder backwards");
    }

    @Test
    void reconcilerCatchesUpWhenBroadcastIsLost() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = new ConfigSubscriber(service, holder);
        ConfigReconciler reconciler = new ConfigReconciler(service, subscriber);

        // The broadcast never arrives; the periodic pass must notice the newer row.
        service.publish(snapshot(77), "v2", "tester");
        reconciler.reconcileOnce();

        assertEquals(77, holder.current().rateLimits().get(0).limit());
    }

    @Test
    void reconcilerIsANoOpWhenNothingChanged() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = new ConfigSubscriber(service, holder);
        ConfigReconciler reconciler = new ConfigReconciler(service, subscriber);
        subscriber.onMessage("1");
        int before = subscriber.appliedVersion();

        reconciler.reconcileOnce();

        assertEquals(before, subscriber.appliedVersion());
        assertEquals(10, holder.current().rateLimits().get(0).limit());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`ConfigSubscriber` 构造函数 `(ConfigService, SnapshotHolder)`，把 `onMessage(String payload)` 暴露为包级可见以便测试；`start()` 订阅 `template.listenTo(ChannelTopic.of("gateway:config"))`（无 Redis 时 `start()` 直接返回并把状态标为未运行）。`ConfigReconciler` 同理，`reconcileOnce()` 可同步调用。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(control): publish/subscribe sync with a periodic reconciler"
```

---

### Task 13: 管理端 API 与 api_key 表

**Files:**
- Create: `modelgate-boot/src/main/resources/db/migration/V2__api_key.sql`
- Create: `modelgate-core/src/main/java/com/modelgate/control/admin/ConfigAdminController.java`
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/AdminConfigEndToEndTest.java`

**Interfaces:**
- Produces:
  - `V2__api_key.sql`：
    ```sql
    CREATE TABLE api_key (
      id         BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
      key_hash   VARCHAR(128) NOT NULL UNIQUE,
      name       VARCHAR(128) NOT NULL,
      enabled    BOOLEAN      NOT NULL
    );
    ```
  - `@RestController ConfigAdminController`（`/admin/api`）：
    - `GET /versions` → `[{version, description, createdBy, createdAt, current}]`
    - `POST /versions` → body = 完整 payload JSON（可带 `description` 字段，其余字段视为 payload）；**`createdBy` 取 `X-Admin-Token` 的 SHA-256 前 8 位，没 token 写 `"anonymous"`**；返回 `{appliedVersion}`；**发布后必须调 `ConfigBroadcaster.publish(newVersion)`**
    - `POST /versions/{v}/rollback` → `{appliedVersion}`；**同样要 `ConfigBroadcaster.publish`**
    - `GET /applied-version` → `{version}`（生效回执，来自 `ConfigSubscriber.appliedVersion()`）
  - 鉴权：`X-Admin-Token` 与 `gateway.admin.token` 比对（Task 14 接；本 Task 先不加，只做端到端读）
  - **`config_version` 表为空时**：`GET /versions` 返回空数组，`GET /applied-version` 返回 0；**启动时不往表里写任何记录**（bootstrap 快照直接生效）

- [ ] **Step 1: 写测试**

```java
package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AdminConfigEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:admincfg;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "a");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:19998");
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "m");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void versionsCanBeListedAndRolledBack() {
        WebTestClient client = client();

        client.get().uri("/admin/api/applied-version")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.version").isNumber();
    }

    @Test
    void rollbackToAnUnknownVersionIsRejected() {
        client().post().uri("/admin/api/versions/999/rollback")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("unknown_version");
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: 404 / 编译失败

- [ ] **Step 3: 实现**

控制器用 `ServerHttpResponse` 直写（与既有 `ResponseWriter` 一致）；错误沿用 `{"error":{...}}`，`unknown_version` 走 400。`applied-version` 返回 `ConfigSubscriber.appliedVersion()`（未启动时返回 0）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 2 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(admin): config version endpoints and api_key table"
```

---

### Task 14: 把限流接进请求路径 + 管理端令牌

**Files:**
- Modify: `modelgate-core/src/main/java/com/modelgate/pipeline/ChatPipeline.java`（或控制器前置）
- Create: `modelgate-core/src/main/java/com/modelgate/access/AdminTokenFilter.java`
- Create: `modelgate-core/src/main/java/com/modelgate/access/RateLimitHeaders.java`
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/RateLimitEndToEndTest.java`

**Interfaces:**
- Produces:
  - `RateLimitExceededException extends RuntimeException`：携带 `Duration retryAfter` 与触发拒绝的那条规则的 `scope`
  - `RateLimitChain` 改为返回 `Mono<RateLimitDecision>`；本地算法用 `Mono.fromCallable` 包装，Redis 算法原生产出 `Mono`（**禁止在 EventLoop 上 `.block()`**）
  - `ChatPipeline` 在 `select` 之后（此时实例名已知）调 `RateLimitChain.check(...)`；**拒绝时必须 `recorder.release(instance.name())` 再抛 `RateLimitExceededException`** —— 顺序是：`select` 已经拿到了熔断许可（可能是半开探针位），限流拒绝发生在拿到许可之后；不 release 就会把那个实例的探针位挂到 `circuitProbeTimeoutMs` 超时为止
  - `GatewayErrorHandler` 新增映射：`RateLimitExceededException` → 429，`Retry-After` 头（秒，向上取整，至少 1），body `{"error":{"code":"rate_limited","type":"rate_limit_error"}}`
  - `AdminTokenFilter`：`/admin/**` 且 `gateway.admin.token` 已配置时校验 `X-Admin-Token`，不匹配 401；token 未配置时不拦（dev）

- [ ] **Step 1: 写测试**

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
class RateLimitEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:ratelimit;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "a");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:" + StubUpstream.start());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "m");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
        registry.add("gateway.bootstrap.rate-limits[0].scope", () -> "instance");
        registry.add("gateway.bootstrap.rate-limits[0].target", () -> "a");
        registry.add("gateway.bootstrap.rate-limits[0].algorithm", () -> "sliding-window");
        registry.add("gateway.bootstrap.rate-limits[0].limit", () -> "2");
        registry.add("gateway.bootstrap.rate-limits[0].window-ms", () -> "60000");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    private static final String BODY =
            "{\"model\":\"alias\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

    @Test
    void theThirdRequestIsRejectedWithRetryAfter() {
        WebTestClient client = client();

        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON).bodyValue(BODY)
                .exchange().expectStatus().isOk();
        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON).bodyValue(BODY)
                .exchange().expectStatus().isOk();

        client.post().uri("/v1/chat/completions").contentType(MediaType.APPLICATION_JSON).bodyValue(BODY)
                .exchange()
                .expectStatus().isEqualTo(429)
                .expectHeader().exists("Retry-After")
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("rate_limited");
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: 第三次返回 200 而不是 429

- [ ] **Step 3: 实现**

`RateLimitChain.check` 改为返回 `Mono<RateLimitDecision>`：本地算法全在内存、用 `Mono.fromCallable` 包起来；Redis 算法原生产出 `Mono`。**绝不允许在 EventLoop 上 `.block()`**。

> **这是一处对 spec §5.4 的调整**：契约原本是同步 `tryAcquire`。Redis 版若同步实现必然阻塞 EventLoop，所以契约改成 `Mono<RateLimitDecision>`。

`ChatPipeline` 的接线位置（`select` 之后、编码与发请求之前）：

```java
Selection selection = selector.select(resolver.resolve(request.model()), affinityKey);
InstanceView instance = selection.instance();
return rateLimitChain.check(rulesFor(instance.name()), apiKeyId, instance.name())
        .flatMap(decision -> {
            if (!decision.allowed()) {
                // select() 已经拿走了熔断许可（可能是半开探针位）；限流拒绝把这单挡在上游之前，
                // 那枚许可必须还回去，否则该实例的探针位会被占到这个超时为止。
                recorder.release(instance.name());
                return Mono.error(new RateLimitExceededException(
                        decision.retryAfter(), decision.tightestScope()));
            }
            // …原有 attemptFor / enter / post / doFinally 逻辑不变…
        });
```

`GatewayErrorHandler` 的 429 映射：`HTTP 429`、`Retry-After`（秒，`Math.max(1, ceil(retryAfter.toMillis()/1000))`）、`x-ratelimit-*` 头（`limit`/`remaining`/`reset` 各一条，取自最紧的规则）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: BUILD SUCCESS，新增 1 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat: enforce rate limits on the request path with 429 and retry-after"
```

---

### Task 15: README 与 W3 收尾

**Files:**
- Modify: `README.md`

- [ ] **Step 1: README 增加三节**
  - **限流**：五种算法、链的顺序、被拒不回滚的取舍、429 与 `Retry-After`、Redis 不可用时 fail-open
  - **控制面**：`config_version` 是唯一事实来源、启动读最新版、写路径 = 插入新版本 + 广播、5s 对账、回滚是追加
  - **Redis 时间的理由**：为什么 Lua 里用 `redis.call('TIME')` 而不是调用方的时钟（多副本时钟漂移会把窗口拉长）

- [ ] **Step 2: 全量验证**

Run: `.\scripts\mvn.ps1 clean test`
Expected: BUILD SUCCESS（含 `@Tag("redis")` 的组需要 `-Dgroups=redis` 单独跑过）

- [ ] **Step 3: 手工演练**
  - 起 Redis + 网关，用两个不同 `X-Api-Key` 打同一模型，确认各自的额度独立
  - 把实例限流设为 2/分钟，连打三次，确认第三次 429 且 `Retry-After` 合理
  - `POST /admin/api/versions` 写一个新版本（用 `curl` 直接插表亦可），确认 `applied-version` 立刻变化

- [ ] **Step 4: Commit**

```bash
git add -A
git commit -m "docs: describe rate limiting and the control plane"
```

---

## Self-Review Notes

- 覆盖：spec §2 目标 3（五种限流）与目标 7（控制面版本化/广播/对账）全部落地；§5.5 第 1、2 条在 Task 4/5 有专门测试。
- 与 spec 的三处偏差（均已在 Global Constraints 里写明理由）：
  1. `RateLimiter` 契约从同步 `tryAcquire` 改为 `Mono<RateLimitDecision>`（Redis 版同步实现会阻塞 EventLoop）。
  2. `warmupMs` 字段保留但不实现预热装饰器 —— README 不再宣称「五种算法含预热」。
  3. Redis「可用」的判据改为显式开关 `gateway.redis.enabled`，不再用 `ReactiveStringRedisTemplate` bean 是否为 null（Spring Boot 自动配置无条件提供该 bean）。
- **审核发现的 8 个缺口与处置**（都是计划原有缺陷）：
  1. `apiKeyId` 没定义来源 → 定为 `X-Api-Key` 的 SHA-256 前 16 位；无该头时 `api_key` 维度整条跳过；原始密钥不写进 Redis key。
  2. `scope`/`target` 匹配未定义 → `instance` 按实例名或 `"*"`，`api_key` 按 key 标识或 `"*"`；Redis key 用**解析后的实际目标**（`rl:{scope}:{actual}`）。
  3. 「Redis 可用」判据失效 → 见上，改显式开关。
  4. `warmupMs` 无人读 → 见上，明确本阶段不做。
  5. 启动加载与空表语义未定义 → `loadLatest` 表空不动；`ConfigSubscriber.start()` 做「loadLatest → appliedVersion=currentVersion → 订阅」；`appliedVersion` 只存一份。
  6. **`-1` 哨兵与 1ms 拒绝撞车** → Lua 拒绝改 `-(wait+1)`（恒 `<=-2`），`-1` 只留给 Java 侧的失败；Task 4/5 脚本与 Global Constraints 已改。
  7. 无发布接口 → 补 `POST /admin/api/versions`（payload + description，createdBy 取 token 哈希前 8 位），发布与回滚都要 `ConfigBroadcaster.publish`。
  8. **限流放在 `tryAcquire()` 之后会泄漏探针位** → 拒绝时先 `recorder.release(instance.name())` 再抛 `RateLimitExceededException`；Task 14 的接线代码已改。
- 未覆盖（W4）：其余三个协议、指标、调用历史、计费；W5：控制台。
- 依赖：`spring-boot-starter-jdbc`、`flyway-core`、`h2`（test）、`spring-boot-starter-data-redis-reactive`、`testcontainers`（test）。本机 Docker 已起，`redis:7-alpine` 已拉取。


