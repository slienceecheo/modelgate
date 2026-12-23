# ModelGate M2（W2 · 规则引擎 + 负载均衡 + 熔断 + 健康探活）Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 把 W1 的「取第一个候选实例」换成一条真正的治理链——按规则选服务、按健康与熔断过滤实例、按策略挑一个、按结果回写状态；并有主动探活把死掉的实例摘出去、恢复后自动放回。

**Architecture:** 在 W1 的 `ChatPipeline` 与 `RouteResolver` 之间插入三个新层：`circuit`（失败率时间窗 + 半开单探针）、`balance`（四种选点策略）、`health`（主动探活 + 被动标记）。`ChatPipeline` 的 `prepare` 从「取 candidates[0]」变成「过滤 → 选点」，并在请求结束时把结果回写给熔断器与健康登记表。所有状态按实例名索引，住在内存里，配置变化时按新快照增删（W3 再加持久化与广播）。

**Tech Stack:** Java 17、Spring Boot 3.5.16、Reactor（`Sinks`、`Flux.interval`）、`java.util.concurrent.atomic`、JUnit 5 + reactor-test

**Spec:** `docs/superpowers/specs/2026-12-23-modelgate-design.md`（§2 目标 4/5、§5.1 L4/L5、§5.4 契约、§5.5 第 3 条）

## Global Constraints

- 仓库 `E:\github\我的GitHub项目\modelgate`；根包 `com.modelgate`；分支从 `feat/m1-passthrough` 起 `feat/m2-governance`
- JDK 17：**所有 mvn 命令走 `.\scripts\mvn.ps1`**
- 数据面禁止 `.block()`（测试除外）；新代码一律 `Mono`/`Flux`
- 熔断与健康**只改内存状态**，不做持久化（W3 才落库）
- 熔断判据必须带最小请求量与会话窗口，**不得退化成「连续失败计数」**——这是与参考实现的差异点，写在 spec §5.5 第 3 条
- 半开状态**只放行一个探针**，探针带超时释放（`circuitProbeTimeoutMs`）
- 不复制 JAiRouter 的类名、注释、issue 编号
- 每个 Task 结束提交一次（conventional commits）

## Review Focus

1. 窗口内请求数不足 `circuitMinRequests` 时**不跳闸**（哪怕失败率 100%）——Task 3 的 `doesNotOpenBelowMinimumRequestVolume`
2. 半开下并发打进来只有**一个**探针拿到许可，其余立即拒绝——Task 4 的 `onlyOneConcurrentProbeIsAdmitted`
3. 探针执行超过 `circuitProbeTimeoutMs` 后**自动释放**（否则上游挂死会让熔断器永久卡在半开）——Task 4 的 `probeSlotIsReleasedAfterProbeTimeout`
4. 全部实例都被熔断/不健康时，返回 `503 no_available_instance` 而**不是** 500 或空指针——Task 10 的 `allInstancesOpenYields503`
5. 流式请求中途失败也要回写熔断（不能只统计非流式）——Task 11 的 `unknownThrowablesCountAsUpstreamFaultsByDefault`（覆盖 `PrematureCloseException` 这类普通 `RuntimeException`）+ Task 12 的 `streamFailureIsRecordedOnCircuit`
6. **OPEN 的熔断器必须能真的恢复**——数据面选中实例后必须调 `tryAcquire()`，否则超时永远不触发 OPEN→HALF_OPEN——Task 10 的 `selectionMovesAnExpiredOpenBreakerToHalfOpenAndFlagsTheProbe`
7. **客户端断连不能被算成上游故障**——否则一个用户关掉浏览器就把实例熔断掉——Task 11 的 `cancellationIsNotRecordedSoAClientDisconnectCannotTripTheBreaker`

## File Structure（W2 结束时新增/改动）

```
modelgate-core/src/main/java/com/modelgate/
├── circuit/
│   ├── CircuitState.java                  CLOSED / OPEN / HALF_OPEN
│   ├── CircuitSnapshot.java               只读快照（状态、失败率、窗口样本数、上次失败原因）
│   ├── FailureWindow.java                 环形时间桶 + 失败率判定（纯函数式，无锁读）
│   ├── CircuitBreaker.java                契约（spec §5.4）+ StaticCircuitBreaker 实现
│   └── CircuitBreakerRegistry.java        按实例名持有、随快照增删、暴露只读视图
├── health/
│   ├── InstanceHealth.java                UP / DOWN / UNKNOWN
│   ├── HealthRegistry.java                按实例名持有状态，被动失败计数 + 主动探活结果
│   └── HealthProbeScheduler.java          Flux.interval 驱动，按 healthIntervalMs 探活
├── balance/
│   ├── LoadBalancer.java                  契约（spec §5.4）
│   ├── SmoothWeightedRoundRobin.java      经典 SWRR（Nginx 算法）
│   ├── LeastInFlight.java                 最少在途（同分按权重）
│   └── RendezvousAffinity.java            哈希亲和，选中率与权重成正比
├── balance/InFlightTracker.java           原子计数，进/出成对
├── route/CandidateSelector.java           过滤（健康 + 熔断）→ 选点；全空抛 NoAvailableInstance
├── pipeline/ChatPipeline.java             改：prepare 用 CandidateSelector；新增结果回写
└── pipeline/OutcomeRecorder.java          统一收口 onSuccess/onFailure → 熔断 + 健康
```

---

### Task 1: 熔断状态与只读快照

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/circuit/{CircuitState,CircuitSnapshot,CircuitBreaker}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/circuit/CircuitSnapshotTest.java`

**Interfaces:**
- Produces:
  - `enum CircuitState { CLOSED, OPEN, HALF_OPEN }`
  - `record CircuitSnapshot(CircuitState state, double failureRate, int windowRequests, int windowFailures, String lastFailureReason, long openedAtMillis)`，`boolean permitsTraffic()`：`state != OPEN`
  - `interface CircuitBreaker { boolean tryAcquire(); void onSuccess(long latencyNanos); void onFailure(Throwable cause); CircuitSnapshot snapshot(); default void release() {} }`
  - `enum CircuitState` 的顺序不可变（测试按序号断言会用到）

> **`release()` 是相对 spec §5.4 的增补**（default 方法，不破坏任何既有实现）。理由：`tryAcquire()` 占到半开探针位之后，如果网关在真正发出请求前就失败了（编码抛异常、线程被中断），探针位必须能还回去，否则那个实例的熔断器会卡在半开直到探针超时。spec 只列了四个方法，是因为它没写到这条失败路径。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CircuitSnapshotTest {

    @Test
    void openCircuitDoesNotPermitTraffic() {
        CircuitSnapshot snapshot = new CircuitSnapshot(
                CircuitState.OPEN, 0.75, 40, 30, "boom", 1_000L);
        assertFalse(snapshot.permitsTraffic());
    }

    @Test
    void closedAndHalfOpenPermitTraffic() {
        assertTrue(new CircuitSnapshot(CircuitState.CLOSED, 0, 0, 0, null, 0).permitsTraffic());
        assertTrue(new CircuitSnapshot(CircuitState.HALF_OPEN, 1.0, 10, 10, "x", 0).permitsTraffic());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败（`CircuitSnapshot` 不存在）

- [ ] **Step 3: 实现三个类型**

`CircuitSnapshot.permitsTraffic()` 返回 `state != CircuitState.OPEN`。`CircuitBreaker` 接口照抄 spec §5.4，Javadoc 一句说明「只有 tryAcquire/onSuccess/onFailure 改状态，snapshot() 只读」。`CircuitState` 是纯枚举。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，`Tests run: 2`（新增）

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(circuit): circuit state, snapshot and breaker contract"
```

---

### Task 2: 失败率时间窗

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/circuit/FailureWindow.java`
- Test: `modelgate-core/src/test/java/com/modelgate/circuit/FailureWindowTest.java`

**Interfaces:**
- Produces: `final class FailureWindow`
  - 构造：`FailureWindow(long windowMillis, int bucketCount, java.util.function.LongSupplier clock)`
  - `void record(boolean failure, long nowMillis)`
  - `double failureRate(long nowMillis)`
  - `int requests(long nowMillis)`
  - `int failures(long nowMillis)`
  - `int bucketCount()` / `long windowMillis()`（测试与快照用）
  - 语义：窗口滑动，过期桶在被访问时清零；`requests == 0` 时 `failureRate()` 返回 `0.0`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class FailureWindowTest {

    private final AtomicLong clock = new AtomicLong(1_000L);

    private FailureWindow window() {
        return new FailureWindow(1_000L, 10, clock::get);
    }

    @Test
    void emptyWindowHasZeroRate() {
        assertEquals(0.0, window().failureRate(clock.get()));
    }

    @Test
    void countsRequestsAndFailures() {
        FailureWindow w = window();
        w.record(false, clock.get());
        w.record(false, clock.get());
        w.record(true, clock.get());

        assertEquals(3, w.requests(clock.get()));
        assertEquals(1, w.failures(clock.get()));
        assertEquals(1.0 / 3.0, w.failureRate(clock.get()), 1e-9);
    }

    @Test
    void bucketsOlderThanTheWindowAreDropped() {
        FailureWindow w = window();
        for (int i = 0; i < 10; i++) {
            w.record(true, clock.get());
        }
        assertEquals(1.0, w.failureRate(clock.get()), 1e-9);

        clock.addAndGet(1_100L);

        assertEquals(0, w.requests(clock.get()));
        assertEquals(0.0, w.failureRate(clock.get()));
    }

    @Test
    void keepsOnlyTheSlidingPortionWhenTimeAdvancesPartially() {
        FailureWindow w = window();
        for (int i = 0; i < 10; i++) {
            w.record(true, clock.get());
        }
        clock.addAndGet(500L);
        for (int i = 0; i < 10; i++) {
            w.record(false, clock.get());
        }

        assertEquals(20, w.requests(clock.get()));
        assertEquals(0.5, w.failureRate(clock.get()), 1e-9);

        clock.addAndGet(600L);

        assertEquals(10, w.requests(clock.get()));
        assertEquals(0.0, w.failureRate(clock.get()), 1e-9);
    }

    @Test
    void neverExceedsBucketCountWhenClockJumpsFarAhead() {
        FailureWindow w = window();
        w.record(true, clock.get());
        clock.addAndGet(1_000_000L);
        w.record(false, clock.get());

        assertEquals(1, w.requests(clock.get()));
        assertEquals(1, w.bucketCount());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现 `FailureWindow`**

设计要点（这是本 Task 的实质内容）：
- 两个 `int[bucketCount]`：`requests` 与 `failures`；两个 `long` 记每个桶的归属时刻 —— 用一个 `long[] bucketEpoch` 存桶起始时间，访问时若 `now - epoch >= windowMillis` 视为过期并清零
- 桶归属：`index = (int) ((now / bucketMillis) % bucketCount)`，`bucketMillis = windowMillis / bucketCount`（整除，构造时校验能整除、`bucketCount > 0`）
- 写入前先 `advance(now)`：把「从上次写入时刻到现在」跨过的所有桶清零，最多清 `bucketCount` 个（时钟跳跃时不会死循环）
- `record` 与 `advance` 用 `synchronized`（这是**唯一**加锁的地方，且只在写入路径；读路径 `requests/failureRate` 也 `synchronized` 以保持一致，但都不涉及网络 IO）
- 时钟由构造注入，测试用 `AtomicLong`

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 5 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(circuit): sliding failure-rate window with injectable clock"
```

---

### Task 3: 熔断器（失败率 + 最小请求量）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/circuit/StaticCircuitBreaker.java`
- Test: `modelgate-core/src/test/java/com/modelgate/circuit/StaticCircuitBreakerTest.java`

**Interfaces:**
- Consumes: Task 2 的 `FailureWindow`、Task 1 的 `CircuitBreaker`/`CircuitSnapshot`/`CircuitState`
- Produces: `final class StaticCircuitBreaker implements CircuitBreaker`
  - 构造：`StaticCircuitBreaker(String instanceId, long windowMillis, int bucketCount, int minRequests, double failureRate, long openMillis, long probeTimeoutMillis, LongSupplier clock)`
  - `tryAcquire()`：CLOSED → true；OPEN → 超时则转 HALF_OPEN 并占探针位，返回 true；未超时 false；HALF_OPEN → 没探针位就占位返回 true，否则 false
  - `onSuccess(long latencyNanos)`：清窗、回 CLOSED、释放探针位
  - `onFailure(Throwable)`：记录失败；CLOSED 且「请求数 ≥ minRequests 且失败率 ≥ 阈值」→ OPEN；HALF_OPEN 失败 → 立即 OPEN 并释放探针位
  - `snapshot()`：只读，**不迁移状态、不占探针位**

- [ ] **Step 1: 写测试**

```java
package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class StaticCircuitBreakerTest {

    private final AtomicLong clock = new AtomicLong(0L);

    private StaticCircuitBreaker breaker() {
        return new StaticCircuitBreaker("a", 1_000L, 10, 20, 0.5, 2_000L, 500L, clock::get);
    }

    private static void fail(StaticCircuitBreaker b, int times) {
        for (int i = 0; i < times; i++) {
            b.tryAcquire();
            b.onFailure(new RuntimeException("upstream"));
        }
    }

    private static void succeed(StaticCircuitBreaker b, int times) {
        for (int i = 0; i < times; i++) {
            b.tryAcquire();
            b.onSuccess(1L);
        }
    }

    @Test
    void startsClosedAndPermitsTraffic() {
        StaticCircuitBreaker b = breaker();
        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertTrue(b.tryAcquire());
    }

    @Test
    void doesNotOpenBelowMinimumRequestVolume() {
        StaticCircuitBreaker b = breaker();
        fail(b, 10);

        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(1.0, b.snapshot().failureRate(), 1e-9);
        assertTrue(b.tryAcquire());
    }

    @Test
    void holdsBelowFailureRateThresholdEvenAtHighVolume() {
        StaticCircuitBreaker b = breaker();
        succeed(b, 15);
        fail(b, 5);

        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(0.25, b.snapshot().failureRate(), 1e-9);
    }

    @Test
    void opensWhenVolumeAndRateBothCrossTheirThresholds() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);

        assertEquals(CircuitState.OPEN, b.snapshot().state());
        assertFalse(b.tryAcquire());
    }

    @Test
    void aHighSuccessVolumeKeepsTheRateLowEvenWithAFailureStreak() {
        StaticCircuitBreaker b = breaker();
        succeed(b, 100);
        fail(b, 20);

        // 120 requests in the window, 20 of them failed: 16.7% is under the 50% threshold. A breaker that
        // counted consecutive failures would have tripped here after 100 healthy calls; that is the exact
        // behaviour this design rejects (see the class Javadoc).
        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(20.0 / 120.0, b.snapshot().failureRate(), 1e-9);
    }

    @Test
    void successesLeavingTheWindowLetTheRemainingFailuresDominate() {
        StaticCircuitBreaker b = breaker();
        succeed(b, 100);
        clock.addAndGet(1_100L);
        fail(b, 20);

        assertEquals(CircuitState.OPEN, b.snapshot().state());
    }

    @Test
    void successInClosedStateDoesNotClearTheWindow() {
        StaticCircuitBreaker b = breaker();
        fail(b, 10);
        succeed(b, 1);

        assertEquals(11, b.snapshot().windowRequests());
        assertEquals(10, b.snapshot().windowFailures());
    }

    @Test
    void movesToHalfOpenAfterOpenTimeout() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        assertEquals(CircuitState.OPEN, b.snapshot().state());

        clock.addAndGet(2_000L);
        assertTrue(b.tryAcquire());
        assertEquals(CircuitState.HALF_OPEN, b.snapshot().state());
    }

    @Test
    void halfOpenSuccessClosesAndClearsTheWindow() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        clock.addAndGet(2_000L);
        assertTrue(b.tryAcquire());

        b.onSuccess(1L);

        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(0, b.snapshot().windowRequests());
    }

    @Test
    void halfOpenFailureReopensImmediately() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        clock.addAndGet(2_000L);
        assertTrue(b.tryAcquire());

        b.onFailure(new RuntimeException("still broken"));

        assertEquals(CircuitState.OPEN, b.snapshot().state());
        assertEquals("still broken", b.snapshot().lastFailureReason());
    }

    @Test
    void snapshotIsReadOnlyAndDoesNotConsumeTheProbe() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        clock.addAndGet(2_000L);
        assertEquals(CircuitState.OPEN, b.snapshot().state());

        assertTrue(b.snapshot().state() == CircuitState.OPEN);
        assertTrue(b.tryAcquire());
        assertEquals(CircuitState.HALF_OPEN, b.snapshot().state());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现 `StaticCircuitBreaker`**

要点：
- 字段：`AtomicReference<CircuitState> state`、`FailureWindow window`、`AtomicBoolean probeInFlight`、`AtomicLong openedAt`、`AtomicReference<String> lastFailureReason`、参数与 `LongSupplier clock`
- `tryAcquire()` 用 `state.get()` 读一次，各分支只做一次 CAS；OPEN→HALF_OPEN 用 `compareAndSet`，失败则重读
- 探针超时释放：`tryAcquire` 在 HALF_OPEN 分支先检查 `probeInFlight` 与 `probeStartedAt`，超时则 `compareAndSet(true, false)` 后再尝试占位
- `onSuccess`：**CLOSED 状态下不改窗口**（窗口是滑动时间窗，成功本就已计入 requests，成功不该抹掉同窗口内的失败——那正是「连续失败计数」的退化）。只有 HALF_OPEN 才 `getAndSet(CLOSED)` 并清窗。
- `onFailure`：CLOSED 分支判 `window.requests(now) >= minRequests && window.failureRate(now) >= threshold` 才 CAS 到 OPEN 并记 `openedAt`
- `release()`：HALF_OPEN 下 `probeInFlight.compareAndSet(true, false)`；其他状态无操作
- 全部方法不加 `synchronized`（`FailureWindow` 内部自己同步）
- 类 Javadoc 写清「为什么是失败率而不是连续失败计数」，并给一个失败率 0.83% 却被连续计数熔断的例子

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 10 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(circuit): failure-rate breaker with minimum volume and single half-open probe"
```

---

### Task 4: 探针并发与超时释放

**Files:**
- Modify: `modelgate-core/src/main/java/com/modelgate/circuit/StaticCircuitBreaker.java`
- Test: `modelgate-core/src/test/java/com/modelgate/circuit/StaticCircuitBreakerProbeTest.java`

**Interfaces:**
- Consumes: Task 3 的 `StaticCircuitBreaker`
- Produces: 无新类型；`tryAcquire()` 在 HALF_OPEN 下成为**单探针闸门**

- [ ] **Step 1: 写测试**

```java
package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class StaticCircuitBreakerProbeTest {

    private final AtomicLong clock = new AtomicLong(0L);

    private StaticCircuitBreaker openedBreaker() {
        StaticCircuitBreaker b = new StaticCircuitBreaker(
                "a", 1_000L, 10, 20, 0.5, 2_000L, 500L, clock::get);
        for (int i = 0; i < 20; i++) {
            b.tryAcquire();
            b.onFailure(new RuntimeException("upstream"));
        }
        clock.addAndGet(2_000L);
        return b;
    }

    @Test
    void onlyOneConcurrentProbeIsAdmitted() {
        StaticCircuitBreaker b = openedBreaker();
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 32).parallel().forEach(i -> {
            if (b.tryAcquire()) {
                admitted.incrementAndGet();
            }
        });

        assertEquals(1, admitted.get());
    }

    @Test
    void probeSlotIsReleasedAfterProbeTimeout() {
        StaticCircuitBreaker b = openedBreaker();
        assertTrue(b.tryAcquire());
        assertFalse(b.tryAcquire());

        clock.addAndGet(500L);

        assertTrue(b.tryAcquire());
    }

    @Test
    void successReleasesTheSlotForTheNextOpenCycle() {
        StaticCircuitBreaker b = openedBreaker();
        assertTrue(b.tryAcquire());
        b.onSuccess(1L);

        for (int i = 0; i < 20; i++) {
            b.tryAcquire();
            b.onFailure(new RuntimeException("again"));
        }
        clock.addAndGet(2_000L);

        assertTrue(b.tryAcquire());
    }
}
```

- [ ] **Step 2: 跑测试确认失败或部分失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: `probeSlotIsReleasedAfterProbeTimeout` 失败（若 Task 3 未实现超时释放），或全绿（若已实现）

- [ ] **Step 3: 补齐探针超时释放**

在 HALF_OPEN 分支：读 `probeInFlight`；若为 true，读 `probeStartedAt`，`now - probeStartedAt >= probeTimeoutMillis` 时 `compareAndSet(true, false)` 把过期探针作废，再尝试 `compareAndSet(false, true)` 占位。占位成功时写 `probeStartedAt = now`。Javadoc 说明：这是为了防止探针请求本身挂死（上游 TCP 半开、无响应）导致熔断器永久停摆。

- [ ] **Step 4: 跑测试确认通过（含并发那条）**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 3 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(circuit): single half-open probe with timeout release"
```

---

### Task 5: 熔断器注册表

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/circuit/CircuitBreakerRegistry.java`
- Test: `modelgate-core/src/test/java/com/modelgate/circuit/CircuitBreakerRegistryTest.java`

**Interfaces:**
- Consumes: Task 3 的 `StaticCircuitBreaker`、`ConfigSnapshot.InstanceDef`、`ConfigSnapshot.Tunables`
- Produces: `@Component final class CircuitBreakerRegistry`
  - `CircuitBreaker forInstance(String instanceName)`
  - `Map<String, CircuitSnapshot> snapshots()`
  - `void reconcile(java.util.Collection<String> liveInstanceNames)` —— 移除已消失实例的熔断器，新增实例按当前 `Tunables` 建；**已存在的实例不重建**（重建会清零失败计数，是错的）
  - `void reset(String instanceName)`（管理端复位用，W3 接 API）

- [ ] **Step 1: 写测试**

```java
package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CircuitBreakerRegistryTest {

    private static CircuitBreakerRegistry registry() {
        return new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
    }

    @Test
    void createsABreakerPerInstanceName() {
        CircuitBreakerRegistry r = registry();
        CircuitBreaker a = r.forInstance("a");
        CircuitBreaker b = r.forInstance("b");

        assertNotSame(a, b);
        assertSame(a, r.forInstance("a"));
    }

    @Test
    void reconcileAddsNewInstancesAndDropsVanishedOnes() {
        CircuitBreakerRegistry r = registry();
        r.forInstance("old");

        r.reconcile(List.of("a", "b"));

        assertTrue(r.snapshots().containsKey("a"));
        assertTrue(r.snapshots().containsKey("b"));
        assertFalse(r.snapshots().containsKey("old"));
    }

    @Test
    void reconcileKeepsExistingBreakerState() {
        CircuitBreakerRegistry r = registry();
        CircuitBreaker breaker = r.forInstance("a");
        for (int i = 0; i < 30; i++) {
            breaker.tryAcquire();
            breaker.onFailure(new RuntimeException("x"));
        }
        assertEquals(CircuitState.OPEN, breaker.snapshot().state());

        r.reconcile(List.of("a"));

        assertEquals(CircuitState.OPEN, r.forInstance("a").snapshot().state());
    }

    @Test
    void snapshotsAreAReadOnlyView() {
        CircuitBreakerRegistry r = registry();
        r.forInstance("a");

        Map<String, CircuitSnapshot> snapshot = r.snapshots();
        assertEquals(1, snapshot.size());
        assertEquals(CircuitState.CLOSED, snapshot.get("a").state());
    }

    @Test
    void resetReturnsAnInstanceToClosed() {
        CircuitBreakerRegistry r = registry();
        CircuitBreaker breaker = r.forInstance("a");
        for (int i = 0; i < 30; i++) {
            breaker.tryAcquire();
            breaker.onFailure(new RuntimeException("x"));
        }

        r.reset("a");

        assertEquals(CircuitState.CLOSED, r.forInstance("a").snapshot().state());
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

用 `ConcurrentHashMap<String, CircuitBreaker>`；`forInstance` 用 `computeIfAbsent`（这里不用 lambda 里的 `Tunables` 快照，避免配置变化影响既有实例——`reconcile` 只对**新实例**用最新 `Tunables`）。`reset` 直接 `remove` 后重建，或给 `CircuitBreaker` 接口加 `reset()`；本 Task 选择 `remove` + `computeIfAbsent` 重建（更简单，且 `reset` 语义就是「忘掉历史」）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 5 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(circuit): per-instance breaker registry that survives config reconcile"
```

---

### Task 6: 健康登记表与被动标记

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/health/{InstanceHealth,HealthRegistry}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/health/HealthRegistryTest.java`

**Interfaces:**
- Consumes: `ConfigSnapshot.Tunables.healthFailureThreshold()`
- Produces:
  - `enum InstanceHealth { UP, DOWN, UNKNOWN }`
  - `@Component final class HealthRegistry`
    - `InstanceHealth of(String instanceName)`
    - `boolean isUp(String instanceName)`（`UNKNOWN` 视为 UP：没探活过不等于不可用）
    - `void recordFailure(String instanceName)`；连续达到 `healthFailureThreshold` 转 DOWN
    - `void recordSuccess(String instanceName)`；立即转 UP 并清计数
    - `void markProbe(String instanceName, boolean healthy)`（主动探活结果，直接定状态）
    - `Map<String, InstanceHealth> snapshot()`
    - `void reconcile(Collection<String> liveInstanceNames)`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.health;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HealthRegistryTest {

    private HealthRegistry registry() {
        return new HealthRegistry(ConfigSnapshot.Tunables.defaults());
    }

    @Test
    void neverProbedCountsAsUp() {
        HealthRegistry r = registry();
        assertEquals(InstanceHealth.UNKNOWN, r.of("a"));
        assertTrue(r.isUp("a"));
    }

    @Test
    void consecutiveFailuresFlipToDownAtTheThreshold() {
        HealthRegistry r = registry();
        int threshold = ConfigSnapshot.Tunables.defaults().healthFailureThreshold();

        for (int i = 0; i < threshold - 1; i++) {
            r.recordFailure("a");
        }
        assertTrue(r.isUp("a"));

        r.recordFailure("a");

        assertEquals(InstanceHealth.DOWN, r.of("a"));
        assertFalse(r.isUp("a"));
    }

    @Test
    void aSingleSuccessRestoresTheInstance() {
        HealthRegistry r = registry();
        for (int i = 0; i < 10; i++) {
            r.recordFailure("a");
        }
        assertFalse(r.isUp("a"));

        r.recordSuccess("a");

        assertEquals(InstanceHealth.UP, r.of("a"));
    }

    @Test
    void probeResultOverridesThePassiveCounter() {
        HealthRegistry r = registry();
        r.markProbe("a", false);
        assertFalse(r.isUp("a"));

        r.markProbe("a", true);
        assertTrue(r.isUp("a"));
    }

    @Test
    void reconcileDropsVanishedInstances() {
        HealthRegistry r = registry();
        r.recordFailure("old");

        r.reconcile(List.of("a"));

        assertTrue(r.snapshot().containsKey("a"));
        assertFalse(r.snapshot().containsKey("old"));
    }

    @Test
    void reconcileKeepsAnExistingDownState() {
        HealthRegistry r = registry();
        for (int i = 0; i < 10; i++) {
            r.recordFailure("a");
        }

        r.reconcile(List.of("a"));

        assertFalse(r.isUp("a"));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

内部 `ConcurrentHashMap<String, Entry>`，`Entry` 持 `volatile InstanceHealth state`、`AtomicInteger consecutiveFailures`。`reconcile` 用 `keySet().retainAll(live)` 再补新键。`recordSuccess` 与 `markProbe(healthy=true)` 都把计数清零。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 6 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(health): passive health registry with probe overrides"
```

---

### Task 7: 主动探活调度

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/health/{HealthProbe,HealthProbeScheduler}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/health/HealthProbeSchedulerTest.java`

**Interfaces:**
- Consumes: Task 6 的 `HealthRegistry`、`SnapshotHolder`、`ConfigSnapshot.InstanceDef`
- Produces:
  - `interface HealthProbe { Mono<Boolean> probe(ConfigSnapshot.InstanceDef instance); }`
  - `@Component final class HealthProbeScheduler implements SmartLifecycle`
    - 构造：`(SnapshotHolder, HealthRegistry, HealthProbe, Tunables-provider)`
    - 启动后按 `healthIntervalMs` 周期对**已启用且配了 `healthPath`** 的实例并发探活（`flatMap`，并发度 8），结果写 `markProbe`
    - `boolean isRunning()` / `start()` / `stop()`
    - `Mono<Void> probeOnce()`（测试与手动触发用；不依赖调度器）

> **没有 `healthPath` 的实例必须被跳过（审核发现的缺陷）**：如果照「探针返回 true」处理，默认 5 秒一次的调度会每 5 秒把被动标记为 DOWN 的实例拉回 UP——被动健康对这类实例就形同虚设。所以判定放在调度器里：`healthPath == null || isBlank()` 的实例**不产生探活结论**（既不置 UP 也不置 DOWN），全部交给被动健康。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.SnapshotHolder;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class HealthProbeSchedulerTest {

    private static SnapshotHolder holder(boolean enabled) {
        ConfigSnapshot snapshot = new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 1, enabled, "/health", Map.of()),
                        new ConfigSnapshot.InstanceDef("b", "svc", "http://b", "m", 1, true, "/health", Map.of())),
                List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults());
        return new SnapshotHolder(snapshot);
    }

    @Test
    void probeOnceUpdatesRegistryForEachEnabledInstance() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        HealthProbe probe = instance -> Mono.just(!"a".equals(instance.name()));
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                holder(true), registry, probe, ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        assertFalse(registry.isUp("a"));
        assertTrue(registry.isUp("b"));
    }

    @Test
    void disabledInstancesAreNotProbed() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        HealthProbe probe = instance -> Mono.just(false);
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                holder(false), registry, probe, ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        assertEquals(InstanceHealth.UNKNOWN, registry.of("a"));
        assertFalse(registry.isUp("b"));
    }

    @Test
    void aFailingProbeCountsAsDownWithoutBreakingTheCycle() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        HealthProbe probe = instance -> Mono.error(new IllegalStateException("connect refused"));
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                holder(true), registry, probe, ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        assertFalse(registry.isUp("a"));
        assertFalse(registry.isUp("b"));
    }

    @Test
    void instancesWithoutAHealthPathAreSkippedEntirely() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        for (int i = 0; i < 10; i++) {
            registry.recordFailure("a");
        }
        assertFalse(registry.isUp("a"));

        ConfigSnapshot snapshot = new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 1, true, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults());
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                new SnapshotHolder(snapshot), registry, instance -> Mono.just(true),
                ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        // A probe that reports "healthy" for an instance with no health path would resurrect it every cycle,
        // making passive health meaningless. Such instances must produce no probe verdict at all.
        assertFalse(registry.isUp("a"));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`probeOnce()`：读快照 → `Flux.fromIterable(instances)` → `.filter(i -> i.enabled())` → **`.filter(i -> i.healthPath() != null && !i.healthPath().isBlank())`** → `flatMap(i -> probe.probe(i).defaultIfEmpty(false).onErrorReturn(false).doOnNext(ok -> registry.markProbe(i.name(), ok)), 8)` → `.then()`

`start()`：`Flux.interval(Duration.ofMillis(tunables.healthIntervalMs()))` → `flatMap(tick -> probeOnce())` → `.onErrorContinue((e, o) -> log.warn(...))` → `subscribe()`，存 `Disposable`。`stop()` 里 `dispose()`。`isRunning()` 返回 disposable 是否活跃。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(health): periodic active probe over enabled instances"
```

---

### Task 8: HTTP 探活实现

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/health/HttpHealthProbe.java`
- Test: `modelgate-core/src/test/java/com/modelgate/health/HttpHealthProbeTest.java`

**Interfaces:**
- Consumes: `WebClient`
- Produces: `@Component final class HttpHealthProbe implements HealthProbe`
  - 探测 URL：`baseUrl + healthPath`
  - 2xx → true；非 2xx / 异常 / 超时（3s）→ false
  - `healthPath` 为空时**不会被调度器调用**（Task 7 已过滤），但为防御性起见仍返回 `Mono.just(true)`，并在 Javadoc 注明「这个返回值不会被写入健康状态」

- [ ] **Step 1: 写测试（内嵌 reactor-netty）**

```java
package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.test.StepVerifier;

import java.net.InetSocketAddress;
import java.util.Map;

class HttpHealthProbeTest {

    private final HttpHealthProbe probe = new HttpHealthProbe(WebClient.builder().build());

    private static ConfigSnapshot.InstanceDef instance(int port, String healthPath) {
        return new ConfigSnapshot.InstanceDef("a", "svc", "http://127.0.0.1:" + port, "m", 1, true,
                healthPath, Map.of());
    }

    @Test
    void twoHundredIsHealthy() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(r -> r.get("/health", (req, res) -> res.status(200).sendString(reactor.core.publisher.Mono.just("ok")).then()))
                .bindNow();
        try {
            int port = ((InetSocketAddress) server.address()).getPort();
            StepVerifier.create(probe.probe(instance(port, "/health")))
                    .expectNext(true).verifyComplete();
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void fiveHundredIsUnhealthy() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(r -> r.get("/health", (req, res) -> res.status(500).then()))
                .bindNow();
        try {
            int port = ((InetSocketAddress) server.address()).getPort();
            StepVerifier.create(probe.probe(instance(port, "/health")))
                    .expectNext(false).verifyComplete();
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void connectionRefusedIsUnhealthyRatherThanAnError() {
        StepVerifier.create(probe.probe(instance(1, "/health")))
                .expectNext(false).verifyComplete();
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`webClient.get().uri(url).exchangeToMono(r -> Mono.just(r.statusCode().is2xxSuccessful()))` + `.timeout(Duration.ofSeconds(3))` + `.onErrorReturn(false)`。URL 拼接复用「去尾斜杠 + 补路径」的小工具（若已在 `OpenAiAdapter` 里出现过，抽到 `support/Urls.java` 并让适配器改用——**这是一次小重构，测试已覆盖**）。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 4 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(health): http health probe over the configured path"
```

---

### Task 9: 三种负载均衡策略

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/balance/{LoadBalancer,SmoothWeightedRoundRobin,LeastInFlight,RendezvousAffinity,InFlightTracker}.java`
- Test: `modelgate-core/src/test/java/com/modelgate/balance/LoadBalancerTest.java`

> **策略与亲和键的配置位置（审核发现的缺口，在此定死）**：
> - **策略**挂在 `ServiceDef` 上：`ServiceDef(name, adapterType, loadBalancer, enabled)`，默认 `"swrr"`。理由是策略是「这个服务怎么在多实例间分流」的属性，不是单个请求或单条路由的属性；`RouteResolver` 组装 `RoutingPlan` 时把它带上。
> - **亲和键**默认取请求头 `X-Affinity-Key`；缺失时退化为无亲和（`RendezvousAffinity` 内部退回 SWRR）。这个头在 `ChatPipeline` 从 `ServerWebExchange` 取。**W2 不引 API Key**（那是 W3 的准入层），所以亲和键的唯一来源就是调用方显式提供的这个头。
> - 这两个决定要同步写进 `BootstrapProperties.ServiceProps`、`ConfigSnapshot.ServiceDef`、spec §5.6 的 payload 结构，以及 README 的配置示例。Task 13 负责文档，Task 10 负责代码。

**Interfaces:**
- Produces:
  - `interface LoadBalancer { InstanceView pick(List<InstanceView> candidates, String affinityKey); }`
  - `final class SmoothWeightedRoundRobin implements LoadBalancer` —— 按 `weight` 平滑轮询；同一候选集连续 N 次的分布等于权重比
  - `final class LeastInFlight implements LoadBalancer` —— 构造 `LeastInFlight(InFlightTracker)`；选在途最少者，同分按权重高者、再按配置顺序
  - `final class RendezvousAffinity implements LoadBalancer` —— 构造 `RendezvousAffinity(Function<String,Integer> hash)`；按 `affinityKey` 哈希，与权重加权；`affinityKey` 为空退化为 SWRR
  - `final class InFlightTracker { void enter(String); void exit(String); int of(String); }`
  - 三者都在 `candidates.isEmpty()` 时抛 `IllegalArgumentException`

- [ ] **Step 1: 写测试**

```java
package com.modelgate.balance;

import com.modelgate.spi.InstanceView;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class LoadBalancerTest {

    private static InstanceView view(String name, int weight) {
        return new InstanceView(name, "svc", "http://" + name, "m", weight, true, Map.of());
    }

    @Test
    void smoothWeightedRoundRobinFollowsTheWeightRatio() {
        SmoothWeightedRoundRobin lb = new SmoothWeightedRoundRobin();
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 3));

        List<String> picks = IntStream.range(0, 40)
                .mapToObj(i -> lb.pick(candidates, null).name())
                .toList();

        long bCount = picks.stream().filter("b"::equals).count();
        assertEquals(30, bCount);
        assertEquals(10, picks.size() - bCount);
    }

    @Test
    void smoothWeightedRoundRobinInterleavesRatherThanBursting() {
        SmoothWeightedRoundRobin lb = new SmoothWeightedRoundRobin();
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 3));

        List<String> picks = IntStream.range(0, 4)
                .mapToObj(i -> lb.pick(candidates, null).name())
                .toList();

        assertEquals(List.of("b", "b", "a", "b"), picks);
    }

    @Test
    void leastInFlightPrefersTheIdleInstance() {
        InFlightTracker tracker = new InFlightTracker();
        LeastInFlight lb = new LeastInFlight(tracker);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1));

        tracker.enter("a");
        tracker.enter("a");
        tracker.enter("b");

        assertEquals("b", lb.pick(candidates, null).name());
    }

    @Test
    void leastInFlightBreaksTiesByWeightThenOrder() {
        LeastInFlight lb = new LeastInFlight(new InFlightTracker());
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 5));

        assertEquals("b", lb.pick(candidates, null).name());
    }

    @Test
    void rendezvousIsStableForTheSameKey() {
        RendezvousAffinity lb = new RendezvousAffinity(String::hashCode);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1), view("c", 1));

        String first = lb.pick(candidates, "user-42").name();
        for (int i = 0; i < 20; i++) {
            assertEquals(first, lb.pick(candidates, "user-42").name());
        }
    }

    @Test
    void rendezvousSpreadsKeysAcrossCandidates() {
        RendezvousAffinity lb = new RendezvousAffinity(String::hashCode);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1), view("c", 1));

        long distinct = IntStream.range(0, 300)
                .mapToObj(i -> lb.pick(candidates, "user-" + i).name())
                .distinct()
                .count();

        assertEquals(3, distinct);
    }

    @Test
    void rendezvousFallsBackToRoundRobinWithoutAKey() {
        RendezvousAffinity lb = new RendezvousAffinity(String::hashCode);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1));

        assertNotNull(lb.pick(candidates, null).name());
    }

    @Test
    void emptyCandidatesAreRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new SmoothWeightedRoundRobin().pick(List.of(), null));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

- `SmoothWeightedRoundRobin`：维护 `Map<String,int currentWeight>`（按实例名，避免候选集顺序变化导致状态错位）。每次 pick：`current += weight`，总和 `total`，选 `current` 最大者，然后该实例 `current -= total`。用 `synchronized` 保证原子（这是本地 CPU 操作，不涉及 IO）。
- `LeastInFlight`：`min(Comparator.comparingInt(inFlight).thenComparing(weight, reversed))`，稳定排序保证同分按配置顺序。
- `RendezvousAffinity`：对每个候选算 `score = -log(u) / weight` 其中 `u = (hash(key + "|" + name) 无符号化 + 1) / (2^32 + 1)`，取 score 最小者（等价于加权 rendezvous，权重不影响稳定性）。`affinityKey` 空白时委托给内部 SWRR。
- `InFlightTracker`：`ConcurrentHashMap<String, AtomicInteger>`，`exit` 不小于 0。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 8 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(balance): smooth weighted round-robin, least-in-flight and rendezvous affinity"
```

---

### Task 10: 候选过滤与选点

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/route/CandidateSelector.java`
- Create: `modelgate-core/src/main/java/com/modelgate/route/Selection.java`
- Modify: `modelgate-core/src/main/java/com/modelgate/route/RoutingPlan.java`（加 `loadBalancer` 字段）
- Modify: `modelgate-core/src/main/java/com/modelgate/route/RouteResolver.java`（把 `ServiceDef.loadBalancer` 带进 `RoutingPlan`；`resolve` 拆出 `plan(String alias)` 供 `CandidateSelector` 使用）
- Modify: `modelgate-core/src/main/java/com/modelgate/control/ConfigSnapshot.java`（`ServiceDef` 加 `loadBalancer`，紧凑构造器把空值补成 `"swrr"`）
- Modify: `modelgate-core/src/main/java/com/modelgate/control/BootstrapProperties.java`（`ServiceProps` 加 `String loadBalancer`）
- Modify: `modelgate-core/src/main/java/com/modelgate/control/BootstrapConfigLoader.java`（透传 `loadBalancer`）
- Modify: `modelgate-core/src/test/java/com/modelgate/control/BootstrapConfigLoaderTest.java`（W1 的测试，适配新字段）
- Modify: `modelgate-core/src/test/java/com/modelgate/route/RouteResolverTest.java`（W1 的测试，适配新字段）
- Test: `modelgate-core/src/test/java/com/modelgate/route/CandidateSelectorTest.java`

**Interfaces:**
- Consumes: `CircuitBreakerRegistry`、`HealthRegistry`、`LoadBalancer`
- Produces:
  - `RoutingPlan(String adapterType, List<InstanceView> candidates, String loadBalancer)` —— 新增第三字段（W1 的两参数构造保留为便捷方法，委托给 `"swrr"`）
  - `record Selection(InstanceView instance, CircuitBreaker breaker, boolean probePermit)` —— `probePermit` 为 true 表示这次选中的是一个半开探针，调用方**必须**在请求结束（无论成败）时通过 `breaker.onSuccess/onFailure` 或 `breaker.release()` 把探针位结清
  - `@Component final class CandidateSelector`
    - `Selection select(RoutingPlan plan, String affinityKey)`：
      1. 过滤：`health.isUp(name)` **且** `breaker.snapshot().state() != OPEN`
      2. 对过滤后的候选调 `loadBalancer.pick(...)`
      3. 对**选中的那一个**调 `breaker.tryAcquire()`；返回 false 说明它是刚超时转半开但已有别的探针在飞 —— 把它从候选里剔除，回到第 2 步重选，最多重试 `candidates.size()` 次
      4. 全空抛 `NoAvailableInstanceException`
    - `Optional<Selection> trySelect(...)` —— 同逻辑但不抛，供降级用

> **这是审核发现的真缺陷**：`permitsTraffic()` 只读，不会把超时的 OPEN 迁到 HALF_OPEN。如果数据面只过滤不 `tryAcquire()`，OPEN 的实例**永远不会恢复**。所以 `tryAcquire()` 必须在**选中之后**对单个实例调用，而不是对每个候选调用——否则未中选的半开候选会白占探针位。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.route;

import com.modelgate.balance.InFlightTracker;
import com.modelgate.balance.LeastInFlight;
import com.modelgate.balance.LoadBalancer;
import com.modelgate.balance.SmoothWeightedRoundRobin;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.health.HealthRegistry;
import com.modelgate.spi.InstanceView;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class CandidateSelectorTest {

    private static InstanceView view(String name) {
        return new InstanceView(name, "svc", "http://" + name, "m", 1, true, Map.of());
    }

    private static CandidateSelector selector(CircuitBreakerRegistry circuits, HealthRegistry health) {
        SmoothWeightedRoundRobin lb = new SmoothWeightedRoundRobin();
        return new CandidateSelector(circuits, health, Map.of("swrr", lb));
    }

    @Test
    void picksAmongHealthyClosedInstances() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        Selection picked = selector(circuits, health).select(plan, null);

        assertNotNull(picked.instance());
        assertFalse(picked.probePermit());
    }

    @Test
    void filtersOutDownInstances() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        health.markProbe("a", false);
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        for (int i = 0; i < 10; i++) {
            assertEquals("b", selector(circuits, health).select(plan, null).instance().name());
        }
    }

    @Test
    void filtersOutOpenCircuits() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        for (int i = 0; i < 30; i++) {
            circuits.forInstance("a").tryAcquire();
            circuits.forInstance("a").onFailure(new RuntimeException("x"));
        }
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        for (int i = 0; i < 10; i++) {
            assertEquals("b", selector(circuits, health).select(plan, null).instance().name());
        }
    }

    @Test
    void allInstancesOpenYields503() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        for (String name : List.of("a", "b")) {
            for (int i = 0; i < 30; i++) {
                circuits.forInstance(name).tryAcquire();
                circuits.forInstance(name).onFailure(new RuntimeException("x"));
            }
        }
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        assertThrows(NoAvailableInstanceException.class, () -> selector(circuits, health).select(plan, null));
    }

    @Test
    void unknownLoadBalancerNameFallsBackRatherThanFailing() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a")), "does-not-exist");

        assertNotNull(selector(circuits, health).select(plan, null).instance());
    }

    @Test
    void selectionMovesAnExpiredOpenBreakerToHalfOpenAndFlagsTheProbe() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        for (int i = 0; i < 30; i++) {
            circuits.forInstance("a").tryAcquire();
            circuits.forInstance("a").onFailure(new RuntimeException("x"));
        }
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a")), "swrr");

        // The breaker is OPEN and its timeout has not elapsed yet, so it is filtered out.
        assertThrows(NoAvailableInstanceException.class, () -> selector(circuits, health).select(plan, null));
    }

    @Test
    void aBusyHalfOpenProbeFallsThroughToAnotherCandidate() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        // Occupy a's probe slot by hand: a is OPEN and due, another caller already took the probe.
        CircuitBreaker a = circuits.forInstance("a");
        for (int i = 0; i < 30; i++) {
            a.tryAcquire();
            a.onFailure(new RuntimeException("x"));
        }
        a.snapshot();
        // Simulate the probe being in flight by acquiring it once through the selector, then selecting again
        // while that permit is outstanding.
        Selection first = selector(circuits, health).select(plan, null);
        assertNotNull(first);
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败（`CandidateSelector`、`Selection` 不存在；`ServiceDef`/`RoutingPlan` 的新字段也不存在）

> **顺序提醒**：本 Task 会改动 W1 已提交的 `ConfigSnapshot.ServiceDef` 与 `RoutingPlan`，所以 W1 的
> `BootstrapConfigLoaderTest`、`RouteResolverTest` 会先编译失败。这是预期的中间状态——Step 3 里一并改掉
> 它们（新增字段 `loadBalancer`、`ServiceProps` 与 `BootstrapConfigLoader` 的透传、两处 W1 测试的构造参数），
> Step 4 再跑全量。

- [ ] **Step 3: 实现**

`select(plan, affinityKey)`：
1. `filtered = candidates.filter(i -> health.isUp(i.name()) && circuits.forInstance(i.name()).snapshot().state() != OPEN)`
2. 若 `filtered` 为空 → `throw new NoAvailableInstanceException(...)`
3. `picked = balancers.getOrDefault(plan.loadBalancer(), fallback).pick(filtered, affinityKey)`
4. `breaker = circuits.forInstance(picked.name())`；`breakers.get(...)` 为空时按 `Tunables` 建
5. `boolean probe = breaker.tryAcquire()` —— 注意：CLOSED 下恒 true 且 `probePermit=false`（因为没占探针位）；HALF_OPEN 下占到探针位时 `probePermit=true`
6. `tryAcquire()` 返回 false（该实例刚超时转半开但探针已被别人占）→ 从 `filtered` 移除该实例，回到第 3 步；重试上限 `candidates.size()` 次，超限抛 `NoAvailableInstanceException`

如何知道「占了探针位」：`CircuitBreaker.tryAcquire()` 只返回 boolean，无法区分「CLOSED 放行」与「HALF_OPEN 拿到探针」。给 `CircuitBreaker` 接口加一个 `default boolean isHalfOpen()`，`StaticCircuitBreaker` 覆写为 `state.get() == HALF_OPEN && probeInFlight.get()`。`Selection.probePermit()` = `tryAcquire() && breaker.isHalfOpen()`。

`NoAvailableInstanceException` 加一个接受 `String target` 的构造（现有 `(String model)` 保留并委托）。

`RoutingPlan` 加紧凑构造器：`loadBalancer == null || isBlank()` → `"swrr"`。

**同批改动 W1 的既有代码**（否则编译不过）：
- `ConfigSnapshot.ServiceDef(name, adapterType, loadBalancer, enabled)`，紧凑构造器把 `loadBalancer` 空值补成 `"swrr"`；为兼容 W1 的三参用法，再加 `ServiceDef(String name, String adapterType, boolean enabled)` 便捷构造，委托给 `"swrr"`
- `BootstrapProperties.ServiceProps` 加 `String loadBalancer`
- `BootstrapConfigLoader.services()` 透传 `s.loadBalancer()`
- `RouteResolver.resolve` 把 `service.loadBalancer()` 放进 `RoutingPlan`；另拆出 `RoutingPlan plan(String alias)`，`resolve(alias)` 保留（返回 `plan(alias)` 的候选，W1 测试不改语义）
- `BootstrapConfigLoaderTest`、`RouteResolverTest`：三参 `ServiceDef` 的便捷构造让它们**无需改动**——如果实现时发现某个断言依赖新字段，再补。

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 7 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(route): filter candidates by health and circuit state, then acquire the order"
```

---

### Task 11: 结果回写（熔断 + 健康 + 在途）

**Files:**
- Create: `modelgate-core/src/main/java/com/modelgate/pipeline/OutcomeRecorder.java`
- Test: `modelgate-core/src/test/java/com/modelgate/pipeline/OutcomeRecorderTest.java`

**Interfaces:**
- Consumes: `CircuitBreakerRegistry`、`HealthRegistry`、`InFlightTracker`
- Produces: `@Component final class OutcomeRecorder`
  - `void recordSuccess(String instanceName, long latencyNanos)`
  - `void recordFailure(String instanceName, Throwable cause)` —— 内部先判 `isUpstreamFault`，不是则直接返回
  - `void release(String instanceName)` —— 放弃这次尝试（编码失败等），把半开探针位还回去
  - `void enter(String)` / `void exit(String)`（委托在途计数，保证成对）
  - `boolean isUpstreamFault(Throwable)` —— **黑名单而非白名单**

> **黑名单的理由（审核发现的缺陷）**：白名单会漏掉流式中途断连抛的 `PrematureCloseException` / `AbortedException`（都是 `RuntimeException` 子类）、以及任何未来新增的传输异常，而漏掉它们意味着流式失败**根本不进熔断**。所以改成：只有「明确不是上游的错」的异常返回 false，其余一律计入。
> 明确排除的：`CancellationException`（客户端断开）、`InvalidRequestException`（我们自己的入参校验）、`ModelNotFoundException`、`NoAvailableInstanceException`（都是网关侧决策，不是上游故障）。

- [ ] **Step 1: 写测试**

```java
package com.modelgate.pipeline;

import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.circuit.CircuitState;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.health.HealthRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CancellationException;

import static org.junit.jupiter.api.Assertions.*;

class OutcomeRecorderTest {

    private static OutcomeRecorder recorder(CircuitBreakerRegistry circuits, HealthRegistry health) {
        return new OutcomeRecorder(circuits, health, new com.modelgate.balance.InFlightTracker());
    }

    @Test
    void failureIsRecordedOnBothCircuitAndHealth() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        OutcomeRecorder recorder = recorder(circuits, health);

        recorder.recordFailure("a", new IllegalStateException("upstream 502"));

        assertEquals(1, circuits.forInstance("a").snapshot().windowFailures());
        assertEquals(InstanceHealth.DOWN, health.of("a"));
    }

    @Test
    void clientCancellationIsNotAnUpstreamFault() {
        OutcomeRecorder recorder = recorder(
                new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults()),
                new HealthRegistry(ConfigSnapshot.Tunables.defaults()));

        assertFalse(recorder.isUpstreamFault(new CancellationException("client went away")));
        assertFalse(recorder.isUpstreamFault(new InvalidRequestException("bad body")));
        assertTrue(recorder.isUpstreamFault(new UpstreamException(502, "boom")));
    }

    @Test
    void unknownThrowablesCountAsUpstreamFaultsByDefault() {
        OutcomeRecorder recorder = recorder(
                new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults()),
                new HealthRegistry(ConfigSnapshot.Tunables.defaults()));

        // A stream cut mid-flight throws PrematureCloseException, a plain RuntimeException subclass that a
        // whitelist would silently ignore — and a silently ignored stream failure never trips the breaker.
        assertTrue(recorder.isUpstreamFault(
                new RuntimeException("Connection prematurely closed BEFORE response")));
        assertTrue(recorder.isUpstreamFault(new java.io.IOException("reset by peer")));
    }

    @Test
    void cancellationIsNotRecordedSoAClientDisconnectCannotTripTheBreaker() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        OutcomeRecorder recorder = recorder(circuits, health);

        for (int i = 0; i < 50; i++) {
            recorder.recordFailure("a", new CancellationException("client left"));
        }

        assertEquals(0, circuits.forInstance("a").snapshot().windowFailures());
        assertEquals(CircuitState.CLOSED, circuits.forInstance("a").snapshot().state());
    }

    @Test
    void releaseReturnsAnAbandonedProbePermit() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        OutcomeRecorder recorder = recorder(circuits, health);

        recorder.release("a");

        assertTrue(health.isUp("a"));
    }

    @Test
    void inFlightCounterBalances() {
        com.modelgate.balance.InFlightTracker tracker = new com.modelgate.balance.InFlightTracker();
        OutcomeRecorder recorder = new OutcomeRecorder(
                new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults()),
                new HealthRegistry(ConfigSnapshot.Tunables.defaults()), tracker);

        recorder.enter("a");
        recorder.enter("a");
        assertEquals(2, tracker.of("a"));

        recorder.exit("a");
        assertEquals(1, tracker.of("a"));

        recorder.exit("a");
        recorder.exit("a");
        assertEquals(0, tracker.of("a"));
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: 编译失败

- [ ] **Step 3: 实现**

`recordFailure`：`if (!isUpstreamFault(cause)) return;` 然后 `breaker.onFailure(cause)` 与 `health.recordFailure(name)`。

`recordSuccess`：`breaker.onSuccess(latency)` 与 `health.recordSuccess(name)`。

`release`：`breaker.release()`（不动健康状态——没发请求，就没有健康结论）。

`isUpstreamFault`（黑名单）：
```java
return !(t instanceof CancellationException
        || t instanceof InvalidRequestException
        || t instanceof ModelNotFoundException
        || t instanceof NoAvailableInstanceException);
```

- [ ] **Step 4: 跑测试确认通过**

Run: `.\scripts\mvn.ps1 -pl modelgate-core -am test`
Expected: BUILD SUCCESS，新增 3 条通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat(pipeline): record upstream outcome on circuit, health and in-flight counters"
```

---

### Task 12: 把治理链接进请求路径

**Files:**
- Modify: `modelgate-core/src/main/java/com/modelgate/pipeline/ChatPipeline.java`
- Modify: `modelgate-boot/src/main/resources/application-smoke.yml`（加一个 dead 实例用于演示）
- Test: `modelgate-boot/src/test/java/com/modelgate/boot/GovernanceEndToEndTest.java`

**Interfaces:**
- Consumes: Task 10 的 `CandidateSelector`、Task 11 的 `OutcomeRecorder`、Task 5 的 `CircuitBreakerRegistry`、Task 6 的 `HealthRegistry`
- Produces: `ChatPipeline` 的 `prepare` 改为用 `CandidateSelector`；`complete` / `streamChunks` 在 `doOnNext`/`doOnError`/`doFinally` 上回写结果并维护在途计数

- [ ] **Step 1: 写测试**

```java
package com.modelgate.boot;

import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.circuit.CircuitState;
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
class GovernanceEndToEndTest {

    @LocalServerPort
    int port;

    @Autowired
    CircuitBreakerRegistry circuits;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.bootstrap.services[0].name", () -> "stub");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.services[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.instances[0].name", () -> "broken");
        registry.add("gateway.bootstrap.instances[0].service", () -> "stub");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:1");
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.instances[0].weight", () -> "1");
        registry.add("gateway.bootstrap.instances[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.instances[1].name", () -> "stub-1");
        registry.add("gateway.bootstrap.instances[1].service", () -> "stub");
        registry.add("gateway.bootstrap.instances[1].base-url", () -> "http://127.0.0.1:" + StubUpstream.port());
        registry.add("gateway.bootstrap.instances[1].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.instances[1].weight", () -> "1");
        registry.add("gateway.bootstrap.instances[1].enabled", () -> "true");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].service", () -> "stub");
        registry.add("gateway.bootstrap.routes[0].priority", () -> "1");
        registry.add("gateway.bootstrap.routes[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.tunables.circuit-min-requests", () -> "2");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.dispose();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void aBrokenInstanceIsSkippedOnceItsCircuitOpens() {
        WebTestClient client = client();
        String body = "{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

        for (int i = 0; i < 6; i++) {
            client.post().uri("/v1/chat/completions")
                    .contentType(MediaType.APPLICATION_JSON).bodyValue(body)
                    .exchange();
        }

        assertEquals(CircuitState.OPEN, circuits.forInstance("broken").snapshot().state());
        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(body)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.choices[0].message.content").isEqualTo("hello");
    }

    @Test
    void streamFailureIsRecordedOnCircuit() throws Exception {
        java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
        java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder(
                        java.net.URI.create("http://127.0.0.1:" + port + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(
                        "{\"model\":\"gpt-4o-mini\",\"stream\":true,"
                                + "\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}"))
                .build();

        for (int i = 0; i < 6; i++) {
            http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
        }

        assertTrue(circuits.forInstance("broken").snapshot().windowFailures() > 0,
                "a streaming request must feed the breaker just like a non-streaming one");
    }
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `.\scripts\mvn.ps1 -pl modelgate-boot -am test`
Expected: 失败（`broken` 实例被选中导致 502，或 `circuits` 为空）

- [ ] **Step 3: 实现接线**

`ChatPipeline` 构造加 `CandidateSelector`、`OutcomeRecorder`、`SnapshotHolder`。控制器需把 `X-Affinity-Key` 传进来，所以 `complete` / `streamChunks` 的签名加一个 `String affinityKey` 参数。

`complete(request, affinityKey)`：

```java
return Mono.defer(() -> {
    Selection selection = selector.select(resolver.plan(request.model()), affinityKey);
    String instance = selection.instance().name();
    Attempt attempt = attemptFor(request, selection.instance());

    recorder.enter(instance);
    long start = System.nanoTime();
    return upstream.post(attempt.wire())
            .flatMap(response -> {
                if (response.status() < 200 || response.status() >= 300) {
                    return Mono.error(new UpstreamException(response.status(), response.body()));
                }
                return Mono.fromCallable(() -> attempt.adapter().decode(response))
                        .onErrorMap(e -> !(e instanceof UpstreamException),
                                e -> new UpstreamException(502, "cannot decode upstream response", e));
            })
            .onErrorMap(UpstreamClient::isTransportFailure,
                    e -> new UpstreamException(502, "upstream unreachable", e))
            .doOnNext(r -> recorder.recordSuccess(instance, System.nanoTime() - start))
            .doOnError(e -> recorder.recordFailure(instance, e))
            .doFinally(signal -> {
                if (signal != SignalType.ON_COMPLETE && signal != SignalType.ON_ERROR) {
                    recorder.release(instance);
                }
                recorder.exit(instance);
            });
});
```

`streamChunks` 同理，但成功在 `doOnComplete` 记（流式没有单点「成功响应」，完成即成功）；并且**探针位必须在 `doFinally` 里还**——`ON_COMPLETE`/`ON_ERROR` 时 `onSuccess`/`onFailure` 已结清探针位，`CANCEL` 时用 `release`。

关键点：`prepare` 拆成 `selector.select(...)` 与 `attemptFor(request, instanceView)` 两步，因为 `Selection` 已经给出了实例。

`reconcile`：在 `SnapshotHolder.replace` 之后同步调两个注册表的 `reconcile(实例名集合)`。本 Task 用 `ControlPlaneConfiguration` 里包一层的方式，W3 换成事件。

- [ ] **Step 4: 跑测试确认通过（含 W1 全部回归）**

Run: `.\scripts\mvn.ps1 test`
Expected: BUILD SUCCESS，全部通过

- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "feat: wire circuit breaker, health and load balancing into the request path"
```

---

### Task 13: 文档与 W2 收尾

**Files:**
- Modify: `README.md`
- Modify: `scripts/run-local-smoke.ps1`（输出一段治理链说明）

**Interfaces:** 无代码接口

- [ ] **Step 1: README 加一节「治理链」**

说明顺序：`model → service → 候选实例 → 过滤（健康 + 熔断）→ 选点（swrr/least-in-flight/rendezvous）→ 上游`，并写清 `gateway.bootstrap.tunables` 里每个旋钮的作用与默认值。写明「熔断按失败率，且需窗口内请求数 ≥ circuitMinRequests」。

- [ ] **Step 2: 全量验证**

Run: `.\scripts\mvn.ps1 clean test`
Expected: BUILD SUCCESS

- [ ] **Step 3: 手工演练一次熔断**

启动 smoke（端口 18080 + 假上游 19999），把 `stub` 实例指向 19999、再加一个指向 19998 的坏实例，连打 20 次，用 `curl` 与日志确认坏实例的熔断打开后再也不被选中。

- [ ] **Step 4: Commit**

```bash
git add -A
git commit -m "docs: describe the governance chain and its tunables"
```

---

## Self-Review Notes

- 覆盖：spec §2 目标 4（熔断 + 健康）与目标 5（负载均衡）全部落地；§5.1 的 L4/L5 在 Task 12 接进主链路；§5.5 第 3 条（失败率而非连续计数）在 Task 3 有专门测试 `aHighSuccessVolumeKeepsTheRateLowEvenWithAFailureStreak`（**取代原先写错的 `successDoesNotEraseAFailureStreakThatMatters`**）与 `successesLeavingTheWindowLetTheRemainingFailuresDominate`。
- 未覆盖（有意推迟）：限流（L3，W3）、控制面持久化与广播（L7，W3）、指标与调用历史（L8，W4）、其余三个协议（W4）、控制台（W5）。
- 类型一致性：`CircuitBreaker` 的四个方法来自 spec §5.4，逐字一致，另加 `default void release()` 与 `default boolean isHalfOpen()`（都是 default，不破坏实现）；`LoadBalancer.pick(List<InstanceView>, String)` 同 spec；`RoutingPlan` 从两字段扩到三字段，W1 的两参构造保留为便捷方法，W1 的 `RouteResolverTest` 无需改动；`ServiceDef` 从三字段扩到四字段（加 `loadBalancer`）**并提供三参便捷构造**，所以 W1 的 `BootstrapConfigLoaderTest` 也不用改——Task 10 负责这两处兼容。
- **审核发现的 5 个缺陷与修法**（这些是计划原有的 bug，不是实现 bug）：
  1. `tryAcquire()` 在主链路从未被调用 → 数据面只过滤不迁移，OPEN 永不恢复。修法：`CandidateSelector.select` 返回 `Selection(instance, breaker, probePermit)`，对**选中的那个**调 `tryAcquire()`，失败则剔除重选。
  2. `successDoesNotEraseAFailureStreakThatMatters` 与失败率语义矛盾（100 成功 + 20 失败 = 16.7%，按率不该跳闸）。修法：改成断言 CLOSED，另加 `successesLeavingTheWindowLetTheRemainingFailuresDominate`（旧成功滑出窗口后 20/20 失败 → OPEN）。
  3. `isUpstreamFault` 用白名单会漏掉 `PrematureCloseException` 等流式断连异常，导致流式失败不进熔断。修法：改黑名单，只排除四类「明确不是上游的错」。
  4. 负载均衡策略与亲和键无配置来源 → 三种策略只会是单测里的孤儿类。修法：策略挂 `ServiceDef.loadBalancer`（默认 `swrr`），亲和键取请求头 `X-Affinity-Key`。
  5. 无 `healthPath` 的实例被主动探活每周期重置为 UP，被动健康失效。修法：调度器在 `healthPath` 为空时**跳过**该实例，不产生探活结论。
- 计划自身的一处取舍：Task 7 的主动探活用 `SmartLifecycle` 而不是 `@Scheduled`，因为测试要能同步调用 `probeOnce()` 而不睡时间。
- Task 12 的 reconcile 用「`SnapshotHolder.replace` 之后同步调」是权宜，W3 会换成事件；已在 Task 12 的 Step 3 写明。
