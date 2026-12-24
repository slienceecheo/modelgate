# ModelGate 面试学习手册

> 读法：每一节都按「面试会怎么问 → 你就这么答 → 代码在哪 → 追问」组织。
> 标 ★ 的是这个项目最能区分人的地方，一定要能脱稿讲。
> 最后面有「一句话记忆表」和「答不上来时的兜底话术」。

---

## 0. 三十秒电梯陈述（背下来）

> 一个 LLM 统一接入网关：对外一个 OpenAI 兼容端点，对内能接四种不同协议的模型服务；中间做了路由、健康检查、熔断、限流、观测。控制面和数据面分离——运维改配置写数据库、广播到所有副本、数据面无锁读内存快照。核心是用 WebFlux 做的，因为流式转发要求一个连接挂住但不占线程。

接着准备好被问下面任意一个问题。

---

## 1. 为什么是 WebFlux（响应式），不是 Spring MVC？★

**问**：为什么选 WebFlux？

**答**：
> 因为流式转发。SSE 请求要占住一条连接很久——如果每个请求绑一个线程，几百路并发流就把线程池吃光了。Reactor Netty 上一个事件循环线程能挂很多条流，线程不随连接数增长。我的压测里 200 路并发流式下首字只多 2ms，就是这个模型的好处。

**追问：那 MVC 也能做 SSE 啊（返回 SseEmitter）**
> 能，但 SseEmitter 背后还是 servlet 的一个线程在写，或者要自己手写异步；线程数上去之后上下文切换就成了瓶颈。WebFlux 不用你去管线程。

**追问：响应式有什么坑？**
> 三件事。**一、不要阻塞**：正则在事件循环线程上一卡，所有流都停，所以数据库查询我都丢到 `boundedElastic` 上。**二、错误处理**：Reactor 里错误是流里的信号，不是抛出来，所以错误都要在链里处理，不能靠 try-catch。**三、取消**：客户端断开在 Reactor 里是 `CANCEL` 信号不是 error，要单独处理——我的计数里 `cancelled` 和 `failure` 是分开的，就是因为这个。

**代码**：`pipeline/ChatPipeline.java`（返回 `Mono`/`Flux`）、`access/ResponseWriter.java`（`writeAndFlushWith` 流式写出）、`ChatPipeline` 里 `doFinally` 对 `SignalType.CANCEL` 的处理。

---

## 2. 熔断：按失败率，不是连续失败 ★★

**问**：熔断怎么做的？为什么不用 Resilience4j / Sentinel？

**答**（重点在第二句）：
> 自己写的状态机，因为想让行为完全可控。关键是**按失败率**：滑动窗口里失败率超过阈值、**并且**窗口内请求数达到最小样本，才打开。
>
> 为什么不按连续失败：一万次健康调用之后连续五次失败，连续计数立刻就熔断了，可这时错误率只有 0.05%。按失败率算，5/10005 这个数根本不会触发。这就是区别。

**追问：状态迁移怎么做的？**
> 三个状态：CLOSED → OPEN → HALF_OPEN。`tryAcquire()` 是唯一的入口，也是**唯一**把过期的 OPEN 转成 HALF_OPEN 的地方——读快照永远不会迁移状态，这是故意的：如果 `snapshot()` 能迁移，一个只读请求就把熔断器推进了半开。
>
> 半开只放行**一个**探针（`probeInFlight` 用 CAS 抢）。探针的成功或失败决定关闭还是重新打开。还有个兜底：探针超时（`circuitProbeTimeoutMs`）后，这个槽会被下一个请求接管——不然探针卡在一条半开的 TCP 连接上，熔断器就永远卡住了。

**追问：并发安全吗？**
> 都是原子操作：状态用 `AtomicReference` + CAS 循环，探针槽用 `AtomicBoolean.compareAndSet`，没有锁。

**追问：窗口怎么做的？内存会不会涨？**
> 固定 10 个桶的环形数组，`bucketEpoch` 记每个桶属于哪个时间片，写的时候惰性清理过期桶。**内存是常数**，跟请求量无关。（对比：每次请求记录一个时间戳的方案，窗口内 1000 req/s 就是 1000 个元素。）

**代码**：`circuit/StaticCircuitBreaker.java`（状态机）、`circuit/FailureWindow.java`（环形桶窗口）、`circuit/CircuitSnapshot.java`（只读快照）。

**追问：为什么 health 不跟熔断联动？**
> 这是有意的。如果失败一次就标记实例 DOWN，它会在熔断器攒够样本之前就被摘掉，最后熔断器永远不触发——等于一个没人配置的机制把实例摘了。所以「这台机器能不能连上」是主动探针的事，「这次调用失败了」是熔断器的事。

**代码**：`health/HealthRegistry.java` 的类注释，`pipeline/OutcomeRecorder.java`。

---

## 3. 限流：五种算法 + Redis Lua ★★

**问**：限流怎么实现的？

**答**：
> 五种算法，按规则名选：本地有 sliding-window、token-bucket、leaky-bucket，Redis 有两个——精确的 zset 滑动窗口和子桶近似。规则按作用域分 instance 和 api_key 两级，**api_key 先评**。

**追问：Redis 的为什么用 Lua？**
> 因为「读计数 → 判断 → 写计数」必须原子。分开做就是先读后写，并发下会超发。放进一个 Lua 脚本，Redis 单线程执行，天然原子。

**追问：这个脚本里最常见的问题是什么？**
> **时间**。我们用的是 `redis.call('TIME')`，不是应用传进来的时间戳。多副本时钟有漂移，各自算窗口边界，实际窗口就被拉长了。Redis 服务端时间对所有副本是同一个。

**追问：返回值怎么约定？**
> 三段：`>= 0` 放行并返回剩余额度；`<= -2` 拒绝，`retryAfter = -(值) - 1` 毫秒；`-1` **只由 Java 侧产生**，表示 Redis 调用失败、放行（fail open）。
>
> 这里我一开始踩过坑：初版拒绝返回 `-wait`，如果 wait 取整到 1ms 就是 `-1`，跟失败哨兵撞了——**一个被拒绝的请求会被当成「Redis 挂了」然后放行**。后来改成 `-(wait + 1)`，拒绝就永远不会是 -1。

**追问：子桶是干嘛的？**
> zset 精确窗口每个放行的请求要存一个 member，1000 次就是 1000 个。子桶只存固定数量的计数器（默认 10 个桶），最老的那个桶按它还落在窗口里的比例加权。误差上界是一个桶，内存是常数。

**追问：为什么不回滚？**
> api_key 规则先评，如果后面 instance 规则拒绝了，前面 api_key 的额度已经扣了。要回滚就得补一次写，而且会跟同一个 key 的并发请求打架。选「不回滚」是往**少发请求**的方向错。

**代码**：`ratelimit/redis/LuaScripts.java`（两个脚本，注释里写着返回值契约）、`ratelimit/RateLimitChain.java`（顺序和 no-rollback）、`ratelimit/local/*`。

---

## 4. 配置热更新：控制面与数据面 ★

**问**：配置改了怎么生效？多副本怎么一致？

**答**：
> `config_version` 表只追加不修改，一行就是一整个拓扑快照。写进去之后发一条 Redis 广播；所有副本订阅这个频道，收到就重新读。
>
> 广播是不可靠的，所以还有个**对账**：每 5 秒比一下数据库里的最新版本和本地已应用的版本，不一样就重读。
>
> 副本只接受**更新的**版本——旧消息不会把它拽回去。

**追问：数据面读配置会锁吗？**
> 不会。快照是不可变对象，放在 `AtomicReference` 里，请求读一次引用就行。换配置是整体替换引用。

**追问：回滚怎么做的？**
> 把旧版本的 payload 作为新版本再追加一版。历史不删，回滚也可以被回滚。

**追问：那 api_key 呢？回滚会复活旧 key 吗？**
> 不会。api_key 是单独的表，不在版本历史里。

**追问：广播丢了会怎样？**
> 对账会兜住。5 秒内对齐。

**代码**：`control/ConfigService.java`、`control/ConfigSubscriber.java`（`onMessage` 只认更新的版本）、`control/ConfigReconciler.java`、`control/SnapshotHolder.java`。

---

## 5. 请求管线：九层 ⭐

**问**：一个请求进来经过哪些东西？

**答**（按顺序，可以画）：
> 路由解析（alias → service）→ 健康过滤 → 负载均衡 → 熔断准入 → 限流 → 编码（规范模型 → 上游 wire）→ 上游 → 解码 → SSE 重编码。

**追问：负载均衡有几种？**
> 三种：`swrr`（平滑加权轮询，默认）、`least-in-flight`（最少在途）、`rendezvous`（按 `X-Affinity-Key` 做粘性）。

**追问：SWRR 为什么「平滑」？**
> 普通加权轮询是连着发 weight 个（比如权重 1:3 就是 b b b a），平滑的是穿插的（b b a b）。突发会把一个上游打成瓶颈。算法是每轮给每个候选加上权重，取最大的，然后给赢家减掉总权重。

**追问：为什么过滤时不看熔断状态？**
> 因为熔断状态必须靠 `tryAcquire()` 才能迁移——看快照不会迁移。如果因为快照是 OPEN 就把它过滤掉，那个已经超时的熔断器**永远不会**变成 HALF_OPEN。所以过滤只看健康，熔断由 `tryAcquire()` 裁决。

**代码**：`route/RouteResolver.java`、`route/CandidateSelector.java`（这段注释写得很清楚）、`balance/SmoothWeightedRoundRobin.java`。

---

## 6. 四协议适配：SPI

**问**：怎么做到加一个协议只改一个模块？

**答**：
> 核心是 `ProtocolAdapter` 接口：`encode` 把规范模型转成上游的 wire 格式，`decode` / `decodeStream` 反向。`modelgate-core` 从不引用任何具体协议，`modelgate-adapters` 是它的实现。加一个协议就是加一个类 + 一条配置。

**追问：四个协议差在哪？**
> Anthropic 的 system 是顶层字段不是 message 的 role；`max_tokens` 必填。Gemini 的 model 在 URL 路径里，role `assistant` 要写成 `model`，system 是 `systemInstruction`。Ollama 是 NDJSON 不是 SSE，`done:true` 结束。OpenAI 是基准。

**追问：流式怎么统一？**
> 上游吐的东西先解码成内部的 `CanonicalStreamChunk`，再统一由 `OpenAiSseBridge` 编成 OpenAI 的 SSE 帧，最后固定补一个 `data: [DONE]`。**不补 `[DONE]` 的话 OpenAI SDK 会当成流被截断。**

**代码**：`modelgate-spi/.../ProtocolAdapter.java`、`modelgate-adapters/`、`pipeline/OpenAiSseBridge.java`。

---

## 7. 可观测：三个请求指标（这个故事很值钱）★

**问**：指标怎么做的？

**答**（这里有一个真实故事）：
> Micrometer，Prometheus 格式。`gateway.request.duration` 是带 tag 的（service/instance/adapter/stream/outcome），用来看哪个实例慢。
>
> 但**总览页的 P95 不能从它算**。分位数不能相加；把每个 tag 的计时器的 P95 取中位数，一个慢的失败计时器就能把一千次成功压下去。所以我另加了两个指标：`gateway.request.latency` 是**不带 tag** 的单个计时器，它的分位数就是全局的；`gateway.requests` 是按 outcome 的计数器，它的和就是总数。

**追问：为什么不用 call_record 算？**
> 因为 429 和 503 根本不写历史。用数据库算会把错误漏掉，报出来的错误率比实际好看。

**追问：还有别的坑吗？**
> 有。`cancelled` 不能算错误——客户端关页面不是服务端出错。这个在指标里单独一个 outcome。
>
> 还有个坑是**重复计数**：一个上游 502 在管线的 `doFinally` 里记了一次 failure，错误处理器又记一次 rejected。后来让管线把所有上游失败都包成自己的 `UpstreamException`，错误处理器见到它就跳过。

**代码**：`observe/MetricsRecorder.java`、`observe/admin/AdminStateController.java`（`requestStats()`）。

---

## 8. 调用历史与计费

**问**：一次调用怎么落库？

**答**：
> 有界队列（4096），后台每 500ms 批量刷一次，一次最多 200 条。**队列满了就丢弃**，然后给 `gateway.call_record.dropped` 计数——丢一条审计记录比让请求卡在慢数据库后面好。

**追问：价格怎么算？**
> 启动时把 `model_price` 读进内存，每次后台写入时刷新。成本在写 `call_record` 的时候就算好存进去——以后改价格不会改写历史。没配价格的模型算 0。

**代码**：`observe/CallRecorder.java`、`observe/PricingService.java`。

---

## 9. 鉴权与安全（这个坑必须会讲）★★

**问**：管理接口怎么保护的？

**答**：
> 一个共享 token，放 `X-Admin-Token` 头。只有 `/admin/api/**` 需要 token，`/admin/index.html` 是公开的——页面要先加载才能输 token。

**追问：这个有漏洞吗？**（**这题是送分题，一定要答**）
> 有过。一开始判断路径用的是 `startsWith("/admin/api")`。但 Spring 会去掉分号后面的矩阵参数——`/admin;x/api/overview` 不满足前缀，却照样能路由到处理函数。**等于所有管理接口都能绕过 token。**
>
> 修法是：用 Spring 自己的 `PathPattern` 来匹配，跟路由用同一套规则，不再自己判字符串；token 比较用 `MessageDigest.isEqual`，常量时间。

**代码**：`access/AdminTokenFilter.java`。

---

## 10. 压测方法论（最能体现工程素养）★★

**问**：压测怎么做的？数字怎么保证不是编的？

**答**：
> 两个工具都在仓库里：`scripts/loadtest/StubUpstream.java` 是多线程的假上游（`com.sun.net.httpserver`，200 线程，SSE 逐帧 flush），`scripts/loadtest/LoadTest.java` 是压测客户端。一条命令能重跑。
>
> 报告里写了机器规格、每一条命令、以及边界说明：单机 loopback、不是真模型、p99 每次跑都有波动。

**追问：为什么要自己写 stub？仓库里不是有 `fake-upstream.py` 吗？**
> 那个是单线程 `HTTPServer`，一次只能服务一个连接——并发上去了测到的是它的排队。而且它把 SSE 帧一次写完就关，TTFT 根本没法测。

**追问：踩过什么坑？**（两个都要讲）
> **一、熔断器把压测打穿了**：400 并发跑完失败率过了 50%，熔断器打开，之后 10 万个请求全是 503。那一刻我意识到「熔断器在正常工作」和「压测数据有效」是矛盾的——所以加了个 `loadtest` profile 把阈值调到不可达。
>
> **二、端口池被打满**：1.4 万个 TIME_WAIT，端口总共 1.6 万。查出来是压测客户端读到 `[DONE]` 就 break，连接没归还连接池。修完复测，同一个 200 并发从 79% 错误降到 0.94%。

**追问：可持续并发怎么定义的？**
> 成功率 ≥ 99% 的最高并发。现在是 200 路（0.94% 错误）；400 路是 4.69%。而且流必须收到 `[DONE]` 才算成功——不然网关吐了一帧就断也算「成功」。

**数字**（记三个就够）：**固定开销 p50 +2~4ms**；网关自身每请求 **5.4 微秒**；可持续 200 路流式。
（并发 50 时 +13ms——那个要解释成排队，不是计算。）

**追问：你的网关加了多少延迟？**（这题答好了很加分）
> 要看并发。我做过一条曲线：并发 1 / 5 / 20 / 50，两边都打同一个多线程 stub——**固定开销是 p50 +2 到 +4 毫秒**，到 50 并发才涨到 +13 毫秒。那 13 毫秒是排队，不是计算：两条 HTTP 往返在一台机器上串行，而不是一条。
>
> 我还写了个探针单独量网关自己那段——入站解析、编码、解码、格式化、三个 meter——加起来 **5.4 微秒**。所以那个毫秒级的东西，一分钱都不是 JSON 的。
>
> 这个数字我改过两次。第一版报告说「+17ms 几乎全是网关自己的 JSON 工作」，是错的：那次的基线打的是单线程 Python stub，测到的是它的队列。换成多线程 stub、再把并发降下来，才发现真实固定开销只有 2–4 毫秒。
>
> **我没有把它包装成「网关很快」，而是把三个数字——5.4 微秒、2–4 毫秒、并发 50 时 +13 毫秒——一起写进报告。** 因为懂网关的人一定会问「你的 17 毫秒是不是 JSON 慢」，答案必须是我量过。

**追问：那吞吐为什么减半？**
> 也是一样的原因，但不是 CPU。网关多了一条 HTTP 往返，等于同一台机器上串行的往返从 1 条变成 2 条。所以诚实的说法是「多做一跳，在 loopback 上 50 并发吞吐大致减半」，而不是「网关很快」。

---

## 10.5 流式超时：一个编译能过但静默失效的 API 陷阱 ★★

**问**：上游一直不吐 token，网关会怎样？

**答**：
> 现在会 504 超时。`firstTokenTimeoutMs` 限第一个 chunk 等多久，`idleTimeoutMs` 限 chunk 之间的间隔。超时归为上游故障——进熔断器、计成 `upstream_timeout` / `upstream_idle_timeout`，不是 `rejected`。

**追问：这个实现有什么坑？**（**这题答好了很加分**）
> 我第一版写的是 `timeout(Duration, chunk -> Mono.delay(...))`。编译通过，测试里**挂住 5 秒**才发现超时根本没生效。
>
> 原因是 `Flux` 没有 `(Duration, Function)` 这个重载——编译器把 lambda 当成了 `Publisher`，匹配到了 `timeout(Duration, Publisher)`，而那个重载的语义是「超时就用这个流**替换**」而不是报错。正确做法是 publisher 形式：`timeout(Mono.delay(budget).then(Mono.error(...)), chunk -> ...)`。
>
> 我是靠「把补丁删掉，测试应挂」的负向验证确认测试不是空转的。

**代码**：`pipeline/ChatPipeline.java` 的 `streamChunks`，`pipeline/UpstreamTimeoutException.java`。

---

## 10.6 重试：边界比实现重要 ★★

**问**：失败重试怎么做的？

**答**：
> `retryMaxAttempts` 是总尝试次数（2 = 一次正常 + 一次重试）。
>
> 重试最危险的是重试了不该重试的东西，所以策略集中在 `RetryPolicy`：
> - **能重试**：连接失败、5xx、我们自己的首字/空闲超时（上游的责任）
> - **不能重试**：4xx（调用方的错，重发还是错）、429（配额拒绝，重试就把限流的意义搞没了）、解码失败（重试大概率还是同一个坏 body）
>
> 每次重试**换一个没试过的实例**，不然只是把同一个坏端点打两次。

**追问：流式会重试吗？**
> **不会，故意的。** 一个 chunk 出去之后，调用方已经看到了答案的开头，重放会重复或矛盾。所以 `retryMaxAttempts` 只作用于非流式路径。

**追问：重试会让错误率虚高吗？**
> 我特意处理了：重试后成功的请求只记**一次成功**，不是「一次失败 + 一次成功」。失败的尝试会进熔断器、也会加 `gateway.request.retry` 计数，但调用方看到的结果只记一次。不然开了重试的网关错误率会难看得很。

**代码**：`pipeline/RetryPolicy.java`、`ChatPipeline.completeAttempt`。

---

## 10.7 预热限流：装饰器 ★

**问**：新实例刚上线，流量全打过来怎么办？

**答**：
> 限流规则有 `warmupMs`——有值时 limit 从 1 线性涨到配置值，`t` 时刻是 `floor(limit * t / warmupMs)`，最小 1。从**这条规则的第一次请求**开始算，不是进程启动。
>
> 实现是个装饰器 `WarmUpLimiter`：它只改传给底层限流器的 limit，所以五个算法都能套（本地窗口、Redis 窗口、令牌桶、漏桶）。

**追问：为什么最小是 1，不是 0？**
> limit=0 意味着全部拒绝——那不是预热，是故障。

**追问：预热期间被拒了，响应头里的 limit 是多少？**
> 报告的还是**配置的** limit（比如 10），不是缩放后的 3。否则调用方会以为自己的配额只有 3。

**代码**：`ratelimit/WarmUpLimiter.java`、`RateLimiterRegistry.forRule`。

---

## 10.8 两个真实副本：把「设计过」变成「见过它工作」★★

**问**：控制面多副本你是怎么验证的？

**答**（这个故事很值钱）：
> 一开始只做了单元测试——手工调 `onMessage`、Redis template 传 null。后来我意识到那条**发布 → 订阅 → 重载**的链路从来没真正跑过。
>
> 于是我起了两个真实进程：两个 JVM 共享一个 H2 TCP 数据库和真实 Redis。验证三件事：
> 1. A 发布配置，B **两秒内**收到——日志毫秒级对齐，走的是 Redis 订阅的 `ioEventLoop` 线程（2 秒在 5 秒对账间隔内，所以只能是广播）
> 2. 把 Redis 停掉再发布，B 仍然收敛——走的是对账器的 `parallel-1` 线程（另一条完全不同的路径）
> 3. 请求只发 A，B 的 `requestCount` 保持 0（指标是进程级的）
>
> 第一次还失败了：profile 没打进 jar，两个副本各跑了一个内存库。是 Flyway 日志里那行 `jdbc:h2:mem:` 让我发现的。还有 H2 的 TCP server 要 `-ifNotExists` 才允许远程建库。

**代码**：`application-cluster.yml`、`scripts/run-cluster-demo.ps1`、`docs/cluster-demo.md`。

---

## 11. 代码里「知道但没做」的（诚实清单）★

**问**：这个项目有什么不足？

**答**（主动说，别等对方挖）：
> 现在只剩下三处：
>
> 1. `healthFailureThreshold` 是**有意**不用的——被动健康检查会在熔断器攒够样本前就把实例摘掉，导致熔断永远不触发。所以健康只由主动探针决定。
> 2. 重试只做了一半：非流式会重试（5xx / 连接失败 / 超时，换实例），**流式故意不重试**——一个 chunk 出去之后，调用方已经看到答案开头，重放会重复或矛盾。
> 3. 真多副本的压测没做：我起了两个进程验证了配置广播、对账和每副本计数（`docs/cluster-demo.md`），但没有在两个副本上跑过压测。
>
> 另外文档里列了更远的东西没做：Docker 打包还没有；`gateway.circuit_state` / `gateway.fallback` 两个指标没实现（后者是因为没有 fallback 路由）；tool calling、多模态、`response_format` 按 spec 明确不做。

**追问：这一步是先做哪个？**
> 已经做完了：流式首字/空闲超时（`firstTokenTimeoutMs` / `idleTimeoutMs`）、数据面鉴权（带开关）、重试、预热限流、真实多副本演练——这些在两周内一口气补齐的。每补一个都配了测试：超时 4 单测 + 2 e2e，重试 7 策略测试 + 1 流式不重试 + 1 e2e，预热 6 单测 + 1 e2e，多副本一整套脚本记录。

---

## 12. 如果被问「具体实现」——跳转地图

| 想问什么 | 看哪个文件 |
|---|---|
| 熔断状态机 | `circuit/StaticCircuitBreaker.java` |
| 失败率窗口 | `circuit/FailureWindow.java` |
| Lua 脚本 | `ratelimit/redis/LuaScripts.java` |
| 选择实例 | `route/CandidateSelector.java` |
| 平滑加权轮询 | `balance/SmoothWeightedRoundRobin.java` |
| 请求管线 | `pipeline/ChatPipeline.java` |
| SSE 编码 | `pipeline/OpenAiSseBridge.java` |
| 指标 | `observe/MetricsRecorder.java` |
| 控制面 | `control/ConfigSubscriber.java` |
| token 守卫 | `access/AdminTokenFilter.java` |
| 压测 | `scripts/loadtest/` |

---

## 13. 一句话记忆表

| 主题 | 一句话 |
|---|---|
| WebFlux | 流式转发：连接挂着，线程不挂着 |
| 熔断 | 失败率 + 最小样本，不是连续失败（5/10005 = 0.05%） |
| 半开 | 一个探针，CAS 抢，超时兜底 |
| 限流 Lua | 原子 + `redis.call('TIME')` 服务端时间 |
| 返回值 | `>=0` 放行、`<=-2` 拒绝、`-1` 只由 Java 产 |
| 子桶 | 固定桶数，误差≤一个桶，内存常数 |
| 控制面 | append-only 版本 + 广播 + 5 秒对账 |
| 回滚 | 追加，不删 |
| 适配 | `ProtocolAdapter` SPI，core 不碰协议 |
| 指标 | 分位数来自无标签计时器，计数来自 outcome counter |
| 429 不落库 | 所以不能从 call_record 算错误率 |
| 安全 | `PathPattern` 匹配，不是字符串前缀 |
| 数据面鉴权 | 默认关；开了就验 `X-Api-Key` 的 16 位 identity |
| 流式超时 | 首字/空闲分开；`Flux.timeout` 的 publisher 形式（Duration 那个会静默失效） |
| 重试 | 只重试首字前的上游故障、换实例；流式不重试 |
| 预热 | limit 从 1 线性涨到配置值；按规则、从首次请求算 |
| 多副本 | 两个进程实测：广播毫秒级、对账兜底、计数器各算各的 |
| 压测 | 固定开销 +2~4ms；自身计算 5.4µs；200 路流式；50 并发是排队 |

---

## 14. 答不上来怎么办

别编。三句话模板：

> 「这块我当时没深入，我的理解是 X，回去我看一下代码再确认。」
>
> 或者：「这部分在 README 的『没做』里写了——我知道它是缺口，原因写在……」
>
> 或者（如果被问到为什么不用某个库）：「我评估过，但我想自己实现一遍弄懂它。真上生产我会用现成的。」

**最忌讳**：把 `docs/next-steps.md` 里没做的事说成做了。面试官打开仓库就看见「Deliberately not done」那一节。

---

## 15. 仓库里可以现场打开的三样东西

1. `README.md` 的 **What M5 does not do** —— 诚实清单，主动给面试官看
2. `docs/loadtest/2026-12-24-loadtest.md` 的 **Two things that bit** —— 真实的坑
3. `docs/superpowers/plans/` —— 五个里程碑计划，证明这是按流程做的

---

*最后：面试不是考你记住了多少，是看你知不知道为什么这么做。上面每一个「为什么」都比代码本身重要。*
