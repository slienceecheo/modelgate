# 简历 bullet · ModelGate（落稿）

> 只投 Java 后端岗。以下三处（条目名 / 技术栈 / 三条 bullet）可直接粘进一页版简历的「项目经历」。

## 条目

**ModelGate** · LLM 统一接入网关 · 控制面 / 数据面分离

- 技术栈：Java 17、Spring Boot 3、WebFlux、Reactor Netty、Redis（Lua）、MySQL、Flyway、Micrometer / Prometheus、JUnit 5、Vue 3 + Vite
- 项目地址：github.com/slienceecheo/modelgate

## Bullet

- **多协议适配与流式转发**：设计 `ProtocolAdapter` SPI，把 OpenAI / Anthropic / Gemini / Ollama 四种上游协议统一成内部规范模型，对外只暴露 OpenAI 兼容端点——新增协议只改 `modelgate-adapters` 一个模块，core 零改动；请求经路由 → 健康过滤 → 负载均衡 → 熔断准入 → 限流 → 编码 → 上游 → 解码 → SSE 重编码的完整管线，客户端取消与上游故障分开计数。
- **熔断按失败率而非连续失败**：滑动窗口内失败率超阈值且请求量达到 `circuitMinRequests` 才打开，半开态只放行一个探针并由超时兜底释放——避免「一万次健康调用后五次失败」被连续计数误判；限流的 Redis Lua 脚本用 `redis.call('TIME')` 取服务端时间而非应用时钟，多副本窗口边界不漂移，拒绝值与失败哨兵 `-1` 严格分离；另实现子桶滑动窗口把每 key 内存从 O(请求数) 降到 O(1)。
- **控制面热更新与可观测**：`config_version` 表 append-only 存全量拓扑，写入后 Redis 广播 + 5 秒对账兜底，订阅副本只接受更新的版本号，回滚以追加实现、历史不删；调用历史走有界队列异步批量落库（4096 / 500ms / 200 条），队满丢弃而非阻塞请求，并用 Micrometer 计数器暴露丢弃量。
- **实测性能与前端控制台**：自建多线程 stub（`com.sun.net.httpserver` + 逐帧 flush 的 SSE）与单文件压测客户端，在 loopback 上测出网关开销——非流式 50 并发吞吐 1602 → 725 req/s、P50 +16ms，流式 TTFT P50 仅 +2ms，可持续流式并发 100 路（成功率 ≥ 99%，400 路时失败率 17%）；Vue 3 + Vite 实现 8 页控制台（总览 / 服务 / 路由 / 限流 / 熔断 / API Key / 调用历史 / 计费），构建产物打进 jar 由 `/admin/index.html` 提供，总览的 QPS、错误率、P95 取自 Micrometer 计时器而非数据库（429/503 不落库，聚合会漏计错误）。

## 面试可展开的取舍（不写进简历，自己记着）

1. 为什么健康检查是主动探测而不是失败计数——被动计数会在熔断达到最小请求量前就把实例摘掉，熔断永远不触发。
2. 为什么 `-1` 只能由 Java 侧产生——初版返回 `-wait`，wait 取整到 1ms 时与失败哨兵撞车，拒绝会被当成「Redis 挂了」而放行。
3. 为什么压测必须自带 stub——`fake-upstream.py` 是单线程 `HTTPServer`，并发下测到的是 stub 的排队。
4. 压测里踩到的两个真问题：`LoadTest` 在 `[DONE]` 处 break 导致连接不复用、14354 个 TIME_WAIT 打满 16384 端口池；熔断阈值没关，400 并发跑完后续 105578 个请求全是 503。
5. 规模如实说：主代码 5.5k 行 / 96 文件，测试 3.8k 行 / 57 文件、239 条测试 —— 不要吹成更大的数字。
