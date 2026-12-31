# Smart 功能缺陷修复与性能治理 — 独立测试报告

> 角色：Tester（独立验收）  
> 测试日期：2026-12-31（首轮） / 2026-12-31（第二轮复测）  
> 依据：`.agent-work/requirements.md`、`.agent-work/architecture.md`、`.agent-work/implementation-plan.md`  
> 原则：未修改任何生产业务代码；仅使用临时配置/临时测试文件，测试后已清理。

## 1. 验收结论

**复测结论：通过。**

首轮发现 1 个 Critical、2 个 Major、1 个 Minor 缺陷（D1–D4）。Developer 修复后，本轮独立复测逐项验证：

1. **D1（Critical）已修复**：真实配置路径下规则级 `smart-distribution=sticky,smart-candidate-count=1` 生效，连续 4 次连接均使用同一节点，`/connections` 元数据包含 `smartDistribution=sticky`、`smartCandidateCount=1`；对照 RR 组仍正常交替。新增 `RuleWrapper` 回归测试通过。
2. **D2（Major）已修复**：`TestQualityProbeCooldownAndDeduplication` 连续 50 次运行全部通过，目标包重复运行无失败。
3. **D3（Major）已修复**：`PATCH /configs` 更新的全局默认值对后续重载中未显式配置全局 Smart 字段的 Smart 组生效；配置文件显式字段优先；行为已在文档说明。
4. **D4（Minor）已修复**：文档范围表示恢复为 `1`–`10`，注释乱码已清理。

全量测试、相关包 race、跨平台构建、严格校验与真实进程/API 验证均通过；无未解决的 Blocker/Critical。首轮缺陷详情与证据保留在第 7 节，复测证据见第 10 节。

## 2. 测试环境

| 项目 | 值 |
|---|---|
| 操作系统 | Windows，amd64（本机） |
| Go | go1.27.1 windows/amd64，CGO_ENABLED=1；项目 `go.mod` 为 go 1.20 |
| CPU | 12th Gen Intel(R) Core(TM) i7-1260P |
| 被测程序 | 本次工作区源码编译的 `mihomo.exe`，运行 API 返回 `{"meta":true,"version":"1.10.0"}` |
| 运行时验证方式 | 真实启动 mihomo 进程 + 本地 mixed 代理端口 + 本地慢速 HTTP 源站 + REST API（`/configs`、`/proxies`、`/connections`、`/group`、`/cache/smart/flush`） |
| 跨平台构建 | `CGO_ENABLED=0`，linux/amd64、darwin/arm64、freebsd/amd64、android/arm64 |

## 3. 测试范围

- 需求 R1–R16（P0/P1/P2 已确认全量范围）逐项检查。
- 工程验证：`go build ./...`、全量 `go test ./...`、相关包 `go test -race`、性能基准、跨平台构建。
- 真实运行验证：Smart 组配置加载、继承、`weighted-round-robin` 实际选路、规则覆盖、hosts 命中统计、`/connections` 与 Smart 屏蔽接口、`PATCH/GET /configs`、配置严格校验、`/cache/smart/flush`、WebSocket `interval` 非法值。
- 不包含前端 UI 实现（需求明确不在本次范围）。

## 4. 需求覆盖与测试结果

| 需求 | 优先级 | 结论 | 验证方式与结果 |
|---|---|---|---|
| R1 单次选路 + 规则覆盖首次生效 | P0 | **不通过** | 单次决策与 RR 序列通过：真实进程下 `rr.test` 连续 4 次连接实际使用 `node-b / node-a / node-b / node-a`，未出现双倍推进。规则覆盖失败（D1）：配置 `smart-distribution=sticky,smart-candidate-count=1` 的规则命中后仍按组 RR 交替，且 `/connections` 元数据缺少 `smartDistribution`/`smartCandidateCount`。 |
| R2 并发数据竞争 | P0 | 通过 | `go test -race ./component/smart/... ./adapter/outboundgroup/... ./constant/... ./tunnel/statistic/... ./rules/... ./config/... ./tunnel/... ./hub/route/... -count=1` 全部通过，无 DATA RACE；源码确认 `selected` 锁保护、metadata 共享状态、统计快照、原子记录创建；真实调用 `DELETE /connections/smart/{id}` 返回 204、连接被关闭、进程继续正常服务。 |
| R3 关闭/重载有界等待与队列可观测 | P0 | 通过（自动化） | `TestCloseBoundedWithSlowStatsJob`、`TestStatsQueueFullDroppedIsObservable`、`TestLastStatsSavedOnClose` 通过；整包运行日志实际出现 `Close timed out ... dropping remaining jobs` 与 `Stats queue is full ... dropped 1 jobs` 限频告警。未在真实进程注入慢统计任务做端到端关闭计时。 |
| R4 选路热路径与预取/排名性能 | P0 | 通过 | `Benchmark*` 实测（200×30=6000 记录，50x）：`GetBestProxyNoASN` ≈123 µs/op（≤0.5 ms）、`GetBestProxyASN` ≈16 µs/op（≤2 ms）、`GetPrefetchResultHit` ≈160 ns/op 0 allocs、`GetStatsForTarget` 存在 ≈5.3 µs / 缺失 ≈1.75 µs；1x 运行 `RunPrefetch` 200×30 ≈6.1 ms、500×30 ≈7.9 ms（≤200 ms，2.5× 记录约 1.3–1.7× 时间）。索引/预算/失效测试通过。 |
| R5 ASN 关联索引一致 | P1 | 通过 | `TestNormalizeASNCode`、`TestSmartASNIndexCrossTargetAndDelayedResolution`、`TestGetBestProxyASNIndexAggregatesAcrossTargets` 通过。 |
| R6 hosts 命中统计不丢失 | P1 | 通过 | 真实进程配置 hosts 映射并请求 `hosts-smart.test:18081`：返回 200；连接元数据 `host=hosts-smart.test`、`smartTarget=DomainSuffix [hosts-smart.test]`；日志出现该目标的 `[Smart] Connection status: [closed]` 统计记录，目标按域名归并而非 IP。 |
| R7 缓存/队列/DB 刷写一致性 | P1 | 通过 | `TestFlushQueueFailureRequeuesPendingOps`、`TestConcurrentFlushRemoveAndRead`、`TestStorePrefetchResultCacheAndRemoveNodes` 等通过；真实 `POST /cache/smart/flush`、`POST /cache/smart/flush/config.yaml`、不存在的配置名均返回 204 且进程稳定。 |
| R8 每连接统计/日志/采集开销 | P1 | 通过 | `TestLogConnectionStatsNoAllocsAtInfoLevel`、`TestOperationQueueSemantics`、`TestCollectorAsyncWritesAndCloses`、`TestCollectorQueueFullCountsDropped` 通过；基准与队列语义符合。 |
| R9 LightGBM 初始化/更新可靠性 | P1 | 通过（自动化，注入测试） | `TestEnsureModelAsyncDoesNotBlockAndRecovers`、`TestDownloadModelAtomicFailureKeepsOldFile`、`TestDownloadModelRejectsInvalidBodyAndLeavesNoTemp` 通过；未对真实远程模型下载做端到端验证。 |
| R10 Smart 生命周期/泄漏 | P1 | 通过 | `TestNewSmartDoesNotStartGoroutinesAndCloseIdempotent` 通过；真实进程多轮请求/重载/停止后无异常日志。未做长时间运行下 goroutine 数量采样。 |
| R11 系统内存探测跨平台 | P1 | 通过 | 临时测试（已删除）调用 `getSystemMemoryUsage()`：`MEM_USAGE=0.7893 OK=true ELAPSED=0s`，Windows 返回有效值且不走外部命令；Linux 读取 `/proc/meminfo`；macOS/FreeBSD 按已确认决策安全回退 0.5；`TestParseMemInfoAndFallback`、`TestAdjustCacheParametersFailureKeepsParams` 通过；linux/darwin/freebsd/android 构建通过。 |
| R12 候选数边界与 API 一致 | P1 | 校验与 API 通过；规则运行时覆盖受 D1 影响 | 真实 `mihomo -t` 配置校验：全局 0/11、组 0/11、规则 0/11 均以非零退出并输出明确错误；非整数/引号字符串被拒绝；非法分布被拒绝；合法配置返回成功。真实 API `/proxies/SmartAuto` 返回 `distribution=weighted-round-robin, candidateCount=2`，`/proxies/SmartSticky` 返回 `sticky/1`（继承/显式值一致）。规则级覆盖运行时不生效见 D1。 |
| R13 域名失败探测冷却/并发 | P2 | **测试不稳定（D2）** | 判定标准与 URL 策略测试 `TestStatusTestKeepsURLAndJudgement` 通过；冷却/去重测试逻辑存在，但 `TestQualityProbeCooldownAndDeduplication` 间歇失败（期望 1 得到 0），见 D2。 |
| R14 活跃目标去重 | P2 | 通过 | `TestGetActiveTargetsDeduplicates` 通过。 |
| R15 `/configs` PATCH 支持 Smart 字段 | P2 | 校验/GET 通过；生效范围存在缺陷（D3） | 真实 API：PATCH 合法值返回 204 且 `GET /configs` 更新；count=0/11/`"abc"`、dist 非法、非法组合（含合法 count）均返回 400 且不改配置；缺失字段保持原值；单独更新 dist 保持 count。但 PATCH 值不影响运行中 Smart 组，重载后重置（D3）。 |
| R16 `/connections` WebSocket 非法 interval | P2 | 通过 | 真实进程 curl WebSocket 握手：`interval=0/-1/abc/1.5/超大数` 均返回 400 + `{"message":"Body invalid"}` 且无 panic；非 WebSocket 带 `interval=0` 返回 200 快照（66 字节）；自动化测试 `TestGetConnectionsWebSocketValidIntervalAndDefault` 等通过。 |

## 5. 自动化测试结果

### 5.1 构建

| 命令 | 结果 |
|---|---|
| `go build ./...` | 通过（exit 0） |
| `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build ./...` | 通过 |
| `CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go build ...`（smart/outboundgroup/tunnel/hub/config/rules/constant） | 通过 |
| `CGO_ENABLED=0 GOOS=freebsd GOARCH=amd64 go build ...` | 通过 |
| `CGO_ENABLED=0 GOOS=android GOARCH=arm64 go build ...` | 通过 |

### 5.2 单元/集成测试

| 命令 | 结果 |
|---|---|
| `go test ./component/smart/... ./adapter/outboundgroup/... ./rules/... ./constant/... ./tunnel/... ./config/... ./hub/route/... -count=1` | **失败 1 项**：`adapter/outboundgroup` 的 `TestQualityProbeCooldownAndDeduplication`（`expected a single probe within cooldown/inflight window, got 0`）。其余包通过。 |
| `go test ./adapter/outboundgroup/... -run TestQualityProbeCooldownAndDeduplication -count=10 -v` | 10 次通过 |
| 针对 `TestQualityProbe\|TestNewSmart\|TestStatusTest` 重复 8 轮（每轮 `-count=1`） | **第 1 轮失败**，第 2–8 轮通过 → 可复现的间歇失败（D2） |
| `go test ./... -count=1`（全仓库） | 本次运行全部通过（exit 0；间歇项本轮未触发） |
| `go test -race ./component/smart/... ./adapter/outboundgroup/... ./constant/... ./tunnel/statistic/... ./rules/... ./config/... ./tunnel/... ./hub/route/... -count=1` | 全部通过，无 DATA RACE |

### 5.3 性能基准

命令：`go test ./component/smart -run '^$' -bench 'BenchmarkGetBestProxy|BenchmarkGetPrefetchResultHit|BenchmarkGetStatsForTarget|BenchmarkRunPrefetch' -benchtime=50x -benchmem`

| 基准 | 结果 | 阈值/判断 |
|---|---|---|
| BenchmarkGetBestProxyNoASN200x30 | ≈123 µs/op，50.8 KB/op，370 allocs/op | ≤0.5 ms，通过 |
| BenchmarkGetBestProxyASN200x30 | ≈16.2 µs/op，6.7 KB/op，17 allocs/op | ≤2 ms，通过 |
| BenchmarkGetPrefetchResultHit | ≈160 ns/op，0 B/op，0 allocs/op | ≤50 µs，通过 |
| BenchmarkGetStatsForTargetExisting | ≈5.3 µs/op | 通过（基线 345–362 µs） |
| BenchmarkGetStatsForTargetMissing | ≈1.75 µs/op | 通过（基线 1.45–1.85 ms） |
| BenchmarkRunPrefetch200x30（1x 运行） | ≈6.1 ms/op | ≤200 ms，通过 |
| BenchmarkRunPrefetch500x30（1x 运行） | ≈7.9 ms/op | 线性增长范围内，通过 |

## 6. 真实运行/API 验证记录

测试配置概要：`mixed-port: 17891`、`external-controller: 127.0.0.1:19090`、Smart 组 `SmartAuto`（两节点 `node-a`/`node-b`，global 继承 `weighted-round-robin`/2）、`SmartSticky`（`sticky`/1），hosts 映射 `rr.test`/`override.test`/`hosts-smart.test` → `127.0.0.1`，本地慢速 HTTP 源站 `127.0.0.1:18081`（延迟 1.5s）。

| 测试目标 | 操作 | 预期 | 实际 | 状态 |
|---|---|---|---|---|
| 配置加载与继承 | 启动进程后查 `/configs`、`/proxies/*`、`/group/SmartAuto` | 组继承/显式值正确返回 | `SmartAuto=weighted-round-robin/2`，`SmartSticky=sticky/1` | 通过 |
| RR 实际选路单次决策 | 经 mixed 代理连续 4 次请求 `rr.test:18081`，查日志与 `/connections` | 按 A/B 轮转，无重复推进 | `node-b, node-a, node-b, node-a` | 通过 |
| 规则级覆盖 | 规则 `DOMAIN-SUFFIX,ovr.test,SmartAuto,smart-distribution=sticky,smart-candidate-count=1`，连续 4 次请求 `ovr.test:18081`，并查 `/connections` | 走 sticky、元数据包含 `smartDistribution=sticky`、`smartCandidateCount=1` | 实际 `node-b, node-a, node-b, node-a`（按组 RR）；`/connections` 中无 `smartDistribution`/`smartCandidateCount` 字段 | **失败（D1）** |
| hosts 命中统计 | 连续请求 `hosts-smart.test:18081` | 返回成功、按域名统计 | 返回 200；元数据 `smartTarget=DomainSuffix [hosts-smart.test]`；日志有 `[Smart] Connection status: [closed] ... Target: [DomainSuffix [hosts-smart.test]]` 统计记录 | 通过 |
| Smart 屏蔽接口 | 请求进行中取连接 id 调 `DELETE /connections/smart/{id}` | 204、连接关闭、进程存活 | 204，curl 连接被中断（502），`/version` 仍 200 | 通过 |
| `/configs` PATCH 校验 | 合法值、count=0/11/`"abc"`、dist 非法、非法组合、部分更新 | 合法 204 且生效；非法 400 且不改配置；缺失保持 | 全部符合；非法请求后 `GET` 值保持不变 | 通过 |
| PATCH 对组/重载生效 | 无全局字段配置启动（默认 sticky/3），PATCH 为 weighted-random/5，再 PUT 同配置重载 | 按架构应影响之后生效/重载的 Smart 组（或至少重载后保持全局默认） | PATCH 后 `GET /configs=weighted-random/5`，但组仍 `sticky/3`；重载后 `GET /configs=sticky/3`、组仍 `sticky/3` | **不满足（D3）** |
| 配置严格校验 | `mihomo -t` 运行 10 组全局/组/规则非法与合法配置 | 非法非零退出并报错；合法成功 | 全局/组/规则 0、11、非整数、非法分布均报错退出；合法配置成功 | 通过 |
| WebSocket interval | curl 带 Upgrade 头请求 `interval=0/-1/abc/1.5/超大值`；非 WS 带 `interval=0` | 非法 400 无 panic；非 WS 200 | 均 400 + `{"message":"Body invalid"}`；非 WS 200 快照 | 通过 |
| 缓存 flush | POST `/cache/smart/flush`、`/cache/smart/flush/config.yaml`、不存在配置 | 兼容返回成功 | 均 204，进程稳定 | 通过 |
| Windows 内存探测 | 临时测试调用 `getSystemMemoryUsage()`，随后删除临时文件 | 返回有效 0–1 值 | `0.7893, ok=true`，耗时约 0s | 通过 |
| 跨平台编译 | linux/darwin/freebsd/android 构建 | 全部通过 | 全部 exit 0 | 通过 |

## 7. 缺陷清单

> 本节为首轮验收记录；复测状态见第 10 节（D1–D4 均已修复并复测通过）。

### D1（Critical）规则级 Smart 分布/候选数覆盖在真实配置路径下完全不生效（R1 P0）

- **复现条件**：
  1. 配置 Smart 组 `SmartAuto`：`distribution: weighted-round-robin`、`candidate-count: 2`，节点 `node-a`/`node-b`。
  2. 添加规则：`DOMAIN-SUFFIX,ovr.test,SmartAuto,smart-distribution=sticky,smart-candidate-count=1`。
  3. 启动 mihomo，经 mixed 代理连续请求 `http://ovr.test:<port>/`，查看日志与 `GET /connections`。
- **实际表现**：
  - 连续 4 次连接实际使用 `node-b, node-a, node-b, node-a`（仍按组 `weighted-round-robin` 选路），未按规则的 `sticky` 生效。
  - `/connections` 快照元数据缺失 `smartDistribution` 和 `smartCandidateCount` 字段（仅有 `smartTarget`/`smartBlock`）。
- **预期表现**：规则命中后应使用 `sticky` 与候选数 1，并在本次连接任何选路前写入 metadata；`/connections` 应包含 `smartDistribution: "sticky"`、`smartCandidateCount: 1`。
- **影响范围**：所有顶层规则的规则级 Smart 覆盖（P0 R1 验收项失败）；R12 规则字段运行时语义；文档 `docs/ui-smart-distribution-compatibility.md` 中 `/connections` 元数据字段说明与实际不符。
- **根因定位**：
  - `config/config.go:1217` 对顶层规则执行 `parsed = RW.NewRuleWrapper(parsed)`。
  - `rules/wrapper/wrapper.go:10` 的 `RuleWrapper` 仅嵌入 `C.Rule` 接口，未实现/转发 `C.SmartDistributionRule` 的 `Get/SetSmartDistribution`、`Get/SetSmartCandidateCount` 方法。
  - `tunnel/tunnel.go:712` 使用 `rule.(C.SmartDistributionRule)` 类型断言；对包装后的 `*wrapper.RuleWrapper` 断言恒为 false，导致规则覆盖字段从未写入 metadata。
  - 现有测试缺口：`tunnel/tunnel_smart_test.go` 直接调用 `R.ParseRule`（未经过 `config.parseRules` 的包装）；`adapter/outboundgroup/smart_behavior_test.go:148` 手动 `meta.SetSmartDistribution(...)`，均绕过了真实配置路径。
- **建议修复方向**：
  - 让 `RuleWrapper` 在底层规则实现 `C.SmartDistributionRule` 时转发读写方法（或直接实现该接口并在内部解包读取），或在 `tunnel.match` 中先通过 `C.RuleWrapper.Unwrap()` 解包再做类型断言；同时保证规则参数修改/禁用包装后读写仍正确。
  - 增加端到端集成测试：使用 `config.Parse` 加载含规则参数的完整配置，再调用 `tunnel.match` 断言 metadata 中覆盖值，并通过 Smart 组选路验证实际生效。

### D2（Major）自动化测试 `TestQualityProbeCooldownAndDeduplication` 间歇性失败

- **复现条件**：运行 `go test ./adapter/outboundgroup/... -count=1`，或针对该测试重复运行多轮。
- **实际表现**：间歇报错 `smart_behavior_test.go:379: expected a single probe within cooldown/inflight window, got 0`；本次验收中整包首跑失败、单独重复 8 轮中第 1 轮失败（另 `-count=10` 全部通过）。
- **预期表现**：测试稳定通过，确定性验证冷却窗口与并发去重。
- **影响范围**：CI/自动化验收门禁不可靠，无法稳定判定 R13；产品运行逻辑本身为异步调度，未发现数据竞争（`-race` 通过）。
- **根因定位**：`probeScheduler.schedule` 在新 goroutine 中执行 `fn`，测试在 `wg.Wait()` 后立即读取 `probeCount`，但子 goroutine 可能尚未执行到 `statusTestFunc` 内的计数自增（缺少“探测已开始”的同步信号）。
- **建议修复方向**：在测试注入的 `statusTestFunc` 入口向 channel/atomic 发信号，测试等待该信号后再读取计数（或使用带超时的 poll）；不要依赖 goroutine 调度时序。

### D3（Major）`PATCH /configs` 的 Smart 全局默认值不作用于任何 Smart 组，重载即丢失

- **复现条件**：
  1. 使用不含 `smart-distribution`/`smart-candidate-count` 的配置文件启动（默认 `sticky/3`）。
  2. `PATCH /configs` 设置为 `weighted-random`/`5`。
  3. 观察 `GET /configs`、`GET /proxies/SmartAuto`，再通过 `PUT /configs?force=true` 重载同一配置文件。
- **实际表现**：
  - PATCH 后 `GET /configs` 返回 `weighted-random/5`，但运行中的 `SmartAuto` 组仍为 `sticky/3`。
  - 重载同一配置后 `GET /configs` 回到 `sticky/3`（PATCH 值被 `updateGeneral` 以配置文件默认值覆盖），重载后的 Smart 组仍为 `sticky/3`。
- **预期表现**：按 `architecture.md §4.10.3` 第 3 条，更新后全局 Smart 默认值应对之后生效/重载的 Smart 组一致；当前实现仅改变 executor 中供 `GET /configs` 展示的存储值，不参与配置解析/组继承，也不影响运行中组。
- **影响范围**：R15 的“生效”语义实际仅限 `/configs` 响应展示；对 Smart 组实际选路无影响（需产品确认是否接受；若仅要求 PATCH 后 GET 变化，则本条可降级为观察项/Minor）。
- **根因定位**：`hub/route/configs.go:336-363` 仅更新 `executor.SmartDistributionDefaults`；`config/config.go` 的组继承在 `parseProxies` 中直接读取本次解析的 `cfg.SmartDistribution/SmartCandidateCount`；`hub/executor/executor.go:476-484` 在每次配置应用时以文件解析结果覆盖 defaults；Smart 组构造后将值固化到实例。
- **建议修复方向**：明确 PATCH 的预期作用域并与需求方对齐。若需作用于后续重载：配置解析在字段缺失时应回退到 executor 当前全局默认值（或让 Smart 组/选路动态读取全局默认），且重载时不要把 PATCH 值重置为硬编码默认；若仅要求 API 展示，应在需求/文档中明确说明 PATCH 不改变运行中组且重载会恢复文件值。

### D4（Minor）兼容文档与生产注释存在乱码

- **复现条件**：查看 `docs/ui-smart-distribution-compatibility.md` 第 45、162 行及 `adapter/outboundgroup/smart.go:1934`。
- **实际表现**：文档中范围显示为 `` `1`?`10` ``（应为 `1–10`）；代码注释显示 `// ???????: schedule an asynchronous, cooldown-limited probe.`。
- **预期表现**：文档/注释编码正确、无乱码。
- **影响范围**：可读性与文档质量，不影响运行逻辑。
- **建议修复方向**：以 UTF-8 正确写入原字符（`1–10`、中文注释）。

## 8. 未验证事项与已知限制

1. **真实外部网络 LightGBM 模型下载/预测**：仅通过注入下载函数/本地文件的单元测试验证非阻塞、失败恢复、原子替换、回退；未实际下载远程模型做端到端验证。
2. **macOS/FreeBSD 运行时内存探测**：仅验证交叉编译与按已确认决策的安全回退 0.5 代码路径；未在对应系统实际运行。
3. **真实 UDP 端到端 Smart 选路/统计**：本次真实进程验证以 TCP 为主；UDP 元数据传播依赖自动化测试覆盖。
4. **长时间高并发/内存预算压力/goroutine 泄漏长稳**：仅执行自动化并发测试、race 与基准，未做数小时级 soak。
5. **真实配置热重载期间慢统计任务导致 Close 耗时**：通过注入慢任务的单元测试验证有界等待；未用真实慢探测网络端到端计时。
6. **前端 UI 展示**：需求明确不在本次交付范围，未验证面板页面；API JSON 兼容性已通过真实进程验证（`/proxies`、`/group`、`/configs`、`/connections`）。
7. **D1–D4 修复后复测**：由于本轮为独立验收且禁止修改业务代码，缺陷尚未修复/复测；修复后需重新执行本文第 5 节命令与第 6 节运行时用例，并补充配置包装路径的集成测试。

## 9. 验收结论与建议（首轮）

- **是否达到验收标准**：首轮为**否**，原因：D1 导致 R1 规则覆盖失败、D2 测试不稳定、D3 PATCH 语义偏差。后续复测结论见第 10 节。
- **交付建议（首轮）**：修复 D1–D4 后重新验证。

## 10. 复测记录（第二轮，2026-12-31）

### 10.1 缺陷复测结果

| 缺陷 | 首轮问题 | 复测验证 | 状态 |
|---|---|---|---|
| D1（Critical） | 顶层规则被 `RuleWrapper` 包装后丢失 `SmartDistributionRule` 接口，规则级覆盖失效 | 代码确认 `RuleWrapper` 已实现并转发 `Get/SetSmartDistribution`、`Get/SetSmartCandidateCount`；新增 `TestMatchReadsSmartRuleOverrideThroughRuleWrapper` 通过；真实进程规则 `smart-distribution=sticky,smart-candidate-count=1` 下 `ovr.test` 连续 4 次连接实际使用同一节点 `node-a`，`/connections` 元数据返回 `smartDistribution=sticky`、`smartCandidateCount=1`；对照组 `rr.test` 4 次连接按 `node-a/node-b/node-a/node-b` 轮转 | 已修复 |
| D2（Major） | `TestQualityProbeCooldownAndDeduplication` 间歇失败 | 测试已增加探测启动同步信号；`go test ./adapter/outboundgroup -run TestQualityProbeCooldownAndDeduplication -count=50` 通过（50/50）；目标包整体测试通过 | 已修复 |
| D3（Major） | `PATCH /configs` 默认值仅改 GET 展示，重载丢失且不影响后续组 | 代码确认运行时默认值由 `component/smart` 统一存储，缺失字段解析使用运行时默认值、显式字段优先；`TestSmartGlobalDefaultsRuntimeInheritance`、`TestPatchConfigsSmartDefaultsApplyToReloadedConfig` 通过；真实进程：初始 `configs=sticky/3, group=sticky/3` → PATCH `weighted-random/5` 后 `configs=weighted-random/5, group=sticky/3` → 重载无字段配置后 `configs/group=weighted-random/5` → 重载显式 `sticky/2` 后 `configs/group=sticky/2` → 再重载无字段配置保持 `sticky/2` | 已修复 |
| D4（Minor） | 文档与注释乱码 | `docs/ui-smart-distribution-compatibility.md` 第 45、162 行已恢复为 `` `1`–`10` ``；`adapter/outboundgroup/smart.go:1934` 注释已恢复正常文本；检查无残留 `1`?`10` / `???????` | 已修复 |

### 10.2 本轮实际执行的验证

| 验证项 | 命令/方法 | 结果 |
|---|---|---|
| 构建 | `go build ./...` | 通过（exit 0） |
| 目标包测试 | `go test ./component/smart/... ./adapter/outboundgroup/... ./rules/... ./constant/... ./tunnel/... ./config/... ./hub/route/... -count=1` | 全部通过 |
| 全仓库测试 | `go test ./... -count=1` | 全部通过（exit 0） |
| Race | `go test -race ./component/smart/... ./adapter/outboundgroup/... ./constant/... ./tunnel/statistic/... ./rules/... ./config/... ./tunnel/... ./hub/route/... -count=1` | 全部通过，无 DATA RACE |
| 间歇测试压测 | `go test ./adapter/outboundgroup -run TestQualityProbeCooldownAndDeduplication -count=50` | 通过（50/50） |
| 跨平台构建 | `CGO_ENABLED=0`：linux/amd64 `go build ./...`；darwin/arm64、freebsd/amd64、android/arm64 相关包构建 | 全部通过 |
| 严格校验回归 | 真实 `mihomo -t`：全局 `smart-candidate-count: 11`、规则 `smart-candidate-count=11` | 均非零退出并输出明确错误 |
| 运行时 D1/D3 回归 | 真实进程 + 本地慢速源站 + REST API（临时配置/二进制，已清理） | 结果见 10.1，均符合预期 |
| 文档/注释乱码 | 检查兼容文档与 `smart.go` 注释 | 无残留乱码 |

### 10.3 复测验收结论

- 所有 P0（R1–R4）与已确认 P1/P2 验收项通过；首轮 D1–D4 已全部修复并实际复测通过。
- 无未解决的 Blocker 或 Critical 缺陷。
- 关键功能已通过真实程序/API 验证，相关 race 无告警，自动化测试与全量回归通过。
- 首轮未验证事项（真实远程 LightGBM 下载、macOS/FreeBSD 运行时、真实 UDP 端到端、长时间 soak）仍作为已知限制保留；不影响本次验收结论。
- **最终结论：通过，建议交付。**
