# Smart 功能缺陷修复与性能治理 — 技术架构

> 角色：Architect  
> 输入：`.agent-work/requirements.md`（R1–R16，附录 A 已实测证据；第 11 节已确认决策）  
> 约束：`.github/copilot-instructions.md`；Go 1.20；不新增不必要依赖；不修改业务源代码（本阶段只产出架构与实施计划）  
> 状态：架构方案**已确认**（2026-12-31 用户确认全部决策，记录见第 10 节与 requirements.md 第 11 节）；全量执行 R1–R16。

---

## 0. 结论摘要

本次不重写 Smart，按“**先修正确性与并发基础，再治理存储与热路径，最后补运行期可靠性与平台能力**”的顺序演进：

1. **选路只做一次**：`Smart.Unwrap`/`IsL3Protocol` 改为**纯只读预览**，不再推进 RR 或消耗随机数；规则级覆盖在链路探测前/选路前写入 metadata；单次连接的授权选路收口到 `DialContext`/`ListenPacketContext` 的唯一决策点，并在连接元数据上做一次决策记忆。
2. **共享状态显式同步**：`Smart.selected` 加锁/原子化；连接元数据的 Smart 派生字段引入**连接级共享状态**，跨 `Pure()` 副本共享 UUID、原始 Host、ASN、SmartTarget 等；统计 worker 不再写共享 `Metadata`，改为提交时的**不可变快照**；`GetOrCreateAtomicRecord` 增加按 key 的创建同步。
3. **统计运行期解耦**：统计 job 只做快路径（内存记录/入队/权重），`StatusTest` 探测、DNS 解析、CSV 写盘移入独立可取消的后台任务/队列；`Close()` 有状态机与**有界等待**；队列满有计数与限频告警。
4. **存储层由“整组扫描 + 大 map 缓存”改为“队列 O(1) + 分组索引 + 字节预算缓存 + 版本失效”**：单目标查询 O(节点数)，ASN 查询走节点-ASN 聚合索引，预取/排名复用同一份组快照；所有写路径（入队、刷写、删除、清理）同步维护索引与缓存一致性。
5. **ASN 索引统一为纯 ASN**，目标索引与 ASN 索引分离，支持 `prefer-asn` 延迟可用时补索引。
6. **LightGBM 模型异步加载、失败可重试/可热重载、原子替换**；`uselightgbm` 不可用时明确回退传统算法且可观测。
7. **Smart 后台任务显式 `Start()`/`Close()`**：配置解析构造不再启动 goroutine，解析失败/未应用不泄漏；`Close()` 幂等。
8. **系统内存探测去外部命令**：Windows 用 `GlobalMemoryStatusEx`，Linux/Android 直读 `/proc/meminfo`，macOS/FreeBSD 采用系统 API/sysctl 尽力实现并提供文档化安全回退；探测失败不引发错误缩容。
9. **候选数严格校验**：合法范围 1–10，全局/组/规则显式出现的非法值（`<1`、`>10`、非整数）解析时报错，不静默截断；只有字段缺失才默认/继承全局；`MarshalJSON`/API 返回实际生效值。
10. **P2 全量纳入本次交付**：R13 仅修探测冷却窗口与并发调度（不改变 `StatusTest` 非 2xx 即失败的判定标准与探测 URL 策略）；R14 活跃目标去重；R15 `/configs` PATCH 支持 Smart 全局字段（沿用 R12 严格校验）；R16 `hub/route/connections.go` 的 `getConnections` 在 WebSocket 握手前校验 `interval`，非法值返回 `400 Bad Request` 且不 panic。

---

## 1. 现有项目分析

### 1.1 技术栈与工程约束

| 项目 | 现状 | 对方案的约束 |
|---|---|---|
| 语言/模块 | Go，`module github.com/metacubex/mihomo`，`go 1.20` | 不使用 Go 1.21+ 特性；优先标准库与既有 `common/*` |
| 构建 | `Makefile`：`CGO_ENABLED=0`、`-tags with_gvisor`，目标覆盖 Windows/Linux/macOS/FreeBSD/Android 的多架构 | 新平台代码必须用 build tag 分文件且全目标可编译 |
| 已有依赖 | `bbolt`、`common/lru`、`common/xsync`、`common/atomic`、`common/singleflight`、`common/callback`、`golang.org/x/sys`（已是直接依赖）、`x/net/publicsuffix`、`leaves`（LightGBM 推理） | 不引入新依赖；跨平台系统调用复用 `x/sys` |
| 存在能力 | `common/lru`（条目数上限、年龄、`Resize`、`RemoveByKeyPrefix`、`FilterByKeyPrefix`）；`common/atomic.TypedValue`；`xsync.Map`；`log.Level()` 可判断调试级别；`component/memory` 仅提供**进程** RSS/VMS（非系统内存） | 可复用 LRU/并发容器/日志级别；系统内存需在 Smart 侧新增平台实现，不能直接复用 `component/memory` 的进程内存逻辑 |
| 前端/API | 本次不改 UI；`/proxies` 中 Smart 组输出 `distribution`/`candidateCount`；`/connections` 元数据字段 `smartBlock`、`smartTarget`、`smartDistribution`、`smartCandidateCount` 等 | JSON 形态、字段名、可选性不能破坏 |

### 1.2 现有 Smart 模块与调用链

**核心文件与职责（现状）**

| 模块/文件 | 现状职责 |
|---|---|
| `constant/metadata.go` | 连接 `Metadata`；`Pure()`/`Clone()`；`SmartBlock` 已有全局锁与 `MarshalJSON` 加锁；`UUID`、`DstIPASN`、`SmartTarget`、`SmartDistribution`、`SmartCandidateCount` 为普通字段 |
| `config/config.go` | `RawConfig`/`General` 的 `smart-distribution`、`smart-candidate-count`；`parseGeneral` 校验；解析组时把全局值注入未显式配置的 Smart 组 mapping |
| `rules/parser.go`、`rules/common/base.go` | 规则级 `smart-distribution=`、`smart-candidate-count=` 参数解析与 `SmartDistributionRule` |
| `adapter/outboundgroup/parser.go`、`smart.go` | `NewSmart` 构造 `Smart` 并**立即 `InitSmart()`**；选路（`selectProxies`/`filterProxies`/`weightedRandom`/`weightedRoundRobin`）、`Unwrap`、`IsL3Protocol`、`Set`/`ForceSet`/`Now`/`MarshalJSON`；统计 worker、定时任务、探测、LightGBM 调用、关闭回调 |
| `tunnel/tunnel.go` | `match()` 中 `adapter.Unwrap(metadata, false)` 探测 Smart 链，之后才写规则级 `SmartDistribution`/`SmartCandidateCount`；TCP hosts 命中时 `dialMetadata = dialMetadata.Pure()`；UDP 路径 `dialMetadata := metadata.Pure()` 与字段回填顺序 |
| `tunnel/statistic/manager.go`、`tracker.go` | 连接 tracker 注册与 Smart 目标/ASN 索引；`NewTCPTracker`/`NewUDPTracker` 写 `metadata.UUID` |
| `component/smart/common.go` | `StoreOperation`、`FormatDBKey`/转义、`GetSystemMemoryUsage`（`wmic`/`grep /proc/meminfo`）、全局操作队列（每次 append 重建整队列 map） |
| `component/smart/cachefile.go` | `BatchSave`/`FlushQueue`；`GetSubBytesByPath`（遍历整组 `dbResultCache` map + 队列快照 + DB 前缀扫描）；`DBViewPrefixScan`、`DBBatchDeletePrefix` |
| `component/smart/memory.go` | 各类 LRU 缓存（`unwrapCache`、`recordCache`、`dbResultCache`、`blockedNodesCache`、`hostStatusCache`）与预取/Unwrap 缓存读写、`AdjustCacheParameters` |
| `component/smart/stats.go` | `AtomicStatsRecord`、`GetOrCreateAtomicRecord`、`StatsRecord`、`GetBestProxyForTarget`、`GetActiveTargets`、`RunPrefetch`、`GetNodeWeightRanking`、`GetStatsForTarget`、`GetAllStats`、`UpdateHostStatus`、`RemoveNodesData`、`CleanupOldRecords` |
| `component/smart/weight.go` | 传统权重计算、`ModelInput` |
| `component/smart/lightgbm/*` | 模型下载/加载/预测、数据采集 CSV |
| `component/updater/update_lgbm.go` | 模型更新与 `ReloadModel()` |
| `hub/executor/executor.go` | `ApplyConfig`：`tunnel.OnSuspend()` → `closeSmart()` → 更新 proxies/rules/... → `tunnel.OnRunning()` |
| `hub/route/*` | `/group/weights`、`/cache/smart/flush`、`/connections/smart/{id}` 等；`/proxies` 序列化 |

**现有关键数据流**

```mermaid
flowchart TD
  A[入站 TCP/UDP 连接] --> B[tunnel.match: rule.Match]
  B --> C[adapter.Unwrap metadata false 探测 Smart 链<br/>→ 触发 Smart.Unwrap → selectProxies]
  C --> D[规则级 SmartDistribution / SmartCandidateCount 写入 metadata]
  D --> E[Smart.DialContext / ListenPacketContext<br/>→ selectProxies 第二次]
  E --> F[filterProxies + weightedRandom / weightedRoundRobin]
  F --> G[ParallelDialContext → proxy.DialContext]
  G --> H[tunnel 创建 tracker, 写 metadata.UUID]
  H --> I[WrapConnWithMetric 关闭回调]
  I --> J[submitConnectionStats → 全局 statsJobs 队列]
  J --> K[recordConnectionStats: 更新 AtomicStatsRecord / 权重 / HostStatus / 探测 / 入队 / 日志 / CSV]
  K --> L[AppendToGlobalQueue → FlushQueue → bbolt]
  L --> M[GetSubBytesByPath / GetAllStats / GetBestProxyForTarget / RunPrefetch]
```

### 1.3 已确认缺陷与根因映射（依据 requirements.md 附录 A）

| 需求 | 根因定位（当前代码） | 关键影响 |
|---|---|---|
| R1 | `tunnel/tunnel.go` ~697 的 `Unwrap` 循环调用 `Smart.Unwrap`（`smart.go` ~486）→ `selectProxies`；规则级字段在 ~715–722 才写入；`DialContext`/`ListenPacketContext` 再次 `selectProxies`；UDP `Pure()` 副本还缺少规则字段回填时序 | RR 推进两次、规则覆盖首次失效、随机决策重复消耗 |
| R2 | `Smart.selected` 无锁读写（`ForceSet`/`Now`/`MarshalJSON`/`Unwrap`/`selectProxies`/`checkNodeQuality`）；`Metadata.DstIPASN` 由 worker `getASNCode` 写入同时被 `MarshalJSON`/统计管理器/并行拨号失败 job 读取；`GetOrCreateAtomicRecord` Get-then-Set | DATA RACE、状态不一致、记录重复创建 |
| R3 | `Close()` 等待 `statsWG`；worker 内同步 `StatusTest`（最长 `DefaultTCPTimeout`）、DNS、CSV 写盘；`statsJobs` 满时 `default` 静默丢弃；`executor.ApplyConfig` 在 `OnSuspend` 后 `closeSmart` | 重载被慢统计阻塞、统计静默丢失、关闭后回调仍可能提交 |
| R4 | `GetSubBytesByPath`/`mergeIntoByPrefix` 遍历整组缓存 map；`singleKey` 未命中重扫组 DB；`dbResultCache` 按条目数缓存整组大 map；`GetBestProxyForTarget` 每次重建 `GetAllStats` 并反序列化；ASN 分支遍历全部记录；`RunPrefetch`/`GetNodeWeightRanking` 对每个活跃目标重复；`recordCache` 仅 `MaxTargets/4`（125–1250 条） | 200×30 记录下无 ASN ~2ms、带 ASN ~13ms、`RunPrefetch` 176–648ms；随记录数线性/超线性放大 |
| R5 | `statistic.Manager.joinSmartTarget` 用完整 `DstIPASN`（`"13335 Cloudflare"`）作索引 key，查询侧 `findSameConnection` 传入 `getASNCode` 的纯 ASN（`"13335"`）；`preferASN` 延迟解析后未补索引 | 跨目标 ASN 关联永不命中 |
| R6 | TCP hosts 命中时 `tunnel.go` ~581 `dialMetadata = dialMetadata.Pure()` 生成副本（清空 Host）传入 `Smart.DialContext`；tracker 给原始 `metadata.UUID` 赋值；关闭回调读取副本 UUID 为空；统计目标按 IP 归并 | hosts 命中连接统计丢失、目标归并错误 |
| R7 | `FlushQueue` 写 bbolt 后未失效/更新 `dbResultCache`（最长 300s 旧值）；`RemoveNodesData` 未清理 `dbResultCache`/`recordCache`/`unwrapCache`；`clearCache`/刷写与缓存快照不一致 | 新权重不可见、已删节点“复活” |
| R8 | `AppendToGlobalQueue` 每次重建整队列 map；`getGlobalQueueSnapshot` 复制全队列；`logConnectionStats` 无条件格式化字符串；`recordCache` 小；采集写盘/探测共用 stats worker | 每连接 CPU/分配放大、尾延迟 |
| R9 | `NewSmart → InitSmart` 同步调用 `lightgbm.GetModel()`（下载超时 90s）；`modelOnce` 失败不重试；`ReloadModel` 在 `smartModel == nil` 时跳过；`downloadModel` 非 `O_TRUNC`、非原子 | 启动/解析阻塞、下载失败不可恢复、半截模型文件 |
| R10 | `NewSmart` 内立即 `InitSmart()` 启动多个定时 goroutine；配置解析后续失败或未应用时没有 `Close()`；`globalTasksOnce` 捕获首个实例 | goroutine/ticker 泄漏；重载顺序问题 |
| R11 | `GetSystemMemoryUsage` 调用 `wmic`（新 Windows 移除）与 `grep /proc/meminfo`（macOS/FreeBSD 无 `/proc`），Windows 实测固定返回 0.5；每 5 分钟起外部进程 | 自适应缩容失效、平台不兼容 |
| R12 | 全局 `<1→3`、规则仅校验 `<1`、组显式 `0/负数` 落到默认 3 而非继承全局；运行时静默截断到 `maxSelected=10`；`MarshalJSON` 输出原始值 | 配置/API/实际生效值不一致 |
| R13–R15（P2，已确认纳入） | `checkNodeQuality` 条件 `now-wtLastCheck > 300 \|\| now-wtLastFailure < 300`；`GetActiveTargets` 堆中同一 `(target,asn,isUDP)` 旧元素未移除；`PATCH /configs` 不支持 Smart 全局字段 | 探测风暴/重复探测、预取重复计算、配置更新便利性 |
| R16（P2，已确认纳入，上游既有） | `hub/route/connections.go` `getConnections` 先 `wsUpgrade` 再 `Atoi`，只校验数字不校验正数：`interval<=0` 时 `time.NewTicker(time.Millisecond * time.Duration(interval))` 触发 panic；超大值换算 `time.Duration` 溢出为负时同样 panic | 恶意/错误查询参数导致 API 进程 panic 风险 |

### 1.4 既有测试与可复用能力

- 现有测试：`go test ./component/smart/... ./adapter/outboundgroup/... ./rules/...` 通过；`adapter/outboundgroup/smart_test.go`、`component/smart/smart_store_test.go`、`rules/parser_smart_test.go` 提供基础单测。
- 可复用的测试注入/工具：`bbolt` 临时库模式、`testing.T.TempDir()`；`log.Subscribe()` 可捕获日志用于限频告警测试；`runtime.NumGoroutine()` 可辅助 goroutine 稳定性测试；`go test -race` 已用于复现 R2。
- 不可直接复用为系统内存探测的部分：`component/memory` 是进程 RSS/VMS（`GetMemoryInfo(pid)`），仅可作为平台调用风格参考；系统内存需在 `component/smart` 新增平台文件。

---

## 2. 总体技术方案

### 2.1 设计原则

1. **保持外部行为与兼容**：默认 `sticky`、默认候选数 3、API 字段/路径、`/cache/smart/flush` 行为、bbolt 旧键读取失败即视为无数据/自动重建；不改前端契约。
2. **优先消除重复决策与共享可变状态**，再谈性能；性能优化以索引/快照/字节预算实现，避免引入新存储引擎。
3. **不引入新依赖**，仅在既有包内新增文件/内部接口；Go 1.20 可编译，所有平台 build tag 明确。
4. **可测试性内建**：探测函数、模型下载、系统内存读取提供可注入/可单测边界；所有关键修复有自动化测试，性能有基准前后对比。
5. **已确认决策直接落地**：requirements.md 第 11 节全部决策已确认（见第 10 节），方案按确认结果执行，不再保留“待确认”分支；第 10 节记录确认结论及对应设计。

### 2.2 目标架构分层

```mermaid
flowchart LR
  subgraph L1[配置与规则层]
    CFG[config/config.go<br/>共享校验函数]
    RULE[rules/parser.go]
    GRP[outboundgroup/parser.go]
    PATCH[hub/route/configs.go<br/>PATCH Smart 字段]
  end
  subgraph L2[路由与会话层]
    TUN[tunnel/tunnel.go<br/>match 顺序 / 元数据传播]
    META[constant/metadata.go<br/>连接级共享 Smart 状态]
  end
  subgraph L3[Smart 组运行层]
    SEL[selection: 纯预览 / 单次决策]
    STATS[runtime: 快路径 job / 生命周期 / 探测调度]
    EXP[计时任务 prefetch/ranking/cleanup]
  end
  subgraph L4[存储与索引层 component/smart]
    Q[operationQueue O1]
    IDX[group index: stats/asn/prefetch/node/host]
    CACHE[字节预算缓存]
    IDX --> CACHE
    Q --> IDX
  end
  subgraph L5[外部能力]
    LGBM[lightgbm model manager + collector]
    MEM[memsys 平台实现]
    TCRT[statistic Manager ASN/Target 索引]
  end
  CFG --> SEL
  RULE --> TUN
  TUN --> META
  TUN --> SEL
  SEL --> IDX
  SEL --> STATS
  STATS --> TCRT
  STATS --> LGBM
  STATS --> Q
  EXP --> IDX
  IDX --> BDB[(bbolt smart_stats)]
```

### 2.3 工作流（与需求对应）

| 工作流 | 覆盖需求 | 核心改动 |
|---|---|---|
| A. 选路正确性 | R1 | 纯 `Unwrap`/`IsL3Protocol`；单次决策 + 连接级决策记忆；`match` 规则字段时序；UDP/TCP 元数据传播 |
| B. 并发与连接元数据 | R2、R6 | `Smart.selected` 同步；连接级共享 `SmartState`；不可变统计快照；原子记录创建；hosts/UDP 副本共享 UUID/Host |
| C. 统计运行期与生命周期 | R3、R8、R10 | 快路径/慢任务拆分；探测调度器；异步采集写盘；队列满计数告警；`Start()`/`Close()` 状态机与有界等待 |
| D. 存储索引与一致性 | R4、R7 | O(1) 队列；分组索引（stats/asn/prefetch/node/host）；字节预算缓存；版本/失效钩子；热查询重写 |
| E. ASN 关联 | R5 | Manager 分离 target/ASN 索引，纯 ASN key，延迟补索引 |
| F. 模型可靠性 | R9 | 异步模型管理器、原子下载替换、失败重试/热重载、回退可观测 |
| G. 平台与配置 | R11、R12 | 无外部命令内存探测；候选数范围校验与 API 一致；文档同步 |
| H. 增强与 API 健壮性（已确认全量纳入） | R13、R14、R15、R16 | 探测冷却窗口与并发去重（判定/URL 不变）；活跃目标去重；PATCH `/configs` 支持 Smart 全局字段；`/connections` WebSocket `interval` 握手前校验，非法值 400 不 panic |

---

## 3. 架构和模块划分

### 3.1 模块职责表

| 模块/包 | 文件（新增/修改） | 新职责 | 覆盖 |
|---|---|---|---|
| 连接元数据 | `constant/metadata.go`、新增 `constant/metadata_smart.go`（或同文件内定义） | 引入连接级共享 Smart 状态（UUID、原始 Host、DstIPASN、SmartTarget、SmartDistribution、SmartCandidateCount、SmartBlock）；`Pure()` 共享状态、`Clone()` 独立复制；`MarshalJSON` 在锁内生成快照，保持 JSON 字段不变 | R2、R6 |
| 路由/匹配 | `tunnel/tunnel.go` | `match` 以纯预览探测链，先计算并写入规则级 Smart 覆盖；TCP hosts/UDP 路径通过共享状态传播 Smart 字段与原始 Host；tracker 创建后 UUID 对传递副本可见 | R1、R6 |
| Smart 组选路 | `adapter/outboundgroup/smart.go`（建议拆 `smart_selection.go`、`smart_runtime.go`、`smart_probe.go`，保持导出 API 不变） | `previewProxy` 纯只读；`selectProxies` 单次决策（接受 `context`）；连接级决策记忆；`selected` 同步；`EffectiveDistribution` 统一校验后值 | R1、R2、R12 |
| Smart 统计/任务 | 同上 `smart_runtime.go`/`smart_probe.go`；`component/smart/lightgbm/collector.go` | 不可变 `connectionStatsJob`；`statsRuntime` 状态机；全局快速 worker 池 + 独立探测调度器；探测/采集可取消；`Close` 有界等待；`Start()` 启动定时任务；`Close` 幂等 | R2、R3、R8、R10 |
| 存储队列 | `component/smart/common.go`、新增 `component/smart/queue.go` | `operationQueue`：map + 顺序列表，upsert/点查 O(1)，支持按前缀快照与批量 drain；阈值语义保持 50–300 | R4、R8 |
| 存储索引 | 新增 `component/smart/index.go`、修改 `stats.go`/`memory.go`/`cachefile.go` | 分组索引与解析缓存、ASN 聚合、预取/排名点查、版本与失效；缓存字节预算与 LRU 组淘汰；所有写/刷写/删除/清理路径一致维护 | R4、R7 |
| 统计持久化 | `component/smart/cachefile.go`、`common.go`、`stats.go`、`memory.go` | `BatchSave` 成功后清理 pending；失败保留待重试（有界）；按 key 更新/失效缓存与索引；`RemoveNodesData`/`FlushByLevel`/`CleanupOldRecords` 全量清理对应索引/缓存 | R7 |
| 统计管理器 | `tunnel/statistic/manager.go`、`tracker.go` | 分离 `smartTarget` 与 `smartASN` 索引；纯 ASN key；按连接记录已索引 key；`IndexSmartASN(id, asn)` 支持延迟补索引；UUID 通过 metadata 同步 setter 写入 | R5、R2、R6 |
| LightGBM | `component/smart/lightgbm/lightgbm.go`、新增 `manager.go`（或内部状态机）、`collector.go`、`component/updater/update_lgbm.go`（如需要） | 异步模型加载/下载；原子临时文件+校验+rename；失败状态可重试/`ReloadModel` 可用；异步 CSV 写入；模型不可用回退传统算法并限频告警 | R9、R3、R8 |
| 系统内存 | `component/smart/common.go`、新增 `memsys_linux.go`（`linux \|\| android`）、`memsys_windows.go`、`memsys_darwin.go`、`memsys_freebsd.go`、`memsys_other.go` | 平台 API/文件直读；返回 `(usage, ok)`；回退常量 0.5；限频告警；`AdjustCacheParameters` 在失败时保持现状（首次用回退） | R11 |
| 配置/规则校验 | `config/config.go`、`adapter/outboundgroup/parser.go`、`rules/parser.go`、`adapter/outboundgroup/smart.go`、`docs/ui-smart-distribution-compatibility.md`、必要时 `docs/config.yaml` | 统一 `ValidateSmartDistribution`/`ValidateSmartCandidateCount`（严格 1–10）；区分组字段缺失与显式非法；API 输出生效值；PATCH 复用同一校验函数 | R12 |
| 生命周期入口 | `hub/executor/executor.go`、`adapter/outboundgroup/smart.go` | `updateProxies` 后对 Smart 组调用 `Start()`；`closeSmart` 调用幂等 `Close()`；全局任务移出实例闭包 | R10 |
| 管理 API 路由 | `hub/route/configs.go`（PATCH Smart 全局字段，复用统一校验与错误语义）、`hub/route/connections.go`（WebSocket `interval` 握手前校验：`<=0`/非数字/溢出值返回 400，不 panic，合法值与缺省 1000ms 行为不变）、新增 `hub/route/connections_test.go`、`docs/ui-smart-distribution-compatibility.md` | PATCH 校验/生效与配置解析一致；`/connections` 参数边界校验不改变快照 JSON 与帧格式 | R15、R16 |

### 3.2 模块边界与依赖方向

- `constant` 只定义元数据共享状态与获取/设置方法，不依赖 `component/smart`/`outboundgroup`。
- `component/smart` 仍是存储/统计/索引实现，依赖 `constant`、`common/*`、`bbolt`；不反向依赖 `outboundgroup`/`tunnel`。
- `adapter/outboundgroup` 依赖 `component/smart` 与 `tunnel/statistic`；`tunnel/statistic` 不应依赖 `outboundgroup`（若需 ASN 归一化，放在 `constant` 的纯函数或 `component/smart` 的公共函数，避免循环依赖）。
- `tunnel` 依赖 `adapter`/`constant`，不直接操作 Smart 内部字段；只能通过 `Smart` 接口与 metadata 访问器交互。
- `lightgbm` 依赖 `component/smart`（现有关系保持），模型管理器仅暴露 `CurrentModel()`/`EnsureAsync()`/`ReloadModel()` 等非阻塞接口；`Smart` 不持有不可更新的模型指针。

### 3.3 关键模块协作时序（修复后目标）

```mermaid
sequenceDiagram
  participant T as tunnel.match
  participant M as C.Metadata(shared)
  participant S as Smart
  participant D as Dial/ListenPacket
  participant W as stats worker
  participant ST as Smart Store index
  T->>T: rule.Match + 纯预览 Unwrap(不选路)
  T->>M: 写入 SmartTarget/SmartBlock/规则覆盖值
  T->>S: DialContext(ctx, dialMeta 共享 state)
  S->>M: 读取 target/ASN/规则覆盖(连接级决策记忆)
  S->>ST: 查询 sticky/prefetch/索引最佳节点(单次)
  S->>S: filter + weighted(RR 仅一次)
  S-->>D: 返回连接 + 关闭回调(捕获共享 state)
  D->>M: SetUUID(tracker 写入共享 state)
  D-->>W: 关闭时提交不可变快照 job(非阻塞)
  W->>ST: 快路径更新记录/权重/入队
  W-->>W: 探测/DNS/CSV 交由独立可取消调度
  ST->>ST: 索引随写入/刷写/删除保持一致
```

---

## 4. 核心数据结构与接口

> 以下为设计级签名/结构；实际实现须保持公开方法与 JSON 字段兼容，具体私有命名可由 Developer 调整，但语义与约束不变。

### 4.1 连接元数据共享 Smart 状态（R2、R6）

**问题**：同一连接存在多个 `*Metadata` 副本（`Pure()` 在 hosts/DNS mapping 场景产生副本），tracker 写 UUID/统计读取字段需要跨副本可见；同时 `DstIPASN`/`SmartBlock`/`SmartTarget` 等字段会被选路、API、统计管理器并发访问。

**设计**：

```go
// constant 包内（导出或提供方法；JSON 输出不新增字段）
type metadataSmartState struct {
    mu                  sync.RWMutex
    uuid                string
    originalHost        string // Pure 清空 Host 前的真实域名
    dstIPASN            string
    smartTarget         string
    smartDistribution   string
    smartCandidateCount int
    smartBlock          string
}

type Metadata struct {
    // ...现有字段保持 JSON 输出不变...
    smart *metadataSmartState `json:"-"`
}
```

- `Metadata` 开启 Smart 状态：提供 `ensureSmartState()`（在连接入口/`Pure()`/`Clone()`/tracker 设置前初始化；实现需保证指针初始化无数据竞争，可用入口显式初始化 + 内部 `sync.Once`/包级初始化锁，不能复制锁值）。
- 访问器：
  - `GetUUID()/SetUUID(v)`（tracker 使用 `SetUUID` 写入；`Smart` 关闭回调、`findSameConnection`、`checkNodeQuality` 使用 `GetUUID`）
  - `GetDstIPASN()/SetDstIPASN(v)`（选路/ASN 解析写入，统计管理器、`MarshalJSON`、模型输入读取）
  - `GetSmartTarget()/SetSmartTarget(v)`、`GetSmartDistribution()/SetSmartDistribution(v)`、`GetSmartCandidateCount()/SetSmartCandidateCount(v)`
  - `GetSmartBlock()/SetSmartBlock(v)`（复用已有语义，改为走共享状态锁）
  - `OriginalHost()`：返回 `originalHost`（无则返回 `m.Host`），供统计目标归并使用，避免 `Pure()` 清空 Host 后按 IP 归并
  - `SnapshotForStats() StatsMetadata`：在锁内导出不可变值结构（见 4.3），供统计 job 使用
- **`Pure()` 语义**：当需要清空 Host 返回副本时（DNSMapping/DNSHosts 且 DstIP 有效），副本与原对象**共享 `smart` 指针**，并确保共享状态中记录原始 Host；无副本时返回原对象也确保状态已初始化。这样 tracker 对原对象 `SetUUID` 后，Smart 回调持有的副本通过共享状态读到 UUID；`SetSmartBlock`（API）也能被回调/统计看到。
- **`Clone()` 语义**：为隔离不同连接/包，`Clone()` 复制 Smart 状态值到独立 `metadataSmartState`（不共享指针），或在新 clone 上按现有值初始化独立状态；不得与源对象共享可变状态。
- **`MarshalJSON()`**：在读取快照时对共享状态加读锁，构造临时副本/重写字段快照后再 `json.Marshal`（避免持锁序列化长耗时）。导出 JSON 字段名与省略规则保持现状：`id,omitempty`、`smartBlock`、`smartTarget`、`smartDistribution,omitempty`、`smartCandidateCount,omitempty`、`destinationIPASN` 等。
- **访问迁移要求**：所有跨 goroutine 读写的 Smart 派生字段（尤其 `DstIPASN`、`UUID`、`SmartBlock`、`SmartTarget`、`SmartDistribution`、`SmartCandidateCount`）通过访问器或快照读写；仓库中直接字段访问点约 100 余处（`DstIPASN` 17、`UUID` 67、`SmartTarget` 25 等），实现时逐一核对：构造阶段单 goroutine 写可直接写字段但须同步到状态；对外发布后只用访问器/快照。若保留导出字段镜像，必须保证写入同时更新状态且并发读不直接读裸字段。
- **兼容注意**：`Pure()` 副本的 `Host` 仍为空（保持拨号协议不发送 Host 的原语义）；仅通过共享状态保留原始域名供 Smart 统计/选路目标使用；TCP tracker 仍使用原对象（已有字段完整），Smart 回调通过共享状态关联。

**R6 hosts 场景验证点**：hosts 命中 TCP 路径中，`dialMetadata` 的 `Host` 为空、`DstIP` 为 hosts 解析结果；Smart 回调捕获 `dialMetadata`，关闭时 `GetUUID()` 能取到 tracker UUID；统计 job 的目标使用 `OriginalHost()` 计算 `GetEffectiveTarget` 得到域名通配符而非 IP；普通连接、UDP 路径行为不回归。

### 4.2 Smart 选路接口（R1、R2、R12）

```go
// 选路结果（仅在一次决策中产生）
type selectionDecision struct {
    mode            string
    candidateCount  int
    target          string
    asn             string
    resultNames     []string
    resultWeights   []float64
    candidates      []C.Proxy // 过滤后候选列表
    chosen          C.Proxy   // weighted 模式已选中的单节点；sticky 为 nil
}

// 纯只读预览：不写 metadata、不写缓存、不推进 RR、不消耗随机数、不触发 DNS/网络
func (s *Smart) previewProxy(metadata *C.Metadata, proxies []C.Proxy) C.Proxy

// 唯一决策入口（由 DialContext / ListenPacketContext 调用一次；接受 ctx 以便可取消 DNS）
func (s *Smart) selectProxies(ctx context.Context, metadata *C.Metadata, proxies []C.Proxy) ([]C.Proxy, string)
```

**拆分规则**：

1. `Unwrap(metadata, touch)`：
   - 读取固定节点 `selected`（同步读）；若存在匹配返回之。
   - 否则调用 `previewProxy`，只基于只读快照与索引（sticky unwrap cache / prefetch cache / 索引化 `GetBestProxyForTarget` 读取）计算候选首节点，**绝不调用**会写状态或推进 RR 的路径；不修改 `metadata`（不写 `SmartTarget`/`DstIPASN`，目标/ASN 用局部变量计算；ASN 缺失时预览不触发 DNS，使用空/现有值）。
   - `IsL3Protocol` 使用 `previewProxy`，只读。
2. `selectProxies`：
   - 仅由 `DialContext`/`ListenPacketContext` 调用，且每个连接每个 Smart 组只决策一次。决策前读取规则级覆盖（由 tunnel 已写入）与组配置，计算有效 `mode`/`candidateCount`（已校验范围 1–10；运行时防御性 clamp 仅作兜底且与 API 值一致）。
   - `getASNCode(ctx, metadata)`：`preferASN` 的 DNS 解析使用传入 `ctx` + `resolver.DefaultDNSTimeout`；结果通过 `SetDstIPASN` 写共享状态；拒绝在统计 worker 中做 DNS。
   - `target` 使用 `smart.GetEffectiveTarget(metadata.OriginalHost()/Host, DstIP)`，写 `SetSmartTarget` 仅在这里发生（预览使用局部计算）。
   - 决策缓存查询：`sticky` 的 unwrap 缓存 → prefetch 缓存 → 索引化 `GetBestProxyForTarget`；不引入新的随机/RR 消耗。
   - 过滤：`filterProxies`（保持原逻辑与优先级/失败屏蔽/健康检查过滤语义），只读 `selected`/blocked/hostStatus 快照。
   - 非 sticky：`weightedRoundRobin` 或 `weightedRandom` 仅调用一次。
3. **连接级决策记忆**：在 `metadataSmartState` 中增加按 `组名+网络` 的决策缓存（如 `decisions map[string]*selectionDecision`，一次性写入，随后读返回）。同一连接 `DialContext`/`ListenPacketContext` 被重试或再次进入时复用第一次决策的候选与结果，不再推进 RR/随机数；新连接/新 `Clone` 不共享该记忆。说明：这会改变外层重试时重新选路的旧行为，符合 R1“一次连接只决策一次”；如用户希望重试重新选路需另行确认（当前按需求执行）。
4. **`filterProxies` 纯化**：不修改 `metadata`、不写存储（现有 `GetBlockedNodes`/`GetHostStatus`/`GetUnwrapResult` 均读缓存/索引）；`Unwrap` 预览路径不得触发任何写入/异步任务。`GetBestProxyForTarget` 在索引未命中时的加载仅影响内部缓存，不改变选路状态（不属于 RR/随机状态）；预览路径可只使用已有缓存/索引，避免探测期间触发全量扫描。
5. **并行拨号失败 job**：`singleDialContext` 提交 job 时生成不可变快照（不持有共享 `Metadata` 指针给 worker）；多 goroutine 并行失败不会竞争写 metadata。

**R1 tunnel.match 改造要点（`tunnel/tunnel.go`）**：

- 当前流程“先 `Unwrap` 遍历链探测，后写规则级字段”。目标流程：
  1. 对匹配规则，若为 smart 规则类型，先根据规则计算 `SmartTarget` 与规则级 `smart-distribution`/`smart-candidate-count` 参数（只写局部变量亦可）；对 `SmartDistributionRule` 读取覆盖值并校验（已由 rules 解析校验）。
  2. 遍历适配器链时仅调用纯 `adapter.Unwrap(metadata,false)`（不产生选路决策/不推进状态）判断链中是否含 `C.Smart`、`C.Pass`、`C.Rematch`，保持 Pass/Rematch/嵌套链现有控制流与元数据清理行为。
  3. 在返回 `adapter` 前把 Smart 相关字段（`SmartTarget`、`SmartBlock`、`SmartDistribution`、`SmartCandidateCount`）写入 metadata（若链无 Smart 则按现状清空）。由于探测无决策，首次真正决策在 `DialContext`/`ListenPacketContext`，规则覆盖必将生效；且字段在任何选路/拨号前已就绪。
- `resolveMetadata` 的 `CheckPassRule` 链遍历同样使用纯 `Unwrap`，不推进状态。
- UDP 路径（`tunnel.go` handleUDPPacket）：在 `resolveMetadata(metadata)` 完成后、`proxy.ListenPacketContext` 调用**之前**，确保 `dialMetadata`（`Pure()` 可能产生的副本）通过共享状态获得 SmartTarget/Host/规则覆盖/SmartBlock；保留 `Pure()` 清空协议的 Host 语义但统计/选路使用原始 Host；tracker 创建所用 metadata 与 Smart 回调 metadata 共享同一状态，UUID 双向可见。
- TCP hosts 路径（`tunnel.go` ~581）：保留 `Pure()` 拨号用副本；共享状态保证 UUID/原始 Host/SmartTarget/规则字段传递；不再依赖副本上被清空的 Host 做目标归并。

### 4.3 统计运行期数据结构（R3、R8、R10）

**不可变统计 job**（提交时抓取）：

```go
type StatsMetadata struct {
    UUID                string
    Host                string
    OriginalHost        string // 目标归并/模型输入用
    DstIP               netip.Addr
    DstPort             uint16
    NetWork             C.NetWork
    SmartTarget         string
    SmartDistribution   string
    SmartCandidateCount int
    SmartBlock          string
    DstIPASN            string
}

type connectionStatsJob struct {
    smart              *Smart
    meta               StatsMetadata // 不可变值快照；不由 worker 回写共享 Metadata
    proxy              C.Proxy
    connectTime        int64
    latency            int64
    uploadTotal        int64
    downloadTotal      int64
    maxUploadRate      int64
    maxDownloadRate    int64
    connectionDuration int64
    tcpStats           *tcpstats.Stats
    err                error
    submittedAt        time.Time
}
```

- `connectionStatsJob` 不再携带共享 `*C.Metadata` 指针（或仅在创建时用快照转换）；worker 内部如需私有 metadata（模型输入接口需要），基于 `StatsMetadata` 构造私有临时对象，不触碰 tracker/API 可见对象。
- 关闭回调（`registerClosureMetricsCallback`/`registerPacketClosureMetricsCallback`）在 `statistic.DefaultManager.Get(meta.GetUUID())` 后抓取 `StatsMetadata` 并提交；获取 tracker 信息均在回调线程完成（轻量原子读），不执行网络/DNS/磁盘操作。
- **快路径 worker**：全局 `statsWorkerPool`（容量 4096，worker 数 `min(GOMAXPROCS,4)`，可测试注入容量/worker 数），只做：
  - 记录更新（`AtomicStatsRecord` 受已有目标节点锁保护）、权重计算（模型可用则预测，否则传统算法并记录回退）、`UpdateHostStatus` 同步部分、`saveStatsRecord`（O(1) 入队）、必要时异步转交探测/采集。
  - 不再同步执行 `StatusTest`、DNS 解析、CSV 写盘、无条件字符串格式化日志（`log.Level()` 守卫）。
- **按 Smart 的统计状态机**：

```go
type statsState int
const (
    statsRunning statsState = iota
    statsClosing
    statsClosed
)

type statsRuntime struct {
    mu           sync.Mutex
    state        statsState
    wg           sync.WaitGroup // 仅快路径已接受 job
    droppedQueue atomic.Int64   // 全局/实例队列满丢弃计数
    droppedClosed atomic.Int64  // 关闭后到达/未完成丢弃计数
    cancel       context.CancelFunc
    probeSched   *probeScheduler
}
```

- `submitConnectionStats`：
  1. 加锁检查状态：`closing/closed` 直接返回（不计入队列满；累计 `droppedClosed` 便于观测，不阻塞回调）。
  2. `running`：`wg.Add(1)`，非阻塞写入 worker 队列；队列满：`wg.Done()`、`droppedQueue.Add(1)`、触发限频 Warn（例如每 10s 最多一次，包含累计丢弃数），返回。
- `Close()`（幂等，state 保护）：
  1. 若已 closed 直接返回；置 `closing`（拒绝新 job）。
  2. `s.cancel()` 取消实例定时任务与探测/异步任务上下文。
  3. 有界等待快路径 `wg`（常量如 `smartCloseWait = 2s`，可测试注入）：等待已接受 job 完成；正常情况下最后连接统计在毫秒级完成并写入队列/记录，不丢失。
  4. 超时：置 `closed`，未处理 job 在 worker 侧检查到实例状态后跳过并计数（`droppedClosed`）；不再无限等待。
  5. 触发队列刷新：不阻塞重载路径长时间；优先由全局定时刷写/异步刷新完成，若同步 `FlushQueue` 则使用短超时/后台执行并记录错误；不改变“重载快速恢复流量”的目标。
  6. 清理 `degradedConns` 与实例资源；所有步骤幂等。
- **探测调度器（`probeScheduler`）**：
  - 独立于 stats worker 的有限并发 worker（例如 2–4 个），任务带 context（派生自 Smart ctx + 超时 `C.DefaultTCPTimeout`），可取消；`StatusTest` 函数作为可注入字段（测试替换为慢/可控探测）。
  - 去重/冷却（R13 正式实现，已确认纳入）：按 `(group, config, wildcardTarget, node)` 维护 in-flight 与最近探测时间；同一键并发只保留一个探测；冷却窗口内不重复探测，避免探测风暴；`StatusTest` 判定标准（非 2xx 即失败）与探测 URL 策略保持不变（R13 确认边界，见 §4.10.1）。
  - 探测结果回到统一的 `applyQualityProbeResult`：按原语义调用 `UpdateHostStatus`（`failure/checked/code=2`）与 `findSameConnection`（仅当 failure/degraded），并记录日志；不阻塞快路径。设计说明：探测变为异步后，单次连接的权重降级标记/屏蔽会在探测完成后生效（最终一致）；需要在测试与文档中明确此行为变化。
  - 探测结果异步生效（最终一致）为本架构既定设计（D4）；若测试表明该语义影响既有行为，Developer 可在不改变 R3“可取消、不阻塞其他任务、Close 有界”目标的前提下，改用独立同步探测 worker（带超时/可取消）作为替代实现，并在实施记录中说明。R13 只约束探测节奏与并发，不改变判定/URL。
- **DNS 解析**：`preferASN` 的解析在 `selectProxies(ctx,...)` 完成（可取消），不进入统计 worker；解析失败写 `"unknown"` 并告警限频；若选路时无 ctx 调用方（内部测试）使用带超时的背景 ctx 包装。
- **异步采集器（`lightgbm/collector.go`）**：
  - `DataCollector` 增加有界 channel（如 1024）与独立 writer goroutine；`AddSample` 先做采样/特征准备后非阻塞入队（满则丢弃计数+限频告警，保持采集可观测）；后台批量写 CSV、维护文件大小上限；`CloseAllCollectors`/`InitCollector` 负责停止/刷新（有界等待）。
- **全局任务与 `Start`/`Close`**：
  - `NewSmart` 仅初始化结构/校验配置，不启动 goroutine、不加载 ASN/模型；`Smart.Start()` 幂等（once/state）启动实例定时任务（`startTimedTask`）并初始化 ASN 数据库、异步请求模型（如需）。
  - 全局任务（`AdjustCacheParameters`、周期 `FlushQueue`）移到包级函数，以 `globalTasksOnce` 在首次 `Start` 时启动，闭包不捕获某个 Smart 实例；不随实例关闭而停止（进程生命周期），不持有已关闭实例状态。
  - `hub/executor/executor.go`：在 `updateProxies` 完成后对当前 Smart 组调用 `Start()`（在 `OnRunning` 前或后均可；定时任务会等待 `tunnel.Status()==Running`）；`closeSmart()` 调用 `Close()`（幂等）。解析失败/未应用不会调用 `Start()`，因此不泄漏 goroutine。

### 4.4 存储层：队列、分组索引、字节预算与一致性（R4、R7、R8）

#### 4.4.1 操作队列 O(1)

```go
type operationQueue struct {
    mu        sync.RWMutex
    ops       map[string]StoreOperation // key = formatOperationKey
    order     []string                  // 去重后的 key 顺序（可选，用于确定性 flush）
    threshold int                       // 由 GetBatchSaveThreshold 动态读取
}
```

- `AppendToGlobalQueue(operations...)`：对每个 op 计算 key，一次 `mu.Lock` 批量 map upsert（已存在 key 覆盖 data，保持最新语义），不再重建整个 map/slice；达到阈值时在锁内复制待刷写快照并清空 map/order，锁外异步 `BatchSave`（与现行为一致，但避免每连接 O(队列大小) 分配）。
- 读取：
  - 单 key 查询：`queue.Get(key)` O(1)，替代遍历快照（`GetSubBytesByPath` singleKey 路径）。
  - 前缀查询（GetAllStats/GetActiveTargets/Cleanup 等低频路径）：在锁内遍历 `ops`（上限 ≤ 300）按前缀过滤；或调用方优先走分组索引/DB 点查。
- `drainGlobalQueue`/`filterQueue*`/`removeNodesFromQueue` 在队列锁内完成，语义保持。
- 测试钩子：队列容量/阈值通过 `globalCacheParams`（已有）或内部测试设置；保持默认阈值范围 [50,300]。

#### 4.4.2 分组索引（核心性能结构）

现状 `dbResultCache` 缓存整个组的 `map[string][]byte`，导致每次单点查询复制/遍历大 map 并重复反序列化。改为**按组、按 key 的解析索引 + 版本**：

```go
type groupKey struct{ config, group string }

type statsSummary struct {
    lastUsed int64
    weights  map[string]float64 // 仅保留权重键（tcp/udp/tcp_asn:<asn>/udp_asn:<asn>）
    size     int                // 估算内存（字节）
}

type asnAgg struct {
    // 以 lastUsed 的小时桶聚合权重和，查询时按当前时间衰减系数计算
    buckets map[int64]float64
    count   int64
}

type groupState struct {
    mu         sync.RWMutex
    loaded     bool // 是否已从 DB 加载基础数据
    stats      map[string]map[string]*statsSummary // target -> node -> summary
    asn        map[asnQueryKey]map[string]*asnAgg  // {asn, isUDP} -> node -> agg
    prefetch   map[string]*PrefetchMap             // target -> parsed pm
    nodeStates map[string][]byte
    hostStatus map[string]*HostStatus
    ranking    map[string]*NodeRank
    bytes      int64
    lastAccess int64
}
type asnQueryKey struct {
    asn   string
    isUDP bool
}
```

- **统计索引**：
  - 写入/读取路径在 `groupState.stats` 维护 `statsSummary`；解析只做一次，后续 `GetBestProxyForTarget` 直接读取 target 下节点 summary，按 `weight * GetTimeDecayWithCache(lastUsed, now, 0.4)` 计算并排序（O(节点数)）。
  - **ASN 聚合**：当某条 stats 记录含 `tcp_asn:<asn>`/`udp_asn:<asn>` 权重时，更新 `asn[{asn,udp}][node].buckets[lastUsed/3600] += weight` 与 `count++`（替换旧记录时减去旧贡献）。查询时对每个节点按 bucket 计算 `sum(weightSum * decay(bucket*3600, now)) / count`；结果可再以 `(asn,isUDP,indexVersion,now/60s)` 做短期结果缓存，使重复查询 O(节点数×少量桶) 或 O(节点数)。避免每次遍历/反序列化所有目标。
  - 记录被删除/刷新替换时同步减去旧贡献，保证 `RemoveNodesData`/`Flush` 后不复活。
- **预取索引**：
  - `groupState.prefetch[target]` 直接存解析后的 `PrefetchMap`（含 TCP/UDP/Ref 字段）；`GetPrefetchResult` 为 O(1) map 查表 + 处理 ASN ref（也是 map 查表），无 JSON 反序列化、无整组扫描。
  - `StorePrefetchResult` 先用索引读取现有 target/asn pm（不存在则按单 key 读 DB 初始化），修改后写回队列并同步更新索引（写穿）。
- **节点状态/失败状态/排名**：
  - 低频类型保留按 key 的读取，但不再缓存整组大 map；可维护独立小缓存（按字节预算）或直接单 key `DBViewGetItem`/小范围前缀扫描；`GetNodeStates`/`GetHostStatus` 对单 key 走点查/缓存。
- **懒加载与一致性**：
  - 索引未加载（`loaded=false`）时，对目标/组首次查询从 bbolt 读取该组基础数据并解析建索引（控制内存预算内）；后续读写走索引。
  - 索引数据结构与待刷写队列关系：**写穿**（`AppendToGlobalQueue` 对 stats/prefetch/nodeState/hostFailures/ranking 同时更新对应索引）确保查询立即可见最新待刷写值；`BatchSave` 成功后队列条目清除但索引内容不变；`BatchSave` 失败保留队列（重试）且不清除索引，避免数据丢失。
  - **版本/失效**：全局/组级 `generation` 与 `invalidateGroup/invalidateConfig/invalidateAll`；直接 DB 写入（`DBBatchPutItem`/`DBBatchDeletePrefix`）后根据 key 前缀失效对应组索引/缓存；`FlushQueue` 不使索引失效（已写穿），但清理可能过期缓存项；`RemoveNodesData` 删除节点时更新/删除索引内该节点贡献并清除相关 record/unwrap/hostStatus/blocked 缓存；`FlushByLevel`/`clearCache` 清空对应范围索引与缓存。
  - 索引操作在 `groupState.mu` 下完成；大范围 flush/remove 可在持有写锁下清空内存索引，再执行 DB 删除（或用 generation 阻止读回旧数据）；读路径在版本变化时重载。避免在命令中持有锁执行长网络操作（存储无网络）。
- **内存预算（R4.4）**：
  - 统一 `cacheBudget`：估算每类缓存条目字节（key + value + 结构开销），总预算与分组索引预算由 `globalCacheParams`（依据 `MaxTargets`/系统内存）配置，并支持内部设置/测试开关。
  - 淘汰策略：组级 LRU（记录 `lastAccess`/`bytes`），超预算逐出最久未访问组；单条过大（如单组/单值超过 `maxEntryBytes`）不进入缓存，避免单值导致无界增长；索引大小随 `MaxTargets`（500–5000）和内存占用动态调整，且 `Resize` 类操作在锁内完成、不替换并发可见指针。
  - 保留 `dbResultCache` 仅用于低频兼容读取或改为受同一字节预算限制且限制单值大小；热路径不再依赖整组 map 缓存。`recordCache` 改为按字节/条目预算（默认明显大于当前 125，例如预算下 500–2000 条或按估算字节动态），避免频繁回源与 JSON 反序列化；`unwrapCache`/`blockedNodesCache`/`hostStatusCache` 同样纳入预算/上限。

#### 4.4.3 查询行为重定义（保持公开方法签名）

| 方法 | 新实现要点 | 复杂度/目标 |
|---|---|---|
| `GetBestProxyForTarget(group,config,target,asn,isUDP)` | 无 ASN：`groupState.stats[target]` 直接遍历节点 summary；带 ASN：`groupState.asn[{asn,isUDP}]` 聚合桶 + 结果短期缓存；不再调用 `GetAllStats`/全量反序列化 | O(节点数) / ASN O(节点数×桶数) 或缓存 O(节点数)；目标：无 ASN ≤0.5ms，ASN ≤2ms（200×30） |
| `GetPrefetchResult` | `groupState.prefetch` O(1) 查表（含 ASN ref），不再经 `GetSubBytesByPath`/`loadPrefetchMap` JSON 解析整组 | 命中 ≤50µs 且不随组内目标数增长 |
| `GetStatsForTarget(group,config,target,proxy)` | proxy 非空：优先 `recordCache`/index 单点解析或 `queue.Get(key)` + `DBViewGetItem(key)`；proxy 空：直接扫描 target 前缀（DB cursor 对 target 前缀范围）或遍历索引 target 节点 map；不再全量扫描组 map | 存在/缺失均低开销；不再 1.45–1.85ms 缺失扫描 |
| `GetAllStats` | 从 `groupState.stats` 基于索引构造结果（或对未加载组一次读取解析），避免重复反序列化；如返回 map 需复制，仅低频调用；热点调用方改用索引/快照接口 | 减少重建成本，不破坏调用方语义 |
| `GetNodeStates`/`GetBlockedNodes`/`GetHostStatus` | 单 key 点查 + 小缓存/字节预算；读取已有 `hostStatus` 共享锁保护；过滤过期项逻辑保持 | 不再整组扫描复制 |
| `GetActiveTargets` | 从索引构建活跃目标集合；R14（已确认纳入）：按 `(target, asn, isUDP)` 去重，堆中旧 `lastUsed` 条目移除或惰性丢弃并重建，保持数量上限与排序语义（见 §4.10.2） | 单次组遍历 O(目标×节点)（或增量维护） |
| `RunPrefetch` | 开始获取一次组索引快照/只读视图；`GetActiveTargets` 与每个 active target 查询复用该快照；`StorePrefetchResult` 用具索引；避免重复 `GetAllStats`；debug 字符串格式化受 `log.Level()` 守卫 | 200×30 ≤200ms，500×30 线性增长 |
| `GetNodeWeightRanking` | 复用一次索引/快照遍历活跃目标；预取结果点查索引；不逐目标触发全量读取 | 与 `RunPrefetch` 同阶 |
| `recordConnectionStats`/`getHistoryConnectStats` | 通过 `GetOrCreateAtomicRecord` 使用 key 级创建同步 + `recordCache`/单点读取；更新走已有分片 target-node 锁；写队列 O(1) | 每连接热路径低分配/低延迟 |

**`GetOrCreateAtomicRecord` 原子创建**：使用独立于 `GetTargetNodeLock` 的按 cacheKey 分片锁或 `singleflight`（避免与 `recordConnectionStats` 已持 target-node 锁死锁）：先查 `recordCache`，未命中加创建锁后二次检查，读取 DB/队列单点数据（不触发整组扫描），构造后写入缓存返回同一指针；确保拨号路径与 worker 并发不产生两份记录。

### 4.5 ASN 关联索引（R5）

**接口/结构（`tunnel/statistic/manager.go`）**：

```go
type Manager struct {
    // ...
    smartTargetIDs xsync.Map[string, *xsync.Map[string, bool]] // target -> conn IDs
    smartASNIDs    xsync.Map[string, *xsync.Map[string, bool]] // pure ASN -> conn IDs
    smartConnKeys  xsync.Map[string, *smartConnIndexKeys]      // conn ID -> 已索引的 target/asn 集合，便于精确 Leave
}

type smartConnIndexKeys struct {
    mu     sync.Mutex
    target string
    asns   map[string]bool
}

func NormalizeASNCode(raw string) string // 取首个空格前纯 ASN；""/"unknown" 归一化为空
func (m *Manager) Join(c Tracker)        // 索引 target；若 Metadata.GetDstIPASN() 可用则索引纯 ASN
func (m *Manager) IndexSmartASN(id, rawASN string) // ASN 延迟可用时补索引（幂等）
func (m *Manager) Leave(c Tracker)       // 根据 smartConnKeys 精确移除 target 与所有 ASN 条目
func (m *Manager) GetSmartTargetIDs(target, rawASN string) map[string]bool // 查询 target 索引 + 纯 ASN 归一化后的 ASN 索引
```

- 拆分 target 与 ASN 两个 map，避免 target 字符串与 ASN 数字键空间碰撞；原有 target 维度行为不变（`target` 查询结果保持）。
- `joinSmartTarget` 不在 Join 时写入完整 `"13335 Cloudflare"`；改用 `NormalizeASNCode`。`leaveSmartTarget` 清理精确 key（需考虑 Metadata 的 ASN 在连接期从空变为纯 ASN 的情况）。
- `preferASN` 延迟解析：在 ASN 首次写入 metadata（选路 `SetDstIPASN` 后或统计/探测发现时）调用 `Manager.IndexSmartASN(trackerID, asn)`（在 `Smart` 侧或通过 tracker 更新回调）；即使 Join 时无 ASN，后续查询也可命中。若 ASN 由 `getASNCode` 在选路时已写入，则 Join 直接索引；测试覆盖延迟路径。
- `GetSmartTargetIDs(target, asn)` 内部规范化入参（支持 `"13335 Cloudflare"` 或 `"13335"`），返回并集，且不修改原有 target 条目。

### 4.6 LightGBM 模型管理器与下载（R9）

```go
// component/smart/lightgbm 内（可新文件 manager.go）
type ModelManager struct {
    mu        sync.RWMutex
    model     *WeightModel
    loading   bool
    lastErr   error
    lastAttempt time.Time
    retryAfter  time.Duration // 失败退避
}

var defaultModelManager = &ModelManager{}

func CurrentModel() *WeightModel      // 非阻塞；未就绪返回 nil
func EnsureModelAsync()               // 触发一次异步加载/下载（幂等/合并）
func ReloadModel()                    // 重载：文件存在则加载，不存在/无效可按策略触发异步下载；smartModel==nil 时不再跳过
func downloadModel(path string) error // 临时文件→HTTP 状态检查→校验→fsync/close→os.Rename 原子替换；失败清理临时文件
```

- `GetModel()` 保持兼容但**非阻塞**：不再使用 `modelOnce` 永久失败语义；首次调用可触发异步加载并立即返回 `nil`/当前模型（如现有调用方期望同步模型，则改由 `Smart`/`Start` 调 `EnsureModelAsync` 并在统计时动态取 `CurrentModel()`）。需检查所有调用点并统一为动态获取；`Smart.InitSmart` 不再阻塞下载。
- 失败恢复：`EnsureModelAsync` 成功/失败都记录状态、限频告警；失败后允许通过（a）后续定时重试（退避上限，可配置间隔）；（b）`ReloadModel()`/更新接口；（c）配置重载再次触发 `EnsureModelAsync`，无需重启进程。
- 原子替换：`downloadModel` 在目标目录创建临时文件（`os.CreateTemp(dir, ".Model.bin.tmp-*")`），检查 HTTP 2xx、限制/校验模型可被 `leaves.LGEnsembleFromFile` 加载，`Close` 后 `os.Rename` 覆盖目标；失败删除临时文件并保留旧模型；旧模型不被破坏。更新器 `UpdateLgbmModel` 已有临时校验，确认写入最终文件也走原子替换（必要时复用同一 helper）。
- 回退可观测：`Smart.recordConnectionStats` 使用 `CurrentModel()`；`s.useLightGBM && model != nil` 才预测，否则传统算法并 `ModelPredicted=false`；在模型首次不可用/恢复时输出限频 Warn/Info（不刷屏），用户可通过现有调试日志中 weightSource 观察。
- `WeightModel` 并发安全：预测路径在 `RLock` 下读取 `model`/`transforms`；`loadModel` 在 `Lock` 下替换；`lastUpdate` 等访问均加锁；`ReloadModel` 使用 `singleflight` 合并并发重载。
- 采集器异步化（与 R3/R8 共用）：`DataCollector.AddSample` 入队非阻塞；后台 writer 负责文件初始化/写入/大小限制/重建；`Close` 有界刷新；对采集丢弃计数/限频告警。

### 4.7 系统内存探测（R11）

```go
// component/smart/common.go 或新文件
const fallbackMemoryUsage = 0.5
func GetSystemMemoryUsage() float64 // 兼容导出；内部调用平台实现，失败返回 fallback
func getSystemMemoryUsage() (usage float64, ok bool) // 平台实现
```

- 平台文件（build tag）：
  - `memsys_linux.go`（`//go:build linux || android`）：`os.ReadFile("/proc/meminfo")`，解析 `MemTotal`、`MemAvailable`（缺失时用 `MemFree+Buffers+Cached` 近似），返回 `1 - available/total`，校验 `0≤usage≤1`。
  - `memsys_windows.go`：通过 `kernel32.dll!GlobalMemoryStatusEx`（`syscall.NewLazyDLL`/`windows.NewLazySystemDLL` + `syscall.Syscall`，结构含 `dwLength`、`ullTotalPhys`、`ullAvailPhys`/`dwMemoryLoad`）直接取系统内存；不启动 `wmic`。注意 32/64 位结构对齐（Windows x86/x64/arm64 均需编译）。
  - `memsys_darwin.go`：已确认决策 3——低成本可精确实现时精确实现：使用系统 API/sysctl（如 `hw.memsize` + `vm.page_free_count`/`vm.page_inactive_count`/`vm.page_speculative_count`/`vm.page_purgeable_count` + `hw.pagesize`，经 `golang.org/x/sys/unix` 或系统调用封装）推算可用内存；若目标 Go 版本/sysctl 不可用或结果异常，返回 `ok=false` → 安全回退 0.5 + 限频告警。
  - `memsys_freebsd.go`：已确认决策 3——`hw.physmem`/`vm.stats.vm.v_free_count`/`v_inactive_count`/`v_cache_count`/页大小等 sysctl 尽力实现（低成本可精确时精确实现），失败/不可用返回 `ok=false` → 安全回退 0.5 + 限频告警。
  - `memsys_other.go`（`//go:build !linux && !android && !windows && !darwin && !freebsd`）：`return fallbackMemoryUsage, false`。
- `AdjustCacheParameters`（已确认决策 3）：使用 `(usage, ok)`；`ok=true` 按现逻辑调整；`ok=false` 首次使用 `fallbackMemoryUsage`（0.5，文档化）且限频 Warn（例如每 20 分钟/每次状态变化一次）；后续失败保持当前参数不触发错误缩容/抖动。`GetSystemMemoryUsage()` 对外仍返回有效 0–1 浮点（失败为 0.5）。Linux/Android 与 Windows 必须返回有效值（Windows 本机实测应非固定 0.5）。
- 不调用外部命令；`common.go` 移除 `cmd.ExecCmd`、`runtime` 依赖。

### 4.8 配置校验统一接口（R12）

```go
// 建议放在 component/smart 或 config 可见的公共位置，避免循环 import
const (
    SmartCandidateMin     = 1
    SmartCandidateMax     = 10
    SmartCandidateDefault = 3
)
func NormalizeSmartDistribution(raw string) (string, error) // 空 → "sticky"（按调用场景区分缺省），非法报错
func ValidateSmartCandidateCount(count int) (int, error)     // 1..10，否则报错（已确认严格校验）
```

- 全局（已确认决策 2）：需区分字段缺失与显式 0/负数（`RawConfig.SmartCandidateCount` 改为可判空，如 `*int`，或通过 YAML/JSON 解码前检测键存在；`General.SmartCandidateCount` 保持 int 生效值）；显式非法（含 0、负数、>10、非整数）解析报错，不静默截断；缺失用默认 3。支持 `smart-distribution` 空/缺失默认 `sticky`，非法报错（现有行为保持）。
- 组：`ParseProxyGroup` 解析 Smart 组时检测 `candidate-count` 键是否存在：缺失才继承全局（现 `config.go` 注入逻辑可保留/调整为传递默认）；显式值经 `ValidateSmartCandidateCount` 校验，非法报错（不再静默落到默认 3 或截断）。`SmartOption.CandidateCount` 可通过指针/存在标志传递。
- 规则：`rules/parser.go` 的 `smart-candidate-count` 校验 `1..10`（现在只检查 `<1`）；`smart-distribution` 保持三值校验。
- `Smart.effectiveDistribution`：返回校验后的生效值；运行时如遇历史/内部非法值防御性 clamp 到范围并用默认，但保证 `MarshalJSON` 输出的是实际生效值（构造时已校验时二者一致）。API `/proxies` 的 `distribution`/`candidateCount` 保持字段与类型，不新增结构。
- `PATCH /configs`（R15）复用上述同一校验函数，语义与配置解析一致（见 §4.10.3）。
- 同步更新 `docs/ui-smart-distribution-compatibility.md`（明确 1–10、缺失/非法语义、默认值、PATCH 支持），必要时 `docs/config.yaml` 示例。

### 4.9 其他兼容修复接口

- `tunnel.go` `SmartTarget`/规则覆盖/`SmartBlock` 写入通过 metadata 访问器；`statistic.NewTCPTracker`/`NewUDPTracker` 设置 UUID 用 `metadata.SetUUID`（而非裸字段），保证共享状态一致。
- `tunnel.handleTCPConn` hosts 路径与 `handleUDPPacket` 的字段传播按 4.2 改造；保留 `metadata.Pure()` 的拨号/Host 清理语义。
- `/connections` API 输出：`Metadata.MarshalJSON` 锁内快照，字段语义/省略规则不变；`SetSmartBlock` 走共享状态锁，`GetSmartBlock` 一致。

### 4.10 R13–R16 补充设计（已确认纳入）

#### 4.10.1 探测冷却窗口与并发调度（R13）

- 模块：`adapter/outboundgroup/smart.go`（建议新文件 `smart_probe.go`，与 §4.3 `probeScheduler` 为同一实现）。
- 接口/结构（包内，不改变公开 API）：

```go
const probeCooldownWindow = 5 * time.Minute // 与现有 300s 窗口语义对齐，可测试注入

type probeKey struct {
    group  string
    config string
    target string // wildcardTarget（SmartTarget）
    node   string
}

// probeScheduler 统一收口探测节奏：
//   - inflight[probeKey]：同一键并发只保留一个探测任务（其余请求合并/跳过）
//   - lastProbe[probeKey]：冷却窗口内不重复探测
//   - 有界并发 worker（2–4）+ context 取消/超时（C.DefaultTCPTimeout）
func (s *probeScheduler) schedule(key probeKey, fn func(ctx context.Context)) (scheduled bool)
```

- 行为约束（已确认决策 6）：仅修复 `checkNodeQuality` 中 `now-wtLastCheck > 300 || now-wtLastFailure < 300` 造成的重复探测节奏、以及同一键并发探测；**不改变** `StatusTest` 的判定标准（非 2xx 即失败）与探测 URL 策略；探测结果回调语义与 §4.3 一致。
- 观测：限频 debug 日志/计数记录“冷却命中跳过”“in-flight 合并”，不在每连接热路径打印。
- 测试：见 §8.2 R13。

#### 4.10.2 活跃目标去重（R14）

- 模块：`component/smart/stats.go` `GetActiveTargets`。
- 行为：返回结果按 `(target, asn, isUDP)` 唯一；同一组合重复使用时仅更新 `lastUsed` 与排序位置，堆中旧条目通过索引/惰性判定丢弃或重建；不改变活跃目标数量上限（原 `maxActiveTargets` 语义）与按 `lastUsed` 排序语义。
- 测试：见 §8.2 R14。

#### 4.10.3 `/configs` PATCH 支持 Smart 全局字段（R15）

- 模块：`hub/route/configs.go`（请求 schema 与更新逻辑）、`config/config.go`（复用 R12 统一校验函数）、`docs/ui-smart-distribution-compatibility.md`。
- 行为：
  1. `PATCH /configs` 请求体接受 `smart-distribution`、`smart-candidate-count`（与 `PUT /configs` / 配置文件同名字段一致）。
  2. 校验与 R12 完全一致：`smart-distribution` 合法值沿用现有三值（`sticky`/`weighted-random`/`weighted-round-robin`，缺省语义与配置解析一致）；`smart-candidate-count` 合法范围 1–10，显式非法（`<1`、`>10`、非整数/类型错误）返回 `400 Bad Request`（沿用现有错误响应体）且不修改配置。
  3. 未提供字段保持当前值；其它 PATCH 字段（如 `mode` 等）行为不变；更新后全局 Smart 默认值对之后生效/重载的 Smart 组一致（与现有 `PUT /configs`/配置重载路径一致）。
  4. 兼容文档同步：说明 PATCH 支持、1–10 严格校验与非法值报错语义。
- 测试：表驱动 PATCH 测试（合法/非法/缺失/类型错误）并与配置解析结果交叉断言；现有路由/配置测试回归。

#### 4.10.4 `/connections` WebSocket `interval` 参数校验（R16，上游既有）

- 现状根因（`hub/route/connections.go`）：`getConnections` 先 `wsUpgrade`，再对 `interval` 仅做 `strconv.Atoi` 数字校验，不校验正值；随后 `time.NewTicker(time.Millisecond * time.Duration(interval))`，`interval<=0` 直接 panic；超大数值换算 `time.Duration` 溢出为负也会 panic。
- 修复设计：

```go
const (
    defaultConnectionsIntervalMS = 1000
    // 防止 int64(ms) * int64(time.Millisecond) 溢出为负导致 NewTicker panic
    maxConnectionsIntervalMS = int64(math.MaxInt64) / int64(time.Millisecond)
)

// 包内纯函数，便于表驱动单测
func parseConnectionsInterval(raw string) (int64, error) // raw=="" → default；否则 1..max，错误返回非 nil

// getConnections：
//   if !(Upgrade == websocket) { 返回快照 JSON，保持原行为（interval 不参与） }
//   interval, err := parseConnectionsInterval(r.URL.Query().Get("interval"))
//   if err != nil { render.Status(r, http.StatusBadRequest); render.JSON(w, r, ErrBadRequest); return }
//   conn, _, err := wsUpgrade(r, w) ...
//   tick := time.NewTicker(time.Millisecond * time.Duration(interval))
```

- 关键点：
  1. **校验必须在 `wsUpgrade` 之前完成**，否则连接已升级，无法返回标准 400 响应；非法请求不得再进入 ticker 创建。
  2. 拒绝：`<=0`（`0`、负数）、非整数/非数字（`abc`、`1.5`、空串以外非法文本）、溢出上限值（> `maxConnectionsIntervalMS`）；以上均返回 `400 Bad Request` + 既有 `ErrBadRequest` 响应体，且无 panic。
  3. 合法值（如 `1000`、`50`）与缺省（无 `interval` → 1000ms）行为不变；WebSocket 帧格式、快照 JSON、`DELETE` 等其它 `/connections` 路由行为不变；无新增依赖（仅标准库 `math`/`strconv`）。
  4. 非 WebSocket 请求（无 `Upgrade: websocket`）仍返回快照 JSON，不因 `interval` 参数改变行为（保持既有语义）。
- 测试策略：`hub/route/connections_test.go`（新增）
  - 表驱动 `parseConnectionsInterval`：`""`→1000；`"1000"`/`"50"`→合法；`"0"`、`"-1"`、`"-1000"`、`"abc"`、`"1.5"`、`" 1000"`、`maxConnectionsIntervalMS+1`、超大数字串 → error。
  - HTTP 层：带 `Upgrade: websocket` 请求 `interval=0`/`-1`/`abc`/溢出值 → 断言 `400` 且 handler 不 panic（测试内 `defer recover` 复核）。
  - 合法 WebSocket 路径：`httptest.NewServer` + 标准库 `net` 手工发起 WebSocket 握手（不提升/新增依赖），带 `interval=50` 与缺省两例：断言握手成功并收到首个快照文本帧，随后关闭连接并确认 handler goroutine 退出；`statistic.DefaultManager` 为空时快照为合法 JSON（不依赖外部网络）。
  - 非 WebSocket 请求带 `interval=0`：仍返回快照 JSON 200（行为回归）。

---

## 5. 关键技术选型及原因

| 决策点 | 选择 | 备选方案（未采用/保留为备选） | 原因 |
|---|---|---|---|
| `Unwrap`/链路探测是否选路 | 纯只读预览，不推进 RR/随机，不写 metadata | 保持 `Unwrap` 决策并用 metadata 记录“已决策”标志 | 需求明确探测不得推进状态；单次决策语义最清晰，避免多入口遗漏 |
| 单连接决策次数 | `DialContext`/`ListenPacketContext` 唯一决策 + 连接级决策记忆（按 Smart 组+网络） | 每个入口都重新计算 | 保证重试/重复进入也不重复推进 RR；符合 R1“一次连接一次决策” |
| 共享元数据 | 连接级 `metadataSmartState` 指针，`Pure()` 共享、`Clone()` 隔离，锁保护访问器 | 仅包级大锁保护所有 Metadata 字段 | 解决 `Pure()` 副本 UUID/Host 丢失与并发读写；避免全局锁序列化所有连接 |
| 统计 job 数据 | 提交时不可变 `StatsMetadata` 快照，worker 不回写共享 Metadata | worker 直接持 `*Metadata` 并加锁写 | 从根因消除 worker vs API/并行 job 竞争；并行失败 job 不再互相写 metadata |
| 慢操作位置 | 独立可取消探测调度器 + 选路侧 ctx 化 DNS + 异步采集 writer | 继续在统计 worker 内同步执行但加超时 | R3 要求不阻塞无关统计任务与 Close；独立池可限流、去重、取消 |
| Close 等待策略 | 状态机（Running→Closing→Closed）+ 有界等待快路径；超时丢剩余并计数 | 无限等待全部任务 | 重载不能被网络探测阻塞；正常路径快路径毫秒级完成，最后统计不丢 |
| 队列实现 | map+顺序列表 O(1) upsert/点查，保留阈值 drain 语义 | 继续 slice+每次重建 map | 直接解决 R8 每连接重建；便于单 key 查询 |
| 存储查询 | 分组解析索引（stats/asn/prefetch/node/host）+ 懒加载 + 写穿 | 继续整组 map 缓存 + 每查询反序列化 | 满足 R4 阈值与复杂度的唯一务实路径（不换 bbolt） |
| 缓存容量 | 统一字节预算 + 组级 LRU 淘汰 + 单值上限，可配置/测试 | 仅按条目数 LRU | R4.4 明确要求内存预算，防单条大值无界增长 |
| 一致性 | 写穿索引 + 版本/失效钩子 + 刷写失败保留队列 | 仅靠 TTL 过期 | R7 要求刷写/清理后立即可见一致；TTL 旧值不可接受 |
| ASN 关联 | 纯 ASN 规范化 + target/ASN 两个索引 map + 延迟补索引 | 保留完整 ASN 字符串并查询时兼容 | 根因是 key 不一致；分离 map 避免命名碰撞，兼容延迟 ASN |
| 模型管理 | 异步 state machine + 原子临时文件替换 + 可重试/热重载 + 动态取模型 | 保持 `sync.Once` 同步下载 | R9 要求解析不阻塞、失败可恢复、文件原子；无新依赖 |
| 系统内存 | 平台 API/文件直读（Windows `GlobalMemoryStatusEx`、Linux/Android `/proc/meminfo` 必须返回有效值；macOS/FreeBSD 低成本可精确时精确实现，否则回退 0.5 + 限频告警 + 保持参数） | 继续外部命令/固定 0.5 | R11 及已确认决策 3：无外部进程、跨平台；fallback 安全 |
| 配置校验 | **已确认严格校验**：范围 1–10，全局/组/规则显式非法（`<1`、`>10`、非整数）解析报错；缺失才默认/继承；统一校验函数；PATCH 复用 | 宽松截断到 10/0 回落 | 与兼容文档 1–10 一致，API 输出与实际生效值一致（决策 2） |
| `/configs` PATCH | 接受 `smart-distribution` 与 `smart-candidate-count`，复用 R12 统一校验函数，非法返回 400 且不修改配置，未提供字段保持原值 | 仅支持 `PUT /configs` 重载 | R15 已确认纳入；与配置解析语义一致 |
| `/connections` WebSocket `interval` | 握手前 `strconv.ParseInt` 校验 `1 <= v <= MaxInt64/ms`，非法返回 400；缺省 1000ms 不变 | 保持上游（先升级后解析，`<=0` panic） | R16 已确认纳入；修复上游 panic，同时避免 `time.Duration` 溢出为负再次触发 panic |
| Go 依赖 | 仅标准库 + 已存在 `x/sys`/`bbolt`/`lru`/`xsync`/`singleflight`/`leaves` | 引入新系统信息/缓存库 | 需求约束不引入不必要依赖；现有能力足够 |

---

## 6. 主要技术风险

| 风险 | 影响 | 缓解措施 |
|---|---|---|
| 存储索引重构范围大（写穿、删除、刷写、清理、直写 DB 多条路径）一致性漏洞 | 查询错误权重/旧值、节点复活、回归测试失败 | 定义统一写/删钩子；所有路径必须具备失效/更新单测；版本校验；保留原有公开方法语义测试；先完成索引与队列再改热查询 |
| 索引内存占用超预期（多组/多目标/多节点） | 内存上涨、GC/性能回退 | 估算字节预算 + 组级 LRU + 单值上限 + 触发器；基准测试含 200×30 与 500×30；对比优化前后 RSS/分配；预算可配置并有压力测试 |
| 元数据共享状态改造触及核心路由（TCP/UDP/hosts/DNS mapping） | 回归/平台行为变化、隐蔽竞争 | 访问器集中实现；只对 Smart 派生字段加共享状态；`Pure()`/`Clone()` 语义有专门测试；运行全量现有测试 + race；分阶段提交（先 R2/R6 再 R1） |
| `Unwrap` 纯预览结果与实际决策不同 | `IsL3Protocol`/链路探测误判、特殊代理链行为变化 | 预览复用同一过滤/排序读逻辑（不推进状态）；增加嵌套组/固定节点/L3 测试；对比现有测试；必要时预览对 L3 做保守判断并记录设计 |
| 异步探测改变降级/屏蔽生效时机 | 单个连接权重/屏蔽延迟、测试期望变化 | 结果回调保持原 `UpdateHostStatus`/`findSameConnection` 语义；测试覆盖最终一致；文档说明；保留可切回独立同步 worker 的替代实现点 |
| `Close` 有界超时导致极端负载下统计未落盘 | 少量统计丢失 | 正常路径快路径毫秒级；超时明确计数+限频告警；刷写队列失败重试；测试覆盖“关闭前最后统计保存”与超时路径 |
| LightGBM 异步化与更新器并发/文件破坏 | 模型加载失败、预测竞态 | 模型状态互斥/原子指针；临时文件+校验+rename；`singleflight` 重载；并发预测 race 测试；更新器复用安全写入 |
| 平台内存探测实现差异/编译失败（尤其 darwin/freebsd/386/arm） | 跨平台构建失败或值不准 | 每平台独立 build tag 文件；只使用已存在 `x/sys`/标准库；Makefile 全目标编译验证；解析/回退逻辑单测；不确定平台返回安全 fallback 并告警 |
| 候选数严格校验破坏已有宽松配置（显式 0/负数/>10） | 升级时配置解析失败 | 已确认采用严格校验（决策 2）：在兼容文档与升级说明中明确 1–10 范围与非法值报错；错误文案指出字段与合法范围；校验函数集中，测试覆盖 0/负数/>10/缺失/合法值 |
| 旧缓存键（含未转义 `%/`）升级后行为 | 数据读不到或异常 | 已确认自动失效、不迁移（决策 4）：索引/查询对非法/旧键容错（视为缺失/跳过），不 panic；测试覆盖旧键存在时不崩溃、自动重建 |
| R16 修改 `getConnections` 握手顺序影响现有 WebSocket 客户端 | 客户端行为变化 | 仅将 `interval` 校验前置并拒绝非正/溢出值；合法值与缺省 1000ms 完全不变；测试覆盖合法 WebSocket 握手与首帧快照；非 WebSocket 请求行为回归 |
| R15 PATCH 校验与配置解析语义漂移 | 同一字段两处行为不一致 | PATCH 与配置解析/规则解析复用同一校验函数 `NormalizeSmartDistribution`/`ValidateSmartCandidateCount`；交叉一致性测试 |
| 日志限频/可观测不足或刷屏 | 问题难定位或日志风暴 | 统一 rate-limited logger helper（计数+时间窗）；关键丢弃/降级计数原子变量；测试捕获日志验证限频与计数 |
| 测试/基准受机器波动影响 | 阈值误判 | 固定数据集基准（200×30、500×30）多次采样/报告前后对比；区分 CI 阈值与人工确认；R4 阈值可经用户确认调整（需求假设 6） |

---

## 7. 性能、安全和兼容性考虑

### 7.1 性能

- **目标预算**（沿用 requirements.md R4 建议阈值，最终以基准和用户确认可调整）：
  - 200 目标 × 30 节点（6000 记录）：`GetBestProxyForTarget` 无 ASN 平均 ≤0.5 ms（基线 2.0–2.2 ms）；带 ASN ≤2 ms（基线 13.2–13.3 ms）；`GetPrefetchResult` 命中 ≤50 µs 且不随组内目标数线性增长（基线 9.5–20.1 µs，但需 O(1) 持久）；`RunPrefetch` ≤200 ms（基线 176–648 ms）。
  - `GetStatsForTarget` 存在/缺失显著下降（目标建议存在 ≤100 µs、缺失 ≤200 µs，作为参考可由基准微调）；`GetAllStats` 冷/热不再作为每次选路前置开销。
  - 500 目标 × 30 节点：`RunPrefetch` 增长与记录数线性，不出现超线性爆炸。
  - 内存：索引/缓存受字节预算；基准对比优化前后分配/RSS；单条大值不缓存。
- **每连接热路径**：队列 upsert O(1)、单 key 读取 O(1)、日志仅在 debug 启用时格式化、预取/ASN 结果走索引/缓存、无全量组扫描。
- **并发**：读多写少用 `RWMutex`；避免持锁做 I/O/网络；慢任务与快 worker 分离；避免包级锁成为热路径瓶颈（元数据状态按连接、存储按组/索引锁）。
- **测量方法**：基准测试固定数据集写入临时 bbolt，记录 `testing.B` 均值/分配；`go test -bench` 对比；用基准输出更新实施记录；性能阈值作为验收参考，环境差异由 Tester/用户确认。

### 7.2 安全

- 不改变 API 鉴权/暴露面；不新增未授权 endpoint；`/cache/smart/flush`、`/connections/smart/{id}`、`/group/weights` 行为与参数校验保持。
- 日志不打印敏感信息（现日志为域名/节点/统计，保持）；高并发下告警限频防止日志放大。
- 模型下载：只写目标目录临时文件，校验内容后再原子替换；限制失败重试退避，避免无限下载占用；不执行外部命令（系统内存探测同样无外部命令）。
- 存储键继续使用既有 `EscapeKeySegment` 防止键注入/路径歧义；修复旧键兼容时不做危险删除（仅跳过/容错），清理操作保持前缀严格匹配（已有测试覆盖兄弟组隔离）。
- 输入边界：候选数范围校验、规则/维度/目标长度沿用现有；缓存值有大小上限防内存滥用。

### 7.3 兼容性

- **Go/构建**：Go 1.20 语法；不引入新依赖；`GOOS` 代表目标（windows/amd64、linux/amd64、darwin/arm64、freebsd/amd64、android/arm64，及 Makefile 其它目标不回归）执行 `GOOS=... GOARCH=... CGO_ENABLED=0 go build`（含 `-tags with_gvisor` 按 Makefile）。
- **配置**：默认 `sticky`、默认 3 不变；未设置新字段行为不变；候选数按已确认的严格校验（范围 1–10，全局/组/规则显式非法值解析报错，不静默截断；缺失才默认/继承）并在兼容文档说明；组字段缺失继承全局逻辑保持。
- **API/JSON**：`/proxies` Smart 组字段 `distribution`/`candidateCount` 保持并返回实际生效值；`/connections` metadata 字段保持（`smartBlock`、`smartTarget`、`smartDistribution`、`smartCandidateCount`、`id` 等）且并发修复不改变语义/必填可选性；`/connections` WebSocket `interval` 非法值由 panic 改为返回 `400 Bad Request`，合法值与缺省行为不变；flush 接口路径与语义兼容。
- **缓存数据**：已确认旧 bbolt 键（`%/` 未转义）自动失效、不迁移；读取不崩溃，读不到按无数据/自动重建；新索引懒加载容忍异常值并跳过/清理旧记录（`CleanupOldRecords` 原有清理非法 JSON 行为保留）。
- **行为兼容点需在文档/测试中注明**：R1 后 `Unwrap` 不再推进状态、同连接重试复用决策（若实现决策记忆）；R3 后慢探测/降级生效为异步最终一致；R9 后模型首载不阻塞。
- **文档**：更新 `docs/ui-smart-distribution-compatibility.md`（范围 1–10、缺失/非法语义、`PATCH /configs` 支持 Smart 全局字段）；必要时更新 `docs/config.yaml` 示例与 `/connections` WebSocket 参数说明。

### 7.4 可观测性

- 限频告警：统计队列满（含累计丢弃计数）、关闭超时/关闭后丢弃、探测失败/冷却命中（限频）、模型下载失败/回退、系统内存探测失败、缓存预算淘汰/超大值跳过。
- `/connections` WebSocket 非法 `interval` 返回 400 并返回既有 `ErrBadRequest` 响应体（不 panic，不刷屏日志）。
- 计数/内部状态：`statsQueueDropped`、`statsClosedDropped`、`collectorDropped`、探测丢弃/合并计数；可作为测试断言点（包内变量或导出测试钩子），不强制新增 API（避免破坏兼容）。
- 保持 debug 日志只在实际 debug 级别格式化/输出；关键信息在 Info/Warn 级别受限输出。

---

## 8. 测试策略

### 8.1 测试层级与命令

1. **单元测试**（各包新增 `*_test.go`）：选路纯预览/决策计数/RR 序列；metadata 共享状态/JSON；记录原子创建；队列/索引/预算/失效；ASN 关联；LightGBM 状态机（可注入下载/文件路径）；内存解析/回退；候选数校验（严格 1–10）；探测冷却窗口/并发去重（R13）；`GetActiveTargets` 去重（R14）；`PATCH /configs` 校验（R15）；`parseConnectionsInterval` 表驱动与 `/connections` WebSocket `interval` 非法值 400 不 panic（R16）。  
2. **竞态测试**：`go test -race ./component/smart/... ./adapter/outboundgroup/... ./constant/... ./tunnel/statistic/... ./rules/... ./config/... ./tunnel/... ./hub/route/...`（相关包）；覆盖 `ForceSet` vs `Now`/`MarshalJSON`、metadata 快照 vs ASN 写、并行拨号 job、并发 `GetOrCreateAtomicRecord`、并发读写索引/flush、探测调度器并发去重。
3. **回归/集成测试**：
   - 模拟 `tunnel.match`（或直接组合调用 `resolveMetadata/match` + Unwrap + Dial 驱动 fake proxy）断言单连接决策次数=1、等权两节点 RR 完整路径序列 `A/B`（或加权比例）、规则覆盖 `sticky`/`weighted-random` 首次生效、`IsL3Protocol` 无状态推进。
   - hosts 命中 TCP：构造 `DNSHosts`/hosts 解析路径，验证 Smart 关闭回调提交 job 且 target 为域名通配、UUID 可关联、普通连接不回归。
   - UDP 路径规则覆盖/目标字段在拨号前生效、tracker/Smart 元数据一致。
   - 并发/关闭：慢 `StatusTest`/慢 job 下 `Close` 在约定上限返回无死锁；队列满有计数/告警且进程稳定；关闭前最后统计保存；重复关闭幂等。
   - 配置解析失败/重复重载：goroutine 数不累积（基线对比/重试等待）；未 `Start` 不启动任务。
   - LightGBM：下载失败/成功/无效文件/半截临时文件；解析不阻塞；失败后可重试/`ReloadModel`/更新接口恢复；并发预测无 race。
   - 缓存一致性：写入→`FlushQueue(true)`→立即 `GetAllStats`/`GetBestProxyForTarget` 新值；`RemoveNodesData` 后立即不返回被删节点；`FlushByLevel`/`FlushAll` 隔离；并发刷写无 race/panic。
   - ASN：同一 ASN 不同 target 通过纯 ASN 命中；`preferASN` 延迟解析后补索引；完整 ASN 入参也兼容；原 target 维度行为不变。
   - 内存：平台可运行环境验证 0–1 使用率/失败回退 0.5 + 限频日志；解析函数 mock 测试；不调用外部命令（代码审查/测试无进程调用）。
   - R13 冷却/并发：注入可计数/慢探测函数，模拟连续低流量连接断言同一 `(group, config, wildcardTarget, node)` 在冷却窗口内只探测一次、并发请求只保留一个探测、不出现探测风暴；判定函数仍为原 `StatusTest`（非 2xx 失败、URL 不变）。
   - R14 去重：构造同一 `(target, asn, isUDP)` 多次更新场景，断言返回无重复、`lastUsed` 为最新、上限与排序不变。
   - R15 PATCH：`PATCH /configs` 合法/非法/缺失/类型错误表驱动测试，并与配置解析结果交叉断言；其余 PATCH 字段行为回归。
   - R16 `/connections`：`parseConnectionsInterval` 表驱动（`""`、`1000`、`50`、`0`、负数、`abc`、`1.5`、溢出值）；HTTP 层带 `Upgrade: websocket` 的非法 `interval` 断言返回 400 且无 panic；合法值与缺省值完成 WebSocket 握手并收到首个快照帧；非 WebSocket 请求带 `interval=0` 仍返回快照 JSON。
4. **性能基准**：固定 200×30 与 500×30 临时 bbolt 数据，记录优化前后 `GetBestProxyForTarget`（无/有 ASN）、`GetPrefetchResult`、`GetStatsForTarget`、`GetAllStats`、`RunPrefetch` 的 ns/op/均值与分配；缓存压力/预算测试。基准结果需由 Tester/用户复核阈值。
5. **跨平台构建验证**：
   - `GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build ./...`（或 Makefile 对应 `-tags with_gvisor`）
   - `GOOS=linux GOARCH=amd64 ...`
   - `GOOS=darwin GOARCH=arm64 ...`
   - `GOOS=freebsd GOARCH=amd64 ...`
   - `GOOS=android GOARCH=arm64 ...`（按 Makefile 既有方式）
   - 关注新 build tag 文件与 `x/sys` API 在各架构（含 386 如需要）编译。

### 8.2 需求-测试覆盖矩阵

| 需求 | 主要自动化测试 | 验收方式 |
|---|---|---|
| R1 | 决策计数、RR 序列、规则覆盖首次生效、`IsL3Protocol` 无状态、现有 `outboundgroup`/`rules` 测试 | 单测/集成 + `go test -race` |
| R2 | `ForceSet`/`Now`/`MarshalJSON` race；元数据快照 vs ASN 写 race；并发 `GetOrCreateAtomicRecord`；相关包 `-race` | `go test -race` 无 DATA RACE |
| R3 | 慢探测/慢任务 Close 有界；队列满计数/告警；关闭前最后统计保存；关闭后回调不阻塞 | 并发测试 + 日志/计数断言 |
| R4 | 200×30/500×30 基准对比；`GetPrefetchResult` O(1)；ASN 索引；缓存预算/压力测试 | 基准数据达标/用户确认 + 内存测试 |
| R5 | 同 ASN 不同 target 纯 ASN 命中；preferASN 延迟补索引；target 维度不变 | 单测 |
| R6 | hosts 命中 TCP 关闭回调 job/UUID/target；普通 TCP/UDP 统计回归 | 单测/集成 |
| R7 | 写入→FlushQueue→立即查询；RemoveNodesData 立即消失；并发刷写 race | 单测/race |
| R8 | 队列 O(1)/单连接分配、日志 info 级别不格式化、recordCache 命中/成本 | 基准/分配统计 + 语义测试 |
| R9 | 解析不阻塞、失败重试/ReloadModel/更新恢复、原子文件、并发预测 | 注入测试/race |
| R10 | 解析失败/重复重载 goroutine 稳定、Close 幂等、无任务继续运行 | goroutine 计数/测试钩子 |
| R11 | 平台解析/回退/限频告警、Windows 实测值非固定 0.5、跨平台编译 | 单测 + 构建矩阵 |
| R12 | 0/负数/>10/缺失/合法值 全局/组/规则；API 与生效值一致 | 表驱动单测 + 文档检查 |
| R13 | 冷却窗口单测；连续低流量连接探测次数受限；同键并发只探测一次；`StatusTest` 判定/URL 未改（判定函数保持原实现） | 单测 + 注释/文档说明 |
| R14 | `GetActiveTargets` 无重复 `(target,asn,isUDP)`、`lastUsed` 最新、上限/排序不变 | 单测 |
| R15 | `PATCH /configs` 合法/非法/缺失/类型错误；与配置解析一致性；其余字段回归；文档检查 | 单测/路由测试 + 文档 |
| R16 | `parseConnectionsInterval` 表驱动；`interval=0`/负数/非数字/溢出 → 400 无 panic；合法值/缺省 WebSocket 握手与首帧；非 WebSocket 请求行为回归 | 单测/HTTP 测试 |

### 8.3 测试可注入设计

- `Smart` 内部保留/新增可注入测试字段或包内变量：`statusTestFunc`（默认调用 `StatusTest`）、`statsQueueCapacity/workerCount` 测试重置辅助（需避免与生产全局单例竞争，测试使用独立初始化/串行）、`modelDownloadFunc`/模型路径覆盖、`readMemInfoFunc`（Linux 解析测试）等；仅包内测试可见，不改变公开 API。
- 所有测试不得伪造结果；无法在当前环境运行的平台测试（如 darwin/freebsd 运行时 API）必须说明原因，并用交叉编译 + 解析逻辑单测作为替代验证。

---

## 9. 关键技术决策

> 全部决策已由用户于 2026-12-31 确认（见 requirements.md 第 11 节与本文件第 10 节），实现按本表执行。

| 编号 | 决策 | 状态 |
|---|---|---|
| D1 | `Smart.Unwrap`/`IsL3Protocol` 纯只读预览；`DialContext`/`ListenPacketContext` 为唯一决策入口，每连接每组决策一次（含连接级决策记忆）；规则级覆盖在 `tunnel.match` 中先于任何选路生效 | 已决定（R1 要求） |
| D2 | 连接级共享 Smart 状态：`Pure()` 共享、`Clone()` 隔离；UUID/ASN/Smart*/SmartBlock 经锁保护访问器；`MarshalJSON` 快照序列化；worker 只读不可变快照 | 已决定（R2/R6 要求） |
| D3 | `GetOrCreateAtomicRecord` 使用独立 key 创建同步（分片锁/singleflight），不复用会与 worker 死锁的 target-node 锁 | 已决定（R2 要求） |
| D4 | 统计运行期：全局快路径 worker 池 + 独立可取消探测调度器 + 异步采集 writer；`Close` 状态机有界等待（常量默认 2s，可测试注入），队列满/关闭后丢弃计数 + 限频告警；慢探测降级结果为最终一致 | 已决定（R3/R8 要求；异步探测语义在测试与文档中注明） |
| D5 | 存储层：O(1) 操作队列 + 按组解析索引（stats/asn/prefetch/node/host）+ 字节预算 LRU + 写穿/版本失效；`BatchSave` 失败保留队列重试 | 已决定（R4/R7/R8 要求） |
| D6 | ASN 索引：纯 ASN 规范化；target 与 ASN 索引分离；按连接记录索引 key；`IndexSmartASN` 支持延迟补索引 | 已决定（R5 要求） |
| D7 | LightGBM：异步模型管理器（非阻塞、失败可重试/ReloadModel 可恢复、原子临时文件替换）、动态获取模型、不可用回退传统算法并限频告警 | 已决定（R9 要求） |
| D8 | 生命周期：`NewSmart` 不启动 goroutine；`Start()` 幂等启动；`Close()` 幂等有界；全局任务包级化不捕获实例 | 已决定（R10 要求） |
| D9 | 系统内存：无外部命令的平台实现 + `(usage,ok)`；Linux/Android 直读 `/proc/meminfo`、Windows 使用系统 API 必须返回有效值；macOS/FreeBSD 低成本可精确实现时精确实现，否则安全回退 0.5 + 限频告警；失败不引发错误缩容/抖动 | 已决定（R11；已确认决策 3） |
| D10 | 候选数：严格校验范围 1–10；全局/组/规则显式非法（`<1`、`>10`、非整数）解析报错，不静默截断；缺失才默认/继承；API 输出实际生效值 | 已决定（R12；已确认决策 2） |
| D11 | P2 全量纳入本次交付：R13 仅修冷却窗口/并发调度，不改 `StatusTest` 非 2xx 判定与 URL 策略；R14 活跃目标去重；R15 `PATCH /configs` 支持 Smart 全局字段；R16 `/connections` WebSocket `interval` 校验 | 已决定（已确认决策 1/5/6） |
| D12 | 历史缓存不迁移：旧键（含未转义 `%/`）自动失效，读不到按缺失/自动重建，不崩溃 | 已决定（已确认决策 4） |
| D13 | 上游 `/connections` WebSocket `interval<=0`/非数字 panic 纳入本次修复（R16，见 §4.10.4） | 已决定（已确认决策 5） |
| D14 | 不新增第三方依赖；仅 Go 1.20 + 现有模块 | 已决定（约束） |
| D15 | R16 实现：`getConnections` 在 `wsUpgrade` 之前解析并校验 `interval`（`1..MaxInt64/ms`），非法返回 `400 Bad Request` + `ErrBadRequest`，合法/缺省行为不变 | 已决定（R16） |
| D16 | R15 实现：`PATCH /configs` 复用 R12 统一校验函数，非法返回 400 且不修改配置，未提供字段保持原值 | 已决定（R15） |

---

## 10. 已确认决策（原 Q1–Q6）

> 以下 6 项已于 2026-12-31 由用户确认（来源：requirements.md 第 11 节“已确认决策”）。本节记录确认结论及对架构/实施的落地方式，均按既定事实执行，不再保留待确认分支。

| 编号 | 原问题 | 已确认决策 | 落地位置 / 影响 | 状态 |
|---|---|---|---|---|
| Q1 | 范围与优先级：P0/P1/P2 哪些纳入？ | **全量执行 P0+P1+P2（R1–R16）**，包括 R13 探测冷却治理、R14 活跃目标去重、R15 `/configs` PATCH 支持 Smart 全局字段、R16 `/connections` WebSocket `interval` panic 修复 | 实施计划 P01–P23 全部纳入；P20–P23 去掉“可选”标注；P19 总验收覆盖 R1–R16 | 已确认 |
| Q2 | 候选数超限/显式非法语义：严格报错还是截断？ | **严格校验**：合法范围 1–10；全局/组/规则显式非法值（`<1`、`>10`、非整数）在解析时报错，不静默截断；组字段缺失才继承全局；API（`MarshalJSON`）返回实际生效值 | §4.8 统一校验函数 `ValidateSmartCandidateCount`；`RawConfig.SmartCandidateCount` 区分缺失与显式 0/负数；组解析检测 key 是否存在；规则校验 `>10`；`Smart.effectiveDistribution` 与 `MarshalJSON` 一致；R15 PATCH 复用同一校验；文档同步 §4.8/§7.3 | 已确认 |
| Q3 | 跨平台内存探测实现与 macOS/FreeBSD 精度 | Linux/Android 直读 `/proc/meminfo`、Windows 使用系统 API（`GlobalMemoryStatusEx`）必须返回有效值；macOS/FreeBSD 允许安全回退 0.5 + 限频告警，**低成本可精确实现时精确实现** | §4.7：`memsys_linux.go`（linux/Android）、`memsys_windows.go` 精确实现；`memsys_darwin.go`/`memsys_freebsd.go` 优先低成本精确实现（如 sysctl 可用），不可用或结果异常返回 `ok=false` → 回退 0.5 + 限频告警；`AdjustCacheParameters` 失败时保持当前参数，首次使用文档化回退值，不触发错误缩容/抖动 | 已确认 |
| Q4 | 旧缓存键（未转义 `%/`）兼容 | **自动失效、不迁移**：旧键读不到按缺失处理，由新写入自动重建，不崩溃 | §4.4 索引懒加载与查询对旧键容错（忽略/跳过），不新增迁移器；`CleanupOldRecords` 保留原有清理非法记录行为；测试覆盖旧键存在时不崩溃并自动重建 | 已确认 |
| Q5 | 上游 `/connections` WebSocket `interval=0` panic 是否纳入？ | **纳入本次修复（R16）**：校验在创建 ticker 前完成，非法值返回 `400 Bad Request` 且不 panic；同时避免超大间隔导致 `time.Duration` 溢出为负 | §4.10.4 新增设计：校验前置到 `wsUpgrade` 之前，`parseConnectionsInterval` 拒绝 `<=0`、非数字、溢出上限值；合法值与缺省 1000ms 不变；实施计划 P23 新增任务 | 已确认 |
| Q6 | R13 是否允许调整 `StatusTest` 判定标准/URL 策略？ | **不允许**：仅修复冷却窗口与并发调度，**不改变** `StatusTest` 判定标准（非 2xx 即失败）与探测 URL 策略；同一 `(group, target, node)` 冷却窗口内不重复探测；不降低检测有效性 | §4.3 探测调度器 + §4.10.1 `probeScheduler`（`probeKey` 去重/in-flight/冷却）；判定函数保持原实现（可注入以便测试）；实施计划 P20 明确“仅修冷却/并发不改判定” | 已确认 |

**补充说明（架构影响提示，不属于待确认）**：D4 将异步探测/降级结果设为最终一致（已确认 R13 不动判定/URL，不涉及此项）；若测试表明异步探测语义影响既有行为，Developer 可按 §4.3 说明改用独立同步探测 worker（带超时/可取消、不占用 stats 快路径），不改变 R3 的“可取消、不阻塞其他任务、Close 有界”目标，并在实施记录中说明。

---

## 11. 需求覆盖检查

| 需求 | 优先级 | 架构方案覆盖 | 负责模块 | 测试覆盖 |
|---|---|---|---|---|
| R1 | P0 | §2.3A、§4.2、§4.9 | `tunnel/tunnel.go`、`adapter/outboundgroup/smart.go` | 决策计数/RR/规则覆盖/IsL3/现有测试 |
| R2 | P0 | §4.1、§4.2、§4.3、§4.4.3 | `constant/metadata.go`、`smart.go`、`component/smart/stats.go` | 竞态测试、并发记录创建、`-race` |
| R3 | P0 | §4.3、§4.6（采集异步） | `smart.go`（runtime/probe）、`lightgbm/collector.go` | Close 有界/慢探测/队列满/最后统计 |
| R4 | P0 | §4.4、§5、§7.1 | `component/smart/{queue,index,stats,memory,cachefile,common}.go` | 200×30、500×30 基准、缓存预算测试 |
| R5 | P1 | §4.5 | `tunnel/statistic/manager.go`、`smart.go`（ASN 更新调用） | 纯 ASN/延迟补索引/目标不变 |
| R6 | P1 | §4.1、§4.2、§4.9 | `constant/metadata.go`、`tunnel/tunnel.go`、`smart.go` | hosts TCP 路径、UDP 传播、普通回归 |
| R7 | P1 | §4.4.2、§4.4.3、§4.9 | `component/smart/cachefile.go`、`common.go`、`stats.go`、`memory.go` | FlushQueue/RemoveNodesData/FlushByLevel 一致性 |
| R8 | P1 | §4.3、§4.4.1、§5、§7.1 | `smart.go`、`component/smart/common.go`、`lightgbm/collector.go` | 队列/日志分配基准、recordCache/语义测试 |
| R9 | P1 | §4.6、§4.3（采集） | `lightgbm/lightgbm.go`、`collector.go`、`smart.go`、`updater/update_lgbm.go` | 注入下载/失败恢复/原子文件/并发预测 |
| R10 | P1 | §4.3（Start/Close/全局任务） | `smart.go`、`hub/executor/executor.go` | goroutine 稳定/解析失败/Close 幂等 |
| R11 | P1 | §4.7、§5 | `component/smart/common.go`、`memsys_*.go` | 平台单测/回退/跨平台构建 |
| R12 | P1 | §4.8、§4.2、§4.9 | `config/config.go`、`parser.go`、`rules/parser.go`、`smart.go`、文档 | 表驱动配置/API 一致性测试 |
| R13 | P2（已确认纳入） | §4.3 探测调度器、§4.10.1、§10 Q6 | `adapter/outboundgroup/smart.go`（`smart_probe.go`；`probeScheduler`） | 冷却窗口/并发去重/探测次数受限单测；判定与 URL 不变回归测试 |
| R14 | P2（已确认纳入） | §4.4.3、§4.10.2 | `component/smart/stats.go`（`GetActiveTargets`） | 无重复 `(target,asn,isUDP)`、`lastUsed` 最新、上限/排序不变单测 |
| R15 | P2（已确认纳入） | §3.1、§4.8、§4.10.3、§10 Q1 | `hub/route/configs.go`、`config/config.go`、`docs/ui-smart-distribution-compatibility.md` | PATCH 合法/非法/缺失/类型错误测试 + 配置解析一致性 + 文档检查 |
| R16 | P2（已确认纳入，上游既有） | §1.3、§4.10.4、§10 Q5 | `hub/route/connections.go`、新增 `hub/route/connections_test.go` | `parseConnectionsInterval` 表驱动；`interval=0`/负数/非数字/溢出 → 400 无 panic；合法值/缺省握手与首帧；非 WebSocket 回归 |

**覆盖结论**：R1–R16 全部需求均有明确模块职责、数据结构/接口、技术风险与测试策略，无需求遗漏；已确认决策均已在 §4/§5/§7/§9/§10 落地，无“待确认/若用户确认”遗留项。R13–R16 的实现任务见实施计划 P20–P23（均已纳入正常实施顺序）。

---

## 12. 实施顺序与交接说明

详细任务拆分、依赖与验收见 `.agent-work/implementation-plan.md`。总体顺序：

1. 基线与测试骨架 → 元数据共享状态/并发基础 → 原子记录创建；
2. 选路纯化与规则覆盖时序 → hosts/UDP 元数据传播；
3. 存储队列 → 分组索引/预算/一致性 → 热路径与预取/排名优化；
4. 统计运行期解耦与生命周期 → LightGBM 可靠性；
5. 平台内存/候选数校验/文档；
6. P2 全量：R13 探测冷却与并发调度（P20）、R14 活跃目标去重（P21）、R15 `/configs` PATCH（P22）、R16 `/connections` WebSocket `interval` 校验（P23）；
7. 全量测试、race、基准、跨平台构建与 Tester 独立验收（P19，覆盖 R1–R16）。

**职责边界提醒**：本阶段 Architect 未修改任何业务源代码；Developer 实施时不得擅自改变已确认需求与架构决策，若发现架构无法支持需求或需改变第 10 节已确认决策，按 `.github/copilot-instructions.md` 变更管理流程先反馈并请求用户确认，再更新工作文件。
