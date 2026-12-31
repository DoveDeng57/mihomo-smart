# Smart 功能缺陷修复与性能治理需求规格

> 角色：Analyst  
> 状态：已确认（2026-12-31 用户确认：全量执行 P0+P1+P2；已确认决策见第 11 节）  
> 输入来源：对当前仓库 Smart 相关代码的静态审查 + 实测验证（见附录 A）  
> 参考规范：`.github/copilot-instructions.md`、`docs/ui-smart-distribution-compatibility.md`

## 1. 项目目标

在不改变 Smart 代理组既有产品行为和配置兼容性的前提下，修复 Smart 内核中影响 **功能正确性、并发安全、性能、跨平台兼容性** 的缺陷，使 Smart 在选择、统计、缓存、重载、模型加载等环节达到可交付质量。

本次交付物是内核（Go）代码修复、回归/并发/性能测试及对应文档更新；不包含前端 UI 实现。

## 2. 产品定位与问题背景

当前分支在 mihomo 内核上实现了 Smart 代理组：按目标（规则/域名/IP/ASN）维护节点权重，支持 `sticky`、`weighted-random`、`weighted-round-robin` 三种分发模式，可选 LightGBM 权重预测与数据采集，并暴露 `/group/weights`、`/cache/smart/flush`、`/connections/smart/{id}` 等接口。

本次审查与实测确认了若干缺陷（证据见附录 A）：

- 每次连接 Smart 组会执行两次选路，且第一次发生在规则级分发参数写入之前，导致加权轮询（RR）序列失真、规则覆盖在首次选路失效；
- `Smart.selected`、`Metadata.DstIPASN` 存在已由 race detector 证实的并发数据竞争；
- ASN 维度的同连接降级/关闭索引键不一致；`hosts` 命中场景下连接统计丢失；
- 配置重载时 `Smart.Close()` 可能被统计队列阻塞；统计 job 在队列满时静默丢弃；
- 选择热路径与预取/排名存在明显性能放大：6000 条统计记录（200 目标 × 30 节点）下，`GetBestProxyForTarget` 无 ASN 平均约 2.0–2.2 ms/次、带 ASN 平均约 13.2–13.3 ms/次，`RunPrefetch` 约 176–648 ms/次，且均随记录数线性/超线性增长；
- LightGBM 模型首次下载在配置解析阶段同步阻塞且失败后不可恢复；配置解析失败可能泄漏 Smart 后台任务；
- 内存探测在 Windows（`wmic`）与 macOS/FreeBSD（`/proc/meminfo`）不可用，本机实测固定返回 0.5，自适应缩容失效。

详细证据与逐条缺陷对应见附录 A。

## 3. 用户与使用场景

1. **代理内核使用者**：在桌面/路由器/服务器上运行 mihomo，通过 `type: smart` 组按目标自动选节点。
2. **规则/配置维护者**：在全局、组、规则三个层级设置 `smart-distribution` / `smart-candidate-count`。
3. **面板/运维人员**：通过 REST API 查看节点权重、切换固定节点、屏蔽连接、触发缓存清理与配置热重载。
4. **高频流量场景**：大量短连接、并发目标、多节点、开启 `prefer-asn` 或 `uselightgbm` 的长期运行实例。

## 4. 功能需求（含缺陷修复）

> 编号规则：`R<n>`；优先级见第 8 节。每条需求的“验收”均为可执行/可观察标准。

### P0

#### R1 每次连接仅执行一次 Smart 选路，且规则级覆盖从首次选路生效
- **现状问题**：`tunnel.match` 中通过 `adapter.Unwrap(metadata, false)` 探测链路类型时会触发 `Smart.Unwrap → selectProxies`；规则级 `SmartDistribution` / `SmartCandidateCount` 在此之后才写入 `metadata`（`tunnel/tunnel.go` 约 688–722 行）；随后 `DialContext` / `ListenPacketContext` 再次调用 `selectProxies`（`adapter/outboundgroup/smart.go` 354/431/494 行）。
- **实测**：两节点等权 RR 直接选路序列为 `[A B A B A B]`；模拟 `tunnel.Unwrap → Dial selectProxies` 后实际使用序列为 `[B B B B B B]`。
- **需求**：
  1. 一次 TCP/UDP 连接对同一个 Smart 组只执行一次权重决策；链路探测/`Unwrap` 不得推进 RR 状态或消耗随机决策。
  2. 规则级 `smart-distribution` / `smart-candidate-count` 必须在本次连接任何选路决策前写入 `metadata` 并生效。
  3. `IsL3Protocol` 等只读探测方法不得改变选路状态。
- **验收**：
  - 单元/集成测试通过调用计数断言每次连接决策次数为 1；
  - 等权两节点 RR 在完整 `Unwrap + Dial` 路径下按 `A/B` 轮转（或按加权比例，2:1 时长期比例为 2:1）；
  - 组配置 `weighted-random` 但规则覆盖 `sticky`（或反向）时，首次选路行为符合规则覆盖值；
  - 现有 `smart`、`outboundgroup`、`rules` 测试全部通过。

#### R2 消除 Smart 运行期并发数据竞争
- **现状问题**：
  - `Smart.selected` 在 `ForceSet`/`Now`（`MarshalJSON` 调用）/`Unwrap`/`checkNodeQuality` 间无锁读写；已用 `go test -race` 复现 `ForceSet` 写 vs `Now` 读的 DATA RACE。
  - `Metadata.DstIPASN` 在统计 worker 的 `getASNCode` 写入，同时 `Metadata.MarshalJSON`/统计管理器/并行拨号失败 job 读取；已用 `go test -race` 复现写 vs `json.Marshal` 的 DATA RACE。
  - `Store.GetOrCreateAtomicRecord` 为 Get 后 Set，拨号路径与 worker 可能并发创建同一 key 的两份记录。
- **需求**：
  1. 所有共享可变状态（固定节点选择、ASN 缓存、降级标记、统计记录缓存、连接元数据派生字段）必须有明确同步策略，使 race detector 无告警。
  2. 固定节点切换、`/proxies` 序列化、连接建立、统计 worker、API 屏蔽连接可并发执行而不产生不一致。
  3. 并行拨号产生的多个失败统计 job 不得互相竞争写同一 `Metadata`。
- **验收**：
  - 新增竞争回归测试在 `go test -race` 下通过，覆盖：`ForceSet`/`Now`/`MarshalJSON` 并发；元数据快照与 ASN 缓存写入并发；并发创建同一统计记录。
  - `go test -race ./component/smart/... ./adapter/outboundgroup/... ./constant/... ./tunnel/statistic/...`（相关包）无 DATA RACE。

#### R3 配置重载/关闭不得被统计处理长时间阻塞，统计不静默丢失
- **现状问题**：`Smart.Close()` 等待 `statsWG`，而 `recordConnectionStats` 内可能同步执行 `StatusTest`（HTTPS 探测最长 `DefaultTCPTimeout`）、DNS 解析、CSV 写盘；`executor.ApplyConfig` 在 `tunnel.OnSuspend()` 后调用 `closeSmart()`。`statsJobs`（容量 4096）满时 `submitConnectionStats` 直接丢弃 job 且无任何日志/指标。
- **需求**：
  1. `Close()` 与配置热重载不得因慢探测/慢统计任务长时间阻塞流量恢复；必须定义有界等待与未完成任务的处理策略（持久化、延迟处理或明确丢弃）。
  2. 统计外部探测（`StatusTest`）、DNS 解析必须可被上下文取消且不得阻塞同一 worker 上其他无关统计任务。
  3. 统计队列满载时必须可观测（至少限频告警日志）并有明确丢弃计数，不得静默丢失。
  4. 关闭后新到达的关闭回调不得再向 worker 提交任务或阻塞。
- **验收**：
  - 构造慢 `StatusTest`/慢任务的并发测试，断言 `Close()`（或重载关闭路径）在约定上限内返回且无死锁；
  - 队列持续满载测试中可观察到告警/计数，且进程稳定；
  - 正常情况下关闭前最后一次连接统计仍被正确保存（不因修复丢失）。

#### R4 选路热路径与预取/排名性能治理（消除 O(全组记录) 重复扫描与拷贝）
- **现状问题**：
  - `Store.GetSubBytesByPath`/`mergeIntoByPrefix` 每次查询遍历整组缓存 map；`singleKey` 未命中时重复全量扫描该组 DB；`dbResultCache` 按“条目数”而非字节数缓存整组大 map。
  - `GetBestProxyForTarget` 每次重建 `GetAllStats`（反序列化全组记录）；ASN 分支反序列化组内全部记录。
  - `RunPrefetch`/`GetNodeWeightRanking` 对每个活跃目标重复执行上述操作。
  - 实测（200 目标 × 30 节点 = 6000 条记录）：`GetAllStats` 热缓存 1.9–2.3 ms/次；`GetBestProxyForTarget` 无 ASN 2.0–2.2 ms/次、带 ASN 13.2–13.3 ms/次；`GetStatsForTarget` 已存在 345–362 µs/次，不存在 1.45–1.85 ms/次；`RunPrefetch` 176–648 ms/次。
- **需求**：
  1. 单目标/单目标+节点查询不得全量扫描全组记录或复制全组 map；应直接按 key 读取或使用带索引的增量视图。
  2. ASN 维度查询不得每次遍历并反序列化全部目标记录；应建立并复用节点-ASN 权重索引或等价缓存。
  3. 预取与排名计算复杂度应避免“每个目标重建全量组数据”；同一轮预取中组级数据只读取/解析一次，并支持增量更新。
  4. 缓存容量必须有明确的内存预算（按条目/字节/估算内存控制），不得因单条缓存值过大导致内存无界增长。
  5. 热路径（每次连接选路）在缓存命中情况下应保持低开销。
- **验收**：
  - 提供可复现基准测试（固定 200 目标 × 30 节点及至少一组更大规模数据），记录优化前后数据；
  - 优化后目标阈值（建议，架构阶段可微调）：无 ASN 单次 `GetBestProxyForTarget` 平均 ≤ 0.5 ms；ASN 查询平均 ≤ 2 ms；`GetPrefetchResult` 命中平均 ≤ 50 µs 且不随组内目标数线性增长；`RunPrefetch`（6000 记录）≤ 200 ms；
  - 大规模（如 500 目标 × 30 节点）下 `RunPrefetch` 时间增长不超过记录数增长的线性范围，不出现超线性爆炸；
  - 缓存内存上限有测试或可配置开关，并在缓存压力下不崩溃。

### P1

#### R5 ASN 维度连接关联索引一致
- **现状问题**：`statistic.Manager.joinSmartTarget` 以完整 `DstIPASN`（如 `"13335 Cloudflare"`）为 key；`findSameConnection` 通过 `getASNCode` 传入纯 ASN 号 `"13335"` 查询，跨目标 ASN 关联永远未命中（已实测：`otherTargetByASNCode(13335)=0`，`otherTargetByFullASN=1`）；`preferASN` 在统计阶段才写入 ASN，连接 Join 时索引不到。
- **需求**：统一 ASN 索引键格式（纯 ASN 号）；在 ASN 变为可用时补齐索引或在查询时兼容；不破坏 `target` 维度原有行为。
- **验收**：新增测试：同一 ASN、不同 target 连接可通过纯 ASN 查询命中；`preferASN` 延迟解析后也能被关联；原 target 维度行为不变。

#### R6 `hosts` 命中场景统计不丢失
- **现状问题**：TCP 路径 `dialMetadata = dialMetadata.Pure()` 产生副本后传入 `Smart.DialContext`；随后 `statistic.NewTCPTracker` 给原始 `metadata.UUID` 赋值，Smart 关闭回调按副本 `UUID`（为空）取 tracker，实测副本 `UUID=""`、`Host=""`。
- **需求**：确保 Smart 统计回调能可靠关联到 tracker（例如 tracker 使用传递的 dialMetadata，或把 UUID 同步到共享对象，或回调通过共享引用读取）；同时明确目标归并以真实域名为准（不得因 `Pure()` 清空 Host 导致按 IP 归并）。
- **验收**：构造命中 `hosts` 的 TCP 连接元数据流转测试，断言关闭回调提交统计 job 且目标为域名有效值；普通连接统计行为不回归。

#### R7 统计缓存与队列/DB 刷写一致性
- **现状问题**：`FlushQueue` 写入 bbolt 后未更新/失效 `dbResultCache`，最长 300 秒返回旧值；`RemoveNodesData` 删除 DB 数据但未清理 `dbResultCache`/`recordCache`/`unwrapCache`；`GetAllStats` 的合并依赖缓存快照，新刷写数据可能不可见。
- **需求**：队列刷写、节点清理、配置/组 flush 后，相关缓存视图必须立即可见一致（或采用版本号/失效机制）；不得出现已删除节点"复活"或新权重长时间不可见。
- **验收**：测试流程：写入统计 → `FlushQueue(true)` → 立即 `GetAllStats`/`GetBestProxyForTarget` 读取到新值；`RemoveNodesData` 后立即查询不再返回被删节点；并发刷写期间无数据竞争/panic。

#### R8 统计缓存与每连接开销优化
- **现状问题**：每连接 `AppendToGlobalQueue` 重建整个队列 map（上限 50–300），`GetSubBytesByPath` 复制整个队列快照；每连接都会执行 `logConnectionStats` 的全量字符串格式化（无论日志级别）；`recordCache` 仅 125 条导致频繁回源与 JSON 反序列化；采集/写盘与探测占用同一组 worker。
- **需求**：低频/异步化非必要开销：队列改为 O(1)/低拷贝入队与去重；日志仅在 debug 启用时格式化；统计记录缓存容量与命中率合理；worker 任务分区或限流，避免单个慢任务阻塞整体。
- **验收**：基准测试对比（高并发连接 close 场景或模拟循环）：单次统计入队+保存开销明显下降；日志级别为 info 时不产生 `logConnectionStats` 格式化成本（可用基准/分配统计）；队列阈值行为与原语义一致。

#### R9 LightGBM 模型初始化与更新可靠性
- **现状问题**：`GetModel()` 在 `NewSmart → InitSmart` 同步下载（90 秒超时）；下载失败后 `modelOnce` 不再重试，`ReloadModel` 因 `smartModel == nil` 直接跳过；`downloadModel` 未 `O_TRUNC`、非原子写。
- **需求**：
  1. 配置解析/启动不得因模型网络下载阻塞（异步下载或延迟到后台，失败回退传统算法并告警）。
  2. 下载失败后可通过重试/更新接口/后续配置重载恢复，无需重启进程。
  3. 模型文件下载与替换必须原子化（临时文件 + 校验 + rename），避免半截文件。
  4. `uselightgbm: true` 但模型不可用时的回退行为需明确并可观测。
- **验收**：模拟下载失败/成功/无效模型文件测试：解析不阻塞、失败可恢复、文件不被破坏；更新接口调用后模型热加载生效且并发预测安全。

#### R10 Smart 后台任务生命周期与泄漏控制
- **现状问题**：`NewSmart` 内立即 `InitSmart()` 启动多个定时 goroutine；配置解析在创建 Smart 组后失败（或解析结果未应用）时缺少 `Close()`，造成 goroutine/ticker 泄漏；重载期间旧实例关闭与新实例启动顺序也需确认。
- **需求**：Smart 后台任务只在配置真正生效/需要时启动，或解析失败时自动回收；多次失败解析/重载后 goroutine 数量保持稳定；`Close()` 幂等且不泄漏。
- **验收**：测试构造解析失败/重复重载场景，断言不会累积 goroutine（数量回落到基线）且关闭后无任务继续运行。

#### R11 系统内存探测跨平台、无外部命令依赖
- **现状问题**：`GetSystemMemoryUsage` 通过 `wmic`（新 Windows 已移除）与 `grep /proc/meminfo`（macOS/FreeBSD 无 `/proc`）获取内存；本机 Windows 实测固定返回 0.5，自适应阈值失效；每 5 分钟启动外部进程。
- **需求（已确认）**：使用各平台可靠、无外部进程的 API/文件读取方式：Linux/Android 直读 `/proc/meminfo`，Windows 使用系统 API，二者必须返回有效使用率；macOS/FreeBSD 允许安全回退 0.5 并输出限频告警（如可低成本精确实现也可精确实现）；探测失败时回退值需文档化且不得导致错误缩容；跨平台编译通过（windows/linux/darwin/freebsd/android）。
- **验收**：在受支持平台返回有效 0–1 使用率（±合理误差）；无法获取时返回约定的安全默认值并有日志限频告警；Windows、Linux、macOS 构建通过；不调用外部命令。

#### R12 候选数配置边界与 API 表述一致
- **现状问题**：`candidate-count`/`smart-candidate-count` 只校验下限（全局 `<1→3`，规则要求正数），运行期静默截断到 `maxSelected=10`，但 `MarshalJSON` / API 返回原始值；组内显式 `0`/负数不回落全局值而是落到默认 3。
- **需求（已确认）**：明确并实现候选数合法范围 1–10（与兼容文档推荐一致），采用**严格校验**：
  - 全局/组/规则中显式出现的非法值（`<1`、`>10`、非整数）在配置/规则解析时报错，不做静默截断；
  - 组字段缺失才继承全局；显式非法值不得静默落到默认值；
  - `MarshalJSON`/API 返回的 `distribution` / `candidateCount` 为实际生效值（范围合法时即为配置值）。
- **验收**：解析测试覆盖 0、负数、>10、缺失、合法值；API `distribution`/`candidateCount` 与实际选路使用的值一致；现有默认行为（缺省 sticky / 3）不变。

### P2（已确认全部纳入本次交付）

#### R13 域名失败探测条件与误判治理
- **现状**：`checkNodeQuality` 中 `now-wtLastCheck > 300 || now-wtLastFailure < 300` 导致失败后 5 分钟内每次低流量连接重复探测；探测使用 `https://host/?z=random`，非 2xx 即失败，对返回 403/404 的站点可能误判降级/屏蔽。
- **需求（已确认边界）**：仅修复探测节奏/冷却窗口与并发调度，**不改变 `StatusTest` 的判定标准（非 2xx 即失败）与探测 URL 策略**；同一 `(group, target, node)` 在冷却窗口内不重复探测；不降低检测有效性。
- **验收**：单元测试覆盖冷却窗口逻辑；模拟连续低流量连接时探测次数受限且不出现探测风暴；判定/URL 行为与原实现一致。

#### R14 活跃目标去重
- `GetActiveTargets` 对同一 `(target, asn, isUDP)` 更新 `lastUsed` 时旧堆元素未移除，可能重复计算预取。
- **需求**：去重或确保同一组合只处理一次；不影响活跃目标数量上限与排序语义。
- **验收**：单元测试验证无重复 `(target, asn, isUDP)` 条目，`lastUsed` 为最新值。

#### R15 `/configs` PATCH 支持 Smart 全局字段
- 现状与兼容文档一致：`PATCH /configs` 不接受 `smart-distribution` / `smart-candidate-count`。
- **需求（已确认纳入）**：`PATCH /configs` 接受 `smart-distribution` 与 `smart-candidate-count`，校验规则与配置解析一致（见 R12 严格校验语义）；保持现有其余字段行为不变。
- **验收**：PATCH 合法/非法/缺失测试与配置解析一致性测试；更新 `docs/ui-smart-distribution-compatibility.md`。

#### R16 `/connections` WebSocket 非法 `interval` 触发 panic 修复（上游既有，已确认纳入）
- **现状**：`hub/route/connections.go` 的 `getConnections` 直接以查询参数 `interval` 构造 `time.NewTicker(time.Millisecond * time.Duration(interval))`；`interval<=0`（如 `interval=0` 或负数）会触发 panic。
- **需求**：参数校验必须在创建 ticker 前完成，非法值返回 `400 Bad Request` 且不 panic；合法值行为不变；同时避免超大/异常间隔带来资源风险（按既有语义拒绝非正值）。
- **验收**：测试覆盖 `interval=0`、负数、非数字（均应返回 400 且无 panic）与合法值正常建立 WebSocket 快照循环；相关路由测试通过。
- **备注**：虽为上游既有问题，用户已确认纳入本次修复。

## 5. 交互和视觉要求

本次为内核缺陷修复与性能治理，不涉及新的 UI。API/JSON 输出保持向后兼容：

- Smart 组 `distribution` / `candidateCount` 字段继续输出；若取值范围校验改变，需同步 `docs/ui-smart-distribution-compatibility.md`。
- `/connections` 元数据字段保持现有 JSON 形态；修复并发问题不得改变字段语义与必填/可选性（`smartBlock`、`smartTarget` 现状保留）。
- 不引入破坏现有前端（metacubexd 等）的响应结构变更。

## 6. 运行和集成要求

- Go 版本与 `go.mod` 约束（go 1.20）保持兼容；不新增不必要第三方依赖（优先使用标准库与项目已有组件，如 `component/memory` 已有内存信息能力可复用评估）。
- 跨平台编译：Windows、Linux、macOS、FreeBSD、Android（按 Makefile 既有目标至少覆盖 amd64/arm64 代表目标），不得因平台 API 引入编译失败。
- 配置与数据兼容：
  - 现有配置（未设置新字段）行为不变：默认 `sticky`、候选数 `3`；
  - 现有 bbolt 缓存中历史键格式（未转义 `%/`）升级后应优雅处理（读不到时按无数据/自动重建，不崩溃）；
  - 缓存 flush 接口行为保持兼容：`POST /cache/smart/flush`、`/cache/smart/flush/{config}`。
- 可观测性：新增/调整的告警日志限频，不得在高并发日志中刷屏；关键丢弃/降级事件可定位问题。

## 7. 非功能要求

- **正确性**：现有测试及新增测试全部通过；`go test -race` 相关包无 DATA RACE。
- **性能**：见 R4 验收阈值；优化不得以显著增加内存为代价，需给出基准对比数据。
- **稳定性**：长时间运行/高并发/配置频繁重载场景无 goroutine 泄漏、无死锁、无 panic；单任务失败不影响整体。
- **并发安全**：共享状态访问有明确同步；关闭与并发提交路径有明确状态机且可测试。
- **兼容性**：API/配置/JSON/缓存键的兼容策略见第 6 节。
- **可测试性**：核心修复（RR、ASN 索引、缓存一致性、生命周期、内存探测）均有自动化测试覆盖。

## 8. 优先级汇总

| 优先级 | 编号 | 概述 | 主要影响 |
|---|---|---|---|
| P0 | R1 | 单次选路 + 规则覆盖时序 | 功能（RR 分发失真、规则覆盖失效）+ 性能 |
| P0 | R2 | 并发数据竞争 | 功能/稳定性（race、状态不一致） |
| P0 | R3 | 重载不被统计阻塞、统计不静默丢失 | 功能/稳定性/性能 |
| P0 | R4 | 选路热路径与预取/排名性能治理 | 性能（CPU/GC/延迟） |
| P1 | R5 | ASN 关联索引一致 | 功能 |
| P1 | R6 | hosts 命中统计丢失 | 功能 |
| P1 | R7 | 缓存与刷写/清理一致性 | 功能 |
| P1 | R8 | 每连接统计/日志开销优化 | 性能 |
| P1 | R9 | LightGBM 初始化/更新可靠性 | 功能/兼容 |
| P1 | R10 | Smart 任务生命周期/泄漏 | 稳定性 |
| P1 | R11 | 内存探测跨平台 | 兼容/性能 |
| P1 | R12 | 候选数边界与 API 一致性 | 功能/兼容 |
| P2 | R13 | 失败探测条件与误判治理（已确认纳入） | 功能/性能 |
| P2 | R14 | 活跃目标去重（已确认纳入） | 性能 |
| P2 | R15 | PATCH /configs 支持 Smart 字段（已确认纳入） | 兼容增强 |
| P2 | R16 | `/connections` WebSocket 非法 interval panic（上游既有，已确认纳入） | 功能/兼容 |

## 9. 验收标准（总体验收）

1. 附录 A 中已实测确认的问题（R1、R2、R5、R6、R11 的相关断言）在修复后由测试证明已消除或行为符合需求。
2. P0、P1、P2（R13–R16，已确认全部纳入）全部需求通过对应自动化测试；如后续裁剪需在本文档记录。
3. `go test ./component/smart/... ./adapter/outboundgroup/... ./rules/... ./constant/... ./tunnel/...` 全部通过；相关包 `-race` 无告警。
4. 性能基准数据有优化前后对比，达到 R4 阈值或经用户确认的调整阈值。
5. 跨平台构建通过（至少 Windows amd64、Linux amd64、macOS arm64；其它目标不回归）。
6. 兼容文档（`docs/ui-smart-distribution-compatibility.md`）与配置样例（如 `docs/config.yaml` 需要时）更新；API/配置兼容性检查通过。
7. 未引入新依赖或新增依赖有明确理由并经确认。

## 10. 关键假设

1. 本次范围限定为 Smart 相关新增/改动代码及其直接依赖；不重构 mihomo 上游既有模块（除非缺陷直接相关）。
2. 修复以“保持既有用法与默认行为兼容”为前提：默认 `sticky`、默认候选数 3、现有 API 字段与路径不变。
3. 允许补充内部接口/缓存实现与测试，不允许多个后端协议行为变更。
4. `weighted-round-robin` 的期望语义为“按权重比例轮转，同一连接只推进一次”，与现有单测 `TestWeightedRoundRobinStableAcrossReordering` 一致。
5. 历史缓存数据不需要迁移，读不到时允许自愈重建（已确认：旧键格式自动失效、不迁移）。
6. 性能阈值为建议目标，最终以人工基准复核 + 用户确认可接受范围为准。
7. 上游既有问题 `/connections` WebSocket `interval=0` 触发 `time.NewTicker` panic 已确认纳入本次修复（见 R16）。

## 11. 已确认决策（2026-12-31 用户确认）

1. **范围与优先级**：全量执行 P0 + P1 + P2（R1–R16），包括 R13 探测冷却治理、R14 活跃目标去重、R15 `/configs` PATCH 支持 Smart 字段、R16 上游 `/connections` 探测参数 panic 修复。
2. **候选数超限语义**：采用严格校验，合法范围 1–10；全局/组/规则显式非法值在解析时报错，不做静默截断；API 返回实际生效值。
3. **跨平台内存探测**：Linux/Android 直读 `/proc/meminfo`、Windows 使用系统 API 并返回有效值；macOS/FreeBSD 允许安全回退 0.5 + 限频告警（可低成本精确实现时可精确）。
4. **旧缓存兼容**：接受旧键格式（含未转义 `%/`）数据自动失效、不迁移，按无数据/自动重建处理。
5. **上游既有问题**：`/connections` WebSocket `interval<=0` 触发 ticker panic 纳入本次修复（R16）。
6. **R13 探测行为**：仅修冷却窗口与并发调度，不改变 `StatusTest` 判定标准（非 2xx 即失败）与探测 URL 策略。

## 12. 明确不在本次范围内的事项

- 前端 UI（面板）实现与样式；UI 对接按现有兼容文档执行。
- 新增 Smart 分发模式或改变权重算法/模型特征定义（除非回归测试暴露必须修复的错误）。
- LightGBM 模型训练流程与模型文件格式。
- mihomo 上游既有非 Smart 功能的重构与 bug 修复（已确认纳入的 R16 `/connections` 探测参数校验除外）。
- 性能目标之外的全面架构重构（例如替换 bbolt 存储引擎、重写规则引擎）。
- 站点文档/发布流程改造。

---

## 附录 A：审查与实测验证记录

> 以下为静态审查 + 在不修改生产代码的前提下使用临时测试文件获得的结果；临时测试文件已删除，仓库未残留变更。

### A.1 已执行的验证

| 验证项 | 方法 | 结果 |
|---|---|---|
| 现有测试 | `go test ./component/smart/... ./adapter/outboundgroup/... ./rules/...` | 全部通过 |
| 选路执行两次导致 RR 失真 | 临时测试：对比 `selectProxies` 直接调用 vs `Unwrap`+`selectProxies` | 直接调用 `[A B A B A B]`；完整路径实际使用 `[B B B B B B]`（已确认） |
| `selected` 数据竞争 | 临时测试 + `go test -race`（并发 `ForceSet` 与 `Now`） | `WARNING: DATA RACE`，写 `smart.go:583` vs 读 `smart.go:587` |
| `Metadata.DstIPASN` 数据竞争 | 临时测试 + `go test -race`（并发写字段与 `json.Marshal(metadata)`） | `WARNING: DATA RACE`，`Metadata.MarshalJSON` 读 vs 字段写 |
| ASN 索引键不匹配 | 临时测试：`Manager.Join` 后按纯 ASN/完整 ASN 查询跨目标 | `sameTarget=1`，`otherTargetByASNCode("13335")=0`，`otherTargetByFullASN("13335 Cloudflare")=1` |
| hosts 副本丢失 UUID/Host | 临时测试：模拟 `Pure()` 副本后给原对象写 UUID | 副本 `UUID=""`、`Host=""`（已确认） |
| 内存探测 | 本机（Windows）调用 `GetSystemMemoryUsage()` | 返回固定 `0.5`，耗时约 23 ms（自适应缩容失效） |
| 性能基线（200 目标 × 30 节点 = 6000 记录） | 临时基准测试（bbolt 临时库，同一进程） | `GetAllStats` 热缓存 1.93–2.26 ms/次；`GetBestProxyForTarget` 无 ASN 2.00–2.18 ms/次、带 ASN 13.19–13.32 ms/次；`GetStatsForTarget` 已存在 345–362 µs/次、不存在 1.45–1.85 ms/次；`GetPrefetchResult` 已存在 9.5–20.1 µs/次；`RunPrefetch` 176–648 ms/次（ASN 场景因缓存显著更快，但冷启动/多 ASN 场景按最坏路径估算） |

### A.2 未能实测、以静态分析确认的事项

- `Close()` 被慢探测阻塞、统计队列满载丢弃：依赖真实网络探测耗时与并发，已由代码路径确认（`Close` 等待 `statsWG`；`submitConnectionStats` 非阻塞 default 丢弃），需要实现阶段构造函数化测试复现。
- LightGBM 首次下载阻塞配置解析、失败不可恢复：由 `modelOnce`/`modelDownload` 代码路径确认，需网络故障注入测试覆盖。
- 配置解析失败泄漏 Smart 定时任务：由 `NewSmart → InitSmart` 启动 goroutine 且解析错误路径无 `Close` 确认，需 goroutine 计数测试覆盖。
- 旧缓存键转义兼容：由 `FormatDBKey`/`UnescapeKeySegment` 代码对比确认，影响仅限升级后含 `/` 或 `%` 的旧键。