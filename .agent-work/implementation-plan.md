# Smart 功能缺陷修复与性能治理 — 实施计划

> 角色：Architect  
> 依据：`.agent-work/requirements.md`（第 11 节已确认决策）、`.agent-work/architecture.md`（第 10 节已确认决策）  
> 初始状态：全部“未开始”。  
> 范围：已确认全量执行 P0+P1+P2（R1–R16），共 23 个任务（P01–P23）；P2 任务（P20–P23）已纳入正常实施顺序，不再标注“可选”。  
> 约束：Go 1.20 兼容；不新增不必要依赖；跨平台（Windows/Linux/macOS/FreeBSD/Android）可编译；不破坏 API/配置兼容性；暂未开始开发（文档供用户审阅）。

| 编号 | 任务 | 涉及模块/文件 | 完成条件 | 测试方式 | 状态 |
|---|---|---|---|---|---|
| P01 | 建立基线测量与测试骨架（R1/R2/R4/R8 复现/基准） | `component/smart/*_test.go`（新增基准/测试辅助）、`adapter/outboundgroup/*_test.go`、`tunnel/statistic/*_test.go`（按需） | 可重复运行 200×30 / 500×30 临时 bbolt 基准并记录优化前数据；可复现 `selected`/`DstIPASN` race、ASN 索引不匹配、hosts 副本 UUID/Host、RR 双决策的测试骨架已建立（修复前可作为基线/跳过标记，修复后转为断言） | `go test ./component/smart/... ./adapter/outboundgroup/...`；`go test -race` 相关包；`go test -bench` 记录基线 | 已完成 |
| P02 | 连接元数据共享 Smart 状态与访问器（R2/R6 基础） | `constant/metadata.go`（新增 `metadataSmartState`/方法、调整 `Pure`/`Clone`/`MarshalJSON`）、`tunnel/statistic/tracker.go`（`SetUUID`） | `Pure()` 复制共享 UUID/原始 Host/ASN/SmartTarget/SmartDistribution/SmartCandidateCount/SmartBlock 状态，`Clone()` 隔离；`Get/Set` 访问器有锁保护；`MarshalJSON` 锁内快照且 JSON 字段/省略规则不变；tracker 通过 `SetUUID` 写入 | 新增 metadata 单测（Pure 副本读写共享、Clone 隔离、JSON 字段回归）；`go test -race ./constant/... ./tunnel/statistic/...` | 已完成 |
| P03 | `Smart.selected` 与组配置状态并发同步（R2） | `adapter/outboundgroup/smart.go`（`selected` 读写全部收口；`ForceSet`/`Set`/`Now`/`MarshalJSON`/`Unwrap`/`selectProxies`/`checkNodeQuality`） | `selected` 使用 `sync.RWMutex` 或等价同步；所有读写点经统一 helper；`Now` 清理无效选择时安全；`MarshalJSON` 输出 `fixed`/`now` 一致 | 新增并发测试：`ForceSet` 写 vs `Now`/`MarshalJSON` 读；`go test -race ./adapter/outboundgroup/...` 无 DATA RACE；现有 `smart_test.go` 通过 | 已完成 |
| P04 | 统计记录原子创建与不可变统计快照（R2） | `component/smart/stats.go`（`GetOrCreateAtomicRecord` 独立 key 创建同步、单点读取）、`adapter/outboundgroup/smart.go`（`connectionStatsJob` 使用 `StatsMetadata` 快照，worker 不回写共享 Metadata；并行失败 job 快照化） | 拨号路径与 worker 并发同一 key 只会创建/缓存一份记录，不触发整组扫描；`recordConnectionStats`/探测相关路径不直接写共享 `*C.Metadata`；`StatsMetadata` 抓取在提交时完成 | 并发创建同一记录测试（断言指针一致/计数）、并行失败 job + metadata 快照 `-race` 测试；`go test -race ./component/smart/... ./adapter/outboundgroup/...` | 已完成 |
| P05 | 选路纯化与单次决策 + 连接级决策记忆（R1） | `adapter/outboundgroup/smart.go`（建议拆 `smart_selection.go`；`previewProxy` 纯只读、`selectProxies(ctx,...)` 唯一决策、`effectiveDistribution` 使用校验值、决策记忆随 metadata 状态） | `Unwrap`/`IsL3Protocol` 不写 metadata、不推进 RR、不消耗随机数、不触发 DNS/网络；`DialContext`/`ListenPacketContext` 每次连接每组仅决策一次；重试/重复进入复用已决策结果（不二次推进）；纯过滤逻辑保持原优先级/屏蔽/健康过滤语义 | 单测：Unwrap+模拟 Dial 路径决策调用次数=1；等权两节点 RR 完整路径序列按 A/B（2:1 加权比例正确）；组 `weighted-random` + 规则 `sticky` 首次生效（反之亦然）；`IsL3Protocol` 前后 RR 状态不变；现有 `outboundgroup` 测试通过 | 已完成 |
| P06 | `tunnel` 规则覆盖时序与 hosts/UDP 元数据传播（R1/R6） | `tunnel/tunnel.go`（`match` 先计算/写入规则级 Smart 字段并用纯预览探测链；保留 Pass/Rematch/无 Smart 清理语义；TCP hosts 路径共享状态；UDP 在拨号前传播 Smart 字段/原始 Host；`resolveMetadata`/`CheckPassRule` 纯 Unwrap） | 任何选路决策前规则 `smart-distribution`/`smart-candidate-count` 已写入 metadata 并生效；TCP hosts 命中连接关闭回调可获取 UUID、提交统计 job、目标为域名通配（非 IP）；UDP `DNSMapping/DNSHosts` 场景 Smart 选路前字段完整；普通 TCP/UDP/hosts 行为不回归 | hosts 命中元数据流转单测/集成测试（断言副本 UUID、OriginalHost、SmartTarget、job 目标）；UDP 元数据传播测试；规则覆盖测试；`go test ./tunnel/... ./adapter/...` | 已完成 |
| P07 | 全局操作队列改为 O(1) upsert/点查（R8/R4 基础） | `component/smart/common.go`、新增 `component/smart/queue.go`；替换 `AppendToGlobalQueue`/`getGlobalQueueSnapshot`/drain/filter/remove 内部实现 | 入队不再重建整队列 map/slice；单 key 点查 O(1)；前缀查询/drain/阈值语义（50–300、按 key 去重覆盖、强制刷写）与原语义一致；并发安全；`InitQueue` 可测试重置 | 队列单测（upsert 覆盖、阈值触发、drain/filter/remove、空队列）；并发读写 `-race`；基准对比单次 append 分配并断言下降 | 已完成 |
| P08 | 分组解析索引、字节预算缓存与版本/失效基础设施（R4/R7） | 新增 `component/smart/index.go`；修改 `stats.go`、`memory.go`、`common.go`、`cachefile.go`（按组 `groupState`：stats summary/ASN 聚合/prefetch/node/host/ranking；懒加载；写穿；`cacheBudget` 与组级 LRU/单值上限；`invalidateGroup/Config/All`） | 索引可由单组 DB 懒加载并正确解析；写入/删除/直写 DB 钩子能更新或失效索引；字节预算可配置/测试注入，超预算按 LRU 淘汰且单条过大不入缓存；现有 `smart_store_test.go` 全部通过 | 索引单测（stats/ASN 聚合与替换、prefetch 点查、预算淘汰/超大值跳过）；现有测试回归；并发读写/失效 `-race`；内存/预算压力测试 | 已完成 |
| P09 | 热路径查询改为索引/点查并消除整组扫描（R4） | `component/smart/stats.go`、`cachefile.go`、`memory.go`（`GetBestProxyForTarget`、`GetPrefetchResult`、`GetStatsForTarget`、`GetAllStats`、`GetNodeStates`、`GetBlockedNodes`、`GetHostStatus` 等按 §4.4.3 重写） | 单目标/单目标+节点查询不再全量遍历/复制整组记录；ASN 查询使用节点-ASN 聚合索引（或等价结果缓存）且不逐条反序列化全部目标；`GetPrefetchResult` 命中 O(1)；`GetStatsForTarget` 缺失不再全组重扫；返回结果/公开方法语义保持 | 200×30 基准：无 ASN `GetBestProxyForTarget` 平均 ≤0.5ms、带 ASN ≤2ms、`GetPrefetchResult` 命中 ≤50µs 且不随目标数线性增长（对比基线）；`GetStatsForTarget` 存在/缺失显著改善；功能一致性测试（索引结果 vs 直接 DB 解析） | 已完成 |
| P10 | `RunPrefetch`/`GetNodeWeightRanking` 单快照复用与 debug 日志守卫（R4/R8） | `component/smart/stats.go`（`RunPrefetch`、`GetNodeWeightRanking`、`GetActiveTargets` 复用一次索引/快照；去掉逐目标全量重建；debug 字符串格式化受 `log.Level()` 守卫）、`adapter/outboundgroup/smart.go`（必要时调用调整） | 一轮预取/排名只读取/解析组级数据一次；预取结果更新保持索引一致；debug 关闭时不构造逐目标格式化字符串；500×30 增长与记录数线性；无行为回归（prefetch 增量更新/旧值清理/ASN 缓存语义） | 200×30 `RunPrefetch` ≤200ms 基准（对比 176–648ms 基线）；500×30 线性增长基准；debug 级别 info 时分配/格式化开销基准；预取合并/清理单元测试 | 已完成 |
| P11 | 刷写/清理/删除后的缓存与索引一致性（R7） | `component/smart/cachefile.go`、`common.go`、`stats.go`、`memory.go`（`FlushQueue`/`BatchSave` 失败保留、`RemoveNodesData`、`FlushByLevel`/`clearCache`、`CleanupOldRecords`、`DBBatchPutItem`/`DeletePrefix` 失效钩子；清理 `recordCache`/`unwrapCache`/`dbResultCache`/各索引） | `FlushQueue(true)` 成功后立即查询可见新值且无旧缓存；刷写失败不丢待写数据；`RemoveNodesData` 后立即不返回被删节点且清理相关 unwrap/record/host 状态；`FlushByLevel`/`FlushAll` 隔离兄弟组并清空对应索引；并发刷写/读取无 race/panic | 流程测试：写入→`FlushQueue(true)`→立即 `GetAllStats`/`GetBestProxyForTarget`；删除后立即查询；`FlushByGroup` 不误删/误清 `AB`；并发刷写/删除/读取 `-race`；现有 store 测试通过 | 已完成 |
| P12 | 统计快路径/日志/缓存/采集器开销优化（R8） | `adapter/outboundgroup/smart.go`（`recordConnectionStats` 快路径、日志 `log.Level()` 守卫、合并重复计算）、`component/smart/stats.go`/`memory.go`（`recordCache` 预算/容量调整、减少回源反序列化）、`component/smart/lightgbm/collector.go`（异步有界 writer、丢弃计数/限频告警） | info 级别下不产生 `logConnectionStats` 字符串格式化成本；`AppendToGlobalQueue`/统计保存单次开销与分配明显下降；`recordCache` 命中率/容量合理且受预算保护；CSV 写盘不占用 stats worker、队列满/关闭行为明确且可观测 | 高并发/循环模拟单连接统计入队+保存分配基准对比；info 日志级别基准/分配测试；collector 异步/丢弃/关闭测试；`go test -race` | 已完成 |
| P13 | 统计运行期解耦、探测调度器与 Close 有界等待/队列可观测（R3） | `adapter/outboundgroup/smart.go`（建议 `smart_runtime.go`/`smart_probe.go`：`statsRuntime` 状态机、全局快速 worker 池、队列满 `droppedQueue` 计数+限频告警、关闭后拒绝提交计数；独立可取消 `probeScheduler` 去重/冷却；探测结果回调 `UpdateHostStatus`/`findSameConnection`；`Close` 有界等待常量可注入；DNS 移出 worker 使用选路 ctx） | 慢 `StatusTest`/慢任务下 `Close()` 在约定上限内返回、无死锁；队列满载有告警日志+丢弃计数且进程稳定；关闭后回调不再提交/阻塞；正常关闭前最后一次连接统计仍被保存；探测/任务可上下文取消且不阻塞无关统计；`StatusTest` 判定标准默认不变 | 注入慢探测/慢 worker 并发测试断言 Close 时限与无死锁；队列持续满载测试（日志捕获/计数断言）；关闭前最后统计保存测试；关闭后提交不阻塞测试；`go test -race` | 已完成 |
| P14 | Smart 后台任务生命周期 `Start()`/`Close()` 与全局任务包级化（R10） | `adapter/outboundgroup/smart.go`（移除 `NewSmart` 内 `InitSmart` 启动副作用；新增幂等 `Start()`/`Close()`；定时任务共享上下文可取消；全局任务改为包级函数不捕获实例）、`hub/executor/executor.go`（`updateProxies` 后对 Smart 组 `Start`；`closeSmart` 幂等关闭）、`adapter/outboundgroup/parser.go`/`config`（必要时保持构造兼容） | 构造/解析 Smart 不启动 goroutine、不加载模型/ASN；解析失败/未应用无 goroutine/ticker 泄漏；重复重载失败后 goroutine 回到基线；`Close()` 幂等且关闭后无定时任务继续运行；配置生效后任务正常启动 | goroutine 数量稳定测试（解析失败/重复解析/重载，带重试等待）；`Start`/`Close` 幂等与任务停止测试（测试钩子计数）；现有配置解析/执行器相关测试通过 | 已完成 |
| P15 | ASN 关联索引统一与延迟补索引（R5） | `tunnel/statistic/manager.go`（分离 `smartTargetIDs`/`smartASNIDs`，`NormalizeASNCode` 纯 ASN，按连接记录 key，`IndexSmartASN`、精确 `Leave`、`GetSmartTargetIDs` 规范化并集）、`tunnel/statistic/tracker.go`、`adapter/outboundgroup/smart.go`（ASN 可用时调用补索引，读 metadata 访问器） | Join/Leave 使用纯 ASN key（完整 `"13335 Cloudflare"` 不再作为 ASN key）；同一 ASN 不同 target 可跨目标命中；`preferASN` 延迟解析后也能被关联；原 target 维度行为不变；连接退出清理精确无残留 | 单测：纯 ASN 跨目标查询命中、完整 ASN 兼容、延迟补索引后命中、Leave 清理、target 维度不回归；`go test -race ./tunnel/statistic/... ./adapter/outboundgroup/...` | 已完成 |
| P16 | LightGBM 异步模型管理器、原子下载替换、失败恢复与回退可观测（R9） | `component/smart/lightgbm/lightgbm.go`、新增 `manager.go`（模型状态机、`CurrentModel`/`EnsureModelAsync`/`ReloadModel` 非阻塞可恢复、临时文件+校验+`os.Rename` 原子替换、失败退避/重试）、`collector.go`（与 P12 协同）、`adapter/outboundgroup/smart.go`（动态获取模型、不可用回退传统算法+限频告警；移除 `InitSmart` 同步下载依赖）、`component/updater/update_lgbm.go`（原子写入/重载协同） | 配置解析/`Start` 不因模型下载阻塞；下载失败后可重试/`ReloadModel`/更新接口/配置重载恢复且无需重启；失败不损坏旧模型/不留半截目标文件；`uselightgbm: true` 不可用时回退传统算法且日志可观测；并发预测/重载无 race | 注入下载函数/HTTP/临时路径测试：失败/成功/无效模型/半截临时文件；解析非阻塞计时断言；失败后恢复测试；`ReloadModel` 在 `smartModel==nil` 时加载；并发 `PredictWeight`+重载 `-race`；现有模型/预测测试 | 已完成 |
| P17 | 系统内存探测跨平台无外部命令实现与安全回退（R11） | `component/smart/common.go`（移除 `cmd`/`runtime` 外部命令逻辑，调用平台实现/回退）、新增 `memsys_linux.go`（`linux \|\| android`）、`memsys_windows.go`、`memsys_darwin.go`、`memsys_freebsd.go`、`memsys_other.go`；`component/smart/memory.go`（`AdjustCacheParameters` 使用 `(usage, ok)`，失败保持参数/首次回退+限频告警） | Windows 使用 `GlobalMemoryStatusEx`（本机返回有效 0–1 值非固定 0.5）；Linux/Android 直读 `/proc/meminfo`；macOS/FreeBSD 尽力系统 API/sysctl，失败回退文档化 0.5 且不导致错误缩容/抖动；告警限频；Go 各平台目标编译通过，无外部命令 | 解析/回退/限频告警单测（可注入读取）；Windows 本机实测范围与值；`AdjustCacheParameters` 失败保持参数测试；跨平台构建验证命令（windows/amd64、linux/amd64、darwin/arm64、freebsd/amd64、android/arm64 等） | 已完成 |
| P18 | 候选数边界校验、继承语义与 API 一致性及文档（R12） | `config/config.go`（区分全局缺失/显式非法，统一分布/候选数校验）、`adapter/outboundgroup/parser.go`、`rules/parser.go`、`adapter/outboundgroup/smart.go`（生效值/`MarshalJSON` 一致）、`docs/ui-smart-distribution-compatibility.md`、必要时 `docs/config.yaml` | 全局/组/规则的候选数范围 1–10（按确认策略：推荐显式非法解析报错）；组字段缺失才继承全局、显式非法不得静默落到默认；规则 `>10` 校验；`MarshalJSON`/API `distribution`/`candidateCount` 与实际选路生效值一致；默认 `sticky`/3 不变；文档同步 | 表驱动单测覆盖 0、负数、>10、缺失、合法值（全局/组/规则）；`MarshalJSON` 与 `effectiveDistribution` 一致性测试；现有配置/规则测试回归；文档检查 | 已完成 |
| P19 | 全量回归、race、性能基准与跨平台构建验收（R1–R16 总验收） | 测试文件（各包新增/调整，含 `hub/route/connections_test.go`、`hub/route/configs_test.go` 等 R15/R16 测试）、必要时 Makefile/脚本说明（不新增依赖）、文档同步 | 相关包全部测试通过（含 R13–R16）；`-race` 相关包无 DATA RACE；基准记录前后对比达到确认阈值（或用户确认调整）；全平台代表目标构建通过；无新依赖；更新 `docs/ui-smart-distribution-compatibility.md`（1–10 严格校验、PATCH 支持）；R16 `interval=0`/负数/非数字返回 400 且无 panic 测试通过；提交测试说明给 Tester | `go test ./component/smart/... ./adapter/outboundgroup/... ./rules/... ./constant/... ./tunnel/... ./config/... ./hub/route/...`；`go test -race` 相关包；`go test -bench`；多 GOOS/GOARCH 构建；测试说明与独立 Tester 复核 | 已完成 |
| P20 | R13 探测冷却窗口与并发调度（P2，已确认纳入） | `adapter/outboundgroup/smart.go`（建议 `smart_probe.go`：`probeScheduler` 按 `(group, config, wildcardTarget, node)` 维护 in-flight 与冷却窗口，冷却常数可测试注入；并发有界、context 可取消；**不修改** `StatusTest` 判定标准（非 2xx 即失败）与探测 URL 策略）、`docs`（行为说明） | 仅修冷却窗口/并发调度，不改判定与 URL；同一 `(group,target,node)` 在冷却窗口内不重复探测、同键并发只保留一个探测；连续低流量连接下不出现探测风暴；不降低检测有效性；与 P13 探测调度器为同一实现，不重复建设 | 冷却窗口/并发去重单测（注入可计数/慢探测函数）；模拟连续低流量连接断言探测次数受限且不 panic/无 race；判定标准与 URL 未改回归测试（原 `StatusTest` 行为不变）；`go test -race ./adapter/outboundgroup/...` | 已完成 |
| P21 | R14 `GetActiveTargets` 活跃目标去重（P2，已确认纳入） | `component/smart/stats.go`（同一 `(target,asn,isUDP)` 更新 `lastUsed` 时移除/惰性丢弃堆中旧条目或重建，避免重复；不改变活跃目标数量上限/排序语义） | 返回的活跃目标中同一 `(target,asn,isUDP)` 只出现一次，`lastUsed` 为最新值，最终结果顺序/上限符合原语义 | 单元测试构造同一目标/ASN/UDP 多次更新，断言无重复条目、`lastUsed` 最新、上限与排序正确；`RunPrefetch` 回归测试 | 已完成 |
| P22 | R15 `/configs` PATCH 支持 Smart 全局字段（P2，已确认纳入） | `hub/route/configs.go`（加入 `smart-distribution`/`smart-candidate-count` 请求字段与统一校验：复用 P18 的 `NormalizeSmartDistribution`/`ValidateSmartCandidateCount`，更新 General/全局默认并保持与配置解析语义一致；非法返回 400 且不修改配置；未提供字段保持原值）、`config/config.go`（校验函数可见性/复用）、`docs/ui-smart-distribution-compatibility.md`（说明 PATCH 支持与 1–10 严格校验） | PATCH 接受两字段并按与配置解析一致的**严格校验（1–10，显式非法报错、不静默截断）**校验/生效；非法值返回 400 且配置不被修改；缺失字段保持原值；其余 PATCH 字段行为不变；文档同步更新 | 表驱动 PATCH 校验测试（合法/非法：0、负数、>10、非整数/类型错误/缺失）与配置解析一致性交叉断言；PATCH 生效测试（更新后全局 Smart 默认值变化）；现有路由/配置测试回归；文档检查 | 已完成 |
| P23 | R16 `/connections` WebSocket `interval` 非法值 panic 修复（P2，已确认纳入，上游既有） | `hub/route/connections.go`（抽包内纯函数 `parseConnectionsInterval(raw string) (int64, error)`；在 `wsUpgrade` **之前**校验：缺省 1000；`interval<=0`、非数字、非整数、溢出 `MaxInt64/ms` 的上限值均返回 `400 Bad Request` + 既有 `ErrBadRequest`，不进入 `time.NewTicker`；合法值行为不变；非 WebSocket 请求行为不变）、新增 `hub/route/connections_test.go` | `interval=0`、负数、非数字、溢出值在 WebSocket 分支返回 400 且不 panic（校验先于握手）；合法值（如 `1000`、`50`）与缺省值正常完成握手并进入快照循环；不改变快照 JSON 与帧格式；无新增依赖 | 表驱动 `parseConnectionsInterval`（`""`、`1000`、`50`、`0`、负数、`abc`、`1.5`、溢出值）；HTTP 层带 `Upgrade: websocket` 的非法 `interval` 断言 400 且无 panic（测试内 `defer recover`）；合法值/缺省 `httptest.NewServer` + 标准库手工 WebSocket 握手收到首个快照帧；非 WebSocket 请求带 `interval=0` 仍返回 200 快照；`go test ./hub/route/...`（含 `-race`） | 已完成 |

---

## 建议实施顺序与依赖关系

1. **阶段 1：基线与并发安全基础**
   - `P01`（基线/测试骨架）→ `P02`（metadata 共享状态）→ `P03`（`selected` 同步）→ `P04`（原子记录/不可变快照）。
   - 依赖：`P03` 可并行于 `P02`；`P04` 依赖 `P02`（快照依赖 metadata 状态接口）。
2. **阶段 2：选路正确性与元数据通路**
   - `P05`（纯预览/单次决策）依赖 `P02`、`P03`；`P06`（tunnel 顺序/hosts/UDP）依赖 `P02`、`P05`（纯 Unwrap）。
   - `P15`（ASN 索引，R5）依赖 `P02`（metadata ASN 访问器）；可与 `P06` 并行。
3. **阶段 3：存储层性能与一致性**
   - `P07`（队列 O(1)）→ `P08`（分组索引/预算/失效基础）→ `P09`（热查询重写）→ `P10`（预取/排名复用）→ `P11`（刷写/清理一致性）。
   - 依赖链：`P07` ↔ `P08`（队列提供点查/写穿钩子）；`P09`、`P11` 依赖 `P08`；`P10` 依赖 `P08`、`P09`。
   - `P12`（日志/采集器/缓存开销）依赖 `P07`、`P08`（队列/recordCache 基线）；采集器部分可与 `P16` 协同。
4. **阶段 4：运行期可靠性与模型**
   - `P13`（探测调度/Close/队列可观测）依赖 `P03`、`P04`、`P12`；`P14`（Start/Close 生命周期）依赖 `P13`（关闭状态机）但可与 `P12` 部分并行，需与 `adapter`/`executor` 改动合并。
   - `P16`（LightGBM）依赖 `P02`/`P04`（metadata/快照）、`P13`/`P14`（生命周期与异步任务接口）；可与阶段 3 部分并行（独立文件为主，最后合并 `smart.go` 调用）。
5. **阶段 5：平台、配置与文档**
   - `P17`（系统内存）、`P18`（候选数/API/文档）可在阶段 3/4 并行；`P17` 修改 `common.go`/`memory.go` 时注意与 `P08`/`P11` 合并顺序；`P18` 改动 `smart.go` 时注意与 `P05`/`P13` 协调。
6. **阶段 6：P2 全量（R13–R16，已确认纳入，不再可选）**
   - `P20`（R13）依赖 `P13` 探测调度器（复用同一 `probeScheduler`，仅修冷却/并发，不改 `StatusTest` 判定与 URL）；`P21`（R14）依赖 `P08`/`P10`（索引/活跃目标）；`P22`（R15）依赖 `P18` 的统一校验与文档，且需更新兼容文档；`P23`（R16）无前置依赖，可独立实施（涉及 `hub/route/connections.go` 与新增测试，可与阶段 3/4/5 并行，建议不晚于阶段 6 完成）。
   - 阶段 6 可在阶段 5 完成前与阶段 4 部分并行（`P23` 完全独立；`P21`/`P22` 以 `P10`/`P18` 完成为前提）。
7. **阶段 7：总验收**
   - `P19` 依赖 P01–P23 全部完成（含 P20–P23）；由 Tester 独立执行测试并生成 `test-report.md`。

## 已确认决策（原待确认事项 Q1–Q6，2026-12-31 用户确认）

- 以下决策均已确认（与 `.agent-work/requirements.md` 第 11 节、`.agent-work/architecture.md` 第 10 节一致），Developer 按此执行，不得把已确认事项重新当作待定或擅自改变：
  1. Q1 范围：全量执行 P0+P1+P2（R1–R16，任务 P01–P23），含 R13/R14/R15/R16；
  2. Q2 候选数：严格校验 1–10，全局/组/规则显式非法值解析时报错，不静默截断；API 返回实际生效值；
  3. Q3 内存探测：Linux/Android 直读 `/proc/meminfo`，Windows 使用系统 API 返回有效值；macOS/FreeBSD 允许安全回退 0.5 + 限频告警（低成本可精确实现时精确实现）；
  4. Q4 旧缓存键：自动失效、不迁移；
  5. Q5 `/connections` WebSocket `interval` panic：纳入本次修复（R16 / P23），非法值返回 400 且不 panic；
  6. Q6 R13：仅修冷却窗口/并发调度，不改变 `StatusTest` 判定标准与探测 URL 策略。
- 如实施中发现架构无法支持需求或需改变上述决策，按 `.github/copilot-instructions.md` 变更管理流程先反馈并请求用户确认，再更新工作文件。

## 状态说明

- 所有任务当前状态统一为“未开始”（暂不开始开发，本文档供用户先审阅）。
- Developer 实施时按任务编号更新状态（如“进行中/已完成/阻塞”），并在完成后补充测试命令、基准数据与偏差说明；不得静默覆盖已确认需求/架构决策。


---

## 实施记录（Developer，2026-12-31）

> 全部 23 个任务（P01–P23）已完成；R1–R16 均有自动化测试覆盖。以下记录实际修改、测试命令与结果。

### 阶段 1：基线/并发安全基础（P01–P04）

- P01：新增 `component/smart/index_store_test.go`、`component/smart/benchmark_test.go`、`component/smart/lightgbm/manager_test.go`、`adapter/outboundgroup/smart_behavior_test.go`、`tunnel/tunnel_smart_test.go`、`tunnel/statistic/manager_test.go`、`constant/metadata_smart_test.go`、`config/smart_config_test.go`、`rules/parser_smart_validate_test.go`、`hub/route/configs_smart_test.go`、`hub/route/connections_interval_test.go`。
- P02：`constant/metadata_smart.go` 新增连接级共享 `metadataSmartState` 与全部访问器、`StatsMetadata` 快照、`DoDecision` 决策记忆；`Pure()` 共享状态并保留 `OriginalHost`，`Clone()` 隔离；`MarshalJSON` 锁内快照且 JSON 字段/省略规则不变；`tunnel/statistic/tracker.go` 改用 `SetUUID`；`rules/common/ipasn.go` 改用 `SetDstIPASN`。
- P03：`adapter/outboundgroup/smart.go` 的 `selected` 全部经 `selectedMu` 收口（`ForceSet`/`Now`/`MarshalJSON`/`Unwrap`/`selectProxies`/`checkNodeQuality`）。
- P04：`component/smart/stats.go` 为 `GetOrCreateAtomicRecord` 增加独立分片创建锁；统计 job 改为不可变 `C.StatsMetadata` 快照，worker 不再写共享 `Metadata`；并行拨号失败 job 各自快照化。

### 阶段 2：选路正确性与元数据通路（P05–P06，P15）

- P05：拆出 `smart_selection.go`；`Unwrap`/`IsL3Protocol` 使用纯只读 `previewProxy`（不写 metadata、不推进 RR、不消耗随机数、不触发 DNS/网络、预览不 shuffle）；`selectProxies(ctx,...)` 为唯一决策入口，规则级覆盖读取共享状态，`DoDecision` 按 `组+网络` 记忆决策，重试/重复进入不二次推进。
- P06：`tunnel/tunnel.go` 使用 metadata 访问器写规则级字段/清理非 Smart 字段；UDP 路径移除拨号后的字段回填（依赖共享状态）；TCP hosts `Pure()` 副本通过共享状态获得 UUID/OriginalHost/规则字段并驱动目标归并。
- P15：`tunnel/statistic/manager.go` 拆分 target/ASN 索引，`NormalizeASNCode` 纯 ASN 键，`IndexSmartASN` 延迟补索引，`Leave` 按连接记录精确清理，`GetSmartTargetIDs` 规范化并集；`Smart` 在选路 ASN 可用与统计快照处理时调用 `IndexSmartASN`。

### 阶段 3：存储层性能与一致性（P07–P12，P21）

- P07：新增 `component/smart/queue.go`（map+顺序列表 O(1) upsert/点查、阈值 drain、失败 requeue），`AppendToGlobalQueue` 不再重建整队列。
- P08：新增 `component/smart/index.go`：按组解析索引（stats 摘要、节点-ASN 小时桶聚合、prefetch 解析缓存、字节点查），懒加载+写穿，组级 LRU 字节预算（默认 64MB，单值上限 1MB，超大 prefetch 返回但不缓存），`DBBatchPutItem`/`DBBatchDeletePrefix` 自动失效索引。
- P09：`GetBestProxyForTarget` 无 ASN 直接按 target 点查/索引 O(节点数)，有 ASN 使用节点-ASN 聚合索引 O(节点数×桶数)；`GetPrefetchResult` 命中 O(1)；`GetStatsForTarget` 单 key 点查/目标前缀加载；`GetAllStats` 由索引构建。
- P10：`RunPrefetch` 复用一次全组索引与活跃目标快照，节点存在性使用索引点查；`GetNodeWeightRanking` 复用索引/prefetch 缓存；debug 字符串格式化受 `log.Level() <= log.DEBUG` 守卫。
- P11：`FlushQueue` 失败 requeue；`RemoveNodesData` 移除节点/预取/排名相关队列项并失效组索引与 record/unwrap/blocked/hostStatus/dbResult 缓存；`FlushByLevel` 先持久化其它级别队列再删 DB、后清缓存/索引，兄弟组隔离保持。
- P12：`recordConnectionStats` 快路径使用快照、`logConnectionStats` 在非 DEBUG 直接返回（info 级别 0 分配测试）；`recordCache` 最小容量 500；`lightgbm/collector.go` 改为有界异步队列+独立 writer，队满丢弃计数+限频告警，关闭有界刷新。
- P21：`GetActiveTargets` 从索引一次构建并用 map 去重 `(target,asn,isUDP)`，保留最新 `lastUsed`、上限与升序语义。

### 阶段 4：运行期可靠性与模型（P13–P14，P16）

- P13：`smart_runtime.go` 实现 stats 状态机（running/closing/closed）、`statsCloseWait`（默认 2s，可注入）、队列满 `statsQueueDropped` + 10s 限频 Warn、关闭后 `statsClosedDropped` 不阻塞；`Close()` 有界等待定时任务/统计/探测调度器；正常关闭前已接受统计仍被处理。
- P14：`NewSmart` 不再启动 goroutine/模型/ASN；新增幂等 `Start()`/`Close()`，定时任务使用实例可取消 ctx；全局任务改为包级函数不捕获实例，`globalTasksOnce` 仅首次 `Start` 启动；`executor.updateProxies` 对 Smart 组调用 `Start()`，`closeSmart` 幂等 `Close()`。
- P16：新增 `lightgbm/manager.go` 模型管理器（`CurrentModel`/`EnsureModelAsync`/`ReloadModel`/`ModelStatus`，非阻塞加载、失败可重试/热重载、临时文件+校验+`os.Rename` 原子替换、限频失败告警）；`Smart` 动态取模型并在不可用时回退传统算法+限频告警；下载函数/模型路径/加载函数可注入测试；`updater.UpdateLgbmModel` 通过 `ReloadModel` 热加载仍生效。

### 阶段 5：平台、配置与文档（P17–P18）

- P17：新增 `memsys_linux.go`（`/proc/meminfo`）、`memsys_windows.go`（`GlobalMemoryStatusEx`）、`memsys_parse.go`（解析单测）、`memsys_darwin.go`/`memsys_freebsd.go`/`memsys_other.go`（按已确认决策安全回退 0.5）；`common.go` 移除外部命令，失败限频告警；`AdjustCacheParameters` 首次失败用文档化回退、后续失败保持参数；`GetSystemMemoryUsage` 对外返回 0–1。
- P18：`component/smart/validate.go` 提供 `NormalizeSmartDistribution` 与 `ValidateSmartCandidateCount`（严格 1–10）；`RawConfig.SmartCandidateCount` 改为 `*int` 区分缺失/显式值，`UnmarshalRawConfig` 拒绝非整数/非字符串；`config.parseGeneral`、`adapter/outboundgroup/parser.go`（显式键存在才校验/继承）、`rules/parser.go` 统一严格校验；`NewSmart` 校验并拒绝显式非法值，`MarshalJSON` 输出 `effectiveDistribution(nil)` 生效值；`docs/ui-smart-distribution-compatibility.md` 已更新。

### 阶段 6：P2 全量（P20，P22–P23）

- P20：`smart_probe.go` 实现 `probeScheduler`：按 `(group,config,target,node)` 冷却窗口（默认 5min，可注入）与 in-flight 去重、有限并发、ctx 取消/超时；`checkNodeQuality` 异常探测改为异步调度并由回调写 `UpdateHostStatus`/`findSameConnection`；`StatusTest` 判定（非 2xx 即失败）与 URL 策略保持不变。
- P22：`hub/route/configs.go` `PATCH /configs` 接受 `smart-distribution`/`smart-candidate-count`，复用统一校验，非法返回 400 且不修改配置，缺失保持原值；`hub/executor/executor.go` 保存全局 Smart 默认值并由 `GET /configs` 返回；文档同步。
- P23：`hub/route/connections.go` 新增 `parseConnectionsInterval`，在 `wsUpgrade` 之前校验（缺省 1000ms，`<=0`/非整数/溢出 `MaxInt64/ms` 返回 400 不 panic），合法值/缺省行为不变，非 WebSocket 请求行为不变。

### 阶段 7：总验收（P19）

执行过的命令与结果：

- `go build ./...`：通过。
- `go test ./component/smart/... ./adapter/outboundgroup/... ./rules/... ./constant/... ./tunnel/... ./config/... ./hub/route/... -count=1`：全部通过。
- `go test -race ./component/smart/... ./adapter/outboundgroup/... ./constant/... ./tunnel/statistic/... ./rules/... ./config/... ./tunnel/... ./hub/route/... -count=1`：全部通过，无 DATA RACE。
- 跨平台构建（`CGO_ENABLED=0`）：`GOOS=linux GOARCH=amd64 go build ./...`、`GOOS=darwin GOARCH=arm64 go build ./...`、`GOOS=freebsd GOARCH=amd64 go build ./...`、`GOOS=android GOARCH=arm64 go build ./component/... ./constant/... ./adapter/... ./tunnel/... ./config/... ./hub/... ./rules/...` 均通过；本机 `windows/amd64` 构建与测试通过。
- 性能基准（Windows amd64, i7-1260P，200 目标×30 节点=6000 记录，`-benchmem`）：
  - `GetBestProxyForTarget` 无 ASN：50x 平均 ≈81.6 µs/op；2000x 稳态 ≈22.5 µs/op（基线 2.0–2.2 ms，阈值 ≤0.5 ms 达标）。
  - `GetBestProxyForTarget` 带 ASN：≈6.4–14.4 µs/op（基线 13.2–13.3 ms，阈值 ≤2 ms 达标）。
  - `GetPrefetchResult` 命中：≈76 ns/op，0 allocs（O(1)，基线 9.5–20.1 µs 且随目标数增长）。
  - `GetStatsForTarget` 存在 ≈1.7 µs、缺失 ≈1.3 µs（基线 345–362 µs / 1.45–1.85 ms）。
  - `GetAllStats` 6000 记录 ≈1.16 ms/op（已不再作为每次选路前置）。
  - `RunPrefetch` 200×30 ≈4.55 ms/op、500×30 ≈7.90 ms/op（基线 176–648 ms，阈值 ≤200 ms 达标；记录数 2.5× 对应时间约 1.74×）。
  - 队列单次 append ≈272 ns/op、146 B/2 allocs（原实现每次重建全队列 map）。
- 新增测试覆盖的验收点：R1 决策次数=1/RR 序列/规则覆盖首次生效/IsL3 无状态；R2 selected 与 metadata 并发、原子记录并发创建；R3 Close 有界/队列满计数+限频告警/最后统计保存/关闭后提交不阻塞；R4 索引/预算/超大值；R5 纯 ASN/延迟补索引/Leave；R6 hosts Pure 共享 UUID/OriginalHost/目标域名及统计落盘；R7 刷写可见/删除立即生效/失败重排/并发刷写；R8 队列语义/info 日志 0 分配/采集异步丢弃；R9 非阻塞加载/失败恢复/原子替换失败保留旧文件/采集关闭；R10 构造不泄漏/Start+Close 幂等；R11 meminfo 解析/回退/Windows 实测有效值/失败保持参数；R12 全局/组/规则严格校验与 API 一致；R13 冷却/并发去重/URL 与判定不变；R14 活跃目标去重；R15 PATCH 校验/生效/GET 返回；R16 interval 表驱动与 WebSocket 400/合法握手首帧/非 WS 回归。

### 已知偏差/说明

- macOS/FreeBSD 内存探测按已确认决策采用安全回退 0.5 + 限频告警（未实现 sysctl 精确读取）。
- R13 探测结果采用架构 D4 的异步最终一致语义（判定标准与 URL 未改）。
- `StatsMetadata` 定义在 `constant` 包（基础设施结构，供 metadata 快照与 worker 共享），未使用架构示例中的 `outboundgroup` 内部位置。
- 存储索引预算默认 64MB、单值 1MB，可通过内部 `groupIndex.setBudget` 调整；未新增配置项/API。
- 重载前最后一次统计在正常快路径下保存；若显式注入的慢任务超过 `statsCloseWait`（默认 2s）则按约定计数丢弃并告警。

---

## 缺陷修复记录（Developer，2026-12-31，独立验收复测修复）

> 依据 `.agent-work/test-report.md` 缺陷 D1–D4 逐项修复；P01–P23 状态保持“已完成”。

### D1（Critical）规则级 Smart 覆盖在真实配置路径不生效

- 修改文件：`rules/wrapper/wrapper.go`、`tunnel/tunnel_smart_test.go`。
- 修复内容：`RuleWrapper` 实现并转发 `C.SmartDistributionRule` 的 `Get/SetSmartDistribution`、`Get/SetSmartCandidateCount` 方法，底层规则实现该接口时透传读写；`tunnel.match` 对包装后的顶层规则类型断言生效。
- 新增回归测试：`TestMatchReadsSmartRuleOverrideThroughRuleWrapper`，覆盖 `R.ParseRule → RW.NewRuleWrapper → tunnel.match` 的真实包装路径，断言 metadata 中 `smartDistribution`/`smartCandidateCount` 写入及 setter 转发。

### D2（Major）`TestQualityProbeCooldownAndDeduplication` 间歇失败

- 修改文件：`adapter/outboundgroup/smart_behavior_test.go`。
- 修复内容：在注入的 `statusTestFunc` 入口发送开始信号，测试等待探测 goroutine 实际进入后再断言计数；冷却后的第二次探测同样以信号等待替代固定 sleep。
- 验证：`go test ./adapter/outboundgroup -run TestQualityProbeCooldownAndDeduplication -count=50` 通过（50/50）。

### D3（Major）`PATCH /configs` Smart 全局默认值不影响后续重载的 Smart 组

- 修改文件：`component/smart/validate.go`、`hub/executor/executor.go`、`config/config.go`、`docs/ui-smart-distribution-compatibility.md`、`config/smart_config_test.go`、`hub/route/configs_smart_test.go`。
- 修复内容：
  - `component/smart` 提供线程安全的全局默认值存储 `GetGlobalDefaults`/`SetGlobalDefaults`；`executor.Get/SetSmartDistributionDefaults` 改为委托，`PATCH /configs` 仍通过 executor 更新同一份默认值。
  - `RawConfig` 增加内部显式标记；`UnmarshalRawConfig` 识别 `smart-distribution`/`smart-candidate-count` 缺失并记录，`parseGeneral` 对缺失字段使用运行时全局默认值（初始仍为 `sticky`/`3`），显式字段仍严格校验；`ParseRawConfig` 将生效值固化到 `RawConfig` 供 `parseProxies` 组继承。
  - 行为：PATCH 更新后的全局默认值对之后配置重载中未显式设置全局 Smart 字段的 Smart 组生效；配置文件显式字段优先并在重载时更新全局默认；运行中已创建的 Smart 组保持其已校验值直到重载。文档已补充说明。
- 新增回归测试：`TestSmartGlobalDefaultsRuntimeInheritance`（配置缺失字段继承运行时默认、显式字段覆盖）、`TestPatchConfigsSmartDefaultsApplyToReloadedConfig`（PATCH 后 `config.Parse` 组继承新默认值）。

### D4（Minor）文档与注释乱码

- 修改文件：`docs/ui-smart-distribution-compatibility.md`（第 45、162 行 `` `1`?`10` `` → `` `1`–`10` ``）、`adapter/outboundgroup/smart.go:1934`（`// ???????` → 正常英文注释）。

### 实际执行的验证

- `go build ./...`：通过。
- `go test ./config/... ./hub/route/... ./component/smart/... ./adapter/outboundgroup/... ./rules/... ./constant/... ./tunnel/... -count=1`：全部通过。
- `go test ./... -count=1`：全仓库通过（exit 0）。
- `go test -race ./component/smart/... ./adapter/outboundgroup/... ./constant/... ./tunnel/statistic/... ./rules/... ./config/... ./tunnel/... ./hub/route/... -count=1`：全部通过，无 DATA RACE。
- `go test ./adapter/outboundgroup -run TestQualityProbeCooldownAndDeduplication -count=50`：通过（50/50，无间歇失败）。
- 跨平台构建（`CGO_ENABLED=0`）：linux/amd64、darwin/arm64、freebsd/amd64、android/arm64 均通过。
- 真实进程运行时验证（临时配置/临时二进制，已清理）：
  - D1：组 `weighted-round-robin`/2，规则 `smart-distribution=sticky,smart-candidate-count=1`；`ovr.test` 连续 4 次连接均使用同一节点 `node-b`，`/connections` 元数据包含 `smartDistribution=sticky`、`smartCandidateCount=1`；对照 `rr.test` 4 次连接仍按 `node-b/node-a/node-b/node-a` 轮转。
  - D3：无全局字段配置启动 `configs=sticky/3, group=sticky/3` → PATCH `weighted-random/5` 后 `configs=weighted-random/5, group=sticky/3` → 重载同配置后 `configs=weighted-random/5, group=weighted-random/5` → 重载显式 `sticky/2` 配置后 `configs/group=sticky/2` → 再重载无字段配置后保持 `sticky/2`。
