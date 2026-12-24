# Changelog

本项目直接接管线上机器的启停，请不要盲目跟 `main` 最新提交：用 tag 版本，
升级前看本文件里标注的破坏性变更（调度算法 / 配置字段变化会明确写出）。

## Unreleased

- 巡检修复经验回补（框架层小件 + 文档第 12–17 条，脱敏）：
  `src/scheduler.py` 新增纯决策/校验函数——
  `inventory_completeness`（清单缺一台判 degraded；
  receiver 自机+对方齐全合法、只有自机缺对方才告警）、
  `pending_reconcile_decision`（补推前比对对方 pushRecords
  `generatedAt` epoch，对方 ≥ 欠账清账不重发、解析失败
  不清账、交班窗/对方 effective duty 外不探对方）、
  `alert_dedup_decision`（多签名独立 `last_notified`，
  只在明确健康时清零，未检查/休眠/不可达保留不重复
  通知，告警带详情；**持久化与通知通道未实现**，调用方
  自备）、`unreachable_alert_decision`（刚唤醒 3 分钟
  宽限只记日志，超宽限或连续两轮告警带持续时长，不改
  接管逻辑）、`ObservationCounters`（窗内计数只观测；
  runtime 只发出 `status_fetch_failed` 并在 tick 结果带
  `observations`，`pad_probe_failed`/`eff_unconfirmed`
  为预留名、本仓未发出）、`parse_status_enum`
  （`collision-stale` 不压缩成实时 `collision`、附 stale
  标记，未知枚举抛错整包拒收）。哨兵心跳
  `platformStatus` 接受已知状态 `-stale` 变体并存
  `platformStatusStale`，stale down 不按实时 down 驱动
  唤醒，未知枚举整包 400；runtime 心跳改发值班机状态
  枚举字符串（此前发 dict 与哨兵契约不一致、会被整包
  拒绝）。`load_config` 新增可选 `expected_machine_ids`
  完整性契约（声明后与 `machines[]` 不一致即拒绝加载；
  `--init` 默认写入，旧配置不写不受影响——**行为变更**
  仅限声明了该字段的配置）。验证状态如实标注于
  `docs/production-lessons.md`：来源系统本地测试+模拟
  已过、单机部署后 config degraded 转 false、告警去重
  notify true→false 实测；跨交班/唤醒周期验收尚未
  完成，待周期验证项逐条标注。本仓补跑：Python
  161 项 OK（skipped=1，新增
  `tests/test_production_repair_lessons.py` 19 项）、
  sentinel 15/15、`sim/sim_n.py` 与 `sim/extreme.py`
  均 exit 0 且结果文件无变化。

- 生产通用改进脱敏同步：新增 `docs/production-lessons.md`
  （框架版摘录，来自真实三机生产审计第 5–9 轮的通用
  教训，已脱敏、架构不同处只给原则不给代码）：fence
  上限覆盖签发方真实量级+夹具真实量级、manual 维护
  保护来源/TTL/逐角色过期/空数组不覆盖、invalid/
  jump/epoch 受控接纳 pending 确认、capture 备份
  标记原子+sha 清单、受控同步删除 symlink 父段
  realpath+源缺失不删、回滚 re-gate/wait 不累计
  bypass/manual 永不 bypass/双 pending 只处理
  最旧、verify 分 TRANSIENT 重试不计次 vs
  CONFIRMED 才回滚+exec 信封拆包+空格文件名分隔、
  manifest epoch 数值比较/坏行隔离/重复行取 max、
  密钥轮换锁+哈希复查、告警去重键按事故不按时间
  取整、统一入口原则（单公开地址/休息直链不公开/
  入口不摸休息机单飞负缓存/ready 门控/静态 stale
  限静态/客户端切备用防循环）。代码小改两处：
  ① `rotation_feasibility` 新增 handover 须小于
  shift 一条（此前 `handover_minutes >=
  shift_minutes` 仍报 feasible，现记入 problems；
  **行为变更**：交班时长不小于一个班长的参数组合
  现在判不可行）。② 哨兵 `sentinel/worker.js` seq
  补绝对上限与跳变上限、与开箱版同口径
  （`MAX_SEQ=1_000_000_000`、`MAX_SEQ_JUMP=100_000`：
  心跳 seq 超上限 400、相对当前 seq 跳变超上限
  409 `seq jump too large`，存量状态 seq 超上限
  按无效状态处理；**行为变更**：此前能被接受的
  远期 seq 跳变心跳现在被拒，防一次坏心跳把 seq
  抬到合法 keeper 永远 stale）。README 目录加
  生产教训链接。补跑测试确认：Python 142 项 OK
  （skipped=1）、sentinel 14/14、模拟 exit 0。

- 同步开箱版（ready）同源审查修复（框架版 API 保持精简）：
  `FencingArbiter.observe` 拒绝跳变令牌（默认 >1024，防伪造
  远期令牌锁死全队）并记录 `last_observe_rejection`，新增显式
  `resync()`（运维确认、只进不退、可 CAS）与接近 `max_fence`
  的 `headroom()`/`exhaustion_warning()`+`issue` 告警；
  `PendingQueue` 损坏隔离不再静默（告警+计数+`last_corrupt_error`）、
  `.corrupt` 取证文件上限 5、队列条数上限
  `PENDING_QUEUE_MAX_ITEMS=10000`（满时拒绝入队、绝不截断，
  超限文件按损坏隔离）；keeper `executed_ticks` 容量
  1000→16384（修 7 天保留在 60 秒 tick 下的容量倒挂）+字节上限；
  keeper 状态加载严格校验（超限计数/未来时间戳/超长
  retired_boots 一律拒收为损坏，绝不静默钳制/截断）；
  `may_touch`/`coordinator_deploy_window`/`Keeper.plan` 新增
  状态年龄 TTL（`state_age_seconds`，默认上限 300 秒）；
  `RefreshEpoch`/arbiter 空目录构造即落盘、状态文件消失/回退
  报错不重置，原子写 fsync 全部新建祖先目录；状态路径
  symlink 别名统一解析（悬空 symlink 拒绝）、锁文件
  `O_NOFOLLOW`+权限收紧 0600；`__all__` 补
  `coordinator_deploy_window` 与队列上限常量。回归测试
  `tests/test_gemini_round_kit.py`。注：`observe` 跳变拒绝与
  状态文件消失报错是行为收紧，长期离线的 arbiter 需走
  `resync()`，状态目录须持久化。

- 修复 `keeper_main.py` generic 平台 `--check` 必报错：
  `platform` 段先剥离 `type`/`api_base_env`、由 env 补
  `base_url`、`paths.state` 兼容映射为 `get_state` 后再
  传 `GenericHttpAdapter.from_config`；`--init` 模板
  路径键同步改 `get_state`。

- 开箱即用版：入口 `examples/keeper_main.py` 提供 `--init`
  （生成 `config.json` + `.env` 模板）、`--check` 只读验证、
  默认影子运行（主循环/`--once`）、确认后 `--execute`；
  通用平台改 `config.json` 的 `platform` 段即可，不必改调度
  代码。常驻提供 Docker/systemd/cron 三种模板，哨兵提供
  一键部署脚本且默认 `probe_only`。README/README.en 首屏
  改为 5 分钟快速开始（跑到影子模式），`docs/deployment.md`
  改为新流程清单；明示仍须用户提供平台 API 密钥、keeper
  常驻位置与入口流量切换方式，不夸大为零配置，安全铁律
  （休息机禁探活、Fail-Closed）与影子运行 1~2 周建议不变。

- 代码级审查（6 高危+7 中危+低危）+ 自发深度审计一次性修复：
  `Keeper.plan` 同 tick 双唤醒防护（cover/prewarm 与冷启动互斥、
  duty==next 配置保护）、keeper 跨进程 flock 内重载磁盘状态、
  心跳 fence 必须等于 arbiter 当前令牌（未来令牌毒化防护）、
  哨兵 8 秒探活后唤醒前复核版本/心跳新鲜度、Cache API 内部
  快照改可缓存头、模拟孤机冷却后自恢复（N=2 极端不可用
  3032→780 分钟、爬虫残余 2622→859，结果表已更新）；
  RefreshEpoch.should_run 跨进程重载、arbiter/epoch/keeper/队列
  先写盘后提交内存（防状态撕裂）、execute 崩溃恢复 Fail-Closed
  （预期前置状态才重放、空 tick_id 拒绝、未决 intent 不覆盖、
  循环内 fence 复核、恢复重放存储的 intent）、适配器冷却不
  降级为 suspended + cooldown_until 严格校验（NaN/无时区/类型/
  外层 id）、哨兵状态字段校验/stale 恢复清失败计数/冷启动期
  不累加失败/wake 冷却返回值如实、PendingQueue 初始化加锁+
  隔离失败 Fail-Closed、心跳跨 boot 墙钟顺序+seq 类型；
  低危：load_config 严格校验、预热窗抖动公式、fd 泄漏、ticks
  裁剪、适配器空串不回退 env/URL 细节/Retry-After/env 拼写、
  哨兵限流同分钟淘汰。新增模糊/性质测试（plan 不变量 4000 例
  随机状态：永不双唤醒、永不 suspend 值班机）。**破坏性**：
  心跳 fence 必须等于 arbiter 当前令牌；未决 intent 期间新
  tick 写操作被拒（须重试原 tick）；`rotation_feasibility`
  新增预热窗抖动检查（旧参数可能新报不可行）。

- Gemini + ChatGPT 合并审查一次性修复：keeper 交班后 suspend 前确认
  新值班 running、冷启动 Fail-Closed（未知/他人 running 不冷启动）、
  duty down 可 start、probe 结果上报、执行意图账本+崩溃恢复复核、
  tick 账本按龄修剪、心跳跨 boot 重放退役+5 秒时钟容忍、fence 与
  arbiter 对齐、keeper/epoch 跨进程 flock；scheduler 严格数值校验、
  PendingQueue 缺失清幽灵/OSError 不隔离健康队列/`__len__` 重载、
  `phase_offsets` 改为与轮班表一致的 index×班长；适配器 HTTPException
  捕获、Retry-After 不跨 attempt、cooldown_until 毫秒/ISO、占位符
  子域名、machine id 逐个校验、env 前缀收窄、get_all_states 并行；
  哨兵 seq 安全整数、dutyResumedAt 秒制、lastWakeAt 保留、
  heartbeat_stale 恢复清除、限流前置、probe_only 不再报 wake_one、
  baseUrl 尾斜杠/凭据 trim/cache-control/响应体 cancel；模拟
  suspend 漏触发、全局最低上限、冷却精确 60 分钟、pick_next 避近
  上限（结果表已更新）；单一配置源 `load_config`（`run_cap_tiers`
  更名、`cooldown_tier_minutes`）、生产入口 `examples/keeper_main.py`。
  **破坏性**：`phase_offsets` 语义变更；哨兵 `dutyResumedAt` 按秒
  解读（毫秒兼容）；config `cooldown_tiers` 更名为 `run_cap_tiers`
  （旧名仍兼容）。KV→Durable Object 与 fencing 非完整分布式锁的
  边界已在 README 写明。

- Gemini 代码级审查修复：哨兵 `lastHeartbeatAt` 与 cron `updatedAt` 拆分
  （陈旧判定不再被 cron 自刷新掩盖）、heartbeat `seq` 强制非负整数且
  同 fence 全局单调（防跨 dutyId 重放回滚）、唤醒冷却成功失败都约束、
  健康探活要求 JSON `ok:true` 且不跟随重定向、wake base/id/幂等头校验、
  KV 回写前重读防 lost-update、限流按过期淘汰、token 定长哈希比对；
  适配器移除歧义状态别名（idle/stopped/offline 改为 unknown）、占位符
  精确匹配、base URL 结构校验、timeout 有限性、Retry-After HTTP-date、
  响应字节上限、单逻辑调用 deadline 预算。README 新增哨兵定位与
  跨文件契约表。**破坏性**：哨兵心跳 `seq` 现在必填非负整数；
  `/health` 必须返回 JSON `{"ok": true}` 才算健康。

## v0.1.0

首个带 tag 的版本。此前的主要演进（按时间顺序，细节见 git 历史）：

- 调度核心：相位错开轮班（班长 / N）、eff duty 与 PAD 提前交班、
  `may_touch` Fail-Closed 探活门控、fencing token 单调仲裁、
  pending 部署队列（只 supersede 同 target、永不截断、原子写）。
- Fail-Closed keeper 骨架 + heartbeat 防假活（boot_id / seq / 单调钟 /
  墙钟年龄四重校验）；keeper / fencing / epoch 状态可持久化跨重启。
- 外部哨兵（Cloudflare Workers 风格）：只探值班机、冷启动容忍、
  最多唤醒一台；`SENTINEL_MODE=probe_only`（默认，无密钥）/ `wake`
  显式二选一，心跳过期不探不唤醒。
- 多账号适配器示例：每账号独立 key + machine→account 映射、跨账号
  拒绝、单账号故障隔离、配置不全 Fail-Closed；429/5xx 有界重试、
  409 不盲重试。
- 极端模拟 N=2/3/4/5（固定种子可复现，见 `sim/RESULTS.md`）与
  全新部署冷启动修复（无人唤醒、错过预热窗、交班后 suspend 旧值班）。
- 文档补强：入口层防误探活硬约束、查状态 API 无副作用验证、
  fencing 存储与 KV 一致性边界、哨兵/keeper 脑裂窗口、
  参数可行性公式（含代码校验 `rotation_feasibility`）、
  API 长故障冷恢复对账、影子运行量化验收、Mermaid 架构/甘特图、
  英文版 README。
- 工程化：CI（Python 3.10/3.12 + Node 哨兵测试 + 模拟结果回归）、
  `pyproject.toml`（零第三方依赖）、`SECURITY.md`、部署模板
  （systemd / cron flock / wrangler.toml 示例）。
