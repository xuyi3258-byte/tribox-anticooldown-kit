# Changelog

本项目直接接管线上机器的启停，请不要盲目跟 `main` 最新提交：用 tag 版本，
升级前看本文件里标注的破坏性变更（调度算法 / 配置字段变化会明确写出）。

## Unreleased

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
