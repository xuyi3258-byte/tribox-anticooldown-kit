# 部署清单

README 讲原理与边界，本文是照着做的顺序清单。每一步没过，不要进下一步。

## 0. 前提自查

- [ ] 平台有查状态 / resume / suspend 的 API，且**查状态无副作用**
      （验证方法见 README「查状态 API 必须无副作用」）。
- [ ] keeper 宿主已拍板（放置选项与取舍见 README「keeper 放哪里？」），
      密钥只存那一处；keeper 停机多久算降级、谁告警、密钥怎么轮换
      （见 SECURITY.md）都已定。
- [ ] 参数过可行性公式：`scheduler.rotation_feasibility(...)` 返回
      `feasible=True`（休息窗口、冷却覆盖、PAD 吸收调度抖动）。
      keeper 在 GitHub Actions 上跑的，PAD 按最大定时延迟放大，
      并监控「公开仓库 60 天无 commit 定时 workflow 被停用」。

## 1. 入口层收敛

- [ ] 对外只有一个固定入口，按 keeper 推送的「当前值班机 + fence」
      转发；旧 fence 的推送丢弃。
- [ ] 入口/反代/LB 的 active health check 只指向当前值班机或关闭
      （改被动判定），**绝不扫全部后端**。
- [ ] 休息机直链不公开、不进任何监控/探活/uptime 列表。
- [ ] 若靠 DNS 切换：TTL 压到最小，旧值班机延迟 suspend
      （≥ 2×TTL + 预热窗）；能用固定入口转发就不用 DNS 切换。

## 2. 适配器只读验证

- [ ] 按平台最新文档逐项核对端点/鉴权/状态字段，改适配器不一致处。
- [ ] 只读 key 跑 `get_state` 逐台与控制台对照；故意填错 key、
      查不存在的机器，确认抛错/`unknown` 而不是猜状态。
- [ ] 多账号结构：一账号一 key + machine→account 映射，
      跨账号拒绝与单账号故障隔离测试通过。

## 3. 影子运行 1~2 周

- [ ] `keeper.plan()` 只记录不执行，与真实状态每日对照，
      按 README「影子运行量化验收」表逐项达标
      （一致率、时钟漂移、非预期休息机运行 0 次、Fail-Closed 行为）。
- [ ] 状态文件持久化已配（keeper / fencing / epoch 的 `state_path`），
      重启后 fence 单调递增、旧令被拒，实测过一次。

## 4. 小步打开执行

- [ ] 先在一台非值班机、有人盯着的窗口手动验证 resume/suspend
      真实效果与状态回读延迟。
- [ ] 打开 `execute()`，保留随时切回影子模式的开关；
      备份上一版配置与状态文件（回滚不要删状态文件，删了令牌重置）。

## 5. 哨兵（可选，最后兜底）

- [ ] 默认 `SENTINEL_MODE=probe_only`（无平台凭据，只记录
      `needsWake`）；确需 `wake` 先读 README 脑裂窗口一节，
      失联阈值 > 一次正常交班时长、最多唤醒一台、避开刚下班机。
- [ ] 模板见 `examples/deploy/wrangler.toml.example`；
      `SENTINEL_TOKEN` 用 secret 绑定，不写进 toml。

## 6. keeper 常驻与防重入

- [ ] 入口胶水从 `examples/keeper_main.py` 改起（默认影子、
      `--execute` 才执行）；轮班时钟、哨兵心跳 POST、入口目标
      推送由部署者接。配置只改 `config.json` 一处
      （`scheduler.load_config` 校验），哨兵 MACHINES 与适配器
      映射从配置派生，不要三处手同步。

- [ ] systemd 模板 `examples/deploy/keeper.service` /
      `keeper.timer`，或 cron + flock 示例
      `examples/deploy/keeper.cron.example`——单次 API 慢时
      两个 keeper 进程绝不能重叠运行。
- [ ] 监控 keeper 自己的 heartbeat：停更告警，不要等全机睡死
      才发现 keeper 早挂了。

## 7. 故障恢复

- [ ] API 长故障恢复后走冷恢复：冻结一轮只读对账 → 以平台状态
      重建相位、fence 递增 → 只确保一台健康值班 + 入口指向它 →
      稳定一个预热窗后恢复轮班。对账不通过继续 Fail-Closed 告警。
