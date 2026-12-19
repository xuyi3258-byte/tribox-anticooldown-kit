# 部署清单

README 讲原理与边界，本文是照着做的顺序清单：克隆 → `--init` → 填配置 →
`--check` 只读验证 → 默认影子运行 → 确认后 `--execute`。每一步没过，
不要进下一步。开箱即用不等于零配置：平台 API 密钥、keeper 常驻位置、
入口流量切换方式这三件事仍须由你提供。

## 0. 前提自查（先拍板三件事）

- [ ] **平台 API 密钥**已备好（多账号则每账号一把），机器 ID 与
      账号对应关系清楚；平台有查状态 / resume / suspend 的 API，
      且**查状态无副作用**（验证方法见 README「查状态 API 必须
      无副作用」）。
- [ ] **keeper 常驻位置**已拍板（放置选项与取舍见 README
      「keeper 放哪里？」），密钥只存那一处；keeper 停机多久算
      降级、谁告警、密钥怎么轮换（见 SECURITY.md）都已定。
- [ ] **入口流量切换方式**已定：固定入口按 keeper 推送的
      「当前值班机 + fence」转发，或受控 DNS 切换（见第 3 步）。
- [ ] 参数过可行性公式：`scheduler.rotation_feasibility(...)` 返回
      `feasible=True`（休息窗口、冷却覆盖、PAD 吸收调度抖动）。
      keeper 在 GitHub Actions 上跑的，PAD 按最大定时延迟放大，
      并监控「公开仓库 60 天无 commit 定时 workflow 被停用」。

## 1. 初始化与填配置

```bash
git clone https://github.com/xuyi3258-byte/tribox-anticooldown-kit.git
cd tribox-anticooldown-kit
python3 examples/keeper_main.py --init   # 生成 config.json + .env 模板
```

- [ ] `config.json`：填机器 ID/账号映射/角色与时序参数；通用平台
      改 `platform` 段（接口地址/路径/鉴权/状态映射），不改调度
      代码。占位符（`machine-a`、`example.com`）全部换掉。
- [ ] `.env`：只在这里填平台 API 密钥（多账号每账号一把，见
      README「多账号」一节）；密钥不进 `config.json`、不进仓库，
      `.env` 权限收紧且确认已被 `.gitignore` 排除。
- [ ] 配置只改 `config.json` 一处（`scheduler.load_config` 校验），
      哨兵 MACHINES 与适配器映射从配置派生，不要三处手同步。

## 2. 只读验证（--check）

```bash
python3 examples/keeper_main.py --check
```

- [ ] `--check` 只查配置与各机状态，不 resume、不 suspend；
      逐台与平台控制台显示对照一致。
- [ ] 按平台最新文档逐项核对 `platform` 段端点/鉴权/状态字段；
      故意填错一把 key、查不存在的机器，确认抛错/`unknown`
      而不是猜状态（Fail-Closed）。
- [ ] 多账号结构：跨账号拒绝与单账号故障隔离成立
      （一账号挂了只标它名下机器 `unknown`，其余照常）。

## 3. 入口层收敛

- [ ] 对外只有一个固定入口，按 keeper 推送的「当前值班机 + fence」
      转发；旧 fence 的推送丢弃。
- [ ] 入口/反代/LB 的 active health check 只指向当前值班机或关闭
      （改被动判定），**绝不扫全部后端**——休息机禁探活。
- [ ] 休息机直链不公开、不进任何监控/探活/uptime 列表。
- [ ] 若靠 DNS 切换：TTL 压到最小，旧值班机延迟 suspend
      （≥ 2×TTL + 预热窗）；能用固定入口转发就不用 DNS 切换。

## 4. 影子运行 1~2 周（默认模式）

```bash
python3 examples/keeper_main.py          # 主循环，默认影子：只记录不执行
python3 examples/keeper_main.py --once   # 或单轮看决策
```

- [ ] 影子决策与真实状态每日对照，按 README「影子运行量化验收」
      表逐项达标（一致率、时钟漂移、非预期休息机运行 0 次、
      Fail-Closed 行为）；分歧未归零不要进下一步。
- [ ] 状态文件持久化已配（keeper / fencing / epoch 的
      `state_path`），重启后 fence 单调递增、旧令被拒，实测过一次。
- [ ] 常驻方式已选定并以影子模式在跑（见第 5 步），
      监控 keeper 自己的 heartbeat：停更告警，不要等全机睡死
      才发现 keeper 早挂了。

## 5. 常驻运行三选一（Docker / systemd / cron）

模板都在 `examples/deploy/`，先影子常驻、验收后在同一方式里
加 `--execute`；单实例防重入不可省，单次 API 慢时两个 keeper
进程绝不能重叠运行。

- [ ] **Docker**：适合已有容器环境；`.env` 以 secret/env 注入，
      状态文件目录挂持久卷，容器重启策略与单实例约束确认过。
- [ ] **systemd**：`keeper.service` + `keeper.timer`，改好路径/
      用户后启用 timer；确认服务以影子模式启动、日志可查。
- [ ] **cron**：`keeper.cron.example`，带 `flock -n` 防重入；
      定时精度差的平台按第 0 步放大 PAD/预热窗。

## 6. 小步打开执行（--execute）

- [ ] 先在一台非值班机、有人盯着的窗口手动验证 resume/suspend
      真实效果与状态回读延迟。
- [ ] 常驻命令加上 `--execute`，保留随时去掉它切回影子模式的
      开关；备份上一版配置与状态文件（回滚不要删状态文件，
      删了令牌重置）。

## 7. 哨兵（可选，最后兜底）

- [ ] 用 `examples/deploy/` 下的一键部署脚本部署，默认
      `SENTINEL_MODE=probe_only`（无平台凭据，只探值班机、只记录
      `needsWake`）；不装哨兵也能跑 keeper。
- [ ] 确需 `wake` 先读 README 脑裂窗口一节：失联阈值 > 一次正常
      交班时长、最多唤醒一台、避开刚下班机；凭据只放 Worker
      secret，多账号按账号各绑一把、绝不串用。
- [ ] `SENTINEL_TOKEN` 用 secret 绑定，不写进 toml/仓库；
      另配 keeper 存活告警盯 `/status` 的 `needsWake` 与心跳年龄
      （哨兵在心跳停时不探不唤醒，替代不了 keeper）。

## 8. 故障恢复

- [ ] API 长故障恢复后走冷恢复：冻结一轮只读对账 → 以平台状态
      重建相位、fence 递增 → 只确保一台健康值班 + 入口指向它 →
      稳定一个预热窗后恢复轮班。对账不通过继续 Fail-Closed 告警。
