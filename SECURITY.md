# Security

这个工具包持有能启停你机器的平台凭据，安全模型先说清：**keeper 所在
位置被攻破 = 机器被接管**。以下规矩不是建议，是部署前提。

## 密钥最小权限

- 平台 token 只给必需权限：指定机器的 read / resume / suspend。
  不要给删除机器、账号级管理、账单权限；平台支持按机器/按账号拆
  token 就拆开（一账号一 key，见 README 多账号适配器）。
- 只读验证阶段用只读 key；写权限等影子运行通过后再给。
- 哨兵默认 `probe_only` 不持有平台凭据；确需 `wake` 模式时，
  凭据只放 Worker secret 并收窄权限，接受「Worker 被攻破 =
  全部机器被接管」的风险——三账号结构下更推荐保持 `probe_only`。
- 密钥只存 env / secret 绑定 / keeper 宿主的受限文件（600 权限），
  永不进配置文件、代码、仓库、聊天记录。`.gitignore` 只是防线之一，
  提交前自己 grep 一遍真实机器 ID / 域名 / token 特征串。

## 日志脱敏

- 日志不打印完整 token、真实机器 ID、机器直连 URL；需要关联时
  用占位标签（machine-a）或不可逆短哈希。
- token 不走 URL query（URL 会进访问日志与浏览器历史），只走请求头。
- 公开仓库跑调度时（GitHub Actions），日志与配置格外小心：
  Secrets 不回显、workflow 只在默认分支运行、注意公开仓库定时
  workflow 连续 60 天无 commit 会被自动停用。

## 密钥轮换与泄露处置

1. 轮换：先在平台新建一把同权限 token → 更新 keeper 宿主的
   env/secret → 只读冒烟验证（`get_state` 逐台对照）→ 撤销旧 token。
   不要先撤旧的再配新的，中间窗口 keeper 会 Fail-Closed 停摆。
2. 疑似泄露：立即撤销该 token、把 keeper 切回影子模式、检查平台
   审计日志里有没有非 keeper 发起的 resume/suspend；休息机直链
   若一并泄露，按「直链被爬虫持续打」的残余场景处理（换链接/
   收敛入口），调度本身救不了。
3. 仓库被攻破（Secrets 泄露）按全部机器被接管处理：逐账号撤销
   并重发 token，fence 递增一档使旧指令失效，走冷恢复对账
   （见 README）后再恢复调度。

## 报告问题

发现安全问题请私下联系仓库维护者，不要先公开 issue 贴细节；
报告里不要附真实机器 ID、域名或任何凭据。
