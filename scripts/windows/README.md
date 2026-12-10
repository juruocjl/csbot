# Windows 本地启动与守护脚本

本目录提供 CSBot 本地栈（PostgreSQL 15 / Steam Monitor / 后端 bot.py / Matrix 推送代理）的零闪窗启动、幂等守护与健康检查。所有脚本只面向本机回环与 Tailnet 地址，**不包含任何密钥、密码或 Token**。

| 文件 | 作用 |
| --- | --- |
| `launch-hidden.vbs` | 以隐藏窗口（`WshShell.Run cmd, 0, False`）启动命令，自动为每个参数加引号 |
| `pg15-ctl.ps1` | `init` / `start` / `stop` / `status` 管理本地 PG15 |
| `steam-monitor-ctl.ps1` | `start` / `stop` / `status` 管理 `steam_monitor_js` 的 node 进程 |
| `csbot-ctl.ps1` | `start` / `stop` / `status` 管理 `bot.py`，并在启动前清理残留 AI 锁 |
| `matrix-push-proxy-ctl.ps1` | `start` / `stop` / `status` / `restart` 管理 `matrix_push_proxy.py`（Tailnet → 本机 Clash） |
| `register-tasks.ps1` | 注册/卸载用户级计划任务，登录自启 + 每 5 分钟守护 |
| `local_health.py` | 探活并输出单个 JSON（Python 3.12，纯标准库，可选 psutil） |

## 快速开始

```powershell
# 0. 执行策略（当前用户即可，无需管理员）
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned

# 1. 初始化 PG15（密码只从 pwfile 读取；pwfile 请自行创建并妥善保管）
powershell -NoProfile -ExecutionPolicy Bypass -File .\pg15-ctl.ps1 init `
  -PgBinDir "C:\Program Files\PostgreSQL\15\bin" -DataDir "D:\csbot\pgdata" -PwFile "D:\secure\pg.pw"

# 2. 手动启动 / 查看状态
powershell -NoProfile -ExecutionPolicy Bypass -File .\pg15-ctl.ps1 start -PgBinDir "C:\Program Files\PostgreSQL\15\bin" -DataDir "D:\csbot\pgdata"
powershell -NoProfile -ExecutionPolicy Bypass -File .\steam-monitor-ctl.ps1 start
powershell -NoProfile -ExecutionPolicy Bypass -File .\csbot-ctl.ps1 start
powershell -NoProfile -ExecutionPolicy Bypass -File .\matrix-push-proxy-ctl.ps1 start

# 3. 注册登录自启 + 5 分钟守护（-Uninstall 可回滚）
powershell -NoProfile -ExecutionPolicy Bypass -File .\register-tasks.ps1 `
  -PgBinDir "C:\Program Files\PostgreSQL\15\bin" -PgDataDir "D:\csbot\pgdata"

# 4. 健康检查（全部 ok 退出码 0，否则 1）
..\..\.venv\Scripts\python.exe .\local_health.py --indent 2
```

## Matrix 推送代理（`matrix_push_proxy.py`）

原 `gcp` 上的 `csbot-matrix-push-proxy.service` 迁移到本机后，由 `matrix-push-proxy-ctl.ps1` 托管：

```powershell
# 默认：监听 Tailnet 100.114.230.23:18080，上游走本机 Clash
.\matrix-push-proxy-ctl.ps1 start
.\matrix-push-proxy-ctl.ps1 status
.\matrix-push-proxy-ctl.ps1 restart

# 自定义端口 / 上游（留空 = 旧的直连行为）
.\matrix-push-proxy-ctl.ps1 start -Port 18080 -UpstreamProxy http://127.0.0.1:7897
.\matrix-push-proxy-ctl.ps1 start -UpstreamProxy ""
```

```ini
; 等价于 -UpstreamProxy，供手工/临时启动使用
CS_MATRIX_PUSH_UPSTREAM_PROXY=http://127.0.0.1:7897
```

- **白名单前置**：客户端 CIDR → 域名白名单 → 仅 443，任何一步不过都直接拒绝；直连模式随后还会校验解析出的地址（回环/内网/CGNAT/ULA 全部拒绝）。上游模式的最后一跳由 Clash 解析，若仍做本地地址校验会被 Clash fake-IP（`198.18.0.0/15`）误杀，因此该模式只保留域名/端口/CIDR 前置闸门。
- **零闪窗**：`Start-Process -WindowStyle Hidden`，计划任务再套一层 `launch-hidden.vbs`；PID 在 `<repo>\.csbot-matrix-push-proxy.pid`，日志在 `<repo>\logs\matrix-push-proxy.{out,err}.log`。
- **安全性**：`-BindHost` 拒绝 `0.0.0.0`/`::` 通配；只处理白名单域名，非白名单返回 403；上游拒绝/不可达返回 502，上游响应超时返回 504；日志只有时间戳、客户端 IP、`host:port`、状态码与字节数。
- **任务**：`register-tasks.ps1` 默认多注册一个 `CSBot-MatrixPushProxy`（`-SkipPushProxy` 可跳过，`-PushProxyBindHost` / `-PushProxyPort` / `-PushProxyUpstreamProxy` 可覆盖）；`-Uninstall` 会连同它一起卸载。

## 环境变量注入（`.env` / `.env.prod`）

NoneBot 用 pydantic 读 `.env.<Environment>`，**不会**把这些值放进 `os.environ`；而 `ai_runtime` 里有一部分配置（如 `CS_AI_SANDBOX_PROXY_URL`）是从 `os.environ` 读取的。因此 `csbot-ctl.ps1` 提供 `-EnvFile`：

```powershell
# 显式指定（可多个，后面的文件覆盖前面的）
.\csbot-ctl.ps1 start -EnvFile .env, .env.prod

# 不指定时自动发现 <WorkDir>\.env 与 <WorkDir>\.env.<Environment>（存在才用）
.\csbot-ctl.ps1 start -Environment prod
```

解析规则：忽略空行与 `#` 注释，支持 `export KEY=VALUE`，去掉值两端成对的单/双引号，键名必须匹配 `^[A-Za-z_][A-Za-z0-9_]*$`，非法行跳过。值只写入当前进程环境供子进程继承，`Start-Process` 之后**立即恢复**调用者原有环境（原本不存在的变量会被真正删除）；任何时候都不打印、不写日志、不放在命令行上。`-Environment` 参数优先于文件里的 `ENVIRONMENT`。

`register-tasks.ps1` 用 `-BackendEnvFile` / `-SteamEnvFile` 把这两个文件透传给对应计划任务。

## 说明

- **幂等**：四个 `start` 都先校验 PID 文件与进程命令行，已在运行就直接返回；因此 5 分钟重复触发不会重复拉起。
- **PID 文件**：`csbot-ctl.ps1`、`steam-monitor-ctl.ps1` 与 `matrix-push-proxy-ctl.ps1` 都支持 `-PidFile` 覆盖默认位置（默认 `<WorkDir>\.csbot-backend.pid` / `<WorkDir>\.csbot-steam-monitor.pid` / `<repo>\.csbot-matrix-push-proxy.pid`），`stop` 只结束校验通过的进程树。
- **日志**：后端在 `csbot\logs\backend.*.log`，Steam Monitor 在 `steam_monitor_js\logs\steam-monitor.*.log`，推送代理在 `csbot\logs\matrix-push-proxy.*.log`，PG 在数据目录的 `server.log` / `postgresql-*.log`。
- **参数引号约定**：`register-tasks.ps1` 给计划任务参数串里的每个 token 加双引号；`launch-hidden.vbs` 收到的是已去引号的参数，由它统一重新加引号，两层正好抵消。
- **隐私**：脚本只读取 `-EnvFile` 指向文件的 `KEY=VALUE`，不会打印任何值；健康检查只发不带认证头的 GET，失败信息只保留 `host:port` 与异常类型名。
- 默认 `steam_monitor_js` 位于 `csbot` 仓库的**上一级**（即 `csbot\scripts\windows` 上溯三级），可用 `-WorkDir` 覆盖。
