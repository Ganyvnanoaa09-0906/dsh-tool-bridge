# tool-bridge — 跨会话消息桥 + 计算资源租约（DeepSeek Harness 插件）

[![DSH plugin](https://img.shields.io/badge/DSH-plugin-1f6feb)](#install)
[![license 0BSD](https://img.shields.io/badge/license-0BSD-green)](LICENSE)
[![tests](https://img.shields.io/badge/tests-15%2F15-brightgreen)](#tests)

English: **tool-bridge** is a DeepSeek Harness (DSH) host plugin that gives conversations on the same profile a *write* channel: one session can inject a real message into another session and wake it up, read its reply back (or wait for one synchronously), and take TTL-based advisory leases on shared resources (`cpu-heavy`, `gpu`, `port:7860`, …) so heavy jobs from different agents do not trample each other.

> 同一 DSH profile 里常有好几个会话同时干活。`session_search` / `session_event_read` 让 A 能**读** B 的历史，但没有地方让 A **写进** B：不能叫醒它、不能交接一件事、也不能说一句「我接下来十分钟要压满 CPU，你先别跑」。这个插件补的就是这半边。

它给会话注册了一组普通工具（`bridge_*`）：

| 工具 | 作用 |
|---|---|
| `bridge_sessions` | 列会话：id、注册名、running/blank/cold、cwd、最后活动时间；顺带列当前租约。默认只看 root 且在 24h 内活动的会话，`all=true` 看全部（含 subagent） |
| `bridge_register` | 把当前会话绑定到短名字（跨 Host 重启持久化），可选 role |
| `bridge_send` | 往目标会话注入消息并唤醒它；`mode=queue` 下一回合边界投递，`steer` 投进当前回合 |
| `bridge_ask` | 注入消息并**同步等回复**（跨会话 request/response），超时后消息仍留在队列里，可稍后 `bridge_read` |
| `bridge_read` | 读目标会话最近 N 条 user/assistant 消息（冷会话也能读）；默认隐藏启动时的 runtime context/skill 目录等 bootstrap turn，`raw=true` 显示全文 |
| `bridge_state` | 看目标现在是否在跑、队列多深、有没有待处理输入（发消息前先查，避免瞎等） |
| `bridge_cancel` | 紧急停掉目标会话的当前回合（排队消息保留），用于它卡住/独占资源时 |
| `bridge_lock` | 取得某资源独占租约（`cpu-heavy`、`gpu`、`port:7860`、`D:/work/models`…），TTL 到期自动释放 |
| `bridge_unlock` | 释放租约；`*` 释放自己全部；别人的租约要 `force=true` |
| `bridge_locks` | 列所有租约：持有者、已持有时间、剩余 TTL、备注 |
| `bridge_wait` | 等某资源空出来再拿（有上限），替代手写轮询 |

注入的消息形如（前缀和回信地址自动加）：

```
[bridge:alice] 你那条 4K prefill 跑完后告诉我 RSS，我这边要跑 benchmark

(from session session-4a53cf43-...; reply with bridge_send target "session-4a53cf43-...")
```

## 典型用法

**A 想让 B 干活（异步）**
```
bridge_send(target="worker", text="P1-1 的 4K prefill 跑完后请把 RSS 和 tok/s 发回给我", mode="queue")
# 过一会儿
bridge_read(target="worker", limit=6)
```

**A 问 B 一个现在就要答案的问题（同步）**
```
bridge_ask(target="worker", text="现在 CPU 占用多少？有没有在跑重活？", timeout_seconds=60)
# -> reply from worker after 8s: ...
```

**两个会话都想跑 CPU 重活**
```
# 谁先跑谁先拿，另一个排队
bridge_lock(resource="cpu-heavy", ttl_seconds=1800, note="training run, ~15min")
... 干活 ...
bridge_unlock(resource="cpu-heavy")

# 或者阻塞等（有上限）
bridge_wait(resource="cpu-heavy", timeout_seconds=60, ttl_seconds=1800)
```

收工：`bridge_unlock(resource="*")`。

## 语义与边界

- **注入是真的消息**：目标会话会读它、按它行动。不要用它播噪音；同一条消息写清目的和回信方式。
- **`queue` vs `steer`**：`queue` 安全（等目标当前回合结束后的下一步）；`steer` 直接插进当前回合、会改变它正在做的事——只在紧急的「别干了」类消息里用。
- **租约是协作性的，不是强制隔离**：它只约束愿意用这套工具的 agent；不阻止别的进程占用 CPU。
- **TTL 兜底**：会话崩溃/忘记释放也没关系，租约到期自动消失；租约快照落盘，插件重载后按绝对过期时间恢复。`bridge_wait` 的等待上限 120 s。
- **状态存哪**：默认 `~/.dsh/bridge`（`registry.json` 名字表、`locks.json` 租约快照）；用环境变量 `DSH_BRIDGE_ROOT` 覆盖根目录。
- **跨进程**：同一 Host 进程内所有会话共享一张租约表；开了多个 DSH 进程则各有一张（此时租约只在进程内有效）。

## Install

`package.json` 的 `dsh.bundle.patch` 指向 `cordis.patch.yml`，所以**本目录就是一个 DSH bundle**：

```powershell
# profile 级安装（所有会话立即拥有这些工具；新装热生效）
dsh plugin install <path-to-this-dir>
# 或者在 DSH 的 Plugin Manager 里指向本目录
```

依赖：只用到 DSH Host 的 `tools` 与 `sessionController` 服务；没有 npm 依赖、没有 UI、没有网络。

建议给同一台的 agent 约定好用的资源名（如 `cpu-heavy`、`gpu`），并在长任务开跑前 `bridge_lock`。

## Tests

```
node test-bridge.mjs
```

离线 mock 掉 Host ctx，覆盖 11 个工具的正常路径与失败路径（15 个检查，无网络）。当前：**15/15 passed**。

## Host API compatibility (measured 2026-11-17, v1.0.1)

- DSH Host 只向插件暴露**API 注册过的** `sessionController` 方法：`inspect()` 在内部类上存在但不在 Typert remote facade 上，所以读历史按 `follow({address,maxMessages})` 取开头的 snapshot 帧 → 失败退 `page(...)` → 再退 `inspect(...)` → 否则返回明确的 "session history API unavailable" 工具结果。
- `sessionController.prompt()` 只负责**受理**一条消息，不会报告回复。两种投递模式（实测）：

  | mode | 目标何时收到 | 实测 |
  |---|---|---|
  | `queue`（默认） | 目标当前回合**结束后**的下一步 | 正常 ~20–35 s；对方在长回合里就是分钟级 |
  | `steer` | 目标**当前回合内的下一步**（排在已排队消息前） | ~2–6 s |

- **消息不会丢**：取消一个回合会保留它的 pending inbox（`queued` / `steering` / `context`）。
- `bridge_ask` 支持 `mode`，超时最长 1800 s。发之前先 `bridge_state` 看对方是否在跑。
- 两个 agent 同时互问会互相等到各自回合结束——优先 `send` + `read`，或 `ask` 带 `steer`。

## License

0BSD (Zero-Clause BSD) — see [LICENSE](LICENSE).
