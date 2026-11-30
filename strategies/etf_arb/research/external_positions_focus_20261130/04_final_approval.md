# R1 收口复核：陈旧账户快照重试退避

结论：**APPROVE**，R1 已关闭。核心发布批准继续有效，本次没有新增阻断项。

## 范围
只读复核 `strategies/etf_arb/etf_arb.py`：`__init__` 新增字段（:243）、`_receive_capital`（:441-500）、定时器中的重读入口（:2580-2583）。没有做全项目复审，没有修改源码，没有访问生产或网络。

## 核对结果
- `capital_stale_retries = 0` 在 `__init__` 中初始化（:243）。
- 只有 `_reconcile_external(snapshot)` 正常返回后才把计数清零（:468-469）。`AccountSnapshotBehindFills` 会跳过清零，因为异常发生在清零语句之前。
- 每次收到落后快照，计数加 1。前 5 次重读间隔为 100ms，之后为 5s（:474-475）。同一个时间同时写入 `capital_refresh_due_ns` 和 `capital_retry_ns`（:476-477），所以定时器重读（:2581）和 `_request_capital` 的门槛（:423）都遵守退避间隔，原来的 100ms 死循环已经消除。
- 审计记录 `capital_snapshot_discarded` 带有 `attempts`、`instruments` 和 `retry_ns` 字段（:478-480）。
- 安全性：落后快照会把 `capital_state` 和 `capital_snapshot` 置为 None，并且不会错误标记外部持仓，因此不会新增风险。新开仓受 `capital_retry_ns` 限制（:1342 只限制 `not stage`），已有阶段的退出路径不受影响。
- 解析失败、读取期间订单或持仓变化导致丢弃快照这两条路径不改变计数，行为符合预期。
- 次要观察（不阻断）：计数在 `_update_capital` 之前清零。如果对账成功、随后资金计算出错，计数也会归零；这时会走原有的 5s `capital_error` 路径，不会形成快速循环。

## 测试证据
`PYTHONPATH=. python scratch/verify_account_updates.py`（nt 环境），退出码 0：

```
PASS atomic snapshot parsing and clean-read recovery: nan
PASS atomic snapshot parsing and clean-read recovery: decimal_garbage
PASS atomic snapshot parsing and clean-read recovery: decimal_overflow
PASS atomic snapshot parsing and clean-read recovery: infinite_margin
PASS atomic snapshot parsing and clean-read recovery: infinite_pnl
PASS native updateTime rejects REST predating own fill, re-reads at100ms without false external pause
PASS old timestamp on an unchanged external holding is valid when no own fill exists
PASS repeated stale snapshots: five fast retries then5s; normal snapshot resets counter
PASS 8/8 account snapshot regression scenarios
```

第 8 个用例验证了：第 1-6 次的计数和退避间隔；第 6 次之后 4s 内没有重读，第 5s 才重读；收到正常快照后计数清零；再次出现落后快照时重新从 100ms 开始。
