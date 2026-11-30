# ETF 发布候选增量终审（M1/M2 修复 + speed=None 归一化）

- 对象：`/home/ubuntu/nt/.runtime/cc-etf-release-20261130`（与 `cc-etf-final-20261129` 做 diff，只审本轮新增改动）
- 模型：claude-opus-5-5；NT 1.230 已安装源码
- 约束：未改任何源码，未联网，未读取生产目录或凭据，未启动、部署或发送消息。测试统一用 `.review_netblock/sitecustomize.py` 封禁 AF_INET/AF_INET6 connect 和 DNS，代理指向 127.0.0.1:9。日志中没有任何联网尝试。

## 结论

**批准发布，无 blocker。** M1 已完全修复。M2 的修复对 Binance 真实时间语义成立。剩下一个 Low 级鲁棒性问题（R1），可以上线后再处理。

## 运行结果（`PYTHONPATH=.review_netblock:.`，日志在 `.review_netblock/*.log`）

| 脚本 | 结果 |
|---|---|
| `scratch/verify_account_updates.py` | 6/6 PASS |
| `scratch/verify_external.py` | 18/18 PASS |
| `scratch/verify_focus.py` | 21/21 PASS（6 个纯函数测试 + 15 个 NT 集成测试） |
| `scratch/verify_controls.py` | 4/4 PASS |
| `scratch/independent_integration.py` | 5/5 PASS |
| `scratch/independent_capital.py` | 4/4 PASS |
| `scratch/verify_live_clock.py` | 2/2 PASS |
| 审查探针 `.review_netblock/probe_release.py` | 复现 R1（下文） |

## 核对要点

**M1（已修复）**：`etf_arb.py:551-601`
- 两阶段处理：先把全部配置合约和已持久化的外部记录逐行 `validate` 并汇总到 `updates`。校验内容包括：`positionAmt` 是有限的 Decimal，杠杆是大于 0 的有限值，`initialMargin/openOrderInitialMargin/unrealizedProfit/notional/entryPrice` 都是有限值。全部通过后才开始写 `self.external`，`external_checked_ns` 也是这时才更新。任何一行出错，`external`、`external_pairs`、`external_positions` 都不会被改动。
- `:478` 的异常元组已补上 `ArithmeticError`，`decimal.InvalidOperation` 不会再漏出去。出错时 `capital_state=None`，5 秒后重试；下一份干净快照按 `old is None` 判为 material，所以会触发 `_external_changed`，之前"坏快照之后不再自愈"的问题已经消失（4 个坏值用例覆盖了这一点）。
- 未配置合约改为从 `snapshot.configs[symbol]` 取杠杆。`binance_account.py:90-98` 对每个 positions 行都会生成对应的 config，因此不会因为缺键而永久报错。

**M2（已修复）**：`etf_arb.py:574-590`、`:469-476`、`:2573-2575`
- 时间域一致：NT 1.230 中 Binance 成交事件的 `ts_event = millis_to_nanos(T)`，即交易所成交时间（`futures/schemas/user.py:279`）；对账推断的成交使用 `report.ts_last`，也是交易所时间（`live/reconciliation.py` 中的 `create_inferred_order_filled_event`）。`Market.last_fill_ns` 只由 `on_order_filled` 用 `event.ts_event` 写入（`:2378`）。拿它和 `/fapi/v2/account` 持仓的 `updateTime`（毫秒）比较，两者在同一时间域，不受本机时钟偏差影响。
- 判定范围窄：只有 `updateTime` 非 0、`last_fill` 非 0、`updateTime < last_fill`，并且推算出的外部数量与已登记数量相差至少半个最小数量单位时，才判定为落后。外部持仓没有变化时，旧的 `updateTime` 仍然有效（用例 6 覆盖）。`updateTime` 缺失时退回旧行为（判为外部），方向保守。
- 落后快照整份丢弃，不写外部记录，不暂停，不发通知，也不冻结 5 秒；`capital_state=None` 会阻止新开仓，方向安全。下一次 watchdog（50ms）在 100ms 后且 `not _pending()` 时，按原 purpose 和 pair 重读；`_request_capital` 里会清零 `capital_refresh_due_ns`。`new_stage` 的超时与去重逻辑不受影响，因为 snapshot 已置 None 且 requested_ns 会刷新。

**speed=None 归一化**：`adapters/binance_data.py:94-95` 与 NT `adapters/binance/data.py:376-390` 的 futures 分支一致（None→0），depth 同样用 `command.depth or 1000`，退订时生成的流名和订阅时逐字相同。NT 对非法 speed 会直接 return，这时 `_book_depths` 中没有该合约，`finally` 会清理 spec，不会留下脏状态。控制审查残余风险中的第 3 项因此关闭。

## 残余问题

### R1（Low，不阻断）"快照落后"重读没有次数或时长上限
- 位置：`etf_arb.py:469-476`、`:2573-2575`
- 探针：让交易所持续返回落后快照 2 秒，结果发出 21 次 `/fapi/v2/account` 请求，`capital_error` 一直是 `native_account_behind_fills`，外部仓位一直未被识别。
- 正常情况下，本策略成交一定会刷新该持仓的 `updateTime`，所以持续落后只会出现在 Binance REST 自身长时间滞后，或 `updateTime` 语义异常时，实际概率低。但一旦发生：v2/account 每次权重 5，本机到 Binance 的 RTT 很小，接近 10 次/秒时约为 3000 权重/分钟，超过 IP 限额 2400，可能触发 429/418 并连带影响下单 REST。同时整份快照被丢弃，其他合约的外部检测也会暂停；`capital_snapshot_discarded` 审计事件也会每 100ms 写一条。
- 建议（约 3 行）：记录首次判定落后的时间，超过约 2 秒，或连续约 10 次后，改按 5 秒退避重试，或者按原逻辑把差额视为外部仓位并隔离。该问题不影响仓位安全：持续期间新开仓一直被阻止，现有退出不受影响。

### 说明
- 前两轮审查的 L1–L5 和控制审查残余风险中的第 1、2、4、5、6 项都不在本轮改动范围，状态不变。

## 修改记录
未修改任何源码或测试。本轮新增的只有：`.review_netblock/`（网络封禁 shim、`probe_release.py` 探针、各测试日志）和本报告。
