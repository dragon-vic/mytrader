# adapters/binance_data.py 订阅控制批处理复审（NT 1.230.0）

结论：**未发现发布阻断项。** 可以发布；下方列出的是不阻断发布的残余风险。

## 离线验证（PYTHONPATH=.，WS/REST 全部桩替换，代理指向 127.0.0.1:9，无真实联网）

- `scratch/verify_controls.py`：4/4 PASS（11 个合约退订/重订各 2 帧，覆盖 33 条流；SUB/SUB/UNSUB/SUB 合并为 3 帧且顺序不变；发送失败时每个等待方都收到异常，之后仍可继续使用；在途批次遇到 disconnect 时，所有等待方都被取消，没有遗留任务）。
- `scratch/verify_focus.py`：21/21 PASS（6 个纯函数测试 + 15 个 NT 集成测试）。日志中的 `RuntimeError(unsubscribe failed)` 是 `nt_exception_enters_guarded_fault` 故意注入的异常。

## 对照 NT 1.230 源码逐项核对

| 关注点 | 结论 | 依据 |
| --- | --- | --- |
| 单客户端订阅/退订顺序 | OK | `binance_data.py:39-46` 按 client_id 分组，只合并相邻的同 method 消息；不同 client 是相互独立的连接。同一 iid 的退订和重订由 `_book_subscription_locks` 串行化（`:92`、`:112`）。 |
| 合并消息不污染原 dict 和列表 | OK | `:46` 复制首条消息和 params 后再 extend；`_resubscribe_client` 传入的是实时 `_client_streams` 列表，这里只读不写。 |
| 安全取消 | OK | 调用方被取消时 future 已经 done，`:52/:56` 会跳过；断线时 `cancel_tasks_with_timeout(self._tasks)` 会取消 flush（`:30` 已登记），`finally`（`:59-65`）取消所有剩余 future；`disconnect`（`:67-76`）关闭期间拒绝新的控制帧。 |
| 所有 future 都完成 | OK | 成功、异常、取消三条路径都覆盖到；future 已 done 时不再赋值，所以不会出现 "exception never retrieved"。 |
| 断线与重连 | OK | Rust 重连后 `_resubscribe_client` 和 `_connect_client` 的后续流都走批处理；`_reconnect` 仍会对 diff 深度取 REST 快照，部分深度直接跳过（`:102-108`）。 |
| 有界 outbox | OK | 上限 512（`:24`）；当前 9 对、≤18 个合约、每个 3 条流，约 54 条，达不到上限。 |
| 不修改源类 | OK | 只用子类和实例属性替换（`:82-86`）；基类 `__init__` 创建的原 WS 客户端尚未连接，也没有任务，直接丢弃即可。工厂（`:135-163`）与 NT `BinanceLiveDataClientFactory` 的期货分支逐行一致，包括 USDT-M 路由 URL。 |
| L5 完整快照语义 | OK | NT 的 `_handle_book_partial_update` 用 `parse_to_order_book_deltas(snapshot=True)` 解析：每条消息先 CLEAR，再给出完整前 N 档，带 F_SNAPSHOT，最后一档带 F_LAST。因此跳过 REST 快照（`:105`）是正确的，可以减少 REST 负载。 |
| 共享的标准 mark 订阅者保留 | OK | 标准 `subscribe_mark_prices` 和自定义 `BinanceFuturesMarkPriceUpdate` 共用同一条 `sym@markPrice@1s` 流；`:129` 只在 `subscribed_mark_prices()` 中没有该 iid 时才退订。NT 的 `unsubscribe_mark_prices` 会先执行 `_remove_subscription_mark_prices`，判断时状态是最新的。 |
| 不阻塞策略事件循环 | OK | 全程异步，没有同步 IO；每条命令是独立的 `create_task`，同一回调发出的控制请求会在同一轮次合并。 |

## 残余风险（不阻断发布，按优先级排列）

1. **没有按时间限速**（`:19-36`）：只合并同一事件循环轮次内的请求。如果聚焦切换在一秒内反复跨轮次触发，或在同一连接上 SUB/UNSUB 交替出现，仍会产生多帧（Binance 期货的上限是每连接每秒 10 条入站消息）。按当前规模和确认节奏，实际风险低；如需硬保证，可以在 flush 中加入每连接的最小发送间隔。
2. **NT 1.230 的 Binance 没有实现 `_unsubscribe_mark_prices`**（调用会抛 NotImplementedError）：只要存在标准 mark 订阅者，该流就不会被退掉。行为是安全的，但这部分负载没有减少。
3. `:94` 的 `params.get('update_speed', 0)`：如果调用方显式传入 `update_speed=None`，spec 里的速度会变成 None，退订时生成的流名对不上，导致退订静默失效。当前策略固定传 100，不受影响。
4. `:24` 队列满时抛异常，但此时 NT 的 `_subscribe` 已经把流写入 `_streams`，这条流会一直没有数据，直到下次重连。当前规模达不到这个上限。
5. 断线时被取消的书本退订会留下陈旧的 `_book_specs` 和 `_book_depths`（`:119-124` 在 await 之后才清理）。部分深度没有影响；diff 深度重连时会多取一次 REST 快照。
6. 全市场 mark 流：NT 订阅时生成的流名是 `!markPrice@arr@1s`，退订时生成的是 `!markPrice@arr`，两者不一致，所以 `iid=None` 的退订（`:130`）不会生效。属于上游问题，本项目没有使用。
