# ETF 合并候选终审（订阅聚焦 + 外部持仓动态隔离）

- 审查对象：`/home/ubuntu/nt/.runtime/cc-etf-final-20261129`（隔离副本），NT 1.230 已安装源码（含 `.pyx`）
- 审查模型：claude-opus-5-5
- 约束遵守：未改任何源码；未接触生产目录、`.env`、真实账户；未部署、未启动、未发消息。
- 网络：测试统一用 `.review_netblock/sitecustomize.py` 封禁全部 AF_INET/AF_INET6 connect 和 DNS，代理指向 127.0.0.1:9；日志中未出现任何联网尝试。

## 结论

**没有硬性 release blocker。** 有一个 Medium 缺陷（M1），修复只需 2～3 行，影响"运行中新出现外部仓位即暂停"这一核心承诺，**建议上线前修复**。其余为 Medium-Low、Low 或文档问题。

## 测试证据（均从隔离根目录运行，网络已封禁）

| 脚本 | 结果 |
|---|---|
| `scratch/verify_focus.py` | 21/21 通过（纯状态 6，真实 NT DataEngine + 真实 BinanceFuturesDataClient 集成 15）；唯一一条 ERROR 日志来自有意注入异常的 `nt_exception_enters_guarded_fault` |
| `scratch/verify_external.py` | 18/18 通过 |
| `scratch/independent_integration.py` | 5/5 通过 |
| `scratch/independent_capital.py` | 4/4 通过（需 `PYTHONPATH=.`，脚本本身没有插入 sys.path） |
| `scratch/verify_live_clock.py` | 2/2 通过（同样需 `PYTHONPATH=.`） |
| 审查探针 `.review_netblock/probe_review.py` | 复现 M1；确认 `decimal.InvalidOperation` 会逸出 |

日志在 `.review_netblock/*.log`。

## Findings

### M1（Medium，建议上线前修）快照中途解析失败后，外部记录与暂停状态脱节，且后续不再自愈

- 位置：`strategies/etf_arb/etf_arb.py:460-465`（`_receive_capital` 的 except 分支）、`:537-565`（`_reconcile_external`）、`:596-603`（`_update_external` 的 material 判定）
- 根因：`_reconcile_external` 逐合约调用 `_update_external`，每次调用会立刻写入 `self.external[key]`。如果后面某一行抛出异常（例如 `positionAmt='NaN'` 触发 ValueError，或 leverage、account 字段是坏值），`_external_changed()` 就不会执行。于是 `external_positions` 和 `external_pairs` 还是旧值，暂停与资金视图都不更新。下一份干净快照里同一合约的数量不变，`material=False`，`changed=False`，`_external_changed()` 依然不会执行，这个外部仓位就**一直不暂停**，直到数量变化或进程重启（重启时 `_recover` 末尾会调用 `_external_changed`）。
- 实测（probe `partial_malformed_then_clean`）：MU 出现外部 2.0，同一快照中 TSLA 一行是 NaN。坏快照之后 `external` 已含 MU，但 `external_pairs=[]`；6 秒后干净快照 `{'MU': 2.0}` 仍然是 `external_pairs=[]`、`external_positions={}`、`MUU_paused=False`。
- 影响：MUU 在已有外部仓位的情况下可以照常开仓或加仓，违反"运行中新出现外部仓位即暂停"。资金方面，未持有合约会落到 `account_capital` 的 else 分支，按固定值计入；如果该合约已有本策略阶段，外部名义不进入 gross 上限。
- 附带问题：`Decimal(str(row['positionAmt']))` 遇到非数值字符串会抛 `decimal.InvalidOperation`。它属于 ArithmeticError，不是 ValueError，所以逃出 `except (KeyError, TypeError, ValueError)`（probe `decimal_garbage` 实测抛出）。线上 `_receive_capital` 经 `call_soon_threadsafe` 调用，没有 guarded 包装，异常只会进 asyncio 日志，既不触发 fault，也不重置 `capital_state`。
- 修复建议（任选其一）：
  1. 在 `_reconcile_external` 外层加 `try/finally`：只要本轮已有任何 delta，或者发生了异常，就执行 `self.capital_state = None; self._external_changed()`；
  2. 或者在 `_receive_capital` 的 except 中补上 `self._external_changed()`，并把异常元组扩展为 `(KeyError, TypeError, ValueError, ArithmeticError)`。
  - 更彻底的做法是两阶段：先算出全部记录，校验通过后再一次性写入。另需补一条回归：坏行快照之后接一份干净快照，断言 `external_pairs` 包含该组合。

### M2（Medium-Low）本策略刚成交后立即读 REST，可能把账户延迟误判为外部仓位

- 位置：`etf_arb.py:2539-2541`（周期读取只要求 `not self._pending()`，不看 `executing_pair`，也不看最近一次成交时间）、`:1946-1949`（批次完成后立即发起 new_stage 读取）、`:454-459`（版本号检查只能发现读取期间发生的成交）
- 根因：execution_revision 只能识别"请求发出之后"的成交。如果 WS 成交回报已到、订单已终态，而 Binance `/fapi/v2/account` 还没反映这笔成交（REST 与用户流存在短暂不一致），算出的 `unknown = positionAmt(旧) − owned(新)` 就等于 −成交量，并落在本策略持有的合约上。
- 影响：会自愈，不会产生错误开仓，但会出现以下副作用：该组合被外部暂停，并发出一条误报的企业微信"外部持仓隔离"通知；`owned_changed` 使资金冻结 5 秒；如果此时阶段处于 batch/repair 对冲失衡状态，`:1999` 的 `reducing = ... or self._is_paused()` 会把修复改为减 ETF 腿，而不是补对冲腿。下一份稳定快照会解除暂停。
- 修复建议：读取前要求 `now - 最近一次本策略成交 ts >= 1~2s`（`Market.last_fill_ns` 已存在，可取 max）。或者对持有合约上的外部数量变化做两次确认：连续两份一致的稳定快照才隔离或通知，第一份只冻结资金。

### L1（Low，策略取舍需写入运维说明）外部仓位与本策略方向相反时，平本策略仓位会扩大账户净敞口

- 位置：`etf_arb.py:2257-2273`（reducing 单的 `reserved_margin=0`，且跳过 maxNotional 检查）
- 当本策略 +5、外部 −13.33 时，退出单卖 5 会让账户净仓从 −8.33 变为 −13.33。这时正确地不标 reduce-only，也带 MARKET_EXIT 标签，测试 `managed_stop_overlap_stage_exits_own_only` 已验证外部残量不变。但交易所会为这笔单要求新增保证金，并按净仓检查 maxNotional，可能拒单，导致退出反复重试。
- 另外，"人工在 App 上平掉本策略仓位"与"出现反向外部仓位"无法区分：系统随后退出虚拟数量，会在账户上留下一笔反向残仓。这符合"不猜归属"的既定策略，但必须写进运维规则：**禁止人工直接平本策略仓位，应使用 pause/stop**。

### L2（Low）聚焦期可能持续很久

- `subscription_focus.py:306-315`：`observe` 只在行情回调时执行。如果被监控信号的合约停止推送，或信号一直 ≥2% 却无法成交，聚焦会一直保持。
- `etf_arb.py:2338-2340`：聚焦前已存在阶段的退出或修复成交也会把 `traded` 置为 True，之后必须等全部阶段清零才恢复订阅，可能持续数天。
- 这些行为与需求一致（偏保守），health 和 status 也能看到。建议运维关注 `subscription_focus.started_ns` 的持续时长。

### L3（Low）适配层退订或重订失败时，策略侧没有感知

- `adapters/binance_data.py:36-58`；`etf_arb.py:1375-1378, 1395-1396`
- NT 的 `create_task` 只记录 WS 任务异常，不会进入策略的 guarded fault。重订失败时，相关组合会一直没有行情（`quote_ns=0`）。这是安全方向，但没有告警。建议在 health 中对恢复后 N 秒内仍无 L1 的合约告警。

### L4（Low，文档与测试脚本）

- `strategies/etf_arb/OPERATIONS.md:19` 写的是"未知挂单仍终止启动"，与代码不符：代码按组合隔离启动时的未知挂单（`etf_arb.py:2837, 2921-2924`；测试 `unknown_live_order_isolated`）。
- OPERATIONS/MONITORING 完全没有写订阅聚焦（退订的流、保留的 kline、恢复条件、health 字段）；`monitor.py` 也没有展示聚焦状态。
- `scratch/verify_external.py` 文档字符串中的运行路径写成了 `scratch/verify.py`；`independent_capital.py` 和 `verify_live_clock.py` 需要 `PYTHONPATH=.` 才能运行。

### L5（Low，已披露）条件单或 algo 外部挂单检测

外部挂单检测依赖 `openOrderInitialMargin>0` 和 NT 缓存。外部止损等条件单的 IM 为 0，能否检测到取决于 NT 是否摄入 algo 更新。外部仓位平掉后，残留的条件单可能导致提前解除隔离，之后触发的新仓位会在下一份快照（≤15 秒）被重新识别。`OPERATIONS.md:73` 已披露。

## 已核实无问题（重点攻击项）

- **原生退订**：NT 1.230 的 `_unsubscribe_order_book_deltas` 确为 `pass`，`_unsubscribe` 对 MarkPrice 也是空实现。项目子类在 `binance_data.py:36-58` 实际发送 `sym@depth5@100ms` 和 `sym@markPrice@1s` 的 UNSUBSCRIBE，L1 使用原生 `unsubscribe_book_ticker`。参数与订阅端生成的流名逐字一致（核对了 `websocket/client.py:550-622`）。kline 保留。DataEngine 只在 topic 没有订阅者时才转给客户端，共享合约不会被误退。
- **竞态**：深度订阅和退订按合约加锁串行；L1 和 mark 依赖 ws client 同步更新 `_streams` 后再 await，顺序正确，客户端变空后断开也不会误杀并发重订。部分深度每条都含 CLEAR 和完整档位，跳过 REST 快照后，`_reconnect` 不会触发 REST，也就没有"HTTP 快照与退订竞争"。工厂与原生 futures 分支参数一致，直接构造子类。
- **陈旧数据**：聚焦开始时清零被退订合约的 bid/ask/size/quote_ns/depth_ns/book，并把 floor 设为 inf；恢复或提升时 floor=now，已排队的旧包因 `ts_init<=floor` 被丢弃。L5 深度只在 `depth_ns` 新鲜且与 L1 最优价一致时才用；mark 和 funding 由年龄检查把关。恢复时以 prior 价格做变动比较，避免伪造"价格已变"。
- **保留集合**：plan 保留 trigger、gap≥1.8% 的组合、有阶段或非终态订单的组合以及 `external_pairs`，并取并集；共享 SKHY 只要还被保留组合使用就不退。被暂停的组合在 `_market_changed`、`_blocked`、`_confirm`、`_schedule_batch` 中全部排除，确认单同步丢弃。外部持仓出现在已暂停组合上时，提升并重订，聚焦继续。
- **恢复条件**：有成交时须无阶段且无在途单才恢复；无成交时，被监控信号须连续 180 秒严格 <2%（`>=QUIET_NS`），再次越过阈值即重置计时，>25% 也算未静默。恢复只通过重订完成；stopping、exiting、fault 期间不恢复也不提升。
- **外部隔离**：外部暂停与人工、重试暂停分开存放，人工 resume 不会解除外部暂停，外部解除也不影响人工暂停。外部数量 = 账户净仓 − 全部阶段虚拟数量（共享腿求和）；不收编，也不平仓。`cancel_all_orders` 覆写只撤本策略登记的订单（NT 认领的外部单 strategy_id 也是 self.id，覆写正确保留了它们）。`close_position` 在退出期间不执行。有外部残量时用 `_check_market_exit` 直接 `Actor.stop`。已在真实 LiveClock 下验证。
- **资金**：`account_capital` 只把占用的保证金加回一次，配置合约上的外部仓位按本地盘口取 ABS 名义并计入盈亏差分，未配置合约和挂单保证金按固定值计入。Codex 指出的"外部数量变化后旧 external_value 产生虚假权益"已修复（`:561-564` 置空 `capital_state`）。Codex 的 8000/±100 反例实测通过。
- **快照一致性**：读取期间有提交或成交会丢弃整份快照；周期读取避开在途单和开仓确认；new_stage 读取在调度中自动补发，不会被周期读取饿死；行情路径中没有 REST 调用，也没有按 quote 做的全量扫描（全量扫描只在聚焦开始时执行一次，每 30 秒的 health 是既有逻辑）。
- **检查点**：v1/v2 迁移时 `external` 缺省为 `{}`；`_load_external` 对坏值直接拒绝启动；已保存 Pending 的严格核对保持不变；未保存的启动挂单按组合隔离。

## 修改记录

未修改任何源码或测试。新增的只有审查用文件：`.review_netblock/`（网络封禁 sitecustomize、复现探针 `probe_review.py`、测试日志），以及本报告和 `final_cc_result.json`。
