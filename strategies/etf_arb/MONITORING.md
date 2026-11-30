# ETF策略监控入口

AWS项目：`/home/ubuntu/pycharm_nt`。此说明供用户和已经具备服务器访问能力的助手使用。

## 查询

```text
/home/ubuntu/miniconda/envs/nt/bin/python /home/ubuntu/pycharm_nt/strategies/etf_arb/monitor.py
```

命令独立运行，读取策略日志与JSON检查点；不导入策略执行组件，不读取密钥，不连接交易所账户，不下单，不修改持仓或策略参数。输出中文摘要，并原子更新以下文件：

- `/home/ubuntu/pycharm_nt/strategies/etf_arb/monitor/status.json`：结构化监控数据，适合GPT读取。
- `/home/ubuntu/pycharm_nt/strategies/etf_arb/monitor/status.md`：人可读摘要。

每次汇报先执行命令刷新，固定文件是上次查询快照。只读取文件时，先检查`generated_at`和`data_asof`。

## 组合控制

SSH 登录 AWS 后，在项目根目录使用策略运行账号执行。命令通过本机运行目录提交请求，策略在事件循环应用并返回 JSON。

```bash
cd /home/ubuntu/pycharm_nt
/home/ubuntu/miniconda/envs/nt/bin/python -m strategies.etf_arb.pair_control status
/home/ubuntu/miniconda/envs/nt/bin/python -m strategies.etf_arb.pair_control status MSTR
/home/ubuntu/miniconda/envs/nt/bin/python -m strategies.etf_arb.pair_control pause MSTU
/home/ubuntu/miniconda/envs/nt/bin/python -m strategies.etf_arb.pair_control resume MSTU
```

支持组合名和能唯一确定组合的合约简称，例如 `MSTR` 对应 `MSTU`。同一个简称匹配多个组合时，改用组合名，例如 `SKUU` 或 `SKDD`。

`status`中`paused`为实际是否禁开仓，`manual_paused`为人工/重试/复核暂停，`external_paused`与`external_instruments`为外部持仓/挂单隔离；无参数`status`另含`external`汇总。外部隔离由策略在原生账户确认外部平仓且无挂单后自动解除，`resume`不能解除外部隔离，只解除人工暂停（返回`applied`但`paused`仍为true）；外部暂停时对未人工暂停的组合执行`resume`返回`unchanged`。

暂停只禁止该组合开仓和加仓。已提交订单继续核对，风险修复和正常退出继续执行。恢复前核对两腿在途订单、NT 仓位、已有对冲和交易所合约状态。恢复成功清零该组合开仓失败计数，下一次开仓或加仓重新走盘口确认。

`applied` 表示已写入检查点，`unchanged` 表示已是目标状态。`rejected` 带拒绝原因。`unavailable` 表示命令未获持久化确认。收到超时回执时执行 `status <组合>` 核对是否生效。若 `reason` 为 `checkpoint_failed`，组合在内存中保持暂停，并进入策略原有检查点故障处理。一次执行一条命令，请求有效期五秒，升级由受管理的重启生效。仅在用户要求操作时执行 `pause` 或 `resume`。

## 汇报顺序

1. 数据时间、运行状态、是否有异常或心跳过期。
2. 九组合最近可成交偏离、今日采样峰值和对应北京时间，报价是否可用。
3. 当前阶段、双腿数量、待处理订单、暂停组合与外部持仓隔离；今日开闭阶段和成交回报数量。
4. 行情延迟、采集是否存活/丢数据、最近节点日志错误数量。
5. 有异常时指出具体组合、时间和事件。用户仅要求查询时保持查询范围。

## 数据口径

- `status=running`表示最新实例有90秒以内的健康心跳且基线已就绪；`stopped`表示日志记录正常停止，`heartbeat_stale`表示心跳超过90秒。
- 偏离是策略基线修正后的双向bid/ask开仓偏离较大值。负数表示盘口价差已经覆盖偏离，不能据此判断ETF涨跌方向。
- 正常连接下最后bid/ask持续有效，未推送表示值延续。`quote_available`表示报价数值有效，心跳时间和策略运行状态独立报告。最近偏离保留显示。
- `daily_peak`使用有基线的30秒盘口心跳样本；记录覆盖见`today.coverage`。逐笔峰值从事件盘口采集复盘。
- `stages`、`executing_pair`和`pending_orders`来自策略检查点；`available_usdt`来自最近健康心跳。它们用于策略监控；需要核对交易所真实仓位和挂单时，另行调用已有只读账户接口。
- `paused_pairs`是人工/重试/复核暂停；`external_paused_pairs`与`external_positions`来自检查点外部隔离记录（数量为账户净仓减本策略阶段，`account_*`字段为该合约账户净仓口径）。health的`external`另含外部保证金与名义占用、最近核对时间；`capital.external_checked_ns`为最近稳定账户核对时间。
- `order_batches_sent`是双腿发单动作数，`fill_events`是成交回报条数，一个订单可以有多条成交回报。手续费按原币种列出。
- 盈亏字段当前为空并说明来源需求；不要把账户余额变化或订单名义额当成策略净利润。
- `recent_events`包含退出请求和异常事件，正常计划退出也会出现在这里；结合reason判断。
- 每个组合的`baseline`包含原始/有效收盘锚、锚调整幅度、分段修正、正常组合基差、实际收盘参考校验状态和更新时间。`contract_robust`表示使用合约稳健锚，`cash_close_checked`表示已用同日美股ETF/标的实际收盘与正常组合基差修复异常锚；`close_conflict`表示参考要求的调整超过1%，采用稳健合约锚；`publication_pending`表示参考在该分段定稿后才首次获取，等下一分段使用。`reference_anchor`、`reference_gap`展示参考锚及其相对稳健合约锚的差值。基线仅使用实际价格。昨日新基线重算值与旧版实盘日志分别报告，注明分钟价或盘口采样口径。

## 手机端可复用指令

“登录我的AWS服务器，先阅读 `/home/ubuntu/pycharm_nt/strategies/etf_arb/MONITORING.md`，执行其中的监控查询命令，汇报ETF策略运行状态、九组当前偏离与今日采样峰值、持仓和成交、延迟及异常。注明数据时间；只查询，不修改策略、不下单。”

服务器连接通过已配置的服务器访问工具完成；监控文件不保存连接凭据。

微信提醒状态由`notifications`提供，包含已发送、失败、拒绝、待发数量、后台线程状态及策略侧通知异常。通知故障与交易状态独立。

- `subscription_focus`记录聚焦状态、保留/退订组合及恢复倒计时；组合的`subscription_suspended`表示主动退订，恢复由原进程重新订阅完成。外部持仓涉及合约始终保留用于资金估值。
