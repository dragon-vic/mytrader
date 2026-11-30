# 保证金模式启动预检审查（NT 1.230.0，Python 3.13.14）

**结论：APPROVE（批准）**

范围：`adapters/binance_execution.py:44-82` 的 `IdempotentFuturesAccountHttpAPI.set_margin_type`/`_set_margin_type`，以及 `:88-90` 的账户 API 替换。只做离线检查：没有访问网络或生产环境，也没有改动源码。

## 证据

1. **-4067 没有被忽略**：`_set_margin_type` 只把 `code == -4046` 转成正常响应。-4067、-4047、5xx 和 `TimeoutError` 都会原样 `raise`（verify 用 `got is error` 确认是同一个异常对象）。实际是 ISOLATED、目标是 CROSS 且存在外部挂单时，仍然走 POST，-4067 会让启动失败，属于 fail-closed。
2. **NVDA 场景跳过 POST**：先用真实的 `query_futures_symbol_config()`（GET `/fapi/v1/symbolConfig`，原生解码为 `list[BinanceFuturesSymbolConfig]`）读配置。`marginType` 与 `BinanceFuturesMarginType.CROSS.value == "CROSSED"` 比较；`str(BinanceSymbol)` 与 `row.symbol` 的格式一致。实际模式等于目标时，返回原生类型 `BinanceFuturesMarginTypeResponse(code=200, …)`，不发 POST，外部 reduce-only LIMIT 单不受影响。原生调用方 `futures/execution.py:234-245` 只依赖"不抛异常"，不读取 code。
3. **不会误跳过**：只有字符串完全相等才跳过。补充检查确认，未预期的写法（比如小写 `cross`）会走 POST 路径，不会被当成已生效。缓存只在 200/-4046 时写入目标值；失败、读配置异常或任务被取消都不会写缓存。缓存超过 1s（`monotonic_ns`）后重新读取。缺少某个 symbol 时，抛出 `ValueError('native_margin_symbol_config_missing:…')`，不发 POST。
4. **并发**：一个 `asyncio.Lock`（3.13 下延迟绑定 loop，在 `__init__` 中创建是安全的）把读配置、比较和 POST 串行起来。补充检查：冷缓存下用真实 schema 解码的行并发调用 3 次（NVDA×2 + INTC），只读取 1 次，只有不一致的 INTC 发了 POST，3 个结果都是原生类型。原生 TaskGroup 中止时取消任务，锁会被 `async with` 释放，`_margin_checked_ns` 保持为 0。
5. **API 替换**：沿用 `margin_init_review.md` 第 4 点已批准的分析。实例用同一个 `http_client`/`clock`/`account_type` 构造，`_futures_http_account` 和 `_http_account` 指向同一个实例（verify 用真实构造函数确认）。新增的状态只有锁、缓存表和时间戳，只在本方法内使用。

## 离线验证

- `PYTHONPATH=. python scratch/verify_margin_init.py`：EXIT=0，**13/13 PASS**，包括：-4046 正常返回；-4047/-4067/503/Timeout 原样抛出；正常响应原样返回；真实 `_update_account_state` 的 TaskGroup 能完成；真实构造函数；已是 CROSS 且有外部单时跳过 POST（POST 次数为 0）；多个 symbol 共享 1 次读取；过期后重新读取；缺少 symbol 时阻断；读配置失败时抛出。
- 补充的 4 项内联检查（没有写文件）：冷缓存并发 + 真实 schema；成功后缓存生效、不重复 POST；取消后释放锁；拼写异常时不误跳过。全部 PASS。

## 非阻塞备注

- 预检比原生流程多一次全量 symbolConfig GET。原生流程在 margin 步骤之后本来也会全量调用这个接口，所以解码失败或权重方面的风险不是新引入的。
- 如果真实的 symbolConfig 没有返回某个已配置的 symbol，启动会明确失败（fail-closed），需要人工处理。
- POST 是串行执行的，只有在确实需要切换模式时才会稍微变慢，属于可接受的代价。
