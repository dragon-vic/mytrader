# 保证金模式启动修复审查（NT 1.230.0）

**结论：APPROVE（批准）**

范围：`adapters/binance_execution.py` 中的 `IdempotentFuturesAccountHttpAPI` 和 `ConfirmedBinanceFuturesClient.__init__` 里的账户 API 替换。只做离线检查：没有访问网络、生产环境，也没有改动源码。

## 证据

1. **只捕获 -4046**：`set_margin_type` 只捕获 `BinanceError`，并且只在 `exc.message` 是 dict、且 `code == -4046` 时才吞掉异常。此时返回原生类型 `BinanceFuturesMarginTypeResponse(code=-4046, msg=...)`，记录 `MARGIN_TYPE_UNCHANGED`。其他 `BinanceError` 会先记录 `http_status`/`binance_code`，再原样 `raise`。`TimeoutError` 等非 BinanceError 异常完全不经过这段处理，直接抛出。
2. **错误载荷确实是 dict**：已安装的 `http/client.py:221` 用 `msgspec.json.decode(response_body)` 解析出 message，再交给 `BinanceClientError`/`BinanceServerError`。所以 Binance 返回的 `{"code":-4046,"msg":...}` 到这里是 dict，判断条件能命中。
3. **原生调用方不看响应码**：`futures/execution.py:234-245` 在 `TaskGroup` 里调用 `set_margin_type`，只依赖"不抛异常"，之后打印 `Set ... margin type`，没有读取响应的 code。原生代码只在调用这里使用 margin 接口。返回 -4046 响应后，后面的 `query_futures_symbol_config` 等步骤照常执行。
4. **构造时替换是安全的**：
   - 原生的 `BinanceFuturesExecutionClient.__init__`（`futures/execution.py:129-140`）创建 `_futures_http_account`，然后作为 `account=` 传给基类；基类只做 `self._http_account = account`（`execution.py:212`）。
   - 两处构造函数都没有在别的地方保存旧对象或它的 bound method。用户流 WS 只拿 `client`/`account_type`，不拿账户 API；`_submit_order_method` 绑定的是客户端自身的方法。
   - 账户 API 自身的状态只有 `client`、`_clock`、`account_type`、`base_endpoint`、各 endpoint 对象和 decoder，没有需要迁移的会话、缓存或计数器。新子类用同一个 `self._http_client`、`self._clock`、`self._binance_account_type` 构造，两者等价。
   - 下单、撤单、改单、查单和成交查询都在运行时通过 `self._http_account` / `self._futures_http_account` 取用（`execution.py:411-1536`、`futures/execution.py:183-641`），替换后自然走新实例，而新实例只覆写了 `set_margin_type`。
   - `futures/providers.py:113` 中 InstrumentProvider 自己的账户 API 不受影响，它也不调用 margin 接口。
5. **离线回归**：`PYTHONPATH=. python scratch/verify_margin_init.py` 退出码为 0，7/7 PASS：
   - -4046 正常返回，code/msg 保留，参数透传；
   - -4047（400）、-1000（503）和 TimeoutError 都原样抛出，且是同一个异常对象；
   - 正常响应原样返回（同一对象）；
   - 真实原生 `_update_account_state` 的 TaskGroup 在 CROSS 已生效时能完成，并调用 `generate_account_state`；
   - 用真实构造函数创建的 `ConfirmedBinanceFuturesClient` 中，两个属性指向同一个 `IdempotentFuturesAccountHttpAPI` 实例。

## 非阻塞备注

- -4046 时日志里会同时出现本修复的 `MARGIN_TYPE_UNCHANGED` 和原生的 `Set X margin type to CROSS`。这符合实际状态，不影响运行。
- 原生 TaskGroup 里只要一个 symbol 出现非 -4046 的错误，整个启动仍会中止。这是有意保留的严格行为。
