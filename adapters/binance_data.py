"""补齐NT 1.230的合约深度和标记价退订；部分深度流本身即完整快照。"""
import asyncio

from nautilus_trader.adapters.binance import factories as native
from nautilus_trader.adapters.binance.common.enums import BinanceAccountType, BinanceEnvironment
from nautilus_trader.adapters.binance.futures.data import BinanceFuturesDataClient
from nautilus_trader.adapters.binance.futures.types import BinanceFuturesMarkPriceUpdate
from nautilus_trader.adapters.binance.websocket.client import BinanceWebSocketClient


class SubscriptionWebSocketClient(BinanceWebSocketClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._control_outbox = []
        self._control_flush = None
        self._control_closing = False

    # 合并同一事件循环轮次的订阅控制帧，避免集中切换合约触发交易所控制消息限流。
    async def _send(self, client_id, msg):
        if msg.get('method') not in ('SUBSCRIBE', 'UNSUBSCRIBE'):
            return await super()._send(client_id, msg)
        if self._control_closing:
            raise asyncio.CancelledError
        if len(self._control_outbox) >= 512:
            raise RuntimeError('Binance subscription control queue full')
        future = self._loop.create_future()
        self._control_outbox.append((client_id, msg, future))
        if self._control_flush is None:
            self._control_flush = self._loop.create_task(self._flush_controls())
            self._tasks.add(self._control_flush)
        await future

    async def _flush_controls(self):
        pending = []
        try:
            await asyncio.sleep(0)
            while self._control_outbox:
                pending, self._control_outbox = self._control_outbox, []
                for client_id in dict.fromkeys(item[0] for item in pending):
                    batches = []
                    for _, message, future in (item for item in pending if item[0] == client_id):
                        if batches and batches[-1][0]['method'] == message['method']:
                            batches[-1][0]['params'].extend(message['params'])
                            batches[-1][1].append(future)
                        else:
                            batches.append((dict(message, params=list(message['params'])), [future]))
                    for message, futures in batches:
                        try:
                            await super()._send(client_id, message)
                        except Exception as exc:
                            for future in futures:
                                if not future.done():
                                    future.set_exception(exc)
                        else:
                            for future in futures:
                                if not future.done():
                                    future.set_result(None)
                pending = []
        finally:
            # 断线/停机取消时唤醒所有等待方；不遗留等待中的订阅任务。
            for _, _, future in pending + self._control_outbox:
                if not future.done():
                    future.cancel()
            self._control_outbox.clear()
            self._control_flush = None

    async def disconnect(self):
        self._control_closing = True
        try:
            await super().disconnect()
        finally:
            for _, _, future in self._control_outbox:
                if not future.done():
                    future.cancel()
            self._control_outbox.clear()
            self._control_closing = False


class FuturesDataClient(BinanceFuturesDataClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        for attribute in ('_ws_client', '_ws_public_client'):
            original = getattr(self, attribute)
            setattr(self, attribute, SubscriptionWebSocketClient(
                clock=self._clock, base_url=original.url, handler=self._handle_ws_message,
                handler_reconnect=self._reconnect, loop=self._loop, proxy_url=original._proxy_url))
        self._book_subscription_locks = {}
        self._book_specs = {}

    async def _subscribe_order_book(self, command):
        iid = command.instrument_id
        lock = self._book_subscription_locks.setdefault(iid, asyncio.Lock())
        async with lock:
            speed = command.params.get('update_speed')
            spec = command.depth or 1000, 0 if speed is None else speed
            self._book_specs[iid] = spec
            try:
                await super()._subscribe_order_book(command)
            finally:
                if iid not in self._book_depths:
                    self._book_specs.pop(iid, None)

    async def _order_book_snapshot_then_deltas(self, instrument_id):
        # Binance部分深度每条均含CLEAR和完整前N档，无需另取REST快照。
        depth = self._book_depths.get(instrument_id)
        if depth in (5, 10, 20):
            return
        if depth is not None:
            await super()._order_book_snapshot_then_deltas(instrument_id)

    async def _unsubscribe_order_book_deltas(self, command):
        iid = command.instrument_id
        lock = self._book_subscription_locks.setdefault(iid, asyncio.Lock())
        async with lock:
            spec = self._book_specs.get(iid)
            if spec is None:
                return
            depth, speed = spec
            if depth in (5, 10, 20):
                await self._ws_public_client.unsubscribe_partial_book_depth(iid.symbol.value, depth, speed)
            else:
                await self._ws_public_client.unsubscribe_diff_book_depth(iid.symbol.value, speed)
            self._book_specs.pop(iid, None)
            self._book_depths.pop(iid, None)
            self._book_buffer.pop(iid, None)

    async def _unsubscribe(self, command):
        if command.data_type.type == BinanceFuturesMarkPriceUpdate:
            iid = command.data_type.metadata.get('instrument_id')
            if iid is None or iid not in self.subscribed_mark_prices():
                await self._ws_client.unsubscribe_mark_price(iid.symbol.value if iid else None, speed=1000)
            return
        await super()._unsubscribe(command)


class DataClientFactory(native.BinanceLiveDataClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        if not config.account_type.is_futures:
            return native.BinanceLiveDataClientFactory.create(loop, name, config, msgbus, cache, clock)
        environment = native._resolve_environment(config.environment)
        client = native.get_cached_binance_http_client(
            clock=clock, account_type=config.account_type, api_key=config.api_key,
            api_secret=config.api_secret, key_type=config.key_type,
            base_url=config.base_url_http, environment=environment,
            is_us=config.us, proxy_url=config.proxy_url,
        )
        provider = native.get_cached_binance_futures_instrument_provider(
            client=client, clock=clock, account_type=config.account_type,
            config=config.instrument_provider, venue=config.venue,
        )
        market_url = config.base_url_ws or native.get_ws_base_url(
            account_type=config.account_type, environment=environment, is_us=config.us)
        public_url = config.base_url_ws or native.get_ws_public_base_url(
            account_type=config.account_type, environment=environment, is_us=config.us)
        if (config.base_url_ws is not None and environment == BinanceEnvironment.LIVE
                and config.account_type == BinanceAccountType.USDT_FUTURES):
            market_url = native.get_usdm_ws_route_base_url(config.base_url_ws, 'market')
            public_url = native.get_usdm_ws_route_base_url(config.base_url_ws, 'public')
        return FuturesDataClient(
            loop=loop, client=client, msgbus=msgbus, cache=cache, clock=clock,
            instrument_provider=provider, account_type=config.account_type,
            base_url_ws=market_url, base_url_ws_public=public_url, name=name, config=config,
        )
