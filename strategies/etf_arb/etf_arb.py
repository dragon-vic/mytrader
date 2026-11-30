from __future__ import annotations

import json
import math
import queue
import threading
from collections import deque
from dataclasses import asdict, dataclass, field
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from nautilus_trader.adapters.binance.futures.types import BinanceFuturesMarkPriceUpdate
from nautilus_trader.model.data import Bar, BarType, CustomData, DataType
from nautilus_trader.model.enums import BookType, OrderSide, TimeInForce
from nautilus_trader.model.identifiers import ClientId, ClientOrderId
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.actor import Actor
from adapters.binance import market_order_limits, market_order_price_band
from adapters.binance_execution import is_market_price_rejection
from adapters.binance_account import NativeAccountWorker
from utils.constants import LOCAL_TZ, NODE_STOP_TOPIC
from utils.live_control import NodeStopRequest
from utils.wecom import WeComNotifier
from utils.live_strategy import LiveStrategy, guarded_callback
from utils.execution import OrderCheck, OrderResolution, margin_with_fees, retry_delay_ns, submit_order_batch

from .baseline import Baseline, DAY, FairValue, HOUR, MINUTE, MarketCalendar
from .config import EtfArbConfig, PairConfig
from .market import Market, entry_gap, exit_gap, sweep
from .pair_control import ACTIONS, serve as serve_pair_control
from utils.runtime_lock import RuntimeLock
from .recorder import EventRecorder
from .close_reference import read_cache, refresh as refresh_references
from utils.state import read_state, write_state
from .capital import CapitalState, account_capital, account_fill, capital_headroom, external_risk, portfolio_risk
from .special_events import VenueMonitor, load_events, specification
from .subscription_focus import RETAIN_GAP, STREAMS, SubscriptionFocus, plan as focus_plan

ENTRY_MARK_MAX_AGE_NS = 2_500_000_000


class AccountSnapshotBehindFills(RuntimeError):
    pass


@dataclass
class Stage:
    pair: str
    side: int
    fair: FairValue
    started_ns: int
    close_ns: int
    budget: float
    batches: int = 0
    phase: str = 'opening'
    quantities: list[float] = field(default_factory=lambda: [0., 0.])
    exit_reason: str = ''
    exit_started_ns: int = 0
    repair_deadline_ns: int = 0
    next_attempt_ns: int = 0
    pause_after_exit: bool = False
    available_at_start: float = 0.
    capital_checked_ns: int = 0
    average_prices: list[float] = field(default_factory=lambda: [0., 0.])
    realized_pnl: float = 0.
    fees: float = 0.
    reconciled_epoch_ns: int = 0
    native_limits: list[float | None] = field(default_factory=lambda: [None, None])
    adding_error: str = ''
    wait_reason: str = ''
    native_leverages: list[float] = field(default_factory=lambda: [1., 1.])
    hedge_slope: float = 0.
    entry_confirmed: bool = False
    open_notified: bool = False
    exit_notified: bool = False
    estimated_fees: bool = False
    entry_progress_notified: int = 0
    exit_failures: int = 0
    last_failed_exit_batch: str = ''
    entry_batch_origin: list[float] | None = None
    exit_candidate_ns: int = 0

    def __post_init__(self):
        if not self.hedge_slope:
            self.hedge_slope = self.fair.slope


@dataclass
class Pending(OrderCheck):
    pair: str
    instrument: str
    leg: int
    quantity: float
    sent_ns: int
    action: str
    filled: float = 0.
    terminal: bool = False
    expected_price: float | None = None
    reserved_margin: float = 0.
    reserved_notional: float = 0.
    batch_id: str = ''
    unresolved: bool = False
    alerted: bool = False
    band_touch_ns: int = 0
    ws_terminal_conflict: bool = False
    venue_terminal_seen: bool = False


@dataclass
class ExecutionRetry:
    reset_ns: int
    failures: int = 0
    recovering: bool = False
    recovery_failures: int = 0
    next_attempt_ns: int = 0
    last_failed_batch: str = ''
    halted: bool = False
    band_rejected_at: dict[str, int] = field(default_factory=dict)
    rollback_entry: bool = False
    price_band_only: bool = False
    price_band_hits: dict[str, int] = field(default_factory=dict)
    price_band_side: int = 0


@dataclass
class ExecutionPlan:
    quantities: list[float]
    expected_prices: list[float]
    observed_gap: float
    expected_gap: float
    requested_gross: float
    expected_gross: float


class EtfArbStrategy(LiveStrategy):
    def __init__(self, config: EtfArbConfig):
        super().__init__(config)
        self.pairs = {p.name: p for p in config.pairs}
        self.confirmation_ns = {p.name: (p.confirmation_ms or config.confirmation_ms) * 1_000_000 for p in config.pairs}
        self.by_instrument = {}
        for pair in config.pairs:
            for instrument in (pair.etf, pair.underlying):
                self.by_instrument.setdefault(instrument, []).append(pair.name)
        self.markets = {iid: Market(iid) for iid in self.by_instrument}
        self.market_revisions = {iid: 0 for iid in self.markets}
        self.entry_market_barrier = None
        self.market_price_bands = {}
        self.buffered_price_bands = {}
        self.entry_price_wait = {}
        self.batch_awaiting_completion = False
        self.instruments = {}
        self.market_limits = {}
        self.baselines = {}
        self.fair_cache = {}
        self.calendar = None
        self.stages: dict[str, Stage] = {}
        self.executing_pair: str | None = None
        self.orders: dict[str, Pending] = {}
        self.ws_order_terminals: dict[str, OrderResolution] = {}
        self.entry_band_orders = {}
        self.confirmations: dict[str, tuple[int, FairValue, int]] = {}
        self.confirmed: set[str] = set()
        self.capital_state: CapitalState | None = None
        self.realized_pnl = 0.
        self.fees = 0.
        self.execution_revision = 0
        self.capital_request_revision = 0
        self.capital_event_pair = None
        self.paused: set[str] = set()
        self.execution_retries: dict[str, ExecutionRetry] = {}
        self.ready = False
        self.dispatching = False
        self.stopping = False
        self.exiting = False
        self.state_path = Path(config.state_path)
        self.audit = None
        self.notifier = None
        self.notification_error = None
        self.runtime_lock = None
        self.pair_control = None
        self.state_failed = False
        self.startup_failed = False
        self.startup_complete = False
        self.audit_failed = False
        self.fault_reason = ''
        self.node_stop_requested = False
        self.owner_thread = None
        self.event_loop = None
        self.driving = False
        self.seen_fills = set()
        self.bars: dict = {iid: {} for iid in self.markets}
        self.bootstrap_remaining = set()
        self.bootstrap_requested = {}
        self.bootstrap_active = None
        self.bootstrap_next_ns = 0
        self.segment_minute = -1
        self.segment_now = None
        self.blocked_minute = -1
        self.calendar_blocked = True
        self.data_client = ClientId(config.data_client)
        self.exec_client = ClientId(config.exec_client)
        self.stats = {'quotes': 0, 'depth': 0, 'confirmations': 0, 'stages': 0, 'batches': 0}
        self.funding_mailbox = queue.SimpleQueue()
        self.background_stop = threading.Event()
        self.background_worker = None
        self.reference_worker = None
        self.reference_mailbox = queue.SimpleQueue()
        self.reference_errors = {}
        self.started_ns = 0
        self.last_health_ns = 0
        self.quote_ages_ms = deque(maxlen=4096)
        self.recorder = None
        self.capture_above = {name: False for name in self.pairs}
        self.last_capture_state_ns = 0
        self.capture_issue = None
        self.last_capture_issue_ns = 0
        self.capital_reader = None
        self.capital_token = 0
        self.capital_requested_ns = 0
        self.capital_retry_ns = 0
        self.capital_inflight = False
        self.capital_snapshot = None
        self.last_capital_snapshot = None
        self.capital_error = None
        self.capital_purpose = 'new_stage'
        self.venue_monitor = None
        self.venue_checked_ns = 0
        self.venue_error = None
        self.venue_rows = {}
        self.venue_specs_match = {}
        self.venue_recovered_ns = {}
        self.events = ()
        self.pair_epochs = {name: 0 for name in self.pairs}
        # 外部持仓/挂单隔离独立于人工及重试暂停；键为合约字符串。
        self.external: dict[str, dict] = {}
        self.external_pairs: set[str] = set()
        self.external_positions = {}
        self.external_checked_ns = 0
        self.capital_refresh_due_ns = 0
        self.capital_stale_retries = 0
        self.instrument_keys = {str(iid): iid for iid in self.markets}
        self.stop_requested = False
        self.focus = SubscriptionFocus(config.entry_gap)
        self.focus_floor_ns = {}
        self.focus_prior = {}
        self.focus_restoring = False
        self.focus_deferred = None

    def on_start(self):
        self.bind_owner()
        try:
            self._start_strategy()
            self.startup_complete = True
            self._save()
            if self.event_loop is not None:
                self.pair_control = self.event_loop.create_task(
                    serve_pair_control(self.state_path, self.started_ns, self._apply_pair_control, self.log))
        except Exception as exc:
            self.startup_failed = True
            self.fault_reason = f'startup_failed:{type(exc).__name__}:{exc}'
            self.stopping = True
            self.background_stop.set()
            self.log.exception('ETF startup failed', exc)
            self._record('startup_failed', reason=self.fault_reason)
            self._close_resources()
            # 让NT先完成STARTING状态，再按协议停止，保留原始检查点供排查。
            if self.event_loop is not None:
                self.event_loop.call_soon(self._abort_startup)
            else:
                self.clock.set_time_alert_ns('etf.startup_abort', self.clock.timestamp_ns() + 1,
                                             callback=self._abort_startup)

    def _abort_startup(self, _event=None):
        self._assert_thread()
        Actor.stop(self)
        self._request_node_stop()

    def _start_strategy(self):
        now = self.clock.timestamp_ns()
        self.started_ns = now
        self.calendar = MarketCalendar(now)
        self.baselines = {p.name: Baseline(p.multiple, self.calendar, self.config) for p in self.pairs.values()}
        self.buffered_price_bands.clear()
        for iid in self.markets:
            instrument = self.cache.instrument(iid)
            if instrument is None:
                raise RuntimeError(f'missing instrument {iid}')
            self.instruments[iid] = instrument
            self.market_limits[iid] = market_order_limits(instrument)
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.runtime_lock = RuntimeLock(self.state_path.with_suffix('.lock'))
        self.audit = Path(self.config.audit_path).open('a', encoding='utf-8', buffering=1)
        if self.config.wecom_notifications and isinstance(self.clock, LiveClock):
            try:
                self.notifier = WeComNotifier(Path(self.config.audit_path).parent / 'wecom_deliveries.jsonl')
            except Exception as exc:
                self.notification_error = f'start:{type(exc).__name__}'
                self.log.error(f'WeCom notification startup failed error={type(exc).__name__}')
        self.recorder = EventRecorder(Path(self.config.audit_path).parent / 'capture', self.markets, self.config,
                                      {'strategy_config': json.loads(self.config.json()),
                                       'strategy_id': str(self.id), 'source': 'NT strategy callbacks',
                                       'instruments': {str(i): {'price_increment': str(v.price_increment),
                                                               'size_increment': str(v.size_increment),
                                                               'min_quantity': str(v.min_quantity),
                                                               'min_notional': str(v.min_notional)}
                                                       for i, v in self.instruments.items()},
                                       'price_encoding': 'float64; instrument precision in exchange specification'})
        self._recover()
        self.msgbus.subscribe(f'events.order_resolution.{self.id}', self._receive_order_resolution)
        self.msgbus.subscribe(f'events.order_ws_terminal.{self.id}', self._receive_ws_terminal)
        symbols = [self._symbol(iid) for iid in self.markets]
        events = load_events(self.config.special_events_path, symbols)
        self._validate_events(events, now)
        self.events = events
        self._reset_event_baselines(now)
        self._save()
        if self.config.bootstrap:
            self._apply_references(read_cache(self.config.reference_path))
        self.capital_reader = NativeAccountWorker(self._capital_wakeup)
        self.capital_reader.worker.start()
        self.venue_monitor = VenueMonitor(self.config.special_events_path, symbols,
                                           self.config.venue_poll_seconds)
        self.venue_monitor.worker.start()
        self.bootstrap_remaining = set(self.markets) if self.config.bootstrap else set()
        for iid in self.markets:
            self._subscribe_market(iid)
            bar_type = BarType.from_str(f'{iid}-1-MINUTE-LAST-EXTERNAL')
            self.subscribe_bars(bar_type, client_id=self.data_client)
        self._pump_bootstrap(now)
        self.ready = not self.bootstrap_remaining
        if self.config.bootstrap:
            self.background_worker = threading.Thread(target=self._funding_history, name='etf-funding-history', daemon=True)
            self.background_worker.start()
            self.reference_worker = threading.Thread(target=self._reference_history, name='etf-close-reference', daemon=True)
            self.reference_worker.start()
        self.clock.set_timer_ns('etf.watchdog', self.config.watchdog_ms * 1_000_000, now, 0,
                                callback=self._timer_event)
        self._record('started', pairs=list(self.pairs), recovered=list(self.stages))

    # Rust LiveClock在线程池触发，先回到NT事件循环再访问状态。
    def _timer_event(self, event):
        if self.stopping:
            return
        self.dispatch_to_owner(self._handle_timer, event)

    def _handle_timer(self, event):
        self._assert_thread()
        if self.stopping:
            return
        try:
            if event.name == 'etf.watchdog':
                self._watchdog(event)
            elif event.name.startswith('etf.exit_confirm.'):
                name, _, token = event.name.removeprefix('etf.exit_confirm.').rpartition('.')
                stage = self.stages.get(name)
                if stage and token == str(stage.exit_candidate_ns):
                    self._drive()
            else:
                name, _, token = event.name.removeprefix('etf.confirm.').rpartition('.')
                candidate = self.confirmations.get(name)
                if candidate and token == str(candidate[2]):
                    self._confirm(name)
        except Exception as exc:
            self.log.exception('ETF timer callback failed', exc)
            self._fail_strategy(f'timer_error:{type(exc).__name__}')

    def _fail_strategy(self, reason):
        self._assert_thread()
        if not self.fault_reason:
            self.fault_reason = reason
            self.confirmations.clear()
            self.confirmed.clear()
            self._record('strategy_fault', reason=reason)
        if self.stopping:
            return
        if self.stages:
            for stage in list(self.stages.values()):
                self._exit(stage, reason, pause=True)
            self._drive()
        else:
            self._request_node_stop()

    def on_callback_error(self, name, error):
        try:
            self._fail_strategy(f'callback_error:{name}:{type(error).__name__}')
        except Exception as exc:
            self.log.exception('ETF fault cleanup requires manual review', exc)
            self._request_node_stop()

    def _request_node_stop(self):
        if self.node_stop_requested:
            return
        self.node_stop_requested = True
        self._record('node_stop_requested', reason=self.fault_reason)
        self.msgbus.publish(NODE_STOP_TOPIC, NodeStopRequest(source='etf_arb', reason=self.fault_reason))

    def _apply_references(self, snapshot):
        self.reference_errors = snapshot.get('errors', {})
        for name, data in snapshot.get('pairs', {}).items():
            if name in self.baselines:
                epoch = self.pair_epochs[name]
                rows = [r for r in data['rows'] if self._reference_after(r, epoch)]
                self.baselines[name].set_references(rows, data['checked_ns'])

    def _reference_after(self, row, epoch):
        if not epoch:
            return True
        import pandas as pd
        session = self.calendar.days.get(pd.Timestamp(row['date']).date())
        return session is not None and session[0] >= epoch

    def _symbol(self, iid):
        return str(iid.symbol).removesuffix('-PERP')

    def _capital_wakeup(self):
        if not self.stopping:
            self.dispatch_to_owner(self._receive_capital)

    def _request_capital(self, now, purpose='new_stage', pair=None):
        if self.capital_inflight or now < self.capital_retry_ns:
            return
        if (purpose == 'new_stage' and self.capital_snapshot is not None and
                now - self.capital_requested_ns < self.config.capital_timeout_ms * 1_000_000):
            return
        if not self.capital_reader.worker.is_alive():
            raise RuntimeError('native capital worker stopped')
        self.capital_token += 1
        self.capital_snapshot = None
        self.capital_inflight = True
        self.capital_requested_ns = now
        self.capital_purpose = purpose
        self.capital_event_pair = pair
        self.capital_request_revision = self.execution_revision
        self.capital_refresh_due_ns = 0
        self.capital_reader.request(self.capital_token)
        self._record('capital_requested', token=self.capital_token, purpose=purpose)

    def _receive_capital(self):
        self._assert_thread()
        if self.stopping or self.capital_reader is None:
            return
        while not self.capital_reader.results.empty():
            token, snapshot, error = self.capital_reader.results.get_nowait()
            if token != self.capital_token:
                continue
            if (error is None and self.capital_purpose == 'new_stage' and
                    self.clock.timestamp_ns() - self.capital_requested_ns >= self.config.capital_timeout_ms * 1_000_000):
                snapshot, error = None, 'capital_read_timeout'
            self.capital_inflight = False
            if error is None:
                missing = [self._symbol(iid) for iid in self.markets
                           if self._symbol(iid) not in snapshot.positions or self._symbol(iid) not in snapshot.configs]
                if missing:
                    error = 'native_account_symbols_missing:' + ','.join(missing)
            if error:
                snapshot = None
            if error is None:
                # 读取期间有本策略提交、成交或在途单时，快照可能早于本地记账，整份丢弃后重读。
                if self._pending() or self.execution_revision != self.capital_request_revision:
                    self.capital_snapshot = None
                    self._record('capital_snapshot_discarded', reason='orders_or_positions_changed_during_read',
                                 purpose=self.capital_purpose)
                    continue
                try:
                    owned_changed = self._reconcile_external(snapshot)
                    self.capital_stale_retries = 0
                    error = self._update_capital(snapshot, owned_changed)
                except AccountSnapshotBehindFills as exc:
                    self.capital_state = self.capital_snapshot = None
                    self.capital_error = 'native_account_behind_fills'
                    self.capital_stale_retries += 1
                    delay = 100_000_000 if self.capital_stale_retries <= 5 else 5_000_000_000
                    self.capital_refresh_due_ns = self.clock.timestamp_ns() + delay
                    self.capital_retry_ns = self.capital_refresh_due_ns
                    self._record('capital_snapshot_discarded', reason=self.capital_error,
                                 instruments=str(exc), retry_ns=self.capital_refresh_due_ns,
                                 attempts=self.capital_stale_retries)
                    continue
                except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
                    self.capital_state = None
                    error = f'native_account_invalid:{type(exc).__name__}'
                if error:
                    snapshot = None
            self.capital_snapshot, self.capital_error = snapshot, error
            if error:
                self.capital_retry_ns = self.clock.timestamp_ns() + 5_000_000_000
                self._record('capital_error', reason=error, token=token)
            else:
                self.last_capital_snapshot = snapshot
                self._record('capital_updated', token=token, available=snapshot.available, wallet=snapshot.wallet,
                             requested_ns=snapshot.requested_ns, received_ns=snapshot.received_ns)
                stage = self.stages.get(self.capital_event_pair)
                if self.capital_purpose != 'new_stage':
                    self.capital_snapshot = None
                if self.capital_purpose == 'event_reconciliation' and stage and not self._pending():
                    if self._has_shared_position(stage.pair):
                        self._pause_pair(stage.pair, 'shared_event_position_review_required')
                        stage.adding_error = 'shared_event_position_review_required'
                        self.capital_retry_ns = self.clock.timestamp_ns() + 30_000_000_000
                        self._save()
                        continue
                    # 单位重建后的账户净仓无法拆分本阶段与外部数量，不猜测归属。
                    if any(str(iid) in self.external for iid in self._ids(stage.pair)):
                        self._pause_pair(stage.pair, 'external_event_position_review_required')
                        stage.adding_error = 'external_event_position_review_required'
                        self.capital_retry_ns = self.clock.timestamp_ns() + 30_000_000_000
                        self._save()
                        continue
                    positions = [snapshot.positions.get(self._symbol(iid), {}) for iid in self._ids(stage.pair)]
                    if not any(float(p.get('openOrderInitialMargin', 0)) for p in positions):
                        quantities = [float(p.get('positionAmt', 0)) - self._instrument_quantity(iid, excluding=stage.pair)
                                      for p, iid in zip(positions, self._ids(stage.pair))]
                        cached = self._position_quantities(stage.pair)
                        if any(abs(actual - local) >= float(self.instruments[iid].size_increment) / 2
                               for actual, local, iid in zip(quantities, cached, self._ids(stage.pair))):
                            stage.adding_error = 'event_position_cache_reconciliation_required'
                            self.capital_retry_ns = self.clock.timestamp_ns() + 30_000_000_000
                            self._record('event_position_mismatch', pair=stage.pair, native=quantities, cached=cached)
                            self._save()
                            continue
                        stage.quantities = quantities
                        stage.average_prices = [float(p.get('entryPrice', 0)) for p in positions]
                        stage.reconciled_epoch_ns = self.pair_epochs[stage.pair]
                        self._record('event_positions_reconciled', pair=stage.pair,
                                     quantities=stage.quantities, epoch_ns=stage.reconciled_epoch_ns)
                        self._save()
                        self.capital_snapshot = None
                        self._drive()
        now = self.clock.timestamp_ns()
        for name, (_, _, triggered) in list(self.confirmations.items()):
            if name not in self.confirmed and now - triggered >= self.confirmation_ns[name]:
                self._confirm(name)
        self._drive()

    def _update_capital(self, snapshot, owned_changed):
        if owned_changed:
            # 已有阶段的合约出现外部变化时，本轮快照只用于隔离，下轮按已登记外部数量计资金。
            return 'external_exposure_changed_on_owned_instrument'
        if any(self.pair_epochs[s.pair] > s.reconciled_epoch_ns for s in self.stages.values()):
            return 'event_position_reconciliation_pending' if self.capital_purpose == 'new_stage' else None
        pnl, margin, _ = portfolio_risk(self.stages, self.markets, self.pairs)
        owned = {iid for stage in self.stages.values() for iid in self._ids(stage.pair)}
        cash, value, fixed_margin, fixed_gross = account_capital(
            snapshot, {self._symbol(iid): iid for iid in self.markets}, owned, margin,
            self.external_positions, self.markets)
        if not math.isfinite(pnl + margin + cash + value):
            return 'capital_market_price_unavailable'
        self.capital_state = CapitalState(cash, pnl, self.realized_pnl, self.fees, snapshot.received_ns,
                                          value, fixed_margin, fixed_gross)
        return None

    # 稳定快照中账户净仓减去全部阶段虚拟数量即外部数量，挂单保证金和外来缓存订单视为外部挂单。
    def _reconcile_external(self, snapshot):
        now = self.clock.timestamp_ns()
        owned = {iid for stage in self.stages.values() for iid in self._ids(stage.pair)}
        waiting = {iid for stage in self.stages.values() if self.pair_epochs[stage.pair] > stage.reconciled_epoch_ns
                   for iid in self._ids(stage.pair)}
        updates, behind = [], []

        def validate(row, leverage):
            amount = Decimal(str(row['positionAmt']))
            if (not amount.is_finite() or not math.isfinite(float(amount))
                    or not math.isfinite(leverage) or leverage <= 0):
                raise ValueError('invalid native external quantity or leverage')
            for field in ('initialMargin', 'openOrderInitialMargin', 'unrealizedProfit', 'notional', 'entryPrice'):
                if not math.isfinite(float(row.get(field) or 0)):
                    raise ValueError(f'invalid native external {field}')
            return amount

        # 先校验整份更新，坏行不能使外部记录、派生暂停集合和资金账处于不同版本。
        for iid in self.markets:
            if iid in waiting:
                continue
            symbol = self._symbol(iid)
            row = snapshot.positions[symbol]
            leverage = float(snapshot.configs[symbol]['leverage'])
            amount = validate(row, leverage)
            quantity = float(amount - Decimal(str(self._instrument_quantity(iid))))
            if not math.isfinite(quantity):
                raise ValueError('invalid native external quantity difference')
            stamp = int(row.get('updateTime') or 0)
            last_fill_ms = self.markets[iid].last_fill_ns // 1_000_000
            if (stamp and last_fill_ms and stamp < last_fill_ms
                    and abs(quantity - self._external_quantity(iid)) >= float(self.instruments[iid].size_increment) / 2):
                behind.append(str(iid))
            orders = float(row.get('openOrderInitialMargin') or 0) > 0 or bool(self._foreign_orders(iid))
            updates.append((str(iid), quantity, orders, row, leverage))
        for key, record in list(self.external.items()):
            row = None if key in self.instrument_keys else snapshot.positions.get(record['symbol'])
            if row is not None:
                leverage = float(snapshot.configs[record['symbol']]['leverage'])
                amount = validate(row, leverage)
                updates.append((key, float(amount), float(row.get('openOrderInitialMargin') or 0) > 0, row, leverage))
        if behind:
            raise AccountSnapshotBehindFills(','.join(behind))
        changed = owned_changed = False
        self.external_checked_ns = now
        for key, quantity, orders, row, leverage in updates:
            delta = self._update_external(key, quantity, orders, 'native_account', now, row, leverage)
            changed |= delta
            owned_changed |= delta and self.instrument_keys.get(key) in owned
        if changed:
            # 外部数量改变后，旧市值基数不能继续用于盈亏差分，重建前保留退出能力。
            self.capital_state = None
            self._external_changed()
        return owned_changed

    def _update_external(self, key, quantity, orders, source, now, row=None, leverage=0.):
        iid = self.instrument_keys.get(key)
        half = float(self.instruments[iid].size_increment) / 2 if iid in self.instruments else 1e-12
        if not math.isfinite(quantity):
            raise ValueError('invalid external quantity')
        quantity = quantity if abs(quantity) >= half else 0.
        old = self.external.get(key)
        if not quantity and not orders:
            if old is None:
                return False
            self.external.pop(key)
            self._record('external_position_released', instrument=key, previous=old, source=source)
            return True
        symbol = self._symbol(iid) if iid else key.split('.')[0].removesuffix('-PERP')
        if not leverage:
            leverage = (old or {}).get('leverage') or self.config.account_leverage_overrides.get(
                symbol, self.config.account_leverage)
        record = {'symbol': symbol, 'quantity': quantity, 'open_orders': bool(orders),
                  'reason': 'position_and_open_orders' if quantity and orders else 'position' if quantity else 'open_orders',
                  'source': source, 'detected_ns': old['detected_ns'] if old else now, 'updated_ns': now,
                  'configured': iid is not None, 'leverage': float(leverage)}
        if row is not None:
            # 账户字段为该合约净仓口径；与本策略阶段重叠时包含本策略数量。
            record.update({f'account_{name}': float(row.get(native) or 0) for name, native in (
                ('position_amt', 'positionAmt'), ('initial_margin', 'initialMargin'),
                ('open_order_margin', 'openOrderInitialMargin'), ('unrealized_pnl', 'unrealizedProfit'),
                ('notional', 'notional'), ('entry_price', 'entryPrice'))})
        elif old:
            record.update({k: v for k, v in old.items() if k.startswith('account_')})
        material = (old is None or abs(old['quantity'] - quantity) >= half or old['open_orders'] != record['open_orders']
                    or old.get('leverage') != record['leverage'])
        self.external[key] = record
        if material:
            self._record('external_position_detected' if old is None else 'external_position_changed',
                         instrument=key, quantity=quantity, open_orders=record['open_orders'], source=source,
                         previous=old['quantity'] if old else None)
        return material

    def _external_changed(self):
        self.external_positions = {self.instrument_keys[key]: (record['quantity'], record['leverage'])
                                   for key, record in self.external.items()
                                   if key in self.instrument_keys and record['quantity']}
        pairs = {name for key in self.external if key in self.instrument_keys
                 for name in self.by_instrument[self.instrument_keys[key]]}
        added, removed = sorted(pairs - self.external_pairs), sorted(self.external_pairs - pairs)
        self.external_pairs = pairs
        self._focus_protect(pairs, 'external_exposure')
        for name in added:
            self._drop_entry_confirmation(name)
            stage = self.stages.get(name)
            if stage:
                stage.entry_confirmed = False
            self._record('pair_external_paused', pair=name,
                         instruments=[str(i) for i in self._ids(name) if str(i) in self.external])
        for name in removed:
            self._record('pair_external_released', pair=name, manual_paused=name in self.paused)
        if (added or removed) and self.notifier:
            lines = ['ETF套利 · 外部持仓隔离']
            lines += [f'{record["symbol"]} 外部数量 {record["quantity"]:.8g}' + (' 有挂单' if record['open_orders'] else '')
                      for record in self.external.values()]
            if added:
                lines.append(f'暂停组合 {",".join(added)}')
            if removed:
                lines.append(f'解除外部暂停 {",".join(removed)}')
            lines.append('外部仓位不平不撤；平仓且无挂单后自动解除，人工暂停保持。')
            try:
                self.notifier.send(f'{self.id}:external:{self.clock.timestamp_ns()}', '\n'.join(lines))
            except Exception as exc:
                self.notification_error = f'external:{type(exc).__name__}'
                self.log.error(f'WeCom external notification failed error={type(exc).__name__}')
        self._save()

    def _foreign_orders(self, iid):
        return [o for o in self.cache.orders_open(instrument_id=iid) + self.cache.orders_inflight(instrument_id=iid)
                if str(o.client_order_id) not in self.orders]

    def _external_quantity(self, iid):
        record = self.external.get(str(iid))
        return record['quantity'] if record else 0.

    def _is_paused(self, name):
        return name in self.paused or name in self.external_pairs

    # NT缓存可能包含或不含外部数量，两种口径之一一致即可。
    def _unexplained(self, iid, residual):
        half = float(self.instruments[iid].size_increment) / 2
        return abs(residual) >= half and abs(residual - self._external_quantity(iid)) >= half

    def _external_only_residual(self):
        """本策略缓存中剩余的仓位和挂单全部属于已隔离外部敞口。"""
        nets = {}
        for position in self.cache.positions_open(strategy_id=self.id):
            nets[position.instrument_id] = nets.get(position.instrument_id, Decimal(0)) + position.signed_decimal_qty()
        orders = self.cache.orders_open(strategy_id=self.id) + self.cache.orders_inflight(strategy_id=self.id)
        if not nets and not orders:
            return False
        for iid, net in nets.items():
            if iid not in self.instruments or str(iid) not in self.external:
                return False
            half = float(self.instruments[iid].size_increment) / 2
            if abs(net) >= half and abs(float(net) - self._external_quantity(iid)) >= half:
                return False
        return all(str(o.client_order_id) not in self.orders and str(o.instrument_id) in self.external for o in orders)

    @staticmethod
    def _load_external(data):
        if not isinstance(data, dict):
            raise RuntimeError('invalid external isolation checkpoint')
        loaded = {}
        for key, record in data.items():
            quantity = record.get('quantity') if isinstance(record, dict) else None
            if (not isinstance(key, str) or type(quantity) not in (int, float) or not math.isfinite(quantity)
                    or type(record.get('open_orders')) is not bool or not isinstance(record.get('symbol'), str)
                    or not isinstance(record.get('reason'), str) or type(record.get('detected_ns')) is not int
                    or type(record.get('leverage')) not in (int, float)
                    or not math.isfinite(record['leverage']) or not record['leverage'] > 0):
                raise RuntimeError(f'invalid external isolation checkpoint: {key}')
            loaded[key] = dict(record, quantity=float(quantity), leverage=float(record['leverage']))
        return loaded

    def _external_status(self):
        value, margin, gross = external_risk(self.external_positions, self.markets)
        return {'instruments': self.external, 'paused_pairs': sorted(self.external_pairs),
                'checked_ns': self.external_checked_ns or None,
                'live_margin': margin if math.isfinite(margin) else None,
                'live_gross': gross if math.isfinite(gross) else None,
                'fixed_margin': self.capital_state.external_margin if self.capital_state else None,
                'fixed_gross': self.capital_state.external_gross if self.capital_state else None,
                'release_policy': 'auto_on_stable_native_flat_and_no_open_orders'}

    def _available_capital(self):
        return self._capital_headroom()[0]

    def _capital_headroom(self):
        return capital_headroom(self.capital_state, self.stages, self.orders, self.markets, self.pairs,
                                self.realized_pnl, self.fees, float(self.config.capital_fraction),
                                float(self.config.gross_leverage), self.external_positions)

    def _capital_status(self, now):
        latest = self.last_capital_snapshot
        stamp = self.capital_state.checked_ns if self.capital_state else None
        return {'source': 'Binance REST /fapi/v2/account USDT availableBalance',
                'checked_ns': stamp, 'age_seconds': (now - stamp) / 1e9 if stamp else None,
                'stage_available_at_start': {name: s.available_at_start for name, s in self.stages.items()},
                'available_at_check': latest.available if latest else None,
                'local_headroom': self._available_capital() if self.capital_state else None, 'inflight': self.capital_inflight,
                'worker_alive': self.capital_reader.worker.is_alive() if self.capital_reader else False,
                'error': self.capital_error, 'refresh_policy': 'new_stage_and_venue_poll_external_reconciliation',
                'external_checked_ns': self.external_checked_ns or None,
                'realized_pnl': self.realized_pnl, 'fees': self.fees}

    def _validate_events(self, events, now):
        new = {e.id: e for e in events}
        for event in self.events:
            if event.block_ns > now:
                continue
            replacement = new.get(event.id)
            if (replacement is None or replacement.block_ns != event.block_ns or replacement.symbols != event.symbols or
                    replacement.flatten_ns != event.flatten_ns or
                    (event.reset_ns is not None and replacement.reset_ns != event.reset_ns)):
                raise ValueError('active_event_removed_or_rewritten')

    def _reset_event_baselines(self, now):
        for name, pair in self.pairs.items():
            symbols = {self._symbol(i) for i in self._ids(name)}
            epoch = max([self.pair_epochs[name]] + [e.reset_ns for e in self.events
                        if e.reset_ns is not None and now >= e.reset_ns and symbols.intersection(e.symbols)])
            if epoch > self.pair_epochs[name]:
                self.pair_epochs[name] = epoch
                self.baselines[name] = Baseline(pair.multiple, self.calendar, self.config)
                self.confirmations.pop(name, None)
                self.confirmed.discard(name)
                self._record('event_baseline_reset', pair=name, epoch_ns=epoch)
                self._save()

    def _venue_reason(self, name, now):
        if self.venue_error or not self.venue_checked_ns or not 0 <= now - self.venue_checked_ns <= self.config.venue_max_age_seconds * 1_000_000_000:
            return 'venue_status_unavailable'
        for iid in self._ids(name):
            symbol = self._symbol(iid)
            row = self.venue_rows[symbol]
            if row['status'] != 'TRADING':
                return f'venue_status:{symbol}:{row["status"]}'
            if not self.venue_specs_match.get(symbol, False):
                return f'venue_spec_changed:{symbol}'
            delivery = int(row['deliveryDate']) * 1_000_000
            if now >= delivery - self.config.close_block_minutes * MINUTE:
                return f'venue_delivery:{symbol}'
            recovered = self.venue_recovered_ns.get(symbol, 0)
            if recovered and (now - recovered < 5_000_000_000 or self.markets[iid].quote_ns <= recovered):
                return f'venue_recovering:{symbol}'
        anchor = self.baselines[name].anchor
        epoch = self.pair_epochs[name]
        anchor_ns = anchor[0] if anchor and anchor[0] >= epoch + self.config.anchor_window_minutes * MINUTE else None
        return next((reason for event in self.events
                     if now >= event.block_ns and (reason := event.reason([self._symbol(i) for i in self._ids(name)], now,
                                                 anchor_ns))), None)

    def _poll_venue(self, now):
        if self.venue_monitor:
            while not self.venue_monitor.results.empty():
                checked, events, rows, error = self.venue_monitor.results.get_nowait()
                if error:
                    if error != self.venue_error:
                        self._record('venue_error', reason=error)
                    self.venue_error = error
                    continue
                try:
                    self._validate_events(events, now)
                except ValueError as exc:
                    self.venue_error = str(exc)
                    continue
                for symbol, row in rows.items():
                    before = self.venue_rows.get(symbol)
                    if before and before['status'] != 'TRADING' and row['status'] == 'TRADING':
                        self.venue_recovered_ns[symbol] = now
                    if before is None or row['status'] != before['status'] or specification(row) != specification(before):
                        self._record('venue_changed', symbol=symbol, status=row['status'], specification=specification(row))
                self.venue_specs_match = {self._symbol(iid): specification(rows[self._symbol(iid)]) == specification(instrument.info)
                                          for iid, instrument in self.instruments.items()}
                for iid in self.markets:
                    try:
                        bounds = market_order_price_band(rows[self._symbol(iid)])
                        if bounds != self.market_price_bands.get(iid):
                            self.market_price_bands[iid] = bounds
                            self._record('entry_price_band_changed', instrument=str(iid),
                                         sell_multiplier=bounds[0], buy_multiplier=bounds[1])
                    except (KeyError, TypeError, ValueError):
                        if self.market_price_bands.pop(iid, None) is not None or not self.venue_checked_ns:
                            self._record('entry_price_band_unavailable', instrument=str(iid))
                changed = events != self.events
                self.venue_checked_ns, self.events, self.venue_rows, self.venue_error = checked, events, rows, None
                if changed:
                    self._record('special_events_updated', events=[asdict(e) for e in self.events])
                    self._save()
        self._reset_event_baselines(now)
        for stage in list(self.stages.values()):
            symbols = {self._symbol(i) for i in self._ids(stage.pair)}
            event = next((e for e in self.events if now >= e.flatten_ns and symbols.intersection(e.symbols)
                          and e.reason(symbols, now, stage.fair.anchor_ns)), None)
            reason = self._venue_reason(stage.pair, now)
            if event:
                self._exit(stage, f'special_event:{event.id}')
            elif reason and (reason.startswith('venue_spec_changed:') or reason.startswith('venue_delivery:')):
                self._exit(stage, reason, pause=True)
            if (stage.exit_reason and not self._pending() and
                    self.pair_epochs[stage.pair] > stage.reconciled_epoch_ns):
                self._request_capital(now, purpose='event_reconciliation', pair=stage.pair)

    def _reference_history(self):
        while not self.background_stop.is_set():
            try:
                snapshot = refresh_references(self.config.reference_path, self.config.pairs, self.background_stop)
                self.reference_mailbox.put((snapshot, None))
            except (OSError, ValueError) as exc:
                self.reference_mailbox.put((None, type(exc).__name__))
            if self.background_stop.wait(600):
                return

    # 补齐启动前最近一次资金费时点；HTTP始终在后台线程运行。
    def _funding_history(self):
        import requests
        with requests.Session() as session:
            for iid in self.markets:
                while not self.background_stop.is_set():
                    try:
                        response = session.get('https://fapi.binance.com/fapi/v1/fundingRate',
                                               params={'symbol': str(iid.symbol).removesuffix('-PERP'), 'limit': 1}, timeout=10)
                        response.raise_for_status()
                        rows = response.json()
                        if not rows:
                            raise ValueError('empty funding history')
                        self.funding_mailbox.put((iid, int(rows[-1]['fundingTime']) * 1_000_000, None))
                        break
                    except (requests.RequestException, ValueError, KeyError) as exc:
                        self.funding_mailbox.put((iid, None, type(exc).__name__))
                        if self.background_stop.wait(5):
                            return

    @guarded_callback
    def on_historical_data(self, data):
        self._assert_thread()
        if isinstance(data, Bar):
            self._store_bar(data)

    def _request_history(self, iid, now):
        import pandas as pd
        self.bootstrap_requested[iid] = now
        self.bootstrap_active = iid
        self.bootstrap_next_ns = now + 15_000_000_000
        self.request_bars(BarType.from_str(f'{iid}-1-MINUTE-LAST-EXTERNAL'),
                          start=pd.Timestamp(now - (self.config.history_days + 2) * DAY, tz='UTC'),
                          end=pd.Timestamp(now // MINUTE * MINUTE - 1, tz='UTC'),
                          limit=499, client_id=self.data_client,
                          callback=lambda _request, instrument=iid: self._bootstrap_done(instrument))

    # 串行分页并限制新合约启动频率，给实时执行保留REST请求额度。
    def _pump_bootstrap(self, now):
        if not self.bootstrap_remaining:
            return
        if self.bootstrap_active is not None:
            if now - self.bootstrap_requested[self.bootstrap_active] >= 5 * MINUTE:
                self._record('bootstrap_retry', instrument=str(self.bootstrap_active))
                self._request_history(self.bootstrap_active, now)
        elif now >= self.bootstrap_next_ns:
            self._request_history(min(self.bootstrap_remaining, key=str), now)

    def _store_bar(self, bar: Bar):
        iid = bar.bar_type.instrument_id
        minute = bar.ts_event // MINUTE * MINUTE
        self.bars[iid][minute] = (float(bar.close), float(bar.volume) > 0)
        return iid, minute

    def _bootstrap_done(self, instrument):
        self._assert_thread()
        if instrument not in self.bootstrap_remaining:
            return
        self._record('bootstrap_instrument', instrument=str(instrument), bars=len(self.bars[instrument]))
        self.bootstrap_remaining.discard(instrument)
        self.bootstrap_active = None
        if self.bootstrap_remaining:
            return
        now = self.clock.timestamp_ns()
        for pair in self.pairs.values():
            etf, under = self.bars[pair.etf], self.bars[pair.underlying]
            baseline = self.baselines[pair.name]
            for minute in sorted(etf.keys() & under.keys()):
                if minute + MINUTE > now or minute < self.pair_epochs[pair.name]:
                    continue
                ep, ev = etf[minute]
                up, uv = under[minute]
                baseline.minute(minute, ep, up, ev and uv)
            if baseline.fair(now) is None:
                self._record('baseline_anchor_missing', pair=pair.name)
        self.bars = {iid: {t: v for t, v in values.items() if t >= now // MINUTE * MINUTE - MINUTE}
                     for iid, values in self.bars.items()}
        self.ready = True
        self._record('baseline_ready', baselines={name: b.describe()
                                                 for name, b in self.baselines.items()})

    @guarded_callback
    def on_bar(self, bar: Bar):
        self._assert_thread()
        iid, minute = self._store_bar(bar)
        if not self.ready:
            return
        for name in self.by_instrument[iid]:
            if minute < self.pair_epochs[name]:
                continue
            pair = self.pairs[name]
            e, u = self.bars[pair.etf].get(minute), self.bars[pair.underlying].get(minute)
            if e and u:
                baseline = self.baselines[name]
                revision = baseline.revision
                baseline.minute(minute, e[0], u[0], e[1] and u[1])
                if revision != baseline.revision:
                    self._record('baseline_updated', pair=name, baseline=baseline.describe())
        for old in list(self.bars[iid]):
            if old < minute - 2 * MINUTE:
                del self.bars[iid][old]

    @guarded_callback
    def on_quote_tick(self, tick):
        self._assert_thread()
        if self.focus_floor_ns and tick.ts_init <= self.focus_floor_ns.get(tick.instrument_id, -1):
            return
        market = self.markets[tick.instrument_id]
        if tick.ts_event < market.quote_ns:
            return
        self.market_revisions[tick.instrument_id] += 1
        bid, ask = float(tick.bid_price), float(tick.ask_price)
        now = self.clock.timestamp_ns()
        if not market.quote_ns and self.focus_prior:
            # 恢复订阅后的首个L1与退订前价格比较，保留价格变化时间语义。
            market.bid, market.ask = self.focus_prior.pop(tick.instrument_id, (market.bid, market.ask))
        if bid != market.bid:
            market.bid_changed_ns = now
        if ask != market.ask:
            market.ask_changed_ns = now
        market.bid, market.ask = bid, ask
        market.bid_size, market.ask_size = float(tick.bid_size), float(tick.ask_size)
        market.quote_ns = tick.ts_event
        market.acknowledge_quote(tick.ts_event)
        self.quote_ages_ms.append((now - tick.ts_event) / 1e6)
        self.stats['quotes'] += 1
        if self.recorder:
            self.recorder.market('q', tick.instrument_id, now, tick.ts_event, tick.ts_init,
                                 (market.bid, market.ask, market.bid_size, market.ask_size))
        self._market_changed(tick.instrument_id)

    @guarded_callback
    def on_order_book_deltas(self, deltas):
        self._assert_thread()
        if self.focus_floor_ns and deltas.ts_init <= self.focus_floor_ns.get(deltas.instrument_id, -1):
            return
        market = self.markets[deltas.instrument_id]
        if deltas.ts_event < market.depth_ns:
            return
        market.book.apply_deltas(deltas)
        market.depth_ns = deltas.ts_event
        self.stats['depth'] += 1
        if self.recorder:
            bids = tuple((float(level.price), float(level.size())) for level in market.book.bids()[:5])
            asks = tuple((float(level.price), float(level.size())) for level in market.book.asks()[:5])
            self.recorder.market('d', deltas.instrument_id, self.clock.timestamp_ns(), deltas.ts_event,
                                 deltas.ts_init, (bids, asks, deltas.sequence))
        if any(name in self.stages or name in self.confirmed for name in self.by_instrument[deltas.instrument_id]):
            self._market_changed(deltas.instrument_id)

    @guarded_callback
    def on_data(self, data):
        self._assert_thread()
        item = data.data if isinstance(data, CustomData) else data
        if not isinstance(item, BinanceFuturesMarkPriceUpdate):
            return
        if self.focus_floor_ns and item.ts_init <= self.focus_floor_ns.get(item.instrument_id, -1):
            return
        market = self.markets[item.instrument_id]
        if item.ts_event < market.funding_seen_ns:
            return
        if market.funding_ns and item.next_funding_ns > market.funding_ns:
            market.last_funding_ns = market.funding_ns
            market.funding_history_ready = True
        market.funding_ns = item.next_funding_ns
        market.funding_seen_ns = item.ts_event
        market.funding_rate = float(item.funding_rate)
        mark = float(item.mark)
        changed = mark != market.mark
        previous_mark_event = market.mark_event_ns
        market.mark = mark
        market.mark_event_ns = item.ts_event
        now = self.clock.timestamp_ns()
        if self.recorder:
            self.recorder.market('m', item.instrument_id, now, item.ts_event, item.ts_init,
                                 (float(item.mark), float(item.index), float(item.estimated_settle),
                                  market.funding_rate, market.funding_ns))
        if changed:
            market.mark_changed_ns = now
            self.market_revisions[item.instrument_id] += 1
        if changed or now - previous_mark_event > ENTRY_MARK_MAX_AGE_NS:
            self._market_changed(item.instrument_id, observe_capture=False)

    # 信号采集独立于可交易性，确认等待期间消失的信号也保留。
    def _observe_capture(self, name, now, gap):
        above = gap >= self.config.entry_gap
        if above and name not in self.recorder.active:
            self.recorder.begin(name, self._ids(name), now, self._capture_state(name, now))
        if above != self.capture_above[name]:
            self.capture_above[name] = above
            self.recorder.event('threshold_cross' if above else 'threshold_below', now,
                                pair=name, gap=gap, state=self._capture_state(name, now))
        if name in self.recorder.active and (gap > self.config.exit_gap or not self._quotes_ready(name)):
            self.recorder.touch(name, now)

    def _capture_state(self, name, now):
        stage = self.stages.get(name)
        fair = stage.fair if stage else self._fair(name, now)
        capital = self._capital_status(now)
        markets = [self.markets[i] for i in self._ids(name)]
        gaps = [entry_gap(fair, *markets, side) for side in (1, -1)] if fair else None
        target = min(self.config.exit_gap_cap, self.config.exit_gap +
                     ((now - stage.started_ns) // HOUR) * self.config.exit_hour_step) if stage else self.config.exit_gap
        return {'pair': name, 'time_ns': now, 'ready': self.ready, 'paused': self._is_paused(name),
                'external_paused': name in self.external_pairs,
                'active_pairs': list(self.stages), 'executing_pair': self.executing_pair,
                'fair': asdict(fair) if fair else None, 'baseline_segment': self.baselines[name].segment_key,
                'entry_gaps': gaps, 'entry_gap_cap': self.config.entry_gap_cap,
                'entry_price_band_wait': self.entry_price_wait.get(name),
                'exit_gap': exit_gap(fair, *markets, stage.side) if stage else None,
                'exit_target': target, 'fresh': self._quotes_ready(name),
                'calendar_blocked': self.calendar.entry_blocked(now, self.config),
                'funding_blocked': [m.funding_blocked(now, self.config.funding_block_minutes,
                                                     self.config.max_funding_age_ms) for m in markets],
                'available_usdt': capital['local_headroom'], 'capital': capital,
                'venue_reason': self._venue_reason(name, now), 'event_epoch_ns': self.pair_epochs[name],
                'confirmation': self.confirmations[name][2] if name in self.confirmations else None,
                'stage': asdict(stage) if stage else None,
                'pending': {k: asdict(v) for k, v in self.orders.items() if not v.terminal} if stage else {},
                'markets': [{'instrument': str(m.instrument_id), 'bid': m.bid, 'ask': m.ask,
                             'bid_size': m.bid_size, 'ask_size': m.ask_size, 'quote_ns': m.quote_ns,
                             'depth_ns': m.depth_ns, 'funding_seen_ns': m.funding_seen_ns,
                             'mark': m.mark, 'mark_event_ns': m.mark_event_ns,
                             'market_price_band': self.market_price_bands.get(m.instrument_id),
                             'funding_rate': m.funding_rate, 'next_funding_ns': m.funding_ns,
                             'last_funding_ns': m.last_funding_ns} for m in markets]}

    def _decision(self, name, kind, **values):
        if self.recorder:
            now = self.clock.timestamp_ns()
            self.recorder.event(kind, now, pair=name, state=self._capture_state(name, now), **values)

    def _ids(self, name):
        pair = self.pairs[name]
        return pair.etf, pair.underlying

    def _quotes_ready(self, name):
        return all(self.markets[iid].valid_quote() for iid in self._ids(name))

    def _entry_gap_allowed(self, gap):
        return self.config.entry_gap <= gap <= self.config.entry_gap_cap

    def _entry_band_boundary(self, iid, buy, now, buffered=True):
        band = self.market_price_bands.get(iid)
        market = self.markets[iid]
        mark = market.mark
        if (band is None or not math.isfinite(mark) or mark <= 0
                or not 0 <= now - market.mark_event_ns <= ENTRY_MARK_MAX_AGE_NS):
            return None
        boundary = mark * (band[1] if buy else band[0])
        if not buffered:
            return boundary
        hits = 1
        if self.execution_retries:
            key = self._entry_band_side(iid, buy)
            for name in self.by_instrument[iid]:
                retry = self.execution_retries.get(name)
                if retry:
                    hits = max(hits, retry.price_band_hits.get(key, 0))
        key = (iid, buy)
        cached = self.buffered_price_bands.get(key)
        if cached is not None and cached[0] == mark and cached[1] == band and cached[2] == hits:
            return cached[3]
        instrument = self.instruments[iid]
        tick = float(instrument.price_increment)
        buffer = max(tick, mark * self.config.entry_price_band_buffer) * hits
        steps = (boundary - buffer if buy else boundary + buffer) / tick
        ticks = math.floor(steps + 1e-10) if buy else math.ceil(steps - 1e-10)
        rounded = round(ticks * tick, instrument.price_precision)
        result = rounded if (rounded > mark if buy else rounded < mark) else None
        self.buffered_price_bands[key] = mark, band, hits, result
        return result

    def _entry_band_ready(self, name, side, multiple, now):
        for iid, buy in zip(self._ids(name), (side < 0, side * multiple > 0)):
            market = self.markets[iid]
            boundary = self._entry_band_boundary(iid, buy, now)
            price = market.ask if buy else market.bid
            if boundary is None:
                self.entry_price_wait[name] = f'price_band_or_mark_unavailable:{iid}'
                return False
            if not math.isfinite(price) or price <= 0 or (price > boundary if buy else price < boundary):
                self.entry_price_wait[name] = f'price_band:{iid}'
                return False
            if self.execution_retries:
                price_changed_ns = market.ask_changed_ns if buy else market.bid_changed_ns
                changed = max(price_changed_ns, market.mark_changed_ns)
                key = self._entry_band_side(iid, buy)
                for related in self.by_instrument[iid]:
                    retry = self.execution_retries.get(related)
                    if retry and changed <= retry.band_rejected_at.get(key, -1):
                        self.entry_price_wait[name] = f'price_band_recheck:{iid}'
                        return False
        self.entry_price_wait.pop(name, None)
        return True

    @staticmethod
    def _entry_band_side(iid, buy):
        return f'{iid}:{"buy" if buy else "sell"}'

    def _blocked(self, name, now):
        minute = now // MINUTE
        if minute != self.blocked_minute:
            self.blocked_minute = minute
            self.calendar_blocked = self.calendar.entry_blocked(now, self.config)
        retry = self.execution_retries.get(name)
        return self.audit_failed or self._is_paused(name) or name in self.focus.suspended or bool(retry and (retry.halted or now < retry.next_attempt_ns)) or bool(self._venue_reason(name, now)) or self.calendar_blocked or any(
            self.markets[iid].funding_blocked(now, self.config.funding_block_minutes, self.config.max_funding_age_ms)
            for iid in self._ids(name))

    def _fair(self, name, now):
        baseline = self.baselines[name]
        minute = now // MINUTE
        key = baseline, minute, baseline.revision, baseline.last_minute
        cached = self.fair_cache.get(name)
        if cached and cached[0] == key:
            return cached[1]
        value = baseline.fair(now)
        if minute != self.segment_minute:
            self.segment_minute = minute
            self.segment_now = self.calendar.segment(now)
        if value is not None and baseline.segment_key != self.segment_now:
            value = FairValue(value.e0, value.u0, value.multiple, 0., value.anchor_ns)
        self.fair_cache[name] = key, value
        return value

    def _stage_signal_fair(self, stage, now):
        fair = self._fair(stage.pair, now)
        if fair is not None and fair is not stage.fair:
            previous = stage.fair
            stage.fair = fair
            if fair != previous:
                self._record('stage_baseline_updated', pair=stage.pair, previous=asdict(previous),
                             fair=asdict(fair), hedge_slope=stage.hedge_slope)
        return fair

    def _drop_entry_confirmation(self, name):
        candidate = self.confirmations.pop(name, None)
        self.confirmed.discard(name)
        if candidate:
            timer = f'etf.confirm.{name}.{candidate[2]}'
            if timer in self.clock.timer_names:
                try:
                    self.cancel_timer_if_active(timer)
                except KeyError:
                    pass  # LiveClock可能已触发并把回调排入事件循环，token检查继续隔离旧回调。

    def _begin_entry_confirmation(self, name, side, fair, now):
        self.confirmations[name] = side, fair, now
        deadline = now + self.confirmation_ns[name]
        self._decision(name, 'confirmation_started', side=side, deadline_ns=deadline,
                       reentry=name in self.stages)
        self.clock.set_time_alert_ns(f'etf.confirm.{name}.{now}', deadline, callback=self._timer_event)
        if self.focus.active:
            self.focus.signal(name)
        elif self.config.subscription_focus:
            self._focus_start(name, now)

    def _drop_exit_confirmation(self, stage):
        started = stage.exit_candidate_ns
        if started:
            stage.exit_candidate_ns = 0
            self.cancel_timer_if_active(f'etf.exit_confirm.{stage.pair}.{started}')

    def _reversion_ready(self, stage, gap, target, now):
        if stage.exit_reason or not gap <= target or not self._quotes_ready(stage.pair):
            if stage.exit_candidate_ns:
                self._drop_exit_confirmation(stage)
                self._decision(stage.pair, 'exit_confirmation_reset', gap=gap, target=target)
            return False
        window = self.config.exit_confirmation_ms * 1_000_000
        if not stage.exit_candidate_ns:
            stage.exit_candidate_ns = now
            deadline = now + window
            self.clock.set_time_alert_ns(f'etf.exit_confirm.{stage.pair}.{now}', deadline, callback=self._timer_event)
            self._decision(stage.pair, 'exit_confirmation_started', gap=gap, target=target, deadline_ns=deadline)
            return False
        return now - stage.exit_candidate_ns >= window

    def _market_changed(self, iid, observe_capture=True):
        if self.stopping:
            return
        pending = self.entry_band_orders.get(iid)
        if pending and not (pending.terminal or pending.band_touch_ns):
            buy = pending.quantity > 0
            boundary = self._entry_band_boundary(iid, buy, self.clock.timestamp_ns(), buffered=False)
            market = self.markets[iid]
            price = market.ask if buy else market.bid
            if boundary is not None and price > 0 and (price >= boundary if buy else price <= boundary):
                pending.band_touch_ns = max(market.quote_ns, market.mark_event_ns)
        if not self.ready:
            if self.stages:
                self._drive()
            return
        now = self.clock.timestamp_ns()
        drive = False
        for name in self.by_instrument[iid]:
            if name in self.focus.suspended:
                continue
            stage = self.stages.get(name)
            fair = self._stage_signal_fair(stage, now) if stage else self._fair(name, now)
            if fair is None:
                if stage:
                    self._drop_exit_confirmation(stage)
                continue
            etf, under = (self.markets[i] for i in self._ids(name))
            if min(etf.bid, etf.ask, under.bid, under.ask) <= 0:
                if stage:
                    self._drop_exit_confirmation(stage)
                continue
            plus, minus = entry_gap(fair, etf, under, 1), entry_gap(fair, etf, under, -1)
            if self.focus.active:
                self.focus.observe(name, max(plus, minus), now)
            candidate = self.confirmations.get(name)
            side = stage.side if stage else (candidate[0] if candidate else (1 if plus >= minus else -1))
            gap = plus if side > 0 else minus
            entry_allowed = self._entry_gap_allowed(gap)
            retry = self.execution_retries.get(name)
            if (retry and retry.price_band_hits and not retry.recovering
                    and (plus if retry.price_band_side > 0 else minus) < self.config.confirmation_reset_gap
                    and etf.valid_quote() and under.valid_quote()):
                retry.price_band_hits.clear()
                retry.price_band_side = 0
                self._record('price_band_rearmed', pair=name)
                self._save()
            if (gap < self.config.confirmation_reset_gap and
                    (candidate or (stage and stage.entry_confirmed)) and
                    all(m.valid_quote() for m in (etf, under))):
                if stage and stage.entry_confirmed:
                    stage.entry_confirmed = False
                    self._decision(name, 'confirmation_reset', gap=gap,
                                   threshold=self.config.confirmation_reset_gap)
                self._drop_entry_confirmation(name)
            if self.recorder and observe_capture:
                self._observe_capture(name, now, max(plus, minus))
            if not entry_allowed:
                self.entry_price_wait.pop(name, None)
            if candidate and gap > self.config.entry_gap_cap:
                self._drop_entry_confirmation(name)
                self._decision(name, 'confirmation_failed', reason='gap_above_cap', gap=gap)
            if stage:
                target = min(self.config.exit_gap_cap,
                             self.config.exit_gap + ((now - stage.started_ns) // HOUR) * self.config.exit_hour_step)
                entry_ready = (self.executing_pair is None and stage.entry_confirmed and
                               entry_allowed and not stage.adding_error and self._entry_market_ready(name)
                               and self._entry_band_ready(name, side, fair.multiple, now))
                if entry_ready:
                    used = sum(abs(q) * max(m.ask, m.mark) for q, m in zip(stage.quantities, (etf, under)))
                    entry_ready = used < stage.budget and self._available_capital() > 0
                exit_ready = False
                if not stage.exit_reason and any(stage.quantities):
                    remaining = exit_gap(stage.fair, etf, under, stage.side)
                    if stage.exit_candidate_ns or remaining <= target:
                        exit_ready = self._reversion_ready(stage, remaining, target, now)
                drive |= stage.phase != 'holding' or bool(stage.exit_reason) or entry_ready or exit_ready
            candidate = self.confirmations.get(name)
            if name in self.confirmed and (candidate[1] != fair or not self._quotes_ready(name) or
                    self._blocked(name, now) or not entry_allowed):
                self._drop_entry_confirmation(name)
                self._decision(name, 'confirmation_failed', reason='signal_changed_while_waiting_for_batch')
            drive |= name in self.confirmed and self._entry_market_ready(name)
            if not entry_allowed:
                continue
            if (stage and (stage.entry_confirmed or stage.exit_reason or stage.adding_error)) or self.exiting or self.fault_reason or self._is_paused(name) or name in self.confirmations or not self._quotes_ready(name) or self._blocked(name, now):
                continue
            if not stage and now < self.capital_retry_ns:
                continue
            if not self._entry_band_ready(name, side, fair.multiple, now):
                continue
            if not stage and not self.confirmations and not self._pending() and self.executing_pair is None:
                self._request_capital(now)
            self._begin_entry_confirmation(name, side, fair, now)
        if drive:
            self._drive()

    def _market_data_type(self, iid):
        return DataType(BinanceFuturesMarkPriceUpdate, metadata={'instrument_id': iid})

    def _subscribe_market(self, iid):
        self.subscribe_quote_ticks(iid, client_id=self.data_client)
        self.subscribe_order_book_deltas(iid, BookType.L2_MBP, depth=5,
                                         client_id=self.data_client, params={'update_speed': 100})
        self.subscribe_data(self._market_data_type(iid), client_id=self.data_client)

    def _focus_gap(self, name, now):
        stage = self.stages.get(name)
        fair = stage.fair if stage else self._fair(name, now)
        etf, under = (self.markets[i] for i in self._ids(name))
        if fair is None or min(etf.bid, etf.ask, under.bid, under.ask) <= 0:
            return -math.inf
        return max(entry_gap(fair, etf, under, 1), entry_gap(fair, etf, under, -1))

    def _focus_owned(self):
        return (set(self.stages) | self.external_pairs
                | {order.pair for order in self.orders.values() if not order.terminal})

    # 聚焦期间新出现需保护的组合（如外部持仓）立即恢复其合约订阅，聚焦继续。
    def _focus_protect(self, names, reason):
        if not self.focus.active or self.stopping or self.exiting or self.fault_reason:
            return
        promoted, restored = self.focus.promote(names, {name: self._ids(name) for name in self.pairs})
        if not promoted:
            return
        now = self.clock.timestamp_ns()
        for iid in restored:
            self.focus_floor_ns[iid] = now
        self._record('subscription_focus_promoted', reason=reason, pairs=sorted(promoted),
                     resubscribed_instruments=sorted(map(str, restored)), resubscribed_streams=list(STREAMS))
        for iid in sorted(restored, key=str):
            self._subscribe_market(iid)

    # 首个入场确认开始时缩小实时订阅；只在状态转换时扫描全部组合。
    def _focus_start(self, trigger, now):
        if self.focus_restoring:
            self.focus_deferred = trigger
            return
        if self.focus.active or self.stopping or self.exiting or self.fault_reason:
            return
        owned = self._focus_owned()
        gaps = {name: self._focus_gap(name, now) for name in self.pairs}
        retained, suspended, released = focus_plan(gaps, trigger, owned,
                                                   {name: self._ids(name) for name in self.pairs})
        if not suspended:
            return
        # 先切换本地状态，再发送退订命令；同步回调和已排队数据都按暂停状态处理。
        self.focus.start(now, trigger, retained, suspended, released)
        for name in suspended:
            self._drop_entry_confirmation(name)
            self.entry_price_wait.pop(name, None)
        for iid in released:
            market = self.markets[iid]
            self.focus_floor_ns[iid] = math.inf
            if market.quote_ns:
                self.focus_prior[iid] = market.bid, market.ask
            market.bid = market.ask = market.bid_size = market.ask_size = 0.
            market.quote_ns = market.depth_ns = 0
            market.book.reset()
        self._record('subscription_focus_started', trigger=trigger, reason='entry_confirmation_started',
                     retain_gap=RETAIN_GAP, gaps={name: gaps[name] if math.isfinite(gaps[name]) else None for name in sorted(gaps)},
                     retained_pairs=sorted(retained), suspended_pairs=sorted(suspended),
                     owned_pairs=sorted(owned), unsubscribed_instruments=sorted(map(str, released)),
                     unsubscribed_streams=list(STREAMS))
        for iid in sorted(released, key=str):
            self.unsubscribe_quote_ticks(iid, client_id=self.data_client)
            self.unsubscribe_order_book_deltas(iid, client_id=self.data_client)
            self.unsubscribe_data(self._market_data_type(iid), client_id=self.data_client)

    # 恢复后旧L1/L5已失效，只接受恢复时点之后初始化的行情。
    def _focus_end(self, reason):
        now = self.clock.timestamp_ns()
        status = self.focus.status(now)
        released = self.focus.released
        for iid in released:
            self.focus_floor_ns[iid] = now
        self.focus.end()
        self._record('subscription_focus_ended', reason=reason, trigger=status['trigger'],
                     duration_ms=(now - status['started_ns']) / 1e6, traded=status['traded'],
                     retained_pairs=status['retained_pairs'], restored_pairs=status['suspended_pairs'],
                     resubscribed_instruments=status['unsubscribed_instruments'],
                     resubscribed_streams=list(STREAMS))
        self.focus_restoring = True
        try:
            for iid in sorted(released, key=str):
                self._subscribe_market(iid)
        finally:
            self.focus_restoring = False
        deferred, self.focus_deferred = self.focus_deferred, None
        if deferred in self.confirmations and not self.focus.active:
            self._focus_start(deferred, self.clock.timestamp_ns())

    def _confirm(self, name):
        self._assert_thread()
        candidate = self.confirmations.get(name)
        stage = self.stages.get(name)
        if candidate is None or self.stopping or self.exiting or self.fault_reason or self._is_paused(name) or (stage and (stage.exit_reason or stage.adding_error or stage.entry_confirmed)):
            self._drop_entry_confirmation(name)
            if candidate:
                self._decision(name, 'confirmation_skipped', reason='confirmed_or_stopped_or_paused')
            return
        side, fair, triggered = candidate
        now = self.clock.timestamp_ns()
        if now - triggered < self.confirmation_ns[name]:
            return
        if (stage and stage.side != side) or not self._quotes_ready(name) or self._blocked(name, now) or self._fair(name, now) != fair:
            self._drop_entry_confirmation(name)
            self._decision(name, 'confirmation_failed', reason='quote_window_or_baseline_changed')
            return
        etf, under = (self.markets[i] for i in self._ids(name))
        gap = entry_gap(fair, etf, under, side)
        if not self._entry_gap_allowed(gap):
            self._drop_entry_confirmation(name)
            reason = 'gap_above_cap' if gap > self.config.entry_gap_cap else 'gap_below_threshold'
            self._decision(name, 'confirmation_failed', reason=reason, gap=gap)
            return
        if not self._entry_band_ready(name, side, fair.multiple, now):
            self._drop_entry_confirmation(name)
            self._decision(name, 'confirmation_failed', reason=self.entry_price_wait[name])
            return
        if stage:
            stage.entry_confirmed = True
            self._drop_entry_confirmation(name)
            self.stats['confirmations'] += 1
            self._decision(name, 'reentry_confirmation_passed', side=side)
        elif name not in self.confirmed:
            self.confirmed.add(name)
            self.stats['confirmations'] += 1
            self._decision(name, 'confirmation_passed', side=side)
        self._drive()

    def _open_stage(self, name):
        if not self._entry_market_ready(name):
            return
        side, fair, triggered = self.confirmations[name]
        now = self.clock.timestamp_ns()
        etf, under = (self.markets[i] for i in self._ids(name))
        elapsed = now - self.capital_requested_ns
        snapshot = self.capital_snapshot
        if snapshot is None or elapsed >= self.config.capital_timeout_ms * 1_000_000:
            if elapsed >= self.config.capital_timeout_ms * 1_000_000:
                self.capital_error = 'capital_read_timeout'
                self.capital_retry_ns = now + 5_000_000_000
            self._decision(name, 'confirmation_failed', reason=self.capital_error or 'capital_unavailable_or_timed_out')
            return
        for iid in self._ids(name):
            symbol = self._symbol(iid)
            native_config = snapshot.configs.get(symbol, {})
            position = snapshot.positions.get(symbol, {})
            expected = self.config.account_leverage_overrides.get(symbol, self.config.account_leverage)
            actual = int(native_config.get('leverage', 0))
            if actual != expected or native_config.get('marginType') != 'CROSSED':
                self._decision(name, 'confirmation_failed', reason='native_leverage_or_margin_mode',
                               symbol=symbol, expected_leverage=expected, actual_leverage=actual)
                self._pause_pair(name, 'native_leverage_or_margin_mode')
                self._save()
                return
        leverage = float(self.config.gross_leverage)
        budget = self.capital_state.cash * float(self.config.capital_fraction) * leverage
        leverages = [float(snapshot.configs[self._symbol(iid)]['leverage']) for iid in self._ids(name)]
        limits = []
        for iid in self._ids(name):
            limit = float(snapshot.configs[self._symbol(iid)]['maxNotionalValue'])
            if limit <= 0 or math.isnan(limit):
                self._decision(name, 'confirmation_failed', reason='invalid_native_notional_limit')
                self._pause_pair(name, 'invalid_native_notional_limit')
                self._save()
                return
            limits.append(limit if math.isfinite(limit) else None)
        unit_values = [max(etf.ask, etf.mark), abs(fair.slope) * max(under.ask, under.mark)]
        unit_margin = sum(v / lev for v, lev in zip(unit_values, leverages))
        margin_fraction = unit_margin / sum(unit_values)
        budget = min(budget, self.capital_state.cash * float(self.config.capital_fraction) / margin_fraction)
        budget = min([budget] + [limit * sum(unit_values) / value
                                for limit, value in zip(limits, unit_values) if limit is not None])
        cash_left, gross_left = self._capital_headroom()
        gross = min(2 * float(self.config.batch_notional), budget, gross_left,
                    cash_left / (margin_fraction + 2 * self.config.taker_fee))
        plan = self._pair_plan(name, side, fair, gross, native_limits=limits)
        if plan is None:
            self._decision(name, 'confirmation_failed', reason='depth_size_cost_or_slippage', gross=gross)
            return
        stage = Stage(name, side, fair, now, self.calendar.next_close(now), budget,
                           available_at_start=snapshot.available, capital_checked_ns=snapshot.received_ns,
                           reconciled_epoch_ns=self.pair_epochs[name], native_limits=limits, native_leverages=leverages,
                           entry_confirmed=True)
        self.stages[name] = stage
        self.confirmations.pop(name)
        self.confirmed.discard(name)
        self.capital_snapshot = None
        self.stats['stages'] += 1
        self._record('stage_open', pair=name, side=side, trigger_ns=triggered, confirmed_ns=now,
                     gap=entry_gap(fair, etf, under, side), budget=budget, fair=asdict(fair),
                     available_at_start=snapshot.available, capital_checked_ns=snapshot.received_ns,
                     native_leverages=leverages, native_limits=limits)
        self._batch(stage, plan)

    def _quantity(self, iid, value):
        step = float(self.instruments[iid].size_increment)
        return math.copysign(math.floor(abs(value) / step + 1e-10) * step, value)

    def _pair_plan(self, name, side, fair, gross, close_target=None, native_limits=None):
        stage = self.stages.get(name)
        ids = self._ids(name)
        markets = [self.markets[i] for i in ids]
        signs = [-side, side * (1 if fair.multiple > 0 else -1)]
        closing = close_target is not None
        limits = stage.native_limits if stage else (native_limits or [None, None])
        if closing:
            signs = [-sign for sign in signs]
        else:
            cash_left, gross_left = self._capital_headroom()
            leverages = stage.native_leverages if stage else [
                float(self.capital_snapshot.configs[self._symbol(iid)]['leverage']) for iid in ids]
            gross = min(gross, gross_left)
            if gross <= 0:
                return None
        observed_gap = (exit_gap if closing else entry_gap)(fair, *markets, side)
        if (closing and observed_gap > close_target) or (not closing and not self._entry_gap_allowed(observed_gap)):
            return None
        now = self.clock.timestamp_ns()
        levels = [m.levels(sign > 0, now, self.config.max_depth_age_ms) for m, sign in zip(markets, signs)]
        if not closing:
            if not self._entry_band_ready(name, side, fair.multiple, now):
                return None
            for i, (iid, sign) in enumerate(zip(ids, signs)):
                boundary = self._entry_band_boundary(iid, sign > 0, now)
                levels[i] = [(price, size) for price, size in levels[i]
                             if (price <= boundary if sign > 0 else price >= boundary)]
                if not levels[i]:
                    return None
        hedge_slope = stage.hedge_slope if stage else fair.slope
        slope = abs(hedge_slope)
        maximum = min(gross / (levels[0][0][0] + slope * levels[1][0][0]),
                      float(self.config.batch_notional) / max(levels[0][0][0], markets[0].ask, markets[0].mark),
                      float(self.config.batch_notional) / max(levels[1][0][0], markets[1].ask, markets[1].mark) / slope,
                      self.config.execution_depth_fraction * sum(q for _, q in levels[0]),
                      self.config.execution_depth_fraction * sum(q for _, q in levels[1]) / slope)
        if closing:
            maximum = min(maximum, abs(stage.quantities[0]))
        for leg, iid in enumerate(ids):
            instrument = self.instruments[iid]
            ratio = 1 if leg == 0 else slope
            maximum = min(maximum, self.market_limits[iid][1] / ratio)
            if instrument.max_notional:
                maximum = min(maximum, float(instrument.max_notional) / levels[leg][0][0] / ratio)
            if not closing and limits[leg] is not None:
                held = self._instrument_quantity(iid, absolute=True) + abs(self._external_quantity(iid))
                cap_price = max(levels[leg][0][0], markets[leg].ask, markets[leg].mark)
                remaining = limits[leg] - abs(held) * cap_price
                maximum = min(maximum, max(0., remaining) / cap_price / ratio)
        # 二分缩量直到可见盘口的预计价差损耗和费用满足要求。
        best = None
        lo, hi = 0., maximum
        for attempt in range(18):
            size = hi if attempt == 0 else (lo + hi) / 2
            etf_qty = self._quantity(ids[0], signs[0] * size)
            prior = stage.quantities if stage and stage.pair == name else (0., 0.)
            target_under = self._quantity(ids[1], -(prior[0] + etf_qty) * hedge_slope)
            quantities = [etf_qty, self._quantity(ids[1], target_under - prior[1])]
            if not quantities[0] or any(q * sign < 0 for q, sign in zip(quantities, signs)) or (not closing and not all(quantities)):
                break
            fills = [sweep(book, abs(q)) if q else (book[0][0], book[0][0]) for book, q in zip(levels, quantities)]
            if any(f is None for f in fills):
                hi = size
                continue
            if min(fair.price(fills[1][0]), fair.price(fills[1][1])) <= 0:
                hi = size
                continue
            average = side * (fills[0][0] / fair.price(fills[1][0]) - 1)
            total = sum(abs(q) * f[0] for q, f in zip(quantities, fills))
            profit = abs(quantities[0]) * fair.price(fills[1][0]) * (average - self.config.exit_gap)
            funding = max(0., sum(q * f[0] * m.funding_rate for q, f, m in zip(quantities, fills, markets)))
            gap_cost = average - observed_gap if closing else observed_gap - average
            valid = (gap_cost <= self.config.max_execution_gap_slippage + 1e-12
                     and total <= gross + 1e-6
                     and all(abs(q) * max(f[0], m.ask, m.mark) <= float(self.config.batch_notional) + 1e-6
                             for q, f, m in zip(quantities, fills, markets))
                     and all(abs(q) <= self.config.execution_depth_fraction * sum(size for _, size in book) + 1e-9
                             for q, book in zip(quantities, levels))
                     and (average <= close_target + 1e-12 if closing else
                          profit - 2 * self.config.taker_fee * total - funding > self.config.minimum_net_edge * total))
            if closing:
                valid &= all((not q or q * held < 0) and abs(q) <= abs(held) + 1e-9
                             for q, held in zip(quantities, stage.quantities))
            else:
                valid &= sum(abs(q) * (m.bid + m.ask) / 2 for q, m in zip(quantities, markets)) <= gross + 1e-6
                valid &= all(limit is None or abs(held + q) * max(fill[0], m.ask, m.mark) <= limit + 1e-6
                             for limit, held, q, fill, m in zip(limits,
                                 [abs(prior[leg]) + self._instrument_quantity(iid, excluding=name, absolute=True)
                                  + abs(self._external_quantity(iid)) for leg, iid in enumerate(ids)], map(abs, quantities), fills, markets))
                notionals = [abs(q) * max(fill[0], market.ask, market.mark)
                             for q, fill, market in zip(quantities, fills, markets)]
                valid &= sum(notionals) <= gross_left + 1e-6
                valid &= sum(value * (1 / leverage + 2 * self.config.taker_fee)
                             for value, leverage in zip(notionals, leverages)) <= cash_left + 1e-6
            if valid:
                for iid, q, fill in zip(ids, quantities, fills):
                    if closing and not q:
                        continue
                    instrument = self.instruments[iid]
                    if abs(q) < self.market_limits[iid][0] or abs(q) > self.market_limits[iid][1]:
                        valid = False
                    if not closing and instrument.min_notional and abs(q) * fill[0] < float(instrument.min_notional):
                        valid = False
            if valid:
                best = ExecutionPlan(quantities, [f[0] for f in fills], observed_gap, average, gross, total)
                lo = size
                if size == maximum:
                    break
            else:
                hi = size
            if hi - lo < float(self.instruments[ids[0]].size_increment):
                break
        return best

    def _batch(self, stage, plan):
        if self.fault_reason or stage.exit_reason:
            return
        stage.wait_reason = ''
        stage.entry_batch_origin = list(stage.quantities)
        self._decision(stage.pair, 'batch_plan', order_type='MARKET', **asdict(plan))
        stage.batches += 1
        stage.phase = 'batch'
        self.stats['batches'] += 1
        self._submit(stage, plan.quantities, 'entry', expected_prices=plan.expected_prices)

    def _pending(self):
        return bool(self.orders) and any(not order.terminal for order in self.orders.values())

    def _entry_market_ready(self, name):
        return self.entry_market_barrier is None or any(
            self.market_revisions[iid] > self.entry_market_barrier[iid] for iid in self._ids(name))

    def _pause_pair(self, name, reason):
        if name in self.paused:
            return
        self.paused.add(name)
        self._drop_entry_confirmation(name)
        self._record('pair_paused', pair=name, reason=reason)
        if self.notifier:
            try:
                self.notifier.send(f'{self.id}:{name}:paused:{self.clock.timestamp_ns()}',
                                   f'ETF套利 · {name} · 组合暂停\n原因 {reason}\n请核对该组合订单和持仓后手动恢复。')
            except Exception as exc:
                self.notification_error = f'pause:{type(exc).__name__}'
                self.log.error(f'WeCom pause notification failed error={type(exc).__name__}')

    def _apply_pair_control(self, action, target):
        self._assert_thread()
        if action not in ACTIONS:
            return {'result': 'rejected', 'reason': 'unknown_action'}

        def pair_status(name):
            stage = self.stages.get(name)
            return {'paused': self._is_paused(name), 'manual_paused': name in self.paused,
                    'external_paused': name in self.external_pairs,
                    'external_instruments': {str(i): self.external[str(i)] for i in self._ids(name) if str(i) in self.external},
                    'subscription_suspended': name in self.focus.suspended,
                    'phase': stage.phase if stage else None,
                    'pending_orders': sum(order.pair == name and not order.terminal for order in self.orders.values())}

        if action == 'status' and target is None:
            return {'result': 'ok', 'ready': self.ready, 'stopping': self.stopping or self.exiting,
                    'fault': self.fault_reason or None, 'pairs': {name: pair_status(name) for name in self.pairs},
                    'external': {'instruments': self.external, 'checked_ns': self.external_checked_ns or None},
                    'subscription_focus': {key: value for key, value in self.focus.status(self.clock.timestamp_ns()).items()
                                           if key in ('active', 'trigger', 'retained_pairs', 'suspended_pairs',
                                                      'quiet_remaining_ms', 'traded')}}
        target = (target or '').strip().upper()
        name = target
        if name not in self.pairs:
            matches = [pair for pair in self.pairs if target and any(
                target.removesuffix('USDT') == self._symbol(iid).removesuffix('USDT') for iid in self._ids(pair))]
            if len(matches) != 1:
                return {'result': 'rejected', 'reason': 'ambiguous_pair' if matches else 'unknown_pair', 'matches': matches}
            name = matches[0]
        if action == 'status':
            return {'result': 'ok', 'pair': name, **pair_status(name)}

        pause = action == 'pause'
        if not self.startup_complete or self.stopping or self.exiting or self.state_failed:
            reason = 'strategy_unavailable'
        elif pause == (name in self.paused):
            return {'result': 'unchanged', 'pair': name, **pair_status(name)}
        else:
            reason = None if pause else self._pair_resume_block(name)
        if reason:
            self._record('pair_control_rejected', pair=name, action=action, reason=reason)
            return {'result': 'rejected', 'pair': name, 'reason': reason, **pair_status(name)}

        previous_retry = self.execution_retries.get(name)
        saved = False
        try:
            if pause:
                self._pause_pair(name, 'operator_request')
            else:
                self.paused.remove(name)
                self.execution_retries.pop(name, None)
                self._drop_entry_confirmation(name)
            stage = self.stages.get(name)
            if stage:
                stage.entry_confirmed = False
            saved = self._save()
        finally:
            if not saved:
                self.paused.add(name)
                if previous_retry is not None:
                    self.execution_retries[name] = previous_retry
        if not saved:
            return {'result': 'unavailable', 'pair': name, 'reason': 'checkpoint_failed', **pair_status(name)}
        self._record('pair_control_applied', pair=name, action=action, paused=pause)
        return {'result': 'applied', 'pair': name, **pair_status(name)}

    def _pair_resume_block(self, name):
        if not self.ready or self.fault_reason or self.audit_failed:
            return 'strategy_unavailable'
        ids = self._ids(name)
        instruments = {str(iid) for iid in ids}
        retry = self.execution_retries.get(name)
        if retry and retry.recovering:
            return 'execution_recovery_in_progress'
        if (any(not order.terminal and order.instrument in instruments for order in self.orders.values()) or
                any(self.cache.orders_open(instrument_id=iid) or self.cache.orders_inflight(instrument_id=iid) for iid in ids)):
            return 'orders_pending'
        stage = self.stages.get(name)
        if stage and (stage.phase != 'holding' or stage.exit_reason or stage.adding_error or stage.pause_after_exit or
                      stage.reconciled_epoch_ns != self.pair_epochs[name]):
            return 'stage_requires_recovery'
        if stage:
            underlying = ids[1]
            target = self._quantity(underlying, -stage.quantities[0] * stage.hedge_slope)
            if abs(stage.quantities[1] - target) >= float(self.instruments[underlying].size_increment) / 2:
                return 'hedge_reconciliation_required'
        for iid in ids:
            position = sum((p.signed_decimal_qty() for p in self.cache.positions_open(instrument_id=iid)), Decimal(0))
            if self._unexplained(iid, float(position) - self._instrument_quantity(iid)):
                return 'position_reconciliation_required'
        return self._venue_reason(name, self.clock.timestamp_ns())

    # 同一双腿批次只计一次失败，恢复中的失败单独限次。
    def _execution_failed(self, stage, pending, reason, *, order_id=None, exchange_reason=None, price_band=False):
        now = self.clock.timestamp_ns()
        if pending.action in ('exit', 'exit_repair', 'recovery'):
            if stage.last_failed_exit_batch == pending.batch_id:
                return
            stage.last_failed_exit_batch = pending.batch_id
            stage.exit_failures += 1
            stage.next_attempt_ns = now + retry_delay_ns(stage.exit_failures)
            self._record('exit_execution_failed', pair=stage.pair, order=order_id,
                         reason=reason, exchange_reason=exchange_reason,
                         failures=stage.exit_failures, retry_at_ns=stage.next_attempt_ns)
            return
        retry = self.execution_retries.setdefault(stage.pair, ExecutionRetry(self.calendar.next_close(now)))
        rejected_by_band = pending.action == 'entry' and is_market_price_rejection(exchange_reason)
        band_entry = pending.action == 'entry' and (rejected_by_band or price_band)
        if band_entry:
            key = self._entry_band_side(pending.instrument, pending.quantity > 0)
            retry.band_rejected_at[key] = now
            retry.price_band_hits[key] = retry.price_band_hits.get(key, 0) + 1
            retry.price_band_side = stage.side
            self._record('price_band_entry_recheck', pair=stage.pair, instrument=pending.instrument,
                         hits=retry.price_band_hits[key])
            retry.rollback_entry |= rejected_by_band
            self.entry_price_wait[stage.pair] = f'price_band_recheck:{pending.instrument}'
        same_batch = retry.last_failed_batch == pending.batch_id
        if same_batch and (band_entry or not retry.price_band_only):
            return
        retry.last_failed_batch = pending.batch_id
        if band_entry:
            retry.recovering = True
            retry.price_band_only = True
            retry.recovery_failures = 0
        elif same_batch:
            retry.price_band_only = False
            retry.failures += 1
        elif retry.recovering:
            if retry.price_band_only:
                retry.price_band_only = False
                retry.failures += 1
            retry.recovery_failures += 1
            if retry.recovery_failures >= 3:
                retry.halted = True
                self._pause_pair(stage.pair, 'execution_recovery_failed_review_required')
                stage.next_attempt_ns = now + retry_delay_ns(retry.recovery_failures)
            else:
                stage.next_attempt_ns = now + retry.recovery_failures * 1_000_000_000
            if retry.rollback_entry and stage.repair_deadline_ns:
                stage.next_attempt_ns = min(stage.next_attempt_ns, stage.repair_deadline_ns)
        else:
            retry.failures += 1
            retry.recovering = True
            retry.price_band_only = False
            retry.recovery_failures = 0
        if not stage.adding_error or stage.adding_error == 'execution_recovery':
            stage.adding_error = 'execution_recovery'
        self._record('execution_failed', pair=stage.pair, action=pending.action, reason=reason,
                     batch_id=pending.batch_id, order=order_id, exchange_reason=exchange_reason,
                     failures=retry.failures, recovery_failures=retry.recovery_failures, price_band=band_entry,
                     halted=retry.halted, next_attempt_ns=stage.next_attempt_ns)

    # 恢复成功后启动交易重试等待，计数跨stage保留。
    def _execution_balanced(self, stage):
        retry = self.execution_retries.get(stage.pair)
        if retry is None:
            return
        if self._flat(stage):
            retry.halted = False
        if retry.recovering:
            price_band_only = retry.price_band_only
            retry.recovering = False
            retry.rollback_entry = False
            retry.price_band_only = False
            retry.recovery_failures = 0
            now = self.clock.timestamp_ns()
            if not price_band_only and retry.failures >= 3:
                self._pause_pair(stage.pair, 'execution_retry_limit_review_required')
            retry.next_attempt_ns = 0 if price_band_only else now + min(retry.failures, 2) * 1_000_000_000
            stage.next_attempt_ns = retry.next_attempt_ns
            if stage.adding_error == 'execution_recovery':
                stage.adding_error = ''
            self._record('execution_balanced', pair=stage.pair, failures=retry.failures,
                         retry_at_ns=retry.next_attempt_ns, paused=stage.pair in self.paused, price_band=price_band_only)
            self._save()
        elif retry.failures and stage.pair not in self.paused and not retry.halted:
            retry.failures = 0
            retry.next_attempt_ns = 0
            self._record('execution_retry_succeeded', pair=stage.pair)
            self._save()

    def _reset_execution_retries(self, now):
        changed = False
        for name, retry in list(self.execution_retries.items()):
            if now < retry.reset_ns:
                continue
            retry.reset_ns = self.calendar.next_close(now)
            retry.failures = 1 if retry.recovering and not retry.price_band_only else 0
            if not retry.recovering:
                retry.next_attempt_ns = 0
                retry.price_band_hits.clear()
                retry.price_band_side = 0
            self._record('execution_retry_close_reset', pair=name, recovering=retry.recovering,
                         paused=name in self.paused, next_close_ns=retry.reset_ns)
            changed = True
        if changed:
            self._save()

    def _flat(self, stage):
        return all(abs(q) < float(self.instruments[iid].size_increment) / 2
                   for iid, q in zip(self._ids(stage.pair), stage.quantities))

    def _drive(self):
        self._assert_thread()
        if self.dispatching or self.driving or self.stopping or not (self.stages or self.confirmed):
            return
        self.driving = True
        try:
            self._schedule_batch()
        finally:
            self.driving = False

    def _schedule_batch(self):
        now = self.clock.timestamp_ns()
        for stage in list(self.stages.values()):
            if now >= stage.close_ns - self.config.close_flatten_minutes * MINUTE:
                self._exit(stage, 'scheduled_close')
        if self._pending():
            return
        if self.batch_awaiting_completion:
            self.entry_market_barrier = dict(self.market_revisions)
            self.batch_awaiting_completion = False
            self._record('batch_completed_waiting_quote_or_mark', pair=self.executing_pair,
                         market_revisions={str(iid): revision for iid, revision in self.entry_market_barrier.items()})
        # 执行权一直保留到双腿订单终结且完成对冲修复。
        if self.executing_pair:
            stage = self.stages[self.executing_pair]
            self._advance_stage(stage)
            if self._pending():
                return
            if stage.pair in self.stages and stage.phase != 'holding' and not self._flat(stage):
                external_waits = {'halted_leg_preserving_matched_hedge', 'venue_specification_review_required',
                                  'event_position_reconciliation_required'}
                hedge_delta = stage.quantities[1] + stage.quantities[0] * stage.hedge_slope
                balanced = abs(hedge_delta) < float(self.instruments[self._ids(stage.pair)[1]].size_increment) / 2
                exit_backoff = (
                    balanced and (stage.exit_reason or stage.phase in ('exit', 'exit_repair'))
                    and stage.wait_reason in ('execution_retry_delay', 'exit_retry_delay'))
                if not exit_backoff and (stage.wait_reason not in external_waits or not (balanced or stage.exit_reason)):
                    return
            self.executing_pair = None
        # 先处理风险退出和已满足条件的平仓，再用剩余资金开仓。
        for stage in sorted(list(self.stages.values()), key=lambda s: not bool(s.exit_reason)):
            self._advance_stage(stage)
            if self._pending() or self.executing_pair:
                return
        if self.exiting or self.fault_reason:
            return
        if self.capital_error:
            if now >= self.capital_retry_ns:
                self._request_capital(now)
            return
        candidates = []
        for name in list(self.confirmed):
            side, fair, triggered = self.confirmations[name]
            etf, under = (self.markets[i] for i in self._ids(name))
            gap = entry_gap(fair, etf, under, side)
            if (self._is_paused(name) or self._blocked(name, now) or not self._quotes_ready(name) or
                    self._fair(name, now) != fair or not self._entry_gap_allowed(gap)):
                self.confirmations.pop(name)
                self.confirmed.discard(name)
                self._decision(name, 'confirmation_failed', reason='signal_changed_before_execution')
                continue
            candidates.append((gap, triggered, name))
        for name, stage in self.stages.items():
            if stage.exit_reason or stage.adding_error or not stage.entry_confirmed or stage.phase != 'holding' or now < stage.next_attempt_ns:
                continue
            if self._blocked(name, now) or not self._quotes_ready(name):
                continue
            etf, under = (self.markets[i] for i in self._ids(name))
            gap = entry_gap(stage.fair, etf, under, stage.side)
            if self._entry_gap_allowed(gap):
                candidates.append((gap, stage.started_ns, name))
        for gap, _, name in sorted(candidates, key=lambda item: (-item[0], item[1], item[2])):
            if not self._entry_market_ready(name):
                continue
            stage = self.stages.get(name)
            side, fair = (stage.side, stage.fair) if stage else self.confirmations[name][:2]
            if not self._entry_band_ready(name, side, fair.multiple, now):
                if not stage:
                    self._drop_entry_confirmation(name)
                    self._decision(name, 'confirmation_failed', reason=self.entry_price_wait[name])
                continue
            if stage:
                self._advance_stage(stage, allow_entry=True)
            else:
                if self.capital_inflight:
                    return
                if self.capital_snapshot is None or now - self.capital_requested_ns >= self.config.capital_timeout_ms * 1_000_000:
                    self._request_capital(now)
                    return
                self._open_stage(name)
            if self._pending() or self.executing_pair:
                self._record('batch_selected', pair=name, gap=gap)
                return

    # _schedule_batch在调用前以及每次推进后检查全局在途订单。
    def _advance_stage(self, stage, allow_entry=False):
        now = self.clock.timestamp_ns()
        if now >= stage.close_ns - self.config.close_flatten_minutes * MINUTE:
            self._exit(stage, 'scheduled_close')
            if self._pending():
                return
        if now < stage.next_attempt_ns:
            self._add_wait(stage, 'execution_retry_delay')
            return
        stage.wait_reason = ''
        if stage.phase == 'opening' and not stage.exit_reason:
            return
        if self._flat(stage):
            self._finish(stage)
            return
        retry = self.execution_retries.get(stage.pair)
        if retry and retry.halted and not stage.exit_reason:
            self._exit(stage, 'hedge_timeout', pause=True)
            self._close(stage)
            return
        if stage.exit_reason:
            self._close(stage)
            return
        if retry and retry.rollback_entry and stage.entry_batch_origin is not None:
            self._rollback_price_reject(stage, now)
            return
        if self._trim_halted_excess(stage, now):
            return
        fair = self._stage_signal_fair(stage, now)
        quotes_ready = self._quotes_ready(stage.pair)
        if stage.phase in ['batch', 'repair', 'exit', 'exit_repair']:
            ids = self._ids(stage.pair)
            under = ids[1]
            target = self._quantity(under, -stage.quantities[0] * stage.hedge_slope)
            delta = self._quantity(under, target - stage.quantities[1])
            if abs(delta) >= float(self.instruments[under].size_increment) / 2:
                if not stage.repair_deadline_ns:
                    stage.repair_deadline_ns = now + self.config.hedge_timeout_ms * 1_000_000
                if now >= stage.repair_deadline_ns:
                    self._exit(stage, 'hedge_timeout', pause=not (retry and retry.recovering))
                    self._close(stage)
                elif quotes_ready:
                    reducing = stage.phase in ['exit', 'exit_repair'] or self._is_paused(stage.pair)
                    leg = 1
                    if reducing and not (delta * stage.quantities[1] < 0 and abs(delta) <= abs(stage.quantities[1]) + 1e-9):
                        leg = 0
                        delta = self._quantity(ids[0], -stage.quantities[1] / stage.hedge_slope) - stage.quantities[0]
                    reduce_only = delta * stage.quantities[leg] < 0 and abs(delta) <= abs(stage.quantities[leg]) + 1e-9
                    band_repair = retry is not None and retry.price_band_only
                    plan = None if band_repair and not reduce_only else self._single_plan(stage, leg, delta, reducing or reduce_only)
                    if not plan and not reduce_only:
                        other = 1 - leg
                        held = stage.quantities[other]
                        target = (-stage.quantities[1] / stage.hedge_slope if other == 0
                                  else -stage.quantities[0] * stage.hedge_slope)
                        trim = self._quantity(ids[other], target - held)
                        if trim * held < 0 and abs(trim) <= abs(held):
                            plan = self._single_plan(stage, other, trim, True)
                    if plan:
                        stage.phase = 'exit_repair' if reducing else 'repair'
                        quantities, prices = plan
                        self._decision(stage.pair, 'repair_plan', quantities=quantities, expected_prices=prices, reducing=reducing)
                        self._submit(stage, quantities, 'exit_repair' if reducing else 'repair', expected_prices=prices)
                return
            adding = stage.phase in ('batch', 'repair')
            stage.phase = 'holding'
            stage.repair_deadline_ns = 0
            self._execution_balanced(stage)
            if adding:
                self._notify_entry_progress(stage)
            if now < stage.next_attempt_ns:
                return
        if not quotes_ready:
            self._drop_exit_confirmation(stage)
            self._add_wait(stage, 'quote_unavailable')
            return
        if fair is None:
            self._drop_exit_confirmation(stage)
            self._add_wait(stage, 'signal_baseline_unavailable')
            return
        etf, under = (self.markets[i] for i in self._ids(stage.pair))
        target = min(self.config.exit_gap_cap,
                     self.config.exit_gap + ((now - stage.started_ns) // HOUR) * self.config.exit_hour_step)
        exit_signal = exit_gap(stage.fair, etf, under, stage.side)
        if exit_signal <= target:
            if not self._reversion_ready(stage, exit_signal, target, now):
                return
            plan = self._pair_plan(stage.pair, stage.side, stage.fair, 2 * float(self.config.batch_notional), close_target=target)
            if plan:
                stage.phase = 'exit'
                stage.wait_reason = ''
                self._decision(stage.pair, 'exit_plan', target=target, **asdict(plan))
                self._submit(stage, plan.quantities, 'exit', expected_prices=plan.expected_prices)
            else:
                self._add_wait(stage, 'exit_depth_size_or_slippage')
            return
        if stage.exit_candidate_ns:
            self._reversion_ready(stage, exit_signal, target, now)
        if self._blocked(stage.pair, now):
            self._add_wait(stage, 'time_or_funding_window')
            return
        if stage.adding_error:
            self._add_wait(stage, stage.adding_error)
            return
        gap = entry_gap(stage.fair, etf, under, stage.side)
        if gap < self.config.entry_gap:
            self._add_wait(stage, 'between_entry_and_exit')
            return
        if not allow_entry or not self._entry_gap_allowed(gap):
            return
        if not self._entry_market_ready(stage.pair):
            self._add_wait(stage, 'next_batch_market_update_required')
            return
        if not stage.entry_confirmed:
            self._add_wait(stage, 'entry_confirmation_required')
            return
        used = sum(abs(q) * max(m.ask, m.mark) for q, m in zip(stage.quantities, (etf, under)))
        free, gross_left = self._capital_headroom()
        unit_values = [max(etf.ask, etf.mark), abs(stage.hedge_slope) * max(under.ask, under.mark)]
        margin_fraction = sum(v / lev for v, lev in zip(unit_values, stage.native_leverages)) / sum(unit_values)
        gross = min(2 * float(self.config.batch_notional), max(0., stage.budget - used), gross_left,
                    free / (margin_fraction + 2 * self.config.taker_fee))
        plan = self._pair_plan(stage.pair, stage.side, stage.fair, gross)
        if plan:
            self._batch(stage, plan)
        else:
            self._add_wait(stage, 'depth_size_cost_or_slippage')

    def _add_wait(self, stage, reason):
        if reason != stage.wait_reason:
            stage.wait_reason = reason
            self._decision(stage.pair, 'adding_wait', reason=reason)

    def _rollback_price_reject(self, stage, now):
        halted = False
        for leg, iid in enumerate(self._ids(stage.pair)):
            delta = self._quantity(iid, stage.entry_batch_origin[leg] - stage.quantities[leg])
            if not delta:
                continue
            if self.venue_rows.get(self._symbol(iid), {}).get('status') != 'TRADING':
                halted = True
                continue
            if not stage.repair_deadline_ns:
                stage.repair_deadline_ns = now + self.config.hedge_timeout_ms * 1_000_000
            if now >= stage.repair_deadline_ns:
                self._exit(stage, 'hedge_timeout')
                self._close(stage)
            elif self.markets[iid].valid_quote():
                plan = self._single_plan(stage, leg, delta, True)
                if plan:
                    stage.phase = 'repair'
                    quantities, prices = plan
                    self._decision(stage.pair, 'price_band_rollback', quantities=quantities, expected_prices=prices)
                    self._submit(stage, quantities, 'repair', expected_prices=prices)
                else:
                    self._add_wait(stage, 'price_band_rollback_depth')
            else:
                self._add_wait(stage, 'price_band_rollback_quote')
            return
        if halted:
            stage.repair_deadline_ns = 0
            self._add_wait(stage, 'halted_leg_preserving_matched_hedge')
            return
        stage.phase = 'holding'
        stage.repair_deadline_ns = 0
        self._execution_balanced(stage)

    def _exit(self, stage, reason, pause=False):
        if stage is None:
            return
        changed = False
        if not stage.exit_reason or (stage.exit_reason == 'reversion' and reason != 'reversion'):
            self._drop_exit_confirmation(stage)
            stage.exit_reason = reason
            stage.exit_started_ns = self.clock.timestamp_ns()
            changed = True
            self._record('exit_requested', pair=stage.pair, reason=reason)
        changed |= pause and not stage.pause_after_exit
        stage.pause_after_exit |= pause
        if changed:
            self._save()

    def _single_plan(self, stage, leg, delta, reducing):
        ids = self._ids(stage.pair)
        iid, market = ids[leg], self.markets[ids[leg]]
        book = market.levels(delta > 0, self.clock.timestamp_ns(), self.config.max_depth_age_ms)
        instrument = self.instruments[iid]
        maximum = min(abs(delta), self.market_limits[iid][1],
                      self.config.execution_depth_fraction * sum(q for _, q in book),
                      float(self.config.batch_notional) / max(book[0][0], market.ask, market.mark))
        if not reducing:
            free, gross_left = self._capital_headroom()
            risk_price = max(book[0][0], market.ask, market.mark)
            maximum = min(maximum, gross_left / risk_price, free /
                          (1 / stage.native_leverages[leg] + 2 * self.config.taker_fee) / risk_price)
            if stage.native_limits[leg] is not None:
                maximum = min(maximum, max(0., stage.native_limits[leg] / max(book[0][0], market.ask, market.mark)
                                           - self._instrument_quantity(iid, absolute=True) - abs(self._external_quantity(iid))))
        theory = stage.fair.price((self.markets[ids[1]].bid + self.markets[ids[1]].ask) / 2)
        if theory <= 0:
            return None
        best, lo, hi = None, 0., maximum
        for attempt in range(18):
            size = hi if attempt == 0 else (lo + hi) / 2
            qty = self._quantity(iid, math.copysign(size, delta))
            if abs(qty) < self.market_limits[iid][0]:
                break
            fill = sweep(book, abs(qty))
            etf_equivalent = abs(qty) / abs(stage.hedge_slope) if leg == 1 else abs(qty)
            valid = (fill and abs(qty) * max(fill[0], market.ask, market.mark) <= float(self.config.batch_notional) + 1e-6
                     and abs(qty) * abs(fill[0] - book[0][0]) <= etf_equivalent * theory * self.config.max_execution_gap_slippage + 1e-10)
            if valid and not reducing and instrument.min_notional:
                valid = abs(qty) * fill[0] >= float(instrument.min_notional)
            if valid:
                quantities, prices = [0., 0.], [None, None]
                quantities[leg], prices[leg] = qty, fill[0]
                best = quantities, prices
                lo = size
                if size == maximum:
                    break
            else:
                hi = size
            if hi - lo < float(instrument.size_increment):
                break
        return best

    def _trim_halted_excess(self, stage, now):
        ids = self._ids(stage.pair)
        tradable = [self.venue_rows.get(self._symbol(i), {}).get('status') == 'TRADING' for i in ids]
        if not all(tradable):
            quantities, prices = [0., 0.], [None, None]
            for leg, allowed in enumerate(tradable):
                if not allowed or not stage.quantities[leg] or not self.markets[ids[leg]].valid_quote():
                    continue
                held = stage.quantities[leg]
                other = stage.quantities[1 - leg]
                matched = -other / stage.hedge_slope if leg == 0 else -other * stage.hedge_slope
                excess = abs(held) - (abs(matched) if held * matched > 0 else 0.)
                if excess <= 0:
                    continue
                plan = self._single_plan(stage, leg, -math.copysign(excess, held), True)
                if plan:
                    quantities, prices = plan
                    break
            if any(quantities):
                stage.phase = 'exit_repair'
                self._submit(stage, quantities, 'exit_repair', expected_prices=prices)
            else:
                self._add_wait(stage, 'halted_leg_preserving_matched_hedge')
            return True
        return False

    def _close(self, stage):
        if stage is None or self._pending():
            return
        now = self.clock.timestamp_ns()
        if now < stage.next_attempt_ns:
            self._add_wait(stage, 'exit_retry_delay')
            return
        stage.phase = 'exit'
        ids = self._ids(stage.pair)
        if self.pair_epochs[stage.pair] > stage.reconciled_epoch_ns:
            self._add_wait(stage, 'event_position_reconciliation_required')
            return
        if any(not self.venue_specs_match.get(self._symbol(i), False) for i in ids):
            self._add_wait(stage, 'venue_specification_review_required')
            return
        if self._trim_halted_excess(stage, now):
            return
        quantities, prices = [], []
        bounded = now - stage.exit_started_ns < self.config.hedge_timeout_ms * 1_000_000
        values = [abs(q) * max(self.markets[i].ask, self.markets[i].mark) for i, q in zip(ids, stage.quantities)]
        if any(q and self.markets[i].ask <= 0 for i, q in zip(ids, stage.quantities)):
            self._add_wait(stage, 'exit_price_unavailable')
            return
        fraction = min(1., float(self.config.batch_notional) / max(values)) if max(values) > 0 else 1.
        for iid, held in zip(ids, stage.quantities):
            amount = min(abs(held) * fraction, self.market_limits[iid][1])
            market = self.markets[iid]
            if bounded and market.valid_quote():
                book = market.levels(held < 0, now, self.config.max_depth_age_ms)
                amount = min(amount, self.config.execution_depth_fraction * sum(q for _, q in book))
            quantities.append(self._quantity(iid, -math.copysign(amount, held)))
            prices.append(None)
        self._submit(stage, quantities, 'exit', expected_prices=prices)

    def _submit(self, stage, quantities, action, expected_prices=None):
        self._assert_thread()
        if stage.pair not in self.stages or self._pending() or self.executing_pair not in (None, stage.pair):
            raise RuntimeError('order submission requires exclusive batch ownership and no pending orders')
        now = self.clock.timestamp_ns()
        headroom, gross_left = self._capital_headroom()
        created = []
        pending = {}
        reductions = []
        for leg, (iid, signed) in enumerate(zip(self._ids(stage.pair), quantities)):
            signed = self._quantity(iid, signed)
            if abs(signed) < float(self.instruments[iid].size_increment) / 2:
                continue
            instrument = self.instruments[iid]
            reducing = signed * stage.quantities[leg] < 0 and abs(signed) <= abs(stage.quantities[leg]) + 1e-9
            price = max(self.markets[iid].ask, self.markets[iid].mark,
                        expected_prices[leg] if expected_prices and expected_prices[leg] else 0.)
            limit = stage.native_limits[leg]
            external = self._external_quantity(iid)
            if not reducing and limit is not None and (self._instrument_quantity(iid, absolute=True) + abs(external) + abs(signed)) * price > limit + 1e-6:
                stage.next_attempt_ns = now + self.config.retry_interval_ms * 1_000_000
                self._add_wait(stage, 'native_notional_limit')
                self._record('submission_notional_block', pair=stage.pair, instrument=str(iid), limit=limit)
                return
            # 交易所按账户净仓判断reduce-only，外部数量可能缩小或反转净仓。
            net = self._instrument_quantity(iid) + external
            reduce_only = reducing and signed * net < 0 and abs(signed) <= abs(net) + 1e-9
            tags = [f'etf:{stage.pair}', f'batch:{stage.batches}', action]
            if self.exiting and reducing and not reduce_only:
                # 只减本阶段虚拟数量；NT受管停止期间按退出单放行，不平外部数量。
                tags.append('MARKET_EXIT')
            kwargs = dict(instrument_id=iid, order_side=OrderSide.BUY if signed > 0 else OrderSide.SELL,
                          quantity=instrument.make_qty(abs(signed)), reduce_only=reduce_only, tags=tags)
            order = self.order_factory.market(**kwargs)
            pending[str(order.client_order_id)] = Pending(stage.pair, str(iid), leg, signed, now, action,
                expected_price=expected_prices[leg] if expected_prices else None,
                reserved_margin=0. if reducing else margin_with_fees(signed, price, stage.native_leverages[leg], self.config.taker_fee),
                reserved_notional=0. if reducing else abs(signed) * price)
            created.append(order)
            reductions.append(reducing)
        if not created:
            stage.next_attempt_ns = now + self.config.retry_interval_ms * 1_000_000
            return
        if action == 'entry' and len(pending) != 2:
            raise RuntimeError('ETF entry requires two executable legs')
        if (sum(entry.reserved_margin for entry in pending.values()) > headroom + 1e-6 or
                sum(entry.reserved_notional for entry in pending.values()) > gross_left + 1e-6):
            stage.next_attempt_ns = now + self.config.retry_interval_ms * 1_000_000
            self._add_wait(stage, 'local_capital_reservation_insufficient')
            return
        if self.fault_reason and not all(reductions):
            return
        for entry in pending.values():
            entry.batch_id = str(created[0].client_order_id)
        self.orders.update(pending)
        if action == 'entry':
            self.entry_band_orders = {self._ids(stage.pair)[entry.leg]: entry for entry in pending.values()}
        self.executing_pair = stage.pair
        self.execution_revision += 1
        saved = self._save()
        if not saved and not all(reductions):
            for order in created:
                self.orders.pop(str(order.client_order_id))
            if action == 'entry':
                self.entry_band_orders.clear()
            self._drive()
            return
        self.batch_awaiting_completion = True
        self.dispatching = True
        try:
            submission = submit_order_batch(self, created, pending, client_id=self.exec_client)
            if submission.error is not None:
                self.log.exception('ETF order submission failed', submission.error)
                self._fail_strategy(f'submit_error:{type(submission.error).__name__}')
        finally:
            self.dispatching = False
        submitted = submission.submitted
        if submitted:
            self._record('orders_sent', pair=stage.pair, action=action, batch=stage.batches,
                     orders=[str(o.client_order_id) for o in submitted],
                     details=[{'id': str(o.client_order_id), 'instrument': str(o.instrument_id),
                               'side': str(o.side), 'order_type': str(o.order_type), 'quantity': str(o.quantity), 'price': str(o.price) if hasattr(o, 'price') else None,
                               'reduce_only': o.is_reduce_only, 'time_ns': now} for o in submitted])
        self._drive()

    @guarded_callback
    def on_order_filled(self, event):
        self._assert_thread()
        key = str(event.client_order_id)
        pending = self.orders.get(key)
        stage = self.stages.get(pending.pair) if pending else None
        unique = key, str(event.trade_id)
        if stage is None or unique in self.seen_fills:
            return
        self.seen_fills.add(unique)
        if self.focus.active and not self.focus.traded:
            self.focus.traded = True
            self._record('subscription_focus_traded', trigger=self.focus.trigger, filled_pair=stage.pair)
        size = float(event.last_qty)
        self.markets[event.instrument_id].record_fill(event.order_side == OrderSide.BUY, size, event.ts_event)
        pending.filled = float(Decimal(str(pending.filled)) + event.last_qty.as_decimal())
        signed = size if event.order_side == OrderSide.BUY else -size
        reducing = signed * stage.quantities[pending.leg] < 0
        stage.estimated_fees |= str(event.commission.currency) != 'USDT' or float(event.commission) < 0
        commission = max(0., float(event.commission)) if str(event.commission.currency) == 'USDT' else size * float(event.last_px) * self.config.taker_fee
        prior_pnl, prior_fees = stage.realized_pnl, stage.fees
        account_fill(stage, pending.leg, signed, float(event.last_px), commission)
        self.realized_pnl += stage.realized_pnl - prior_pnl
        self.fees += stage.fees - prior_fees
        self.execution_revision += 1
        stage.quantities[pending.leg] = float(Decimal(str(stage.quantities[pending.leg])) + Decimal(str(signed)))
        if reducing:
            stage.exit_failures = 0
        pending.terminal |= pending.filled >= abs(pending.quantity) - 1e-9
        if not reducing and not stage.open_notified:
            stage.open_notified = True
            self._notify_stage(stage, 'opened')
        if reducing and pending.action in ('exit', 'exit_repair', 'recovery') and not stage.exit_notified:
            stage.exit_notified = True
            self._notify_stage(stage, 'closing')
        self._save()
        self._record('fill', pair=stage.pair, order=key, qty=signed, price=float(event.last_px), action=pending.action,
                     exchange_time_ns=event.ts_event, init_ns=event.ts_init, trade_id=str(event.trade_id),
                     commission=str(event.commission), liquidity_side=str(event.liquidity_side),
                     expected_price=pending.expected_price,
                     slippage_bps=(float(event.last_px) / pending.expected_price - 1) * math.copysign(10000, signed)
                                  if pending.expected_price else None)
        if pending.terminal:
            self.ws_order_terminals.pop(key, None)
        elif pending.unresolved and self._settle_ws_terminal(key):
            return
        self._drive()

    @guarded_callback
    def _terminal(self, event, failed=False):
        self._assert_thread()
        pending = self.orders.get(str(event.client_order_id))
        stage = self.stages.get(pending.pair) if pending else None
        if stage is None or pending.terminal:
            return
        reason = getattr(event, 'reason', '')
        if type(event).__name__ in ('OrderCanceled', 'OrderExpired'):
            pending.venue_terminal_seen = True
            key = str(event.client_order_id)
            if self._settle_ws_terminal(key):
                return
            pending.unresolved = True
            self._record('order_unresolved', pair=stage.pair, order=key, reason=reason)
            self._save()
            if self.event_loop is None:
                self._query_terminal_if_needed(key)
            else:
                # 同一WS回报的原生累计量可在本次owner调度中到达。
                self.event_loop.call_soon(self._query_terminal_if_needed, key)
            return
        pending.terminal = True
        self._record('order_terminal', pair=stage.pair, order=str(event.client_order_id), event=type(event).__name__,
                     exchange_time_ns=event.ts_event, reason=getattr(event, 'reason', None))
        incomplete = pending.filled < abs(pending.quantity) - 1e-9
        if failed or (incomplete and pending.action != 'recovery'):
            self._execution_failed(stage, pending, type(event).__name__,
                                   order_id=str(event.client_order_id), exchange_reason=getattr(event, 'reason', None))
        if failed and self.venue_monitor:
            self.venue_monitor.refresh.set()
        self._save()
        self._drive()

    def on_order_accepted(self, event):
        self._assert_thread()
        if str(event.client_order_id) in self.orders:
            self._record('order_accepted', pair=self.orders[str(event.client_order_id)].pair,
                         order=str(event.client_order_id), venue_order_id=str(event.venue_order_id),
                         exchange_time_ns=event.ts_event, init_ns=event.ts_init)

    @guarded_callback
    def _receive_ws_terminal(self, resolution: OrderResolution):
        pending = self.orders.get(resolution.client_order_id)
        if not self.stopping and pending and not pending.terminal and not pending.ws_terminal_conflict:
            old = self.ws_order_terminals.get(resolution.client_order_id)
            if old is not None and old != resolution:
                self.ws_order_terminals.pop(resolution.client_order_id)
                pending.unresolved = True
                pending.ws_terminal_conflict = True
                self._record('order_ws_terminal_conflict', pair=pending.pair, order=resolution.client_order_id)
                self._query_pending(resolution.client_order_id, pending, self.clock.timestamp_ns(), immediate=True)
                return
            self.ws_order_terminals[resolution.client_order_id] = resolution
            self._settle_ws_terminal(resolution.client_order_id)

    def _settle_ws_terminal(self, key):
        resolution = self.ws_order_terminals.get(key)
        pending = self.orders.get(key)
        if resolution is None or pending is None or pending.terminal:
            return False
        order = self.cache.order(ClientOrderId(key))
        if (order is None or not order.is_closed or order.venue_order_id is None
                or order.venue_order_id.value != resolution.venue_order_id
                or abs(Decimal(str(pending.filled)) - resolution.filled) > Decimal('0.000000001')):
            return False
        self._receive_order_resolution(resolution)
        return True

    @guarded_callback
    def _query_terminal_if_needed(self, key):
        pending = self.orders.get(key)
        if not self.stopping and pending and not pending.terminal and not self._settle_ws_terminal(key):
            self._query_pending(key, pending, self.clock.timestamp_ns(), immediate=True)

    @guarded_callback
    def _receive_order_resolution(self, resolution: OrderResolution):
        self._assert_thread()
        if self.stopping:
            return
        pending = self.orders.get(resolution.client_order_id)
        if pending is None or pending.terminal:
            return
        if abs(Decimal(str(pending.filled)) - resolution.filled) > Decimal('0.000000001'):
            pending.unresolved = True
            self._record('order_resolution_mismatch', order=resolution.client_order_id,
                         native_filled=str(resolution.filled), local_filled=pending.filled)
            return
        pending.unresolved = False
        pending.terminal = True
        native = self.ws_order_terminals.pop(resolution.client_order_id, None)
        expiry_reason = resolution.expiry_reason
        expiry_ns = resolution.exchange_ns
        if native and native.filled == resolution.filled and native.status == resolution.status:
            expiry_reason = native.expiry_reason
            expiry_ns = native.exchange_ns
        price_band = (expiry_reason == '9' and pending.band_touch_ns > 0
                      and (pending.band_touch_ns + 500_000) // 1_000_000 <= expiry_ns // 1_000_000)
        stage = self.stages[pending.pair]
        if pending.filled < abs(pending.quantity) - 1e-9 and pending.action != 'recovery':
            self._execution_failed(stage, pending, 'native_' + resolution.status.lower(),
                                   order_id=resolution.client_order_id,
                                   price_band=price_band)
        self._record('order_resolved', pair=stage.pair, order=resolution.client_order_id,
                     status=resolution.status, filled=str(resolution.filled), source=resolution.source,
                     expiry_reason=expiry_reason, exchange_ns=expiry_ns, band_touch_ns=pending.band_touch_ns)
        self._save()
        self._drive()

    def on_order_rejected(self, event):
        self._terminal(event, True)

    def on_order_denied(self, event):
        self._terminal(event, True)

    def on_order_expired(self, event):
        self._terminal(event)

    def on_order_canceled(self, event):
        self._terminal(event)

    def on_order_cancel_rejected(self, event):
        self._assert_thread()
        order = self.cache.order(event.client_order_id)
        if order:
            pending = self.orders.get(str(event.client_order_id))
            if pending and not pending.terminal:
                pending.unresolved = True

    def _query_pending(self, key, pending, now, immediate=False):
        urgent = immediate or pending.venue_terminal_seen
        interval = (250_000_000 * pending.resolution_attempts
                    if urgent and pending.resolution_attempts in (1, 2) else None)
        alert = pending.poll(pending.sent_ns, now, 0 if urgent else self.config.order_timeout_ms * 1_000_000, interval)
        if alert is None:
            return
        pending.unresolved = True
        if alert:
            pending.alerted = True
            self._record('order_resolution_alert', pair=pending.pair, order=key,
                         age_ms=(now - pending.sent_ns) / 1e6)
            if self.notifier:
                try:
                    self.notifier.send(f'{self.id}:{key}:unresolved',
                                       f'ETF套利 · {pending.pair} · 订单核单超过60秒\n订单 {key}\n保留在途状态与资金预留，请核查')
                except Exception as exc:
                    self.notification_error = f'order_alert:{type(exc).__name__}'
            self._save()
        order = self.cache.order(ClientOrderId(key))
        if order is not None:
            self.query_order(order, client_id=self.exec_client)
        self._add_wait(self.stages[pending.pair], 'order_resolution_pending')

    def _watchdog(self, _event):
        self._assert_thread()
        if self.stopping:
            return
        now = self.clock.timestamp_ns()
        self._reset_execution_retries(now)
        self._poll_venue(now)
        self._receive_capital()
        if (self.capital_refresh_due_ns and now >= self.capital_refresh_due_ns and not self._pending()
                and self.capital_reader and not self.capital_inflight):
            self._request_capital(now, purpose=self.capital_purpose, pair=self.capital_event_pair)
        # 与交易所状态同频读取账户，避开在途单和开仓确认，不占用行情路径。
        poll = self.config.venue_poll_seconds * 1_000_000_000
        if (self.capital_reader and not self.capital_inflight and not self.confirmations and not self._pending()
                and now - self.external_checked_ns >= poll and now - self.capital_requested_ns >= poll):
            self._request_capital(now, purpose='external_reconciliation')
        self._pump_bootstrap(now)
        if now - self.last_health_ns >= 30_000_000_000:
            self.last_health_ns = now
            self._health(now)
        while not self.funding_mailbox.empty():
            iid, stamp, error = self.funding_mailbox.get_nowait()
            if error:
                self._record('funding_history_error', instrument=str(iid), error=error)
            else:
                market = self.markets[iid]
                market.last_funding_ns = max(stamp, market.last_funding_ns)
                market.funding_history_ready = True
        while not self.reference_mailbox.empty():
            snapshot, error = self.reference_mailbox.get_nowait()
            if error:
                self.reference_errors = {'cache': error}
                self._record('reference_update_error', error=error)
            else:
                self._apply_references(snapshot)
                self._record('reference_updated', checked_ns=snapshot.get('checked_ns'), errors=snapshot.get('errors'),
                             latest={name: data['rows'][-1]['date'] for name, data in snapshot.get('pairs', {}).items() if data['rows']})
        for key, pending in list(self.orders.items()):
            if pending.terminal:
                continue
            self._query_pending(key, pending, now)
        for name, retry in list(self.execution_retries.items()):
            if (retry.next_attempt_ns and now >= retry.next_attempt_ns and not retry.recovering and
                    not retry.halted and not self._is_paused(name) and now >= self.capital_retry_ns):
                retry.next_attempt_ns = 0
                self._market_changed(self.pairs[name].etf)
        self._drive()
        if self.focus.active and not (self.stopping or self.exiting or self.fault_reason):
            reason = self.focus.restore_reason(now, bool(self.stages), self._pending())
            if reason:
                self._focus_end(reason)
        if self.fault_reason and not self.stages:
            self._request_node_stop()

        if self.recorder:
            self.recorder.end_due(now, self.stages)
            if now - self.last_capture_state_ns >= 1_000_000_000:
                self.last_capture_state_ns = now
                for name in self.recorder.active:
                    self._decision(name, 'state_sample')
            self.recorder.flush()
            issue = self.recorder.error, self.recorder.dropped
            if issue != self.capture_issue and (issue[0] or issue[1]) and (
                    self.capture_issue is None or now - self.last_capture_issue_ns >= 30_000_000_000):
                self.capture_issue = issue
                self.last_capture_issue_ns = now
                self.log.error(f'capture_issue error={issue[0]} dropped={issue[1]}; trading continues')

    def _health(self, now):
        capital = self._capital_status(now)
        ages = sorted(self.quote_ages_ms)
        pairs = {}
        for name in self.pairs:
            stage = self.stages.get(name)
            fair = stage.fair if stage else self._fair(name, now)
            etf, under = (self.markets[i] for i in self._ids(name))
            gap, entry_signal = None, None
            if fair and etf.bid > 0 and under.bid > 0:
                positive, negative = entry_gap(fair, etf, under, 1), entry_gap(fair, etf, under, -1)
                gap = max(positive, negative)
                entry_signal = (positive if stage.side > 0 else negative) if stage else gap
            above_cap = entry_signal is not None and entry_signal > self.config.entry_gap_cap
            pairs[name] = {'anchor_ready': fair is not None, 'correction': fair.baseline if fair else None,
                           'entry_quote_ready': self._entry_market_ready(name),
                           'baseline': self.baselines[name].describe(),
                           'fresh': self._quotes_ready(name), 'entry_blocked': above_cap or self._blocked(name, now),
                           'entry_gap_over_cap': above_cap, 'gap': gap,
                           'entry_price_band_wait': self.entry_price_wait.get(name),
                           'subscription_suspended': name in self.focus.suspended}
        self._record('health', ready=self.ready, bootstrap_remaining=[str(i) for i in self.bootstrap_remaining],
                     audit_failed=self.audit_failed,
                     available_usdt=capital['local_headroom'], capital=capital,
                     venue={'checked_ns': self.venue_checked_ns, 'error': self.venue_error,
                            'worker_alive': self.venue_monitor.worker.is_alive() if self.venue_monitor else False,
                            'events': [asdict(e) for e in self.events]}, paused=sorted(self.paused),
                     external_paused=sorted(self.external_pairs), external=self._external_status(),
                     subscription_focus=self.focus.status(now),
                     stages=list(self.stages), executing_pair=self.executing_pair,
                     execution_retries={name: asdict(retry) for name, retry in self.execution_retries.items()},
                     pending=sum(not p.terminal for p in self.orders.values()),
                     stats=dict(self.stats), pairs=pairs, capture=self.recorder.status() if self.recorder else None,
                     notifications=self._notification_status(),
                     fault=self.fault_reason, state_failed=self.state_failed,
                     references={'worker_alive': self.reference_worker.is_alive() if self.reference_worker else False,
                                 'errors': self.reference_errors},
                     quote_age_ms={'p50': ages[len(ages)//2], 'p99': ages[min(len(ages)-1, int(len(ages)*.99))], 'max': ages[-1]} if ages else None,
                     markets={str(i): {'quote_age_ms': (now-m.quote_ns)/1e6 if m.quote_ns else None,
                                      'depth_age_ms': (now-m.depth_ns)/1e6 if m.depth_ns else None,
                                      'funding_ready': m.funding_history_ready,
                                      'funding_age_ms': (now-m.funding_seen_ns)/1e6 if m.funding_seen_ns else None}
                              for i, m in self.markets.items()})

    def _notification_status(self):
        if not self.config.wecom_notifications:
            return None
        try:
            status = self.notifier.status() if self.notifier else {'worker_alive': False}
        except Exception as exc:
            self.notification_error = f'status:{type(exc).__name__}'
            status = {'worker_alive': False}
        return {**status, 'strategy_error': self.notification_error}

    # 仅在批次对冲完成后检查实际持仓，每个阶段各档位投递一次。
    def _notify_entry_progress(self, stage):
        if not self.config.wecom_notifications or stage.budget <= 0:
            return
        gross = sum(abs(q) * average for q, average in zip(stage.quantities, stage.average_prices))
        progress = 100 * gross / stage.budget
        for level in (25, 50, 75):
            if level > stage.entry_progress_notified and progress + 1e-9 >= level:
                stage.entry_progress_notified = level
                self._notify_stage(stage, 'progress', level=level, progress=progress)

    # 通知边界隔离格式化与发送异常，交易流程继续执行。
    def _notify_stage(self, stage, kind, reason=None, *, level=None, progress=None):
        try:
            return self._send_stage_notification(stage, kind, reason, level=level, progress=progress)
        except Exception as exc:
            self.notification_error = f'send:{type(exc).__name__}'
            self.log.error(f'WeCom notification failed pair={stage.pair} kind={kind} error={type(exc).__name__}')
            return False

    def _send_stage_notification(self, stage, kind, reason=None, *, level=None, progress=None):
        if self.notifier is None:
            return True
        now = self.clock.timestamp_ns()
        stamp = datetime.fromtimestamp(now / 1e9, LOCAL_TZ).strftime('%m-%d %H:%M:%S')
        opened = datetime.fromtimestamp(stage.started_ns / 1e9, LOCAL_TZ).strftime('%m-%d %H:%M:%S.%f')
        title = f'仓位达到{level}%' if kind == 'progress' else {
            'opened': '开始开仓', 'closing': '开始平仓', 'closed': '完全平仓'}[kind]
        pair = self.pairs[stage.pair]
        directions = [-stage.side, stage.side * math.copysign(1, stage.hedge_slope)]
        legs = ' / '.join(f'{"多" if side > 0 else "空"} {self._symbol(iid)}'
                          for iid, side in zip((pair.etf, pair.underlying), directions))
        lines = [f'ETF套利 · {stage.pair} · {title}',
                 f'{stamp} 北京时间', legs, f'阶段开始 {opened}']
        if kind == 'opened':
            lines += [f'阶段名义预算 {stage.budget:,.2f} USDT',
                      f'首次成交后持仓 {stage.quantities[0]:.8g} / {stage.quantities[1]:.8g}']
        elif kind == 'progress':
            gross = sum(abs(q) * average for q, average in zip(stage.quantities, stage.average_prices))
            lines += [f'当前建仓进度 {progress:.1f}%', f'持仓名义额 {gross:,.2f} USDT',
                      f'阶段名义预算 {stage.budget:,.2f} USDT', f'累计开仓批数 {stage.batches}']
        else:
            reason = reason or stage.exit_reason or 'reversion'
            reasons = {'reversion': '价差回归', 'scheduled_close': '收盘前退出', 'managed_stop': '策略停止',
                       'restart_recovery': '重启恢复', 'hedge_timeout': '对冲超时',
                       'execution_recovery': '执行异常回退', 'entry_rejected': '开仓失败',
                       'position_mismatch': '仓位核对异常'}
            lines += [f'退出原因 {reasons.get(reason, reason)}',
                      f'阶段时长 {(now - stage.started_ns) / 60e9:.1f} 分钟',
                      f'累计开仓批数 {stage.batches}',
                      f'已实现盈亏 {stage.realized_pnl:+.4f} USDT',
                      f'{"估算手续费" if stage.estimated_fees else "手续费"} {stage.fees:.4f} USDT']
            if kind == 'closing':
                lines += [f'首笔平仓后剩余数量 {stage.quantities[0]:.8g} / {stage.quantities[1]:.8g}']
            else:
                lines += [f'交易净盈亏 {stage.realized_pnl - stage.fees:+.4f} USDT',
                          '双腿仓位、在途订单已清零',
                          '组合状态 ' + ('已暂停' if stage.pause_after_exit else '继续监控')]
        event = f'{kind}-{level}' if kind == 'progress' else kind
        accepted = self.notifier.send(f'{self.id}:{stage.pair}:{stage.started_ns}:{event}', '\n'.join(lines))
        if not accepted:
            self.log.error(f'WeCom notification rejected pair={stage.pair} kind={kind}')
        return accepted

    def _finish(self, stage):
        self._assert_thread()
        if stage is None:
            return
        if self._pending() or not self._flat(stage):
            raise RuntimeError('stage completion requires no pending orders and flat quantities')
        actual = self._position_quantities(stage.pair)
        if any(self._unexplained(iid, q) for iid, q in zip(self._ids(stage.pair), actual)):
            if stage.wait_reason != 'position_reconciliation_required':
                for iid in self._ids(stage.pair):
                    for name in self.by_instrument[iid]:
                        self._pause_pair(name, 'position_reconciliation_required')
                self._add_wait(stage, 'position_reconciliation_required')
                self._record('position_reconciliation_required', pair=stage.pair, cached=actual,
                             virtual=stage.quantities)
                self._save()
            return
        reason = stage.exit_reason or 'reversion'
        retry = self.execution_retries.get(stage.pair)
        if not stage.exit_reason and retry and retry.recovering:
            reason = 'execution_recovery'
        elif not stage.exit_reason and stage.pause_after_exit:
            reason = 'entry_rejected'
        self._execution_balanced(stage)
        stage.pause_after_exit |= stage.pair in self.paused
        if stage.pause_after_exit:
            self.paused.add(stage.pair)
        if stage.open_notified or stage.exit_notified or stage.realized_pnl or stage.fees:
            self._notify_stage(stage, 'closed', reason=reason)
        self._record('stage_closed', pair=stage.pair, batches=stage.batches,
                     reason=reason,
                     duration_ms=(self.clock.timestamp_ns() - stage.started_ns) / 1e6, paused=stage.pause_after_exit)
        self.stages.pop(stage.pair)
        self._drop_entry_confirmation(stage.pair)
        self._drop_exit_confirmation(stage)
        removed = {key for key, order in self.orders.items() if order.pair == stage.pair}
        for key in removed:
            self.ws_order_terminals.pop(key, None)
        self.entry_band_orders = {iid: order for iid, order in self.entry_band_orders.items() if order.pair != stage.pair}
        self.orders = {key: order for key, order in self.orders.items() if key not in removed}
        self.seen_fills = {fill for fill in self.seen_fills if fill[0] not in removed}
        if self.executing_pair == stage.pair:
            self.executing_pair = None
        self._save()

    def _instrument_quantity(self, iid, excluding=None, absolute=False):
        quantities = (Decimal(str(stage.quantities[self._ids(name).index(iid)]))
                      for name, stage in self.stages.items() if name != excluding and iid in self._ids(name))
        return float(sum((abs(q) if absolute else q for q in quantities), Decimal(0)))

    def _position_quantities(self, name):
        return [float(sum((p.signed_decimal_qty() for p in self.cache.positions_open(instrument_id=iid, strategy_id=self.id)), Decimal(0))) - self._instrument_quantity(iid, excluding=name)
                for iid in self._ids(name)]

    def _has_shared_position(self, name):
        return any(other != name and iid in self._ids(other) and
                   abs(stage.quantities[self._ids(other).index(iid)]) > 1e-9
                   for iid in self._ids(name) for other, stage in self.stages.items())

    def _record(self, kind, **values):
        record = {'time_ns': self.clock.timestamp_ns(), 'kind': kind, **values}
        if self.recorder:
            name = values.get('pair') or self.executing_pair
            captured = dict(values)
            if name in self.pairs:
                captured['state'] = self._capture_state(name, record['time_ns'])
            self.recorder.event(kind, record['time_ns'], **captured)
        if self.audit:
            try:
                self.audit.write(json.dumps(record, ensure_ascii=False, separators=(',', ':')) + '\n')
            except OSError as exc:
                stream, self.audit = self.audit, None
                self.log.exception('ETF audit write failed', exc)
                try:
                    stream.close()
                except OSError:
                    pass
                self.audit_failed = True
                if self.notifier:
                    try:
                        self.notifier.send(f'{self.id}:audit_failed', 'ETF套利 · 审计写入失败\n已暂停新增风险，现有仓位继续退出。')
                    except Exception as notify_error:
                        self.notification_error = f'audit_alert:{type(notify_error).__name__}'
        if kind in ['started', 'stage_open', 'stage_closed', 'exit_requested', 'baseline_anchor_missing']:
            self.log.info(json.dumps(record, ensure_ascii=False))

    def _save(self):
        self._assert_thread()
        if not self.startup_complete:
            return True
        if self.state_failed:
            return False
        payload = {'version': 2, 'strategy_id': str(self.id),
                   'stages': {name: asdict(stage) for name, stage in self.stages.items()},
                   'executing_pair': self.executing_pair,
                   'capital': asdict(self.capital_state) if self.capital_state else None,
                   'realized_pnl': self.realized_pnl, 'fees': self.fees,
                   'orders': {key: asdict(value) for key, value in self.orders.items()},
                   'paused': sorted(self.paused), 'seen_fills': list(self.seen_fills),
                   'external': self.external, 'external_paused': sorted(self.external_pairs),
                   'external_checked_ns': self.external_checked_ns,
                   'execution_retries': {name: asdict(retry) for name, retry in self.execution_retries.items()},
                   'fault': self.fault_reason, 'stopped': self.stopping,
                   'control_generation': self.started_ns if self.event_loop is not None else None,
                   'event_epochs': self.pair_epochs, 'special_events': [asdict(e) for e in self.events]}
        try:
            write_state(self.state_path, payload)
            return True
        except (OSError, ValueError, TypeError) as exc:
            self.state_failed = True
            self.log.exception('ETF checkpoint write failed', exc)
            if not self.is_running:
                raise
            self._fail_strategy(f'checkpoint_failed:{type(exc).__name__}')
            return False

    def _recover(self):
        positions = {iid: float(sum((p.signed_decimal_qty() for p in self.cache.positions_open(instrument_id=iid)), Decimal(0)))
                     for iid in self.markets}
        live_orders = {str(o.client_order_id): o for iid in self.markets
                       for o in self.cache.orders_open(instrument_id=iid) + self.cache.orders_inflight(instrument_id=iid)}
        checkpoint = read_state(self.state_path)
        saved_keys = set(checkpoint['orders']) if checkpoint else set()
        external_order_ids = {order.instrument_id for key, order in live_orders.items() if key not in saved_keys}
        live_orders = {key: order for key, order in live_orders.items() if key in saved_keys}
        if checkpoint:
            payload = checkpoint
            if payload['version'] not in (1, 2) or payload['strategy_id'] != str(self.id):
                raise RuntimeError('state identity mismatch')
            # 外部隔离跨重启保留，缓存为零也须等原生账户确认后才解除。
            self.external = self._load_external(payload.get('external', {}))
            # 未决原单缺少缓存或成交账不同步时保留检查点，交由人工核单后恢复。
            for key, saved in payload['orders'].items():
                if saved['terminal']:
                    continue
                order = self.cache.order(ClientOrderId(key))
                if order is None or order.strategy_id != self.id or abs(float(order.filled_qty) - saved['filled']) > 1e-9:
                    raise RuntimeError(f'restart requires original order reconciliation: {key}')
                live_orders[key] = order
            self.paused = set(payload['paused']).intersection(self.pairs)
            self.execution_retries = {name: ExecutionRetry(**values) for name, values in
                                      payload.get('execution_retries', {}).items() if name in self.pairs}
            self.seen_fills = {tuple(fill) for fill in payload['seen_fills']}
            from .special_events import SpecialEvent
            self.events = tuple(SpecialEvent(**{**e, 'symbols': tuple(e['symbols'])}) for e in payload.get('special_events', []))
            self.pair_epochs.update(payload.get('event_epochs', {}))
            saved_stages = payload['stages'] if payload['version'] == 2 else (
                {payload['stage']['pair']: payload['stage']} if payload['stage'] else {})
            self.realized_pnl, self.fees = payload.get('realized_pnl', 0.), payload.get('fees', 0.)
            for name, saved in saved_stages.items():
                saved['fair'] = FairValue(**saved['fair'])
                if name not in self.pairs or saved['pair'] != name:
                    raise RuntimeError('recovered pair absent from configuration')
                self.stages[name] = Stage(**saved)
                self.stages[name].exit_candidate_ns = 0
                # 旧检查点已持仓的阶段沿用原有阶段，避免恢复后重复开仓提醒。
                self.stages[name].open_notified |= any(saved['quantities']) or bool(saved.get('fees'))
            self.executing_pair = payload.get('executing_pair') if payload['version'] == 2 else next(iter(self.stages), None)
            if self.stages:
                staged = {iid for stage in self.stages.values() for iid in self._ids(stage.pair)}
                # 清仓已完成但最后检查点未落盘时，以已核对的空仓结束旧阶段；已登记外部数量不计入。
                if not live_orders and all(abs(positions[iid] - self._external_quantity(iid)) <
                                           float(self.instruments[iid].size_increment) / 2 for iid in staged):
                    for stage in self.stages.values():
                        stage.quantities = [0., 0.]
                if self.executing_pair:
                    if self.executing_pair not in self.stages:
                        raise RuntimeError('recovered batch owner absent from stages')
                    actual = self._position_quantities(self.executing_pair)
                    owner = self.stages[self.executing_pair]
                    if any(self._unexplained(iid, a - b) for a, b, iid in zip(actual, owner.quantities, self._ids(owner.pair))):
                        raise RuntimeError('checkpoint position requires manual reconciliation')
                # 阶段合约上未登记的差异无法区分漏记成交与外部仓位，保持严格核对。
                if any(iid in staged and str(iid) not in self.external and
                       abs(q - self._instrument_quantity(iid)) >= float(self.instruments[iid].size_increment) / 2
                       for iid, q in positions.items()):
                    raise RuntimeError('recovered portfolio differs from exchange positions')
                owners = set()
                for key, order in live_orders.items():
                    key = str(order.client_order_id)
                    saved = payload['orders'].get(key)
                    owner = saved['pair'] if saved else None
                    if owner not in self.stages or order.instrument_id not in self._ids(owner):
                        raise RuntimeError('recovered order has no matching stage')
                    owners.add(owner)
                    self.orders[key] = Pending(**saved)
                    if 'reserved_notional' not in saved:
                        leg = self.orders[key]
                        leg.reserved_notional = leg.reserved_margin * self.stages[owner].native_leverages[leg.leg]
                    self.orders[key].terminal = False
                    self.orders[key].unresolved = True
                    self.orders[key].checked_ns = 0
                if len(owners) > 1 or (owners and owners != {self.executing_pair}):
                    raise RuntimeError('recovered orders violate serial batch ownership')
                for stage in self.stages.values():
                    stage.exit_reason = 'restart_recovery'
                    stage.phase = 'exit'
                    stage.exit_started_ns = self.clock.timestamp_ns()
                    stage.repair_deadline_ns = 0
                    stage.pause_after_exit = True
                    stage.next_attempt_ns = 0
        if live_orders and not self.stages:
            raise RuntimeError('startup requires flat configured instruments or matching recovery state')
        # 其余差异均为外部数量：不并入阶段、不平仓，只暂停相关组合。
        now = self.clock.timestamp_ns()
        for iid, quantity in positions.items():
            unknown = quantity - self._instrument_quantity(iid)
            if abs(unknown) >= float(self.instruments[iid].size_increment) / 2 or str(iid) not in self.external:
                self._update_external(str(iid), unknown,
                                      iid in external_order_ids or bool(self.external.get(str(iid), {}).get('open_orders')),
                                      'startup_cache', now)
        for key in self.external.keys() - self.instrument_keys.keys():
            self._record('external_unconfigured_retained', instrument=key, record=self.external[key])
        self._external_changed()
        self._save()

    def on_stop(self):
        self._assert_thread()
        self.stopping = True
        if self.msgbus.is_subscribed(f'events.order_resolution.{self.id}', self._receive_order_resolution):
            self.msgbus.unsubscribe(f'events.order_resolution.{self.id}', self._receive_order_resolution)
        if self.msgbus.is_subscribed(f'events.order_ws_terminal.{self.id}', self._receive_ws_terminal):
            self.msgbus.unsubscribe(f'events.order_ws_terminal.{self.id}', self._receive_ws_terminal)
        self.background_stop.set()
        for name in list(self.clock.timer_names):
            if name.startswith('etf.'):
                self.cancel_timer_if_active(name)
        if self.startup_failed:
            self._close_resources()
            return
        if not self._pending() and (
                (not self.cache.positions_open(strategy_id=self.id) and not self.cache.orders_open(strategy_id=self.id)
                 and not self.cache.orders_inflight(strategy_id=self.id))
                or (all(self._flat(stage) for stage in self.stages.values()) and self._external_only_residual())):
            for stage in self.stages.values():
                self._execution_balanced(stage)
                if stage.open_notified or stage.exit_notified or stage.realized_pnl or stage.fees:
                    self._notify_stage(stage, 'closed', reason=stage.exit_reason or 'managed_stop')
                self._record('stage_closed', pair=stage.pair, batches=stage.batches,
                             reason=stage.exit_reason or 'managed_stop',
                             duration_ms=(self.clock.timestamp_ns() - stage.started_ns) / 1e6,
                             paused=stage.pause_after_exit)
                if stage.pause_after_exit:
                    self.paused.add(stage.pair)
            self.stages.clear()
            self.orders.clear()
            self.executing_pair = None
        self._save()
        self._record('stopped', stats=self.stats, remaining={name: asdict(s) for name, s in self.stages.items()},
                     subscription_focus=self.focus.status(self.clock.timestamp_ns()))
        self._close_resources()

    def _close_resources(self):
        if self.pair_control:
            self.pair_control.cancel()
            self.pair_control = None
        notifier, self.notifier = self.notifier, None
        if notifier:
            try:
                notifier.close()
            except Exception as exc:
                self.notification_error = f'close:{type(exc).__name__}'
                self.log.error(f'WeCom notification close failed error={type(exc).__name__}')
        if self.capital_reader:
            self.capital_reader.close()
        if self.venue_monitor:
            self.venue_monitor.close()
        if self.recorder:
            status = self.recorder.close(self.clock.timestamp_ns())
            self.recorder = None
            self._record('capture_stopped', status=status)
        if self.audit:
            stream, self.audit = self.audit, None
            try:
                stream.close()
            except OSError as exc:
                self.log.exception('ETF audit close failed', exc)
        if self.runtime_lock:
            self.runtime_lock.close()
            self.runtime_lock = None

    def stop(self):
        # NT的_pending_stop不可从Python读取，记录受管停止以区分单独的market_exit。
        self.stop_requested = True
        super().stop()

    def on_market_exit(self):
        self._assert_thread()
        self.exiting = True
        self.confirmations.clear()
        self.confirmed.clear()
        if self.startup_failed:
            return
        for stage in list(self.stages.values()):
            self._exit(stage, 'managed_stop')
        self._drive()

    # NT的market_exit会逐合约调用close_position，统一转入双腿批次调度。
    def close_position(self, position, client_id=None, tags=None, time_in_force=TimeInForce.GTC,
                       reduce_only=True, quote_quantity=False, params=None):
        if self.exiting:
            self._drive()
            return
        super().close_position(position, client_id, tags, time_in_force, reduce_only, quote_quantity, params)

    # NT的market_exit会按合约发送全撤，交易所会一并撤掉同账户外部挂单；只撤本策略登记的订单。
    def cancel_all_orders(self, instrument_id, order_side=OrderSide.NO_ORDER_SIDE, client_id=None, params=None):
        for order in self.cache.orders_open(instrument_id=instrument_id, strategy_id=self.id):
            pending = self.orders.get(str(order.client_order_id))
            if order_side != OrderSide.NO_ORDER_SIDE and order.side != order_side:
                continue
            if pending is None:
                self._record('external_order_preserved', instrument=str(instrument_id), order=str(order.client_order_id))
            elif not pending.terminal:
                self.cancel_order(order, client_id=client_id, params=params)

    # NT自带退出检查也由LiveClock触发，退出收尾必须回到同一线程。
    def _check_market_exit(self, event):
        if self.stopping:
            return
        if self.event_loop is not None and threading.get_ident() != self.owner_thread:
            try:
                self.event_loop.call_soon_threadsafe(self._check_market_exit, event)
            except RuntimeError:
                if not self.stopping:
                    raise
            return
        self._assert_thread()
        if self._pending() or self.stages:
            self._drive()
            return
        # 本策略阶段和订单已清零，NT缓存只剩已隔离外部数量时，基类会反复close_position直至次数上限。
        # 直接Actor.stop：先执行on_stop，再由Actor._stop取消全部计时器(含MARKET_EXIT_CHECK)；
        # 已排队的旧检查回调由stopping标记和NT的RUNNING状态检查丢弃。
        if self.stop_requested and self.is_running and self.is_exiting() and self._external_only_residual():
            self._record('market_exit_external_residual', instruments=sorted(self.external))
            Actor.stop(self)
            return
        super()._check_market_exit(event)
