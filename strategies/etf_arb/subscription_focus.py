"""ETF实时订阅聚焦的纯状态；不调用NT，只在入场确认开始和看门狗低频检查时使用。"""
from dataclasses import dataclass, field

RETAIN_GAP = 0.018
QUIET_NS = 180_000_000_000
STREAMS = ('quote_ticks:L1 bookTicker', 'order_book_deltas:L2_MBP depth=5 update_speed=100',
           'custom_data:BinanceFuturesMarkPriceUpdate markPrice@1s')
KEPT_STREAMS = ('bars:1-MINUTE-LAST-EXTERNAL kline_1m',)


def plan(gaps, trigger, owned, pair_ids, retain_gap=RETAIN_GAP):
    """返回保留组合、暂停组合和可退订合约；共享腿只要被保留组合使用就继续订阅。"""
    retained = {trigger, *owned} | {name for name, gap in gaps.items() if gap >= retain_gap}
    suspended = set(pair_ids) - retained
    required = {iid for name in retained for iid in pair_ids[name]}
    released = {iid for name in suspended for iid in pair_ids[name]} - required
    return frozenset(retained), frozenset(suspended), frozenset(released)


@dataclass
class SubscriptionFocus:
    entry_gap: float
    quiet_ns: int = QUIET_NS
    active: bool = False
    started_ns: int = 0
    trigger: str = ''
    retained: frozenset = frozenset()
    suspended: frozenset = frozenset()
    released: frozenset = frozenset()
    monitored: set = field(default_factory=set)
    above: set = field(default_factory=set)
    quiet_since: int | None = None
    traded: bool = False
    cycles: int = 0

    def start(self, now, trigger, retained, suspended, released):
        self.active, self.started_ns, self.trigger = True, now, trigger
        self.retained, self.suspended, self.released = retained, suspended, released
        self.monitored, self.above = {trigger}, {trigger}
        self.quiet_since, self.traded = None, False
        self.cycles += 1

    # 保留组合新开始的入场确认计入未结信号。
    def signal(self, name):
        self.monitored.add(name)
        self.above.add(name)
        self.quiet_since = None

    # 超过上限的信号仍不低于入场阈值，继续阻止静默计时。
    def observe(self, name, gap, now):
        if name not in self.monitored:
            return
        if gap >= self.entry_gap:
            self.above.add(name)
            self.quiet_since = None
        else:
            self.above.discard(name)
            if not self.above and self.quiet_since is None:
                self.quiet_since = now

    # 聚焦期间新增需保护的组合转为保留，返回需要重新订阅的合约。
    def promote(self, names, pair_ids):
        promoted = self.suspended.intersection(names)
        if not promoted:
            return frozenset(), frozenset()
        self.retained, self.suspended = self.retained | promoted, self.suspended - promoted
        restored = self.released.intersection(iid for name in promoted for iid in pair_ids[name])
        self.released = self.released - restored
        return promoted, restored

    def restore_reason(self, now, owned, pending):
        if not self.active or pending:
            return None
        if self.traded:
            return None if owned else 'traded_and_exited'
        if self.quiet_since is not None and now - self.quiet_since >= self.quiet_ns:
            return 'signals_quiet'
        return None

    def end(self):
        self.active, self.trigger = False, ''
        self.retained = self.suspended = self.released = frozenset()
        self.monitored, self.above = set(), set()
        self.quiet_since, self.traded = None, False

    def status(self, now):
        return {'active': self.active, 'cycles': self.cycles, 'trigger': self.trigger or None,
                'started_ns': self.started_ns if self.active else None,
                'retained_pairs': sorted(self.retained), 'suspended_pairs': sorted(self.suspended),
                'unsubscribed_instruments': sorted(map(str, self.released)),
                'unsubscribed_streams': list(STREAMS) if self.active else [],
                'kept_streams': list(KEPT_STREAMS), 'monitored_signals': sorted(self.monitored),
                'signals_at_or_above_entry': sorted(self.above), 'quiet_since_ns': self.quiet_since,
                'quiet_remaining_ms': (max(0, self.quiet_ns - (now - self.quiet_since)) / 1e6
                                       if self.quiet_since is not None else None),
                'traded': self.traded}
