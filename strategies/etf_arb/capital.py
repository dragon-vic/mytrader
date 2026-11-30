"""账户快照确定资金基数，快照之间用成交、在途预留和本地行情记账。"""
import math
from dataclasses import dataclass


@dataclass
class CapitalState:
    cash: float
    pnl: float
    realized: float
    fees: float
    checked_ns: int
    # 快照时本地估算的外部持仓市值，以及未配置合约和外部挂单的固定占用。
    external_value: float = 0.
    external_margin: float = 0.
    external_gross: float = 0.


def portfolio_risk(stages, markets, pairs):
    pnl, margin, gross = 0., 0., 0.
    for stage in stages.values():
        pair = pairs[stage.pair]
        for quantity, average, iid, leverage in zip(stage.quantities, stage.average_prices,
                                                    (pair.etf, pair.underlying), stage.native_leverages):
            if not quantity:
                continue
            market = markets[iid]
            if min(market.bid, market.ask) <= 0:
                return float('-inf'), float('inf'), float('inf')
            price = market.bid if quantity > 0 else market.ask
            pnl += quantity * (price - average)
            notional = abs(quantity) * max(average, market.ask, market.mark)
            margin += notional / leverage
            gross += notional
    return pnl, margin, gross


# 配置合约上的外部数量按本地行情逐合约取绝对名义，多空之间不抵消。
def external_risk(external, markets):
    value, margin, gross = 0., 0., 0.
    for iid, (quantity, leverage) in external.items():
        if not quantity:
            continue
        market = markets[iid]
        if min(market.bid, market.ask) <= 0 or not leverage > 0:
            return float('-inf'), float('inf'), float('inf')
        value += quantity * (market.bid if quantity > 0 else market.ask)
        notional = abs(quantity) * max(market.ask, market.mark)
        margin += notional / leverage
        gross += notional
    return value, margin, gross


def _native(row, key):
    value = float(row.get(key) or 0)
    if not math.isfinite(value):
        raise ValueError(f'invalid native account value {key}')
    return value


def account_capital(snapshot, configured, owned, own_margin, external, markets):
    """availableBalance已扣除全部初始保证金并含全部未实现盈亏，各项占用只加回一次。

    configured: 原生symbol到配置合约；owned: 有阶段的合约；external: 配置合约外部(数量, 杠杆)。
    返回(cash, 外部持仓本地市值, 固定外部保证金, 固定外部名义)。
    """
    owned_credit = other_credit = fixed_margin = fixed_gross = 0.
    for symbol, row in snapshot.positions.items():
        initial = max(0., _native(row, 'initialMargin'))
        orders = max(0., _native(row, 'openOrderInitialMargin'))
        position_margin = max(0., initial - orders)
        leverage = _native(snapshot.configs.get(symbol, {}), 'leverage')
        # 调用方在无本策略在途单时读取，挂单保证金全部属于外部挂单。
        other_credit += orders
        fixed_margin += orders
        fixed_gross += orders * leverage
        iid = configured.get(symbol)
        if iid is None:
            other_credit += position_margin
            fixed_margin += position_margin
            fixed_gross += abs(_native(row, 'notional'))
        elif iid in owned:
            owned_credit += position_margin
        elif iid in external:
            other_credit += position_margin
        else:
            # 未隔离的零头仓位按固定占用处理，不形成无对应扣减的加回。
            other_credit += position_margin
            fixed_margin += position_margin
            fixed_gross += abs(_native(row, 'notional'))
    overlap = {iid: value for iid, value in external.items() if iid in owned}
    _, overlap_margin, _ = external_risk(overlap, markets)
    value, _, _ = external_risk(external, markets)
    cash = snapshot.available + min(owned_credit, own_margin + overlap_margin) + other_credit
    return cash, value, fixed_margin, fixed_gross


def capital_headroom(capital, stages, orders, markets, pairs, realized, fees, fraction, gross_leverage, external=None):
    if capital is None:
        return 0., 0.
    pnl, margin, gross = portfolio_risk(stages, markets, pairs)
    value, external_margin, external_gross = external_risk(external or {}, markets)
    equity = (capital.cash + realized - capital.realized - (fees - capital.fees) + pnl - capital.pnl
              + value - capital.external_value)
    margin += external_margin + capital.external_margin
    gross += external_gross + capital.external_gross
    for order in orders.values():
        if not order.terminal:
            remaining = max(0., 1 - order.filled / abs(order.quantity))
            margin += order.reserved_margin * remaining
            gross += order.reserved_notional * remaining
    usable = equity * fraction
    return max(0., usable - margin), max(0., usable * gross_leverage - gross)


def account_fill(stage, leg, signed, price, fee):
    held, average = stage.quantities[leg], stage.average_prices[leg]
    if held * signed < 0:
        stage.realized_pnl += min(abs(signed), abs(held)) * (price - average) * (1 if held > 0 else -1)
    if held * signed >= 0:
        stage.average_prices[leg] = (abs(held) * average + abs(signed) * price) / (abs(held) + abs(signed))
    elif abs(signed) > abs(held):
        stage.average_prices[leg] = price
    elif abs(signed) == abs(held):
        stage.average_prices[leg] = 0.
    stage.fees += fee
