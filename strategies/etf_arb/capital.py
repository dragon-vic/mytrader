"""每阶段一次账户读取，阶段内使用成交与在途预留记账。"""
from dataclasses import dataclass


@dataclass
class CapitalState:
    cash: float
    pnl: float
    realized: float
    fees: float
    checked_ns: int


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


def capital_headroom(capital, stages, orders, markets, pairs, realized, fees, fraction, gross_leverage):
    if capital is None:
        return 0., 0.
    pnl, margin, gross = portfolio_risk(stages, markets, pairs)
    equity = capital.cash + realized - capital.realized - (fees - capital.fees) + pnl - capital.pnl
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
