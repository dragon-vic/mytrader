from __future__ import annotations

import os
from decimal import Decimal
from math import isfinite
from typing import Any

from dotenv import load_dotenv
from nautilus_trader.adapters.binance.common.enums import BinanceAccountType
from nautilus_trader.adapters.binance.common.enums import BinanceEnvironment
from nautilus_trader.adapters.binance.common.symbol import BinanceSymbol
from nautilus_trader.adapters.binance.config import BinanceDataClientConfig
from nautilus_trader.adapters.binance.config import BinanceExecClientConfig
from nautilus_trader.adapters.binance.config import BinanceInstrumentProviderConfig
from nautilus_trader.adapters.binance.factories import BinanceLiveDataClientFactory
from nautilus_trader.adapters.binance.factories import BinanceLiveExecClientFactory
from adapters.binance_execution import ConfirmedBinanceExecFactory
from nautilus_trader.adapters.binance.futures.enums import BinanceFuturesMarginType
from nautilus_trader.config import RoutingConfig
from nautilus_trader.model.identifiers import Venue

from adapters.common import LiveContext
from adapters.common import load_ids
from adapters.common import market_dict
from adapters.common import normalize_markets
from utils.constants import PROJECT_ROOT

BINANCE_FUTURES_URL = "https://fapi.binance.com"


# NT通用数量字段使用LOT_SIZE；市价单额外检查MARKET_LOT_SIZE。
def market_order_limits(instrument) -> tuple[float, float]:
    filters = {item['filterType']: item for item in instrument.info['filters']}
    market = filters['MARKET_LOT_SIZE']
    step = Decimal(market['stepSize'])
    if step and step != instrument.size_increment.as_decimal():
        raise ValueError(f'{instrument.id}: market and limit quantity increments differ')
    minimum = max(float(instrument.min_quantity), float(market['minQty']))
    maximum = min(float(instrument.max_quantity), float(market['maxQty']))
    if not 0 < minimum <= maximum:
        raise ValueError(f'{instrument.id}: invalid market quantity bounds')
    return minimum, maximum


def market_order_price_band(info) -> tuple[float, float]:
    percent = next((item for item in info['filters'] if item['filterType'] == 'PERCENT_PRICE'), {})
    lower = float(percent['multiplierDown'])
    upper = float(percent['multiplierUp'])
    take = float(info['marketTakeBound'])
    if not (isfinite(upper) and 0 < lower <= 1 <= upper and 0 < take < 1):
        raise ValueError('invalid Binance market order price band')
    return max(lower, 1 - take), min(upper, 1 + take)


def credentials() -> tuple[str, str]:
    load_dotenv(PROJECT_ROOT / ".env")
    names = ("BINANCE_FUTURES_API_KEY", "BINANCE_FUTURES_API_SECRET")
    for name in names:
        if not os.environ.get(name, "").strip():
            raise ValueError(f"Missing Binance credential: {name}")
    return os.environ[names[0]], os.environ[names[1]]


# 把 Binance 短 symbol 展开为 live 层统一使用的 InstrumentId。
def normalize_client(cfg: dict[str, Any]) -> None:
    if 'confirmed_orders' in cfg and type(cfg['confirmed_orders']) is not bool:
        raise TypeError('binance.confirmed_orders must be bool')
    def normalize(value: object) -> dict[str, Any]:
        market = market_dict(value, cfg["quote_currency"])
        if "symbol" not in market:
            raise KeyError("binance.markets[] requires symbol")
        base, quote = str(market["symbol"]).split("/")
        raw_symbol = market.get("raw_symbol") or f"{base}{quote}"
        instrument_symbol = market.get("instrument_symbol") or (
            raw_symbol if cfg["instrument_kind"] == "spot" else f"{raw_symbol}-PERP"
        )
        return {
            **market,
            "base_currency": market.get("base_currency", base),
            "quote_currency": market.get("quote_currency", quote),
            "settlement_currency": market.get("settlement_currency", quote),
            "raw_symbol": raw_symbol,
            "instrument_symbol": instrument_symbol,
            "instrument_id": f"{instrument_symbol}.{cfg['venue']}",
        }

    normalize_markets(cfg, normalize)


# 构建 Binance instrument provider 配置。
def instrument_provider(cfg: dict[str, Any]) -> BinanceInstrumentProviderConfig:
    if cfg["markets_all"]:
        return BinanceInstrumentProviderConfig(load_all=True)
    return BinanceInstrumentProviderConfig(
        load_all=False,
        load_ids=load_ids(cfg),
    )


# 从 client 配置构建合约全仓/逐仓设置。
def futures_margin_types(cfg: dict[str, Any]) -> dict[BinanceSymbol, BinanceFuturesMarginType] | None:
    margin_type = cfg.get("margin_type")
    if margin_type is None or cfg["markets_all"]:
        return None
    return {
        BinanceSymbol(market["raw_symbol"]): getattr(BinanceFuturesMarginType, margin_type)
        for market in cfg["markets"]
    }


# 从 set 配置为每个 Binance futures symbol 设置 NT 原生初始杠杆。
def futures_leverages(cfg: dict[str, Any]) -> dict[BinanceSymbol, int] | None:
    leverage = cfg.get("leverage")
    overrides = cfg.get("leverage_overrides", {})
    symbols = {market["raw_symbol"] for market in cfg["markets"]}
    if (not isinstance(overrides, dict) or any(symbol not in symbols for symbol in overrides)
            or any(type(value) is not int or value <= 0 for value in overrides.values())
            or (overrides and (leverage is None or cfg["markets_all"]))):
        raise ValueError("binance leverage_overrides requires configured symbols and positive integer leverage")
    if leverage is None or cfg["markets_all"]:
        return None
    value = int(leverage)
    if value <= 0:
        raise ValueError("binance futures leverage must be positive")
    return {
        BinanceSymbol(symbol): overrides.get(symbol, value) for symbol in sorted(symbols)
    }


def routing(cfg: dict[str, Any]) -> RoutingConfig:
    return RoutingConfig(default=True, venues=frozenset({Venue(cfg["venue"])}))


# 构建 Binance live data client 配置。
def build_data_client(context: LiveContext, cfg: dict[str, Any]):
    return (
        cfg["client_id"],
        BinanceDataClientConfig(
            account_type=getattr(BinanceAccountType, cfg["account_type"]),
            environment=BinanceEnvironment.LIVE,
            proxy_url=context.proxy_url,
            instrument_provider=instrument_provider(cfg),
            routing=routing(cfg),
        ),
        BinanceLiveDataClientFactory,
    )


# 构建 Binance live exec client 配置。
def build_exec_client(context: LiveContext, cfg: dict[str, Any]):
    api_key, api_secret = credentials()
    return (
        cfg["client_id"],
        BinanceExecClientConfig(
            api_key=api_key,
            api_secret=api_secret,
            account_type=getattr(BinanceAccountType, cfg["account_type"]),
            environment=BinanceEnvironment.LIVE,
            proxy_url=context.proxy_url,
            futures_leverages=futures_leverages(cfg),
            futures_margin_types=futures_margin_types(cfg),
            instrument_provider=instrument_provider(cfg),
            routing=routing(cfg),
        ),
        ConfirmedBinanceExecFactory if cfg['confirmed_orders'] else BinanceLiveExecClientFactory,
    )
