"""
Alcor Swap v2 (concentrated liquidity / CLMM) connector for the WAX blockchain.

Swaps are executed by sending the input token to the ``swap.alcor`` contract
with a specifically formatted memo that encodes the pool route and minimum
output amount.

Reference SDK: https://github.com/alcorexchange/alcor-v2-sdk
"""

from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from bidict import bidict

from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.exchange.alcor_wax_amm import (
    alcor_wax_amm_constants as CONSTANTS,
    alcor_wax_amm_utils,
    alcor_wax_amm_web_utils as web_utils,
)
# Reuse the auth module from the CLOB connector (same signing logic)
from hummingbot.connector.exchange.alcor_wax.alcor_wax_auth import AlcorWaxAuth
from hummingbot.connector.exchange_py_base import ExchangePyBase
from hummingbot.connector.trading_rule import TradingRule
from hummingbot.connector.utils import combine_to_hb_trading_pair, get_new_client_order_id
from hummingbot.core.data_type.cancellation_result import CancellationResult
from hummingbot.core.data_type.common import OrderType, TradeType
from hummingbot.core.data_type.in_flight_order import InFlightOrder, OrderState, OrderUpdate, TradeUpdate
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.data_type.trade_fee import TokenAmount, TradeFeeBase
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.core.utils.async_utils import safe_ensure_future
from hummingbot.core.utils.estimate_fee import build_trade_fee
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


class AlcorWaxAmmExchange(ExchangePyBase):
    """
    Hummingbot exchange connector for Alcor Swap v2 (CLMM pools) on WAX.

    Trades are executed as atomic on-chain token transfers; the connector
    acts as a "market-order only" AMM interface (no limit orders).

    Key characteristics:
    - Only MARKET orders are supported (AMM always executes at pool price).
    - Price quotes are computed from the on-chain sqrtPriceX64 field.
    - Slippage tolerance is configurable via ``slippage_pct`` (default 0.5 %).
    - Orders are non-cancellable once the transaction is submitted.
    """

    UPDATE_ORDER_STATUS_MIN_INTERVAL = 15.0

    # Default slippage tolerance (0.5 %)
    DEFAULT_SLIPPAGE = Decimal("0.005")

    web_utils = web_utils

    def __init__(
        self,
        wax_account: str,
        wax_private_key: str,
        balance_asset_limit: Optional[Dict[str, Dict[str, Decimal]]] = None,
        rate_limits_share_pct: Decimal = Decimal("100"),
        trading_pairs: Optional[List[str]] = None,
        trading_required: bool = True,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
        slippage_pct: Decimal = DEFAULT_SLIPPAGE,
    ):
        self._wax_account = wax_account
        self._wax_private_key = wax_private_key
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs or []
        self._slippage_pct = slippage_pct

        # pool_id → pool metadata dict fetched from the Alcor REST API
        self._pools: Dict[int, Dict[str, Any]] = {}
        # hb_pair → list of pool IDs (cheapest route, usually a single pool)
        self._pair_to_pool_ids: Dict[str, List[int]] = {}

        super().__init__(balance_asset_limit, rate_limits_share_pct)

    # ── Identity ──────────────────────────────────────────────────────────────

    @property
    def name(self) -> str:
        return self._domain

    @property
    def authenticator(self) -> AlcorWaxAuth:
        return AlcorWaxAuth(
            wax_account=self._wax_account,
            wax_private_key=self._wax_private_key,
            rpc_url=web_utils.rpc_url(self._domain),
        )

    @property
    def rate_limits_rules(self):
        return CONSTANTS.RATE_LIMITS

    @property
    def domain(self) -> str:
        return self._domain

    @property
    def client_order_id_max_length(self) -> int:
        return CONSTANTS.MAX_ORDER_ID_LEN

    @property
    def client_order_id_prefix(self) -> str:
        return CONSTANTS.HBOT_ORDER_ID_PREFIX

    @property
    def trading_rules_request_path(self) -> str:
        return CONSTANTS.POOLS_PATH_URL

    @property
    def trading_pairs_request_path(self) -> str:
        return CONSTANTS.POOLS_PATH_URL

    @property
    def check_network_request_path(self) -> str:
        return CONSTANTS.POOLS_PATH_URL

    @property
    def trading_pairs(self) -> List[str]:
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        # AMM swaps are atomic; there is nothing to cancel.
        return True

    @property
    def is_trading_required(self) -> bool:
        return self._trading_required

    def supported_order_types(self) -> List[OrderType]:
        """AMM only supports MARKET orders."""
        return [OrderType.MARKET]

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start_network(self):
        await super().start_network()
        await self._update_trading_rules()

    async def stop_network(self):
        await super().stop_network()

    # ── Factories ─────────────────────────────────────────────────────────────

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        return web_utils.build_api_factory(
            throttler=self._throttler,
            domain=self._domain,
        )

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        # Reuse the CLOB order book data source in read-only mode to show
        # tick prices derived from sqrtPriceX64.  If not desired, return a
        # stub that always emits empty snapshots.
        from hummingbot.connector.exchange.alcor_wax.alcor_wax_api_order_book_data_source import (
            AlcorWaxAPIOrderBookDataSource,
        )
        return AlcorWaxAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,   # type: ignore[arg-type]
            api_factory=self._web_assistants_factory,
            domain=self._domain,
        )

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        from hummingbot.connector.exchange.alcor_wax.alcor_wax_api_user_stream_data_source import (
            AlcorWaxAPIUserStreamDataSource,
        )
        return AlcorWaxAPIUserStreamDataSource(
            connector=self,   # type: ignore[arg-type]
            domain=self._domain,
        )

    # ── Error classification ──────────────────────────────────────────────────

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception) -> bool:
        return False

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        return False

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        return False

    # ── Trading rules ─────────────────────────────────────────────────────────

    async def _format_trading_rules(self, exchange_info_list: List[Dict]) -> List[TradingRule]:
        rules: List[TradingRule] = []
        for pool in exchange_info_list:
            if not alcor_wax_amm_utils.is_pool_valid(pool):
                continue
            try:
                hb_pair, pool_meta = self._parse_pool(pool)
                if hb_pair is None:
                    continue

                self._pools[pool["id"]] = pool_meta

                existing = self._pair_to_pool_ids.get(hb_pair, [])
                if pool["id"] not in existing:
                    existing.append(pool["id"])
                self._pair_to_pool_ids[hb_pair] = existing

                base_precision = pool_meta["token_a_precision"]
                quote_precision = pool_meta["token_b_precision"]

                rules.append(
                    TradingRule(
                        trading_pair=hb_pair,
                        min_order_size=Decimal(f"1e-{base_precision}"),
                        min_price_increment=Decimal(f"1e-{quote_precision}"),
                        min_base_amount_increment=Decimal(f"1e-{base_precision}"),
                        min_quote_amount_increment=Decimal(f"1e-{quote_precision}"),
                        supports_limit_orders=False,
                        supports_market_orders=True,
                    )
                )
            except Exception:
                self.logger().exception(f"Error parsing pool {pool.get('id')}. Skipping.")
        return rules

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info: List[Dict]):
        mapping = bidict()
        for pool in exchange_info:
            if not alcor_wax_amm_utils.is_pool_valid(pool):
                continue
            try:
                hb_pair, pool_meta = self._parse_pool(pool)
                if hb_pair and pool_meta:
                    # Use pool_id as the exchange symbol
                    mapping[str(pool["id"])] = hb_pair
            except Exception:
                self.logger().exception(f"Error mapping pool {pool.get('id')}. Skipping.")
        self._set_trading_pair_symbol_map(mapping)

    def _parse_pool(self, pool: Dict[str, Any]) -> Tuple[Optional[str], Optional[Dict]]:
        """
        Extract a hummingbot trading pair and pool metadata from an Alcor pool
        dict returned by GET /v2/pools.

        Alcor v2 pool structure:
        {
          "id": 1,
          "active": true,
          "tokenA": {"quantity": "0.0000 TLM", "contract": "alien.worlds"},
          "tokenB": {"quantity": "0.00000000 WAX", "contract": "eosio.token"},
          "fee": 3000,
          "sqrtPriceX64": "...",
          "liquidity": "...",
          "tickCurrent": -1234,
          ...
        }
        """
        token_a = pool.get("tokenA", {})
        token_b = pool.get("tokenB", {})

        if not token_a or not token_b:
            return None, None

        # Parse quantity strings like "0.0000 TLM"
        def _parse_qty(qty_str: str) -> Tuple[str, int]:
            parts = qty_str.split()
            if len(parts) != 2:
                raise ValueError(f"Invalid quantity string: {qty_str}")
            amount_str, symbol = parts
            precision = len(amount_str.split(".")[1]) if "." in amount_str else 0
            return symbol, precision

        sym_a, prec_a = _parse_qty(token_a.get("quantity", "0 UNKNOWN"))
        sym_b, prec_b = _parse_qty(token_b.get("quantity", "0 UNKNOWN"))
        contract_a = token_a.get("contract", "")
        contract_b = token_b.get("contract", "")

        # Determine base / quote: WAX is always the quote when present
        if sym_b == "WAX":
            base_sym, base_prec, base_contract = sym_a, prec_a, contract_a
            quote_sym, quote_prec, quote_contract = sym_b, prec_b, contract_b
            is_reversed = False
        elif sym_a == "WAX":
            base_sym, base_prec, base_contract = sym_b, prec_b, contract_b
            quote_sym, quote_prec, quote_contract = sym_a, prec_a, contract_a
            is_reversed = True
        else:
            # Neither token is WAX; treat tokenA as base, tokenB as quote
            base_sym, base_prec, base_contract = sym_a, prec_a, contract_a
            quote_sym, quote_prec, quote_contract = sym_b, prec_b, contract_b
            is_reversed = False

        hb_pair = f"{base_sym}-{quote_sym}"
        pool_meta = {
            "pool_id": pool["id"],
            "fee": pool.get("fee", CONSTANTS.FEE_MEDIUM),
            "sqrt_price_x64": int(pool.get("sqrtPriceX64", "0") or "0"),
            "tick_current": pool.get("tickCurrent", 0),
            "liquidity": int(pool.get("liquidity", "0") or "0"),
            "token_a_symbol": sym_a,
            "token_a_contract": contract_a,
            "token_a_precision": prec_a,
            "token_b_symbol": sym_b,
            "token_b_contract": contract_b,
            "token_b_precision": prec_b,
            "base_symbol": base_sym,
            "base_contract": base_contract,
            "base_precision": base_prec,
            "quote_symbol": quote_sym,
            "quote_contract": quote_contract,
            "quote_precision": quote_prec,
            "is_reversed": is_reversed,
        }
        return hb_pair, pool_meta

    # ── HTTP helpers ──────────────────────────────────────────────────────────

    async def _make_trading_rules_request(self) -> Any:
        return await self._api_get(
            path_url=CONSTANTS.POOLS_PATH_URL,
            limit_id=CONSTANTS.IP_REQUEST_WEIGHT,
        )

    async def _make_trading_pairs_request(self) -> Any:
        return await self._api_get(
            path_url=CONSTANTS.POOLS_PATH_URL,
            limit_id=CONSTANTS.IP_REQUEST_WEIGHT,
        )

    async def _make_network_check_request(self):
        await self._api_get(
            path_url=CONSTANTS.POOLS_PATH_URL,
            limit_id=CONSTANTS.IP_REQUEST_WEIGHT,
        )

    # ── Fees ──────────────────────────────────────────────────────────────────

    def _get_fee(
        self,
        base_currency: str,
        quote_currency: str,
        order_type: OrderType,
        order_side: TradeType,
        amount: Decimal,
        price: Decimal = s_decimal_NaN,
        is_maker: Optional[bool] = None,
    ) -> TradeFeeBase:
        return build_trade_fee(
            exchange=self.name,
            is_maker=False,
            order_side=order_side,
            order_type=order_type,
            amount=amount,
            price=price,
            base_currency=base_currency.upper(),
            quote_currency=quote_currency.upper(),
        )

    # ── Price quote (from sqrtPriceX64) ───────────────────────────────────────

    def get_pool_price(self, trading_pair: str) -> Optional[Decimal]:
        """
        Compute the current pool price from sqrtPriceX64 for the best pool of
        the requested trading pair.
        """
        pool_ids = self._pair_to_pool_ids.get(trading_pair)
        if not pool_ids:
            return None

        # Use the first (and usually only) pool for the pair
        pool_meta = self._pools.get(pool_ids[0])
        if pool_meta is None:
            return None

        sqrt_price_x64 = pool_meta["sqrt_price_x64"]
        if pool_meta["is_reversed"]:
            price = web_utils.sqrt_price_x64_to_price(
                sqrt_price_x64,
                pool_meta["token_b_precision"],
                pool_meta["token_a_precision"],
            )
            if price != 0:
                price = Decimal("1") / price
        else:
            price = web_utils.sqrt_price_x64_to_price(
                sqrt_price_x64,
                pool_meta["token_a_precision"],
                pool_meta["token_b_precision"],
            )
        return price

    # ── Order placement ───────────────────────────────────────────────────────

    def buy(
        self,
        trading_pair: str,
        amount: Decimal,
        order_type: OrderType = OrderType.MARKET,
        price: Decimal = s_decimal_NaN,
        **kwargs,
    ) -> str:
        order_id = get_new_client_order_id(
            is_buy=True,
            trading_pair=trading_pair,
            hbot_order_id_prefix=self.client_order_id_prefix,
            max_id_len=self.client_order_id_max_length,
        )
        safe_ensure_future(
            self._create_order(
                trade_type=TradeType.BUY,
                order_id=order_id,
                trading_pair=trading_pair,
                amount=amount,
                order_type=OrderType.MARKET,
                price=price,
                **kwargs,
            )
        )
        return order_id

    def sell(
        self,
        trading_pair: str,
        amount: Decimal,
        order_type: OrderType = OrderType.MARKET,
        price: Decimal = s_decimal_NaN,
        **kwargs,
    ) -> str:
        order_id = get_new_client_order_id(
            is_buy=False,
            trading_pair=trading_pair,
            hbot_order_id_prefix=self.client_order_id_prefix,
            max_id_len=self.client_order_id_max_length,
        )
        safe_ensure_future(
            self._create_order(
                trade_type=TradeType.SELL,
                order_id=order_id,
                trading_pair=trading_pair,
                amount=amount,
                order_type=OrderType.MARKET,
                price=price,
                **kwargs,
            )
        )
        return order_id

    async def _place_order(
        self,
        order_id: str,
        trading_pair: str,
        amount: Decimal,
        trade_type: TradeType,
        order_type: OrderType,
        price: Decimal,
        **kwargs,
    ) -> Tuple[str, float]:
        """
        Execute an Alcor Swap v2 swap by transferring the input token to
        ``swap.alcor`` with the memo encoding the route and minimum output.
        """
        pool_ids = self._pair_to_pool_ids.get(trading_pair)
        if not pool_ids:
            raise ValueError(f"No Alcor Swap v2 pool found for {trading_pair}")

        pool_meta = self._pools[pool_ids[0]]
        auth: AlcorWaxAuth = self.authenticator
        swap_ctr = web_utils.swap_contract(self._domain)

        current_price = self.get_pool_price(trading_pair)
        if current_price is None or current_price == 0:
            raise ValueError(f"Unable to determine pool price for {trading_pair}")

        if trade_type == TradeType.BUY:
            # We send WAX (quote) and receive base token.
            quote_prec = pool_meta["quote_precision"]
            base_prec = pool_meta["base_precision"]
            send_amount = (amount * current_price).quantize(Decimal(f"1e-{quote_prec}"))
            send_qty_str = f"{send_amount:.{quote_prec}f} {pool_meta['quote_symbol']}"
            send_contract = pool_meta["quote_contract"]
            # Minimum output (base token), reduced by slippage
            min_out = (amount * (Decimal("1") - self._slippage_pct)).quantize(
                Decimal(f"1e-{base_prec}")
            )
            min_out_str = f"{min_out:.{base_prec}f} {pool_meta['base_symbol']}@{pool_meta['base_contract']}"
        else:
            # We send base token and receive WAX (quote).
            base_prec = pool_meta["base_precision"]
            quote_prec = pool_meta["quote_precision"]
            send_qty_str = f"{amount:.{base_prec}f} {pool_meta['base_symbol']}"
            send_contract = pool_meta["base_contract"]
            expected_out = amount * current_price
            min_out = (expected_out * (Decimal("1") - self._slippage_pct)).quantize(
                Decimal(f"1e-{quote_prec}")
            )
            min_out_str = f"{min_out:.{quote_prec}f} {pool_meta['quote_symbol']}@{pool_meta['quote_contract']}"

        memo = web_utils.build_swap_memo(
            pool_ids=pool_ids,
            receiver=self._wax_account,
            min_output_str=min_out_str,
            deadline=0,
        )

        trx = auth._build_transfer_trx(
            from_account=self._wax_account,
            to_contract=swap_ctr,
            token_contract=send_contract,
            quantity_str=send_qty_str,
            memo=memo,
        )
        tx_id = await auth.push_transaction(trx)
        return tx_id, time.time()

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder) -> bool:
        """AMM swaps are atomic; cancellation is not supported."""
        self.logger().warning(
            f"Cannot cancel AMM swap order {order_id}: AMM swaps are irreversible."
        )
        return False

    # ── Balance updates ───────────────────────────────────────────────────────

    async def _update_balances(self):
        auth: AlcorWaxAuth = self.authenticator
        seen_tokens: Dict[str, str] = {}
        for pool_meta in self._pools.values():
            seen_tokens[pool_meta["base_symbol"]] = pool_meta["base_contract"]
            seen_tokens[pool_meta["quote_symbol"]] = pool_meta["quote_contract"]

        balances: Dict[str, Decimal] = {}
        for symbol, contract in seen_tokens.items():
            try:
                balance = await auth.get_token_balance(contract, symbol)
                balances[symbol] = balance
            except Exception:
                self.logger().warning(f"Error fetching balance for {symbol}.", exc_info=True)

        self._account_balances = balances.copy()
        self._account_available_balances = balances.copy()

    # ── User stream / order status ────────────────────────────────────────────

    async def _user_stream_event_listener(self):
        """AMM swaps complete in one transaction; no ongoing user stream needed."""
        await asyncio.sleep(float("inf"))

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        """
        For AMM swaps, the transaction either succeeded or failed.
        We mark the order as FILLED on any non-error state.
        """
        return OrderUpdate(
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=tracked_order.exchange_order_id,
            trading_pair=tracked_order.trading_pair,
            update_timestamp=time.time(),
            new_state=OrderState.FILLED,
        )

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        return []

    # ── Last traded price ─────────────────────────────────────────────────────

    async def _get_last_traded_price(self, trading_pair: str) -> float:
        price = self.get_pool_price(trading_pair)
        return float(price) if price else 0.0

    async def get_last_traded_prices(self, trading_pairs: List[str]) -> Dict[str, float]:
        await self._update_pool_prices()
        return {pair: await self._get_last_traded_price(pair) for pair in trading_pairs}

    async def _update_pool_prices(self):
        """Refresh pool sqrtPriceX64 values from the REST API."""
        try:
            pools = await self._api_get(
                path_url=CONSTANTS.POOLS_PATH_URL,
                limit_id=CONSTANTS.IP_REQUEST_WEIGHT,
            )
            for pool in pools:
                pid = pool.get("id")
                if pid in self._pools:
                    self._pools[pid]["sqrt_price_x64"] = int(
                        pool.get("sqrtPriceX64", "0") or "0"
                    )
                    self._pools[pid]["tick_current"] = pool.get("tickCurrent", 0)
        except Exception:
            self.logger().warning("Error refreshing pool prices.", exc_info=True)

    async def fetch_user_open_orders(self) -> List[Dict[str, Any]]:
        """AMM swaps are atomic; there are no open/resting orders."""
        return []
