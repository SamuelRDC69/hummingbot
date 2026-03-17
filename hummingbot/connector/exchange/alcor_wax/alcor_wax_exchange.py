"""
Alcor CLOB connector for the WAX blockchain.

Trading is done on-chain via EOSIO token-transfer actions directed at the
``alcordexmain`` smart contract.  Market data is fetched from the Alcor
public REST API.
"""

from __future__ import annotations

import asyncio
import time
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from bidict import bidict

from hummingbot.connector.constants import s_decimal_NaN
from hummingbot.connector.exchange.alcor_wax import (
    alcor_wax_constants as CONSTANTS,
    alcor_wax_utils,
    alcor_wax_web_utils as web_utils,
)
from hummingbot.connector.exchange.alcor_wax.alcor_wax_api_order_book_data_source import (
    AlcorWaxAPIOrderBookDataSource,
)
from hummingbot.connector.exchange.alcor_wax.alcor_wax_api_user_stream_data_source import (
    AlcorWaxAPIUserStreamDataSource,
)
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


class AlcorWaxExchange(ExchangePyBase):
    """
    Hummingbot exchange connector for the Alcor CLOB DEX on the WAX blockchain.

    Key differences from CEX connectors:
    - Orders are placed by sending on-chain transactions (via eospy / WAX RPC).
    - Market data comes from the Alcor public REST API.
    - User-stream events are emulated via REST polling (WAX on-chain tables).
    - There are no trading fees on Alcor CLOB (makers and takers pay nothing).
    """

    UPDATE_ORDER_STATUS_MIN_INTERVAL = 10.0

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
    ):
        self._wax_account = wax_account
        self._wax_private_key = wax_private_key
        self._domain = domain
        self._trading_required = trading_required
        self._trading_pairs = trading_pairs or []

        # Cache: hb_pair → {market_id, base_token, quote_token, ticker_id}
        self._market_info: Dict[str, Dict[str, Any]] = {}

        # Cache: exchange_order_id → {market_id, side}
        self._order_meta: Dict[str, Dict[str, Any]] = {}

        self._last_poll_timestamp = 0.0

        super().__init__(balance_asset_limit, rate_limits_share_pct)

    # ── Identity / metadata ───────────────────────────────────────────────────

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
        return CONSTANTS.MARKETS_PATH_URL

    @property
    def trading_pairs_request_path(self) -> str:
        return CONSTANTS.MARKETS_PATH_URL

    @property
    def check_network_request_path(self) -> str:
        return CONSTANTS.TICKERS_PATH_URL

    @property
    def trading_pairs(self) -> List[str]:
        return self._trading_pairs

    @property
    def is_cancel_request_in_exchange_synchronous(self) -> bool:
        return False

    @property
    def is_trading_required(self) -> bool:
        return self._trading_required

    def supported_order_types(self) -> List[OrderType]:
        return [OrderType.LIMIT, OrderType.MARKET]

    # ── Network lifecycle ─────────────────────────────────────────────────────

    async def start_network(self):
        await super().start_network()
        await self._update_trading_rules()

    async def stop_network(self):
        await super().stop_network()

    # ── Factory methods (required by ExchangePyBase) ──────────────────────────

    def _create_web_assistants_factory(self) -> WebAssistantsFactory:
        return web_utils.build_api_factory(
            throttler=self._throttler,
            domain=self._domain,
            auth=self._auth,
        )

    def _create_order_book_data_source(self) -> OrderBookTrackerDataSource:
        return AlcorWaxAPIOrderBookDataSource(
            trading_pairs=self._trading_pairs,
            connector=self,
            api_factory=self._web_assistants_factory,
            domain=self._domain,
        )

    def _create_user_stream_data_source(self) -> UserStreamTrackerDataSource:
        return AlcorWaxAPIUserStreamDataSource(
            connector=self,
            domain=self._domain,
        )

    # ── Error classification (required by ExchangePyBase) ────────────────────

    def _is_request_exception_related_to_time_synchronizer(self, request_exception: Exception) -> bool:
        return False

    def _is_order_not_found_during_status_update_error(self, status_update_exception: Exception) -> bool:
        return False

    def _is_order_not_found_during_cancelation_error(self, cancelation_exception: Exception) -> bool:
        return False

    # ── Trading rules ─────────────────────────────────────────────────────────

    async def _format_trading_rules(self, exchange_info_list: List[Dict]) -> List[TradingRule]:
        rules: List[TradingRule] = []
        for market in exchange_info_list:
            if not alcor_wax_utils.is_exchange_information_valid(market):
                continue
            try:
                hb_pair = web_utils.hb_trading_pair_from_market(market)
                base_token = market["quote_token"]   # base in HB = quote_token in Alcor
                quote_token = market["base_token"]   # quote in HB = base_token in Alcor

                base_precision = base_token["symbol"]["precision"]
                quote_precision = quote_token["symbol"]["precision"]

                min_base = Decimal(f"1e-{base_precision}")
                min_quote = Decimal(f"1e-{quote_precision}")

                # Store market metadata for later use in order placement
                self._market_info[hb_pair] = {
                    "market_id": market["id"],
                    "ticker_id": web_utils.ticker_id_from_market(market),
                    "base_symbol": base_token["symbol"]["name"],
                    "base_contract": base_token["contract"],
                    "base_precision": base_precision,
                    "quote_symbol": quote_token["symbol"]["name"],
                    "quote_contract": quote_token["contract"],
                    "quote_precision": quote_precision,
                }

                rules.append(
                    TradingRule(
                        trading_pair=hb_pair,
                        min_order_size=min_base,
                        min_price_increment=min_quote,
                        min_base_amount_increment=min_base,
                        min_quote_amount_increment=min_quote,
                        min_notional_size=Decimal(str(market.get("min_buy", 0) or 0)),
                    )
                )
            except Exception:
                self.logger().exception(f"Error parsing trading rule for market {market}. Skipping.")
        return rules

    def _initialize_trading_pair_symbols_from_exchange_info(self, exchange_info: List[Dict]):
        mapping = bidict()
        for market in exchange_info:
            if not alcor_wax_utils.is_exchange_information_valid(market):
                continue
            try:
                hb_pair = web_utils.hb_trading_pair_from_market(market)
                ticker_id = web_utils.ticker_id_from_market(market)
                mapping[ticker_id] = hb_pair
            except Exception:
                self.logger().exception(f"Error mapping market {market}. Skipping.")
        self._set_trading_pair_symbol_map(mapping)

    # ── Trading rules HTTP methods ────────────────────────────────────────────

    async def _make_trading_rules_request(self) -> Any:
        return await self._api_get(
            path_url=self.trading_rules_request_path,
            limit_id=CONSTANTS.IP_REQUEST_WEIGHT,
        )

    async def _make_trading_pairs_request(self) -> Any:
        return await self._api_get(
            path_url=self.trading_pairs_request_path,
            limit_id=CONSTANTS.IP_REQUEST_WEIGHT,
        )

    async def _make_network_check_request(self):
        await self._api_get(
            path_url=self.check_network_request_path,
            limit_id=CONSTANTS.IP_REQUEST_WEIGHT,
        )

    # ── Fee calculation ───────────────────────────────────────────────────────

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
        is_maker = order_type is OrderType.LIMIT
        return build_trade_fee(
            exchange=self.name,
            is_maker=is_maker,
            order_side=order_side,
            order_type=order_type,
            amount=amount,
            price=price,
            base_currency=base_currency.upper(),
            quote_currency=quote_currency.upper(),
        )

    # ── Order placement ───────────────────────────────────────────────────────

    def buy(
        self,
        trading_pair: str,
        amount: Decimal,
        order_type: OrderType = OrderType.LIMIT,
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
                order_type=order_type,
                price=price,
                **kwargs,
            )
        )
        return order_id

    def sell(
        self,
        trading_pair: str,
        amount: Decimal,
        order_type: OrderType = OrderType.LIMIT,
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
                order_type=order_type,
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
        Submit a buy or sell order to the Alcor CLOB via an on-chain EOSIO
        transaction and return (exchange_order_id, creation_timestamp).

        For buy orders: transfer WAX to the DEX contract.
        For sell orders: transfer the base token to the DEX contract.
        Alcor maps the incoming transfer to an on-chain order entry.
        """
        market = self._market_info.get(trading_pair)
        if market is None:
            raise ValueError(f"Market info not found for {trading_pair}. Run update_trading_rules first.")

        clob = web_utils.clob_contract(self._domain)
        auth: AlcorWaxAuth = self.authenticator

        if trade_type == TradeType.BUY:
            # Buyer sends WAX; Alcor registers a buy order at the given price.
            quote_precision = market["quote_precision"]
            # Total WAX to spend = amount * price
            spend_amount = (amount * price).quantize(Decimal(f"1e-{quote_precision}"))
            quantity_str = f"{spend_amount:.{quote_precision}f} {market['quote_symbol']}"
            tx_id = await auth.place_buy_order(
                clob_contract=clob,
                quote_token_contract=market["quote_contract"],
                quote_quantity_str=quantity_str,
                base_symbol=market["base_symbol"],
                base_contract=market["base_contract"],
            )
        else:
            # Seller sends base token; Alcor registers a sell order.
            base_precision = market["base_precision"]
            sell_amount = amount.quantize(Decimal(f"1e-{base_precision}"))
            quantity_str = f"{sell_amount:.{base_precision}f} {market['base_symbol']}"
            tx_id = await auth.place_sell_order(
                clob_contract=clob,
                base_token_contract=market["base_contract"],
                base_quantity_str=quantity_str,
                quote_symbol=market["quote_symbol"],
                quote_contract=market["quote_contract"],
            )

        # Store side metadata keyed by tx_id (used for cancellation)
        self._order_meta[tx_id] = {
            "market_id": market["market_id"],
            "side": "buy" if trade_type == TradeType.BUY else "sell",
        }

        return tx_id, time.time()

    async def _place_cancel(self, order_id: str, tracked_order: InFlightOrder) -> bool:
        """
        Cancel an open order on-chain via cancelbuy / cancelsell.
        Returns True if the cancel transaction was accepted by the node.
        """
        exchange_order_id = tracked_order.exchange_order_id
        meta = self._order_meta.get(exchange_order_id, {})
        market = self._market_info.get(tracked_order.trading_pair, {})

        market_id = meta.get("market_id") or market.get("market_id")
        side = meta.get("side", "buy" if tracked_order.trade_type == TradeType.BUY else "sell")
        clob = web_utils.clob_contract(self._domain)
        auth: AlcorWaxAuth = self.authenticator

        # Alcor on-chain order ID is a numeric field; we derive it from
        # the exchange_order_id stored in _order_meta if available.
        on_chain_order_id = meta.get("on_chain_order_id")
        if on_chain_order_id is None:
            self.logger().warning(
                f"On-chain order ID unknown for {order_id}; cannot cancel on-chain."
            )
            return False

        try:
            if side == "buy":
                await auth.cancel_buy_order(clob, market_id, on_chain_order_id)
            else:
                await auth.cancel_sell_order(clob, market_id, on_chain_order_id)
            return True
        except Exception:
            self.logger().error(f"Error cancelling order {order_id}.", exc_info=True)
            return False

    # ── Balance updates ───────────────────────────────────────────────────────

    async def _update_balances(self):
        """
        Query the WAX blockchain for all token balances held by the account.
        We iterate over all known tokens from the configured trading pairs.
        """
        auth: AlcorWaxAuth = self.authenticator
        seen_tokens: Dict[str, str] = {}  # symbol → contract

        for hb_pair, market in self._market_info.items():
            seen_tokens[market["base_symbol"]] = market["base_contract"]
            seen_tokens[market["quote_symbol"]] = market["quote_contract"]

        balances: Dict[str, Decimal] = {}
        for symbol, contract in seen_tokens.items():
            try:
                balance = await auth.get_token_balance(contract, symbol)
                balances[symbol] = balance
            except Exception:
                self.logger().warning(f"Error fetching balance for {symbol}.", exc_info=True)

        self._account_balances = balances.copy()
        self._account_available_balances = balances.copy()

    # ── User stream processing ────────────────────────────────────────────────

    async def _user_stream_event_listener(self):
        async for event_message in self._iter_user_event_queue():
            try:
                event_type = event_message.get("type")
                if event_type == CONSTANTS.USER_ORDER_EVENT_TYPE:
                    self._process_order_event(event_message["data"])
                elif event_type == CONSTANTS.USER_TRADE_EVENT_TYPE:
                    self._process_trade_event(event_message["data"])
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error(
                    "Unexpected error processing user stream event.", exc_info=True
                )
                await self._sleep(5.0)

    def _process_order_event(self, order_data: Dict[str, Any]):
        """
        Convert a raw on-chain order row into an OrderUpdate and process it.
        """
        # Try to match to a tracked order via exchange_order_id (tx hash)
        tx_id = order_data.get("txid", "")
        client_order_id = None

        for oid, order in self._order_tracker.all_updatable_orders.items():
            if order.exchange_order_id == tx_id:
                client_order_id = oid
                break

        if client_order_id is None:
            return

        raw_status = order_data.get("status", "active")
        new_state = CONSTANTS.ORDER_STATE.get(raw_status, OrderState.OPEN)

        order_update = OrderUpdate(
            trading_pair=order_data.get("trading_pair", ""),
            update_timestamp=time.time(),
            new_state=new_state,
            client_order_id=client_order_id,
            exchange_order_id=tx_id,
        )
        self._order_tracker.process_order_update(order_update)

    def _process_trade_event(self, trade_data: Dict[str, Any]):
        """
        Convert a raw fill into a TradeUpdate and process it.
        """
        tx_id = trade_data.get("order_txid", "")
        tracked_order: Optional[InFlightOrder] = None
        for order in self._order_tracker.all_fillable_orders.values():
            if order.exchange_order_id == tx_id:
                tracked_order = order
                break

        if tracked_order is None:
            return

        fee = TradeFeeBase.new_spot_fee(
            fee_schema=self.trade_fee_schema(),
            trade_type=tracked_order.trade_type,
            percent_token=tracked_order.quote_asset,
            flat_fees=[TokenAmount(amount=Decimal("0"), token=tracked_order.quote_asset)],
        )

        fill_price = Decimal(str(trade_data.get("price", "0")))
        fill_amount = Decimal(str(trade_data.get("amount", "0")))

        trade_update = TradeUpdate(
            trade_id=str(trade_data.get("id", int(time.time() * 1e6))),
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=tracked_order.exchange_order_id,
            trading_pair=tracked_order.trading_pair,
            fee=fee,
            fill_base_amount=fill_amount,
            fill_quote_amount=fill_amount * fill_price,
            fill_price=fill_price,
            fill_timestamp=float(trade_data.get("timestamp", time.time())),
        )
        self._order_tracker.process_trade_update(trade_update)

    # ── Order status polling ──────────────────────────────────────────────────

    async def _request_order_status(self, tracked_order: InFlightOrder) -> OrderUpdate:
        """
        Query the WAX RPC for the current status of a single order.
        Returns an OrderUpdate.
        """
        market = self._market_info.get(tracked_order.trading_pair, {})
        market_id = market.get("market_id")
        meta = self._order_meta.get(tracked_order.exchange_order_id, {})
        on_chain_order_id = meta.get("on_chain_order_id")
        side = meta.get("side", "buy" if tracked_order.trade_type == TradeType.BUY else "sell")

        if market_id is None or on_chain_order_id is None:
            return OrderUpdate(
                client_order_id=tracked_order.client_order_id,
                trading_pair=tracked_order.trading_pair,
                update_timestamp=time.time(),
                new_state=tracked_order.current_state,
            )

        try:
            order_row = await self._fetch_on_chain_order(market_id, on_chain_order_id, side)
            if order_row is None:
                # Order no longer exists on-chain → filled or cancelled
                new_state = OrderState.FILLED
            else:
                filled_amount = Decimal(str(order_row.get("filled", "0")))
                total_amount = Decimal(str(order_row.get("quantity", "0")))
                if filled_amount >= total_amount:
                    new_state = OrderState.FILLED
                elif filled_amount > 0:
                    new_state = OrderState.PARTIALLY_FILLED
                else:
                    new_state = OrderState.OPEN
        except Exception:
            self.logger().warning(
                f"Error fetching order status for {tracked_order.client_order_id}.",
                exc_info=True,
            )
            new_state = tracked_order.current_state

        return OrderUpdate(
            client_order_id=tracked_order.client_order_id,
            exchange_order_id=tracked_order.exchange_order_id,
            trading_pair=tracked_order.trading_pair,
            update_timestamp=time.time(),
            new_state=new_state,
        )

    async def _all_trade_updates_for_order(self, order: InFlightOrder) -> List[TradeUpdate]:
        # Trade data is delivered via the user stream poller; return empty here.
        return []

    # ── On-chain query helpers ────────────────────────────────────────────────

    async def _fetch_on_chain_order(
        self, market_id: int, order_id: int, side: str
    ) -> Optional[Dict[str, Any]]:
        """
        Query the Alcor CLOB contract's buyorder / sellorder table for a single row.
        Returns the row dict or None if not found.
        """
        clob = web_utils.clob_contract(self._domain)
        table = "buyorder" if side == "buy" else "sellorder"

        loop = asyncio.get_event_loop()

        def _fetch():
            from eospy.cleos import Cleos
            ce = Cleos(url=web_utils.rpc_url(self._domain))
            result = ce.get_table_rows(
                code=clob,
                scope=str(market_id),
                table=table,
                lower_bound=str(order_id),
                upper_bound=str(order_id),
                limit=1,
            )
            rows = result.get("rows", [])
            return rows[0] if rows else None

        return await loop.run_in_executor(None, _fetch)

    async def fetch_user_open_orders(self) -> List[Dict[str, Any]]:
        """
        Return all open orders for the connected account across all watched markets.
        Called by AlcorWaxAPIUserStreamDataSource.
        """
        results = []
        clob = web_utils.clob_contract(self._domain)
        account = self._wax_account

        loop = asyncio.get_event_loop()

        for hb_pair, market in self._market_info.items():
            market_id = market["market_id"]

            def _fetch(mid=market_id):
                from eospy.cleos import Cleos
                ce = Cleos(url=web_utils.rpc_url(self._domain))
                rows = []
                for table in ("buyorder", "sellorder"):
                    r = ce.get_table_rows(
                        code=clob,
                        scope=str(mid),
                        table=table,
                        index_position=2,  # secondary index by owner
                        key_type="name",
                        lower_bound=account,
                        upper_bound=account,
                        limit=50,
                    )
                    for row in r.get("rows", []):
                        row["_table"] = table
                        row["_market_id"] = mid
                        row["_hb_pair"] = hb_pair
                    rows.extend(r.get("rows", []))
                return rows

            try:
                market_rows = await loop.run_in_executor(None, _fetch)
                results.extend(market_rows)
            except Exception:
                self.logger().warning(
                    f"Error fetching open orders for market {hb_pair}.", exc_info=True
                )

        return results

    # ── Last traded price ─────────────────────────────────────────────────────

    async def _get_last_traded_price(self, trading_pair: str) -> float:
        ticker_id = await self.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        url = web_utils.public_rest_url(CONSTANTS.TICKERS_PATH_URL, domain=self._domain)
        rest_assistant = await self._web_assistants_factory.get_rest_assistant()
        async with self._throttler.execute_task(limit_id=CONSTANTS.IP_REQUEST_WEIGHT):
            tickers = await rest_assistant.execute_request(
                url=url,
                method="GET",
                throttler_limit_id=CONSTANTS.TICKERS_PATH_URL,
            )
        for ticker in tickers:
            if ticker.get("ticker_id", "").lower() == ticker_id.lower():
                return float(ticker.get("last_price", 0))
        return 0.0

    async def get_last_traded_prices(self, trading_pairs: List[str]) -> Dict[str, float]:
        result = {}
        for pair in trading_pairs:
            try:
                result[pair] = await self._get_last_traded_price(pair)
            except Exception:
                result[pair] = 0.0
        return result
