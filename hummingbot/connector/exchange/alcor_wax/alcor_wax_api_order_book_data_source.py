"""
Order book data source for the Alcor WAX connector.

Alcor provides REST snapshots at:
  GET /v2/tickers/{ticker_id}/orderbook?depth=N

Real-time updates are delivered via Socket.IO; this implementation polls REST
every few seconds so it works without an additional Socket.IO client library.
"""

import asyncio
import time
from typing import TYPE_CHECKING, Any, Dict, List, Optional

import hummingbot.connector.exchange.alcor_wax.alcor_wax_constants as CONSTANTS
import hummingbot.connector.exchange.alcor_wax.alcor_wax_web_utils as web_utils
from hummingbot.core.data_type.common import TradeType
from hummingbot.core.data_type.order_book_message import OrderBookMessage, OrderBookMessageType
from hummingbot.core.data_type.order_book_tracker_data_source import OrderBookTrackerDataSource
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.logger import HummingbotLogger

if TYPE_CHECKING:
    from hummingbot.connector.exchange.alcor_wax.alcor_wax_exchange import AlcorWaxExchange


class AlcorWaxAPIOrderBookDataSource(OrderBookTrackerDataSource):
    """
    Polls the Alcor REST API for order book snapshots and recent trades.

    The base class ``OrderBookTrackerDataSource`` runs
    ``listen_for_order_book_snapshots()`` in a loop; we override the helper
    methods it calls to use REST polling rather than WebSocket diffs.
    """

    SNAPSHOT_POLL_INTERVAL = 5.0   # seconds between snapshot polls
    TRADE_POLL_INTERVAL = 5.0      # seconds between trade polls

    _logger: Optional[HummingbotLogger] = None

    def __init__(
        self,
        trading_pairs: List[str],
        connector: "AlcorWaxExchange",
        api_factory: WebAssistantsFactory,
        domain: str = CONSTANTS.DEFAULT_DOMAIN,
    ):
        super().__init__(trading_pairs)
        self._connector = connector
        self._domain = domain
        self._api_factory = api_factory
        self._snapshot_messages_queue_key = "order_book_snapshot"
        self._last_trade_ids: Dict[str, str] = {}

    # ── OrderBookTrackerDataSource interface ──────────────────────────────────

    async def get_last_traded_prices(
        self,
        trading_pairs: List[str],
        domain: Optional[str] = None,
    ) -> Dict[str, float]:
        return await self._connector.get_last_traded_prices(trading_pairs=trading_pairs)

    async def _request_order_book_snapshot(self, trading_pair: str) -> Dict[str, Any]:
        ticker_id = await self._connector.exchange_symbol_associated_to_pair(trading_pair=trading_pair)
        path = CONSTANTS.ORDERBOOK_PATH_URL.format(ticker_id=ticker_id)
        url = web_utils.public_rest_url(path, domain=self._domain)
        params = {"depth": CONSTANTS.ORDER_BOOK_DEPTH}

        rest_assistant = await self._api_factory.get_rest_assistant()
        async with self._api_factory.throttler.execute_task(limit_id=CONSTANTS.ORDERBOOK_PATH_URL):
            response = await rest_assistant.execute_request(
                url=url,
                params=params,
                method="GET",
                throttler_limit_id=CONSTANTS.ORDERBOOK_PATH_URL,
            )
        return response

    async def _order_book_snapshot(self, trading_pair: str) -> OrderBookMessage:
        snapshot_data = await self._request_order_book_snapshot(trading_pair)
        snapshot_timestamp = time.time()

        bids = [[float(price), float(qty)] for price, qty in snapshot_data.get("bids", [])]
        asks = [[float(price), float(qty)] for price, qty in snapshot_data.get("asks", [])]

        return OrderBookMessage(
            OrderBookMessageType.SNAPSHOT,
            {
                "trading_pair": trading_pair,
                "update_id": int(snapshot_timestamp * 1e3),
                "bids": bids,
                "asks": asks,
            },
            timestamp=snapshot_timestamp,
        )

    async def listen_for_order_book_diffs(
        self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue
    ):
        """
        Alcor REST provides only full snapshots; we poll them here.
        Diff events (from the base class loop) are skipped in favour of
        snapshot events.
        """
        while True:
            try:
                for trading_pair in self._trading_pairs:
                    try:
                        msg = await self._order_book_snapshot(trading_pair)
                        output.put_nowait(msg)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        self.logger().warning(
                            f"Error fetching order book snapshot for {trading_pair}.",
                            exc_info=True,
                        )
                await asyncio.sleep(self.SNAPSHOT_POLL_INTERVAL)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error(
                    "Unexpected error in order book diff listener.", exc_info=True
                )
                await asyncio.sleep(5.0)

    async def listen_for_order_book_snapshots(
        self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue
    ):
        """
        We push snapshots directly from listen_for_order_book_diffs;
        this method is a no-op to avoid double-posting.
        """
        await asyncio.sleep(float("inf"))

    async def listen_for_trades(
        self, ev_loop: asyncio.AbstractEventLoop, output: asyncio.Queue
    ):
        """
        Poll historical trades from the Alcor REST API and emit new ones.
        """
        while True:
            try:
                for trading_pair in self._trading_pairs:
                    try:
                        await self._poll_trades_for_pair(trading_pair, output)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        self.logger().warning(
                            f"Error polling trades for {trading_pair}.", exc_info=True
                        )
                await asyncio.sleep(self.TRADE_POLL_INTERVAL)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error("Unexpected error in trade listener.", exc_info=True)
                await asyncio.sleep(5.0)

    async def _poll_trades_for_pair(self, trading_pair: str, output: asyncio.Queue):
        ticker_id = await self._connector.exchange_symbol_associated_to_pair(
            trading_pair=trading_pair
        )
        path = CONSTANTS.HISTORICAL_TRADES_PATH_URL.format(ticker_id=ticker_id)
        url = web_utils.public_rest_url(path, domain=self._domain)

        rest_assistant = await self._api_factory.get_rest_assistant()
        async with self._api_factory.throttler.execute_task(
            limit_id=CONSTANTS.HISTORICAL_TRADES_PATH_URL
        ):
            trades = await rest_assistant.execute_request(
                url=url,
                method="GET",
                throttler_limit_id=CONSTANTS.HISTORICAL_TRADES_PATH_URL,
            )

        last_seen = self._last_trade_ids.get(trading_pair)
        new_trades = []
        for trade in trades:
            trade_id = str(trade.get("id", ""))
            if trade_id == last_seen:
                break
            new_trades.append(trade)

        if new_trades:
            self._last_trade_ids[trading_pair] = str(new_trades[0].get("id", ""))

        for trade in reversed(new_trades):
            trade_msg = OrderBookMessage(
                OrderBookMessageType.TRADE,
                {
                    "trading_pair": trading_pair,
                    "trade_type": float(TradeType.BUY.value)
                    if trade.get("type") == "buy"
                    else float(TradeType.SELL.value),
                    "trade_id": str(trade.get("id", int(time.time() * 1e6))),
                    "price": str(trade.get("price", 0)),
                    "amount": str(trade.get("volume", 0)),
                },
                timestamp=trade.get("time", time.time()),
            )
            output.put_nowait(trade_msg)

    # ── Internal helpers (required by base class) ─────────────────────────────

    async def _subscribe_channels(self, ws):
        """No WebSocket subscription needed for REST polling mode."""
        pass

    async def _connected_websocket_assistant(self):
        """Not used in REST polling mode."""
        raise NotImplementedError

    def _channel_originating_message(self, event_message: Dict[str, Any]) -> str:
        return ""
