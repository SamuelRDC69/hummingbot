"""
User stream data source for the Alcor WAX connector.

Alcor does not provide a private authenticated WebSocket stream for order/fill
updates.  Instead this class polls the on-chain order tables via the WAX RPC
and emits synthetic user-stream events consumed by AlcorWaxExchange.
"""

import asyncio
from typing import TYPE_CHECKING, Any, Dict, Optional

import hummingbot.connector.exchange.alcor_wax.alcor_wax_constants as CONSTANTS
from hummingbot.core.data_type.user_stream_tracker_data_source import UserStreamTrackerDataSource
from hummingbot.logger import HummingbotLogger

if TYPE_CHECKING:
    from hummingbot.connector.exchange.alcor_wax.alcor_wax_exchange import AlcorWaxExchange


class AlcorWaxAPIUserStreamDataSource(UserStreamTrackerDataSource):
    """
    Polls the WAX RPC for open orders and emits synthetic order-status events.

    The exchange class reads these events from the user_stream queue and calls
    _process_order_message() / _process_trade_message() accordingly.
    """

    POLL_INTERVAL: float = 5.0  # seconds between RPC polls

    _logger: Optional[HummingbotLogger] = None

    def __init__(self, connector: "AlcorWaxExchange", domain: str = CONSTANTS.DEFAULT_DOMAIN):
        super().__init__()
        self._connector = connector
        self._domain = domain

    # ── UserStreamTrackerDataSource interface ─────────────────────────────────

    async def _connected_websocket_assistant(self):
        """No WebSocket is used for user-stream data; this method is not called."""
        raise NotImplementedError(
            "AlcorWax uses REST polling for user stream data instead of WebSocket."
        )

    async def _subscribe_channels(self, websocket_assistant):
        pass

    async def listen_for_user_stream(self, output: asyncio.Queue):
        """
        Main loop that polls the WAX blockchain for the user's open orders
        and emits events to the exchange.
        """
        while True:
            try:
                await self._emit_order_updates(output)
                await asyncio.sleep(self.POLL_INTERVAL)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.logger().error(
                    "Unexpected error in Alcor WAX user stream listener.", exc_info=True
                )
                await asyncio.sleep(self.POLL_INTERVAL)

    async def _emit_order_updates(self, output: asyncio.Queue):
        """
        Fetch open buy and sell orders for the account from the on-chain tables
        and push synthetic order-update events to *output*.
        """
        try:
            orders = await self._connector.fetch_user_open_orders()
            for order in orders:
                event: Dict[str, Any] = {
                    "type": CONSTANTS.USER_ORDER_EVENT_TYPE,
                    "data": order,
                }
                output.put_nowait(event)
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger().warning(
                "Error fetching user open orders from WAX RPC.", exc_info=True
            )

    async def _process_event_message(self, event_message: Dict[str, Any], queue: asyncio.Queue):
        if event_message.get("type") in [
            CONSTANTS.USER_ORDER_EVENT_TYPE,
            CONSTANTS.USER_TRADE_EVENT_TYPE,
        ]:
            queue.put_nowait(event_message)
