"""
WAX / EOSIO authentication and transaction signing for the Alcor CLOB connector.

Signing is done via the ``eospy`` library which implements the secp256k1-based
EOSIO key format and transaction serialisation used by WAX (Antelope).
"""

from __future__ import annotations

import asyncio
import logging
from decimal import Decimal
from typing import Any, Dict, List, Optional

from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.connections.data_types import RESTRequest, WSRequest
from hummingbot.logger import HummingbotLogger

logger: Optional[HummingbotLogger] = None


def _get_logger():
    global logger
    if logger is None:
        logger = logging.getLogger(__name__)
    return logger


class AlcorWaxAuth(AuthBase):
    """
    Handles WAX private-key signing and on-chain transaction submission.

    Transaction broadcasting (push_transaction) calls the WAX RPC node
    via eospy in a thread-pool so it doesn't block the event loop.
    """

    def __init__(self, wax_account: str, wax_private_key: str, rpc_url: str):
        self._account = wax_account
        self._private_key = wax_private_key
        self._rpc_url = rpc_url
        self._cleos = None  # Lazy-initialised; see _get_cleos()

    # ── Properties ────────────────────────────────────────────────────────────

    @property
    def account(self) -> str:
        return self._account

    # ── AuthBase interface ────────────────────────────────────────────────────

    async def rest_authenticate(self, request: RESTRequest) -> RESTRequest:
        """Public Alcor REST endpoints don't require authentication headers."""
        return request

    async def ws_authenticate(self, request: WSRequest) -> WSRequest:
        """Public Alcor WebSocket endpoints don't require authentication."""
        return request

    # ── EOSIO helpers ─────────────────────────────────────────────────────────

    def _get_cleos(self):
        """Return a lazily-created eospy Cleos instance."""
        if self._cleos is None:
            from eospy.cleos import Cleos
            self._cleos = Cleos(url=self._rpc_url)
        return self._cleos

    def _build_transfer_trx(
        self,
        from_account: str,
        to_contract: str,
        token_contract: str,
        quantity_str: str,
        memo: str,
    ) -> Dict[str, Any]:
        """
        Build an EOSIO token transfer transaction dict ready for eospy.

        :param from_account:  Sender WAX account
        :param to_contract:   Recipient contract (e.g. ``alcordexmain``)
        :param token_contract: Token contract (e.g. ``eosio.token``)
        :param quantity_str:  Quantity string like ``"10.00000000 WAX"``
        :param memo:          Alcor order memo
        """
        return {
            "actions": [
                {
                    "account": token_contract,
                    "name": "transfer",
                    "authorization": [
                        {"actor": from_account, "permission": "active"}
                    ],
                    "data": {
                        "from": from_account,
                        "to": to_contract,
                        "quantity": quantity_str,
                        "memo": memo,
                    },
                }
            ]
        }

    def _build_cancel_trx(
        self,
        clob_contract: str,
        action_name: str,
        market_id: int,
        order_id: int,
    ) -> Dict[str, Any]:
        """
        Build a cancelbuy / cancelsell transaction dict.

        :param clob_contract: ``alcordexmain`` or ``alcordextest``
        :param action_name:   ``cancelbuy`` or ``cancelsell``
        :param market_id:     Numeric Alcor market ID
        :param order_id:      On-chain order ID
        """
        return {
            "actions": [
                {
                    "account": clob_contract,
                    "name": action_name,
                    "authorization": [
                        {"actor": self._account, "permission": "active"}
                    ],
                    "data": {
                        "executor": self._account,
                        "market_id": market_id,
                        "order_id": order_id,
                    },
                }
            ]
        }

    def _push_transaction_sync(self, trx: Dict[str, Any]) -> Dict[str, Any]:
        """
        Signs and broadcasts a transaction synchronously (runs inside a thread).
        Returns the node's response dict which contains ``transaction_id``.
        """
        from eospy.keys import EOSKey

        cleos = self._get_cleos()
        key = EOSKey(self._private_key)
        resp = cleos.push_transaction(trx, key, broadcast=True)
        return resp

    async def push_transaction(self, trx: Dict[str, Any]) -> str:
        """
        Signs and broadcasts an EOSIO transaction, returning the transaction ID.
        Runs eospy's synchronous call in a thread pool to avoid blocking the loop.
        """
        loop = asyncio.get_event_loop()
        resp = await loop.run_in_executor(None, self._push_transaction_sync, trx)
        return resp.get("transaction_id", "")

    # ── Convenience wrappers used by the exchange ─────────────────────────────

    async def place_buy_order(
        self,
        clob_contract: str,
        quote_token_contract: str,
        quote_quantity_str: str,
        base_symbol: str,
        base_contract: str,
    ) -> str:
        """
        Place a buy (bid) order on Alcor CLOB by transferring the quote token
        (usually WAX) to the DEX contract with the appropriate memo.

        Memo format: ``<desired_base_amount> <BASE>@<base_contract>``
        The amount field in the memo encodes the *maximum* base the buyer wants.
        Alcor matches at the best available ask price.
        """
        memo = f"buy"
        trx = self._build_transfer_trx(
            from_account=self._account,
            to_contract=clob_contract,
            token_contract=quote_token_contract,
            quantity_str=quote_quantity_str,
            memo=memo,
        )
        return await self.push_transaction(trx)

    async def place_sell_order(
        self,
        clob_contract: str,
        base_token_contract: str,
        base_quantity_str: str,
        quote_symbol: str,
        quote_contract: str,
    ) -> str:
        """
        Place a sell (ask) order on Alcor CLOB by transferring the base token
        to the DEX contract with the appropriate memo.

        Memo format: ``sell``
        """
        memo = "sell"
        trx = self._build_transfer_trx(
            from_account=self._account,
            to_contract=clob_contract,
            token_contract=base_token_contract,
            quantity_str=base_quantity_str,
            memo=memo,
        )
        return await self.push_transaction(trx)

    async def cancel_buy_order(
        self,
        clob_contract: str,
        market_id: int,
        order_id: int,
    ) -> str:
        trx = self._build_cancel_trx(clob_contract, "cancelbuy", market_id, order_id)
        return await self.push_transaction(trx)

    async def cancel_sell_order(
        self,
        clob_contract: str,
        market_id: int,
        order_id: int,
    ) -> str:
        trx = self._build_cancel_trx(clob_contract, "cancelsell", market_id, order_id)
        return await self.push_transaction(trx)

    async def get_token_balance(self, token_contract: str, token_symbol: str) -> Decimal:
        """
        Query the WAX chain for the account's balance of a specific token.
        Returns Decimal(0) if the account holds none.
        """
        loop = asyncio.get_event_loop()

        def _fetch():
            cleos = self._get_cleos()
            rows = cleos.get_currency_balance(token_contract, self._account, token_symbol)
            if rows:
                # rows looks like ["10.00000000 WAX"]
                amount_str = rows[0].split()[0]
                return Decimal(amount_str)
            return Decimal("0")

        return await loop.run_in_executor(None, _fetch)
