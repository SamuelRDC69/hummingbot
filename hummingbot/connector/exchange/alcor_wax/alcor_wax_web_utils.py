"""
Web utility helpers for the Alcor WAX connector.
"""

import time
from typing import Callable, Optional

import hummingbot.connector.exchange.alcor_wax.alcor_wax_constants as CONSTANTS
from hummingbot.connector.time_synchronizer import TimeSynchronizer
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


def public_rest_url(path_url: str, domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    base = CONSTANTS.MAINNET_REST_URL if domain == CONSTANTS.DEFAULT_DOMAIN else CONSTANTS.TESTNET_REST_URL
    return base + path_url


def rpc_url(domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    return CONSTANTS.MAINNET_RPC_URL if domain == CONSTANTS.DEFAULT_DOMAIN else CONSTANTS.TESTNET_RPC_URL


def clob_contract(domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    return (
        CONSTANTS.MAINNET_CLOB_CONTRACT
        if domain == CONSTANTS.DEFAULT_DOMAIN
        else CONSTANTS.TESTNET_CLOB_CONTRACT
    )


def ticker_id_from_market(market: dict) -> str:
    """
    Build the Alcor ticker-id string from a market dict returned by /v2/markets.

    Format: ``<BASE_SYMBOL>-<BASE_CONTRACT>_<QUOTE_SYMBOL>-<QUOTE_CONTRACT>``
    Note: Alcor's naming is inverted (their ``base_token`` is actually the
    non-WAX token, and ``quote_token`` is WAX), but the ticker_id convention
    follows the API convention.
    """
    base = market["quote_token"]   # the token you receive (base in HB sense)
    quote = market["base_token"]   # WAX / the token you spend (quote in HB sense)
    base_sym = base["symbol"]["name"].lower()
    base_contract = base["contract"]
    quote_sym = quote["symbol"]["name"].lower()
    quote_contract = quote["contract"]
    return f"{base_sym}-{base_contract}_{quote_sym}-{quote_contract}"


def hb_trading_pair_from_market(market: dict) -> str:
    """
    Convert an Alcor market dict to a hummingbot-format trading pair string.
    e.g. ``TLM-WAX``
    """
    base = market["quote_token"]
    quote = market["base_token"]
    return f"{base['symbol']['name'].upper()}-{quote['symbol']['name'].upper()}"


def build_api_factory(
    throttler: Optional[AsyncThrottler] = None,
    time_synchronizer: Optional[TimeSynchronizer] = None,
    domain: str = CONSTANTS.DEFAULT_DOMAIN,
    time_provider: Optional[Callable] = None,
    auth: Optional[AuthBase] = None,
) -> WebAssistantsFactory:
    throttler = throttler or create_throttler()
    api_factory = WebAssistantsFactory(
        throttler=throttler,
        auth=auth,
    )
    return api_factory


def build_api_factory_without_time_synchronizer_pre_processor(
    throttler: AsyncThrottler,
) -> WebAssistantsFactory:
    return WebAssistantsFactory(throttler=throttler)


def create_throttler() -> AsyncThrottler:
    return AsyncThrottler(CONSTANTS.RATE_LIMITS)


async def get_current_server_time(throttler=None, domain: str = CONSTANTS.DEFAULT_DOMAIN) -> float:
    """Alcor does not expose a dedicated server-time endpoint; use local time."""
    return time.time()
