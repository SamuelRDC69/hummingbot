"""
Web utility helpers for the Alcor Swap v2 (AMM/CLMM) connector on WAX.
"""

import time
from decimal import Decimal
from typing import Optional

import hummingbot.connector.exchange.alcor_wax_amm.alcor_wax_amm_constants as CONSTANTS
from hummingbot.core.api_throttler.async_throttler import AsyncThrottler
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory


def public_rest_url(path_url: str, domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    base = (
        CONSTANTS.MAINNET_REST_URL
        if domain in (CONSTANTS.DEFAULT_DOMAIN,)
        else CONSTANTS.TESTNET_REST_URL
    )
    return base + path_url


def rpc_url(domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    return (
        CONSTANTS.MAINNET_RPC_URL
        if domain == CONSTANTS.DEFAULT_DOMAIN
        else CONSTANTS.TESTNET_RPC_URL
    )


def swap_contract(domain: str = CONSTANTS.DEFAULT_DOMAIN) -> str:
    return (
        CONSTANTS.MAINNET_SWAP_CONTRACT
        if domain == CONSTANTS.DEFAULT_DOMAIN
        else CONSTANTS.TESTNET_SWAP_CONTRACT
    )


def build_api_factory(
    throttler: Optional[AsyncThrottler] = None,
    domain: str = CONSTANTS.DEFAULT_DOMAIN,
) -> WebAssistantsFactory:
    throttler = throttler or create_throttler()
    return WebAssistantsFactory(throttler=throttler)


def build_api_factory_without_time_synchronizer_pre_processor(
    throttler: AsyncThrottler,
) -> WebAssistantsFactory:
    return WebAssistantsFactory(throttler=throttler)


def create_throttler() -> AsyncThrottler:
    return AsyncThrottler(CONSTANTS.RATE_LIMITS)


async def get_current_server_time(throttler=None, domain: str = CONSTANTS.DEFAULT_DOMAIN) -> float:
    return time.time()


# ── Pool math helpers (Python port of alcor-v2-sdk) ──────────────────────────

def sqrt_price_x64_to_price(sqrt_price_x64: int, token_a_decimals: int, token_b_decimals: int) -> Decimal:
    """
    Convert a sqrtPriceX64 value from the Alcor pool to a human-readable price.

    price_raw = (sqrtPriceX64 / 2^64)^2
    price = price_raw * (10^tokenA_decimals) / (10^tokenB_decimals)

    :param sqrt_price_x64: The sqrtPriceX64 integer stored on-chain
    :param token_a_decimals: Decimal precision of tokenA
    :param token_b_decimals: Decimal precision of tokenB
    :return: Price of tokenA denominated in tokenB
    """
    if sqrt_price_x64 == 0:
        return Decimal("0")
    q64 = Decimal(CONSTANTS.Q64)
    sqrt_price = Decimal(sqrt_price_x64) / q64
    price_raw = sqrt_price ** 2
    # Adjust for token decimals
    decimal_adjustment = Decimal(10 ** token_a_decimals) / Decimal(10 ** token_b_decimals)
    return price_raw * decimal_adjustment


def tick_to_sqrt_price_x64(tick: int) -> int:
    """
    Convert a tick index to sqrtPriceX64 using the formula:
        sqrt(1.0001^tick) * 2^64
    """
    import math
    sqrt_price = math.sqrt(1.0001 ** tick)
    return int(sqrt_price * (2 ** 64))


def build_swap_memo(
    pool_ids: list,
    receiver: str,
    min_output_str: str,
    deadline: int = 0,
) -> str:
    """
    Build the Alcor Swap v2 transfer memo for an exact-in swap.

    Format: ``swapexactin#<pool_ids>#<receiver>#<min_output_extended_asset>#<deadline>``
    Example: ``swapexactin#2#myaccount.wam#1.0013 USDT@tethertether#0``
    """
    pool_ids_str = ",".join(str(p) for p in pool_ids)
    return CONSTANTS.SWAP_MEMO_TEMPLATE.format(
        pool_ids=pool_ids_str,
        receiver=receiver,
        min_output=min_output_str,
        deadline=deadline,
    )
