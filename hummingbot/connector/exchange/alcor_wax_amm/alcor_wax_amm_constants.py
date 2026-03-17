"""
Constants for the Alcor Swap v2 (concentrated liquidity / CLMM) connector on WAX.

Reference SDK: https://github.com/alcorexchange/alcor-v2-sdk
"""

from hummingbot.core.api_throttler.data_types import LinkedLimitWeightPair, RateLimit

DEFAULT_DOMAIN = "alcor_wax_amm"
TESTNET_DOMAIN = "alcor_wax_amm_testnet"

HBOT_ORDER_ID_PREFIX = "HBOT"
MAX_ORDER_ID_LEN = 36

# ── REST API ──────────────────────────────────────────────────────────────────
MAINNET_REST_URL = "https://wax.alcor.exchange/api"
TESTNET_REST_URL = "https://testnet.alcor.exchange/api"

# ── WAX RPC (EOSIO/Antelope) ──────────────────────────────────────────────────
MAINNET_RPC_URL = "https://wax.greymass.com"
TESTNET_RPC_URL = "https://waxtestnet.greymass.com"

# ── Alcor Swap v2 smart contract ──────────────────────────────────────────────
MAINNET_SWAP_CONTRACT = "swap.alcor"
TESTNET_SWAP_CONTRACT = "swap.alcor"   # same name on testnet

# ── API paths ─────────────────────────────────────────────────────────────────
POOLS_PATH_URL = "/v2/pools"
POOL_PATH_URL = "/v2/pools/{pool_id}"

# ── Swap memo format (Alcor Swap v2) ─────────────────────────────────────────
# ``swapexactin#<pool_ids>#<receiver>#<min_output_extended_asset>#<deadline>``
# pool_ids  : comma-separated integer pool IDs
# deadline  : block number; 0 = no deadline
SWAP_MEMO_TEMPLATE = "swapexactin#{pool_ids}#{receiver}#{min_output}#{deadline}"
SWAP_MEMO_EXACT_OUT_TEMPLATE = "swapexactout#{pool_ids}#{receiver}#{max_input}#{deadline}"

# ── Fixed-point math constants (mirrors the TypeScript SDK) ──────────────────
Q64 = 2 ** 64
Q128 = 2 ** 128
MIN_TICK = -887272
MAX_TICK = 887272

# Fee tiers (in hundredths of a bip, i.e. fee / 1_000_000)
FEE_LOW = 500       # 0.05 %
FEE_MEDIUM = 3000   # 0.30 %
FEE_HIGH = 10000    # 1.00 %

TICK_SPACINGS = {
    FEE_LOW: 10,
    FEE_MEDIUM: 60,
    FEE_HIGH: 200,
}

# ── Rate limits ───────────────────────────────────────────────────────────────
ONE_MINUTE = 60
MAX_REQUEST = 120

IP_REQUEST_WEIGHT = "IP_REQUEST_WEIGHT_AMM"

RATE_LIMITS = [
    RateLimit(limit_id=IP_REQUEST_WEIGHT, limit=MAX_REQUEST, time_interval=ONE_MINUTE),
    RateLimit(
        limit_id=POOLS_PATH_URL,
        limit=MAX_REQUEST,
        time_interval=ONE_MINUTE,
        linked_limits=[LinkedLimitWeightPair(IP_REQUEST_WEIGHT, 1)],
    ),
    RateLimit(
        limit_id=POOL_PATH_URL,
        limit=MAX_REQUEST,
        time_interval=ONE_MINUTE,
        linked_limits=[LinkedLimitWeightPair(IP_REQUEST_WEIGHT, 1)],
    ),
]
