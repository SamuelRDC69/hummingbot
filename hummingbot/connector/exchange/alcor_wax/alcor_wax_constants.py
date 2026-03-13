from hummingbot.core.api_throttler.data_types import LinkedLimitWeightPair, RateLimit
from hummingbot.core.data_type.in_flight_order import OrderState

DEFAULT_DOMAIN = "alcor_wax"
TESTNET_DOMAIN = "alcor_wax_testnet"

HBOT_ORDER_ID_PREFIX = "HBOT"
MAX_ORDER_ID_LEN = 36

# --- REST API Base URLs ---
MAINNET_REST_URL = "https://wax.alcor.exchange/api"
TESTNET_REST_URL = "https://testnet.alcor.exchange/api"

# --- WAX RPC nodes (EOSIO/Antelope) ---
MAINNET_RPC_URL = "https://wax.greymass.com"
TESTNET_RPC_URL = "https://waxtestnet.greymass.com"

# --- Alcor CLOB smart contracts ---
MAINNET_CLOB_CONTRACT = "alcordexmain"
TESTNET_CLOB_CONTRACT = "alcordextest"

# --- Native WAX token ---
WAX_TOKEN_SYMBOL = "WAX"
WAX_TOKEN_CONTRACT = "eosio.token"
WAX_TOKEN_PRECISION = 8

# --- API path templates ---
MARKETS_PATH_URL = "/v2/markets"
TICKERS_PATH_URL = "/v2/tickers"
ORDERBOOK_PATH_URL = "/v2/tickers/{ticker_id}/orderbook"
HISTORICAL_TRADES_PATH_URL = "/v2/tickers/{ticker_id}/historical_trades"
MARKET_PATH_URL = "/v2/markets/{market_id}"

# Order book snapshot depth
ORDER_BOOK_DEPTH = 20

# Polling / retry settings
TRANSACTION_REQUEST_ATTEMPTS = 5
RETRY_INTERVAL = 2
WS_HEARTBEAT_TIME_INTERVAL = 30

# Rate limit identifiers
ONE_MINUTE = 60
ONE_SECOND = 1
MAX_REQUEST = 120

IP_REQUEST_WEIGHT = "IP_REQUEST_WEIGHT"

RATE_LIMITS = [
    RateLimit(limit_id=IP_REQUEST_WEIGHT, limit=MAX_REQUEST, time_interval=ONE_MINUTE),
    RateLimit(
        limit_id=MARKETS_PATH_URL,
        limit=MAX_REQUEST,
        time_interval=ONE_MINUTE,
        linked_limits=[LinkedLimitWeightPair(IP_REQUEST_WEIGHT, 1)],
    ),
    RateLimit(
        limit_id=TICKERS_PATH_URL,
        limit=MAX_REQUEST,
        time_interval=ONE_MINUTE,
        linked_limits=[LinkedLimitWeightPair(IP_REQUEST_WEIGHT, 1)],
    ),
    RateLimit(
        limit_id=ORDERBOOK_PATH_URL,
        limit=MAX_REQUEST,
        time_interval=ONE_MINUTE,
        linked_limits=[LinkedLimitWeightPair(IP_REQUEST_WEIGHT, 1)],
    ),
    RateLimit(
        limit_id=HISTORICAL_TRADES_PATH_URL,
        limit=MAX_REQUEST,
        time_interval=ONE_MINUTE,
        linked_limits=[LinkedLimitWeightPair(IP_REQUEST_WEIGHT, 1)],
    ),
]

# Alcor order states from the on-chain table
ORDER_STATE = {
    "active": OrderState.OPEN,
    "partial": OrderState.PARTIALLY_FILLED,
    "filled": OrderState.FILLED,
    "cancelled": OrderState.CANCELED,
    "closed": OrderState.FILLED,
}

# User stream event types from the Alcor websocket / poll
USER_TRADE_EVENT_TYPE = "trade"
USER_ORDER_EVENT_TYPE = "order"
