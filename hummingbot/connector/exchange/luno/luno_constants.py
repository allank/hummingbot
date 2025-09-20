# A single source of truth for constant variables related to the exchange
from hummingbot.core.api_throttler.data_types import LinkedLimitWeightPair, RateLimit

EXCHANGE_NAME = "luno"
DEFAULT_DOMAIN = ""
HBOT_BROKER_ID = "hummingbot"
HBOT_ORDER_ID = "t-HBOT"
MAX_ID_LEN = 30

# REST API endpoints
REST_URL = "https://api.luno.com/api/1"
EXCHANGE_REST_URL = "https://api.luno.com/api/exchange/1"

# Websocket endpoint
WS_URL = "wss://ws.luno.com/api/1/stream"

# Public endpoints
TICKERS_URL = "/tickers"
TICKER_URL = "/ticker"
MARKETS_URL = "/markets"
ORDERBOOK_URL = "/orderbook"
TRADES_URL = "/trades"

# Private endpoints
ACCOUNTS_URL = "/accounts"
BALANCE_URL = "/balance"
POST_ORDER_URL = "/postorder"
MARKET_ORDER_URL = "/marketorder"
CANCEL_ORDER_URL = "/stoporder"
GET_ORDER_URL = "/orders"
LIST_ORDERS_URL = "/listorders"

# Timeouts
MESSAGE_TIMEOUT = 30.0
PING_TIMEOUT = 10.0
API_CALL_TIMEOUT = 10.0
API_MAX_RETRIES = 4

# Intervals
SHORT_POLL_INTERVAL = 5.0
LONG_POLL_INTERVAL = 45.0
UPDATE_ORDER_STATUS_INTERVAL = 60.0
INTERVAL_TRADING_RULES = 600

# Rate limits
# Luno API calls are limited to 300 calls per minute.
# We'll set a conservative limit of 4 calls per second.
ALL_URL_LIMIT_ID = "All"
RATE_LIMITS = [
    RateLimit(limit_id=ALL_URL_LIMIT_ID, limit=4, time_interval=1),
    RateLimit(limit_id=TICKERS_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=TICKER_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=MARKETS_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=ORDERBOOK_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=TRADES_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=ACCOUNTS_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=BALANCE_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=POST_ORDER_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=MARKET_ORDER_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=CANCEL_ORDER_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=GET_ORDER_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
    RateLimit(limit_id=LIST_ORDERS_URL, limit=4, time_interval=1, linked_limits=[LinkedLimitWeightPair(ALL_URL_LIMIT_ID)]),
]
