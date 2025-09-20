from decimal import Decimal

from pydantic import ConfigDict, Field, SecretStr

from hummingbot.client.config.config_data_types import BaseConnectorConfigMap
from hummingbot.connector.exchange.luno import luno_constants as CONSTANTS
from hummingbot.core.data_type.trade_fee import TradeFeeSchema

CENTRALIZED = True
EXAMPLE_PAIR = "XBT-ZAR"
DEFAULT_FEES = TradeFeeSchema(
    maker_percent_fee_decimal=Decimal("0.001"),
    taker_percent_fee_decimal=Decimal("0.001"),
)


class LunoConfigMap(BaseConnectorConfigMap):
    connector: str = "luno"
    luno_api_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": lambda cm: f"Enter your {CONSTANTS.EXCHANGE_NAME} API key",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        }
    )
    luno_secret_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": lambda cm: f"Enter your {CONSTANTS.EXCHANGE_NAME} secret key",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        }
    )
    model_config = ConfigDict(title="luno")


KEYS = LunoConfigMap.model_construct()
