from decimal import Decimal
from typing import Any, Dict

from pydantic import ConfigDict, Field, SecretStr

from hummingbot.client.config.config_data_types import BaseConnectorConfigMap
from hummingbot.core.data_type.trade_fee import TradeFeeSchema

# ─── Connector metadata ───────────────────────────────────────────────────────
CENTRALIZED = False
EXAMPLE_PAIR = "TLM-WAX"

# Alcor CLOB is fee-free for makers and takers
DEFAULT_FEES = TradeFeeSchema(
    maker_percent_fee_decimal=Decimal("0"),
    taker_percent_fee_decimal=Decimal("0"),
)


def is_exchange_information_valid(exchange_info: Dict[str, Any]) -> bool:
    """
    Returns True when a market fetched from Alcor is active (not frozen).
    """
    return not exchange_info.get("frozen", True)


# ─── Config maps ──────────────────────────────────────────────────────────────

class AlcorWaxConfigMap(BaseConnectorConfigMap):
    connector: str = "alcor_wax"
    wax_account: str = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your WAX account name (e.g. myaccount.wam)",
            "is_secure": False,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    wax_private_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your WAX active private key",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    model_config = ConfigDict(title="alcor_wax")


KEYS = AlcorWaxConfigMap.model_construct()

OTHER_DOMAINS = ["alcor_wax_testnet"]
OTHER_DOMAINS_PARAMETER = {"alcor_wax_testnet": "alcor_wax_testnet"}
OTHER_DOMAINS_EXAMPLE_PAIR = {"alcor_wax_testnet": "TLM-WAX"}
OTHER_DOMAINS_DEFAULT_FEES = {"alcor_wax_testnet": DEFAULT_FEES}


class AlcorWaxTestnetConfigMap(BaseConnectorConfigMap):
    connector: str = "alcor_wax_testnet"
    wax_account: str = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your WAX testnet account name",
            "is_secure": False,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    wax_private_key: SecretStr = Field(
        default=...,
        json_schema_extra={
            "prompt": "Enter your WAX testnet active private key",
            "is_secure": True,
            "is_connect_key": True,
            "prompt_on_new": True,
        },
    )
    model_config = ConfigDict(title="alcor_wax_testnet")


OTHER_DOMAINS_KEYS = {"alcor_wax_testnet": AlcorWaxTestnetConfigMap.model_construct()}
