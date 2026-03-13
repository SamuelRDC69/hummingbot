"""
Configuration utilities for the Alcor Swap v2 (AMM / CLMM) connector on WAX.
"""

from decimal import Decimal
from typing import Any, Dict

from pydantic import ConfigDict, Field, SecretStr

from hummingbot.client.config.config_data_types import BaseConnectorConfigMap
from hummingbot.core.data_type.trade_fee import TradeFeeSchema

# ── Connector metadata ────────────────────────────────────────────────────────
CENTRALIZED = False
EXAMPLE_PAIR = "TLM-WAX"

# Alcor Swap v2 charges a fee that varies by pool (0.05 %, 0.30 %, or 1.00 %).
# We use the most common medium-fee tier as the default.
DEFAULT_FEES = TradeFeeSchema(
    maker_percent_fee_decimal=Decimal("0.003"),
    taker_percent_fee_decimal=Decimal("0.003"),
)


def is_pool_valid(pool: Dict[str, Any]) -> bool:
    """
    Returns True when a pool entry from the Alcor API is active and tradeable.
    """
    return pool.get("active", False) and pool.get("sqrtPriceX64", "0") != "0"


# ── Config maps ───────────────────────────────────────────────────────────────

class AlcorWaxAmmConfigMap(BaseConnectorConfigMap):
    connector: str = "alcor_wax_amm"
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
    model_config = ConfigDict(title="alcor_wax_amm")


KEYS = AlcorWaxAmmConfigMap.model_construct()

OTHER_DOMAINS = ["alcor_wax_amm_testnet"]
OTHER_DOMAINS_PARAMETER = {"alcor_wax_amm_testnet": "alcor_wax_amm_testnet"}
OTHER_DOMAINS_EXAMPLE_PAIR = {"alcor_wax_amm_testnet": "TLM-WAX"}
OTHER_DOMAINS_DEFAULT_FEES = {"alcor_wax_amm_testnet": DEFAULT_FEES}


class AlcorWaxAmmTestnetConfigMap(BaseConnectorConfigMap):
    connector: str = "alcor_wax_amm_testnet"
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
    model_config = ConfigDict(title="alcor_wax_amm_testnet")


OTHER_DOMAINS_KEYS = {"alcor_wax_amm_testnet": AlcorWaxAmmTestnetConfigMap.model_construct()}
