"""Configuration for the validator node."""

import contextvars
import json
import logging
import os
import tomllib
from typing import Final

logger = logging.getLogger(__name__)


class ConfigException(Exception):
    """Exception to raise for config to enable failing early."""


# #############################################################################
# ######################### Metadata config ###################################
# #############################################################################

# Format dates consistently.
UTC_TIME_FORMAT: Final[str] = "%Y-%m-%dT%H:%M:%SZ"

# Schema.org.
SCHEMA_ORG: Final[str] = "https://schema.org"

# Orcfax chema-version.
#
# This value is expected to be an integer, but you may see a string during
# release testing to denote schema related release candidates, e.g. "2.rc2
ORCFAX_SCHEMA_VERSION: Final[int] = 3

# Source-organization
SOURCE_ORGANIZATION: Final[str] = "Orcfax"

# Organization URL
ORCFAX_URL = "https://orcfax.io/"

# Software and agent.
SOURCE_SYSTEM_NAME: Final[str] = "Orcfax Node"

# Platform UUID.

# currentExchangeRate for fact type CER.
CURRENT_EXCHANGE_RATE = "currentExchangeRate"

# #############################################################################
# ########################## Validation config ################################
# #############################################################################

# Threshold for updates from nodes in seconds, 1 min + 20 seconds.
NODES_TIME_THRESHOLD: Final[int] = 80

# Threshold for the current block height.
CARDANO_BLOCK_SPEED = 20
BLOCK_HEIGHT_THRESHOLD = int(NODES_TIME_THRESHOLD / CARDANO_BLOCK_SPEED)

# Decimal places to use in the validation.
DECIMAL_PLACES: Final[int] = 10

# #############################################################################
# ######################### Application config ################################
# #############################################################################

# Allow features to be disabled, e.g. when reading from .env file.
FEATURE_DISABLED = "DISABLED"

# Default database.
DEFAULT_DATABASE = "/tmp/orcfax_validator.db"

# Number of nodes we're expecting data from.
DEFAULT_COLLECTING_NODES: Final[int] = 6

# Number of nodes we need to find consensus.
DEFAULT_CONSENSUS_NUMBER: Final[int] = 3

# Default/debug validator ID.
DEFAULT_VALIDATOR_UUID = "00000000-0000-0000-0000-000000000000"

# URN prefix.
URN_PREFIX = "urn:orcfax:system:"

# Default system URN.
DEFAULT_SOURCE_SYSTEM_URN = f"{URN_PREFIX}{DEFAULT_VALIDATOR_UUID}"

# #############################################################################
# ############################ ContextVars ####################################
# #############################################################################

CTX_DEBUG = contextvars.ContextVar("DEBUG", default=True)
CTX_FEEDS = contextvars.ContextVar("CER_FEEDS", default={})
CTX_ORCFAX_ARWEAVE_WALLET = contextvars.ContextVar(
    "ORCFAX_ARWEAVE_WALLET", default=FEATURE_DISABLED
)
CTX_NODE_SIGNING_KEY = contextvars.ContextVar(
    "NODE_SIGNING_KEY", default=FEATURE_DISABLED
)
CTX_DATABASE = contextvars.ContextVar("VALIDATOR_DB", default=DEFAULT_DATABASE)
CTX_NOTARIES = contextvars.ContextVar("CIP8_NOTARIES", default=FEATURE_DISABLED)
CTX_NODES_NUMBER = contextvars.ContextVar(
    "COLLECTING_NODES", default=DEFAULT_COLLECTING_NODES
)
CTX_NODES_CONSENSUS_NUMBER = contextvars.ContextVar(
    "CONSENSUS_NUMBER", default=DEFAULT_CONSENSUS_NUMBER
)
CTX_VALIDATOR_ID = contextvars.ContextVar(
    "VALIDATOR_UUID", default=DEFAULT_VALIDATOR_UUID
)
CTX_SOURCE_SYSTEM_URN = contextvars.ContextVar(
    "SOURCE_SYSTEM_URN", default=DEFAULT_SOURCE_SYSTEM_URN
)
CTX_CERTS = contextvars.ContextVar("CERTS", default="")
CTX_ARKLY_CREATE_TX_ENDPOINT = contextvars.ContextVar(
    "ARKLY_CREATE_TX_ENDPOINT", default=[]
)
CTX_OGMIOS = contextvars.ContextVar("OGMIOS", default=[])

# Context values that should not be exposed anywhere.
SECURE_CTX = [
    CTX_NODE_SIGNING_KEY,
    CTX_ORCFAX_ARWEAVE_WALLET,
]

ALL_CTX = [
    CTX_DEBUG,
    CTX_VALIDATOR_ID,
    CTX_DATABASE,
    CTX_FEEDS,
    CTX_NOTARIES,
    CTX_NODES_NUMBER,
    CTX_NODES_CONSENSUS_NUMBER,
    CTX_CERTS,
    CTX_ARKLY_CREATE_TX_ENDPOINT,
    CTX_OGMIOS,
]


def output_context_debug():
    """Not to be used in production.

    Output the complete application context on restart to observe
    values.
    """
    if not CTX_DEBUG.get():
        return
    for item in ALL_CTX:
        logger.debug("%s: %s", item.name, item.get())


def read_arkly_endpoints(config):
    """Read arkly configs from the config file."""
    arkly = config["arweave"]["create-transaction"]
    if isinstance(arkly, list) and len(arkly) > 0:
        return arkly[0]
    CTX_ORCFAX_ARWEAVE_WALLET.set(FEATURE_DISABLED)
    logger.warning(
        "arkly/arweave endpoint is not set, packages will not be stored on the L0"
    )
    return ""


def read_feeds_config(config) -> dict:
    """Read the cer-feeds.json file."""
    loc = config["cer-feeds"]
    feeds = {}
    try:
        with open(loc, "r", encoding="utf-8") as feeds_fp:
            feeds = json.loads(feeds_fp.read())
    except OSError as err:
        raise OSError(f"cannot access feeds listing: {loc}") from err
    except json.JSONDecodeError as err:
        raise json.JSONDecodeError(
            msg="error reading cer-feeds file",
            doc=loc,
            pos=err.pos,
        ) from err
    return feeds


def read_arweave_wallet(config) -> str:
    """Validate the Arweave wallet and return its path."""
    loc = config["arweave"]["signing-wallet"]
    if loc.upper() == FEATURE_DISABLED:
        logger.warning(
            "arkly/arweave is `DISABLED`, packages will not be stored on the L0"
        )
        return FEATURE_DISABLED
    wallet_keys: Final[list] = ["d", "dp", "dq", "e", "kty", "n", "p", "q", "qi"]
    key = ""
    try:
        with open(loc, "r", encoding="utf-8") as key_fp:
            key = json.loads(key_fp.read())
        for item in wallet_keys:
            if item in key:
                continue
            raise KeyError(f"wallet not well-formed, missing '{item}'")
    except OSError as err:
        raise OSError(f"cannot validate Arweave wallet: {loc}") from err
    except json.JSONDecodeError as err:
        raise json.JSONDecodeError(
            msg="error reading arweave signing key",
            doc=loc,
            pos=err.pos,
        ) from err
    return loc


def read_signing_key(config: dict) -> str:
    """Read the signing key so it can be added to the application
    context.
    """
    loc = config["signing"]["signing-key"]
    if loc.upper() == FEATURE_DISABLED:
        logger.warning(
            "signing key is not set, data cannot be signed for publishing: DEBUG=True"
        )
        CTX_DEBUG.set(True)
        return FEATURE_DISABLED
    key = ""
    try:
        with open(loc, "r", encoding="utf-8") as key_fp:
            key = key_fp.read()
    except OSError as err:
        raise OSError(f"cannot open signing key file: {loc}") from err
    return key


def read_notaries(config: dict):
    """Read notaries and return them if they are enabled."""
    notaries = config["signing"]["notaries"]
    if notaries == []:
        logger.warning(
            "there are no notaries validator cannot handle signed data: DEBUG=True"
        )
        CTX_DEBUG.set(True)
        return FEATURE_DISABLED
    return notaries


def read_ogmios_endpoints(config: dict) -> list:
    """Read the ogmios settings from the config."""
    endpoints = config["cardano-node"]["ogmios"]
    try:
        endpoints[0]
    except IndexError as err:
        raise IndexError("ogmios endpoints list is empty") from err
    return endpoints


def read_config_into_context(config: dict):
    """Read the validator configuration into its global context."""

    try:
        CTX_DEBUG.set(config["debug"])
        CTX_VALIDATOR_ID.set(config["identity"]["validator-uuid"])
        CTX_SOURCE_SYSTEM_URN.set(f"{URN_PREFIX}{CTX_VALIDATOR_ID.get()}")
        CTX_DATABASE.set(config["database"])
        CTX_NOTARIES.set(read_notaries(config))
        CTX_NODES_NUMBER.set(int(config["consensus"]["collecting-nodes"]))
        CTX_NODES_CONSENSUS_NUMBER.set(int(config["consensus"]["consensus-number"]))
        CTX_NODE_SIGNING_KEY.set(read_signing_key(config))
        CTX_ORCFAX_ARWEAVE_WALLET.set(read_arweave_wallet(config))
        CTX_FEEDS.set(read_feeds_config(config))
        CTX_CERTS.set(config["certs"])
        CTX_ARKLY_CREATE_TX_ENDPOINT.set(read_arkly_endpoints(config))
        CTX_OGMIOS.set(read_ogmios_endpoints(config))
    except (IndexError, ValueError, KeyError, OSError, json.JSONDecodeError) as err:
        raise ConfigException(f"cannot initialize validator: {err}") from err


def read_config_into_partial_context(config: dict):
    """Read the validator configuration into its global context."""

    try:
        CTX_DEBUG.set(config["debug"])
        CTX_VALIDATOR_ID.set(config["identity"]["validator-uuid"])
        CTX_SOURCE_SYSTEM_URN.set(f"{URN_PREFIX}{CTX_VALIDATOR_ID.get()}")
        CTX_DATABASE.set(config["database"])
        CTX_NOTARIES.set(read_notaries(config))
        CTX_NODES_NUMBER.set(int(config["consensus"]["collecting-nodes"]))
        CTX_NODES_CONSENSUS_NUMBER.set(int(config["consensus"]["consensus-number"]))
        CTX_NODE_SIGNING_KEY.set(read_signing_key(config))
        CTX_ORCFAX_ARWEAVE_WALLET.set(read_arweave_wallet(config))
        CTX_FEEDS.set(read_feeds_config(config))
        CTX_CERTS.set(config["certs"])
        CTX_ARKLY_CREATE_TX_ENDPOINT.set(read_arkly_endpoints(config))
    except (IndexError, ValueError, KeyError, OSError, json.JSONDecodeError) as err:
        raise ConfigException(f"cannot initialize validator: {err}") from err


def load_toml_config() -> dict:
    """Read the TOML config file.

    An exception is raised if the file cannot be found or read correctly.
    """
    conf_file = ""
    try:
        conf_file = os.environ["VALIDATOR_CONFIG"]
    except KeyError as err:
        raise ConfigException(
            "config toml path `VALIDATOR_CONFIG` needs to be set"
        ) from err
    try:
        with open(conf_file, "rb") as conf_fp:
            conf = tomllib.load(conf_fp)
    except (FileNotFoundError, tomllib.TOMLDecodeError) as err:
        raise ConfigException(f"error reading config: {err}") from err
    return conf


def read_config() -> contextvars.Context:
    """Read the TOML configuration for the validator."""

    try:
        config = load_toml_config()
    except ConfigException as err:
        logger.error("unable to configure node: %s", err)
        raise err
    read_config_into_context(config)
    return contextvars.copy_context()


def partial_app_init() -> contextvars.Context:
    """Read the TOML configuration for the validator and return a
    partial initialization satisfying the Uvicorn 2-phase startup:

    1. Uvicorn starts and needs global information.
    2. FastAPI then starts using the full validator config.
    """

    try:
        config = load_toml_config()
    except ConfigException as err:
        logger.error("unable to configure node: %s", err)
        raise err
    read_config_into_partial_context(config)
    return contextvars.copy_context()
