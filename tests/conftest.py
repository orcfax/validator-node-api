"""Session scoped test parameters for the validator."""

# pylint: disable=C0103; upper case naming conventions.
# pylint: disable=R1732; using with for resource-allocating operations.

import os

import pytest

from src.validator_node_api import config

default_toml = """
# Mode: debug, or production.
debug=true

# Local database location.
database="{{%%DB%%}}"

# CER feed definitions for this instance.
cer-feeds="feeds"

# Certificates when run via SSL.
certs=""

[identity]

# UUID identifier for the validator.
validator-uuid="00000000-0000-0000-0000-000000000000"

[signing]

# Collecting node signing keys.
notaries=[
    "addr1vx8swknezpd9us24s0epznp0expy0rg7t8updmzh5lm3u4ql8gvts",
]

# Signing key enabled between the validator and the adapter.
signing-key="DISABLED"

[consensus]

# Number of nodes collecting for this validator.
collecting-nodes=3

# Number of values that need to agree with each other to enable
# publishing.
consensus-number=3

[arweave]
# location of the signing wallet, or "DISABLED" if inactive.
signing-wallet="DISABLED"

# create transaction endpoint(s) as an array to enable fallback methods.
create-transaction = []

[cardano-node]
ogmios = [
   "http://0.0.0.0:1447/health",
   "http://0.0.0.0:1447/health",
]

"""


@pytest.fixture(scope="function")
def default_ctx(mocker, tmp_path):
    """A default context to use with tests.

    For test specific changes you can modify individual values by
    doing somehting such as follows:

    ```python
        config.CTX_NOTARIES.set([])
        ctx = contextvars.copy_context()
    ```

    """
    toml_path = tmp_path / "config.toml"
    db_path = tmp_path / "validator_database.db"
    config_toml = default_toml.replace("{{%%DB%%}}", str(db_path.absolute()))
    os.environ["VALIDATOR_CONFIG"] = str(toml_path.absolute())
    with open(toml_path, "w", encoding="utf8") as conf_fp:
        conf_fp.write(config_toml)
    mocker.patch("src.validator_node_api.config.read_feeds_config")
    return config.read_config()
