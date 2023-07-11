"""Help to make sure that loading config is consistent and reliable.
"""

# pylint: disable=C0103; variable does not conform to snake case.

import os

import pytest

from src.validator_node_api import config

err_t1 = """
not-valid=true
"""

err_t2 = """
"""

err_t3 = """
debug=true
"""

err_t4 = """
# Mode: debug, or production.
debug=true

# Local database location.
database="/tmp/orcfax_validator.db"

# CER feed definitions for this instance.
cer-feeds=""

# Certificates when run via SSL.
certs=""

[identity]

# UUID identifier for the validator.
validator-uuid="00000000-0000-0000-0000-000000000000"

[signing]

# Collecting node signing keys.
notaries=[]

# Signing key enabled between the validator and the adapter.
signing-key="DISABLED"

[consensus]

# Number of nodes collecting for this validator.
collecting-nodes=2

# Number of values that need to agree with each other to enable
# publishing.
consensus-number="zero"

[arweave]
# location of the signing wallet, or "DISABLED" if inactive.
signing-wallet="DISABLED"

# create transaction endpoint(s) as an array to enable fallback methods.
create-transaction = []

"""


err_config_tests = [
    # No debug field.
    (err_t1),
    # Empty config.
    (err_t2),
    # No identity
    (err_t3),
    # Consensus number is invald.
    (err_t4),
]


@pytest.mark.parametrize("conf", err_config_tests)
def test_config_error(mocker, tmp_path, conf):
    """Error condition tests."""

    config_file = tmp_path / "test.toml"
    config_file.write_text(conf)
    os.environ["VALIDATOR_CONFIG"] = str(config_file)
    mocker.patch("src.validator_node_api.config.read_feeds_config")
    with pytest.raises(config.ConfigException):
        config.read_config()


t1 = """
# Mode: debug, or production.
debug=false

# Local database location.
database="/tmp/orcfax_validator.db"

# CER feed definitions for this instance.
cer-feeds="feeds"

# Certificates when run via SSL.
certs="certs1"

[identity]

# UUID identifier for the validator.
validator-uuid="00000000-0000-0000-0000-000000000000"

[signing]

# Collecting node signing keys.
notaries=[
    "123",
]

# Signing key enabled between the validator and the adapter.
signing-key="DISABLED"

[consensus]

# Number of nodes collecting for this validator.
collecting-nodes=2

# Number of values that need to agree with each other to enable
# publishing.
consensus-number=2

[arweave]
# location of the signing wallet, or "DISABLED" if inactive.
signing-wallet="DISABLED"

# create transaction endpoint(s) as an array to enable fallback methods.
create-transaction = []

[cardano-node]
ogmios=[
    "http://example1.com/",
]

"""

t1_res = [
    False,
    "00000000-0000-0000-0000-000000000000",
    "/tmp/orcfax_validator.db",
    {},
    ["123"],
    2,
    2,
    "certs1",
    "",
    ["http://example1.com/"],
    # Hidden vars.
    {},
    "DISABLED",
]

t2 = """
# Mode: debug, or production.
debug=true

# Local database location.
database="/var/tmp/orcfax_validator.db"

# CER feed definitions for this instance.
cer-feeds="/tmp/feeds.json"

# Certificates when run via SSL.
certs="certs2"

[identity]

# UUID identifier for the validator.
validator-uuid="00000000-0000-0000-0000-000000000001"

[signing]

# Collecting node signing keys.
notaries=[
    "123",
    "345",
]

# Signing key enabled between the validator and the adapter.
signing-key="/tmp/signing_key.json"

[consensus]

# Number of nodes collecting for this validator.
collecting-nodes=3

# Number of values that need to agree with each other to enable
# publishing.
consensus-number=3

[arweave]
# location of the signing wallet, or "DISABLED" if inactive.
signing-wallet="/tmp/arweave_wallet.json"

# create transaction endpoint(s) as an array to enable fallback methods.
create-transaction = [
    "http://example.com",
]

[cardano-node]
ogmios=[
    "http://example.com/",
]

"""

t2_res = [
    True,
    "00000000-0000-0000-0000-000000000001",
    "/var/tmp/orcfax_validator.db",
    {},
    ["123", "345"],
    3,
    3,
    "certs2",
    "http://example.com",
    ["http://example.com/"],
    # Hidden vars.
    {},
    "wallet",
]


config_tests = [
    # Ensure all values are set.
    (t1, t1_res),
    # Again with different values.
    (t2, t2_res),
]


@pytest.mark.parametrize("conf, expected", config_tests)
def test_config_good(mocker, tmp_path, conf, expected):
    """Test select non-error conditions."""
    config_file = tmp_path / "test.toml"
    config_file.write_text(conf)
    os.environ["VALIDATOR_CONFIG"] = str(config_file)
    mocker.patch("src.validator_node_api.config.read_feeds_config", return_value={})
    mocker.patch("src.validator_node_api.config.read_signing_key", return_value={})
    mocker.patch(
        "src.validator_node_api.config.read_arweave_wallet", return_value="wallet"
    )
    ctx = config.read_config()
    context_list = config.ALL_CTX + config.SECURE_CTX
    res = []
    for item in context_list:
        res.append(ctx[item])
    assert res == expected


disabled_t1 = """
# Mode: debug, or production.
debug=true

# Local database location.
database="/var/tmp/orcfax_validator.db"

# CER feed definitions for this instance.
cer-feeds="/tmp/feeds.json"

# Certificates when run via SSL.
certs="certs2"

[identity]

# UUID identifier for the validator.
validator-uuid="00000000-0000-0000-0000-000000000001"

[signing]

# Collecting node signing keys.
notaries="DISABLED"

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
ogmios=[
    "http://example.com/"
]

"""

disabled_t1_res = [
    True,
    "00000000-0000-0000-0000-000000000001",
    "/var/tmp/orcfax_validator.db",
    {},
    "DISABLED",
    3,
    3,
    "certs2",
    "",
    ["http://example.com/"],
    # Hidden vars.
    "DISABLED",
    "DISABLED",
]


disabled_config_tests = [
    # Ensure all values are set.
    (disabled_t1, disabled_t1_res),
]


@pytest.mark.parametrize("conf, expected", disabled_config_tests)
def test_config_disabled(mocker, tmp_path, conf, expected):
    """Ensure disabled parameters are predictable."""
    config_file = tmp_path / "test.toml"
    config_file.write_text(conf)
    os.environ["VALIDATOR_CONFIG"] = str(config_file)
    mocker.patch("src.validator_node_api.config.read_feeds_config", return_value={})
    ctx = config.read_config()
    context_list = config.ALL_CTX + config.SECURE_CTX
    res = []
    for item in context_list:
        res.append(ctx[item])
    assert res == expected
