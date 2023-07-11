"""Create a version object for the Orcfax package."""

from collections import OrderedDict

try:
    import config
    from helpers import _software_version_string
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config
        from src.validator_node_api.helpers import _software_version_string
    except ModuleNotFoundError:
        from validator_node_api import config
        from validator_node_api.helpers import _software_version_string


def create_version_object() -> tuple[str, OrderedDict]:
    """Create the version object.

    Example:

    ```json
    {
        "@context": "https://schema.org",
        "@type": "CreativeWork",
        "description": {
            "@type": "TextObject",
            "text": "Cardano Open Oracle Protocol (COOP) schema version",
            "additionalType": "currentExchangeRate",
            "isBasedOn": {
            "@type": "SoftwareApplication",
            "applicationCategory": "oracle",
            "applicationSubcategory": "validator",
            "softwareName": "Orcfax Node",
            "softwareVersion": "Orcfax Node (0.0.0-dev)",
            "producer": {
                "@type": "Organization",
                "name": "Orcfax",
                "url": "https://orcfax.io/"
                }
            }
        },
        "version": 0
    }
    ```

    """

    producer = OrderedDict()
    producer["@type"] = "Organization"
    producer["name"] = config.SOURCE_ORGANIZATION
    producer["url"] = config.ORCFAX_URL

    based_on_obj = OrderedDict()
    based_on_obj["@type"] = "SoftwareApplication"
    based_on_obj["applicationCategory"] = "oracle"
    based_on_obj["applicationSubcategory"] = "validator"
    based_on_obj["softwareName"] = config.SOURCE_SYSTEM_NAME
    based_on_obj["softwareVersion"] = _software_version_string()
    based_on_obj["producer"] = producer

    description_obj = OrderedDict()
    description_obj["@type"] = "TextObject"
    description_obj["text"] = "Orcfax schema version"
    description_obj["additionalType"] = config.CURRENT_EXCHANGE_RATE

    description_obj["isBasedOn"] = based_on_obj

    version_obj = OrderedDict()

    version_obj["@context"] = config.SCHEMA_ORG
    version_obj["@type"] = "CreativeWork"
    version_obj["description"] = description_obj
    version_obj["version"] = config.ORCFAX_SCHEMA_VERSION

    version_file_name = (
        f"version-orcfax-price-feed-schema-v{config.ORCFAX_SCHEMA_VERSION}.json"
    )

    return version_file_name, version_obj
