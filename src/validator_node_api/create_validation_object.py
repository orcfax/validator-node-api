"""Code to generate a validator object for Orcfax."""

import platform
import sys
import uuid
from collections import OrderedDict

try:
    import config
    import feeds
    from helpers import _format_file_name_string, recreate_content_signature
    from validator_types import NodeData, NodeError
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config, feeds
        from src.validator_node_api.helpers import (
            _format_file_name_string,
            recreate_content_signature,
        )
        from src.validator_node_api.validator_types import NodeData, NodeError
    except ModuleNotFoundError:
        from validator_node_api import config, feeds
        from validator_node_api.helpers import (
            _format_file_name_string,
            recreate_content_signature,
        )
        from validator_node_api.validator_types import NodeData, NodeError


def retrieve_platform_information():
    """Print the version of Python on this machine."""
    return f"Python {sys.version} on {platform.platform(aliased=True)}"


def defensive_validation(validated_node: NodeData) -> None:
    """A defensive measure to doubly validate the content signature
    when leaving the validation process to make sure nothing has gone
    wrong along the way.
    """

    feed = validated_node.message.feed
    recreated_signature = recreate_content_signature(
        validated_node.message.timestamp,
        validated_node.message.data_points,
        validated_node.node_id,
    )
    valid = validated_node.message.content_signature == recreated_signature
    if not valid:
        raise NodeError(
            f"validation unexpectedly failed during validation message generation: {validated_node.message.content_signature} {valid} ({feed})"
        )


def create_based_on_obj(validated_node: NodeData) -> dict:
    """Create a based on object."""
    node_id = f"urn:orcfax:node:{validated_node.node_id}"

    based_on_obj = OrderedDict()
    based_on_obj["@type"] = "MediaObject"
    based_on_obj["name"] = (
        "the raw information sent to an Orcfax validator by an Orcfax node"
    )
    based_on_obj["identifier"] = node_id
    return based_on_obj


def create_contribution_object(validated_node: NodeData) -> dict:
    """Create a contribution object for the validation message."""

    org = validated_node.message.identity["location"]["org"]

    contributor_obj = OrderedDict()
    contributor_obj["@type"] = "Organization"
    contributor_obj["name"] = org

    loc = OrderedDict()
    address = OrderedDict()

    geo = validated_node.message.identity["location"]["loc"]
    locale = validated_node.message.identity["location"]["city"]
    country = validated_node.message.identity["location"]["region"]
    country_code = validated_node.message.identity["location"]["country"]

    address["@type"] = "PostalAddress"
    address["addressLocality"] = locale
    address["addressRegion"] = f"{country}, {country_code},"
    address["geo"] = geo

    loc["address"] = address

    contributor_obj["locationCreated"] = loc

    return contributor_obj


def create_content_sig_event_obj(
    feed_obj: feeds.FeedObj, validated_node: NodeData
) -> OrderedDict:
    """Create a content validity object."""

    content_signature_event_obj = OrderedDict()

    content_signature_event_obj["@type"] = "Event"
    content_signature_event_obj["description"] = (
        "successful content signature generation for Orcfax node data"
    )
    content_signature_event_obj["startDate"] = validated_node.validation_timestamp

    recorded_in_obj = OrderedDict()
    recorded_in_obj["@type"] = "CreativeWork"

    description_obj = OrderedDict()
    description_obj["@type"] = "TextObject"
    description_obj["comment"] = (
        "an Orcfax content signature is a sha256 digest of a node's 'collected timestamp', 'data-points' in-order and the 'node identifier' (uuid)"
    )
    description_obj["sha256"] = validated_node.message.content_signature

    recorded_in_obj["description"] = description_obj

    has_part_obj = []

    creative_one = OrderedDict()
    creative_one["@type"] = "CreativeWork"
    creative_one["description"] = "collecting timestamp"
    creative_one["text"] = validated_node.message.timestamp

    creative_two = OrderedDict()
    creative_two["@type"] = "CreativeWork"
    creative_two["description"] = f"data points for {feed_obj.pair_1}-{feed_obj.pair_2}"
    creative_two["text"] = [
        f"{data_point}" for data_point in validated_node.message.data_points
    ]

    creative_three = OrderedDict()
    creative_three["@type"] = "CreativeWork"
    creative_three["description"] = "node identifier (uuid)"
    creative_three["text"] = validated_node.node_id

    has_part_obj.append(creative_one)
    has_part_obj.append(creative_two)
    has_part_obj.append(creative_three)

    recorded_in_obj["hasPart"] = has_part_obj
    content_signature_event_obj["recordedIn"] = recorded_in_obj

    return content_signature_event_obj


def create_average_selection_event_obj(
    feed_obj: feeds.FeedObj, validated_node: NodeData
) -> dict:
    """Create a specific statistical object for the given feed type."""
    if feed_obj.feed_type == feeds.FEED_TYPE_CNT:
        return create_cnt_average_event_obj(feed_obj, validated_node)
    # Otherwise we have a FIAT price-pair.
    return create_median_selection_event_obj(validated_node)


def create_cnt_average_event_obj(
    feed_obj: feeds.FeedObj, validated_node: NodeData
) -> dict:
    """Create a statistical object for the CNT price feeds.

    Token volume is converted to a floating point according to its
    number of decimals.

    - Dex Price is determined by dividing token[0] by token[1].
    - Dex Price is validated against the already retrieved price.
    - Total volume of tokens (on all DEXes) is generated cumulatively by
      adding all token volumes.
    - Average price is then determined by dividing total volume of
      token[0] by total volume of token[1].

    E.g. To get price of ADA in FACT: divide the total volume of FACT by total volume of ADA.
         And to get the price of FACT in ADA, divide the total volume of ADA by FACT

    In the CNT configuration, we will see ADA first and the CNT second,
    as such, the first calculation we will see is always 'volume of
    token two (CNT) divided by volume of token one (ADA)'

    Example:

    ```json
        {
            "variableMeasured": {
                "@type": "Observation",
                "measurementMethod": "volume/liquidity average sum(valueReference[1]) divided by sum(valueReference[0])",
                "value": "0.030034673053879336",
                "valueReference": [
                    [
                342820.691061,
                429041.308056,
                1120227.361336
                    ],
                    [
                11373370.788173,
                14298789.484641,
                37324675.319795
                    ]
                ]
            }
        }
    ```

    """

    median_selection_event_obj = OrderedDict()
    median_selection_event_obj["@type"] = "Event"
    median_selection_event_obj["description"] = (
        f"average price is determined by dividing total volume of {feed_obj.pair_2} by total volume of {feed_obj.pair_1}"
    )
    median_selection_event_obj["startDate"] = validated_node.validation_timestamp

    volume_average_obj = OrderedDict()
    volume_average_obj["@type"] = "Observation"
    volume_average_obj["measurementMethod"] = (
        f"volume/liquidity average sum(valueReference[1]) ({feed_obj.pair_2}) divided by sum(valueReference[0]) ({feed_obj.pair_1})",
    )
    volume_average_obj["value"] = validated_node.message.calculated_value
    volume_average_obj["valueReference"] = [
        f"{data_point}" for data_point in validated_node.message.data_points
    ]

    median_selection_event_obj["about"] = volume_average_obj
    return median_selection_event_obj


def create_median_selection_event_obj(validated_node: NodeData) -> dict:
    """Create an event object for median selection in FIAT feeds."""

    median_selection_event_obj = OrderedDict()
    median_selection_event_obj["@type"] = "Event"
    median_selection_event_obj["description"] = (
        "selection of median value from collected node data"
    )
    median_selection_event_obj["startDate"] = validated_node.validation_timestamp

    about_obj = OrderedDict()
    about_obj["@type"] = "StatisticalVariable"
    about_obj["measurementMethod"] = (
        "median calculation of a minimum of three data sources from the selected collector node"
    )

    technique_obj = []
    prop_val_one = OrderedDict()
    prop_val_two = OrderedDict()

    prop_val_one["@type"] = "PropertyValue"
    prop_val_one["name"] = "SoftwareApplication"
    prop_val_one["value"] = retrieve_platform_information()

    prop_val_two["@type"] = "PropertyValue"
    prop_val_two["name"] = "SoftwarePackage"
    prop_val_two["value"] = "statistics"

    technique_obj.append(prop_val_one)
    technique_obj.append(prop_val_two)

    about_obj["measurementTechnique"] = technique_obj

    variable_measured_obj = OrderedDict()
    variable_measured_obj["@type"] = "Observation"
    variable_measured_obj["measurementMethod"] = "median value"
    variable_measured_obj["value"] = validated_node.message.calculated_value
    variable_measured_obj["valueReference"] = [
        f"{data_point}" for data_point in validated_node.message.data_points
    ]

    about_obj["variableMeasured"] = variable_measured_obj
    median_selection_event_obj["about"] = about_obj

    return median_selection_event_obj


def combine_validation_objects(
    based_on_obj: dict,
    contributor_obj: dict,
    content_signature_event_obj: dict,
    average_selection_event_obj: dict,
) -> tuple[dict, str]:
    """Combine all of our validation objects into a single validation
    object.
    """
    event_obj = []
    event_obj.append(content_signature_event_obj)
    event_obj.append(average_selection_event_obj)

    validation_obj = OrderedDict()
    validation_obj_identifier = f"urn:orcfax:{uuid.uuid4()}"
    validation_obj["@context"] = config.SCHEMA_ORG
    validation_obj["type"] = "MediaObject"
    validation_obj["identifier"] = validation_obj_identifier
    validation_obj["isBasedOn"] = based_on_obj
    validation_obj["contributor"] = contributor_obj
    validation_obj["additionalType"] = event_obj

    return validation_obj, validation_obj_identifier


def create_validation_object(
    feed_obj: feeds.FeedObj, validated_node: NodeData
) -> tuple[str, str, str]:
    """Create a validation object.

    A validation object is made up of the following.

    1. Create based on object.
    2. Create contribution object.
    3. Create content validation event object.
    4. Create statistical event object.

    Example:

    ```json
    {
        "@context": "https://schema.org",
        "type": "MediaObject",
        "identifier": "urn:orcfax:8d49b38d-264a-4610-b2ce-d11204a313ad",
        "isBasedOn": {
            "@type": "MediaObject",
            "name": "the raw information sent to an Orcfax validator by an Orcfax node",
            "identifier": "urn:orcfax:node:70c75120-b170-4e41-9009-d5a03415e560"
        },
        "contributor": {
            "@type": "Organization",
            "name": "AS14061 DigitalOcean, LLC",
            "locationCreated": {
                "address": {
                    "@type": "PostalAddress",
                    "addressLocality": "Sydney",
                    "addressRegion": "New South Wales, AU,",
                    "geo": "-33.9092,151.1940"
                },
                "additionalType": {
                    "@type": "PropertyValue",
                    "name": "IP address",
                    "value": "170.64.189.192",
                    "valueReference": "https://ipinfo.io/"
                }
            }
        },
        "event": [
            {
                "@type": "Event",
                "description": "successful content signature generation for Orcfax node data",
                "startDate": "2023-08-24T09:36:37Z",
                "recordedIn": {
                    "@type": "CreativeWork",
                    "description": {
                        "@type": "TextObject",
                        "comment": "an Orcfax content signature is a sha256 digest of a node's 'collected timestamp', 'data-points' in-order and the 'node identifier' (uuid)",
                        "sha256": "e1493c569e38afaa6239bfea07dbfdc90435044c972074d029eb27777d28613b"
                    },
                    "hasPart": [
                    {
                        "@type": "CreativeWork",
                        "description": "collecting timestamp",
                        "text": "2023-08-24T09:36:09Z"
                    },
                    {
                        "@type": "CreativeWork",
                        "description": "data points",
                        "text": [
                            "0.26741",
                            "0.2673",
                            "0.2672557992"
                        ]
                    },
                        {
                            "@type": "CreativeWork",
                            "description": "node identifier (uuid)",
                            "text": "70c75120-b170-4e41-9009-d5a03415e560"
                        }
                    ]
                }
            },
            {
                "@type": "Event",
                "description": "selection of median value from collected node data",
                "startDate": "2023-08-24T09:36:37Z",
                "about": {
                    "@type": "StatisticalVariable",
                    "measurementMethod": "median calculation of a minimum of three data sources from the selected collector node",
                    "measurementTechnique": [
                        {
                            "@type": "PropertyValue",
                            "name": "SoftwareApplication",
                            "value": "Python 3.10.12 (main, Jun 11 2023, 05:26:28) [GCC 11.4.0] on Linux-6.2.6-76060206-generic-x86_64-with-glibc2.35"
                        },
                        {
                            "@type": "PropertyValue",
                            "name": "SoftwarePackage",
                            "value": "statistics",
                            "version": null
                        }
                    ],
                    "variableMeasured": {
                        "@type": "Observation",
                        "measurementMethod": "median value",
                        "value": "0.2673",
                        "valueReference": [
                            "0.26741",
                            "0.2673",
                            "0.2672557992"
                        ]
                    }
                }
            }
        ]
    }
    ```
    """

    defensive_validation(validated_node)
    based_on_obj = create_based_on_obj(validated_node)
    contributor_obj = create_contribution_object(validated_node)
    content_signature_event_obj = create_content_sig_event_obj(
        feed_obj=feed_obj, validated_node=validated_node
    )

    average_selection_event_obj = create_average_selection_event_obj(
        feed_obj=feed_obj, validated_node=validated_node
    )

    validation_obj, validation_obj_identifier = combine_validation_objects(
        based_on_obj=based_on_obj,
        contributor_obj=contributor_obj,
        content_signature_event_obj=content_signature_event_obj,
        average_selection_event_obj=average_selection_event_obj,
    )

    feed_id = feed_obj.name
    validation_file_name = _format_file_name_string(
        f"validation-{feed_id}-{validated_node.validation_timestamp}.json"
    )
    return validation_file_name, validation_obj, validation_obj_identifier
