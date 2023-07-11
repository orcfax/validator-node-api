"""Select an Orcfax node from valid sources.

Ideally we can make this as transparent as possible from this module.
"""

import contextvars
import logging
import random
from dataclasses import dataclass, field
from statistics import median
from typing import Final

try:
    import config
    import validation_algorithm
    from helpers import orcfax_round
    from validator_types import NodeData, NodeError
except ModuleNotFoundError:
    try:
        from src.validator_node_api import config, validation_algorithm
        from src.validator_node_api.helpers import orcfax_round
        from src.validator_node_api.validator_types import NodeData, NodeError
    except ModuleNotFoundError:
        from validator_node_api import config, validation_algorithm
        from validator_node_api.helpers import orcfax_round
        from validator_node_api.validator_types import NodeData, NodeError

logger = logging.getLogger(__name__)

# Minimum number of nodes needed to calculate median.
MIN_NODES_MEDIAN: Final[int] = 3

# Rounding for even number of nodes; decimal places.
CALCULATED_ROUNDING_VALUE: Final[int] = 4


@dataclass
class ValidationSelectionObject:
    """Object that captures the selection of an Orcfax node during
    validation.

    This object is designed to be statistical in nature, helping us to
    audit the validator's capabilities.
    """

    # Number of nodes expected by the validator.
    no_nodes: str = field(default=0)

    # All nodes in contention after validation.
    contending_nodes_all: list[str] = field(default_factory=list)

    # All nodes in contention after selecting the median.
    contending_nodes_final: list[str] = field(default_factory=list)

    # Median value selected.
    median_value: float = field(default=0.0)

    # Final node selection.
    selected_node: NodeData = field(default=None)

    # Minimum contention process used = True, alt. random = False, e.g.
    # when the number of nodes is too low.
    minimum_contention: bool = False

    def __str__(self):
        return (
            f"Nodes used by validator: {self.no_nodes} :: "
            f"all valid: {len(self.contending_nodes_all)} :: "
            f" median value: {self.median_value} :: "
            f"contending median nodes: {len(self.contending_nodes_final)} :: "
            f"selected: {self.selected_node.node_id} :: "
            f"timestamp: {self.selected_node.message.timestamp} :: "
            f"minimum contention threshold: {self.minimum_contention}"
        )


def validation_selection_object(  # pylint: disable=R0913, R0917
    ctx: contextvars.Context,
    contending_all: list[str],
    contending_final: list[str],
    median_value: float,
    selected: str,
    minimum_contention: bool,
):
    """Construct a validation selection object for return to the caller."""
    selection_object = ValidationSelectionObject()
    selection_object.no_nodes = ctx[config.CTX_NODES_NUMBER]
    selection_object.contending_nodes_all = contending_all
    selection_object.contending_nodes_final = contending_final
    selection_object.median_value = median_value
    selection_object.selected_node = selected
    selection_object.minimum_contention = minimum_contention
    return selection_object


def select_median_contending_nodes(
    nodes: list[NodeData],
) -> tuple[float, list[NodeData]]:
    """Median nodes to be selected from those that are valid and
    returned.

    If we have an even number of nodes, e.g. 4 instead of 5 or 3, we
    round the node values and median to three decimal places in an
    attempt to find one matching node to publish the value from.

    This approach should enable selection of nodes within a similar
    range of one another. If there are bigger outliers then it is
    likely a NodeError will be raised and we will need to repeat
    validation.
    """
    values = [orcfax_round(float(node.message.calculated_value)) for node in nodes]
    logger.info(
        "selecting nodes matching median from node values: %s %s",
        values,
        validation_algorithm.VALIDATION_ALGORITHM,
    )
    median_value = median(values)
    median_nodes = []
    if len(nodes) % 2 == 0:
        logger.info(
            "even number of nodes to generate median from, rounding to '%s' decimal places %s",
            CALCULATED_ROUNDING_VALUE,
            validation_algorithm.VALIDATION_ALGORITHM,
        )
        rounded_median = round(median_value, CALCULATED_ROUNDING_VALUE)
        for node in nodes:
            if (
                round(float(node.message.calculated_value), CALCULATED_ROUNDING_VALUE)
                != rounded_median
            ):
                continue
            median_nodes.append(node)
        return rounded_median, median_nodes
    for node in nodes:
        if orcfax_round(float(node.message.calculated_value)) != orcfax_round(
            median_value
        ):
            continue
        median_nodes.append(node)
    return median_value, median_nodes


def select_node_from_valid_sources(
    ctx: contextvars.Context,
    nodes: list[NodeData],
) -> NodeData:
    """Given a list of valid nodes select the node returning the median
    value.

    If we have enough nodes, which we should always do, we find the
    median value of the valid nodes and then return a random selection
    from the remaining number of nodes.
    """
    feed = nodes[0].message.feed
    median_value, median_nodes = select_median_contending_nodes(nodes)
    if not median_nodes:
        raise NodeError(
            f"no nodes returned after attempting to select median: {median_value} {validation_algorithm.VALIDATION_ALGORITHM} ({feed})"
        )
    selected = random.choice(median_nodes)
    selection_obj = validation_selection_object(
        ctx=ctx,
        contending_all=nodes,
        contending_final=median_nodes,
        median_value=median_value,
        selected=selected,
        minimum_contention=True,
    )
    logger.info(
        "%s (median: %s) %s",
        selection_obj,
        median_value,
        validation_algorithm.VALIDATION_ALGORITHM,
    )
    return selection_obj
