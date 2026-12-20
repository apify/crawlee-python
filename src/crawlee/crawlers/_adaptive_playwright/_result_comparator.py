from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from crawlee._utils.docs import docs_group

if TYPE_CHECKING:
    from collections.abc import Callable

    from crawlee import CrawlingRequest
    from crawlee.storages import StorageTransactionView


@docs_group('Other')
@dataclass(frozen=True)
class AdaptiveResultContext:
    """Passed to the `result_checker` and `result_comparator` of `AdaptivePlaywrightCrawler` along with the results."""

    request: CrawlingRequest
    """The request whose handler produced the results."""


def create_default_comparator(
    result_checker: Callable[[StorageTransactionView, AdaptiveResultContext], bool] | None,
) -> Callable[[StorageTransactionView, StorageTransactionView, AdaptiveResultContext], bool]:
    """Create a default comparator function for evaluating request handler results."""
    if result_checker:
        # Fallback comparator if only user-specific checker is defined.
        return lambda result_1, result_2, context: (
            result_checker(result_1, context) and result_checker(result_2, context)
        )
    # Fallback default comparator.
    return push_data_only_comparator


def push_data_only_comparator(
    result_1: StorageTransactionView, result_2: StorageTransactionView, _context: AdaptiveResultContext
) -> bool:
    """Compare results by comparing their pushed items. Ignore other parts of results in comparison."""
    return result_1.dataset_items == result_2.dataset_items
