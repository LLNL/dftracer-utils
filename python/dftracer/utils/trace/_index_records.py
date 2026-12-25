# SPDX-License-Identifier: MIT
"""``IndexRecords``: the stored records of the aggregation index."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar("T")


@dataclass(frozen=True)
class IndexRecords(Generic[T]):
    """The stored records of the aggregation index, one family per field."""

    regular: T
    """Complete events, with producer aggregates included in index rollups."""

    aggregated: T
    """Producer aggregates in a raw scan or profile counters in an index rollup."""

    counters: T
    """The ``ph=2`` counters, system counters included."""

    has_producer_aggregates: bool = False
    """Whether the result includes any producer aggregate records."""
