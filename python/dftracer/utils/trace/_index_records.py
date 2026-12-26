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
    """Complete events. Index reads include producer aggregates here by default."""

    aggregated: T
    """Profile counters on the index. Raw scans put producer aggregates here by default."""

    counters: T
    """System counters on the index or all ``ph=2`` counters on a raw scan."""

    has_producer_aggregates: bool = False
    """Whether the result includes any producer aggregate records."""

    producer_aggregates: T | None = None
    """Only ``ph=3`` groups or raw records when split, otherwise ``None``."""
