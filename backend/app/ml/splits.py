"""Reproducible chronological partitions over unique PaySim time steps."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class ChronologicalBoundaries:
    train_start: int
    train_end_exclusive: int
    validation_start: int
    validation_end_exclusive: int
    test_start: int
    test_end_exclusive: int
    unique_steps: int


def chronological_boundaries(steps: Iterable[int]) -> ChronologicalBoundaries:
    ordered = sorted(set(steps))
    if len(ordered) < 3:
        raise ValueError("at least three unique time steps are required")
    train_end = max(1, int(len(ordered) * 0.70))
    validation_end = max(train_end + 1, int(len(ordered) * 0.85))
    if validation_end >= len(ordered):
        validation_end = len(ordered) - 1
    if train_end >= validation_end:
        raise ValueError("not enough unique steps for chronological partitions")
    return ChronologicalBoundaries(
        ordered[0],
        ordered[train_end],
        ordered[train_end],
        ordered[validation_end],
        ordered[validation_end],
        ordered[-1] + 1,
        len(ordered),
    )


def partition_for_step(step: int, boundaries: ChronologicalBoundaries) -> str:
    if boundaries.train_start <= step < boundaries.train_end_exclusive:
        return "train"
    if boundaries.validation_start <= step < boundaries.validation_end_exclusive:
        return "validation"
    if boundaries.test_start <= step < boundaries.test_end_exclusive:
        return "test"
    raise ValueError(f"step {step} is outside the recorded boundaries")
