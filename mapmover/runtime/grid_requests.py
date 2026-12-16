"""Partition occupied grid indices into disjoint provider rectangles, in source coordinates."""
from dataclasses import dataclass
from typing import Iterable

Cell = tuple[int, int]
Box = tuple[int, int, int, int]


def bounds(cells):
    rows, cols = zip(*cells)
    return min(rows), max(rows), min(cols), max(cols)


def area(box):
    top, bottom, left, right = box
    return (bottom - top + 1) * (right - left + 1)


@dataclass(frozen=True)
class Budget:
    per_request: int
    requests: int
    total: int

    def __post_init__(self):
        if min(self.per_request, self.requests, self.total) < 1:
            raise ValueError("Grid request budgets must be positive")


@dataclass(frozen=True)
class Plan:
    boxes: tuple[Box, ...]
    values: int
    largest: int
    fits: bool


def _scan(keys, lines):
    lo, hi = lines[keys[0]]
    for k in keys:
        lo, hi = min(lo, lines[k][0]), max(hi, lines[k][1])
        yield (abs(k - keys[0]) + 1) * (hi - lo + 1)


def _partition(cells):
    """Find the biggest area saving, preferring balanced cuts on ties."""
    box = bounds(cells)
    size = area(box)
    best = None
    for axis in (0, 1):
        lines = {}
        for cell in cells:
            k, v = cell[axis], cell[1-axis]
            lo, hi = lines.get(k, (v, v))
            lines[k] = min(v, lo), max(v, hi)
        keys = sorted(lines)
        right = list(_scan(keys[::-1], lines))[::-1]
        for k, a, b in zip(keys, _scan(keys, lines), right[1:]):
            score = (a+b, max(a, b), axis, k)
            if best is None or score < best:
                best = score
    return box, cells, best, size - best[0] if best else 0


def plan_grid(cells: Iterable[Cell], budget: Budget, *, values_per_cell=1, min_saving=None):
    """Stop at the first feasible plan unless optional extra splits pay for themselves.

    All covered cells belong to exactly one box. A failed plan is diagnostic
    only and must never be partially fetched. Coordinates must already use
    the provider's longitude convention; a cut can separate the seam.
    """
    cells = frozenset(cells)
    if not cells or values_per_cell < 1:
        raise ValueError("Expected occupied cells and a positive value count")
    initial = bounds(cells)
    cost = area(initial) * values_per_cell
    if cost <= min(budget.per_request, budget.total) and min_saving is None:
        return Plan((initial,), cost, cost, True)
    parts = [_partition(cells)]
    while True:
        costs = [area(p[0]) * values_per_cell for p in parts]
        total, largest = sum(costs), max(costs)
        fits = total <= budget.total and largest <= budget.per_request
        if (fits and min_saving is None) or len(parts) >= budget.requests:
            break
        choices = [i for i, p in enumerate(parts) if p[2] is not None
                   and (largest <= budget.per_request or costs[i] > budget.per_request)]
        if not choices:
            break
        i = max(choices, key=lambda j: (parts[j][3], costs[j], -j))
        if fits and parts[i][3] * values_per_cell < min_saving:
            break
        _, group, (_, _, axis, split), _ = parts.pop(i)
        first = frozenset(cell for cell in group if cell[axis] <= split)
        parts.extend((_partition(first), _partition(group - first)))
    return Plan(tuple(sorted(p[0] for p in parts)), total, largest, fits)
