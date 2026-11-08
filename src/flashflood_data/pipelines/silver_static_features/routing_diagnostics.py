"""Account for every basin pixel without altering the routing or acceptance gate."""

import numpy as np


def routing_budget(downstream, order, inside, valid, reference_cells):
    """Partition basin contributions by the first reference or terminal reached.

    Context pixels carry zero weight. References can be interior outlets on a
    continuing river; treat them as absorbing only for this accounting, without
    modifying the actual downstream array. Missing DEM pixels remain explicit.
    """
    if inside.shape != valid.shape or inside.size != downstream.size:
        raise ValueError("routing budget requires matching grid shapes")
    references = set(reference_cells)
    if any(not 0 <= index < inside.size or not valid.ravel()[index] for index in references):
        raise ValueError("routing budget references must be valid grid cells")
    roots = np.full(inside.size, -1, dtype="int64")
    for index in reversed(order):
        target = int(downstream[index])
        roots[index] = index if index in references or target < 0 else roots[target]
    weighted = inside.ravel() & valid.ravel()
    if np.any(roots[weighted] < 0):
        raise ValueError("routing budget contains unresolved paths")
    terminals, counts = np.unique(roots[weighted], return_counts=True)
    total = int(inside.sum())
    missing = int((inside & ~valid).sum())
    partitions = [
        {"cell_index": int(index), "is_reference": int(index) in references,
         "basin_cell_count": int(count), "basin_fraction": int(count) / total if total else None}
        for index, count in zip(terminals, counts, strict=True)
    ]
    height, width = inside.shape
    for item in partitions:
        r, c = divmod(item["cell_index"], width)
        item.update(inside_basin=bool(inside[r, c]),
                    at_context_edge=r in (0, height - 1) or c in (0, width - 1),
                    at_valid_data_edge=any(
                        not (0 <= r + dr < height and 0 <= c + dc < width) or not valid[r + dr, c + dc]
                        for dr in (-1, 0, 1) for dc in (-1, 0, 1) if dr or dc
                    ))
    partitions.sort(key=lambda item: (-item["basin_cell_count"], item["cell_index"]))
    assigned = sum(item["basin_cell_count"] for item in partitions if item["is_reference"])
    other = sum(item["basin_cell_count"] for item in partitions if not item["is_reference"])
    if assigned + other + missing != total:
        raise ValueError("routing budget does not conserve basin pixels")
    return {
        "total_basin_cell_count": total, "valid_basin_cell_count": int(weighted.sum()),
        "missing_dem_cell_count": missing, "reference_cell_count": assigned,
        "other_terminal_cell_count": other, "conservation_passed": True,
        "terminal_count": len(partitions), "partitions": partitions,
    }
