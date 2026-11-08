"""Diagnostic native-grid D8 decoding; never interpolate categorical flow codes.

HydroSHEDS v1.1 uses ESRI D8, 0 for terminal cells (coastal OR inland), and
255 for NoData. An MSK/reference is needed to interpret a zero as an inland sink.
This decoder does not register a diagnostic raster as a production input.
"""

from collections import deque

import numpy as np

D8 = {1: (0, 1), 2: (1, 1), 4: (1, 0), 8: (1, -1),
      16: (0, -1), 32: (-1, -1), 64: (-1, 0), 128: (-1, 1)}


def native_d8_graph(codes, *, nodata=255):
    """Decode existing directions without filling sinks or inventing edge routes."""
    if codes.ndim != 2:
        raise ValueError('native D8 requires a two-dimensional grid')
    valid = codes != nodata
    if not np.isin(codes[valid], [0, *D8]).all():
        raise ValueError('unsupported native D8 direction code')
    height, width = codes.shape
    downstream = np.full(codes.size, -1, dtype='int64')
    for r, c in zip(*np.where(valid), strict=True):
        code = int(codes[r, c])
        if code == 0:
            continue
        dr, dc = D8[code]
        rr, cc = r + dr, c + dc
        if 0 <= rr < height and 0 <= cc < width and valid[rr, cc]:
            downstream[r * width + c] = rr * width + cc
    indegree = np.zeros(codes.size, dtype='int64')
    np.add.at(indegree, downstream[downstream >= 0], 1)
    queue = deque(int(i) for i in np.flatnonzero(valid) if indegree[i] == 0)
    order = []
    while queue:
        index = queue.popleft()
        order.append(index)
        target = downstream[index]
        if target >= 0:
            indegree[target] -= 1
            if indegree[target] == 0:
                queue.append(int(target))
    if len(order) != int(valid.sum()):
        raise ValueError('native D8 contains a cycle')
    return downstream, order, valid


def verify_terminal_endpoints(codes, downstream, endpoint_cells):
    """Accept one zero endpoint only when the other endpoint drains to that cell.

    The river's ENDORHEIC/NEXT_DOWN attributes must establish the terminal type
    outside this function. A zero code alone does not distinguish land and ocean.
    """
    if len(endpoint_cells) != 2 or len(set(endpoint_cells)) != 2:
        return None
    if any(not 0 <= cell < codes.size for cell in endpoint_cells):
        return None
    zeros = [cell for cell in endpoint_cells if codes.ravel()[cell] == 0]
    if len(zeros) != 1:
        return None
    terminal = zeros[0]
    index = next(cell for cell in endpoint_cells if cell != terminal)
    seen = set()
    while index >= 0 and index not in seen:
        if index == terminal:
            return terminal
        seen.add(index)
        index = int(downstream[index])
    return None
