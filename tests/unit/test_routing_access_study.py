import numpy as np
from shapely.geometry import LineString, Point, box

from flashflood_data.pipelines.silver_road_access_points.reader import (
    AccessPoint,
    unique_supplements,
)
from tools.routing.access_study import connection_ranges, covered, sample_population


def test_access_dedup_keeps_existing_and_distant_homonyms():
    def candidate(key, x):
        return AccessPoint("settlement", key, "v", Point(x, 21), "source_point", name="Bản Đá")

    extra = [candidate("a", 104.001), candidate("b", 104.01), candidate("c", 104.011)]
    results = unique_supplements([candidate("existing", 104)], extra, box(103, 20, 105, 22))
    assert [p.source_feature_id for p in results] == ["b"]


def test_directed_access_to_interior_destination_and_closed_road():
    nodes = (np.array([0, 1, 2]), np.array([1, 2, 3]))
    active = np.array([True, True, True])
    reverse = np.array([False, False, False])
    reachable = connection_ranges(*nodes, active, reverse, [(1, 0.4)])
    assert covered(reachable, [0, 1, 1, 2], [0.8, 0.2, 0.6, 0.1]).tolist() == [
        True,
        True,
        False,
        False,
    ]
    active[1] = False
    blocked = connection_ranges(*nodes, active, reverse, [(1, 0.4)])
    assert not covered(blocked, [0, 1], [0.1, 0.7]).any()


def test_population_counts_each_cell_once_and_never_jumps_to_a_farther_open_road():
    roads = np.array([LineString([(0, 0), (50, 0)]), LineString([(0, 20), (50, 20)])])
    ranges = {"published": (np.array([-1.0, 1.0]), np.array([2.0, 2.0]))}
    points = np.array([Point(25, 0), Point(25, 10), Point(25, 19), Point(25, 200)])
    sums = sample_population(
        roads,
        np.array([True, True]),
        ranges,
        np.array([5.0, 10.0, 20.0, 40.0]),
        points,
        {"max_distance_m": 100, "ambiguity_m": 3},
    )
    assert sums == {"attached": 25.0, "far": 40.0, "ambiguous": 10.0, "published": 20.0}
