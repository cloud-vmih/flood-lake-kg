from types import SimpleNamespace
from unittest.mock import Mock

from flashflood_data.serving.public import facilities


def test_public_facilities_query_only_named_linked_rows_and_omit_internal_ids():
    trino = Mock()
    trino.query.return_value = [{
        "facility_id": "internal-id", "name": "School", "facility_type": "education",
        "basins": ["11"], "geometry_json": '{"type":"Point","coordinates":[104,21]}',
        "lon": 104, "lat": 21,
    }]
    repository = SimpleNamespace(
        trino=trino, basin_scope=Mock(return_value={"basin_version": "basin-published"}),
    )

    result = facilities(repository, "scope")

    repository.basin_scope.assert_called_once_with("scope", None)
    sql = trino.query.call_args.args[0]
    assert "FROM assets JOIN links" in sql
    assert "NULLIF(trim(name), '') IS NOT NULL" in sql
    assert "basin_version = 'basin-published'" in sql
    assert result["features"] == [{
        "type": "Feature", "geometry": {"type": "Point", "coordinates": [104, 21]},
        "properties": {"name": "School", "category": "education", "basins": ["11"], "center": [104, 21]},
    }]
