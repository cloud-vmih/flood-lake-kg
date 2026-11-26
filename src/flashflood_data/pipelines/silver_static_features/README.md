# Silver static feature kernels

Các hàm thuần để tổng hợp DEM, SoilGrids, WorldCover và WorldPop theo basin. Package này chưa có
DAG; `pipeline.py`, `runtime.py` và `airflow.py` sẽ được bổ sung khi triển khai Bronze → Silver.
Code ở đây chưa đọc các snapshot Bronze/Meta và chưa publish Iceberg. Kernel terrain cũ vẫn còn
giữ một DEM metric trong `dataset/derived`; hành vi này phải được thay bằng publish MinIO/Meta khi
triển khai DAG lakehouse.

Luồng ETL, task graph, contract input/output và trạng thái từng file được mô tả tại
[`docs/silver_basin_static_features_etl.md`](../../../../docs/silver_basin_static_features_etl.md).

## Stream-gradient methods and `abs()` audit

`derive_hydrology_features` keeps `gradient_method="legacy_endpoint_abs_v1"` as its default.
This version samples the first/last vertex of each **basin-clipped source line** and divides
`abs(start - end)` by clipped source-line length, then weights accepted values by that length.
An uphill endpoint pair therefore contributes a positive gradient. The existing
`stream_gradient_reversed_reach_count` flags these pairs; it does **not** exclude them.
`stream_gradient_valid_reach_count` in this legacy method means numerically sampled, including
reversed and flat pairs, rather than physically approved. The added
`stream_gradient_abs_applied_reach_count` makes the number of sign corrections explicit.
Legacy numeric columns are preserved; existing feature outputs are not recomputed.

The audit affects `stream_gradient_m_per_m`, its acceptance denominator and gradient QA counts
for builds that supplied `dem_path`/`dem`. Drainage density, river length/count, basin area,
BasinATLAS joins and terrain predictors do not use this `abs()` branch. The repository contains
no static-feature publishing DAG or production build inventory, so previously persisted builds
must be located and compared by their owning consumer before any rollout. This change does not
establish that a previous build used physically approved slopes.

The opt-in method `dem_d8_topology_snap_v1` consumes a shared checksummed routing manifest and
matcher diagnostics computed in the caller's own context, without reading River Network output:

```python
features = derive_hydrology_features(
    rivers, basins,
    gradient_method="dem_d8_topology_snap_v1",
    routing_artifact=manifest["manifest_uri"],
    expected_routing_signature=requested_signature,
    expected_matching_signature=requested_matching_signature,
    reach_diagnostics=diagnostics,
)
```

`requested_signature` must identify the DEM/domain/grid/config selected by the consumer.
The shared loader revalidates the ready manifest, signature, all raster checksums and grids.
`rivers` and `diagnostics` require unique, nonnull `river_reach_id`; diagnostics are a pandas
DataFrame from the approved matcher, with `matching_signature`, `source_geometry_sha256`,
`source_geometry_crs`, `hydraulic_method`, `hydraulic_quality_status`,
`hydrology_artifact_id`, `elevation_drop_m`, `dem_path_length_m` and `path_coordinates` (metric
coordinates in the artifact CRS). Only `passed` records with the exact method and artifact ID,
finite nonnegative physical drop, positive path length, and matching coordinate-path length
contribute. Missing, ambiguous/warning, unproven, negative and malformed records are excluded.
`expected_matching_signature` is required and must be independently selected by the caller from
the current river revision and matching policy, not copied blindly from an arbitrary old bundle.
It identifies a producer bundle hash of artifact ID, policy, sorted source reach IDs/revisions,
node IDs and source WKB hashes. Each row must match it. Each source geometry SHA256 must also
match the current **original, unclipped, unprojected geometry WKB**, with equivalent source CRS.
Re-encoding WKB or changing the source CRS requires regenerating diagnostics; mismatch fails
closed. This prevents stale same-ID geometry or matching-policy results from being reused.
The consumer does not infer topology or repair matcher results. Supply an empty DataFrame to
represent no matches.

Physical flat zeros with `hydraulic_quality_status="warning"` and the exact reason
`flat_or_waterbody` are excluded by default. A consumer may set `allow_flat_gradients=True` to
include those zeros, after all the same identity, path, numeric and basin checks. Their full
accepted path lengths then enter the denominator, while all other warning reasons stay excluded.
The output `stream_gradient_flat_policy` records this choice explicitly; retain it with the
feature/build version.

Both the entire source reach and its entire traced path must be covered by the basin. A reach
crossing the basin boundary is excluded from gradient aggregation even though its clipped length
still contributes to drainage density. There is no reuse of full-reach slope or path length for
a clipped subsection and no assumption that a clipping endpoint is a globally snapped node.
Supporting partial paths later requires clipped physical profiles and endpoint provenance.

The routed mean is `sum(physical_drop_m) / sum(accepted_dem_path_length_m)`; rejected lengths
never enter its denominator. No accepted reach yields a null/NaN gradient. Existing output
columns remain, with `stream_gradient_method`, `stream_gradient_matching_signature`,
`stream_gradient_flat_policy`, `stream_gradient_hydrology_artifact_id`,
`stream_gradient_abs_applied_reach_count`, `stream_gradient_rejected_reach_count` and
`stream_gradient_boundary_rejected_reach_count` added for audit. Boundary exclusions are warning
counts; they do not remove river length from the drainage-density calculation. In routed mode,
`reversed` counts finite negative physical drops, `flat` counts finite zero physical drops,
and `nodata` counts missing or malformed numeric/path diagnostics; these QA counts overlap the
rejected set and do not replace the authoritative valid/rejected totals. `abs_applied` is zero.
Publish the pilot with a separate feature/build version and compare these counters before
promoting it; retaining the default does not approve legacy physics.
