# Silver Population

`silver_population` registers cell level WorldPop counts for the configured exposure AOI.
The manual DAG pins `bronze.raster_coverage`, `meta.source_objects` and `silver.dim_basin` snapshots,
streams intersecting native raster windows to Parquet staging, then submits the staged
cells to Spark for DQ and Iceberg publication.

The provider global grid in `config/pipelines/silver/population.yaml` anchors IDs at the
WorldPop 3 arc-second grid (`432000 × 216000`, EPSG:4326). The downloaded raster affine is
checked against this parent grid and translated to global row/column offsets. If alignment
cannot be proven, staging fails. AOI intersection determines scope membership; each stored
population value remains the count for its whole source cell. Nodata remains null.

Spark commits `silver.source_grid` before `silver.population_grid`, merges existing scope
membership without changing cell geometry, writes rejected rows to quarantine, and writes
the publish manifest only after the business outputs commit. The population Spark task and
weather grid registration task share Airflow's `source_grid_writer` pool so both writers cannot
race on `silver.source_grid`.

The older `silver_static_features.population` module continues to aggregate population by
basin for its existing consumer. It is not used as the cell writer for this pipeline.

## Regional totals

The same DAG materializes `silver.population_by_admin` and `silver.population_by_basin`.
Install or ingest the two harmonized Sơn La commune files under `dataset/harmonized/admin/`
and publish the basin topology before running `silver_population`.
For count rasters, the DAG can reuse pixel staging from a successful run when the source
revision, grid, exposure AOI and source availability still match. Boundary versions
are part of the build signature.

- `sonla_2025` has commune and province rows. `gadm_4_1` has historical commune, district
  and province rows with separate identifiers. `parent_admin_id` links units within a
  boundary set. District and province geometries are dissolved from their communes.
- The basin table contains versioned L12 basin totals for basins intersecting the AOI.
- A cell contributes its original count times the fraction of its area in the region
  and inside the exposure AOI. Intersection areas use the configured metric CRS.
  `coverage_fraction` is valid population pixel area divided by the full region area.
  Each regional total is rounded once after summing all the cell contributions and
  stored as a `BIGINT`. An area with no valid population pixels retains a null total.
- The tables retain build versions. Select a successful build and one boundary set and
  level for dashboard totals.

Example in Trino for the latest successful run that published the regional tables:

```sql
WITH latest AS (
    SELECT json_extract_scalar(metrics_json, '$.build_signature') AS build_signature
    FROM lakehouse.meta.pipeline_runs
    WHERE job_name = 'silver_population'
      AND status IN ('succeeded', 'succeeded_with_warning')
      AND json_extract_scalar(metrics_json, '$.output_snapshots["silver.population_by_admin"]')
          IS NOT NULL
    ORDER BY finished_at DESC
    LIMIT 1
)
SELECT admin_id, admin_name, population_count AS population,
       coverage_fraction
FROM lakehouse.silver.population_by_admin
JOIN latest USING (build_signature)
WHERE boundary_set = 'sonla_2025' AND admin_level = 'commune';
```
