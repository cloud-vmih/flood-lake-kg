# River DEM endpoint sampling — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans. User approved adding existing DEM to River metrics. Work in current branch, preserve unrelated edits, no commits/merges/restarts/production trigger.

**Goal:** Fill elevation_drop_m and channel_slope_m_m for full reaches whose two provider-directed endpoints have valid Copernicus DEM samples, while keeping null/warning outside coverage or invalid samples.

**Architecture:** Pin bronze.raster_coverage in addition to the original three River inputs. Choose latest available parsed DEM tile revisions per asset identity using retrieved_at/first_seen_at; bind chosen object IDs to plan/signature and Raw lineage. Spark/Sedona extracts endpoint coordinates from accepted full reach geometry. A specialized bounded Rasterio kernel runs per Spark partition with GDAL window/range reads for direct TIFF; Raw ZIP archives are streamed to bounded executor scratch, checksum-verified and one DEM TIFF extracted; no full DEM collect/mosaic or Python geometry ETL. Join samples back to edges; all business publication still waits for DQ. Physical output schema remains unchanged; endpoint/DEM reason summaries are retained in manifest + Meta DQ, and selected tile identities in input lineage. Negative drop/nodata/outside coverage produces null metrics and warning, never abs/clamp/reverse flow direction. Sampling is an estimate from surface DEM, not a surveyed channel profile.

## 1. Sampling kernel
- [x] New `pipelines/silver_river/dem.py`: immutable tile descriptor, deterministic revision selection from pinned coverage/Meta, bounded partition sampler, Spark endpoint extraction/join adapter. Missing/torn URI/checksum/band identity blocks selection, raster I/O errors fail job; nodata/outside scope are row warnings.
- [x] TDD synthetic GeoTIFF tests: positive/flat drop, negative drop, nodata including zero, outside coverage, tile seams, conflicting overlaps, projected CRS; malformed/I/O error is surfaced. No ambiguity on boundary: use half-open raster bounds or actual pixel index.
- [x] Rasterio/numpy pinned in Spark image after existing jar layers to retain build cache. Driver/worker same image, no active-container restart.

## 2. Planning and job wiring
- [x] `config.py`/YAML: DEM source/table/band and version; `pipeline.py`/runtime pin four snapshots and selected DEM IDs, include selection in signature and XCom/request; validate request exact identity.
- [x] `spark_job.py`: read pinned coverage+Meta, revalidate exact selected tiles, call kernel after topology; add named fatal metrics consistency and warning unavailable samples rules; include DEM summary in result manifest. Raw DEM input object IDs + raster snapshot recorded in Meta audit.
- [x] Update discovery/runtime/application tests and real local Meta integration fixtures. Existing signatures invalidated by algorithm/config/snapshot change; old production data remains versioned.

## 3. Validation and docs
- [x] Unit/integration/regression suite, real Spark temporary Iceberg smoke including sampled/negative/outside rows and immutable replay.
- [x] Build new Spark image, run local smoke and read-only actual DEM/river preview if environment permits, no production publish.
- [x] Update package README, data.md semantics and parent River plan; record coverage limitations and commands to activate image after current jobs finish.

## Kết quả kiểm chứng

Full suite: **973 passed, 2 skipped** (một NumPy warning đã tồn tại ở test Weather).
Spark smoke trên image Python3.10 đi qua metadata TimestampType → epoch UTC → chọn tile →
lấy mẫu → DQ → publish/replay Iceberg local thành công. Airflow image mới import/serialize DAG
và lập plan 4 snapshot,10DEMobject thành công. Container worker tạm import Rasterio1.4.3 và
kernel từ mount source thành công. Review đã đóng, không còn finding cần xử lý.

Preview chỉ đọc MinIO:43.512reach,7.460sampled,1.215negative_drop,34.837outside_coverage;
không fatal. Artifact:`dataset/qa/silver_river_dem_readonly_preview_20261115.json`.
Hai image Airflow/Spark đã build; chưa recreate các dịch vụ đang chạy và chưa publish River
production. Áp dụng container mới rồi trigger run mới theo README sau khi các task/application
đang chạy kết thúc; không clear/retry plan cũ chứa3snapshot.
