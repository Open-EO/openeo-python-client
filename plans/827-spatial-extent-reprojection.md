# Plan: approximate spatial extent through reprojection (#827 follow-up)

Branch: `issue827-spatial-extent-reprojection`

## Problem

After e.g.

```python
cube = connection.load_collection(
    "SENTINEL2_L2A",
    spatial_extent={"west": 3, "south": 51, "east": 3.01, "north": 51.01},
    temporal_extent=["2025-01-01", "2026-09-01"],
    bands=["B03"],
)
```

the spatial dimensions show `extent: _NonConcreteExtent(reason='unsupported: reprojection')`,
because the `spatial_extent` CRS (EPSG:4326) differs from the dimension CRS.
On CDSE, that CRS is a PROJJSON for "AUTO 42001 (Universal Transverse Mercator)".
pyproj can't parse it, and its declared extent (`[-180, 180]`, `[-90, 90]`) is in degrees.

## Goal

Show a better approximation of the spatial extent, but only when the optional `pyproj` dependency is available.
Without `pyproj`, keep the current behavior (non-concrete extent).

## Decisions

- Resolve AUTO:42001 to a concrete UTM EPSG code (326zz north / 327zz south),
  mirroring the backend logic (openeo-python-driver `util/utm.py`):
  `zone = floor((lon + 180) / 6) % 60 + 1`.
- Scope: both AUTO:42001 and generic reprojection (dimension CRS differs from bbox CRS).
- The size estimator (`openeo/metadata/_estimates.py`) may use the reprojected extents,
  and should share the pyproj code instead of duplicating it (separation of concerns).

## Implementation

- [x] New module `openeo/metadata/_crs.py` with shared CRS helpers:
  - `Bounds` type alias (moved from `_estimates.py`)
  - `is_auto_utm_crs(crs)`
  - `auto_utm_epsg(*, lon, lat)`
  - `reproject_bounds(bounds, *, source_crs, target_crs) -> Optional[Bounds]`:
    no-op for equal CRS, `None` without pyproj, on `ProjError` or on non-finite results.
- [x] `SpatialDimensionsXY.filter_bbox` (`openeo/metadata/__init__.py`):
  - same CRS: unchanged behavior (incl. antimeridian handling)
  - auto-UTM dimensions: new `_filter_bbox_auto_utm`:
    - reproject the bbox to lon/lat and intersect it with the declared (degree) extent
    - pick the UTM zone from the centre of the intersection
    - reproject to that zone and set a concrete extent and CRS (EPSG code)
    - if the bbox is already in that UTM zone, clip to the original bbox (avoid round-trip inflation)
  - generic CRS mismatch: reproject the bbox to the dimension CRS, then intersect with the dimension extent
  - antimeridian crossing, missing pyproj, or reprojection failure: non-concrete extent (as before)
- [x] Estimator (`_bbox_to_wgs84`, `_spatial_pixel_counts`) refactored to use `reproject_bounds`.
- [x] Tests:
  - `tests/metadata/test_metadata.py`: reprojection, auto-UTM (PROJJSON and "AUTO:42001"),
    empty intersection, and fallback without pyproj
  - `tests/rest/datacube/test_datacube.py`: updated the "source in UTM, extent in 4326" expectations
- [x] CHANGELOG entry (Unreleased > Added).
- [x] Validation: full test suite, pre-commit, live acceptance check (`plans/827-live-acceptance-check.py`);
  estimates unchanged.

## Risks / caveats

- openeo-python-driver and geopyspark-driver also use `CubeMetadata.filter_bbox` (with pyproj installed),
  so their behavior changes as well.
- Reprojected extents are bounding envelopes (`transform_bounds`), so they may somewhat overestimate the area.
- The UTM zone is chosen from the bbox centre; the backend uses a representative point,
  so they can differ near zone boundaries.
- Extents are not rounded (e.g. `500000.0000000006`).

## Possible follow-ups

- Round reprojected extents (e.g. to a pixel grid when the step is known).
- Antimeridian-crossing bboxes in the reprojection paths.
