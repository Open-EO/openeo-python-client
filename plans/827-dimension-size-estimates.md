# Plan: estimate temporal observations and spatial pixels (follow-up of #827)

Goal: after `load_collection`/`load_stac`, show estimated sizes of the spatial dimensions (number of pixels)
and the temporal dimension (number of observations) of a `DataCube`, based on STAC metadata
and a single cheap STAC API search request (no paging through the full result set).
Ad-hoc experimentation: `stac_asset_proj.ipynb`.

## Acceptance criteria


Some target use cases that should be supported by the implementation:

-   `SENTINEL2_L2A` on CDSE
    ```
    connection = openeo.connect(url="https://openeo.dataspace.copernicus.eu/")
    cube = connection.load_collection(
        "SENTINEL2_L2A",
        spatial_extent={"west": 3, "south": 51, "east": 3.1, "north": 51.1},
        temporal_extent=["2026-09-03", "2026-09-25"],
        bands=["B03", "B04"]
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 2 bands
    - 11 distinct timestamps
    - 702 pixels along x-dimension
    - 1114 pixels along y-dimension

-   `_OS_SENTINEL2_L2A` on CDSE: same use case as `SENTINEL2_L2A`, but with another underlying STAC API

-   `COPERNICUS_30` on CDSE
    ```
    connection = openeo.connect(url="https://openeo.dataspace.copernicus.eu/")
    cube = connection.load_collection(
        "COPERNICUS_30",
        spatial_extent={"west": 3, "south": 51, "east": 3.1, "north": 51.1},
        temporal_extent=["2011-03-20", "2011-03-29"],
        bands=["DEM"]
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 1 band
    - 1 distinct timestamp
    - 241 pixels along x-dimension
    - 361 pixels along y-dimension

-   `CLMS_ETA_GLOBAL_300M_10DAILY_V1` on CDSE
    ```
    connection = openeo.connect(url="https://openeo.dataspace.copernicus.eu/")
    cube = connection.load_collection(
        "CLMS_ETA_GLOBAL_300M_10DAILY_V1",
        spatial_extent={"west": 3.1, "south": 50.8, "east": 4.7, "north": 51.6},
        temporal_extent=["2025-12-01", "2026-03-29"],
        bands=["e_ensemble", "et_ensemble"]
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 2 bands
    - 12 distinct timestamps
    - 538 pixels along x-dimension
    - 270 pixels along y-dimension

-   `TERRASCOPE_S5P_L3_NO2_TM` on Terrascope
    ```
    connection = openeo.connect(url="https://openeo.terrascope.be/")
    cube = connection.load_collection(
        "TERRASCOPE_S5P_L3_NO2_TM",
        spatial_extent={"west": 2.1, "south": 50.3, "east": 5.7, "north": 51.6},
        temporal_extent=["2025-12-01", "2026-03-29"],
        bands=["NO2", "NO2_WEIGHT"]
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 2 bands
    - 4 distinct timestamps
    - 180 pixels along x-dimension
    - 65 pixels along y-dimension

-   `TERRASCOPE_SIS_AGROMETEOROLOGICAL_INDICATORS` on Terrascope
    ```
    connection = openeo.connect(url="https://openeo.terrascope.be/")
    cube = connection.load_collection(
        "TERRASCOPE_SIS_AGROMETEOROLOGICAL_INDICATORS",
        spatial_extent={"west": -8.1, "south": 49.3, "east": 7.6, "north": 53.6},
        temporal_extent=["2025-08-15", "2025-09-03"],
        bands=['dewpoint-temperature', 'precipitation-flux', 'solar-radiation-flux'],
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 3 bands
    - 19 distinct timestamps
    - 158 pixels along x-dimension
    - 44 pixels along y-dimension

-   `PROBAV_L3_S1_TOC_1KM` on Terrascope
    ```
    connection = openeo.connect(url="https://openeo.terrascope.be/")
    cube = connection.load_collection(
        "PROBAV_L3_S1_TOC_1KM",
        spatial_extent={"west": -8.1, "south": 49.3, "east": 7.6, "north": 52.6},
        temporal_extent=["2015-06-15", "2015-09-03"],
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 12 bands
    - 80 distinct timestamps
    - 1759 pixels along x-dimension
    - 370 pixels along y-dimension

Status: all matched exactly (live check, December 2026).

## Design

### Metadata model (`openeo/metadata/__init__.py`)
- `SpatialDimension` and `TemporalDimension` get an optional, immutable `size` constructor argument:
  `int` (exact) or `EstimatedSize` (approximate); `None` is unknown.
  Dimension `__repr__`/`__eq__` are not affected.
- `EstimatedSize` wraps an approximate value or a lazy callable, evaluated at most once
  (no network calls in `load_collection`/`load_stac` itself, only when e.g. rendered in Jupyter).
  Failure or `None` renders as `?`, otherwise `~1,234`. The Jupyter "Size" column renders `int` as exact.
- Dimensions get a generic `_clone_and_update(**kwargs)` (mirroring `CubeMetadata._clone_and_update`,
  a step towards the "immutable data classes" TODO) instead of dedicated `_with_size` helpers.
- `CollectionMetadata.get_links(rel: Optional[str] = None) -> List[Link]`, reusing
  `openeo.rest.models.general.Link`.

### Wiring (`openeo/rest/datacube.py`)
- At the end of `load_collection`/`load_stac`: `with_estimated_dimension_sizes(metadata, StacSizeEstimator(url),
  spatial_extent=...)` (module `openeo.metadata._estimates`) adds lazy `EstimatedSize`s to the spatial/temporal
  dimensions, based on their final (filtered) extents, falling back on the `spatial_extent` bbox argument
  when the dimension extents are not concrete (e.g. non-4326 dimensions).
  Nothing estimator related is attached to `CubeMetadata`.
- STAC URL: `load_stac` uses its own URL; `load_collection` uses the (non-standard, but commonly provided)
  `derived_from` link of the openEO collection (http(s) `href` only). No link: no estimates.
- Staleness: no re-estimation. Operations that rebuild a dimension (`filter_*`, `resample_spatial`, ...)
  naturally lose the size; `rename*` keeps it. Operations that change labels but keep the dimension object
  drop the affected size explicitly (small `CubeMetadata` helper, clearing the size of a dimension by name):
  - `aggregate_temporal`, `aggregate_temporal_period`, `resample_cube_temporal`: temporal size;
  - `apply_dimension`: size of the processed dimension;
  - `merge_cubes`: spatial and temporal sizes;
  - `apply_neighborhood`: sizes are kept (labels are preserved).

### Estimator (`openeo/metadata/_estimates.py`, `StacSizeEstimator`)
- Parsing with `pystac` (collection, API root `search` link, summaries); `item_assets` as plain dicts.
- HTTP: `requests` with a 2 s timeout, through `openeo.utils.http.session_with_retries`:
  one retry on `429`/`502`/`503`/`504` (incl. `POST`), `Retry-After` capped at the timeout,
  no connection/read retries. All errors are contained (debug log, no estimate).
- Search endpoint discovery (API root, `rel=search`, prefer `POST`) is cached process-wide per root URL.
- **Search probe**: a single `POST /search` with `collections`, `bbox` (WGS84, `west > east` allowed),
  RFC 3339 `datetime` (some APIs reject plain dates), `limit=25` and the `fields` extension
  (item `datetime`, `start_datetime`, `proj:code`/`proj:epsg`/`proj:transform`, and all `assets`).
  One probe serves the spatial and the temporal estimate.
- **Spatial**: pixel grid chain, first match wins:
  1. `proj:transform` + CRS (with origin) of the first matching item: finest asset grid, else item level grid;
  2. openEO collection dimension `step` + CRS (e.g. `PROBAV_L3_S1_TOC_1KM`);
  3. STAC `gsd` (`item_assets` or `summaries`), with the native CRS from the probe,
     or a rough meters to degrees conversion for lon/lat bounding boxes.

  The bbox is transformed to the grid CRS and pixels are counted as intersecting grid cells:
  `ceil((high - origin) / res) - floor((low - origin) / res)` (or `ceil(width / res)` without origin).
  Antimeridian crossing bboxes are split in two parts, which are both counted.
- **Temporal**: number of distinct days (item `datetime`, else `start_datetime`) in the requested interval
  (end exclusive). With `numberMatched` (or `context.matched`) larger than the page:
  `round(distinct days * numberMatched / page size)`. Without it and a full page: lower bound.
  Without usable item datetimes: `numberMatched` or the page size.
- Grid info is the finest over all assets, not per band (over-estimates for cubes with only coarser bands;
  acceptable for `~` values).

## Pending changes (third review round, #989)
1. Drop `proj:transform` from collection `item_assets` (practically non-existent in the wild).
   Verified live: the acceptance cases still match without any collection level grid info.
2. Always request all `assets` in the probe `fields`; drop `_probe_asset_keys` and `_MAX_PROBE_ASSET_KEYS`.
3. Simpler temporal extrapolation (see "Temporal" above), dropping the "items per day, ignoring the last page day"
   heuristic (e.g. `PROBAV_L3_S1_TOC_1KM`: ~78 instead of 80).
4. `Dimension._clone_and_update` instead of `_with_size`.
5. Targeted size invalidation instead of `CubeMetadata._without_dimension_sizes()`
   and `DataCube._metadata_without_dimension_sizes()`.
6. `CollectionMetadata.get_links(rel=...)` instead of `derived_from_stac_url()`.
7. Rename `_Grid` to `_SpatialGrid`.

## Catalog findings
- CDSE `sentinel-2-l2a`: `item_assets` only have `gsd`/`proj:shape`; items have `proj:code` (UTM zone)
  and per asset `proj:transform`. No `numberMatched`. 2 tiles per pass, sometimes 2 passes per day.
- CDSE `cop-dem-glo-30-dged-cog`: only `summaries` (`gsd`, `proj:code`); items have non-square EPSG:4326 pixels,
  and the search returns an item outside the requested interval.
- CDSE STAC API rate-limits bursts (~4 requests per 2 s, `429` with `Retry-After: 2`).
- Terrascope: rejects date-only search datetimes; S5P/SIS only have item level `proj:transform`;
  PROBAV only has `gsd` (1000), its openEO `step` is 1/112°.
- openEO `SENTINEL2_L2A` (CDSE) has non-4326 spatial dimensions: client-side `filter_bbox` gives non-concrete extents.

## Decided against / deferred
- Rejected: an env var opt-out (no env var feature toggles in this project); the STAC `items` link as probe
  (no guaranteed query parameter support); parsing asset keys for band matching; `pystac_client`;
  a setter or estimator object on dimensions/`CubeMetadata`; `source`/exact/lower-bound annotations.
- Deferred: `Connection`-based opt-out for the extra network calls; per band grid matching
  (STAC 1.1 `bands`/legacy `eo:bands` by name, never by asset key); collection extent fallback for unknown extents;
  `step`-based pixel count after `resample_spatial`; re-estimation after other processes.
- Accepted limitations: no `/search` endpoint means no temporal estimate (and only `gsd`/`step` based spatial
  estimates); `numberMatched` counts items, not distinct timestamps (all values are labeled approximate anyway).
