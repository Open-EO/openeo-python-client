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

-   `SENTINEL2_L2A` with large time window on CDSE
    ```
    connection = openeo.connect(url="https://openeo.dataspace.copernicus.eu/")
    cube = connection.load_collection(
        "SENTINEL2_L2A",
        spatial_extent={"west": 3, "south": 51, "east": 3.01, "north": 51.01},
        temporal_extent=["2025-01-01", "2026-09-01"],
        bands=["B03"],
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 1 band
    - 288 distinct timestamps
    - 71 pixels along x-dimension
    - 112 pixels along y-dimension

-   `_OS_SENTINEL2_L2A` basic use case on CDSE: same use case as `SENTINEL2_L2A`, but with another underlying STAC API

-   `_OS_SENTINEL2_L2A` on CDSE (large time window)
    ```
    cube = connection.load_collection(
        "_OS_SENTINEL2_L2A",
        spatial_extent={"west": 3, "south": 51, "east": 3.01, "north": 51.01},
        temporal_extent=["2025-01-01", "2026-09-01"],
        bands=["B03"],
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 1 band
    - 283 distinct timestamps
    - 71 pixels along x-dimension
    - 112 pixels along y-dimension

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

-   `CLMS_ETA_GLOBAL_300M_10DAILY_V1` on CDSE (no temporal filter)
    ```
    connection = openeo.connect(url="https://openeo.dataspace.copernicus.eu/")
    cube = connection.load_collection(
        "CLMS_ETA_GLOBAL_300M_10DAILY_V1",
        spatial_extent={"west": 3.1, "south": 50.8, "east": 4.7, "north": 51.6},
        bands=["e_ensemble", "et_ensemble"]
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 2 bands
    - 31 distinct timestamps
    - 538 pixels along x-dimension
    - 270 pixels along y-dimension

-  `ESA_WORLDCOVER_10M_2021_V2` on CDSE (only spatial filter)
    ```
    connection = openeo.connect(url="https://openeo.dataspace.copernicus.eu/")
    cube = connection.load_collection(
        "ESA_WORLDCOVER_10M_2021_V2",
        spatial_extent={"west": 4.44, "south": 50.22, "east": 4.66, "north": 50.33},
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 1 band
    - 1 distinct timestamp
    - 2640 pixels along x-dimension
    - 1320 pixels along y-dimension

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

-   `TERRASCOPE_SIS_AGROMETEOROLOGICAL_INDICATORS` with larger time window on Terrascope
    ```
    connection = openeo.connect(url="https://openeo.terrascope.be/")
    cube = connection.load_collection(
        "TERRASCOPE_SIS_AGROMETEOROLOGICAL_INDICATORS",
        spatial_extent={"west": 3, "south": 50, "east": 4, "north": 51},
        temporal_extent=["2022-08-15", "2025-09-03"],
        bands=['dewpoint-temperature', 'precipitation-flux', 'solar-radiation-flux'],
    )
    ```
    estimated sizes should be reasonably close to shape of actual download:
    - 3 bands
    - 1115 distinct timestamps
    - 11 pixels along x-dimension
    - 11 pixels along y-dimension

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

Status (live check): all within 10% (deemed acceptable). Spatial sizes exact, except
`ESA_WORLDCOVER_10M_2021_V2` ~2642x1321 (vs 2640x1320). Temporal sizes exact, except
`SENTINEL2_L2A` long window ~304 (vs 288), `_OS_SENTINEL2_L2A` long window ~290 (vs 283)
and `CLMS_ETA_GLOBAL_300M_10DAILY_V1` without temporal filter ~30 (vs 31).

## Design

### Metadata model (`openeo/metadata/__init__.py`)
- `SpatialDimension` and `TemporalDimension` get an optional, immutable `size` constructor argument:
  `int` (exact) or `_EstimatedSize` (approximate); `None` is unknown.
  Dimension `__repr__`/`__eq__` are not affected.
- `_EstimatedSize` wraps an approximate value or a lazy callable, evaluated at most once
  (no network calls in `load_collection`/`load_stac` itself, only when e.g. rendered in Jupyter).
  Failure or `None` renders as `?`, otherwise `≈1,234` (originally `~`, but that was misread as a minus sign).
  The Jupyter "Size" column renders `int` as exact; approximate and unknown sizes get an explanatory
  tooltip (`<abbr title=...>`, dotted underline as hover hint).
  It deliberately combines two aspects: laziness (how/when the value is obtained) and being approximate
  (how it is presented). No use cases yet for lazy exact or eager approximate sizes, so not decoupled (YAGNI);
  documented in the class docstring.
  Not public API (underscore prefix, in `openeo.metadata`).
- Dimensions get a generic `_clone_and_update(**kwargs)` (mirroring `CubeMetadata._clone_and_update`,
  a step towards the "immutable data classes" TODO) instead of dedicated `_with_size` helpers.
- `CollectionMetadata.get_links(rel: Optional[str] = None) -> List[Link]`, reusing
  `openeo.rest.models.general.Link`.

### Wiring (`openeo/rest/datacube.py`)
- At the end of `load_collection`/`load_stac`: `with_estimated_dimension_sizes(metadata, StacSizeEstimator(url),
  spatial_extent=...)` (module `openeo.metadata._estimates`) adds lazy `_EstimatedSize`s to the spatial/temporal
  dimensions, based on their final (filtered) extents, falling back on the `spatial_extent` bbox argument
  when the dimension extents are not concrete (e.g. non-4326 dimensions).
  Nothing estimator related is attached to `CubeMetadata`.
  Setting up the estimates is guarded: a failure leaves the metadata unchanged (never breaks the load itself).
- STAC URL: `load_stac` uses its own URL; `load_collection` uses the (non-standard, but commonly provided)
  `derived_from` link of the openEO collection (http(s) `href` only). No link: no estimates.
  Standardization of this link relation is proposed in [Open-EO/openeo-api#604](https://github.com/Open-EO/openeo-api/issues/604).
- Staleness: no re-estimation. Operations that rebuild a dimension (`filter_*`, `resample_spatial`, ...)
  naturally lose the size; `rename*` keeps it. Operations that change labels but keep the dimension object
  override (or drop) the affected size explicitly, one dimension at a time
  (`CubeMetadata._with_dimension_size(name=..., size=...)`):
  - `aggregate_temporal`: temporal size set to the number of intervals (exact);
  - `aggregate_temporal_period`: temporal size dropped;
  - `resample_cube_temporal`: temporal size taken from the target cube;
  - `apply_dimension`: size of the processed dimension dropped;
  - `merge_cubes`: all sizes dropped (cubes may differ in extent);
  - `apply_neighborhood`: keeps the metadata (including sizes) as is (unchanged behavior).

  Known gaps (stale sizes): `filter_labels` (temporal/spatial), `aggregate_spatial_window` (spatial),
  `filter_spatial` (spatial, over-estimate), `apply_dimension` with an existing `target_dimension`
  (pre-existing metadata handling issue), and a `filter_bbox` after loading keeps the temporal estimate
  of the original (load) bbox.

### Estimator (`openeo/metadata/_estimates.py`, `StacSizeEstimator`)
- Parsing with `pystac` (collection, API root `search` link, summaries); `item_assets` as plain dicts.
- HTTP: `requests` with a 2 s timeout, no retries (a `Retry-After` wait does not fit in the time budget,
  and retrying faster than instructed would likely fail again). All errors are contained (debug log, no estimate).
- Overall time budget of 5 s for all requests of an estimator (starting at its first request,
  each request timeout is capped at the remaining budget): no further requests (so no estimate) after that.
- Process-wide cache (class attribute of `StacSizeEstimator`, in `_request_json`) of GET requests
  (collection and API root documents), including failures (as `None`, to avoid losing time on a STAC API
  that is down or degraded). Search probes are only cached per estimator.
- Search endpoint discovery: API root, `rel=search` link with `"method": "POST"` only
  (per STAC API spec, a link without `method` is GET; GET-only APIs get no probe).
- **Search probe**: a single `POST /search` with `collections`, `bbox` (WGS84, `west > east` allowed),
  RFC 3339 `datetime` (some APIs reject plain dates), `limit=25` and the `fields` extension
  (item `datetime`, `start_datetime`, `proj:code`/`proj:epsg`/`proj:transform`, and all `assets`).
  One probe serves the spatial and the temporal estimate.
- **Spatial**: pixel grid chain, first match wins:
  1. `proj:transform` + CRS (with origin) of the first matching item: finest asset grid, else item level grid;
  2. openEO collection dimension `step` + CRS (e.g. `PROBAV_L3_S1_TOC_1KM`);
  3. STAC `gsd` (`item_assets` or `summaries`), only with a known native CRS (from the probe), see "GSD" below.

  The bbox is transformed to the grid CRS and pixels are counted as intersecting grid cells:
  `ceil((high - origin) / res) - floor((low - origin) / res)` (or `ceil(width / res)` without origin).
  Antimeridian crossing bboxes are split in two parts, which are both counted.
- **Temporal**: number of distinct days (item `datetime`, else `start_datetime`) in the requested interval
  (end exclusive). With a full page (more items to be expected) and at least 2 distinct days:
  extrapolate the average gap between observation days within the page to the full interval:
  `max(D, round((D - 1) / span * interval days))`, with `D` the distinct days in the page
  and `span` the number of days between its first and last day
  (a possibly truncated last day of the page is still a distinct day).
  If the page is sorted by descending datetime (default of all catalogs seen so far), its first item is the latest
  overall, so the interval end is capped at that day. This also enables extrapolation for an open ended interval
  (e.g. `CLMS_ETA_GLOBAL_300M_10DAILY_V1` without temporal filter: open ended collection extent, data up to 2026-09-01).
  Otherwise (partial page): the distinct days.
  `numberMatched` is not used for extrapolation: it counts items (tiles, reprocessed duplicates, ...),
  and the items per day in a single page are not representative
  (e.g. `_OS_SENTINEL2_L2A` long window: 2.0 per day in the page vs 2.37 overall, giving +14%),
  and it can include items outside the (end exclusive) interval (e.g. SIS: -4%).
  Without usable item datetimes: `numberMatched` or the page size.
- **GSD**: STAC `gsd` is the nominal *ground* sample distance (meters) of the sensor, not the product grid.
  Live comparison with the actual item grids: exact for Sentinel-2 (UTM 10 m), SIS (`gsd` 11132 = 0.1°),
  ~1% off for S5P (2200 vs 0.02°) and PROBAV (1000 vs 1/112°), but x 1.55x over-estimated for the
  Copernicus DEM (30 vs 1.5" longitude spacing above 50°N). Policy:
  - projected native CRS in meters with low scale distortion (e.g. UTM, LAEA): `gsd` is the resolution;
  - not for e.g. Web Mercator (scale factor 1/cos(lat), ~1.6 at 51°N) or non-meter units: no `gsd` based grid;
  - lon/lat native CRS: equal-angle grid, `gsd / 111320` degrees along both axes
    (matches the provider convention seen in S5P, SIS, PROBAV);
  - unknown native CRS: no `gsd` based estimate (drops the inconsistent cos(lat) conversion).
- Grid info is the finest over all assets, not per band (over-estimates for cubes with only coarser bands;
  acceptable for `≈` values).

## Third review round (#989): done
- Dropped `proj:transform` from collection `item_assets` (practically non-existent in the wild),
  always request all `assets` in the probe `fields` (no more probe asset key selection).
- Simpler temporal extrapolation: average gap between observation days in a full page
  (instead of item count based extrapolation with `numberMatched`), also covering long time windows.
- `Dimension._clone_and_update` instead of `_with_size`; targeted, single dimension `CubeMetadata._with_dimension_size(name=..., size=...)` (override or drop).
- `CollectionMetadata.get_links(rel=...)` instead of `derived_from_stac_url()`.
- Renames: `_Grid` to `_SpatialGrid`, `EstimatedSize` to `_EstimatedSize`.
- Restricted `gsd` policy (see "GSD" above).

## Catalog findings
- CDSE `sentinel-2-l2a`: `item_assets` only have `gsd`/`proj:shape`; items have `proj:code` (UTM zone)
  and per asset `proj:transform`. No `numberMatched`. 2 tiles per pass, sometimes 2 passes per day.
- CDSE `cop-dem-glo-30-dged-cog`: only `summaries` (`gsd`, `proj:code`); items have non-square EPSG:4326 pixels,
  and the search returns an item outside the requested interval.
- CDSE OpenSearch based STAC API (`_OS_SENTINEL2_L2A`): has `numberMatched`, but more items per day
  (e.g. duplicates) than the regular CDSE STAC API (670 items for 283 days).
- Terrascope `numberMatched` includes items at the (exclusive) end of the interval.
- CDSE STAC API rate-limits bursts (~4 requests per 2 s, `429` with `Retry-After: 2`).
- Terrascope: rejects date-only search datetimes; S5P/SIS only have item level `proj:transform`;
  PROBAV only has `gsd` (1000), its openEO `step` is 1/112°.
- openEO `SENTINEL2_L2A` (CDSE) has non-4326 spatial dimensions: client-side `filter_bbox` gives non-concrete extents.

## Next steps
- Important: maintain (or re-estimate) sizes through `filter_bbox`/`filter_temporal` on a loaded cube
  (currently the sizes are dropped, or stale, see "Known gaps" above).
- TODO: `Connection`-based opt-out for the extra network calls.
- TODO: user documentation of the approximate dimension sizes (`≈`, tooltip) in the metadata rendering.
- Lower priority: the other "Known gaps"; `load_stac` dimension `step` (ignored by `metadata_from_stac`);
  collection level CRS (`summaries`/`cube:dimensions`) as `gsd` fallback without probe;
  more informative feedback on failed estimates than debug logging.

## Decided against / deferred
- Rejected: an env var opt-out (no env var feature toggles in this project); the STAC `items` link as probe
  (no guaranteed query parameter support); parsing asset keys for band matching; `pystac_client`;
  a setter or estimator object on dimensions/`CubeMetadata`; `source`/exact/lower-bound annotations.
- Follow-up: standardization of the `derived_from` link relation
  ([Open-EO/openeo-api#604](https://github.com/Open-EO/openeo-api/issues/604)): adapt the link lookup if the outcome differs.
- Out of scope: load property filters (`properties`, `max_cloud_cover`) in the search probe
  (too many details to get right, the resulting over-estimate of the temporal size is acceptable).
- Deferred: `Connection`-based opt-out for the extra network calls; per band grid matching
  (STAC 1.1 `bands`/legacy `eo:bands` by name, never by asset key); collection extent fallback for unknown extents;
  `step`-based pixel count after `resample_spatial`; re-estimation after other processes.
- Accepted limitations: no `/search` endpoint means no temporal estimate (and only `gsd`/`step` based spatial
  estimates); `numberMatched` (counts items, not distinct timestamps) is only used without usable item datetimes.
