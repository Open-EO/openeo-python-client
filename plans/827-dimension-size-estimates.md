# Plan: estimate temporal observations and spatial pixels (follow-up of #827)

Goal: improve insights of temporal and spatial dimensions of a `DataCube` after `load_collection`/`load_stac`
by estimating the number of observations and the number of spatial pixels, based on STAC metadata
(collection `item_assets`, or a cheap capped STAC API search probe).
Ad-hoc experimentation: `stac_asset_proj.ipynb` (hybrid strategy: `item_assets` first, fill gaps with a
`fields`-extension search limited to a few items).

## Decisions
- Scope: temporal and spatial estimates in one PR.
- Sources: openEO collection `derived_from` link -> STAC collection (covers `load_collection`), collection-level metadata + automatic STAC API search probe (with item limit).
- Network: implicit by default, with a 2 s timeout and an opt-out (as `Connection` attribute, see "PR review" section); failures degrade to "unknown" and never raise.
- Temporal semantics: number of distinct timestamps (items) in the filtered extent.
- CRS handling: work in the native `proj` CRS of the STAC assets (see "PR review" section); rough degrees -> metres conversion is only a secondary fallback.
- HTTP: plain `requests` (not `pystac_client`), so tests can use `requests-mock`.
- API shape: undecided; leaning to standalone logic (in `_StacMetadataParser` or a separate module)
  exposing the result as `estimated_size` on the dimensions (`None` when unknown).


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



## Steps
1. **Resolution/CRS discovery** (new standalone module, e.g. `openeo/metadata/_stac_probe.py`)
   - Resolution: `proj:transform[0]`, else `gsd`. CRS: `proj:code` or `proj:epsg`. Shape: `proj:shape`.
   - Collection-level sources in order: `cube:dimensions` `step`, `item_assets` (finest resolution over all assets; per-band matching deferred, see "B" below), `summaries`.
   - If the collection links to a STAC API (`search`/`items`): one capped probe using the `fields` extension
     for only the missing properties, with `limit`, `bbox`, `datetime` and a timeout.
   - Cache collection metadata per API URL.
   - **`load_collection` support**: the openEO collection metadata (e.g. `.../collections/SENTINEL2_L2A`) is not
     STAC-API-queryable itself, but major backends add a `derived_from` link whose `href` is the full URL of the
     corresponding STAC collection (e.g. `https://stac.dataspace.copernicus.eu/v1/collections/sentinel-2-l2a`).
     Resolve it as follows:
     1. Find the link with `rel == "derived_from"` in the openEO collection metadata (`CollectionMetadata`);
        absent link means no STAC-based estimates (unknown, silently).
     2. Fetch that STAC collection (with timeout, cached) and feed it into the same pipeline as `load_stac`
        (`item_assets`, `summaries`, then `search` link probe).
     3. Collection-level openEO metadata (`cube:dimensions` `step`) stays the first, free source.
     Caveat: `derived_from` can also point to non-STAC documents (see legacy uses in `openeo/testing/results.py`);
     guard by checking the response is a STAC Collection (`type == "Collection"`), else ignore.
     Caveat: band names in openEO collections can differ from STAC asset keys; mapping bands is deferred (see "B" below).
   - Observation count: never page through the full result set; a single search request is enough.
     Preferred strategy, in order:
     1. `numberMatched` from a single-page search response (fastest; reported by e.g. the OpenSearch-backed STAC API;
        use a small `limit` plus the `fields` extension to keep the payload minimal).
     2. If `numberMatched` is absent (it is optional in STAC API / `context.matched` in older versions):
        a single regular search with the `fields` extension (only `properties.datetime`/`start_datetime`, plus
        the missing `proj:*` properties), capped at `limit`; count distinct datetimes and mark as lower bound
        if more pages exist (`next` link present).
     - Combine with the resolution/CRS probe where possible: one request serves both purposes.
2. **Estimates** (small immutable value object: `value`, `source`, `exact`)
   - Temporal: distinct item datetimes in the filtered extent (`numberMatched` = exact, capped count = lower bound).
     Note: `numberMatched` counts items, which may exceed distinct timestamps (e.g. multiple tiles per date);
     decide whether to report it as an upper bound on observations (open question 4).
   - Spatial: `ceil(width_m / res) * ceil(height_m / res)`; use `proj:shape` directly for single-item extents.
3. **Filter propagation**: `filter_temporal`/`filter_bbox` on `CubeMetadata` update the estimate for the new extent;
   `None` for `_NonConcreteExtent`. Open: re-probe lazily on filter (same timeout).
4. **Rendering**: show estimate in the "Size" column of `openeo/metadata/_jupyter.py`, always labeled as approximate (e.g. "approx"/"~");
   update `__repr__`/`__str__` if they show sizes.
5. **Tests**: resolution/CRS/pixel math (incl. UTM zone border), `requests-mock` probe tests (item_assets only,
   search fallback, timeout, 4xx, no search link, caching), filter propagation, HTML rendering.
6. **Docs/changelog**: entry at the bottom of `### Added` under `[Unreleased]` in `CHANGELOG.md` (ref #827);
   update cube metadata docs; run `pre-commit` and pytest.

## Resolved questions
1. Probe `limit` = 25 items; network timeout = 2 s (defaults, to be tightened/tuned later if needed).
2. Opt-out for (additional) network calls: required; when disabled, only already-available metadata is used and
   no extra HTTP requests are made. (Env var approach was rejected in PR review, see below.)
3. `load_collection` is covered via the `derived_from` link (see step 1).
4. `numberMatched` counts items rather than distinct timestamps: report it as-is, and make clear in the
   visualization that all numbers are estimates (e.g. prefix "approx"/"~"). No exact/lower-bound distinction
   needed in the UI beyond that.

## PR review (#989): insights and revised design

Review notes from @soxofaan, @jdries and the Copilot reviewer, grouped by theme, with the planned change.

### A. CRS and pixel math
- Notes: native CRS lookup of the STAC collection is feasible (jdries; see notebook) and lat/lon should only be a
  secondary fallback. Not-EPSG:4326 does not imply meters. Why convert to meters at all: stay in the native `proj` CRS
  (soxofaan). `east < west` is valid (antimeridian crossing), not "invalid".
- Plan:
  - Discover per asset: resolution (`proj:transform[0]`, else `gsd` in meters) **and CRS** (`proj:code`/`proj:epsg`,
    typically absent from `item_assets` because it depends on the item/UTM zone, so take it from the capped search probe
    with the fields extension, as in the notebook). Keep resolution and CRS together as one "native grid" record.
  - Compute pixel counts in the native CRS: transform the cube's bbox (dimension CRS, usually EPSG:4326) to the
    native CRS (`pyproj`, already an optional dependency) and divide the extent by the resolution in CRS units.
    `gsd`-only resolutions are meters and are only used in a projected (meter based) native CRS, or via the rough
    degrees<->meters approximation as secondary fallback when the CRS is unknown. No silent "not 4326 means meters".
  - Without `pyproj`: fall back to the rough approximation only when the dimension CRS is EPSG:4326, else no estimate.
  - Antimeridian: `west > east` => width = `east - west + 360`; the same convention for the search `bbox`
    (valid in STAC API). Note `SpatialDimensionsXY.filter_bbox` currently yields a non-concrete extent for such
    bboxes, so end-to-end support depends on that (explicitly out of scope; estimator itself must not reject it).
  - Use concrete output grid when known: if the spatial dimensions have a concrete `step` (e.g. after
    `resample_spatial`), count pixels with that step (in the dimension's CRS); when the output grid is unknown/
    parameterized (e.g. resample with a parameter, `resample_cube_spatial`), suppress the source-derived estimate.

### B. Band matching (deferred, out of scope for the first implementation)
- Notes (review): don't split/parse asset keys (SENTINEL2-specific leftover, parsing keys is deprecated practice);
  `eo:bands` is deprecated: also support the common STAC 1.1 `bands` property.
- Decision: band matching is not the most important part of the STAC (API) handling right now, so drop it from the
  first implementation to stay focused. To be investigated whether it is needed at all in this phase.
- First implementation: no band argument; the spatial resolution is the finest one over all assets that declare one
  (`item_assets` and/or the probe items). Consequence to document: for cubes restricted to coarser bands this
  over-estimates the pixel count (it acts as an upper bound), which is acceptable given the estimates are labeled
  approximate (`~`).
- Anticipate later addition: keep resolution/CRS discovery as a single, isolated step that works on a collection of
  asset definitions, so an optional band filter (matching STAC 1.1 `bands` and legacy `eo:bands` by `name`/
  `common_name`, never by parsing asset keys) can be added without reworking callers.
- Consequently, remove the current band matching (`_asset_matches_bands`, `bands` parameters, related tests) in this round.

### C. Search probe: use `/search`, not the `items` link
- Note: the `items` link has no guarantee of supporting query parameters; results could be misleading.
- Plan: use the STAC API **item search** endpoint (root link `rel=search`, `POST` JSON body with `collections`,
  `bbox`, `datetime`, `limit`, `fields`), where the semantics are standardized. Cache root/search link per API.
  Validate the response (`features` is a list; fields present) and treat anything unexpected as "no estimate".
  Check `conformsTo` for item-search when available; skip probing when the API does not advertise it.

### D. API naming and where the estimate lives _(partly superseded by section H)_
- Notes: embed estimate directly in `Dimension` subclasses instead of passing `SizeEstimate` dicts to the renderer;
  don't call it plain "pixels"/"observations" (be explicit about spatial/temporal dimension).
- Plan:
  - `Dimension` objects stay immutable: no setter; the estimate is passed to the constructor as an optional,
    keyword-only argument (`_estimated_size: SizeEstimate | None = None`) of the spatial and temporal subclasses,
    stored read-only (private attribute + read-only property). Private API for now (underscored, not documented).
    `SizeEstimate` stays the value object ("approximate" by definition, rendered with `~`).
  - Existing dimension methods that build new instances (`rename`, `filter_extent`, `filter_temporal`, ...) do not
    forward the estimate, so staleness is solved by construction: any changed dimension starts without estimate.
  - A private `CubeMetadata._with_estimated_sizes()` returns a *new* `CubeMetadata` whose spatial/temporal dimensions
    were rebuilt with fresh estimates (this does the network work; the estimator caches results).
    `_repr_html_` calls this and `_jupyter.repr_html_dimensions(dimensions)` just reads the dimension's estimate.
    `Dimension.__eq__` must ignore the estimate so existing equality-based behavior/tests are unaffected.
  - Rename estimator methods: `estimate_pixels` -> `estimate_spatial_dimension_sizes` (x, y),
    `estimate_observations` -> `estimate_temporal_dimension_size`.

### E. Opt-out
- Note: env vars are not used in this project to toggle features; prefer attributes on the `Connection` object.
- Decision: the opt-out is **out of scope for now**; it will be fitted in (as `Connection`-based setting) once the
  initial implementation has settled. Remove `OPENEO_DISABLE_SIZE_ESTIMATES` (env var, `size_estimates_enabled()`,
  related tests, docstrings, changelog text) in this round, without replacing it yet.

### F. Robustness and correctness of estimates (Copilot review) _(partly superseded by section H)_
- Contain all errors at the estimation boundary: wrap `estimate_*` in a broad `try/except` (log at debug) so malformed
  remote metadata (e.g. lists where dicts are expected) can never break rendering; add tests with malformed docs.
- Only probe the temporal count with a usable concrete bbox (or genuinely unrestricted spatial coverage); empty spatial
  extent => `0`/no estimate, unknown/non-concrete/parameterized extent => no estimate (instead of whole-collection count).
  Consider the collection's own `extent.spatial.bbox` when the cube's spatial extent is unknown.
- Invalidate source-item based temporal estimates after temporal aggregation/resampling (`aggregate_temporal`,
  `aggregate_temporal_period`, `resample_cube_temporal`, ...) and likewise estimator propagation after spatial
  resampling. Prefer allow-listing: estimator propagates through filter_* (temporal, bbox, bands) and similar
  "subset" operations only, and is dropped by default in other transformations (`_clone_and_update` no longer copies it
  blindly). Deriving the size from aggregation intervals is a possible later improvement.

### G. Implementation order for the follow-up changes _(partly superseded by section H)_
1. Rework `_estimates.py` (native grid discovery, CRS-aware pixel math, `/search` probe, renamed methods, error containment; remove band matching, see B).
2. Private constructor argument for estimates on spatial/temporal dimensions + `CubeMetadata._with_estimated_sizes()`; update `_jupyter.py` and its tests.
3. Estimator propagation allow-list + invalidation (temporal aggregation, spatial resampling, unknown extents).
4. Remove the env var opt-out (replacement deferred to a later iteration).
5. Tests (requests-mock; malformed metadata; antimeridian; non-4326 native CRS; `step`-based grid), docs, changelog.

### Decisions on the review open questions
1. `Connection` opt-out attribute: out of scope for now (see E).
2. Immutable dimensions with the estimate passed to the constructor (no setter), private API for now (see D).
3. No `/search` endpoint (e.g. static collection) => no temporal estimate is acceptable.

## Second PR review round (#989): decoupling the estimation aspect

### H. Insights and revised design
Review notes and the resulting decisions:

1. **Don't couple "estimation" into the core metadata objects.**
   - Dimension `__repr__`/`__eq__` stay untouched (no `_state()` helper, no private/auxiliary attribute handling).
   - `SpatialDimension` and `TemporalDimension` get a normal, optional, immutable `size` constructor argument:
     `int` (exact; e.g. from a backend or enforced by the user) or `EstimatedSize` (approximate). `size=None` is unknown.
   - New value class `EstimatedSize` wraps an approximate value. It can wrap a **lazy callable**, evaluated at most once
     (agreed: keeps `load_collection`/`load_stac` free of network calls, only evaluated when e.g. rendered in Jupyter).
     Unknown/failed evaluation renders as `?`, otherwise `~1,234`. The Jupyter table renders `int` as exact and
     `EstimatedSize` as approximate.
2. **No `StacSizeEstimator` in `CubeMetadata`.** STAC based estimation is only an aspect of `load_collection`
   and `load_stac`:
   - `CollectionMetadata.derived_from_stac_url()` provides the STAC collection URL for `load_collection`;
     `load_stac` uses its own URL.
   - At the end of those two loaders, `with_estimated_dimension_sizes(metadata, StacSizeEstimator(url))`
     (module `openeo.metadata._estimates`) returns new metadata with lazy `EstimatedSize`s on the spatial/temporal
     dimensions, based on the *final* (filtered) extents. Nothing is attached to `CubeMetadata` and
     `_clone_and_update` is back to its original form.
   - Staleness: later processes are not re-estimated. Any operation that rebuilds a dimension (`filter_*`,
     `resample_spatial`, ...) naturally loses the size (shown as `?`); `rename*` keeps it.
     Operations that keep the dimension object but change its labels (`aggregate_temporal*`, `resample_cube_temporal`,
     `apply_dimension`, `apply_neighborhood`, `merge_cubes`) explicitly drop sizes through the generic
     `CubeMetadata._without_dimension_sizes()` (no estimator knowledge needed).
   - Consequence of this simplification: the `step` based pixel count (after `resample_spatial`) is dropped for now.
3. **Spatial grid model.** `_Grid` is 2D from the start (`x_resolution`, `y_resolution`, from `proj:transform`
   entries 0 and 4) and has no "unit" flag: the CRS is the identifier (native CRS => resolution in CRS units).
   Only a plain STAC `gsd` (meters) has no CRS; then the native CRS is looked up from the search probe,
   and meters are converted for geographic CRSs.
4. **Helpers/naming.** `_epsg_code` replaced by `_crs_from_proj_properties` (normalized with `normalize_crs`;
   handles `proj:code` and `proj:epsg`); "pixel count" helper renamed to `_spatial_pixel_counts`;
   bounding boxes are `openeo.util.BBoxDict`s (antimeridian splitting via `BBoxDict.as_geometry()`,
   CRS handling via `normalize_crs_or_passthrough`), which replaces the home-grown bbox helpers.
5. **Use `pystac`** (existing dependency) for parsing: `pystac.Collection.from_dict` (validates it is a collection,
   resolves links/`root`), `pystac.Catalog.from_dict` + `get_links("search")` for the API root document, summaries.
   `item_assets` are read from `collection.extra_fields` as plain dicts (no extension needed to be declared).
6. Estimates are plain ints (the `source` annotations of the former `SizeEstimate` are dropped).

Deferred (unchanged): `Connection`-based opt-out, band matching, collection-extent fallback for unknown extents.

## Meeting the acceptance criteria

### I. Findings (CDSE, Terrascope) and resulting design tweaks
All acceptance criteria use cases are matched exactly (live check, December 2026).

Investigation of the CDSE STAC metadata behind the acceptance criteria use cases:

- `sentinel-2-l2a`: `item_assets` only have `gsd` and `proj:shape` (no `proj:transform`/`proj:code`).
  Items have `proj:code` (UTM zone) and per-asset `proj:transform` (e.g. `[10, 0, 499980, 0, -10, 5700000]`).
  Search results have no `numberMatched`. There are 2 tiles per pass and sometimes 2 passes per day.
- `cop-dem-glo-30-dged-cog`: no grid info in `item_assets`; only `summaries` (`gsd: [30]`, `proj:code: ["EPSG:4326"]`).
  Items have `proj:code` EPSG:4326 and `proj:transform` with non-square pixels (1.5" x 1"),
  and the search also returns an item with a datetime outside the requested interval.
- The openEO `SENTINEL2_L2A` collection has non-4326 spatial dimensions, so the client-side `filter_bbox`
  simulation gives non-concrete extents (`unsupported: reprojection`).
- The CDSE STAC API rate-limits bursts of requests (~4 requests per 2s, `429` with `Retry-After: 2`).

Design tweaks (the target actuals are now matched exactly):

1. **Item grid alignment.** The search probe also requests `proj:transform`/`proj:code` of the relevant assets
   (finest `item_assets` entry if known, else the data assets, else all assets) through the `fields` extension.
   The finest asset grid of the first item, *including its origin*, is preferred over collection level info:
   pixels are counted as the grid cells intersecting the bbox (transformed to the native CRS),
   `ceil((high - origin)/res) - floor((low - origin)/res)`.
   Collection level `item_assets`/`summaries` (with `gsd` and the probe CRS) remain the fallback.
2. **Observations are distinct days** of the probed items (`datetime`, else `start_datetime`)
   within the requested interval (end exclusive, like openEO `temporal_extent`).
   Without usable item datetimes: fall back on `numberMatched` or the page size.
   With `numberMatched` larger than the page: extrapolate as
   `(numberMatched - out-of-interval items of the page) / items per day`, with the items per day
   observed in the page, ignoring its last day (possibly cut off by the page boundary),
   e.g. 2 tiles per day for `PROBAV_L3_S1_TOC_1KM`.
   Without `numberMatched` and a full page: the result is a lower bound (acceptable for an approximate `~` value).
3. **Requested spatial extent as fallback.** `with_estimated_dimension_sizes(..., spatial_extent=...)`:
   when the dimension extents are not concrete, the `spatial_extent` bbox (dict) of `load_collection`/`load_stac`
   is used instead (geometries and parameters are not handled).
4. **Item level grid.** Some catalogs (e.g. Terrascope `terrascope-s5p-l3-no2-tm-v2`) only have `proj:transform`
   in the item properties (not per asset): used as fallback when no asset grid is found
   (`properties.proj:transform` is included in the probe `fields`).
5. **openEO `step` as grid fallback.** When the STAC metadata has no grid with a CRS (only `gsd` in meters, or nothing),
   the `step` and CRS of the openEO collection's spatial dimensions (e.g. 1/112° for `PROBAV_L3_S1_TOC_1KM`)
   are used instead (a `proj:transform` from items or `item_assets` still takes precedence).
6. **RFC 3339 search datetimes.** Date-only bounds are sent as full timestamps (e.g. `2025-12-01T00:00:00Z`)
   because some STAC APIs (e.g. Terrascope) reject plain dates.
7. **Rate limiting.** The search endpoint discovery (API root document) is cached process-wide per root URL
   (successful lookups only), and a retryable status (`429`, `502`, `503`, `504`) is retried once,
   using the existing `openeo.utils.http.session_with_retries` (urllib3 `Retry`), with the `Retry-After` wait
   capped at the request timeout (no retries on connection/read errors).

## Third PR review round (#989): simplification

### J. Review notes and resulting decisions
The PR is getting too large and complex: simplify some parts of the implementation (still one PR)
and clean up some API aspects. Supersedes the corresponding parts of sections H and I.

1. **Drop `proj:transform` from collection `item_assets`** (practically non-existent in the wild).
   Resulting spatial grid chain:
   1. the pixel grid (`proj:transform` + CRS, with origin) of the first matching item in the search probe:
      finest asset level grid, else the item level grid (properties);
   2. the openEO collection's dimension `step` and CRS (e.g. `PROBAV_L3_S1_TOC_1KM`);
   3. STAC `gsd` (from `item_assets` or `summaries`), related to the native CRS from the probe,
      or roughly converted from meters for lon/lat bounding boxes.

   Verified live: all acceptance criteria use cases are still matched exactly
   (even without any collection level grid info).
2. **Probe requests all asset `proj` fields.** The search probe `fields` always include `assets`
   (with at most 25 items, the extra payload is limited), so `_probe_asset_keys` and `_MAX_PROBE_ASSET_KEYS`
   are dropped, and `_finest_grid` no longer has to track the asset key.
3. **Simpler temporal extrapolation.** Distinct days in the requested interval of the probed items;
   when `numberMatched` exceeds the page size: `round(distinct days * numberMatched / page size)`.
   The "items per day, ignoring the last page day" heuristic is dropped
   (e.g. `PROBAV_L3_S1_TOC_1KM` gives ~78 instead of 80: acceptable for an approximate `~` value).
   No `numberMatched` (e.g. CDSE) still gives a lower bound.
4. **Kept as is:** the process-wide search URL cache, and the antimeridian handling
   (`west > east` lon/lat bbox: both parts are counted, e.g. 170..-170 at 1° gives 20 pixels along x;
   the WGS84 search bbox keeps `west > east`, as allowed by the STAC API spec).
5. **No dedicated `_with_size` helpers.** Dimension classes get a generic
   `_clone_and_update(**kwargs)` (mirroring `CubeMetadata._clone_and_update`, a small step towards the
   "immutable data classes" TODO), e.g. `dim._clone_and_update(size=EstimatedSize(...))`.
   `rename` and friends can reuse it where it simplifies things.
6. **Targeted size invalidation** instead of the crude `CubeMetadata._without_dimension_sizes()`
   (and `DataCube._metadata_without_dimension_sizes()`), which are dropped:
   - `aggregate_temporal`, `aggregate_temporal_period`, `resample_cube_temporal`: only the temporal size is dropped;
   - `apply_dimension`: only the size of the processed `dimension` is dropped
     (the callback can change the number of labels), other sizes are kept;
   - `apply_neighborhood`: sizes are kept (the process preserves the dimension labels);
   - `merge_cubes`: the spatial/temporal sizes are dropped (the cubes may differ in extent).

   Implemented with a small `CubeMetadata` helper that clears the size of a dimension by name
   (through the dimension's `_clone_and_update(size=None)`).
7. **Generic links lookup.** `CollectionMetadata.derived_from_stac_url()` is replaced by
   `CollectionMetadata.get_links(rel: Optional[str] = None) -> List[Link]`, reusing the existing
   `openeo.rest.models.general.Link` (whose TODO asks for lookup by `rel`). The "derived_from" handling
   (non-standard link, http(s) `href` check) moves to the `load_collection` call site.
8. **Naming.** `_Grid` is renamed to `_SpatialGrid` (it has resolution, CRS and origin: more than a resolution).
