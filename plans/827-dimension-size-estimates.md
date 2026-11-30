# Plan: estimate temporal observations and spatial pixels (follow-up of #827)

Goal: improve insights of temporal and spatial dimensions of a `DataCube` after `load_collection`/`load_stac`
by estimating the number of observations and the number of spatial pixels, based on STAC metadata
(collection `item_assets`, or a cheap capped STAC API search probe).
Ad-hoc experimentation: `stac_asset_proj.ipynb` (hybrid strategy: `item_assets` first, fill gaps with a
`fields`-extension search limited to a few items).

## Decisions
- Scope: temporal and spatial estimates in one PR.
- Sources: openEO collection `derived_from` link -> STAC collection (covers `load_collection`), collection-level metadata + automatic STAC API search probe (with item limit).
- Network: implicit by default, with a 2 s timeout and an opt-out; failures degrade to "unknown" and never raise.
- Temporal semantics: number of distinct timestamps (items) in the filtered extent.
- CRS handling: rough degrees -> metres conversion at bbox centre latitude.
- HTTP: plain `requests` (not `pystac_client`), so tests can use `requests-mock`.
- API shape: undecided; leaning to standalone logic (in `_StacMetadataParser` or a separate module)
  exposing the result as `estimated_size` on the dimensions (`None` when unknown).

## Steps
1. **Resolution/CRS discovery** (new standalone module, e.g. `openeo/metadata/_stac_probe.py`)
   - Resolution: `proj:transform[0]`, else `gsd`. CRS: `proj:code` or `proj:epsg`. Shape: `proj:shape`.
   - Collection-level sources in order: `cube:dimensions` `step`, `item_assets` (finest asset per band), `summaries`.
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
     Caveat: band names in openEO collections can differ from STAC asset keys; match via `eo:bands`/common names,
     and when no mapping is found, fall back to the finest resolution over all band-like assets.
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
2. Opt-out for (additional) network calls: required. Exact mechanism to be decided during implementation
   (e.g. `estimate=False`-style kwarg on `load_collection`/`load_stac` and/or env var/config setting); when
   disabled, only already-available metadata is used and no extra HTTP requests are made.
3. `load_collection` is covered via the `derived_from` link (see step 1).
4. `numberMatched` counts items rather than distinct timestamps: report it as-is, and make clear in the
   visualization that all numbers are estimates (e.g. prefix "approx"/"~"). No exact/lower-bound distinction
   needed in the UI beyond that.
