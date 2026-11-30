"""
Best-effort, lazily computed estimates of cube dimension sizes
(number of items in the temporal dimension, number of pixels of the spatial dimensions),
based on (small) requests to the STAC (API) collection a cube was loaded from.

All network access happens lazily (when an estimate is requested, e.g. while rendering metadata in Jupyter),
is time-limited, and failures just result in "no estimate" (never an exception).

.. warning::
    This is an internal, experimental helper, with an API that is subject to change.
"""

from __future__ import annotations

import functools
import logging
import math
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

import requests

try:
    import pyproj
except ImportError:  # pyproj is an optional dependency
    pyproj = None

_log = logging.getLogger(__name__)

DEFAULT_PROBE_LIMIT = 25
DEFAULT_TIMEOUT = 2.0

# Rough approximation of the length of 1 degree (of latitude, and of longitude at the equator).
_METERS_PER_DEGREE = 111_320.0

Bbox = Tuple[float, float, float, float]
Interval = Tuple[Optional[str], Optional[str]]


class SizeEstimate(NamedTuple):
    """Approximate size of a dimension."""

    value: int
    # Where the estimate comes from (e.g. "numberMatched", "search", "item_assets", ...)
    source: str = ""

    def __str__(self) -> str:
        return f"~{self.value:,}"


class _Grid(NamedTuple):
    """Pixel grid of the data of a STAC collection, as far as known."""

    resolution: float
    # Unit of the resolution: "m" (meters, e.g. STAC `gsd`) or "crs" (units of the native CRS, e.g. `proj:transform`)
    unit: str
    # Native CRS (e.g. "EPSG:32631"), if known
    crs: Optional[str]
    source: str


class _ProbeResult(NamedTuple):
    """Outcome of a single (capped) item search request"""

    number_matched: Optional[int]
    # Number of items in the (capped) response page
    page_size: int
    # Native CRS found in the returned items (for the finest asset), if any
    crs: Optional[str]


def _contain_errors(f):
    """Estimation is best-effort: unexpected (remote) metadata must never break callers."""

    @functools.wraps(f)
    def wrapper(*args, **kwargs):
        try:
            return f(*args, **kwargs)
        except Exception as e:
            _log.debug(f"Size estimation: {f.__name__} failed: {e!r}", exc_info=True)
            return None

    return wrapper


def _epsg_code(value: Any) -> Optional[str]:
    """Normalize `proj:code` (e.g. "EPSG:32631") or legacy `proj:epsg` (e.g. 32631) to an "EPSG:xxxx" string."""
    if isinstance(value, int) and not isinstance(value, bool):
        return f"EPSG:{value}"
    if isinstance(value, str) and value:
        return value if ":" in value else f"EPSG:{value}"
    return None


def _positive_number(value: Any) -> Optional[float]:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
        return float(value)
    return None


def _crs_of(props: dict) -> Optional[str]:
    return _epsg_code(props.get("proj:code")) or _epsg_code(props.get("proj:epsg"))


def _resolution_of(props: dict) -> Optional[Tuple[float, str]]:
    """Resolution of an asset (definition) as (value, unit), based on `proj:transform` or else `gsd`."""
    transform = props.get("proj:transform")
    if isinstance(transform, list) and transform and (res := _positive_number(abs(transform[0]) or None)):
        return res, "crs"
    if gsd := _positive_number(props.get("gsd")):
        return gsd, "m"
    return None


def _to_crs(crs: Any):
    if pyproj is None or crs is None:
        return None
    try:
        return pyproj.CRS.from_user_input(crs)
    except Exception:
        return None


def _is_wgs84(crs: Any) -> bool:
    if str(crs).upper().replace("EPSG:", "") == "4326":
        return True
    parsed = _to_crs(crs)
    return parsed is not None and parsed.to_epsg() == 4326


def _bbox_parts(bbox: Bbox, crs: Any) -> List[Bbox]:
    """Split bounding box in parts that do not cross the antimeridian (``west > east`` in lon/lat)."""
    west, south, east, north = bbox
    if west > east and _is_wgs84(crs):
        return [(west, south, 180.0, north), (-180.0, south, east, north)]
    return [bbox]


def _bbox_to_wgs84(bbox: Bbox, crs: Any) -> Optional[Bbox]:
    if _is_wgs84(crs):
        return bbox
    src = _to_crs(crs)
    if src is None:
        return None
    transformer = pyproj.Transformer.from_crs(src, 4326, always_xy=True)
    parts = [transformer.transform_bounds(*p) for p in _bbox_parts(bbox, crs)]
    return (min(p[0] for p in parts), min(p[1] for p in parts), max(p[2] for p in parts), max(p[3] for p in parts))


def _pixel_counts(bbox: Bbox, bbox_crs: Any, grid: _Grid) -> Optional[Tuple[int, int]]:
    """Number of pixels along x and y of given bounding box (in given CRS) on given grid."""
    parts = _bbox_parts(bbox, bbox_crs)
    native_crs = _to_crs(grid.crs)
    src_crs = _to_crs(bbox_crs)

    if native_crs is not None and src_crs is not None:
        # Preferred: stay in the native CRS of the data
        transformer = pyproj.Transformer.from_crs(src_crs, native_crs, always_xy=True)
        bounds = [transformer.transform_bounds(*p) for p in parts]
        width = sum(b[2] - b[0] for b in bounds)
        height = max(b[3] for b in bounds) - min(b[1] for b in bounds)
        if grid.unit == "crs":
            resolution = grid.resolution
        elif native_crs.is_projected and native_crs.axis_info[0].unit_name in {"metre", "meter"}:
            resolution = grid.resolution
        elif native_crs.is_geographic:
            resolution = grid.resolution / _METERS_PER_DEGREE
        else:
            return None
    elif _is_wgs84(bbox_crs) and grid.unit == "m":
        # Secondary fallback: native CRS unknown (or no pyproj): rough degrees to meters conversion
        lat = (parts[0][1] + parts[0][3]) / 2
        width = sum(p[2] - p[0] for p in parts) * _METERS_PER_DEGREE * math.cos(math.radians(lat))
        height = (parts[0][3] - parts[0][1]) * _METERS_PER_DEGREE
        resolution = grid.resolution
    else:
        return None
    return max(1, math.ceil(width / resolution)), max(1, math.ceil(height / resolution))


class StacSizeEstimator:
    """Estimate dimension sizes from a STAC collection (and its API, if available)."""

    def __init__(
        self,
        collection_url: str,
        *,
        limit: int = DEFAULT_PROBE_LIMIT,
        timeout: float = DEFAULT_TIMEOUT,
    ):
        self.collection_url = collection_url
        self.limit = limit
        self.timeout = timeout
        # Caches (also for failures, to avoid repeating slow/failing requests)
        self._collection: Optional[dict] = None
        self._collection_fetched = False
        self._search_url: Optional[str] = None
        self._search_url_fetched = False
        self._probe_cache: Dict[Tuple, Optional[_ProbeResult]] = {}

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.collection_url!r}>"

    def _request_json(self, method: str, url: str, **kwargs) -> Optional[dict]:
        try:
            response = requests.request(
                method, url, timeout=self.timeout, headers={"Accept": "application/json"}, **kwargs
            )
            response.raise_for_status()
            data = response.json()
            return data if isinstance(data, dict) else None
        except Exception as e:
            _log.debug(f"Size estimation: failed to get {url!r}: {e!r}")
            return None

    @property
    def collection(self) -> Optional[dict]:
        if not self._collection_fetched:
            collection = self._request_json("GET", self.collection_url)
            if collection is not None and collection.get("type") not in (None, "Collection"):
                collection = None
            self._collection, self._collection_fetched = collection, True
        return self._collection

    @staticmethod
    def _find_link(document: dict, rel: str, method: Optional[str] = None) -> Optional[str]:
        for link in document.get("links") or []:
            if isinstance(link, dict) and link.get("rel") == rel and isinstance(link.get("href"), str):
                if method is None or str(link.get("method", "GET")).upper() == method:
                    return link["href"]
        return None

    @property
    def search_url(self) -> Optional[str]:
        """URL of the STAC API item search endpoint (to POST to), if advertised by the API root document."""
        if not self._search_url_fetched:
            self._search_url_fetched = True
            if collection := self.collection:
                root_url = self._find_link(collection, "root")
                root = self._request_json("GET", root_url) if root_url else None
                if root is not None:
                    conforms_to = root.get("conformsTo")
                    if not conforms_to or any("item-search" in c for c in conforms_to if isinstance(c, str)):
                        self._search_url = self._find_link(root, "search", method="POST") or self._find_link(
                            root, "search"
                        )
        return self._search_url

    def _finest_grid(self) -> Optional[Tuple[Optional[str], _Grid]]:
        """
        Finest grid over all item assets (or else from the summaries) according to the collection metadata,
        together with the key of the corresponding item asset (if any).

        Note: this is not specific to a subset of bands,
        so it can over-estimate the pixel count for cubes with only coarser bands.
        """
        collection = self.collection
        if not collection:
            return None
        grids: List[Tuple[Optional[str], _Grid]] = []
        for key, asset in (collection.get("item_assets") or {}).items():
            if isinstance(asset, dict) and (res := _resolution_of(asset)):
                grids.append((key, _Grid(res[0], res[1], _crs_of(asset), "item_assets")))
        if not grids:
            summaries = collection.get("summaries") or {}
            gsd = summaries.get("gsd")
            if values := [v for v in map(_positive_number, gsd if isinstance(gsd, list) else [gsd]) if v]:
                crs_values = {_epsg_code(c) for c in summaries.get("proj:code") or []}
                crs_values |= {_epsg_code(c) for c in summaries.get("proj:epsg") or []}
                crs_values.discard(None)
                crs = crs_values.pop() if len(crs_values) == 1 else None
                grids.append((None, _Grid(min(values), "m", crs, "summaries")))
        return min(grids, key=lambda g: g[1].resolution, default=None)

    def _probe(self, bbox: Optional[Bbox], datetime: Optional[Interval]) -> Optional[_ProbeResult]:
        """
        Single capped item search request (so no paging through the full result set)
        to get the number of matching items and the native CRS of the data.
        """
        key = (bbox, datetime)
        if key not in self._probe_cache:
            self._probe_cache[key] = self._do_probe(bbox=bbox, datetime=datetime)
        return self._probe_cache[key]

    def _do_probe(self, *, bbox: Optional[Bbox], datetime: Optional[Interval]) -> Optional[_ProbeResult]:
        collection = self.collection
        search_url = self.search_url
        if not (collection and search_url and isinstance(collection.get("id"), str)):
            return None
        finest = self._finest_grid()
        asset_key = finest[0] if finest else None
        fields = ["properties.datetime", "properties.proj:code", "properties.proj:epsg"]
        if asset_key:
            fields += [f"assets.{asset_key}.proj:code", f"assets.{asset_key}.proj:epsg"]
        body: Dict[str, Any] = {"collections": [collection["id"]], "limit": self.limit, "fields": {"include": fields}}
        if bbox:
            body["bbox"] = list(bbox)
        if datetime:
            body["datetime"] = "/".join(d or ".." for d in datetime)

        data = self._request_json("POST", search_url, json=body)
        if data is None or not isinstance(data.get("features"), list):
            return None
        features = [f for f in data["features"] if isinstance(f, dict)]

        matched = data.get("numberMatched")
        if matched is None and isinstance(data.get("context"), dict):
            matched = data["context"].get("matched")
        number_matched = matched if isinstance(matched, int) and not isinstance(matched, bool) else None

        crs = None
        for feature in features:
            asset = (feature.get("assets") or {}).get(asset_key) if asset_key else None
            props = feature.get("properties")
            crs = _crs_of(asset if isinstance(asset, dict) else {}) or _crs_of(props if isinstance(props, dict) else {})
            if crs:
                break
        return _ProbeResult(number_matched=number_matched, page_size=len(features), crs=crs)

    @_contain_errors
    def estimate_spatial_dimension_sizes(
        self,
        *,
        bbox: Bbox,
        bbox_crs: Any = 4326,
        datetime: Optional[Interval] = None,
    ) -> Optional[Tuple[SizeEstimate, SizeEstimate]]:
        """
        Estimate the number of pixels along x and y of a bounding box (``west > east`` is allowed
        for lon/lat boxes crossing the antimeridian) on the (native) pixel grid of the collection.
        """
        found = self._finest_grid()
        if not found:
            return None
        grid = found[1]
        source = grid.source
        if grid.crs is None:
            # The CRS typically depends on the item (e.g. UTM zone), so look it up in the items.
            wgs84_bbox = _bbox_to_wgs84(bbox, bbox_crs)
            probe = self._probe(wgs84_bbox, datetime) if wgs84_bbox else None
            if probe and probe.crs:
                grid = grid._replace(crs=probe.crs)
                source = "search"
        counts = _pixel_counts(bbox, bbox_crs, grid)
        if counts is None:
            return None
        return SizeEstimate(counts[0], source), SizeEstimate(counts[1], source)

    @_contain_errors
    def estimate_temporal_dimension_size(
        self,
        *,
        bbox: Bbox,
        bbox_crs: Any = 4326,
        datetime: Optional[Interval] = None,
    ) -> Optional[SizeEstimate]:
        """
        Estimate the number of items (observations) for given bounding box and temporal interval,
        with a single (capped) item search request.
        """
        wgs84_bbox = _bbox_to_wgs84(bbox, bbox_crs)
        probe = self._probe(wgs84_bbox, datetime) if wgs84_bbox else None
        if probe is None:
            return None
        if probe.number_matched is not None:
            return SizeEstimate(probe.number_matched, source="numberMatched")
        # Possibly just a lower bound when there are more pages
        return SizeEstimate(probe.page_size, source="search")


def derived_from_stac_collection_url(collection_metadata: dict) -> Optional[str]:
    """Get the URL of the STAC collection an openEO collection was derived from (if any)."""
    for link in collection_metadata.get("links", []) or []:
        if isinstance(link, dict) and link.get("rel") == "derived_from":
            href = link.get("href")
            if isinstance(href, str) and href.startswith(("http://", "https://")):
                return href
    return None
