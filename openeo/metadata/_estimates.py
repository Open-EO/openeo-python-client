"""
Best-effort, lazily computed estimates of cube dimension sizes
(number of temporal observations, number of spatial pixels),
based on (small) requests to the STAC (API) collection a cube was loaded from.

All network access happens lazily (when an estimate is requested, e.g. while rendering metadata in Jupyter),
is time-limited, and failures just result in "no estimate" (never an exception).
Network access can be disabled with environment variable ``OPENEO_DISABLE_SIZE_ESTIMATES=1``.

.. warning::
    This is an internal, experimental helper, with an API that is subject to change.
"""

from __future__ import annotations

import logging
import math
import os
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Tuple

import requests

_log = logging.getLogger(__name__)

DISABLE_ENV_VAR = "OPENEO_DISABLE_SIZE_ESTIMATES"
DEFAULT_PROBE_LIMIT = 25
DEFAULT_TIMEOUT = 2.0

# Rough approximation of the length of 1 degree (of latitude, and of longitude at the equator).
_METERS_PER_DEGREE = 111_320.0


def size_estimates_enabled() -> bool:
    return os.environ.get(DISABLE_ENV_VAR, "").strip().lower() not in {"1", "true", "yes", "on"}


class SizeEstimate(NamedTuple):
    """Approximate size of a dimension."""

    value: int
    # Where the estimate comes from (e.g. "numberMatched", "search", "item_assets", ...)
    source: str = ""

    def __str__(self) -> str:
        return f"~{self.value:,}"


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
        self._search_cache: Dict[Tuple, Optional[SizeEstimate]] = {}

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.collection_url!r}>"

    def _get_json(self, url: str, params: Optional[dict] = None) -> Optional[dict]:
        try:
            response = requests.get(url, params=params, timeout=self.timeout, headers={"Accept": "application/json"})
            response.raise_for_status()
            data = response.json()
            return data if isinstance(data, dict) else None
        except Exception as e:
            _log.debug(f"Size estimation: failed to get {url!r}: {e!r}")
            return None

    @property
    def collection(self) -> Optional[dict]:
        if not self._collection_fetched:
            self._collection = self._get_json(self.collection_url)
            if self._collection is not None and self._collection.get("type") not in (None, "Collection"):
                self._collection = None
            self._collection_fetched = True
        return self._collection

    def _items_url(self) -> Optional[str]:
        for link in (self.collection or {}).get("links", []):
            if isinstance(link, dict) and link.get("rel") == "items" and link.get("href"):
                return link["href"]
        return None

    @staticmethod
    def _asset_resolution_m(asset: dict) -> Optional[float]:
        """Resolution in meters of an (item) asset definition, based on `proj:transform` or `gsd`."""
        transform = asset.get("proj:transform")
        epsg = asset.get("proj:code") or asset.get("proj:epsg")
        if isinstance(transform, list) and transform and isinstance(transform[0], (int, float)) and transform[0]:
            res = abs(transform[0])
            if str(epsg).split(":")[-1] == "4326":
                res *= _METERS_PER_DEGREE
            return res
        gsd = asset.get("gsd")
        if isinstance(gsd, (int, float)) and gsd > 0:
            return float(gsd)
        return None

    @staticmethod
    def _asset_matches_bands(key: str, asset: dict, bands: Iterable[str]) -> bool:
        names = {key, key.split("_")[0]}
        for band in asset.get("eo:bands", []) or []:
            if isinstance(band, dict):
                names.update(str(band[k]) for k in ("name", "common_name") if band.get(k))
        return bool(names.intersection(bands))

    def resolution(self, bands: Optional[List[str]] = None) -> Optional[SizeEstimate]:
        """
        Finest spatial resolution (in meters) of the item assets matching the given bands
        (or of all item assets when no bands are given or matched).
        """
        collection = self.collection
        if not collection:
            return None
        item_assets = collection.get("item_assets") or {}
        candidates = {k: v for k, v in item_assets.items() if isinstance(v, dict)}
        if bands:
            matching = {k: v for k, v in candidates.items() if self._asset_matches_bands(k, v, bands)}
            candidates = matching or candidates
        resolutions = [r for r in map(self._asset_resolution_m, candidates.values()) if r]
        if resolutions:
            return SizeEstimate(min(resolutions), source="item_assets")
        gsd = (collection.get("summaries") or {}).get("gsd")
        gsd = [gsd] if isinstance(gsd, (int, float)) else gsd
        if isinstance(gsd, list) and (values := [g for g in gsd if isinstance(g, (int, float)) and g > 0]):
            return SizeEstimate(min(values), source="summaries")
        return None

    def estimate_pixels(
        self, *, west: float, south: float, east: float, north: float, bands: Optional[List[str]] = None
    ) -> Optional[Tuple[SizeEstimate, SizeEstimate]]:
        """Estimate the number of pixels along x and y for a lon/lat bounding box."""
        resolution = self.resolution(bands=bands)
        if not resolution or east < west or north < south:
            return None
        lat = (south + north) / 2
        width_m = (east - west) * _METERS_PER_DEGREE * math.cos(math.radians(lat))
        height_m = (north - south) * _METERS_PER_DEGREE
        return (
            SizeEstimate(max(1, math.ceil(width_m / resolution.value)), source=resolution.source),
            SizeEstimate(max(1, math.ceil(height_m / resolution.value)), source=resolution.source),
        )

    def estimate_observations(
        self,
        *,
        bbox: Optional[Tuple[float, float, float, float]] = None,
        datetime: Optional[Tuple[Optional[str], Optional[str]]] = None,
    ) -> Optional[SizeEstimate]:
        """
        Estimate the number of observations (STAC items) for given lon/lat bbox and temporal interval,
        with a single (capped) request to the STAC API, without paging through the full result set.
        """
        key = (bbox, datetime)
        if key not in self._search_cache:
            self._search_cache[key] = self._probe_observations(bbox=bbox, datetime=datetime)
        return self._search_cache[key]

    def _probe_observations(self, *, bbox, datetime) -> Optional[SizeEstimate]:
        items_url = self._items_url()
        if not items_url:
            return None
        params: Dict[str, Any] = {"limit": self.limit, "fields": "+properties.datetime"}
        if bbox:
            params["bbox"] = ",".join(str(b) for b in bbox)
        if datetime:
            params["datetime"] = "/".join(d or ".." for d in datetime)
        data = self._get_json(items_url, params=params)
        if data is None:
            return None
        matched = data.get("numberMatched")
        if matched is None:
            matched = (data.get("context") or {}).get("matched")
        if isinstance(matched, int) and not isinstance(matched, bool):
            return SizeEstimate(matched, source="numberMatched")
        features = data.get("features")
        if isinstance(features, list):
            # Lower bound when there are more pages
            return SizeEstimate(len(features), source="search")
        return None


def derived_from_stac_collection_url(collection_metadata: dict) -> Optional[str]:
    """Get the URL of the STAC collection an openEO collection was derived from (if any)."""
    for link in collection_metadata.get("links", []) or []:
        if isinstance(link, dict) and link.get("rel") == "derived_from":
            href = link.get("href")
            if isinstance(href, str) and href.startswith(("http://", "https://")):
                return href
    return None
