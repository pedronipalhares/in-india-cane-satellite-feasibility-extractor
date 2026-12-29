"""Credential-free Sentinel-2 feasibility pilot for Indian cane monitoring.

This extractor answers a deliberately narrow operational question: can the
pipeline discover recent Sentinel-2 Level-2A scenes and reach the red, NIR and
scene-classification COG assets around representative cane-belt pilot sites?

It does **not** publish NDVI or a sugarcane signal.  The boxes are small squares
around district headquarters, not district boundaries, and no validated India
sugarcane mask is available in this repository.  Tile-level cloud cover is
therefore only a catalogue-screening field, not cloud cover over the pilot box.

Catalogue and data provenance
-----------------------------
* STAC catalogue: Element 84 Earth Search v1 (credential-free)
  https://earth-search.aws.element84.com/v1
* Collection: ``sentinel-2-l2a``
* Mission/data producer: Copernicus Sentinel-2 / European Union and ESA
* Assets: public Sentinel-2 L2A cloud-optimised GeoTIFF mirror on AWS

The catalogue provider is recorded separately from the mission producer in
every row.  A production vegetation feature should only be added after a
versioned cane/cropland mask, real district polygons, pixel-level cloud
masking, and leakage-safe historical validation are in place.

Outputs
-------
* IN_INDIA_CANE_SATELLITE_SCENE_INVENTORY.csv
* IN_INDIA_CANE_SATELLITE_COVERAGE_QA.csv

Use ``--dry-run`` to query and validate without writing dashboard datasets.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import logging
import os
import sys
from dataclasses import dataclass
from typing import Any, Iterable, Optional
from urllib.parse import urlparse

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from import_utils import save_dataset  # noqa: E402


logger = logging.getLogger(__name__)

STAC_SEARCH_URL = "https://earth-search.aws.element84.com/v1/search"
STAC_COLLECTION = "sentinel-2-l2a"
CATALOG_PROVIDER = "Element 84 Earth Search v1"
MISSION_DATA_PRODUCER = "Copernicus Sentinel-2 / European Union and ESA"
PRODUCT_SCOPE = "scene_metadata_and_asset_access_feasibility_only"
GEOMETRY_SCOPE = "district_headquarters_square_proxy_not_district_boundary"
CLOUD_SCOPE = "full_mission_tile_not_pilot_bbox"

OUTPUT_INVENTORY = "IN_INDIA_CANE_SATELLITE_SCENE_INVENTORY.csv"
OUTPUT_QA = "IN_INDIA_CANE_SATELLITE_COVERAGE_QA.csv"

DEFAULT_LOOKBACK_DAYS = 60
DEFAULT_HALF_SIZE_DEGREES = 0.10
DEFAULT_MAX_TILE_CLOUD_PCT = 40.0
DEFAULT_MAX_ITEMS_PER_SITE = 100
REQUEST_TIMEOUT = (15, 60)


@dataclass(frozen=True)
class PilotSite:
    name: str
    state: str
    latitude: float
    longitude: float

    def bbox(self, half_size_degrees: float) -> list[float]:
        return [
            round(self.longitude - half_size_degrees, 6),
            round(self.latitude - half_size_degrees, 6),
            round(self.longitude + half_size_degrees, 6),
            round(self.latitude + half_size_degrees, 6),
        ]


# The same headquarters points used by the rainfall tracker.  They are pilot
# sampling locations only; none is represented as the whole district.
PILOT_SITES = (
    PilotSite("Kolhapur", "Maharashtra", 16.70, 74.24),
    PilotSite("Ahmednagar", "Maharashtra", 19.09, 74.74),
    PilotSite("Sangli", "Maharashtra", 16.85, 74.58),
    PilotSite("Solapur", "Maharashtra", 17.66, 75.91),
)


def _utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def _session() -> requests.Session:
    retry = Retry(
        total=4,
        connect=4,
        read=4,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "POST"),
        respect_retry_after_header=True,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.headers.update({
        "User-Agent": "data-extratos/in_india_cane_satellite_feasibility",
        "Accept": "application/geo+json,application/json",
    })
    return session


def _canonical_sha256(value: Any) -> str:
    body = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(body).hexdigest()


def _iso_utc(date_value: dt.date, *, end_of_day: bool = False) -> str:
    suffix = "T23:59:59Z" if end_of_day else "T00:00:00Z"
    return f"{date_value.isoformat()}{suffix}"


def build_search_query(
    site: PilotSite,
    start_date: dt.date,
    end_date: dt.date,
    half_size_degrees: float,
    max_items: int,
) -> dict[str, Any]:
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")
    if not 0 < half_size_degrees <= 1:
        raise ValueError("half_size_degrees must be in (0, 1]")
    if not 1 <= max_items <= 1_000:
        raise ValueError("max_items must be in [1, 1000]")
    return {
        "collections": [STAC_COLLECTION],
        "bbox": site.bbox(half_size_degrees),
        "datetime": f"{_iso_utc(start_date)}/{_iso_utc(end_date, end_of_day=True)}",
        "limit": max_items,
        "sortby": [{"field": "properties.datetime", "direction": "asc"}],
    }


def search_site(
    session: requests.Session,
    site: PilotSite,
    start_date: dt.date,
    end_date: dt.date,
    half_size_degrees: float = DEFAULT_HALF_SIZE_DEGREES,
    max_items: int = DEFAULT_MAX_ITEMS_PER_SITE,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Fetch one bounded STAC result page and return payload plus provenance."""
    query = build_search_query(
        site, start_date, end_date, half_size_degrees, max_items
    )
    response = session.post(
        STAC_SEARCH_URL, json=query, timeout=REQUEST_TIMEOUT
    )
    response.raise_for_status()
    try:
        payload = response.json()
    except ValueError as exc:
        raise RuntimeError(f"STAC returned non-JSON for {site.name}") from exc
    if payload.get("type") != "FeatureCollection" or not isinstance(
        payload.get("features"), list
    ):
        raise RuntimeError(f"invalid STAC FeatureCollection for {site.name}")

    matched = payload.get("numberMatched", payload.get("context", {}).get("matched"))
    returned = payload.get("numberReturned", len(payload["features"]))
    if returned != len(payload["features"]):
        raise RuntimeError(
            f"STAC returned-count mismatch for {site.name}: "
            f"declared {returned}, received {len(payload['features'])}"
        )
    provenance = {
        "retrieved_at_utc": _utc_now(),
        "search_query_json": json.dumps(query, sort_keys=True, separators=(",", ":")),
        "search_query_sha256": _canonical_sha256(query),
        "catalog_response_sha256": _canonical_sha256(payload),
        "query_matched_count": matched,
        "query_returned_count": returned,
        "catalog_results_truncated": bool(
            isinstance(matched, int) and matched > len(payload["features"])
        ),
    }
    return payload, provenance


def _asset_href(feature: dict[str, Any], key: str) -> Optional[str]:
    asset = feature.get("assets", {}).get(key, {})
    href = asset.get("href") if isinstance(asset, dict) else None
    return href if isinstance(href, str) and href else None


def _self_href(feature: dict[str, Any]) -> Optional[str]:
    for link in feature.get("links", []):
        if isinstance(link, dict) and link.get("rel") == "self":
            href = link.get("href")
            return href if isinstance(href, str) and href else None
    return None


def inventory_from_payload(
    payload: dict[str, Any],
    site: PilotSite,
    start_date: dt.date,
    end_date: dt.date,
    half_size_degrees: float,
    provenance: dict[str, Any],
) -> pd.DataFrame:
    """Normalize STAC items while retaining query and source provenance."""
    bbox = site.bbox(half_size_degrees)
    rows: list[dict[str, Any]] = []
    for feature in payload["features"]:
        if not isinstance(feature, dict) or feature.get("type") != "Feature":
            raise RuntimeError(f"non-Feature STAC item for {site.name}")
        properties = feature.get("properties", {})
        observed_at = properties.get("datetime")
        item_id = feature.get("id")
        if not isinstance(item_id, str) or not item_id or not observed_at:
            raise RuntimeError(f"STAC item missing id/datetime for {site.name}")
        parsed_time = pd.to_datetime(observed_at, utc=True, errors="coerce")
        if pd.isna(parsed_time):
            raise RuntimeError(f"invalid STAC datetime for {site.name}/{item_id}")
        cloud = pd.to_numeric(properties.get("eo:cloud_cover"), errors="coerce")
        red_href = _asset_href(feature, "red")
        nir_href = _asset_href(feature, "nir")
        scl_href = _asset_href(feature, "scl")
        rows.append({
            "pilot_site": site.name,
            "state": site.state,
            "center_latitude": site.latitude,
            "center_longitude": site.longitude,
            "bbox_west": bbox[0],
            "bbox_south": bbox[1],
            "bbox_east": bbox[2],
            "bbox_north": bbox[3],
            "geometry_scope": GEOMETRY_SCOPE,
            "window_start": start_date.isoformat(),
            "window_end": end_date.isoformat(),
            "observed_at_utc": parsed_time.isoformat(),
            "observation_date": parsed_time.date().isoformat(),
            "catalog_item_id": item_id,
            "source_product_id": properties.get("s2:product_uri", item_id),
            "collection": feature.get("collection", STAC_COLLECTION),
            "platform": properties.get("platform"),
            "constellation": properties.get("constellation"),
            "product_type": properties.get("s2:product_type"),
            "processing_baseline": properties.get("s2:processing_baseline"),
            "mgrs_utm_zone": properties.get("mgrs:utm_zone"),
            "mgrs_latitude_band": properties.get("mgrs:latitude_band"),
            "mgrs_grid_square": properties.get("mgrs:grid_square"),
            "proj_epsg": properties.get("proj:epsg"),
            "tile_cloud_cover_pct": cloud,
            "cloud_metric_scope": CLOUD_SCOPE,
            "red_asset_href": red_href,
            "nir_asset_href": nir_href,
            "scl_asset_href": scl_href,
            "red_asset_available": red_href is not None,
            "nir_asset_available": nir_href is not None,
            "scl_asset_available": scl_href is not None,
            "required_assets_complete": all((red_href, nir_href, scl_href)),
            "catalog_item_url": _self_href(feature),
            "catalog_provider": CATALOG_PROVIDER,
            "catalog_search_url": STAC_SEARCH_URL,
            "mission_data_producer": MISSION_DATA_PRODUCER,
            "product_scope": PRODUCT_SCOPE,
            **provenance,
        })
    return pd.DataFrame(rows)


def validate_inventory(
    inventory: pd.DataFrame,
    expected_sites: Iterable[PilotSite],
    start_date: dt.date,
    end_date: dt.date,
) -> None:
    """Fail closed on empty, malformed, duplicated, or out-of-window results."""
    site_names = {site.name for site in expected_sites}
    if inventory.empty:
        raise RuntimeError("STAC returned no scenes for any pilot site")
    missing_sites = site_names - set(inventory["pilot_site"])
    if missing_sites:
        raise RuntimeError(f"STAC returned no scenes for pilot sites: {sorted(missing_sites)}")
    if inventory.duplicated(["pilot_site", "catalog_item_id"]).any():
        raise RuntimeError("duplicate STAC item within a pilot-site query")
    dates = pd.to_datetime(inventory["observation_date"], errors="coerce").dt.date
    if dates.isna().any() or not dates.between(start_date, end_date).all():
        raise RuntimeError("STAC inventory contains invalid or out-of-window dates")
    clouds = pd.to_numeric(inventory["tile_cloud_cover_pct"], errors="coerce")
    if ((clouds.dropna() < 0) | (clouds.dropna() > 100)).any():
        raise RuntimeError("STAC inventory contains cloud cover outside [0, 100]")
    for column in ("red_asset_href", "nir_asset_href", "scl_asset_href"):
        for href in inventory[column].dropna():
            if urlparse(href).scheme != "https":
                raise RuntimeError(f"non-HTTPS STAC asset in {column}")
    if not inventory["required_assets_complete"].any():
        raise RuntimeError("no scene exposes the red, NIR and SCL asset set")


def _max_gap_days(dates: pd.Series) -> Optional[int]:
    ordered = sorted(pd.to_datetime(dates).dt.date.unique())
    if len(ordered) < 2:
        return None
    return max((right - left).days for left, right in zip(ordered, ordered[1:]))


def build_coverage_qa(
    inventory: pd.DataFrame,
    max_tile_cloud_pct: float = DEFAULT_MAX_TILE_CLOUD_PCT,
) -> pd.DataFrame:
    """Summarize catalogue coverage without treating tile cloud as local QA."""
    if not 0 <= max_tile_cloud_pct <= 100:
        raise ValueError("max_tile_cloud_pct must be in [0, 100]")
    rows = []
    for site_name, group in inventory.groupby("pilot_site", sort=True):
        cloud = pd.to_numeric(group["tile_cloud_cover_pct"], errors="coerce")
        low_cloud = cloud.le(max_tile_cloud_pct)
        complete = group["required_assets_complete"].astype(bool)
        candidate = low_cloud & complete
        unique_days = group["observation_date"].nunique()
        candidate_days = group.loc[candidate, "observation_date"].nunique()
        truncated = bool(group["catalog_results_truncated"].any())
        metadata_status = (
            "PASS" if unique_days >= 2 and candidate_days >= 1 and not truncated else "WARN"
        )
        rows.append({
            "pilot_site": site_name,
            "state": group["state"].iloc[0],
            "window_start": group["window_start"].iloc[0],
            "window_end": group["window_end"].iloc[0],
            "scene_count": len(group),
            "unique_observation_days": unique_days,
            "first_observation_date": group["observation_date"].min(),
            "last_observation_date": group["observation_date"].max(),
            "max_scene_gap_days": _max_gap_days(group["observation_date"]),
            "complete_asset_scene_count": int(complete.sum()),
            "max_tile_cloud_threshold_pct": max_tile_cloud_pct,
            "low_tile_cloud_scene_count": int(low_cloud.sum()),
            "low_tile_cloud_complete_scene_count": int(candidate.sum()),
            "low_tile_cloud_complete_observation_days": candidate_days,
            "median_tile_cloud_cover_pct": cloud.median(),
            "catalog_results_truncated": truncated,
            "metadata_coverage_status": metadata_status,
            "asset_probe_status": "NOT_RUN",
            "forecast_feature_status": "BLOCKED",
            "forecast_feature_blocker": (
                "no_versioned_validated_cane_mask_or_district_polygon; "
                "no_pixel_level_cloud_mask_or_historical_anomaly_validation"
            ),
            "geometry_scope": GEOMETRY_SCOPE,
            "cloud_metric_scope": CLOUD_SCOPE,
            "product_scope": PRODUCT_SCOPE,
            "catalog_provider": CATALOG_PROVIDER,
            "catalog_search_url": STAC_SEARCH_URL,
            "mission_data_producer": MISSION_DATA_PRODUCER,
            "retrieved_at_utc": group["retrieved_at_utc"].max(),
        })
    return pd.DataFrame(rows)


def probe_geotiff_header(
    session: requests.Session, href: str, timeout: tuple[int, int] = REQUEST_TIMEOUT
) -> dict[str, Any]:
    """Read only a tiny HTTP range and verify a TIFF header, not COG compliance."""
    response = session.get(
        href,
        headers={"Range": "bytes=0-16383", "Accept": "image/tiff,*/*;q=0.1"},
        timeout=timeout,
        stream=True,
    )
    try:
        response.raise_for_status()
        first_chunk = next(response.iter_content(chunk_size=16), b"")
        is_tiff = first_chunk.startswith((b"II*\x00", b"MM\x00*"))
        return {
            "ok": bool(is_tiff and response.status_code in (200, 206)),
            "http_status": response.status_code,
            "http_range_supported": response.status_code == 206,
            "geotiff_header": is_tiff,
            "content_type": response.headers.get("Content-Type"),
        }
    finally:
        response.close()


def probe_best_scene_assets(
    session: requests.Session, inventory: pd.DataFrame
) -> pd.DataFrame:
    """Probe one least-cloud complete scene per site for red/NIR/SCL access."""
    rows = []
    for site_name, group in inventory.groupby("pilot_site", sort=True):
        candidates = group[group["required_assets_complete"]].copy()
        if candidates.empty:
            rows.append({"pilot_site": site_name, "asset_probe_status": "FAIL_NO_ASSETS"})
            continue
        candidates["_cloud"] = pd.to_numeric(
            candidates["tile_cloud_cover_pct"], errors="coerce"
        ).fillna(float("inf"))
        selected = candidates.sort_values(["_cloud", "observed_at_utc"]).iloc[0]
        row: dict[str, Any] = {
            "pilot_site": site_name,
            "probed_catalog_item_id": selected["catalog_item_id"],
        }
        all_ok = True
        for band, column in (
            ("red", "red_asset_href"),
            ("nir", "nir_asset_href"),
            ("scl", "scl_asset_href"),
        ):
            try:
                result = probe_geotiff_header(session, selected[column])
                row[f"{band}_probe_http_status"] = result["http_status"]
                row[f"{band}_probe_range_supported"] = result["http_range_supported"]
                row[f"{band}_probe_geotiff_header"] = result["geotiff_header"]
                all_ok = all_ok and result["ok"]
            except requests.RequestException as exc:
                logger.warning("%s %s asset probe failed: %s", site_name, band, exc)
                row[f"{band}_probe_http_status"] = None
                row[f"{band}_probe_range_supported"] = False
                row[f"{band}_probe_geotiff_header"] = False
                all_ok = False
        row["asset_probe_status"] = "PASS" if all_ok else "FAIL"
        rows.append(row)
    return pd.DataFrame(rows)


def run_pilot(
    start_date: dt.date,
    end_date: dt.date,
    *,
    sites: Iterable[PilotSite] = PILOT_SITES,
    half_size_degrees: float = DEFAULT_HALF_SIZE_DEGREES,
    max_tile_cloud_pct: float = DEFAULT_MAX_TILE_CLOUD_PCT,
    max_items: int = DEFAULT_MAX_ITEMS_PER_SITE,
    probe_assets: bool = False,
    session: Optional[requests.Session] = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    sites = tuple(sites)
    if not sites:
        raise ValueError("at least one pilot site is required")
    client = session or _session()
    frames = []
    for site in sites:
        payload, provenance = search_site(
            client, site, start_date, end_date, half_size_degrees, max_items
        )
        frames.append(inventory_from_payload(
            payload, site, start_date, end_date, half_size_degrees, provenance
        ))
    inventory = pd.concat(frames, ignore_index=True)
    validate_inventory(inventory, sites, start_date, end_date)
    qa = build_coverage_qa(inventory, max_tile_cloud_pct)
    if probe_assets:
        probes = probe_best_scene_assets(client, inventory)
        qa = qa.drop(columns=["asset_probe_status"]).merge(
            probes, on="pilot_site", how="left", validate="one_to_one"
        )
        if not qa["asset_probe_status"].eq("PASS").all():
            failed = qa.loc[qa["asset_probe_status"] != "PASS", "pilot_site"].tolist()
            raise RuntimeError(f"public GeoTIFF asset probe failed for: {failed}")
    return inventory, qa


def _parse_date(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected YYYY-MM-DD") from exc


def main(argv: Optional[list[str]] = None) -> int:
    today = dt.datetime.now(dt.timezone.utc).date()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--end-date", type=_parse_date, default=today)
    parser.add_argument("--start-date", type=_parse_date)
    parser.add_argument("--lookback-days", type=int, default=DEFAULT_LOOKBACK_DAYS)
    parser.add_argument("--half-size-degrees", type=float, default=DEFAULT_HALF_SIZE_DEGREES)
    parser.add_argument("--max-tile-cloud-pct", type=float, default=DEFAULT_MAX_TILE_CLOUD_PCT)
    parser.add_argument("--max-items", type=int, default=DEFAULT_MAX_ITEMS_PER_SITE)
    parser.add_argument("--probe-assets", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.lookback_days < 1:
        parser.error("--lookback-days must be positive")
    start_date = args.start_date or (
        args.end_date - dt.timedelta(days=args.lookback_days - 1)
    )
    inventory, qa = run_pilot(
        start_date,
        args.end_date,
        half_size_degrees=args.half_size_degrees,
        max_tile_cloud_pct=args.max_tile_cloud_pct,
        max_items=args.max_items,
        probe_assets=args.probe_assets,
    )
    if not args.dry_run:
        save_dataset(inventory, OUTPUT_INVENTORY)
        save_dataset(qa, OUTPUT_QA)
    print(qa.to_string(index=False))
    print(
        f"scenes={len(inventory)} sites={inventory['pilot_site'].nunique()} "
        f"saved={not args.dry_run} forecast_feature_status=BLOCKED"
    )
    return 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    raise SystemExit(main())
