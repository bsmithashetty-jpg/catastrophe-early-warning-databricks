#!/usr/bin/env python3
"""
External Live Weather Collector for Databricks Free Edition.
Fetches active US severe weather GeoJSON storm polygons from NOAA/NWS (api.weather.gov)
plus hourly wind/precipitation forecasts from Open-Meteo, writes an NDJSON batch file,
and optionally uploads it directly to a Databricks Unity Catalog Volume via the Files API
to trigger the Workflows File Arrival job.
"""
import json
import os
import urllib.request
from datetime import datetime, timezone

METRO_COORDS = [
    ("Dallas-Fort Worth, TX", 33.0798, -96.8086),
    ("Houston, TX", 29.7604, -95.3698),
    ("Oklahoma City, OK", 35.4676, -97.5164),
    ("Miami, FL", 25.7617, -80.1918),
]


def fetch_noaa_polygon_alerts() -> list[dict]:
    url = "https://api.weather.gov/alerts/active?status=actual&message_type=alert"
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "CatastropheEarlyWarningCapstone/1.0", "Accept": "application/geo+json"},
    )
    alerts = []
    with urllib.request.urlopen(req, timeout=15) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        for feat in data.get("features", []):
            geom = feat.get("geometry")
            props = feat.get("properties", {})
            if geom and geom.get("type") in ("Polygon", "MultiPolygon"):
                event = props.get("event", "")
                alerts.append({
                    "alert_id": str(props.get("id", ""))[-36:],
                    "source": "NOAA_NWS_LIVE",
                    "event_type": event,
                    "peril": (
                        "Tornado" if "Tornado" in event else
                        "Hurricane" if "Hurricane" in event else
                        "Flash Flood" if "Flood" in event else
                        "Hail" if "Hail" in event or "Thunderstorm" in event else
                        "Severe Wind"
                    ),
                    "severity": props.get("severity") or "Severe",
                    "urgency": props.get("urgency") or "Immediate",
                    "hail_inches": 1.25 if "Thunderstorm" in event else 0.0,
                    "wind_gust_mph": 65.0 if "Thunderstorm" in event or "Wind" in event else 35.0,
                    "Headline": props.get("headline") or event,
                    "area_desc": props.get("areaDesc") or "US",
                    "effective_utc": props.get("effective"),
                    "expires_utc": props.get("expires"),
                    "geometry_geojson": json.dumps(geom),
                })
    return alerts


def fetch_open_meteo_snapshots() -> list[dict]:
    lats = ",".join(str(c[1]) for c in METRO_COORDS)
    lons = ",".join(str(c[2]) for c in METRO_COORDS)
    url = (
        f"https://api.open-meteo.com/v1/forecast?latitude={lats}&longitude={lons}"
        "&hourly=precipitation,wind_gusts_10m,weather_code&wind_speed_unit=mph&forecast_days=1"
    )
    req = urllib.request.Request(url, headers={"User-Agent": "CatastropheEarlyWarningCapstone/1.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    items = payload if isinstance(payload, list) else [payload]
    snapshots = []
    for (name, lat, lon), item in zip(METRO_COORDS, items):
        gusts = item.get("hourly", {}).get("wind_gusts_10m", [0.0])
        precip = item.get("hourly", {}).get("precipitation", [0.0])
        snapshots.append({
            "metro": name,
            "latitude": lat,
            "longitude": lon,
            "max_24h_wind_gust_mph": max(gusts) if gusts else 0.0,
            "max_hourly_precip_mm": max(precip) if precip else 0.0,
        })
    return snapshots


def upload_to_uc_volume(local_path: str, host: str, token: str, volume_target_path: str) -> None:
    api_url = f"{host.rstrip('/')}/api/2.0/fs/files{volume_target_path}"
    with open(local_path, "rb") as f:
        body = f.read()
    req = urllib.request.Request(
        api_url,
        data=body,
        method="PUT",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/octet-stream",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        print(f"Uploaded to Unity Catalog Volume ({resp.status}): {volume_target_path}")


if __name__ == "__main__":
    os.makedirs("sample_output", exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    noaa_alerts = fetch_noaa_polygon_alerts()
    meteo_grid = fetch_open_meteo_snapshots()
    out_file = f"sample_output/alerts_{ts}.json"
    with open(out_file, "w", encoding="utf-8") as fh:
        for row in noaa_alerts:
            fh.write(json.dumps(row) + "\n")
    print(f"Fetched {len(noaa_alerts)} live NOAA polygon alerts and {len(meteo_grid)} Open-Meteo metro forecasts -> {out_file}")

    dbx_host = os.environ.get("DATABRICKS_HOST")
    dbx_token = os.environ.get("DATABRICKS_TOKEN")
    if dbx_host and dbx_token:
        target = f"/Volumes/workspace/cat_bronze/landing_zone/weather_alerts/alerts_{ts}.json"
        upload_to_uc_volume(out_file, dbx_host, dbx_token, target)
