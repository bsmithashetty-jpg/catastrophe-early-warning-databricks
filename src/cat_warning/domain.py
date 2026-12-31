"""
Pure, testable domain logic for the 50M-Scale Property & Auto Catastrophe Early-Warning System.
Separating domain rules from notebook orchestration enables fast unit testing (pytest) and wheel (.whl) deployment.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timedelta, timezone

# H3 Resolution 7 (~5.16 km^2 cell area) balances partition pruning with low polygon explosion factor at 50M scale
H3_RESOLUTION: int = 7

SEVERITY_MULTIPLIERS: dict[str, float] = {
    "Extreme": 1.35,
    "Severe": 1.00,
    "Moderate": 0.60,
}

US_METRO_HUBS: list[dict[str, object]] = [
    {"metro": "Dallas-Fort Worth", "state": "TX", "county": "Collin", "city": "Plano", "zip": "75024", "lat": 33.0798, "lon": -96.8086},
    {"metro": "Dallas-Fort Worth", "state": "TX", "county": "Dallas", "city": "Irving", "zip": "75039", "lat": 32.8684, "lon": -96.9389},
    {"metro": "Dallas-Fort Worth", "state": "TX", "county": "Tarrant", "city": "Arlington", "zip": "76011", "lat": 32.7568, "lon": -97.0936},
    {"metro": "Houston Metro", "state": "TX", "county": "Harris", "city": "Houston", "zip": "77002", "lat": 29.7604, "lon": -95.3698},
    {"metro": "Houston Metro", "state": "TX", "county": "Fort Bend", "city": "Sugar Land", "zip": "77479", "lat": 29.5984, "lon": -95.6226},
    {"metro": "Oklahoma City", "state": "OK", "county": "Oklahoma", "city": "Oklahoma City", "zip": "73102", "lat": 35.4676, "lon": -97.5164},
    {"metro": "Oklahoma City", "state": "OK", "county": "Cleveland", "city": "Norman", "zip": "73069", "lat": 35.2226, "lon": -97.4395},
    {"metro": "South Florida", "state": "FL", "county": "Miami-Dade", "city": "Miami", "zip": "33131", "lat": 25.7617, "lon": -80.1918},
    {"metro": "South Florida", "state": "FL", "county": "Broward", "city": "Fort Lauderdale", "zip": "33301", "lat": 26.1224, "lon": -80.1373},
    {"metro": "Tampa Bay", "state": "FL", "county": "Hillsborough", "city": "Tampa", "zip": "33602", "lat": 27.9506, "lon": -82.4572},
    {"metro": "Front Range", "state": "CO", "county": "Denver", "city": "Denver", "zip": "80202", "lat": 39.7392, "lon": -104.9903},
    {"metro": "Central Plains", "state": "KS", "county": "Sedgwick", "city": "Wichita", "zip": "67202", "lat": 37.6872, "lon": -97.3301},
]


def classify_noaa_peril(event_name: str) -> str:
    """Maps raw NOAA/NWS event titles to canonical insurance catastrophe perils."""
    ev = (event_name or "").lower()
    if "tornado" in ev:
        return "Tornado"
    if "hurricane" in ev or "tropical" in ev or "typhoon" in ev:
        return "Hurricane"
    if "flood" in ev:
        return "Flash Flood"
    if "hail" in ev or "thunderstorm" in ev:
        return "Hail"
    return "Severe Wind"


def compute_base_vulnerability(policy_type: str, asset_detail: str) -> float:
    """Returns structural damage vulnerability factor in [0.0, 1.0] based on roof/garaging profile."""
    detail = asset_detail or ""
    if policy_type == "Personal Auto":
        if "Garage" in detail:
            return 0.03
        if "Carport" in detail:
            return 0.09
        return 0.22
    if policy_type == "Homeowners":
        if "12yr" in detail:
            return 0.14
        if "Metal" in detail:
            return 0.04
        return 0.08
    raise ValueError(f"Unsupported policy_type: {policy_type}")


def calculate_expected_net_claim(
    insured_value: float,
    deductible: float,
    base_vulnerability: float,
    severity: str,
) -> float:
    """Computes expected net carrier payout after applying severity multiplier and policy deductible."""
    if insured_value <= 0 or deductible < 0 or deductible >= insured_value:
        raise ValueError("Invalid financial parameters: require insured_value > deductible >= 0")
    mult = SEVERITY_MULTIPLIERS.get(severity, 0.60)
    gross_loss = insured_value * base_vulnerability * mult
    return round(max(0.0, gross_loss - deductible), 2)


def recommend_mobile_adjusters(claimable_policy_count: int, capacity_per_adjuster: int = 45) -> int:
    """Pre-positions 1 mobile catastrophe adjuster per 45 expected claimable exposures (min 1 if any risk)."""
    if claimable_policy_count <= 0:
        return 0
    return max(1, math.ceil(claimable_policy_count / float(capacity_per_adjuster)))


def build_box_polygon_geojson(
    center_lon: float,
    center_lat: float,
    d_lon: float = 0.20,
    d_lat: float = 0.16,
) -> str:
    """Builds a closed WGS84 GeoJSON Polygon string around a storm epicenter."""
    ring = [
        [round(center_lon - d_lon, 5), round(center_lat - d_lat, 5)],
        [round(center_lon + d_lon, 5), round(center_lat - d_lat, 5)],
        [round(center_lon + d_lon, 5), round(center_lat + d_lat, 5)],
        [round(center_lon - d_lon, 5), round(center_lat + d_lat, 5)],
        [round(center_lon - d_lon, 5), round(center_lat - d_lat, 5)],
    ]
    return json.dumps({"type": "Polygon", "coordinates": [ring]})


def get_replay_storm_alerts(now: datetime | None = None, include_corrupt_record: bool = True) -> list[dict[str, object]]:
    """
    Returns realistic multi-state severe weather GeoJSON storm polygons plus an optional malformed
    alert record to verify Silver Dead-Letter Quarantine routing.
    """
    ts = now or datetime.now(timezone.utc)
    eff = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    exp = (ts + timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%SZ")
    alerts: list[dict[str, object]] = [
        {
            "alert_id": "NWS-DFW-HAIL-20261230-01",
            "source": "NOAA_NWS_REPLAY",
            "event_type": "Severe Thunderstorm Warning (Destructive Hail)",
            "peril": "Hail",
            "severity": "Extreme",
            "urgency": "Immediate",
            "hail_inches": 2.25,
            "wind_gust_mph": 72.0,
            "headline": "2.25-inch hen-egg hail and 72 mph gusts moving east across Collin & Dallas Counties",
            "area_desc": "Collin, TX; Dallas, TX",
            "effective_utc": eff,
            "expires_utc": exp,
            "geometry_geojson": build_box_polygon_geojson(-96.82, 33.05, 0.22, 0.18),
        },
        {
            "alert_id": "NWS-HOU-FLOOD-20261230-02",
            "source": "NOAA_NWS_REPLAY",
            "event_type": "Flash Flood Emergency",
            "peril": "Flash Flood",
            "severity": "Severe",
            "urgency": "Immediate",
            "hail_inches": 0.0,
            "wind_gust_mph": 45.0,
            "headline": "4 to 6 inches of rapid rainfall causing flash flooding across Harris & Fort Bend Counties",
            "area_desc": "Harris, TX; Fort Bend, TX",
            "effective_utc": eff,
            "expires_utc": exp,
            "geometry_geojson": build_box_polygon_geojson(-95.38, 29.74, 0.24, 0.20),
        },
        {
            "alert_id": "NWS-OKC-TOR-20261230-03",
            "source": "NOAA_NWS_REPLAY",
            "event_type": "Tornado Warning",
            "peril": "Tornado",
            "severity": "Extreme",
            "urgency": "Immediate",
            "hail_inches": 1.75,
            "wind_gust_mph": 115.0,
            "headline": "Confirmed large supercell capable of tornado and 1.75-inch hail near Norman & Oklahoma City",
            "area_desc": "Cleveland, OK; Oklahoma, OK",
            "effective_utc": eff,
            "expires_utc": exp,
            "geometry_geojson": build_box_polygon_geojson(-97.47, 35.34, 0.20, 0.20),
        },
        {
            "alert_id": "NWS-MIA-HUR-20261230-04",
            "source": "NOAA_NWS_REPLAY",
            "event_type": "Hurricane Wind & Storm Surge Warning",
            "peril": "Hurricane",
            "severity": "Extreme",
            "urgency": "Expected",
            "hail_inches": 0.0,
            "wind_gust_mph": 110.0,
            "headline": "Major hurricane eyewall gusts of 110 mph and coastal storm surge approaching Miami-Dade",
            "area_desc": "Miami-Dade, FL; Broward, FL",
            "effective_utc": eff,
            "expires_utc": exp,
            "geometry_geojson": build_box_polygon_geojson(-80.18, 25.85, 0.22, 0.25),
        },
    ]
    if include_corrupt_record:
        # Deliberate malformed GeoJSON & inverted expiry window to prove Dead-Letter Quarantine works
        alerts.append({
            "alert_id": "NWS-CORRUPT-GEOM-99",
            "source": "NOAA_NWS_REPLAY",
            "event_type": "Corrupt Sensor Alert",
            "peril": "Hail",
            "severity": "Severe",
            "urgency": "Immediate",
            "hail_inches": 1.5,
            "wind_gust_mph": 60.0,
            "headline": "Malformed upstream polygon test record",
            "area_desc": "Test County",
            "effective_utc": exp,
            "expires_utc": eff,
            "geometry_geojson": '{"type": "Polygon", "coordinates": "INVALID_COORDS"}',
        })
    return alerts


def build_alert_message_sql_expr() -> str:
    """Returns Reusable Spark SQL CASE expression for personalized policyholder SMS/Email advisories."""
    return """
    CASE
      WHEN peril = 'Hail' AND policy_type = 'Personal Auto' THEN
        CONCAT('URGENT WEATHER ALERT: ', hail_inches, '-inch hail & ', CAST(wind_gust_mph AS INT),
               ' mph winds forecasted in ', city, ', ', state, '. Move your insured vehicle (', asset_detail,
               ') into a covered garage immediately to prevent hail damage.')
      WHEN peril = 'Hail' AND policy_type = 'Homeowners' THEN
        CONCAT('SEVERE HAIL WARNING: ', hail_inches, '-inch hail forecasted in ', city, ', ', state,
               '. Close storm shutters, secure patio furniture, and stay away from skylights.')
      WHEN peril = 'Flash Flood' THEN
        CONCAT('FLASH FLOOD EMERGENCY in ', city, ', ', state, ': Move vehicles to higher ground, ',
               'elevate ground-floor valuables, and avoid flooded roadways.')
      WHEN peril = 'Tornado' THEN
        CONCAT('TORNADO WARNING for ', city, ', ', state, ' (gusts up to ', CAST(wind_gust_mph AS INT),
               ' mph): Seek shelter in an interior room immediately; move vehicles indoors if safe.')
      ELSE
        CONCAT('HURRICANE / SEVERE WIND WARNING for ', city, ', ', state, ' (', CAST(wind_gust_mph AS INT),
               ' mph gusts): Secure roof/shutters, unplug sensitive electronics, and follow local evacuation guidance.')
    END
    """
