"""Unit tests validating domain logic, financial DQ rules, and storm polygon GeoJSON structure."""
import json
import unittest
from datetime import datetime, timezone

from cat_warning.domain import (
    build_box_polygon_geojson,
    calculate_expected_net_claim,
    classify_noaa_peril,
    compute_base_vulnerability,
    get_replay_storm_alerts,
    recommend_mobile_adjusters,
)


class TestCatWarningDomain(unittest.TestCase):
    def test_classify_noaa_peril(self) -> None:
        self.assertEqual(classify_noaa_peril("Severe Thunderstorm Warning"), "Hail")
        self.assertEqual(classify_noaa_peril("Flash Flood Emergency"), "Flash Flood")
        self.assertEqual(classify_noaa_peril("Tornado Warning"), "Tornado")
        self.assertEqual(classify_noaa_peril("Hurricane Wind Warning"), "Hurricane")
        self.assertEqual(classify_noaa_peril("High Wind Watch"), "Severe Wind")

    def test_compute_base_vulnerability(self) -> None:
        self.assertEqual(compute_base_vulnerability("Personal Auto", "2022 Tesla Model Y (Garage)"), 0.03)
        self.assertEqual(compute_base_vulnerability("Personal Auto", "2024 Ford F-150 (Driveway)"), 0.22)
        self.assertEqual(compute_base_vulnerability("Homeowners", "Asphalt Shingle (12yr)"), 0.14)
        self.assertEqual(compute_base_vulnerability("Homeowners", "Metal Roof"), 0.04)
        with self.assertRaises(ValueError):
            compute_base_vulnerability("Commercial Marine", "Container")

    def test_calculate_expected_net_claim_and_deductible_floor(self) -> None:
        # 500,000 * 0.14 * 1.35 (Extreme) - 2,500 = 94,500 - 2,500 = 92,000.0
        claim = calculate_expected_net_claim(500000.0, 2500.0, 0.14, "Extreme")
        self.assertEqual(claim, 92000.0)

        # Garage-kept vehicle where deductible exceeds minor expected damage -> clamped to 0.0
        zero_claim = calculate_expected_net_claim(20000.0, 1000.0, 0.03, "Moderate")
        self.assertEqual(zero_claim, 0.0)

        # Invalid financial invariants must raise ValueError
        with self.assertRaises(ValueError):
            calculate_expected_net_claim(-100.0, 500.0, 0.10, "Severe")
        with self.assertRaises(ValueError):
            calculate_expected_net_claim(10000.0, 15000.0, 0.10, "Severe")

    def test_recommend_mobile_adjusters(self) -> None:
        self.assertEqual(recommend_mobile_adjusters(0), 0)
        self.assertEqual(recommend_mobile_adjusters(1), 1)
        self.assertEqual(recommend_mobile_adjusters(45), 1)
        self.assertEqual(recommend_mobile_adjusters(46), 2)
        self.assertEqual(recommend_mobile_adjusters(450), 10)

    def test_geojson_polygon_is_closed_wgs84_ring(self) -> None:
        raw = build_box_polygon_geojson(-96.82, 33.05, 0.2, 0.15)
        parsed = json.loads(raw)
        self.assertEqual(parsed["type"], "Polygon")
        ring = parsed["coordinates"][0]
        self.assertEqual(len(ring), 5)
        self.assertEqual(ring[0], ring[-1])

    def test_replay_storm_alerts_includes_quarantine_probe(self) -> None:
        fixed_now = datetime(2026, 12, 30, 20, 0, tzinfo=timezone.utc)
        alerts_with_probe = get_replay_storm_alerts(now=fixed_now, include_corrupt_record=True)
        alerts_clean = get_replay_storm_alerts(now=fixed_now, include_corrupt_record=False)
        self.assertEqual(len(alerts_with_probe), 5)
        self.assertEqual(len(alerts_clean), 4)
        self.assertEqual(alerts_with_probe[-1]["alert_id"], "NWS-CORRUPT-GEOM-99")


if __name__ == "__main__":
    unittest.main()
