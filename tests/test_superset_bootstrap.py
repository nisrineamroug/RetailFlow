import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "superset"))

import bootstrap_dashboard as bootstrap  # noqa: E402


class SupersetBootstrapTests(unittest.TestCase):
    def test_every_chart_uses_a_managed_dataset(self):
        for spec in bootstrap.chart_specs():
            self.assertIn(spec["dataset"], bootstrap.DATASETS, spec["key"])

    def test_chart_keys_and_titles_are_unique(self):
        specs = bootstrap.chart_specs()
        self.assertEqual(len({spec["key"] for spec in specs}), len(specs))
        self.assertEqual(len({spec["title"] for spec in specs}), len(specs))

    def test_layout_places_every_chart_once_within_grid_width(self):
        specs = bootstrap.chart_specs()
        chart_ids = {spec["key"]: index + 100 for index, spec in enumerate(specs)}
        layout = bootstrap.dashboard_layout(chart_ids)
        placed = sorted(
            component["meta"]["chartId"]
            for component in layout.values()
            if isinstance(component, dict) and component.get("type") == "CHART"
        )
        self.assertEqual(placed, sorted(chart_ids.values()))
        for row_id in layout["GRID_ID"]["children"]:
            width = sum(layout[child]["meta"]["width"] for child in layout[row_id]["children"])
            self.assertLessEqual(width, 12, row_id)

    def test_proposal_kpis_are_covered(self):
        keys = {spec["key"] for spec in bootstrap.chart_specs()}
        # Proposal section 4: stockout rate, 7-day revenue, top 10, RMSE/MAE.
        for required in ("kpi_stockout_rate", "kpi_revenue", "top10_forecast", "model_quality"):
            self.assertIn(required, keys)

    def test_rison_strings_are_escaped(self):
        self.assertEqual(bootstrap.rison_string("it's!"), "'it!'s!!'")

    def test_database_uri_escapes_credentials(self):
        import os

        previous = dict(os.environ)
        try:
            os.environ["ANALYTICS_READONLY_USER"] = "reader"
            os.environ["ANALYTICS_READONLY_PASSWORD"] = "p@ss/word"
            os.environ["POSTGRES_DB"] = "retailflow"
            self.assertEqual(
                bootstrap.analytics_uri(),
                "postgresql+psycopg2://reader:p%40ss%2Fword@postgres:5432/retailflow",
            )
        finally:
            os.environ.clear()
            os.environ.update(previous)


if __name__ == "__main__":
    unittest.main()
