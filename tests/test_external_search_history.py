"""Isolated SQLite tests. Never connect to the configured production database."""
import os
import unittest
from unittest.mock import patch
# Force an isolated URL before importing application DB/model modules.
os.environ["DATABASE_URL"] = "sqlite://"
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from models import ExternalSearchHistory
from external_search_history import _touch_external_history, _build_recent_external_searches, record_device_search_history


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        ExternalSearchHistory.__table__.create(self.engine)
        self.sessions = sessionmaker(bind=self.engine)

    def tearDown(self):
        self.engine.dispose()

    def test_shared_upsert_and_display(self):
        with self.sessions() as db:
            _touch_external_history(db, "7", "all", "103", "5922", "fixture")
        with patch("external_search_history.SessionLocal", self.sessions):
            result = record_device_search_history("7", "all", "103", "5922", "fixture")
        self.assertTrue(result["history_saved"])
        self.assertEqual(len(result["history"]), 1)
        self.assertEqual(result["history"][0]["keyword"], "fixture")
        with self.sessions() as db:
            row = db.query(ExternalSearchHistory).one()
            self.assertEqual(row.hit_count, 2)
            self.assertEqual(_build_recent_external_searches(db, 30), result["history"])

    def test_existing_cap_and_latest_order(self):
        with self.sessions() as db:
            for i in range(101):
                _touch_external_history(db, "7", "all", "103", "5922", f"fixture-{i:03}", raise_on_error=True)
            self.assertEqual(db.query(ExternalSearchHistory).count(), 100)
            self.assertEqual(_build_recent_external_searches(db, 30)[0]["keyword"], "fixture-100")
            self.assertEqual(len(_build_recent_external_searches(db, 30)), 30)
            self.assertIsNone(db.query(ExternalSearchHistory).filter_by(keyword="fixture-000").one_or_none())


if __name__ == "__main__":
    unittest.main()
