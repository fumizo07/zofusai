"""Isolated API checks using synthetic data only."""
import os
import unittest
from datetime import datetime, timedelta

os.environ.setdefault("DATABASE_URL", "sqlite://")
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from db import get_db
from models import KBPerson, KBSetting
from routers.kb_parts.shifts import JST, router


class TestShifts(unittest.TestCase):
    def setUp(self):
        engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
        self.addCleanup(engine.dispose)
        for model in (KBPerson, KBSetting):
            model.__table__.create(engine)
        self.session = sessionmaker(bind=engine)
        with self.session() as db:
            db.add(KBPerson(id=1, store_id=1, name="fixture", url="https://example.invalid/a"))
            db.commit()

        def local_db():
            with self.session() as db:
                yield db

        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_db] = local_db
        self.client = TestClient(app, headers={"origin": "http://testserver", "X-KB-CSRF": "test"})
        self.addCleanup(self.client.close)
        self.client.cookies.set("kb_csrf", "test")

    def post(self, **change):
        return self.client.post("/kb/api/shifts/1", json=change)

    def read(self):
        return self.client.get("/kb/api/shifts?ids=1,2").json()[0]

    def test_missing_schedule_is_not_an_empty_week(self):
        rev = self.post(enabled=True).json()["revision"]
        first = self.post(revision=rev, missing="S02").json()
        self.assertIsNone(first["checked"])
        self.assertIsNone(first["week"])
        self.assertEqual(first["attempt"]["code"], "S02")
        self.assertEqual(datetime.fromisoformat(first["attempt"]["at"]).tzinfo, JST)
        self.assertEqual(self.read(), first)
        self.assertEqual(self.post(revision=rev, missing="S01").status_code, 409)
        rev = first["revision"]
        for extra in (dict(week=[]), dict(empty=True), dict(enabled=False), dict(start="x")):
            self.assertEqual(self.post(revision=rev, missing="S02", **extra).status_code, 422)
        self.assertEqual(self.post(revision=rev, missing="S03").status_code, 422)
        self.assertEqual(self.read(), first)
        self.post(enabled=False)
        self.assertEqual(self.post(revision=rev, missing="S02").status_code, 409)

    def test_missing_preserves_previous_success_and_is_cleared_on_success(self):
        rev = self.post(enabled=True).json()["revision"]
        day = (datetime.now(JST) + timedelta(days=1)).strftime("%Y-%m-%d")
        for week in ([dict(start=day+"T10:00", end=day+"T12:00")], []):
            saved = self.post(revision=rev, week=week, empty=not week).json()
            self.assertIsNone(saved["attempt"])
            for code in ("S01", "S02"):
                result = self.post(revision=saved["revision"], missing=code).json()
                self.assertEqual(result, self.read())
                self.assertEqual(result["attempt"]["code"], code)
                for key in ("checked", "week", "start", "end"):
                    self.assertEqual(result[key], saved[key])
                saved = result
            rev = saved["revision"]

    def test_shared_result_and_opt_out(self):
        self.assertFalse(self.read()["enabled"])
        rev = self.post(enabled=True).json()["revision"]
        tomorrow = datetime.now(JST) + timedelta(days=1)
        change = dict(revision=rev, start=tomorrow.strftime("%Y-%m-%dT22:00"),
                      end=(tomorrow + timedelta(days=1)).strftime("%Y-%m-%dT02:00"))
        saved = self.post(**change).json()
        self.assertTrue(saved["checked"])
        self.assertEqual(self.read(), saved)
        self.assertEqual(self.post(**change).status_code, 409)
        change["revision"] = saved["revision"]
        self.assertEqual(self.post(revision=saved["revision"], start="bad").status_code, 422)
        self.assertEqual(self.read(), saved)
        self.assertFalse(self.post(enabled=False).json()["enabled"])
        self.post(enabled=True)
        self.assertEqual(self.post(**change).status_code, 409)
        self.assertIsNone(self.read()["start"])

    def test_scope(self):
        self.assertEqual(self.client.get("/kb/api/shifts?ids=abc").status_code, 400)
        self.post(enabled=True)
        with self.session() as db:
            db.get(KBPerson, 1).url = "https://example.invalid/b"
            db.commit()
        self.assertFalse(self.read()["enabled"])
        self.client.cookies.clear()
        self.assertEqual(self.post(enabled=True).status_code, 403)

    def test_week_active_and_confirmed_empty(self):
        rev = self.post(enabled=True).json()["revision"]
        now = datetime.now(JST)
        def interval(a, b):
            return {"start": a.strftime("%Y-%m-%dT%H:%M"), "end": b.strftime("%Y-%m-%dT%H:%M")}
        active = interval(now - timedelta(hours=1), now + timedelta(hours=1))
        future = interval(now + timedelta(days=2), now + timedelta(days=2, hours=2))
        saved = self.post(revision=rev, week=[future, active, active]).json()
        self.assertEqual(saved, self.read())
        self.assertEqual(len(saved["week"]), 2)
        self.assertTrue(saved["start"].startswith(active["start"]))
        rev = saved["revision"]
        self.assertEqual(self.post(revision=rev, week=[]).status_code, 422)
        self.assertEqual(self.post(revision=rev, week=[future], empty=True).status_code, 422)
        self.assertEqual(self.read(), saved)
        empty = self.post(revision=rev, week=[], empty=True).json()
        self.assertTrue(empty["enabled"])
        self.assertTrue(empty["checked"])
        self.assertIsNone(empty["start"])
        self.assertEqual(empty["week"], [])
        self.assertEqual(self.read(), empty)
        self.assertEqual(self.post(revision=rev, week=[future]).status_code, 409)

    def test_week_boundaries(self):
        rev = self.post(enabled=True).json()["revision"]
        now = datetime.now(JST)
        for delta in (-2, 7):
            date = (now + timedelta(days=delta)).date().isoformat()
            week = [{"start": date+"T12:00", "end": date+"T13:00"}]
            self.assertEqual(self.post(revision=rev, week=week).status_code, 422)
        self.assertIsNone(self.read()["checked"])
