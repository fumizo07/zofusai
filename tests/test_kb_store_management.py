"""Store operations in an isolated, synthetic KB."""
import os
import unittest
from unittest.mock import patch

os.environ.setdefault("DATABASE_URL", "sqlite://")
from fastapi import FastAPI
from fastapi.testclient import TestClient
from jinja2 import ChoiceLoader, DictLoader
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app_context import templates
from db import get_db
from models import KBRegion, KBStore, KBPerson, KBVisit, KBPriceTemplate
from routers.kb_parts.pages import router, _store_revision


class StoreManagement(unittest.TestCase):
    def setUp(self):
        engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
        self.addCleanup(engine.dispose)
        for model in (KBRegion, KBStore, KBPerson, KBVisit, KBPriceTemplate):
            model.__table__.create(engine)
        self.session = sessionmaker(bind=engine)
        with self.session() as db:
            db.add_all([KBRegion(id=1, name="Old"), KBRegion(id=2, name="New"),
                        KBStore(id=1, region_id=1, name="Example", memo="test")])
            db.commit()
            self.rev = _store_revision(db.get(KBStore, 1))

        def isolated():
            with self.session() as db:
                yield db

        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_db] = isolated
        self.client = TestClient(app, headers={"origin": "http://testserver"}, follow_redirects=False)
        self.addCleanup(self.client.close)

    def post(self, **fields):
        return self.client.post("/kb/store/1/manage", data={"revision": self.rev, **fields}).headers["location"]

    def test_move_keeps_records_and_updates_search(self):
        with self.session() as db:
            db.add_all([KBPerson(id=1, name="Example", store_id=1),
                        KBVisit(id=1, person_id=1, memo="history")])
            db.commit()
        self.assertIn("occupied", self.post(action="delete", confirm_empty="yes"))
        self.assertIn("moved", self.post(action="move", region_id=2))
        self.assertIn("stale", self.post(action="delete", confirm_empty="yes"))
        with self.session() as db:
            store = db.get(KBStore, 1)
            self.assertEqual((store.region_id, store.memo), (2, "test"))
            person = db.get(KBPerson, 1)
            self.assertEqual(person.store_id, 1)
            self.assertIn("new", person.search_norm.lower())
            self.assertNotIn("old", person.search_norm.lower())
            self.assertEqual(db.get(KBVisit, 1).memo, "history")

    def test_duplicate_invalid_region_and_templates(self):
        with self.session() as db:
            db.add_all([KBStore(id=2, region_id=2, name="Example"),
                        KBPriceTemplate(store_id=1, name="fixture", items=[])])
            db.commit()
        self.assertIn("dup", self.post(action="move", region_id=2))
        self.assertIn("invalid", self.post(action="move", region_id=3))
        self.assertIn("prices", self.post(action="delete", confirm_empty="yes"))

    def test_confirm_empty_and_origin(self):
        self.assertIn("invalid", self.post(action="delete"))
        self.assertEqual(self.client.post("/kb/store/1/manage",
            headers={"origin": "http://testserver.invalid"},
            data={"revision": self.rev, "action": "delete", "confirm_empty": "yes"}).status_code, 403)
        self.assertEqual(self.post(action="delete", confirm_empty="yes"), "/kb?store_delete=done")
        with self.session() as db:
            self.assertIsNone(db.get(KBStore, 1))
            self.assertIsNotNone(db.get(KBRegion, 1))

    def test_filtered_list_is_not_empty_store(self):
        layout = DictLoader({"_header.html": "", "_footer.html": ""})
        with patch.object(templates.env, "loader", ChoiceLoader([layout, templates.env.loader])), \
                patch("routers.kb_parts.pages.diary_state_enabled", return_value=False):
            page = self.client.get("/kb/store/1").text
            self.assertIn("空店舗を削除", page)
            self.assertIn(self.rev, page)
            self.assertIn("登録地域を変更", page)
            with self.session() as db:
                db.add(KBPerson(name="Example", store_id=1))
                db.commit()
            self.assertNotIn("空店舗を削除", self.client.get("/kb/store/1?rating_min=5").text)
