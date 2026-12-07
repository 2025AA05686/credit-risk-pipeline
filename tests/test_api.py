"""FastAPI and Prefect built-in API adapter tests."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

import pandas as pd
from fastapi.testclient import TestClient

import api
from prefect_api import PrefectApiAdapter, PrefectUnavailableError

DEPLOYMENT_ID = UUID("11111111-1111-1111-1111-111111111111")
FLOW_ID = UUID("22222222-2222-2222-2222-222222222222")

FAKE_DETAILS = {
    "retrieved_at": "2026-12-07T17:00:00+00:00",
    "prefect_api": {"url": "http://prefect.test/api", "is_cloud": False},
    "flow": {
        "source": "PrefectClient.read_flow -> GET /flows/{id}",
        "id": str(FLOW_ID),
        "name": "credit-risk-data-pipeline",
    },
    "deployment": {
        "source": "PrefectClient.read_deployment_by_name -> GET /deployments/name/{flow}/{dep}",
        "id": str(DEPLOYMENT_ID),
        "name": "credit-risk-every-2-min",
        "concurrency_limit": 1,
        "schedules": [{"interval_seconds": 120.0, "active": True}],
    },
    "latest_flow_run": {
        "source": "PrefectClient.read_flow_runs -> POST /flow_runs/filter",
        "state_name": "Completed",
    },
    "work_pool": {
        "source": "PrefectClient.read_work_pool -> GET /work_pools/{name}",
        "name": "credit-risk-process-pool",
        "workers": [{"name": "worker-1", "status": "ONLINE"}],
    },
}


class _FakeProvider:
    def __init__(self, error: Exception | None = None):
        self.error = error

    async def get_application_details(self):
        if self.error:
            raise self.error
        return FAKE_DETAILS


class ApiEndpointTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.output_dir = Path(self.temp.name) / "outputs"
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.app = api.create_app()
        self.app.dependency_overrides[api.get_output_dir] = lambda: self.output_dir

    def test_health(self):
        client = TestClient(self.app)
        resp = client.get("/api/v1/health")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["status"], "ok")
        self.assertFalse(body["pipeline_summary_available"])

    def test_pipeline_and_eda_return_404_before_run(self):
        client = TestClient(self.app)
        self.assertEqual(client.get("/api/v1/pipeline/latest").status_code, 404)
        self.assertEqual(client.get("/api/v1/eda/summary").status_code, 404)

    def test_pipeline_and_eda_return_200_when_outputs_exist(self):
        (self.output_dir / "pipeline_summary.json").write_text(
            json.dumps(
                {
                    "status": "success",
                    "flow_name": "credit-risk-data-pipeline",
                    "rows_raw": 32581,
                    "rows_clean": 32416,
                    "columns": 12,
                    "missing_after_cleaning": 0,
                    "scaled_features": 7,
                }
            ),
            encoding="utf-8",
        )
        eda_dir = self.output_dir / "eda"
        eda_dir.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {
                "feature": ["person_age", "loan_status"],
                "person_age": [1.0, -0.02],
                "loan_status": [-0.02, 1.0],
            }
        ).to_csv(eda_dir / "correlation.csv", index=False)
        pd.DataFrame({"feature": ["loan_percent_income"], "importance": [0.3]}).to_csv(
            eda_dir / "feature_importance.csv", index=False
        )
        pd.DataFrame({"feature": ["loan_grade"], "encoding": ["A=0..G=6"]}).to_csv(
            eda_dir / "encoding.csv", index=False
        )
        (eda_dir / "interpretations.txt").write_text("Summary text", encoding="utf-8")

        client = TestClient(self.app)
        latest = client.get("/api/v1/pipeline/latest")
        self.assertEqual(latest.status_code, 200)
        self.assertEqual(latest.json()["rows_clean"], 32416)

        eda = client.get("/api/v1/eda/summary")
        self.assertEqual(eda.status_code, 200)
        self.assertIn("person_age", eda.json()["top_correlations_with_target"])

    def test_application_details_200_with_mocked_prefect(self):
        self.app.dependency_overrides[api.get_prefect_provider] = lambda: _FakeProvider()
        resp = TestClient(self.app).get("/api/v1/application-details")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["flow"]["name"], "credit-risk-data-pipeline")
        self.assertEqual(body["deployment"]["schedules"][0]["interval_seconds"], 120.0)
        self.assertEqual(body["latest_flow_run"]["state_name"], "Completed")
        self.assertEqual(body["work_pool"]["name"], "credit-risk-process-pool")

    def test_application_details_503_when_unreachable(self):
        err = PrefectUnavailableError("refused", reason="unreachable", api_url="http://127.0.0.1:4200/api")
        self.app.dependency_overrides[api.get_prefect_provider] = lambda: _FakeProvider(err)
        resp = TestClient(self.app).get("/api/v1/application-details")
        self.assertEqual(resp.status_code, 503)
        self.assertEqual(resp.json()["reason"], "unreachable")

    def test_application_details_503_when_unconfigured(self):
        with patch.dict(os.environ, {}, clear=True):
            resp = TestClient(self.app).get("/api/v1/application-details")
        self.assertEqual(resp.status_code, 503)
        self.assertEqual(resp.json()["reason"], "not_configured")


class _FakePrefectClient:
    def __init__(self, healthy: bool = True):
        self.healthy = healthy

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def api_healthcheck(self):
        return None if self.healthy else ConnectionError("down")

    async def read_deployment_by_name(self, name):
        assert name == "credit-risk-data-pipeline/credit-risk-every-2-min"
        sched = SimpleNamespace(interval=timedelta(seconds=120), anchor_date=None, timezone="UTC")
        return SimpleNamespace(
            id=DEPLOYMENT_ID,
            flow_id=FLOW_ID,
            name="credit-risk-every-2-min",
            entrypoint="pipeline.py:credit_risk_pipeline",
            paused=False,
            status="READY",
            concurrency_limit=1,
            global_concurrency_limit=None,
            work_pool_name="credit-risk-process-pool",
            work_queue_name="default",
            schedules=[SimpleNamespace(id="s-1", active=True, schedule=sched)],
            updated=None,
        )

    async def read_flow(self, flow_id):
        return SimpleNamespace(id=flow_id, name="credit-risk-data-pipeline", created=None, tags=[])

    async def read_flow_runs(self, **kwargs):
        return [
            SimpleNamespace(
                id="r-1",
                name="quiet-otter",
                state_type=SimpleNamespace(value="COMPLETED"),
                state_name="Completed",
                expected_start_time=None,
                start_time=datetime(2026, 12, 7, 17, 0, 0),
                end_time=datetime(2026, 12, 7, 17, 0, 8),
                total_run_time=timedelta(seconds=8),
            )
        ]

    async def read_work_pool(self, name):
        return SimpleNamespace(
            id="wp-1",
            name=name,
            type="process",
            status="READY",
            is_paused=False,
            concurrency_limit=None,
        )

    async def read_workers_for_work_pool(self, name, limit=None):
        return [SimpleNamespace(name="worker-1", status="ONLINE", last_heartbeat_time=None)]


class PrefectAdapterTests(unittest.IsolatedAsyncioTestCase):
    async def test_adapter_maps_four_plus_details(self):
        adapter = PrefectApiAdapter(
            api_url="http://prefect.test/api",
            client_factory=lambda url, key: _FakePrefectClient(healthy=True),
        )
        details = await adapter.get_application_details()
        self.assertEqual(details["flow"]["name"], "credit-risk-data-pipeline")
        self.assertEqual(details["deployment"]["concurrency_limit"], 1)
        self.assertEqual(details["deployment"]["schedules"][0]["interval_seconds"], 120.0)
        self.assertEqual(details["latest_flow_run"]["name"], "quiet-otter")
        self.assertEqual(details["work_pool"]["workers"][0]["name"], "worker-1")

    async def test_adapter_raises_when_unhealthy(self):
        adapter = PrefectApiAdapter(
            api_url="http://prefect.test/api",
            client_factory=lambda url, key: _FakePrefectClient(healthy=False),
        )
        with self.assertRaises(PrefectUnavailableError) as ctx:
            await adapter.get_application_details()
        self.assertEqual(ctx.exception.reason, "unreachable")


if __name__ == "__main__":
    unittest.main()
