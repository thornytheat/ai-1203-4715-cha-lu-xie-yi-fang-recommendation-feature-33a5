from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
from typing import Any
from urllib.parse import parse_qs, urlparse

from hotel_corporate_features.pipeline import CorporateHotelRecommendationPipeline

API_ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness check with WAL and codec hash status"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {"method": "POST", "path": "/api/v1/policies/validate", "summary": "Validate travel policy windows and overlaps"},
    {"method": "POST", "path": "/api/v1/features/store", "summary": "Upsert v1/v2 hotel room features into WAL vault"},
    {"method": "POST", "path": "/api/v1/recommendations/rank", "summary": "Run full 7-module corporate hotel recommendation"},
    {"method": "GET", "path": "/api/v1/audit/records", "summary": "Query persisted booking feature audit ledger"},
    {"method": "POST", "path": "/api/v1/audit/export", "summary": "Atomically export audit snapshot JSON"},
    {"method": "POST", "path": "/api/v1/calibration/samples/ingest", "summary": "Register versioned calibration sample batches with city sharing lineage"},
    {"method": "POST", "path": "/api/v1/calibration/versions/activate", "summary": "Build and/or activate a calibration version (换版)"},
    {"method": "GET", "path": "/api/v1/calibration/snapshot", "summary": "Pin/inspect the current immutable calibration version snapshot"},
    {"method": "POST", "path": "/api/v1/calibration/rollback/plan", "summary": "Judge per-city rollback scope for recalled samples without applying"},
    {"method": "POST", "path": "/api/v1/calibration/withdraw", "summary": "Withdraw shared calibration batches, exclude samples, and apply scoped rollback"},
    {"method": "POST", "path": "/api/v1/calibration/recalibrate", "summary": "Run supplementary city recalibration with last-good recovery on failure"},
    {"method": "GET", "path": "/api/v1/calibration/plans", "summary": "List recorded rollback scope plans"},
    {"method": "GET", "path": "/api/v1/calibration/status", "summary": "Calibration registry status, versions, and serving city artifacts"},
]


class CorporateHotelHTTPServer(ThreadingHTTPServer):
    """Threaded standard-library HTTP server holding pipeline state and lock."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        pipeline: CorporateHotelRecommendationPipeline,
    ) -> None:
        self.pipeline = pipeline
        self.pipeline_lock = threading.RLock()
        super().__init__(server_address, CorporateHotelRequestHandler)


class CorporateHotelRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler for corporate hotel recommendation and audit APIs."""

    server: CorporateHotelHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def _read_json_body(self) -> dict[str, Any]:
        content_length = int(self.headers.get("Content-Length", "0"))
        if content_length <= 0:
            return {}
        raw_bytes = self.rfile.read(content_length)
        parsed = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Request body must be a JSON object")
        return parsed

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        try:
            if route == "/healthz":
                with self.server.pipeline_lock:
                    summary = self.server.pipeline.health_summary()
                self._send_json(HTTPStatus.OK, summary)
                return

            if route == "/routes":
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "service": "hotel_corporate_features",
                        "routes": API_ROUTE_CATALOG,
                    },
                )
                return

            if route == "/api/v1/audit/records":
                request_id = query.get("request_id", [None])[0]
                limit = int(query.get("limit", ["50"])[0])
                with self.server.pipeline_lock:
                    entries = self.server.pipeline.audit_service.list_audit_entries(
                        request_id=request_id,
                        limit=limit,
                    )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "count": len(entries),
                        "records": [entry.to_dict() for entry in entries],
                    },
                )
                return

            if route == "/api/v1/calibration/snapshot":
                with self.server.pipeline_lock:
                    snapshot = self.server.pipeline.calibration_snapshot()
                self._send_json(HTTPStatus.OK, snapshot.to_dict())
                return

            if route == "/api/v1/calibration/status":
                with self.server.pipeline_lock:
                    status = self.server.pipeline.calibration_status()
                self._send_json(HTTPStatus.OK, status)
                return

            if route == "/api/v1/calibration/plans":
                limit = int(query.get("limit", ["50"])[0])
                with self.server.pipeline_lock:
                    plans = self.server.pipeline.calibration_service.list_plans(limit=limit)
                self._send_json(
                    HTTPStatus.OK,
                    {"count": len(plans), "plans": [plan.to_dict() for plan in plans]},
                )
                return

            self._send_json(
                HTTPStatus.NOT_FOUND,
                {"error": "not_found", "path": route},
            )
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)})
        except Exception as exc:
            self._send_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error": "internal_error", "detail": str(exc)},
            )

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path.rstrip("/") or "/"
        try:
            body = self._read_json_body()
            if route == "/api/v1/policies/validate":
                with self.server.pipeline_lock:
                    result = self.server.pipeline.validate_policy_payload(body)
                self._send_json(HTTPStatus.OK, result)
                return

            if route == "/api/v1/features/store":
                raw_records = body.get("records")
                if not isinstance(raw_records, list):
                    raise ValueError("Payload must provide a 'records' list")
                with self.server.pipeline_lock:
                    stored = self.server.pipeline.store_hotel_features(raw_records)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "stored_count": len(stored),
                        "records": [item.to_dict() for item in stored],
                    },
                )
                return

            if route == "/api/v1/recommendations/rank":
                enable_ips = bool(body.get("enable_ips_debias", True))
                with self.server.pipeline_lock:
                    response = self.server.pipeline.run_recommendation(
                        body,
                        enable_ips_debias=enable_ips,
                    )
                self._send_json(HTTPStatus.OK, response.to_dict())
                return

            if route == "/api/v1/audit/export":
                default_out = self.server.pipeline.runtime_config.data_dir / "audit_snapshot.json"
                output_path = Path(body.get("output_path") or default_out)
                request_id = body.get("request_id")
                limit = int(body.get("limit", 500))
                with self.server.pipeline_lock:
                    exported = self.server.pipeline.export_audit_snapshot(
                        output_path=output_path,
                        request_id=request_id,
                        limit=limit,
                    )
                self._send_json(HTTPStatus.OK, exported.to_dict())
                return

            if route == "/api/v1/calibration/samples/ingest":
                with self.server.pipeline_lock:
                    batches = self.server.pipeline.ingest_calibration_samples(body)
                    snapshot = self.server.pipeline.calibration_snapshot()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "registered_count": len(batches),
                        "batches": [batch.to_dict() for batch in batches],
                        "snapshot": snapshot.to_dict(),
                    },
                )
                return

            if route == "/api/v1/calibration/versions/activate":
                version_id = body.get("version_id")
                if not version_id:
                    raise ValueError("Payload must provide 'version_id'")
                with self.server.pipeline_lock:
                    if body.get("build", False):
                        manifest = self.server.pipeline.build_calibration_version(
                            str(version_id),
                            parent_version_id=body.get("parent_version_id"),
                            activate=bool(body.get("activate", True)),
                            note=str(body.get("note", "")),
                        )
                    else:
                        manifest = self.server.pipeline.activate_calibration_version(str(version_id))
                    snapshot = self.server.pipeline.calibration_snapshot()
                self._send_json(
                    HTTPStatus.OK,
                    {"version": manifest.to_dict(), "snapshot": snapshot.to_dict()},
                )
                return

            if route == "/api/v1/calibration/rollback/plan":
                with self.server.pipeline_lock:
                    plan = self.server.pipeline.plan_calibration_rollback(
                        batch_ids=body.get("batch_ids"),
                        sample_ids=body.get("sample_ids"),
                        reason=str(body.get("reason", "dry-run rollback scope assessment")),
                    )
                self._send_json(HTTPStatus.OK, plan.to_dict())
                return

            if route == "/api/v1/calibration/withdraw":
                with self.server.pipeline_lock:
                    for city_code in body.get("inject_recalibration_failure_cities") or []:
                        self.server.pipeline.arm_calibration_recalibration_failure(
                            str(city_code),
                            times=int(body.get("recalibration_failure_times", 1)),
                            message=body.get("recalibration_failure_message"),
                        )
                    batch_ids = body.get("batch_ids") or []
                    sample_ids = body.get("sample_ids") or []
                    if batch_ids:
                        plan = self.server.pipeline.withdraw_calibration_batches(
                            batch_ids,
                            reason=str(body.get("reason", "多城共用校准样本撤回")),
                            apply=bool(body.get("apply", True)),
                        )
                    else:
                        plan = self.server.pipeline.withdraw_calibration_samples(
                            sample_ids,
                            reason=str(body.get("reason", "校准样本撤回")),
                            apply=bool(body.get("apply", True)),
                        )
                    snapshot = self.server.pipeline.calibration_snapshot()
                self._send_json(
                    HTTPStatus.OK,
                    {"rollback_plan": plan.to_dict(), "snapshot": snapshot.to_dict()},
                )
                return

            if route == "/api/v1/calibration/recalibrate":
                with self.server.pipeline_lock:
                    if body.get("inject_failure_city"):
                        self.server.pipeline.arm_calibration_recalibration_failure(
                            str(body["inject_failure_city"]),
                            times=int(body.get("inject_failure_times", 1)),
                            message=body.get("failure_message"),
                        )
                    if body.get("clear_failures", False):
                        self.server.pipeline.clear_calibration_recalibration_failures(
                            body.get("city_code")
                        )
                    results = self.server.pipeline.recalibrate_cities(
                        body.get("city_codes"),
                        raise_on_error=bool(body.get("raise_on_error", False)),
                    )
                    snapshot = self.server.pipeline.calibration_snapshot()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "results": [item.to_dict() for item in results],
                        "snapshot": snapshot.to_dict(),
                    },
                )
                return

            self._send_json(
                HTTPStatus.NOT_FOUND,
                {"error": "not_found", "path": route},
            )
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "bad_request", "detail": str(exc)})
        except Exception as exc:
            self._send_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error": "internal_error", "detail": str(exc)},
            )


def create_http_server(
    pipeline: CorporateHotelRecommendationPipeline,
    *,
    host: str | None = None,
    port: int | None = None,
) -> CorporateHotelHTTPServer:
    bind_host = host if host is not None else pipeline.runtime_config.host
    bind_port = port if port is not None else pipeline.runtime_config.port
    return CorporateHotelHTTPServer((bind_host, bind_port), pipeline)
