import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Annotated
from uuid import UUID

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from starlette.concurrency import run_in_threadpool
from starlette.middleware.trustedhost import TrustedHostMiddleware

from agentinfra.aws.clients import AWSSettings
from agentinfra.aws.runtime import aws_artifacts, aws_state
from agentinfra.config import Settings
from agentinfra.execution.engine import digest, submit
from agentinfra.models import Fixture, Report, Schema, Token
from agentinfra.storage.artifacts import ArtifactError, Artifacts
from agentinfra.storage.lifecycle import Action
from agentinfra.storage.sqlite import SQLite, StateError
from agentinfra.tools.registry import ToolError

BODY_LIMIT = 4096


class Submission(Schema):
    fixture: Fixture


def create_app(directory: Path, settings: AWSSettings | None = None) -> FastAPI:
    settings = settings or AWSSettings()
    emulated = settings.backend != "sqlite"
    app = FastAPI(title="AgentInfra", docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "control"])

    @app.exception_handler(RequestValidationError)
    def invalid_request(_request: Request, _error: RequestValidationError) -> JSONResponse:
        return JSONResponse({"detail": "invalid_request"}, status_code=422)

    @app.exception_handler(StateError)
    def state_error(_request: Request, error: StateError) -> JSONResponse:
        reason = str(error)
        return JSONResponse({"detail": reason}, status_code=404 if reason == "unknown_run" else 409)

    def store_error(_request: Request, _error: Exception) -> JSONResponse:
        return JSONResponse({"detail": "local_storage_error"}, status_code=503)

    for error in (sqlite3.Error, OSError, ToolError, ArtifactError, ClientError, BotoCoreError):
        app.add_exception_handler(error, store_error)

    def reader():
        if emulated:
            return aws_state(settings)
        if not (directory / "state.sqlite3").is_file():
            raise StateError("unknown_run")
        return closing(SQLite(directory, initialize=False))

    def create_run(body: Submission, request_id: str) -> JSONResponse:
        try:
            run_settings = Settings.from_env()
        except ValidationError:
            raise HTTPException(503, "invalid_config") from None
        with aws_state(settings) if emulated else closing(SQLite(directory)) as store:
            run_id, created = submit(store, body.fixture, request_id, run_settings)
        return JSONResponse(
            {"run_id": run_id, "created": created}, status_code=201 if created else 200
        )

    async def bounded_body(request: Request) -> bytes:
        content_length = request.headers.get("content-length")
        if content_length is not None:
            try:
                length = int(content_length)
            except ValueError:
                raise HTTPException(422, "invalid_request") from None
            if length > BODY_LIMIT:
                raise HTTPException(413, "body_limit")
        body = bytearray()
        async for part in request.stream():
            if len(body) + len(part) > BODY_LIMIT:
                raise HTTPException(413, "body_limit")
            body.extend(part)
        return bytes(body)

    @app.post("/runs")
    async def submit_run(
        request: Request,
        request_id: Annotated[Token, Header(alias="Idempotency-Key")],
    ) -> JSONResponse:
        body = await bounded_body(request)
        try:
            payload = Submission.model_validate_json(body)
        except ValidationError:
            raise HTTPException(422, "invalid_request") from None
        return await run_in_threadpool(create_run, payload, request_id)

    def change_run(run_id: str, action: Action, request_key: str | None) -> JSONResponse:
        if not emulated and not (directory / "state.sqlite3").is_file():
            raise StateError("unknown_run")
        with aws_state(settings) if emulated else closing(SQLite(directory)) as store:
            result = store.control(run_id, action, request_key)
        code = 202 if result["changed"] else 200
        return JSONResponse(result, status_code=code)

    @app.post("/runs/{run_id}/{action}")
    async def control_run(
        run_id: UUID,
        action: Action,
        request: Request,
        request_id: Annotated[Token | None, Header(alias="Idempotency-Key")] = None,
    ) -> JSONResponse:
        if await bounded_body(request) or (action == "resume" and request_id is None):
            raise HTTPException(422, "invalid_request")
        key = digest(request_id.encode()) if request_id is not None else None
        return await run_in_threadpool(change_run, str(run_id), action, key)

    @app.get("/runs/{run_id}")
    def status(run_id: UUID) -> dict:
        with reader() as store:
            return store.status(str(run_id))

    @app.get("/runs/{run_id}/events")
    def events(
        run_id: UUID,
        after: Annotated[int, Query(ge=0, lt=2**63)] = 0,
        limit: Annotated[int, Query(ge=1, le=100)] = 100,
    ) -> list[dict]:
        with reader() as store:
            return store.events(str(run_id), after, limit)

    @app.get("/runs/{run_id}/report")
    def report(run_id: UUID) -> Report:
        with reader() as store:
            row = store.get(str(run_id))
        if row["status"] != "SUCCEEDED" or not row["report"]:
            raise StateError("report_unavailable")
        try:
            if emulated:
                with aws_artifacts(settings) as artifacts:
                    return Report.model_validate_json(artifacts.get(row["report"]))
            artifacts = Artifacts(directory / "artifacts", initialize=False)
            return Report.model_validate_json(artifacts.get(row["report"]))
        except ValidationError:
            raise ArtifactError("invalid_artifact") from None

    return app
