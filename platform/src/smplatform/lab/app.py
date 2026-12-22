"""Ứng dụng FastAPI cho ``smplatform.lab``: xác thực cookie, CSRF header và routes."""

from __future__ import annotations

import hmac
import secrets
import threading
import time
from collections.abc import Callable
from typing import Annotated, Any

from fastapi import APIRouter, FastAPI, HTTPException, Query, Request, Response
from pydantic import BaseModel

from smplatform.lab.catalog import SCENARIO_PUBLIC
from smplatform.lab.runner import (
    LabRunner,
    PrecheckError,
    RunAlreadyActiveError,
    UnknownScenarioError,
)

COOKIE_NAME = "lab_session"
COOKIE_PATH = "/api/lab"
SESSION_TTL_S = 8 * 3600


class LoginBody(BaseModel):
    password: str


class RunBody(BaseModel):
    scenario: str


def create_app(
    lab: LabRunner,
    password: str,
    *,
    clock: Callable[[], float] | None = None,
) -> FastAPI:
    now_fn = clock or getattr(lab, "clock", time.time)
    expected_pw = password.encode("utf-8")
    sessions: dict[str, float] = {}
    sessions_lock = threading.Lock()

    app = FastAPI(
        title="Smart Money Lab",
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
    )

    def _valid_token(request: Request) -> str | None:
        token = request.cookies.get(COOKIE_NAME)
        if not token:
            return None
        now = now_fn()
        with sessions_lock:
            exp = sessions.get(token)
            if exp is None:
                return None
            if exp <= now:
                sessions.pop(token, None)
                return None
            return token

    def require_auth(request: Request) -> str:
        token = _valid_token(request)
        if token is None:
            raise HTTPException(status_code=401, detail="Chưa đăng nhập")
        return token

    def require_csrf(request: Request) -> None:
        if request.headers.get("x-lab-request") != "1":
            raise HTTPException(status_code=403, detail="Thiếu header X-Lab-Request")

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    router = APIRouter(prefix="/api/lab")

    @router.get("/session")
    def session_status(request: Request) -> dict[str, bool]:
        return {"authenticated": _valid_token(request) is not None}

    @router.post("/login", status_code=204)
    def login(body: LoginBody, request: Request) -> Response:
        require_csrf(request)
        if not hmac.compare_digest(body.password.encode("utf-8"), expected_pw):
            raise HTTPException(status_code=401, detail="Sai mật khẩu")
        # 32 byte ngẫu nhiên (token_urlsafe(32)) giữ trong bộ nhớ tiến trình, hết hạn sau 8 giờ.
        token = secrets.token_urlsafe(32)
        now = now_fn()
        with sessions_lock:
            expired = [k for k, exp in sessions.items() if exp <= now]
            for k in expired:
                sessions.pop(k, None)
            sessions[token] = now + SESSION_TTL_S
        resp = Response(status_code=204)
        resp.set_cookie(
            COOKIE_NAME,
            token,
            max_age=SESSION_TTL_S,
            path=COOKIE_PATH,
            httponly=True,
            secure=True,
            samesite="strict",
        )
        return resp

    @router.post("/logout", status_code=204)
    def logout(request: Request) -> Response:
        token = require_auth(request)
        require_csrf(request)
        with sessions_lock:
            sessions.pop(token, None)
        resp = Response(status_code=204)
        resp.delete_cookie(
            COOKIE_NAME,
            path=COOKIE_PATH,
            httponly=True,
            secure=True,
            samesite="strict",
        )
        return resp

    @router.get("/scenarios")
    def scenarios(request: Request) -> list[dict[str, Any]]:
        require_auth(request)
        return SCENARIO_PUBLIC

    @router.get("/state")
    def state(request: Request) -> dict[str, Any]:
        require_auth(request)
        return lab.get_state()

    @router.post("/runs", status_code=202)
    def start_run(body: RunBody, request: Request) -> dict[str, Any]:
        require_auth(request)
        require_csrf(request)
        try:
            return lab.start_run(body.scenario)
        except UnknownScenarioError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except (RunAlreadyActiveError, PrecheckError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @router.get("/runs")
    def list_runs(
        request: Request,
        limit: Annotated[int, Query(ge=1, le=50)] = 20,
    ) -> list[dict[str, Any]]:
        require_auth(request)
        return lab.list_runs(limit)

    @router.get("/runs/{run_id}")
    def get_run(run_id: str, request: Request) -> dict[str, Any]:
        require_auth(request)
        doc = lab.get_run(run_id)
        if doc is None:
            raise HTTPException(status_code=404, detail="Không tìm thấy lượt chạy")
        return doc

    @router.post("/runs/{run_id}/stop", status_code=202)
    def stop_run(run_id: str, request: Request) -> dict[str, Any]:
        require_auth(request)
        require_csrf(request)
        try:
            return lab.stop_run(run_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="Không tìm thấy lượt chạy") from exc

    app.include_router(router)
    return app
