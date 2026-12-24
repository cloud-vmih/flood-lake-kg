"""OIDC login, server-side sessions and gateway authorization checks."""

import os
import re
import secrets
from urllib.parse import urlsplit

from fastapi import APIRouter, HTTPException, Request, Response
from starlette.middleware.sessions import SessionMiddleware
from starlette.responses import RedirectResponse

from flashflood_data.serving.access import COOKIE, ROLE_PERMISSIONS, SESSION_PREFIX, Access

router = APIRouter(prefix="/api/v1")


def configure_identity(app, access: Access) -> None:
    app.state.access = access
    app.state.oidc = None
    issuer = os.getenv("DASHBOARD_OIDC_ISSUER", "").rstrip("/")
    if not issuer:
        return
    from authlib.integrations.starlette_client import OAuth

    identifier = os.environ["DASHBOARD_OIDC_CLIENT_ID"]
    secret = os.environ["DASHBOARD_OIDC_CLIENT_SECRET"]
    state_secret = os.environ["DASHBOARD_OIDC_STATE_SECRET"]
    app.state.secure_cookie = urlsplit(access.origin).scheme == "https"
    if not app.state.secure_cookie and urlsplit(access.origin).hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise ValueError("Dashboard login requires HTTPS outside loopback.")
    if not identifier or not secret or len(state_secret) < 32:
        raise ValueError("Dashboard OIDC client or state secret is missing.")
    oauth = OAuth()
    oauth.register("dashboard", client_id=identifier, client_secret=secret,
                   server_metadata_url=issuer + "/.well-known/openid-configuration",
                   client_kwargs={"scope": "openid", "code_challenge_method": "S256"})
    app.state.oidc = oauth.create_client("dashboard")
    app.state.issuer = issuer
    app.add_middleware(SessionMiddleware, secret_key=state_secret, session_cookie="floodlake_oidc",
                       max_age=600, same_site="lax", https_only=app.state.secure_cookie)


@router.get("/me")
async def me(request: Request):
    access = request.app.state.access
    principal = request.state.principal
    return {
        "authenticated": principal is not None,
        "login_available": request.app.state.oidc is not None,
        "local_preview": access.preview,
        "tomorrow_enabled": os.getenv("DASHBOARD_TOMORROW_ENABLED", "true").lower() == "true",
        "roles": sorted(ROLE_PERMISSIONS if access.preview else principal.roles if principal else []),
        "permissions": sorted(principal.permissions) if principal else [],
        "scopes": sorted(principal.scopes) if principal else [access.public_scope],
        "public_scope": access.public_scope,
    }


@router.get("/auth/login")
async def login(request: Request, workspace: str = "analyst", reauthenticate: bool = False):
    state = request.app.state
    if state.oidc is None or state.session_redis is None:
        raise HTTPException(503, "Đăng nhập nội bộ chưa được cấu hình.")
    request.session.clear()
    request.session["officer"] = workspace == "officer"
    prompt = {"prompt": "login"} if reauthenticate else {}
    return await state.oidc.authorize_redirect(request, state.access.origin + "/api/v1/auth/callback", **prompt)


@router.get("/auth/callback")
async def callback(request: Request):
    state = request.app.state
    if state.oidc is None or state.session_redis is None:
        raise HTTPException(503, "Đăng nhập nội bộ chưa được cấu hình.")
    from authlib.integrations.base_client.errors import OAuthError
    from httpx import HTTPError
    from joserfc.errors import JoseError

    try:
        token = await state.oidc.authorize_access_token(request)
    except (OAuthError, JoseError, HTTPError):
        raise HTTPException(401, "Không xác minh được phiên đăng nhập.") from None
    user = token.get("userinfo") or {}
    subject = user.get("sub")
    principal = state.access.principal(subject) if isinstance(subject, str) and user.get("iss") == state.issuer else None
    officer = request.session.get("officer")
    request.session.clear()
    if principal is None:
        raise HTTPException(403, "Tài khoản chưa được cấp quyền dashboard.")
    session = secrets.token_urlsafe(32)
    await state.session_redis.set(SESSION_PREFIX + session, subject, ex=state.access.session_seconds)
    previous = request.cookies.get(COOKIE, "")
    if re.fullmatch(r"[A-Za-z0-9_-]{43}", previous):
        await state.session_redis.delete(SESSION_PREFIX + previous)
    destination = "/dieu-phoi" if "officer" in principal.roles and (officer or "analyst" not in principal.roles) else "/"
    response = RedirectResponse(destination, status_code=303, headers={"Cache-Control": "no-store"})
    response.set_cookie(COOKIE, session, max_age=state.access.session_seconds, httponly=True,
                        secure=state.secure_cookie, samesite="lax")
    return response


@router.post("/auth/logout", status_code=204)
async def logout(request: Request):
    state = request.app.state
    session = request.cookies.get(COOKIE)
    if session and state.session_redis is not None and request.state.principal is not None:
        await state.session_redis.delete(SESSION_PREFIX + session)
    response = Response(status_code=204)
    response.delete_cookie(COOKIE, httponly=True, secure=getattr(state, "secure_cookie", False), samesite="lax")
    return response


@router.get("/auth/check/simulation", include_in_schema=False)
@router.get("/auth/check/pilot", include_in_schema=False)
@router.get("/auth/check/pilot-control", include_in_schema=False)
@router.get("/auth/check/routing-assets", include_in_schema=False)
def gateway_check():
    return Response(status_code=204)
