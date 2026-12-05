"""Shared authorization for local operator and hosted admin routes."""

from __future__ import annotations

import os
from fastapi import Request
from fastapi.responses import JSONResponse

from mapmover.auth_context import get_authenticated_user
from mapmover.hosted_runtime_account import load_account_context
from mapmover.logging_analytics import logger
from mapmover.msgpack_transport import msgpack_error
from mapmover.security import get_client_ip, is_loopback_host


def _require_local_or_admin(req: Request):
    client = getattr(req, "client", None)
    client_host = getattr(client, "host", "") if client else ""
    if is_loopback_host(client_host):
        return None, None
    return _require_admin(req)


def _admin_error(req: Request, message: str, status_code: int):
    if req.query_params.get("format") == "json":
        return JSONResponse({"error": message}, status_code=status_code)
    return msgpack_error(message, status_code)


def _require_admin(req: Request):
    """
    Require a verified admin/master user for hosted runtime/admin operations.

    For now we fail closed when the service-role key is absent so the hosted
    surface cannot silently fall back to permissive local/dev behavior.
    """
    deployment = str(os.getenv("DEPLOYMENT", "")).strip().lower()
    client_host = ((req.client.host if req.client else "") or "").strip().lower()
    if deployment == "local" and client_host in {"127.0.0.1", "::1", "localhost"}:
        return {"plan_id": "master", "is_admin": True, "local_dev_bypass": True}, None

    auth_user = get_authenticated_user(req)
    if not auth_user:
        logger.warning(
            "Denied hosted admin request: anonymous caller path=%s ip=%s",
            req.url.path,
            get_client_ip(req),
        )
        return None, _admin_error(req, "Unauthorized", 401)

    context = load_account_context(str(auth_user.get("id") or ""))
    if context is None:
        logger.warning(
            "Denied hosted admin request: account context unavailable path=%s user_id=%s",
            req.url.path,
            auth_user.get("id"),
        )
        return None, _admin_error(req, "Admin operations unavailable", 403)
    if context.get("plan_id") != "master" and not context.get("is_admin"):
        logger.warning(
            "Denied hosted admin request: insufficient privileges path=%s user_id=%s plan_id=%s is_admin=%s",
            req.url.path,
            auth_user.get("id"),
            context.get("plan_id"),
            context.get("is_admin"),
        )
        return None, _admin_error(req, "Forbidden", 403)
    return context, None
