# AI-NOTICE:Schema-Version=0.1
# AI-NOTICE:License=AGPL-3.0-or-later
# AI-NOTICE:Project=Ava
# AI-NOTICE:Repository=https://github.com/pi0n00r/Ava

import importlib
import sys
import time
from pathlib import Path

import jwt
import pytest
from fastapi import HTTPException, Request

BACKEND_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND_ROOT))


@pytest.mark.asyncio
async def test_existing_hs256_session_and_invalid_claims(monkeypatch):
    import auth

    auth = importlib.reload(auth)
    monkeypatch.setattr(auth, "SECRET_KEY", "fixture-key-for-ava-jwt-migration-only")
    monkeypatch.setattr(
        auth, "get_user", lambda username: auth.UserInDB(
            username=username, hashed_password="fixture", must_change_password=False
        ) if username == "admin" else None
    )
    request = Request({"type": "http", "path": "/api/auth/me", "method": "GET"})
    claims = {"sub": "admin", "exp": int(time.time()) + 600}
    token = jwt.encode(claims, auth.SECRET_KEY, algorithm="HS256")
    assert (await auth.get_current_user(request, token)).username == "admin"

    bad_tokens = [
        "invalid",
        jwt.encode(claims, "unrelated-fixture-key-for-jwt-migration", algorithm="HS256"),
        jwt.encode(claims, auth.SECRET_KEY, algorithm="HS384"),
        jwt.encode({"sub": "admin"}, auth.SECRET_KEY, algorithm="HS256"),
        jwt.encode({**claims, "exp": 1}, auth.SECRET_KEY, algorithm="HS256"),
        jwt.encode({**claims, "sub": 42}, auth.SECRET_KEY, algorithm="HS256"),
    ]
    for bad in bad_tokens:
        with pytest.raises(HTTPException) as raised:
            await auth.get_current_user(request, bad)
        assert raised.value.status_code == 401
        assert raised.value.headers["WWW-Authenticate"] == "Bearer"
