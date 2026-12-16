import base64
import hashlib
import hmac
import json
import os
import time
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

bearer_scheme = HTTPBearer(auto_error=False)


def get_auth_secret() -> str:
    return os.getenv("AUTH_SECRET", "dev-eai-secret-change-in-prod")


def get_demo_accounts() -> dict[str, dict[str, str]]:
    op_user = os.getenv("OPERATOR_USERNAME", "operator")
    op_pass = os.getenv("OPERATOR_PASSWORD", "operator123")
    buyer_user = os.getenv("BUYER_USERNAME", "mahasiswa")
    buyer_pass = os.getenv("BUYER_PASSWORD", "mahasiswa123")
    return {
        op_user: {
            "username": op_user,
            "password": op_pass,
            "role": "operator_gudang",
            "display_name": "Operator Gudang",
        },
        buyer_user: {
            "username": buyer_user,
            "password": buyer_pass,
            "role": "pembeli",
            "display_name": "Mahasiswa Pembeli",
        },
    }


def create_access_token(username: str, role: str, ttl_seconds: int = 86400) -> str:
    payload = {
        "sub": username,
        "role": role,
        "exp": int(time.time()) + ttl_seconds,
    }
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
    b64 = base64.urlsafe_b64encode(raw).decode().rstrip("=")
    sig = hmac.new(get_auth_secret().encode(), b64.encode(), hashlib.sha256).hexdigest()
    return f"{b64}.{sig}"


def verify_access_token(token: str) -> dict:
    try:
        b64, sig = token.split(".", 1)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token autentikasi tidak valid",
        )
    expected_sig = hmac.new(
        get_auth_secret().encode(), b64.encode(), hashlib.sha256
    ).hexdigest()
    if not hmac.compare_digest(sig, expected_sig):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Signature token tidak valid",
        )
    padded = b64 + "=" * (-len(b64) % 4)
    try:
        payload = json.loads(base64.urlsafe_b64decode(padded).decode())
    except Exception:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Payload token rusak",
        )
    if int(payload.get("exp", 0)) < int(time.time()):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Sesi login telah berakhir, silakan login ulang",
        )
    return payload


def authenticate_user(username: str, password: str) -> dict:
    accounts = get_demo_accounts()
    user = accounts.get(username)
    if not user or not hmac.compare_digest(user["password"], password):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Username atau password salah",
        )
    token = create_access_token(user["username"], user["role"])
    return {
        "access_token": token,
        "token_type": "bearer",
        "username": user["username"],
        "role": user["role"],
        "display_name": user["display_name"],
    }


def require_operator(
    credentials: HTTPAuthorizationCredentials | None = Depends(bearer_scheme),
) -> dict:
    if credentials is None or not credentials.credentials:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Autentikasi operator diperlukan",
        )
    payload = verify_access_token(credentials.credentials)
    if payload.get("role") != "operator_gudang":
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Akses ditolak: hanya operator_gudang yang diizinkan",
        )
    return payload


def verify_service_identity(request: Request) -> str:
    expected_token = os.getenv("SERVICE_TOKEN", "eai-internal-service-token")
    svc_name = request.headers.get("X-Service-Name", "")
    svc_token = request.headers.get("X-Service-Token", "")
    if svc_token and not hmac.compare_digest(svc_token, expected_token):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Identitas layanan internal tidak valid",
        )
    return svc_name or "public"
