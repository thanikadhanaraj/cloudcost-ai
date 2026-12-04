from datetime import datetime, timedelta, timezone
from uuid import UUID

import jwt
from jwt.exceptions import InvalidTokenError
from pwdlib import PasswordHash
from pwdlib.exceptions import UnknownHashError
from pwdlib.hashers.argon2 import Argon2Hasher

from app.core.config import settings

_password_hasher = PasswordHash((Argon2Hasher(),))


def hash_password(plain_password: str) -> str:
    """Hash a plaintext password using Argon2id."""
    return _password_hasher.hash(plain_password)


def verify_password(plain_password: str, password_hash: str) -> bool:
    """Verify a plaintext password against a stored Argon2id hash."""
    if not plain_password or not password_hash:
        return False
    try:
        return _password_hasher.verify(plain_password, password_hash)
    except UnknownHashError:
        return False


def create_access_token(
    user_id: UUID,
    *,
    expires_delta: timedelta | None = None,
) -> tuple[str, int]:
    """Create a signed JWT access token containing only user subject and timing claims."""
    if expires_delta is None:
        expires_delta = timedelta(minutes=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES)
    now = datetime.now(timezone.utc)
    expire_at = now + expires_delta
    payload = {
        "sub": str(user_id),
        "type": "access",
        "iat": now,
        "exp": expire_at,
    }
    token = jwt.encode(
        payload,
        settings.JWT_SECRET_KEY,
        algorithm=settings.JWT_ALGORITHM,
    )
    expires_in = max(0, int(expires_delta.total_seconds()))
    return token, expires_in


def decode_access_token(token: str) -> UUID:
    """Verify a JWT access token signature/expiration and return the user UUID."""
    try:
        payload = jwt.decode(
            token,
            settings.JWT_SECRET_KEY,
            algorithms=[settings.JWT_ALGORITHM],
            options={"require": ["sub", "exp", "iat", "type"]},
        )
    except InvalidTokenError as exc:
        raise ValueError("Invalid or expired authentication token.") from exc

    if payload.get("type") != "access":
        raise ValueError("Invalid token type.")

    try:
        return UUID(str(payload["sub"]))
    except (KeyError, ValueError, TypeError) as exc:
        raise ValueError("Invalid token subject.") from exc
