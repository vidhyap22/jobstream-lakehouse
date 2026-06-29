"""
api/auth.py

JWT authentication: token creation, validation, password hashing.
FastAPI dependency injection pattern — routes use `Depends(get_current_user)`.

Why this matters for the portfolio:
  - Every real API has auth; shows you don't skip the basics
  - Demonstrates Python security patterns (bcrypt, HMAC-signed JWTs)
  - Clean dep injection pattern interviewers look for in FastAPI code
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Annotated

from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel

from api.config import get_settings

settings = get_settings()

# ── Password hashing ──────────────────────────────────────────────────────
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# ── OAuth2 scheme — clients send Bearer token in Authorization header ─────
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")


# ── Models ────────────────────────────────────────────────────────────────

class TokenPayload(BaseModel):
    sub: str           # user email
    exp: datetime
    iat: datetime


class UserInDB(BaseModel):
    email: str
    hashed_password: str
    is_active: bool = True


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_in: int   # seconds


# ── Token helpers ─────────────────────────────────────────────────────────

def create_access_token(subject: str) -> Token:
    """Create a signed JWT for `subject` (user email)."""
    now    = datetime.now(timezone.utc)
    expire = now + timedelta(minutes=settings.ACCESS_TOKEN_EXPIRE_MINUTES)
    payload = {"sub": subject, "iat": now.timestamp(), "exp": expire.timestamp()}
    encoded = jwt.encode(payload, settings.SECRET_KEY, algorithm=settings.ALGORITHM)
    return Token(
        access_token=encoded,
        expires_in=settings.ACCESS_TOKEN_EXPIRE_MINUTES * 60,
    )


def decode_token(token: str) -> TokenPayload:
    """Decode and validate a JWT. Raises HTTPException on failure."""
    try:
        raw = jwt.decode(token, settings.SECRET_KEY, algorithms=[settings.ALGORITHM])
        return TokenPayload(
            sub=raw["sub"],
            exp=datetime.fromtimestamp(raw["exp"], tz=timezone.utc),
            iat=datetime.fromtimestamp(raw["iat"], tz=timezone.utc),
        )
    except JWTError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired token",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc


# ── Password helpers ──────────────────────────────────────────────────────

def hash_password(plain: str) -> str:
    return pwd_context.hash(plain)


def verify_password(plain: str, hashed: str) -> bool:
    return pwd_context.verify(plain, hashed)


# ── FastAPI dependency ────────────────────────────────────────────────────

async def get_current_user(
    token: Annotated[str, Depends(oauth2_scheme)],
) -> TokenPayload:
    """
    FastAPI dependency. Use as: `user: Annotated[TokenPayload, Depends(get_current_user)]`
    Validates the Bearer token and returns the decoded payload.
    """
    return decode_token(token)


# Convenience alias for routes
CurrentUser = Annotated[TokenPayload, Depends(get_current_user)]
