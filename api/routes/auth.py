"""
api/routes/auth.py

Auth endpoints: register, login (issue JWT), me.
Users stored in Postgres users table (created in init.sql).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import OAuth2PasswordRequestForm
from pydantic import BaseModel, EmailStr
from typing import Annotated
import asyncpg
import os

from api.auth import (
    Token, CurrentUser,
    create_access_token, hash_password, verify_password,
)

router = APIRouter(prefix="/auth", tags=["auth"])

POSTGRES_DSN = os.getenv("POSTGRES_DSN", "postgresql://jobtracker:jobtracker@localhost:5432/jobtracker")


class RegisterRequest(BaseModel):
    email: str
    password: str


class UserResponse(BaseModel):
    email: str
    is_active: bool


async def get_pool():
    return await asyncpg.create_pool(POSTGRES_DSN)


@router.post("/register", response_model=UserResponse, status_code=201)
async def register(body: RegisterRequest) -> UserResponse:
    """Create a new user account."""
    pool = await get_pool()
    try:
        existing = await pool.fetchrow(
            "SELECT email FROM users WHERE email = $1", body.email
        )
        if existing:
            raise HTTPException(status_code=400, detail="Email already registered")

        hashed = hash_password(body.password)
        await pool.execute(
            "INSERT INTO users (email, hashed_password) VALUES ($1, $2)",
            body.email, hashed,
        )
        return UserResponse(email=body.email, is_active=True)
    finally:
        await pool.close()


@router.post("/token", response_model=Token)
async def login(form: Annotated[OAuth2PasswordRequestForm, Depends()]) -> Token:
    """Exchange email + password for a JWT access token."""
    pool = await get_pool()
    try:
        row = await pool.fetchrow(
            "SELECT email, hashed_password, is_active FROM users WHERE email = $1",
            form.username,
        )
        if not row or not verify_password(form.password, row["hashed_password"]):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Incorrect email or password",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if not row["is_active"]:
            raise HTTPException(status_code=400, detail="Inactive user")

        return create_access_token(subject=row["email"])
    finally:
        await pool.close()


@router.get("/me", response_model=UserResponse)
async def me(user: CurrentUser) -> UserResponse:
    """Return the currently authenticated user."""
    return UserResponse(email=user.sub, is_active=True)
