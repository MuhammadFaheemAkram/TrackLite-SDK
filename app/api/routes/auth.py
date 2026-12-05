"""
Dashboard authentication (under /api/v1), the same contract as RoamReady:

    POST  /auth/register   name + email + password       -> 201 + your account (409 EMAIL_TAKEN)
    POST  /auth/login      email + password (FORM data)  -> tokens (401 wrong)
    POST  /auth/refresh    refresh token -> new tokens   -> 200 (401 log in again)
    POST  /auth/logout     end this login                -> 204

Who am I? is GET /me (app/api/routes/me.py).

These are for PEOPLE using the dashboard (and, from 7B, the sample apps'
Server tab). The SDK never logs in: it sends a write key (app/api/routes/sdk.py).

TRY IT IN SWAGGER (/docs): register, then "Authorize" (top right) with your
email as "username".
"""

from typing import Annotated

from fastapi import APIRouter, Depends, Request, status
from fastapi.security import OAuth2PasswordRequestForm

from app.api.deps import AuthServiceDep
from app.api.openapi_errors import errors
from app.schemas import MeResponse, RefreshRequest, TokenResponse, UserRegister

router = APIRouter(prefix="/auth", tags=["Auth"])


def client_ip_of(request: Request) -> str:
    return request.client.host if request.client else "unknown"


@router.post("/register", response_model=MeResponse, status_code=status.HTTP_201_CREATED, responses=errors(409, 429))
async def register(user_in: UserRegister, request: Request, service: AuthServiceDep):
    """
    Create a dashboard account: name, email and password.

    **409** `EMAIL_TAKEN` · **422** invalid fields · **429** more than 10 sign-ups a minute from one IP.
    """
    return await service.register(user_in, client_ip_of(request))


@router.post("/login", response_model=TokenResponse, responses=errors(401, 403, 429))
async def login(
    form: Annotated[OAuth2PasswordRequestForm, Depends()],
    request: Request,
    service: AuthServiceDep,
):
    """
    Form data (OAuth2 standard): `username=<email>&password=<password>`.
    (Android: `FormBody.Builder().add("username", …)`.)

    **429** `RATE_LIMITED` + `Retry-After` after too many attempts:
    20 per minute per IP address, 5 per minute per email.
    """
    return await service.login(email=form.username, password=form.password, client_ip=client_ip_of(request))


@router.post("/refresh", response_model=TokenResponse, responses=errors(401, 403))
async def refresh_tokens(body: RefreshRequest, service: AuthServiceDep):
    """
    New access token AND new refresh token; the old refresh token stops working.
    **401** unknown / expired / revoked / reused (reuse ends that login) · **403** disabled.
    """
    return await service.refresh(body.refresh_token)


@router.post("/logout", status_code=status.HTTP_204_NO_CONTENT)
async def logout(body: RefreshRequest, service: AuthServiceDep):
    """Revoke this login's refresh tokens. Always 204."""
    await service.logout(body.refresh_token)
