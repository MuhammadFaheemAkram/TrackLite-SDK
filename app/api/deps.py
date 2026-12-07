"""
FastAPI dependencies (dependency injection), carried over from RoamReady.

TWO WAYS TO SAY WHO YOU ARE (docs/ROADMAP.md, "Two kinds of credentials"):

    Dashboard API (/api/v1)   Authorization: Bearer <JWT access token>
        -> get_current_user()     401 no/bad token · 403 disabled account

    SDK API (/v1)             Authorization: Bearer tl_live_…
        -> get_write_key()        401 INVALID_WRITE_KEY

Both use the same header (that's what every HTTP client makes easy), but on
DIFFERENT routes, so they never meet: a JWT sent to /v1/config is just a
malformed write key (401), and a write key sent to /api/v1/projects is
just an invalid token (401).

ASYNC: every dependency here is `async def`. A plain `def` dependency would
be sent to the thread pool on every request, a hop we don't need.

Android analogy: Hilt. A route asks for `ProjectServiceDep` and FastAPI builds
the chain (database session -> current user -> service) for each request.
FastAPI caches a dependency WITHIN one request: get_current_user and the
service share the same database session.
"""

from typing import Annotated

from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer, OAuth2PasswordBearer
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.database import get_db
from app.core.exceptions import UnauthorizedError
from app.core.security import InvalidTokenError, decode_access_token
from app.core.write_keys import WriteKeyIdentity, authenticate_write_key
from app.models import User
from app.repositories import UserRepository
from app.services import AuthService, MeService, MemberService, ProjectService, WriteKeyService
from app.services.ingest_service import IngestService
from app.services.funnel_service import FunnelService
from app.services.data_request_service import DataRequestService
from app.services.governance_service import GovernanceService
from app.services.ingestion_health_service import IngestionHealthService
from app.services.sdk_config_service import SdkConfigService
from app.services.insights_service import InsightsService
from app.services.retention_service import RetentionService
from app.services.people_service import PeopleService
from app.services.auth_service import refuse_disabled

# "An AsyncSession, created by get_db()".
DbSession = Annotated[AsyncSession, Depends(get_db)]


# ------------------------------------------------------------ dashboard users

# Reads "Authorization: Bearer <token>". tokenUrl adds Swagger's "Authorize"
# button. auto_error=False: we raise OUR 401 (the one error shape).
oauth2_scheme = OAuth2PasswordBearer(tokenUrl=f"{settings.api_v1_prefix}/auth/login", auto_error=False)

INVALID_TOKEN_MESSAGE = "Invalid or expired token. Please log in again."


async def get_current_user(
    db: DbSession,
    token: Annotated[str | None, Depends(oauth2_scheme)],
) -> User:
    """The bearer token -> the logged-in User (loaded fresh on every request)."""
    if token is None:
        raise UnauthorizedError("Not authenticated. Log in and send 'Authorization: Bearer <token>'.")

    try:
        user_id = decode_access_token(token)  # microseconds of CPU: fine on the loop
    except InvalidTokenError:
        raise UnauthorizedError(INVALID_TOKEN_MESSAGE)

    user = await UserRepository(db).get_by_id(user_id)
    if user is None:
        raise UnauthorizedError(INVALID_TOKEN_MESSAGE)
    refuse_disabled(user)
    return user


CurrentUser = Annotated[User, Depends(get_current_user)]


# ------------------------------------------------------------ SDK write keys

# A second security scheme, so Swagger shows a separate "WriteKey" box in
# its Authorize dialog: paste tl_live_… there to try GET /v1/config.
write_key_scheme = HTTPBearer(
    scheme_name="WriteKey",
    description="A project write key: `tl_live_…` (POST /projects returns the first one).",
    auto_error=False,
)


async def get_write_key(
    db: DbSession,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(write_key_scheme)],
) -> WriteKeyIdentity:
    """The SDK's write key -> its project (cached per process: app/core/write_keys.py)."""
    plain_key = None
    if credentials is not None:
        plain_key = credentials.credentials
    return await authenticate_write_key(db, plain_key)


WriteKeyAuth = Annotated[WriteKeyIdentity, Depends(get_write_key)]


# ------------------------------------------------------------------ services


async def get_auth_service(db: DbSession) -> AuthService:
    return AuthService(db)


async def get_me_service(db: DbSession, user: CurrentUser) -> MeService:
    return MeService(db, user)


async def get_project_service(db: DbSession, user: CurrentUser) -> ProjectService:
    return ProjectService(db, user)


async def get_write_key_service(db: DbSession, user: CurrentUser) -> WriteKeyService:
    return WriteKeyService(db, user)


async def get_member_service(db: DbSession, user: CurrentUser) -> MemberService:
    return MemberService(db, user)


async def get_ingest_service(db: DbSession) -> IngestService:
    return IngestService(db)


async def get_people_service(db: DbSession, user: CurrentUser) -> PeopleService:
    return PeopleService(db, user)


async def get_insights_service(db: DbSession, user: CurrentUser) -> InsightsService:
    return InsightsService(db, user)


async def get_funnel_service(db: DbSession, user: CurrentUser) -> FunnelService:
    return FunnelService(db, user)


async def get_retention_service(db: DbSession, user: CurrentUser) -> RetentionService:
    return RetentionService(db, user)


AuthServiceDep = Annotated[AuthService, Depends(get_auth_service)]
IngestServiceDep = Annotated[IngestService, Depends(get_ingest_service)]
MeServiceDep = Annotated[MeService, Depends(get_me_service)]
ProjectServiceDep = Annotated[ProjectService, Depends(get_project_service)]
WriteKeyServiceDep = Annotated[WriteKeyService, Depends(get_write_key_service)]
MemberServiceDep = Annotated[MemberService, Depends(get_member_service)]
PeopleServiceDep = Annotated[PeopleService, Depends(get_people_service)]
InsightsServiceDep = Annotated[InsightsService, Depends(get_insights_service)]
FunnelServiceDep = Annotated[FunnelService, Depends(get_funnel_service)]
RetentionServiceDep = Annotated[RetentionService, Depends(get_retention_service)]


async def get_governance_service(db: DbSession, user: CurrentUser) -> GovernanceService:
    return GovernanceService(db, user)


GovernanceServiceDep = Annotated[GovernanceService, Depends(get_governance_service)]


async def get_sdk_config_service(db: DbSession, user: CurrentUser) -> SdkConfigService:
    return SdkConfigService(db, user)


SdkConfigServiceDep = Annotated[SdkConfigService, Depends(get_sdk_config_service)]


async def get_ingestion_health_service(db: DbSession, user: CurrentUser) -> IngestionHealthService:
    return IngestionHealthService(db, user)


IngestionHealthServiceDep = Annotated[IngestionHealthService, Depends(get_ingestion_health_service)]


async def get_data_request_service(db: DbSession, user: CurrentUser) -> DataRequestService:
    return DataRequestService(db, user)


DataRequestServiceDep = Annotated[DataRequestService, Depends(get_data_request_service)]
