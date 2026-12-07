"""
Collects the routers. main.py mounts them:

    dashboard_router   under /api/v1   people (JWT logins)
    sdk_router         under /v1       apps (write keys)

New feature later? Add its router file and one include_router line here.
"""

from fastapi import APIRouter

from app.api.openapi_errors import errors
from app.api.routes import auth, data_requests, governance, insights, live, me, people, projects, sdk, sdk_control

# The errors each group of routes can return, documented in /openapi.json
# (app/api/openapi_errors.py). Route-specific ones (409, 429) are declared
# on the routes themselves.
#   400 a body that isn't JSON     401 no / bad token     403 disabled account / role too low
#   404 an id in the path          422 invalid input or a business rule
DASHBOARD = errors(400, 401, 403, 404, 422)

dashboard_router = APIRouter()
dashboard_router.include_router(auth.router, responses=errors(400, 422))
dashboard_router.include_router(me.router, responses=DASHBOARD)
dashboard_router.include_router(projects.router, responses=DASHBOARD)
dashboard_router.include_router(people.router, responses=DASHBOARD)
dashboard_router.include_router(insights.router, responses=DASHBOARD)
dashboard_router.include_router(live.router, responses=DASHBOARD)
dashboard_router.include_router(governance.router, responses=DASHBOARD)
dashboard_router.include_router(data_requests.router, responses=DASHBOARD)
dashboard_router.include_router(sdk_control.router, responses=DASHBOARD)

sdk_router = APIRouter()
sdk_router.include_router(sdk.router)
sdk_router.include_router(sdk.batch_router)
