"""
Limits for parameters that reach SQL (from DevJourney's Phase 8).

PostgreSQL's BIGINT stops at 2^63 - 1; Python's int never stops. Without an
upper bound, ?before=9223372036854775808 passed validation and asyncpg
refused to send it: a 500 instead of a 422 (found by Schemathesis). Every
integer parameter compared with a BIGINT column gets `le=BIGINT_MAX`.
(Kotlin's Long and Swift's Int64 have the same limit, so no real app ever
sends more.)

RoamReady's Phase 8: the bound written once, as TYPES, so a new route can't
forget it (routes added after Phase 1 forgot it, and Schemathesis found 7 new 500s).
"""

from typing import Annotated

from fastapi import Path, Query

BIGINT_MAX = 2**63 - 1

# A BIGINT primary key in the path (used from Phase 2).
RowId = Annotated[int, Path(ge=1, le=BIGINT_MAX)]

# Keyset paging: ?before=<the previous page's nextBefore>.
PageBefore = Annotated[int | None, Query(ge=1, le=BIGINT_MAX, description="nextBefore from the previous page.")]
