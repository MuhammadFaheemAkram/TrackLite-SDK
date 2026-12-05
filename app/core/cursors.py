"""
Opaque page cursors for keyset pagination (from DevJourney's notes).

    ORDER BY last_seen_at DESC, id DESC
    page 2:  WHERE (last_seen_at, id) < (the last row's last_seen_at, its id)

The cursor is just "the last row's sort key", base64-encoded so clients
treat it as a token and never build one themselves. `id` breaks ties
between rows with the same time (100 events of one batch often share one).
"""

import base64
import binascii
from datetime import datetime

from app.core.exceptions import BusinessRuleError

INVALID_CURSOR = "Invalid cursor. Pass back the nextCursor of the previous page, unchanged."


def encode_cursor(moment: datetime, key: object) -> str:
    raw = f"{moment.isoformat()}|{key}"
    return base64.urlsafe_b64encode(raw.encode("utf-8")).decode("ascii")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    """(the moment, the tie-breaker as text). Anything that isn't one of ours -> 422."""
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii")).decode("utf-8")
        moment_text, key = raw.split("|")
        moment = datetime.fromisoformat(moment_text)
    except (ValueError, UnicodeError, binascii.Error):
        raise BusinessRuleError(INVALID_CURSOR)
    if moment.tzinfo is None or not key:
        raise BusinessRuleError(INVALID_CURSOR)
    return moment, key
