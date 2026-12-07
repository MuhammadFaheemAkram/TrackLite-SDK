"""
PII SCRUBBING (Phase 6): personal data removed from events BEFORE they are
stored, published to the live view or archived. Pure Python, no database.

Apps send what developers put in them, and sooner or later someone tracks
`{"email": "sara@example.com"}`. Once stored, it's in every backup and
every archive. So each project has RULES for property KEYS:

    pattern       action
    *email*       HASH      "sara@example.com" -> "h:6b1f…" (32 hex characters)
    *phone*       HASH
    *password*    DROP      the key is removed from the event
    *token*       DROP
    *secret*      DROP

(those five are every new project's defaults; the owner can change them).

PATTERNS: compared with the key in lower case; `*` means "any characters".
`*email*` matches email, user_email, EmailAddress. The FIRST matching rule
wins, so a specific rule can come before a broad one.

HASH, NOT DROP, when the value is still useful as an identity: "how many
different emails bought?" and "the same email on two devices" still work,
because the same value always gives the same hash. It's an HMAC-SHA256 with
a SECRET random key per project (projects.pii_salt), not a plain SHA-256:
anyone can compute sha256("sara@example.com") for a list of known emails and
look for it; without the project's key, nobody can. Strings are trimmed and
lower-cased first, so "Sara@Example.com " and "sara@example.com" match.

WHAT IT DOESN'T COVER (in the docs): the userId and anonymousId themselves
(they ARE the identity the reports are built on; an app should use an
internal user id, not an email), values inside property names, and events
stored before a rule was added (a DELETE data request removes a person's).

Android analogy: a ProGuard/R8 rule set, applied to data instead of code.
"""

import hashlib
import hmac
import re
from dataclasses import dataclass
from enum import StrEnum
from fnmatch import fnmatchcase
from typing import Any


class PiiAction(StrEnum):
    DROP = "DROP"
    HASH = "HASH"


@dataclass(frozen=True)
class PiiRule:
    pattern: str
    action: PiiAction


DEFAULT_PII_RULES: tuple[PiiRule, ...] = (
    PiiRule("*email*", PiiAction.HASH),
    PiiRule("*phone*", PiiAction.HASH),
    PiiRule("*password*", PiiAction.DROP),
    PiiRule("*token*", PiiAction.DROP),
    PiiRule("*secret*", PiiAction.DROP),
)

# Letters, digits and the characters a property key may have, plus `*`.
PATTERN = re.compile(r"[a-z0-9_*.$: -]{1,100}")
MAX_RULES = 50
HASH_PREFIX = "h:"
HASH_HEX_CHARACTERS = 32  # 128 bits: no two different values will ever share one
# Decisions remembered per key (keys repeat across events: a handful per app).
MAX_REMEMBERED_KEYS = 10_000


def rules_to_json(rules: tuple[PiiRule, ...] | list[PiiRule]) -> list[dict[str, str]]:
    return [{"pattern": rule.pattern, "action": rule.action.value} for rule in rules]


def rules_from_json(value: list[dict[str, str]] | None) -> tuple[PiiRule, ...]:
    return tuple(PiiRule(item["pattern"], PiiAction(item["action"])) for item in value or [])


def is_valid_pattern(pattern: str) -> bool:
    """Lower case, allowed characters, and not only stars (`*` alone would match every key)."""
    return bool(PATTERN.fullmatch(pattern)) and pattern.strip("*") != ""


class PiiScrubber:
    """One project's rules and key, ready to apply to many events."""

    def __init__(self, rules: tuple[PiiRule, ...], salt: bytes):
        self.rules = rules
        self._salt = salt
        self._decisions: dict[str, PiiAction | None] = {}

    def action_for(self, key: str) -> PiiAction | None:
        if key in self._decisions:
            return self._decisions[key]
        lowered = key.lower()
        action = next((rule.action for rule in self.rules if fnmatchcase(lowered, rule.pattern)), None)
        if len(self._decisions) >= MAX_REMEMBERED_KEYS:
            self._decisions.clear()  # a buggy app sending random keys: start over, stay small
        self._decisions[key] = action
        return action

    def hash_value(self, value: Any) -> Any:
        if value is None:
            return None  # nothing to hide
        if isinstance(value, bool):
            text = "true" if value else "false"
        elif isinstance(value, str):
            text = value.strip().lower()
        else:
            text = repr(value)  # numbers: 3005551234 and 3005551234.0 differ, as they do in JSON
        digest = hmac.new(self._salt, text.encode("utf-8"), hashlib.sha256).hexdigest()
        return HASH_PREFIX + digest[:HASH_HEX_CHARACTERS]

    def scrub(self, properties: dict[str, Any]) -> tuple[dict[str, Any], int]:
        """The properties with the rules applied, and how many keys were changed (0: the same dict back)."""
        if not self.rules or not properties:
            return properties, 0
        changed = 0
        result: dict[str, Any] = {}
        for key, value in properties.items():
            action = self.action_for(key)
            if action is PiiAction.DROP:
                changed += 1
            elif action is PiiAction.HASH:
                result[key] = self.hash_value(value)
                changed += 1
            else:
                result[key] = value
        return (result, changed) if changed else (properties, 0)
