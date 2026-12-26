import ast
import logging
from typing import Any

logger = logging.getLogger(__name__)

RELEASE_LUA_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
else
    return 0
end
"""

REFRESH_LUA_SCRIPT = """
local current = redis.call('get', KEYS[1])
if current == ARGV[1] or (not current and ARGV[3]) then
    redis.call('set', KEYS[1], ARGV[3] or ARGV[1], 'EX', ARGV[2])
    return 1
else
    return 0
end
"""


async def check_and_delete(script: Any, key: str, owner: str) -> bool:
    """Delete *key* only if its value equals *owner*.

    Args:
        script: Pre-registered Lua script object (from ``Redis.register_script``).
        key: Lock key to delete.
        owner: Expected value of the key.

    Returns:
        True if the key was deleted, False otherwise.
    """
    released: int = await script(keys=[key], args=[owner])
    return bool(released)


async def check_and_refresh(
    script: Any, key: str, owner: str, ttl: int, new_owner: str | None = None
) -> bool:
    """Extend *key*'s TTL to *ttl* only if its value equals *owner*.

    Args:
        script: Pre-registered Lua script object (from ``Redis.register_script``).
        key: Lock key to refresh.
        owner: Expected value of the key.
        ttl: New TTL in seconds.
        new_owner: Value to store instead of *owner*, to hand the lock over. If set,
            the lock is also acquired when nobody holds it.

    Returns:
        True if the TTL was extended, False if the key is owned by another
        task, or is missing and *new_owner* is not set.
    """
    args = [owner, ttl] if new_owner is None else [owner, ttl, new_owner]
    refreshed: int = await script(keys=[key], args=args)
    return bool(refreshed)


def parse_bool_label(value: Any, default: bool, label_name: str = "") -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        lower = value.lower()
        if lower == "true":
            return True
        if lower == "false":
            return False
    if value is not None:
        logger.warning(
            "Invalid %r value %r (expected bool); falling back to default (%r).",
            label_name,
            value,
            default,
        )
    return default


def parse_list_label(value: Any, label_name: str = "") -> list[str] | None:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = ast.literal_eval(value)
            if isinstance(parsed, list):
                return parsed
        except (ValueError, SyntaxError):
            pass
    if value is not None:
        logger.warning(
            "Invalid %r value %r (expected list[str]); ignoring.",
            label_name,
            value,
        )
    return None


def parse_int_label(
    value: Any, default: int, label_name: str = "", minimum: int | None = None
) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = None
    if parsed is None or (minimum is not None and parsed < minimum):
        logger.warning(
            "Invalid %r value %r (expected int%s); falling back to default (%d).",
            label_name,
            value,
            "" if minimum is None else f" >= {minimum}",
            default,
        )
        return default
    return parsed
