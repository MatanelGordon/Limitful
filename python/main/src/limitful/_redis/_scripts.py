"""The Lua scripts and the keys they work on.

Keys, all sorted sets, all starting with the prefix:

- `<prefix>:members`: instance id -> server time of its last heartbeat (ms).
- `<prefix>:claims:<scope>`: `<instance>|<claim id>` -> server time at which the
  claim's lease ends (ms). Every claim of the scope is in it.
- `<prefix>:group:{<prefix>:claims:<scope>}:<group>`: the claims of one group.
  Its hash tag is the name of the claims key, so a cluster puts the two keys of
  a grouped claim in one slot while the claims key itself stays untagged.

A claim is a lease: a live owner extends it with every heartbeat, and the claims
of a dead one run out without anybody having to know which keys it used.
"""

import hashlib
import re
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Script:
    """One Lua script, its SHA1, and the name its Python twin is known by."""

    name: str
    source: str

    @property
    def sha1(self) -> str:
        return hashlib.sha1(self.source.encode(), usedforsecurity=False).hexdigest()


# Server time, so that no two machines' clocks are ever compared.
_NOW = """
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
"""

# KEYS: members. ARGV: instance id, staleness in ms.
# Returns the live count, the caller's rank by id, 1 if the caller was still a
# member and 0 if not, then the ids it removed.
HEARTBEAT = Script(
    "heartbeat",
    _NOW
    + """
local stale = tonumber(ARGV[2])
local seen = redis.call('ZSCORE', KEYS[1], ARGV[1])
local known = 0
if seen and tonumber(seen) >= now - stale then known = 1 end
redis.call('ZADD', KEYS[1], now, ARGV[1])
local oldest = '(' .. string.format('%.0f', now - stale)
local dead = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', oldest)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', oldest)
redis.call('PEXPIRE', KEYS[1], ARGV[2])
local members = redis.call('ZRANGE', KEYS[1], 0, -1)
local rank = 0
for _, member in ipairs(members) do
  if member < ARGV[1] then rank = rank + 1 end
end
local reply = { #members, rank, known }
for _, member in ipairs(dead) do
  reply[#reply + 1] = member
end
return reply
""",
)

# KEYS: members. ARGV: instance id.
LEAVE = Script(
    "leave",
    """
return redis.call('ZREM', KEYS[1], ARGV[1])
""",
)

# A lease ends `lease` ms from now, and its key lives as long as its newest lease.
_HOLD = """
local lease = tonumber(ARGV[1])
local function hold(key, member)
  redis.call('ZADD', key, now + lease, member)
  if redis.call('PTTL', key) < lease then
    redis.call('PEXPIRE', key, ARGV[1])
  end
end
"""

# KEYS: the claims of the scope, then the group's if grouped.
# ARGV: lease in ms, member, then one limit per key (-1 for none).
# Returns 1 when the claim is held and 0 when a limit is reached.
CLAIM = Script(
    "claim",
    _NOW
    + _HOLD
    + """
for _, key in ipairs(KEYS) do
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
end
if not redis.call('ZSCORE', KEYS[1], ARGV[2]) then
  for index, key in ipairs(KEYS) do
    local limit = tonumber(ARGV[index + 2])
    if limit >= 0 and redis.call('ZCARD', key) >= limit then
      return 0
    end
  end
end
for _, key in ipairs(KEYS) do
  hold(key, ARGV[2])
end
return 1
""",
)

# KEYS: the claim sets of some running jobs. ARGV: lease in ms, their members.
# It records them even above a limit, because they are running.
EXTEND = Script(
    "extend",
    _NOW
    + _HOLD
    + """
for _, key in ipairs(KEYS) do
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
  for index = 2, #ARGV do
    hold(key, ARGV[index])
  end
end
return #ARGV - 1
""",
)

# KEYS: claim sets. ARGV: the members to remove from each.
RELEASE = Script(
    "release",
    """
local removed = 0
for _, key in ipairs(KEYS) do
  for _, member in ipairs(ARGV) do
    removed = removed + redis.call('ZREM', key, member)
  end
end
return removed
""",
)

SCRIPTS = (HEARTBEAT, LEAVE, CLAIM, EXTEND, RELEASE)


_SURROGATE = re.compile("[\ud800-\udfff]")


def _encodable(part: str) -> str:
    # A lone surrogate has no UTF-8 form, so redis-py could not send the call.
    # Where this is used, every other "%" is followed by two hex digits, so no
    # other text reads like "%uD83D".
    return _SURROGATE.sub(lambda found: f"%u{ord(found[0]):04X}", part)


def _escape(part: str) -> str:
    # Braces would move the hash tag, and a colon would let two names share a key.
    for character in "%:{}":
        part = part.replace(character, f"%{ord(character):02X}")
    return _encodable(part)


def members_key(prefix: str) -> str:
    return f"{prefix}:members"


def claim_keys(prefix: str, scope: str, group: str | None = None) -> tuple[str, ...]:
    """The key of the scope's claims, followed by the group's for a grouped claim."""
    claims = f"{prefix}:claims:{_escape(scope)}"
    if group is None:
        return (claims,)
    return (claims, f"{prefix}:group:{{{claims}}}:{_escape(group)}")


def claim_member(instance_id: str, claim_id: str) -> str:
    """The claim tagged with its owner; no two owners or claims share one."""
    owner = instance_id.replace("%", "%25").replace("|", "%7C")
    return f"{owner}|{_encodable(claim_id)}"
