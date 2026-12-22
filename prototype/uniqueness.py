"""Proven uniqueness logic for Rover Option 1: 10 Billion Accounts.

Stdlib only. Core ideas, all exercised by test_uniqueness.py:

- Normalise before comparing (NFKC + casefold + trim), so "Akash",
  " AKASH " and full-width variants are the same identity.
- Shard by hash(normalised key): every check/claim for a key goes to
  exactly one shard, so no cross-shard coordination on the hot path.
- Bloom filter per shard is the fast path: "absent" => definitely
  available, no exact-store lookup. "Maybe" => confirm in exact store,
  so a Bloom false positive costs one lookup, never a wrong answer.
- The atomic claim is the source of truth (production: a UNIQUE index /
  INSERT ... ON CONFLICT DO NOTHING / conditional write). The
  availability check is advisory only; under a race, exactly one claim
  wins because claims for a key serialise on its shard.
- Reservations with TTL hold a name during signup without squatting.
"""

from __future__ import annotations

import hashlib
import math
import re
import threading
import time
import unicodedata

from ingestion import BloomFilter

RESERVED = {"admin", "root", "support", "system", "rover", "api", "www"}
_USERNAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{2,29}$")


def normalize_username(raw: str) -> str:
    """Canonical username or ValueError. Policy: 3-30 chars, [a-z0-9_.-]."""
    if not isinstance(raw, str):
        raise ValueError(f"invalid username: {raw!r}")
    s = unicodedata.normalize("NFKC", raw).strip().casefold()
    if not _USERNAME_RE.match(s):
        raise ValueError(f"invalid username: {raw!r}")
    return s


def normalize_email(raw: str) -> str:
    """Canonical email or ValueError.

    Local part is casefolded (pragmatic: every major provider treats it
    case-insensitively in practice). Dots/plus-tags are NOT stripped:
    that is a Gmail-specific policy and stripping them globally would
    merge distinct mailboxes on other providers — documented trade-off.
    Domain is IDNA-encoded so unicode/punycode forms collide correctly.
    """
    if not isinstance(raw, str) or len(raw) > 254:
        raise ValueError(f"invalid email: {raw!r}")
    s = unicodedata.normalize("NFKC", raw).strip().casefold()
    if s.count("@") != 1:
        raise ValueError(f"invalid email: {raw!r}")
    local, domain = s.split("@")
    if not local or len(local) > 64 or "." not in domain \
            or any(ch.isspace() or unicodedata.category(ch).startswith("C")
                   for ch in s) \
            or any(not (ch.isalnum() or ch in "!#$%&'*+-/=?^_`{|}~.")
                   for ch in local) \
            or local.startswith(".") or local.endswith(".") or ".." in local \
            or domain.startswith(".") or domain.endswith(".") \
            or ".." in domain or "_" in domain:
        raise ValueError(f"invalid email: {raw!r}")
    labels = domain.split(".")
    if any(not label or label.startswith("-") or label.endswith("-")
           or any(not (ch.isalnum() or ch == "-") for ch in label)
           for label in labels) or len(labels[-1]) < 2 \
            or not labels[-1].isalpha():
        raise ValueError(f"invalid email: {raw!r}")
    try:
        domain = domain.encode("idna").decode("ascii")
    except UnicodeError as exc:
        raise ValueError(f"invalid email domain: {raw!r}") from exc
    return f"{local}@{domain}"


def canonical_key(kind: str, raw: str) -> str:
    """Normalised, kind-prefixed identity key."""
    if kind == "username":
        return "u:" + normalize_username(raw)
    if kind == "email":
        return "e:" + normalize_email(raw)
    raise ValueError(f"unknown kind: {kind!r}")


class _Shard:
    __slots__ = ("lock", "exact", "bloom", "reservations")

    def __init__(self, bloom_capacity: int, fp_rate: float):
        self.lock = threading.Lock()
        self.exact: dict[str, str] = {}            # key -> owner
        self.bloom = BloomFilter(bloom_capacity, fp_rate)
        self.reservations: dict[str, tuple[str, float]] = {}  # key -> (token, expiry)


class ShardedUniquenessStore:
    """Simulates N shards, each with Bloom fast path + exact store.

    Production mapping: shard = partition of a KV/SQL store with a
    UNIQUE constraint on the key; the per-shard lock here models the
    serialisation that constraint provides for a single key.
    """

    def __init__(self, num_shards: int = 64, bloom_capacity_per_shard: int = 100_000,
                 fp_rate: float = 0.01, clock=time.monotonic):
        if isinstance(num_shards, bool) \
                or not isinstance(num_shards, (int, float)) \
                or not math.isfinite(num_shards) \
                or int(num_shards) != num_shards or num_shards < 1:
            raise ValueError("num_shards must be a positive integer")
        if isinstance(fp_rate, bool) \
                or not isinstance(fp_rate, (int, float)) \
                or not math.isfinite(fp_rate) or not 0 < fp_rate < 1:
            raise ValueError("fp_rate must be between 0 and 1")
        self._shards = [_Shard(bloom_capacity_per_shard, fp_rate)
                        for _ in range(int(num_shards))]
        self._clock = clock
        self.stats = {"bloom_negative": 0, "exact_lookups": 0, "claims_won": 0,
                      "claims_lost": 0}
        self._stats_lock = threading.Lock()

    # -- routing ------------------------------------------------------
    def _shard_for(self, key: str) -> _Shard:
        h = int.from_bytes(hashlib.sha256(key.encode()).digest()[:8], "big")
        return self._shards[h % len(self._shards)]

    def _bump(self, name: str) -> None:
        with self._stats_lock:
            self.stats[name] += 1

    # -- advisory availability check ----------------------------------
    def check_available(self, kind: str, raw: str) -> bool:
        """True if available. Advisory: a concurrent claim may still win."""
        key = canonical_key(kind, raw)
        if kind == "username" and key[2:] in RESERVED:
            return False
        shard = self._shard_for(key)
        with shard.lock:
            if key not in shard.bloom:
                self._bump("bloom_negative")
                return True  # definitely never claimed; no exact lookup
            self._bump("exact_lookups")
            if key in shard.exact:
                return False
            res = shard.reservations.get(key)
            if res and res[1] > self._clock():
                return False  # held by an in-progress signup
            return True  # Bloom false positive, exact store says free

    # -- atomic claim: the correctness anchor --------------------------
    def claim(self, kind: str, raw: str, owner: str) -> bool:
        """Atomically claim; True iff this caller won. Exactly one winner."""
        if not isinstance(owner, str) or not owner.strip():
            raise ValueError("owner must be a non-empty string")
        key = canonical_key(kind, raw)
        if kind == "username" and key[2:] in RESERVED:
            return False
        shard = self._shard_for(key)
        with shard.lock:  # serialises claims for this key (UNIQUE index)
            res = shard.reservations.get(key)
            if key in shard.exact or (res and res[1] > self._clock()
                                      and res[0] != owner):
                self._bump("claims_lost")
                return False
            shard.exact[key] = owner
            shard.bloom.add(key)
            shard.reservations.pop(key, None)
            self._bump("claims_won")
            return True

    # -- reservation during signup (TTL, anti-squat) -------------------
    def reserve(self, kind: str, raw: str, token: str, ttl_s: float = 900) -> bool:
        """Hold a name for ttl_s; False if claimed/held by another token."""
        if isinstance(ttl_s, bool) \
                or not isinstance(ttl_s, (int, float)) \
                or not math.isfinite(ttl_s) or ttl_s <= 0 \
                or not isinstance(token, str) or not token.strip():
            raise ValueError("ttl_s positive/finite, token non-empty string")
        key = canonical_key(kind, raw)
        if kind == "username" and key[2:] in RESERVED:
            return False  # reserved names cannot be held either
        shard = self._shard_for(key)
        with shard.lock:
            if key in shard.exact:
                return False
            res = shard.reservations.get(key)
            if res and res[1] > self._clock() and res[0] != token:
                return False
            shard.reservations[key] = (token, self._clock() + ttl_s)
            shard.bloom.add(key)  # checks see "maybe" -> exact/reservation
            return True

    def confirm_reservation(self, kind: str, raw: str, token: str,
                            owner: str) -> bool:
        """Convert a live reservation into a claim; exactly one winner."""
        if not isinstance(owner, str) or not owner.strip():
            raise ValueError("owner must be a non-empty string")
        key = canonical_key(kind, raw)
        if kind == "username" and key[2:] in RESERVED:
            return False
        shard = self._shard_for(key)
        with shard.lock:
            res = shard.reservations.get(key)
            if not res or res[0] != token or res[1] <= self._clock():
                return False
            if key in shard.exact:
                return False
            shard.exact[key] = owner
            shard.bloom.add(key)
            shard.reservations.pop(key, None)
            self._bump("claims_won")
            return True

    def release_reservation(self, kind: str, raw: str, token: str) -> None:
        """Release a reservation held by token (Bloom entry stays)."""
        key = canonical_key(kind, raw)
        shard = self._shard_for(key)
        with shard.lock:
            res = shard.reservations.get(key)
            if res and res[0] == token:
                shard.reservations.pop(key, None)
                # Bloom entry stays (no delete) -> future checks do one
                # exact lookup and correctly find it free. Documented cost.

    @property
    def total_claimed(self) -> int:
        """Total claimed keys across all shards."""
        return sum(len(s.exact) for s in self._shards)
