"""Seeded generated fuzz/property tests for uniqueness.py only (Option 1).

10,500 generated unittest methods, each its own method (no subTest loops
counted as tests), plus one handwritten meta-test asserting the count.
Generation is deterministic: every category draws from
``random.Random(SEED + category_offset)`` at import time, so a failure
reproduces exactly from its method name/index.

Breakdown of generated methods:
    normalize_username valid variants .... 1,400
    normalize_username invalid ........... 1,100
    normalize_email valid variants ....... 1,200
    normalize_email invalid .............. 1,100
    canonical_key ........................   800
    claim / check / reserved / namespace . 1,500
    reserve / confirm / release / expiry . 1,500
    stats + shard distribution ...........   900
    concurrency (small, 8 threads) .......   300
    constructor / argument validation ....   700
    total generated ...................... 10,500

Stores are deliberately tiny (few shards, small Bloom capacity) so the
whole file runs in seconds. Shard internals (``_shards``/``_shard_for``)
are inspected only because uniqueness.py exposes no public shard-stats
API; everything else goes through the public surface.
"""

import math
import random
import string
import sys
import threading
import unittest

from uniqueness import (
    RESERVED,
    ShardedUniquenessStore,
    canonical_key,
    normalize_email,
    normalize_username,
)

SEED = 20261222
COUNTS = {
    "username_valid": 1400,
    "username_invalid": 1100,
    "email_valid": 1200,
    "email_invalid": 1100,
    "canonical": 800,
    "claim": 1500,
    "reserve": 1500,
    "stats_shards": 900,
    "concurrency": 300,
    "validation": 700,
}
GENERATED_COUNT = sum(COUNTS.values())
assert GENERATED_COUNT == 10500 and GENERATED_COUNT > 10000

_RESERVED_SORTED = sorted(RESERVED)
_TLDS = ["com", "net", "org", "io", "de", "fr", "technology", "museum"]
_IDNA_PAIRS = [("münchen.de", "xn--mnchen-3ya.de"),
               ("bücher.de", "xn--bcher-kva.de")]


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


# ---------------------------------------------------------------- helpers

def _store(rng=None, clock=None, shards=None, capacity=128):
    if shards is None:
        shards = rng.choice([1, 2, 4, 8, 16]) if rng else 4
    kwargs = {"num_shards": shards, "bloom_capacity_per_shard": capacity}
    if clock is not None:
        kwargs["clock"] = clock
    return ShardedUniquenessStore(**kwargs)


def _rand_username(rng, lo=4, hi=14):
    n = rng.randint(lo, hi)
    first = rng.choice(string.ascii_lowercase + string.digits)
    rest = "".join(rng.choice(string.ascii_lowercase + string.digits + "_.-")
                   for _ in range(n - 1))
    name = first + rest
    if name in RESERVED:  # keep generated "ordinary" names claimable
        name = name + "1" if len(name) < 30 else name[:-1] + "1"
    return name


def _rand_local(rng):
    segments = ["".join(rng.choice(string.ascii_lowercase + string.digits)
                        for _ in range(rng.randint(2, 6)))
                for _ in range(rng.randint(1, 3))]
    local = segments[0]
    for seg in segments[1:]:
        local += rng.choice([".", "_", "%", "+", "-"]) + seg
    return local


def _rand_domain(rng):
    labels = []
    for _ in range(rng.randint(1, 2)):
        label = "".join(rng.choice(string.ascii_lowercase + string.digits)
                        for _ in range(rng.randint(2, 8)))
        if rng.random() < 0.3:  # interior hyphen only
            label += "-" + "".join(
                rng.choice(string.ascii_lowercase)
                for _ in range(rng.randint(2, 4)))
        labels.append(label)
    labels.append(rng.choice(_TLDS))
    return ".".join(labels)


def _rand_email(rng):
    return f"{_rand_local(rng)}@{_rand_domain(rng)}"


def _fullwidth(s):
    return "".join(chr(ord(c) + 0xFEE0) if "!" <= c <= "~" else c
                   for c in s)


def _variant(rng, base, mode):
    """A raw spelling that must normalise back to ``base``."""
    mode %= 6
    if mode == 0:
        return base
    if mode == 1:
        return base.upper()
    if mode == 2:
        return rng.choice([" ", "  ", "\t", "\n"]) + base + \
            rng.choice([" ", "\t ", " \n"])
    if mode == 3:
        return _fullwidth(base)
    if mode == 4:
        return "".join(c.upper() if j % 2 else c for j, c in enumerate(base))
    return " " + _fullwidth(base.upper()) + " "


def _register(cls, prefix, count, seed_offset, maker):
    rng = random.Random(SEED + seed_offset)
    for i in range(count):
        fn = maker(i, rng)
        name = f"test_{prefix}_{i:04d}"
        fn.__name__ = name
        fn.__doc__ = f"seeded case {prefix}[{i}] (seed {SEED}+{seed_offset})"
        assert not hasattr(cls, name), name
        setattr(cls, name, fn)


# ------------------------------------------------------- normalize_username

def _make_username_valid(i, rng):
    base = _rand_username(rng, lo=3, hi=30)
    raw = _variant(rng, base, i)

    def test(self):
        self.assertEqual(normalize_username(raw), base)
        self.assertEqual(normalize_username(base), base)  # idempotent
        self.assertTrue(3 <= len(base) <= 30)
        self.assertTrue(all(c in string.ascii_lowercase + string.digits
                            + "_.-" for c in base))
    return test


def _make_username_invalid(i, rng):
    base = _rand_username(rng, lo=6, hi=10)
    template = i % 10
    pick = i // 10
    if template == 0:
        raw = "".join(rng.choice(string.ascii_lowercase)
                      for _ in range(rng.randint(0, 2)))
    elif template == 1:
        raw = base + "a" * rng.randint(31 - len(base), 40 - len(base))
    elif template == 2:
        raw = rng.choice(["_", ".", "-"]) + base
    elif template == 3:
        raw = base[:3] + rng.choice([" ", "\t", "\n"]) + base[3:]
    elif template == 4:
        raw = base[:3] + rng.choice(list("@/#!*+%=~^&()[]{}<>|;:,")) + base[3:]
    elif template == 5:
        raw = [None, 123, 4.5, True, b"abc", ["abc"], ("abc",),
               {"a": 1}][pick % 8]
    elif template == 6:
        raw = base[:2] + rng.choice(["é", "ü", "ñ", "ç", "ø"]) + base[2:]
    elif template == 7:
        raw = base[:2] + rng.choice(["😀", "🚀", "🔥"]) + base[2:]
    elif template == 8:
        raw = rng.choice(["*", "+", "@", "#"]) + base
    else:
        raw = base + rng.choice(["*", "+", "@", "#", " "][:4]) + "x y"

    def test(self):
        with self.assertRaises(ValueError):
            normalize_username(raw)
        with self.assertRaises(ValueError):
            canonical_key("username", raw)
    return test


class TestNormalizeUsernameFuzz(unittest.TestCase):
    pass


_register(TestNormalizeUsernameFuzz, "username_valid",
          COUNTS["username_valid"], 101, _make_username_valid)
_register(TestNormalizeUsernameFuzz, "username_invalid",
          COUNTS["username_invalid"], 202, _make_username_invalid)


# ---------------------------------------------------------- normalize_email

def _make_email_valid(i, rng):
    local = _rand_local(rng)
    if i % 10 == 9:  # unicode domain and punycode form must collide
        unicode_domain, puny_domain = _IDNA_PAIRS[(i // 10) % len(_IDNA_PAIRS)]
        raw = _variant(rng, f"{local}@{unicode_domain}", i % 3)
        expected = f"{local}@{puny_domain}"
        puny_raw = f"{local.upper()}@{puny_domain.upper()}"
    else:
        base = f"{local}@{_rand_domain(rng)}"
        raw = _variant(rng, base, i)
        expected = base
        puny_raw = None
    domain = expected.split("@")[1]

    def test(self):
        self.assertEqual(normalize_email(raw), expected)
        self.assertEqual(normalize_email(expected), expected)  # idempotent
        if puny_raw is not None:
            self.assertEqual(normalize_email(puny_raw), expected)
        # Documented policy: dots and plus-tags are NOT stripped.
        self.assertNotEqual(
            normalize_email(f"{local}+tag{i % 97}@{domain}"), expected)
        if len(local) >= 3 and local[1].isalnum():
            self.assertNotEqual(
                normalize_email(f"{local[0]}.{local[1:]}@{domain}"),
                expected)
    return test


def _make_email_invalid(i, rng):
    local = _rand_local(rng)
    domain = _rand_domain(rng)
    base = f"{local}@{domain}"
    template = i % 24
    pick = i // 24
    if template == 0:
        raw = base.replace("@", ".")
    elif template == 1:
        raw = f"{local}@@{domain}"
    elif template == 2:
        raw = f"{local}@localhost"
    elif template == 3:
        raw = f".{local}@{domain}"
    elif template == 4:
        raw = f"{local}.@{domain}"
    elif template == 5:
        raw = f"{local[:2]}..{local[2:]}@{domain}"
    elif template == 6:
        raw = f"{local}@example..com"
    elif template == 7:
        raw = f"{local}@.example.com"
    elif template == 8:
        raw = f"{local}@example.com."
    elif template == 9:
        raw = f"{local}@exam_ple.com"
    elif template == 10:
        raw = f"{local[:2]} {local[2:]}@{domain}"
    elif template == 11:
        raw = f"{local}@example.c"
    elif template == 12:
        raw = f"{local}@example.c0m"
    elif template == 13:
        raw = f"{local}@-example.com"
    elif template == 14:
        raw = f"{local}@example-.com"
    elif template == 15:
        raw = "a" * rng.randint(65, 80) + "@example.com"
    elif template == 16:  # total length > 254
        raw = local + "@" + ".".join(["a" * 63] * 4) + ".com"
    elif template == 17:
        raw = [None, 123, 4.5, True, b"a@x.com", ["a@x.com"]][pick % 6]
    elif template == 18:
        raw = f"@{domain}"
    elif template == 19:
        raw = f"{local}@"
    elif template == 20:  # control / whitespace inside local part
        raw = local[:2] + ["\x00", "\t", "\r", "\x1f", "\x7f"][pick % 5] \
            + local[2:] + "@" + domain
    elif template == 21:  # punctuation inside a domain label
        raw = f"{local}@exam{['!', '#', '$', '%', '^', '*'][pick % 6]}ple.com"
    elif template == 22:  # domain label longer than 63
        raw = f"{local}@{'a' * 64}.com"
    else:  # RFC-special characters inside local part / hyphenated TLD
        if pick % 2:
            raw = f"{local}@example.c-m"
        else:
            raw = local[:2] + [":", ";", "(", ")", "[", "]", "<",
                               ">", "\\", '"', ","][pick % 11] \
                + local[2:] + "@" + domain

    def test(self):
        with self.assertRaises(ValueError):
            normalize_email(raw)
        with self.assertRaises(ValueError):
            canonical_key("email", raw)
    return test


class TestNormalizeEmailFuzz(unittest.TestCase):
    pass


_register(TestNormalizeEmailFuzz, "email_valid",
          COUNTS["email_valid"], 303, _make_email_valid)
_register(TestNormalizeEmailFuzz, "email_invalid",
          COUNTS["email_invalid"], 404, _make_email_invalid)


# ------------------------------------------------------------ canonical_key

def _make_canonical(i, rng):
    username = _rand_username(rng)
    email = _rand_email(rng)
    reserved = _RESERVED_SORTED[(i // 8) % len(_RESERVED_SORTED)]
    scenario = i % 8
    pick = i // 8

    def test(self):
        if scenario == 0:
            self.assertEqual(
                canonical_key("username", _variant(rng, username, i)),
                "u:" + username)
        elif scenario == 1:
            self.assertEqual(
                canonical_key("email", _variant(rng, email, i)),
                "e:" + email)
        elif scenario == 2:
            kind = ["user", "mail", "Username", "EMAIL", "", None, 123,
                    " username", "email "][pick % 9]
            with self.assertRaises(ValueError):
                canonical_key(kind, username)
        elif scenario == 3:
            with self.assertRaises(ValueError):
                canonical_key("username", rng.choice(["ab", "-abc", "a b c",
                                                      "a" * 31]))
        elif scenario == 4:
            with self.assertRaises(ValueError):
                canonical_key("email", rng.choice(["no-at", "a@b", "a@@x.com",
                                                   "a b@x.com"]))
        elif scenario == 5:  # spelling variants collide on one key
            keys = {canonical_key("username", v) for v in
                    (username, username.upper(), f" {username} ",
                     _fullwidth(username))}
            self.assertEqual(keys, {"u:" + username})
            keys = {canonical_key("email", v) for v in
                    (email, email.upper(), f"\t{email} ")}
            self.assertEqual(keys, {"e:" + email})
        elif scenario == 6:  # namespaces are separate
            # Alphanumeric only: must be valid as both username and
            # email local part (a username may end in '.'/'..' etc.).
            stem = "".join(rng.choice(string.ascii_lowercase + string.digits)
                           for _ in range(rng.randint(4, 10)))
            u_key = canonical_key("username", stem)
            e_key = canonical_key("email", f"{stem}@example.com")
            self.assertTrue(u_key.startswith("u:"))
            self.assertTrue(e_key.startswith("e:"))
            self.assertNotEqual(u_key, e_key)
        else:  # reserved is store policy, not a normalisation failure
            self.assertEqual(
                canonical_key("username", reserved.upper()), "u:" + reserved)
            self.assertEqual(
                canonical_key("email", f"{reserved}@example.com"),
                f"e:{reserved}@example.com")
    return test


class TestCanonicalKeyFuzz(unittest.TestCase):
    pass


_register(TestCanonicalKeyFuzz, "canonical", COUNTS["canonical"], 505,
          _make_canonical)


# ------------------------------------------------------- claim / check etc.

def _make_claim(i, rng):
    username = _rand_username(rng)
    email = _rand_email(rng)
    reserved = _RESERVED_SORTED[(i // 10) % len(_RESERVED_SORTED)]
    shards = rng.choice([1, 2, 4, 8, 16])
    scenario = i % 10
    batch = rng.randint(5, 12)
    stem = "".join(rng.choice(string.ascii_lowercase) for _ in range(5))

    def test(self):
        store = _store(shards=shards)
        if scenario == 0:
            self.assertTrue(store.check_available("username", username))
            self.assertEqual(store.stats["bloom_negative"], 1)
            self.assertEqual(store.stats["exact_lookups"], 0)
            self.assertTrue(store.claim("username", username, "owner1"))
            self.assertFalse(store.check_available("username", username))
            self.assertFalse(store.claim("username", username, "owner2"))
            self.assertEqual(store.total_claimed, 1)
            self.assertEqual(store.stats["claims_won"], 1)
            self.assertEqual(store.stats["claims_lost"], 1)
        elif scenario == 1:  # username spelling variants collide
            self.assertTrue(store.claim("username", username.upper(), "o1"))
            for variant in (username, f" {username} ", _fullwidth(username)):
                self.assertFalse(store.check_available("username", variant))
                self.assertFalse(store.claim("username", variant, "o2"))
            self.assertEqual(store.total_claimed, 1)
        elif scenario == 2:  # email spelling variants collide
            self.assertTrue(store.claim("email", email.upper(), "o1"))
            for variant in (email, f"\t{email} ", _fullwidth(email)):
                self.assertFalse(store.check_available("email", variant))
                self.assertFalse(store.claim("email", variant, "o2"))
            self.assertEqual(store.total_claimed, 1)
        elif scenario == 3:  # username/email namespaces separate
            stem_name = "".join(
                rng.choice(string.ascii_lowercase + string.digits)
                for _ in range(rng.randint(4, 10)))
            self.assertTrue(store.claim("username", stem_name, "o1"))
            self.assertTrue(
                store.claim("email", f"{stem_name}@example.com", "o1"))
            self.assertEqual(store.total_claimed, 2)
        elif scenario == 4:  # reserved names: nothing works, no stats
            variant = rng.choice([reserved, reserved.upper(),
                                  f" {reserved} ", _fullwidth(reserved)])
            self.assertFalse(store.check_available("username", variant))
            self.assertFalse(store.claim("username", variant, "o1"))
            self.assertFalse(store.reserve("username", variant, "tok"))
            self.assertFalse(
                store.confirm_reservation("username", variant, "tok", "o1"))
            self.assertEqual(store.total_claimed, 0)
            self.assertEqual(set(store.stats.values()), {0})
            # ...but the same word as an email local part is fine.
            self.assertTrue(
                store.claim("email", f"{reserved}@example.com", "o1"))
            self.assertEqual(store.total_claimed, 1)
        elif scenario == 5:  # near-reserved names are claimable
            name = rng.choice([reserved + "1", reserved + "_x",
                               "x" + reserved, reserved + "s",
                               reserved + ".dev"])
            self.assertNotIn(name, RESERVED)
            self.assertTrue(store.check_available("username", name))
            self.assertTrue(store.claim("username", name, "o1"))
        elif scenario == 6:  # batch of distinct usernames
            names = [f"{stem}{i % 100}_{j}" for j in range(batch)]
            for name in names:
                self.assertTrue(store.claim("username", name, f"o-{name}"))
            for name in names:
                self.assertFalse(store.claim("username", name.upper(), "o2"))
                self.assertFalse(store.check_available("username", name))
            self.assertEqual(store.total_claimed, batch)
            self.assertEqual(store.stats["claims_won"], batch)
            self.assertEqual(store.stats["claims_lost"], batch)
        elif scenario == 7:  # batch of distinct emails
            emails = [f"{stem}{j}@example{j % 3}.com" for j in range(batch)]
            for addr in emails:
                self.assertTrue(store.claim("email", addr, "o1"))
            for addr in emails:
                self.assertFalse(store.claim("email", addr.upper(), "o2"))
            self.assertEqual(store.total_claimed, batch)
            self.assertEqual(store.stats["claims_won"], batch)
            self.assertEqual(store.stats["claims_lost"], batch)
        elif scenario == 8:  # advisory check: both see free, one claim wins
            self.assertTrue(store.check_available("username", username))
            self.assertTrue(store.check_available("username", username))
            self.assertEqual(store.stats["bloom_negative"], 2)
            self.assertTrue(store.claim("username", username, "first"))
            self.assertFalse(store.claim("username", username, "second"))
            self.assertEqual(store.total_claimed, 1)
        else:  # unusual but valid owners; same owner cannot re-claim
            owner = rng.choice([f"owner {i}", "öwner-✓", "o" * 100,
                                " owner "])
            self.assertTrue(store.claim("username", username, owner))
            self.assertFalse(store.claim("username", username, owner))
            self.assertFalse(store.check_available("username", username))
    return test


class TestClaimFuzz(unittest.TestCase):
    pass


_register(TestClaimFuzz, "claim", COUNTS["claim"], 606, _make_claim)


# ------------------------------------------------- reserve/confirm/release

def _make_reserve(i, rng):
    username = _rand_username(rng)
    other = _rand_username(rng)
    if other == username:
        other += "x"
    email = _rand_email(rng)
    shards = rng.choice([1, 2, 4, 8])
    start = rng.choice([0.0, 1000.0, -500.0, 12345.5])
    ttl = rng.choice([0.5, 1, 10, 60, 900])
    scenario = i % 12

    def test(self):
        clock = FakeClock(start)
        store = _store(clock=clock, shards=shards)
        if scenario == 0:  # reserve blocks everyone, confirm converts
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            self.assertFalse(store.check_available("username", username))
            self.assertFalse(store.claim("username", username, "other"))
            self.assertFalse(
                store.reserve("username", username, "tok2", ttl_s=ttl))
            self.assertEqual(store.total_claimed, 0)
            self.assertTrue(store.confirm_reservation(
                "username", username.upper(), "tok1", "o1"))
            self.assertFalse(store.check_available("username", username))
            self.assertEqual(store.total_claimed, 1)
            self.assertEqual(store.stats["claims_won"], 1)
            # A confirmed reservation cannot be confirmed again.
            self.assertFalse(store.confirm_reservation(
                "username", username, "tok1", "o1"))
        elif scenario == 1:  # wrong token: confirm/release are no-ops
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            self.assertFalse(store.confirm_reservation(
                "username", username, "wrong", "o1"))
            store.release_reservation("username", username, "wrong")
            self.assertFalse(store.check_available("username", username))
            self.assertTrue(store.confirm_reservation(
                "username", username, "tok1", "o1"))
        elif scenario == 2:  # release frees the name (Bloom entry stays)
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            store.release_reservation("username", username, "tok1")
            self.assertTrue(store.check_available("username", username))
            self.assertEqual(store.stats["exact_lookups"], 1)
            self.assertEqual(store.stats["bloom_negative"], 0)
            self.assertTrue(store.claim("username", username, "o1"))
            # Releasing a claimed / unknown name is a harmless no-op.
            store.release_reservation("username", username, "tok1")
            store.release_reservation("username", other, "tok1")
            self.assertFalse(store.check_available("username", username))
        elif scenario == 3:  # expiry frees the name for someone else
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            clock.t = start + ttl + 1
            self.assertTrue(store.check_available("username", username))
            self.assertTrue(store.claim("username", username, "o2"))
            self.assertFalse(store.confirm_reservation(
                "username", username, "tok1", "o1"))
        elif scenario == 4:  # exactly at expiry the hold is gone
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            clock.t = start + ttl
            self.assertFalse(store.confirm_reservation(
                "username", username, "tok1", "o1"))
            self.assertTrue(store.check_available("username", username))
            self.assertTrue(store.claim("username", username, "o2"))
        elif scenario == 5:  # just before expiry the hold still blocks
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            clock.t = start + ttl / 2
            self.assertFalse(store.check_available("username", username))
            self.assertFalse(store.claim("username", username, "other"))
            self.assertTrue(store.confirm_reservation(
                "username", username, "tok1", "o1"))
        elif scenario == 6:  # same-token re-reserve refreshes the TTL
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            clock.t = start + ttl * 0.9
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            clock.t = start + ttl * 1.8
            self.assertFalse(store.check_available("username", username))
            clock.t = start + ttl * 2.0
            self.assertTrue(store.check_available("username", username))
        elif scenario == 7:  # cannot reserve/confirm a claimed name
            self.assertTrue(store.claim("username", username, "o1"))
            self.assertFalse(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            self.assertFalse(store.confirm_reservation(
                "username", username, "tok1", "o2"))
            self.assertEqual(store.total_claimed, 1)
        elif scenario == 8:  # after expiry another token may reserve
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            clock.t = start + ttl + 1
            self.assertTrue(
                store.reserve("username", username, "tok2", ttl_s=ttl))
            self.assertFalse(store.confirm_reservation(
                "username", username, "tok1", "o1"))
            self.assertTrue(store.confirm_reservation(
                "username", username, "tok2", "o2"))
        elif scenario == 9:  # email reservation lifecycle, variant spellings
            self.assertTrue(store.reserve("email", email.upper(), "tok1",
                                          ttl_s=ttl))
            self.assertFalse(store.check_available("email", email))
            self.assertFalse(store.claim("email", email, "other"))
            self.assertTrue(store.confirm_reservation(
                "email", f" {email} ", "tok1", "o1"))
            self.assertFalse(store.check_available("email", email))
            self.assertEqual(store.total_claimed, 1)
        elif scenario == 10:  # reservations on distinct names independent
            self.assertTrue(
                store.reserve("username", username, "tok1", ttl_s=ttl))
            self.assertTrue(
                store.reserve("username", other, "tok2", ttl_s=ttl))
            store.release_reservation("username", username, "tok1")
            self.assertTrue(store.check_available("username", username))
            self.assertFalse(store.check_available("username", other))
            self.assertTrue(store.confirm_reservation(
                "username", other, "tok2", "o2"))
            self.assertEqual(store.total_claimed, 1)
        else:  # confirm without any reservation fails; claim still works
            self.assertFalse(store.confirm_reservation(
                "username", username, "tok1", "o1"))
            self.assertTrue(store.check_available("username", username))
            self.assertTrue(store.claim("username", username, "o1"))
            self.assertEqual(store.stats["claims_won"], 1)
    return test


class TestReservationFuzz(unittest.TestCase):
    pass


_register(TestReservationFuzz, "reserve", COUNTS["reserve"], 707,
          _make_reserve)


# --------------------------------------------------------- stats and shards

def _make_stats_shards(i, rng):
    username = _rand_username(rng)
    reserved = _RESERVED_SORTED[(i // 9) % len(_RESERVED_SORTED)]
    scenario = i % 9
    batch = rng.randint(6, 20)
    stem = "".join(rng.choice(string.ascii_lowercase) for _ in range(5))

    def test(self):
        if scenario == 0:  # fresh store: shard count, zeroed stats
            n = rng.choice([1, 2, 3, 5, 7, 16, 64, 100])
            store = _store(shards=n, capacity=16)
            self.assertEqual(len(store._shards), n)
            self.assertEqual(store.total_claimed, 0)
            self.assertEqual(store.stats, {"bloom_negative": 0,
                                           "exact_lookups": 0,
                                           "claims_won": 0,
                                           "claims_lost": 0})
            for shard in store._shards:
                self.assertEqual(len(shard.exact), 0)
                self.assertEqual(len(shard.reservations), 0)
        elif scenario == 1:  # routing is deterministic per canonical key
            store = _store(rng)
            key = canonical_key("username", username)
            shard = store._shard_for(key)
            self.assertIs(store._shard_for(key), shard)
            self.assertIs(store._shard_for(
                canonical_key("username", username.upper())), shard)
            self.assertIn(shard, store._shards)
            store.claim("username", username, "o1")
            self.assertEqual(shard.exact.get(key), "o1")
            self.assertEqual(sum(len(s.exact) for s in store._shards), 1)
        elif scenario == 2:  # distribution: every key in exactly one shard
            store = _store(shards=rng.choice([2, 4, 8, 16]))
            names = [f"dist{i % 100}_{j}" for j in range(48)]
            for name in names:
                self.assertTrue(store.claim("username", name, "o"))
            per_shard = [len(s.exact) for s in store._shards]
            self.assertEqual(sum(per_shard), 48)
            self.assertEqual(store.total_claimed, 48)
            all_keys = [k for s in store._shards for k in s.exact]
            self.assertEqual(len(all_keys), len(set(all_keys)))
            self.assertEqual(set(all_keys),
                             {canonical_key("username", n) for n in names})
            self.assertGreaterEqual(sum(1 for c in per_shard if c), 2)
            # Reservations do not count as claimed.
            for j in range(5):
                self.assertTrue(
                    store.reserve("username", f"held{i % 100}_{j}", "tok"))
            self.assertEqual(store.total_claimed, 48)
            self.assertEqual(sum(len(s.reservations)
                                 for s in store._shards), 5)
        elif scenario == 3:  # fresh checks are Bloom negatives, no exact
            store = _store(rng)
            for j in range(batch):
                self.assertTrue(
                    store.check_available("username", f"{stem}{j}free"))
            self.assertEqual(store.stats["bloom_negative"], batch)
            self.assertEqual(store.stats["exact_lookups"], 0)
        elif scenario == 4:  # claimed checks go to the exact store
            store = _store(rng)
            store.claim("username", username, "o1")
            for _ in range(batch):
                self.assertFalse(store.check_available("username", username))
            self.assertEqual(store.stats["exact_lookups"], batch)
            self.assertEqual(store.stats["bloom_negative"], 0)
        elif scenario == 5:  # every valid non-reserved check is counted once
            store = _store(rng, capacity=16)  # tiny Bloom: false positives
            for j in range(30):
                store.claim("username", f"{stem}taken{j}", "o")
            checks = 0
            for j in range(30):
                self.assertFalse(
                    store.check_available("username", f"{stem}taken{j}"))
                checks += 1
            for j in range(30):  # free names stay available despite Bloom
                self.assertTrue(
                    store.check_available("username", f"{stem}free{j}"))
                checks += 1
            self.assertEqual(store.stats["bloom_negative"]
                             + store.stats["exact_lookups"], checks)
            self.assertGreater(store.stats["exact_lookups"], 0)
        elif scenario == 6:  # won/lost accounting; reserved/invalid excluded
            store = _store(rng)
            names = [f"{stem}{j}" for j in range(batch)]
            for name in names:
                store.claim("username", name, "o1")
            for name in names:
                store.claim("username", name, "o2")
            self.assertFalse(store.claim("username", reserved, "o3"))
            with self.assertRaises(ValueError):
                store.claim("username", "!!bad!!", "o3")
            self.assertEqual(store.stats["claims_won"], batch)
            self.assertEqual(store.stats["claims_lost"], batch)
            self.assertEqual(store.total_claimed, batch)
        elif scenario == 7:  # reserved/invalid operations bump no stats
            store = _store(rng)
            self.assertFalse(store.check_available("username", reserved))
            self.assertFalse(store.claim("username", reserved, "o"))
            self.assertFalse(store.reserve("username", reserved, "tok"))
            self.assertFalse(store.confirm_reservation(
                "username", reserved, "tok", "o"))
            with self.assertRaises(ValueError):
                store.check_available("username", "!!bad!!")
            with self.assertRaises(ValueError):
                store.check_available("bogus-kind", username)
            self.assertEqual(set(store.stats.values()), {0})
            self.assertEqual(store.total_claimed, 0)
        else:  # mixed kinds: per-shard sums track total_claimed
            store = _store(rng)
            for j in range(batch):
                self.assertTrue(
                    store.claim("username", f"{stem}u{j}", "o"))
                self.assertTrue(
                    store.claim("email", f"{stem}e{j}@example.com", "o"))
            self.assertEqual(store.total_claimed, 2 * batch)
            self.assertEqual(sum(len(s.exact) for s in store._shards),
                             store.total_claimed)
            self.assertTrue(store.reserve("username", f"{stem}held", "tok"))
            self.assertEqual(store.total_claimed, 2 * batch)
            self.assertTrue(store.confirm_reservation(
                "username", f"{stem}held", "tok", "o"))
            self.assertEqual(store.total_claimed, 2 * batch + 1)
            self.assertEqual(sum(len(s.exact) for s in store._shards),
                             store.total_claimed)
    return test


class TestStatsAndShardsFuzz(unittest.TestCase):
    pass


_register(TestStatsAndShardsFuzz, "stats_shards", COUNTS["stats_shards"],
          808, _make_stats_shards)


# -------------------------------------------------------------- concurrency

def _race(workers):
    """Run worker callables simultaneously; return (results, errors)."""
    barrier = threading.Barrier(len(workers))
    results = [None] * len(workers)
    errors = []

    def run(idx, fn):
        try:
            barrier.wait(timeout=10)
            results[idx] = fn()
        except Exception as exc:  # surfaced by the asserting test
            errors.append(exc)

    threads = [threading.Thread(target=run, args=(idx, fn))
               for idx, fn in enumerate(workers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert not any(t.is_alive() for t in threads), "worker thread hung"
    return results, errors


def _make_concurrency(i, rng):
    username = _rand_username(rng)
    shards = rng.choice([1, 4, 8])
    scenario = i % 5
    n = 8

    def test(self):
        store = _store(shards=shards)
        if scenario == 0:  # same name: exactly one winner
            results, errors = _race([
                (lambda j=j: store.claim("username", username.upper()
                                         if j % 2 else username,
                                         f"owner{j}"))
                for j in range(n)])
            self.assertEqual(errors, [])
            self.assertEqual(sum(results), 1)
            self.assertEqual(store.total_claimed, 1)
            self.assertEqual(store.stats["claims_won"], 1)
            self.assertEqual(store.stats["claims_lost"], n - 1)
            self.assertFalse(store.check_available("username", username))
        elif scenario == 1:  # distinct names: everyone wins
            results, errors = _race([
                (lambda j=j: store.claim("username", f"{username}{j}",
                                         f"owner{j}"))
                for j in range(n)])
            self.assertEqual(errors, [])
            self.assertEqual(sum(results), n)
            self.assertEqual(store.total_claimed, n)
            self.assertEqual(store.stats["claims_won"], n)
            self.assertEqual(store.stats["claims_lost"], 0)
        elif scenario == 2:  # reserve race: exactly one holder, who confirms
            results, errors = _race([
                (lambda j=j: store.reserve("username", username,
                                           f"tok{j}", ttl_s=900))
                for j in range(n)])
            self.assertEqual(errors, [])
            self.assertEqual(sum(results), 1)
            self.assertFalse(store.check_available("username", username))
            winner = results.index(True)
            self.assertTrue(store.confirm_reservation(
                "username", username, f"tok{winner}", "owner"))
            self.assertEqual(store.total_claimed, 1)
        elif scenario == 3:  # confirm race on one reservation: one winner
            self.assertTrue(store.reserve("username", username, "tok",
                                          ttl_s=900))
            results, errors = _race([
                (lambda j=j: store.confirm_reservation(
                    "username", username, "tok", f"owner{j}"))
                for j in range(n)])
            self.assertEqual(errors, [])
            self.assertEqual(sum(results), 1)
            self.assertEqual(store.total_claimed, 1)
            self.assertEqual(store.stats["claims_won"], 1)
        else:  # claim-vs-reserve race: exactly one side succeeds overall
            workers = [
                (lambda j=j: store.claim("username", username, f"owner{j}"))
                for j in range(n // 2)] + [
                (lambda j=j: store.reserve("username", username,
                                           f"tok{j}", ttl_s=900))
                for j in range(n // 2)]
            results, errors = _race(workers)
            self.assertEqual(errors, [])
            self.assertEqual(sum(results), 1)
            self.assertFalse(store.check_available("username", username))
            self.assertIn(store.total_claimed, (0, 1))
    return test


class TestConcurrencyFuzz(unittest.TestCase):
    pass


_register(TestConcurrencyFuzz, "concurrency", COUNTS["concurrency"], 909,
          _make_concurrency)


# --------------------------------------------------------------- validation

def _make_validation(i, rng):
    username = _rand_username(rng)
    scenario = i % 10
    pick = i // 10

    def test(self):
        if scenario == 0:  # valid constructor shapes, incl. integral floats
            n = [1, 2, 3, 7, 64, 1.0, 4.0, 16.0][pick % 8]
            store = ShardedUniquenessStore(
                num_shards=n, bloom_capacity_per_shard=16.0)
            self.assertEqual(len(store._shards), int(n))
            self.assertTrue(store.claim("username", username, "o1"))
            self.assertEqual(store.total_claimed, 1)
        elif scenario == 1:  # invalid num_shards
            bad = [0, -1, 1.5, "4", None, True, False,
                   math.inf, -math.inf, math.nan][pick % 10]
            with self.assertRaises(ValueError):
                ShardedUniquenessStore(num_shards=bad,
                                       bloom_capacity_per_shard=16)
        elif scenario == 2:  # invalid Bloom capacity
            bad = [0, -5, 1.5, True, "x", None,
                   math.inf, math.nan][pick % 8]
            with self.assertRaises(ValueError):
                ShardedUniquenessStore(num_shards=2,
                                       bloom_capacity_per_shard=bad)
        elif scenario == 3:  # fp_rate: valid range works, rest ValueError
            if pick % 2:
                store = ShardedUniquenessStore(
                    num_shards=2, bloom_capacity_per_shard=16,
                    fp_rate=[0.001, 0.01, 0.1, 0.5][pick % 4])
                self.assertTrue(store.claim("username", username, "o1"))
            else:
                bad = [0, 1, -0.1, 1.5, math.inf, math.nan,
                       "0.01", None, True][pick % 9]
                with self.assertRaises(ValueError):
                    ShardedUniquenessStore(num_shards=2,
                                           bloom_capacity_per_shard=16,
                                           fp_rate=bad)
        elif scenario == 4:  # invalid owner: no state change, name free after
            store = _store(rng)
            bad = ["", " ", "\t\n", None, 123, b"owner", []][pick % 7]
            with self.assertRaises(ValueError):
                store.claim("username", username, bad)
            self.assertEqual(store.total_claimed, 0)
            self.assertEqual(set(store.stats.values()), {0})
            self.assertTrue(store.claim("username", username, "o1"))
        elif scenario == 5:  # invalid confirm owner keeps reservation alive
            store = _store(rng)
            self.assertTrue(store.reserve("username", username, "tok"))
            bad = ["", "  ", None, 42, b"owner"][pick % 5]
            with self.assertRaises(ValueError):
                store.confirm_reservation("username", username, "tok", bad)
            self.assertFalse(store.check_available("username", username))
            self.assertTrue(store.confirm_reservation(
                "username", username, "tok", "o1"))
        elif scenario == 6:  # invalid reserve token: nothing held
            store = _store(rng)
            bad = ["", " ", "\t", None, 123, b"tok", []][pick % 7]
            with self.assertRaises(ValueError):
                store.reserve("username", username, bad)
            self.assertTrue(store.check_available("username", username))
            self.assertTrue(store.claim("username", username, "o1"))
        elif scenario == 7:  # invalid ttl: nothing held
            store = _store(rng)
            bad = [0, -1, -0.5, math.inf, -math.inf, math.nan,
                   "60", None, True, False][pick % 10]
            with self.assertRaises(ValueError):
                store.reserve("username", username, "tok", ttl_s=bad)
            self.assertTrue(store.check_available("username", username))
            self.assertTrue(store.reserve("username", username, "tok",
                                          ttl_s=60))
        elif scenario == 8:  # unknown kind rejected by every operation
            store = _store(rng)
            kind = ["user", "Username", "", None, 123][pick % 5]
            op = pick % 5
            with self.assertRaises(ValueError):
                if op == 0:
                    store.check_available(kind, username)
                elif op == 1:
                    store.claim(kind, username, "o1")
                elif op == 2:
                    store.reserve(kind, username, "tok")
                elif op == 3:
                    store.confirm_reservation(kind, username, "tok", "o1")
                else:
                    store.release_reservation(kind, username, "tok")
            self.assertEqual(store.total_claimed, 0)
            self.assertEqual(set(store.stats.values()), {0})
            self.assertTrue(store.claim("username", username, "o1"))
        else:  # invalid raw value rejected by every operation, no state
            store = _store(rng)
            kind, raw = [("username", "!!bad!!"), ("username", "ab"),
                         ("email", "not-an-email"),
                         ("email", "a@b")][pick % 4]
            op = pick % 5
            with self.assertRaises(ValueError):
                if op == 0:
                    store.check_available(kind, raw)
                elif op == 1:
                    store.claim(kind, raw, "o1")
                elif op == 2:
                    store.reserve(kind, raw, "tok")
                elif op == 3:
                    store.confirm_reservation(kind, raw, "tok", "o1")
                else:
                    store.release_reservation(kind, raw, "tok")
            self.assertEqual(store.total_claimed, 0)
            self.assertEqual(set(store.stats.values()), {0})
            self.assertTrue(store.claim("username", username, "o1"))
    return test


class TestValidationFuzz(unittest.TestCase):
    pass


_register(TestValidationFuzz, "validation", COUNTS["validation"], 1010,
          _make_validation)


class TestGeneratedCountMeta(unittest.TestCase):
    def test_generated_method_count(self):
        suite = unittest.TestLoader().loadTestsFromModule(
            sys.modules[__name__])
        # 10,500 generated methods + this meta-test.
        self.assertEqual(suite.countTestCases(), GENERATED_COUNT + 1)
        self.assertGreater(GENERATED_COUNT, 10000)


if __name__ == "__main__":
    unittest.main()
