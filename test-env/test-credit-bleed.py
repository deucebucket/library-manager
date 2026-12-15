#!/usr/bin/env python3
"""Issue #319: transcript text bleeding into Skaldleita narrator/title values.

Real values from the e2e run (before skaldleita#190) plus names that must not
be damaged. LM cleans these defensively because the value becomes a folder name.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from library_manager.providers.bookdb import _sanitize_api_response  # noqa: E402
from library_manager.utils.validation import strip_credit_bleed  # noqa: E402

passed = 0
failed = 0


def check(name, cond, details=""):
    global passed, failed
    if cond:
        passed += 1
        print(f"  PASS {name}")
    else:
        failed += 1
        print(f"  FAIL {name} {details}")


CASES = [
    # (field, raw, expected)
    ('narrator', 'David Hartley Margolin For These', 'David Hartley Margolin'),
    ('narrator', 'Kate Redding T', 'Kate Redding'),
    ('narrator', 'Kate Redding TALES', 'Kate Redding'),
    ('narrator', 'Scott Brick. Chapter One', 'Scott Brick'),
    ('narrator', 'Ray Porter With Performances By', 'Ray Porter'),
    ('title', 'Perfect Shadow. Created', 'Perfect Shadow'),
    ('title', 'The Way of Kings. Written by Brandon Sanderson', 'The Way of Kings'),
    ('title', 'Dune. Narrated by Scott Brick', 'Dune'),
    # Must stay untouched
    ('narrator', 'Dylan Lynch', 'Dylan Lynch'),
    ('narrator', 'Michael Kramer and Kate Reading', 'Michael Kramer and Kate Reading'),
    ('narrator', 'Malcolm X', 'Malcolm X'),
    ('narrator', 'Jim Dale', 'Jim Dale'),
    ('narrator', 'Ralph Van Dyke', 'Ralph Van Dyke'),
    # Review of #329: initials, abbreviations, co-narrators and real credits
    ('narrator', 'R.C. Bray', 'R.C. Bray'),
    ('narrator', 'P.J. Ochlan', 'P.J. Ochlan'),
    ('narrator', 'Dr. Jane Smith', 'Dr. Jane Smith'),
    ('narrator', 'John Smith Jr. and Mary Jones', 'John Smith Jr. and Mary Jones'),
    ('narrator', 'Kate Reading, RC Bray', 'Kate Reading, RC Bray'),
    ('narrator', 'Ray Porter, BBC Radio Full Cast', 'Ray Porter, BBC Radio Full Cast'),
    ('narrator', 'Rob Inglis with Full Cast', 'Rob Inglis with Full Cast'),
    ('narrator', 'Stephen Fry and The Full Cast', 'Stephen Fry and The Full Cast'),
    ('narrator', 'Jim Dale, Read', 'Jim Dale, Read'),
    ('narrator', 'Ursula K. Le Guin', 'Ursula K. Le Guin'),
    ('narrator', 'Kate Redding and For These', 'Kate Redding'),
    ('title', 'Mr. Mercedes', 'Mr. Mercedes'),
    ('title', 'Dr. Sleep', 'Dr. Sleep'),
    ('title', 'Magic Kingdom for Sale - Sold!', 'Magic Kingdom for Sale - Sold!'),
    ('title', 'The Fellowship of the Ring', 'The Fellowship of the Ring'),
    ('title', 'For Whom the Bell Tolls', 'For Whom the Bell Tolls'),
    ('title', 'A Perfect Shadow', 'A Perfect Shadow'),
]

print("\n--- strip_credit_bleed ---")
for field, raw, expected in CASES:
    got = strip_credit_bleed(raw, field)
    check(f"{field} {raw!r} -> {expected!r}", got == expected, f"got: {got!r}")

check("None stays None", strip_credit_bleed(None, 'narrator') is None)

print("\n--- applied to Skaldleita identify results ---")
result = _sanitize_api_response({'author': 'Anne Rice', 'title': 'Perfect Shadow. Created',
                                 'narrator': 'David Hartley Margolin For These'}, context='SKALDLEITA')
check("SKALDLEITA title cleaned", result['title'] == 'Perfect Shadow', f"got: {result['title']!r}")
check("SKALDLEITA narrator cleaned", result['narrator'] == 'David Hartley Margolin',
      f"got: {result['narrator']!r}")
check("SKALDLEITA author untouched", result['author'] == 'Anne Rice')

other = _sanitize_api_response({'title': 'Perfect Shadow. Created'})
check("non-audio responses untouched", other['title'] == 'Perfect Shadow. Created', f"got: {other['title']!r}")

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
