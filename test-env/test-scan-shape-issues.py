#!/usr/bin/env python3
"""Issue #322: Author/Title folders must not pass the scan on shape alone.

`The Witcher/last wish unabridged` was counted "already correct" and never
queued, because "The Witcher" matched the First Last name pattern and nothing
flagged a lowercase or edition-tagged title.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import app  # noqa: E402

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


print("\n--- the e2e repro is queued ---")
issues = app.analyze_author('The Witcher') + app.analyze_title('last wish unabridged', 'The Witcher')
check("The Witcher/last wish unabridged has issues", bool(issues), f"got: {issues}")
check("article-led author flagged", 'author_starts_with_article' in app.analyze_author('The Witcher'))
check("A Song still queued by existing checks", bool(app.analyze_author('A Song')))
for corporate in ('The Arbinger Institute', 'The Great Courses', 'The Teaching Company', 'An Lu'):
    check(f"real author {corporate!r} not flagged by the article rule",
          'author_starts_with_article' not in app.analyze_author(corporate), f"got: {app.analyze_author(corporate)}")
check("lowercase title flagged", 'title_all_lowercase' in app.analyze_title('last wish', 'Andrzej Sapkowski'))
check("edition word flagged", 'edition_words_in_title' in app.analyze_title('The Last Wish Unabridged', 'Andrzej Sapkowski'))
check("parenthesised edition flagged", 'edition_words_in_title' in app.analyze_title('The Last Wish (Abridged)', 'Andrzej Sapkowski'))

print("\n--- clean libraries stay clean ---")
CLEAN = [
    ('Andrzej Sapkowski', 'Season of Storms'),
    ('Stephen King', 'It'),
    ('Terry Pratchett', 'Mort'),
    ('Ursula K. Le Guin', 'A Wizard of Earthsea'),
    ('Brandon Sanderson', 'The Way of Kings'),
    ('J.R.R. Tolkien', 'The Hobbit'),
    ('Brent Weeks', 'A Perfect Shadow'),
    ('Haruki Murakami', '1Q84'),
    ('Andrew Scott', 'The Unabridgeable Self'),
    ('Rin Usami', 'Oshi, moyu'),
    ('Mieko Kawakami', '夏物語'),
]
for author, title in CLEAN:
    found = app.analyze_author(author) + app.analyze_title(title, author)
    check(f"{author} / {title} has no issues", not found, f"got: {found}")

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
