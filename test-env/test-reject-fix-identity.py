#!/usr/bin/env python3
"""Issue #320: rejecting a proposal must not leave the rejected identity behind.

E2e repro: rejecting "Brent Weeks / Perfect Shadow. Created" kept that wrong
author/title as the book's identity, plus the rejected Skaldleita book ID in
the profile, so the corrections feed could target the book as that other book.
"""
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app as app_module  # noqa: E402
from library_manager import database  # noqa: E402
from library_manager.utils.skaldleita_identity import skaldleita_identity  # noqa: E402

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


REJECTED_PROFILE = {
    'author': {'value': 'Brent Weeks', 'source': 'bookdb_audio', 'confidence': 85},
    'title': {'value': 'Perfect Shadow. Created', 'source': 'bookdb_audio', 'confidence': 85},
    'narrator': {'value': 'Dylan Lynch', 'source': 'bookdb_audio', 'confidence': 80},
    'book_id': '5730360',
    'skaldleita_book_id': '5730360',
    'skaldleita_source_url': 'https://bookdb.deucebucket.com',
    'detected_language': 'en',
    'languages': ['en'],
    'overall_confidence': 95,
    'verification_layers_used': ['audio', 'ai', 'api'],
}
OLD_TITLE = '[audiobookbay] A.Perfect.Shadow.Night.Angel.0.5.Brent.Weeks.M4B'


def add_proposal(cursor, index):
    path = f'/library/{OLD_TITLE}-{index}'
    cursor.execute('''INSERT INTO books (path, current_author, current_title, status, profile)
                      VALUES (?, 'Brent Weeks', 'Perfect Shadow. Created', 'pending_fix', ?)''',
                   (path, json.dumps(REJECTED_PROFILE)))
    book_id = cursor.lastrowid
    cursor.execute('''INSERT INTO history (book_id, old_author, old_title, new_author, new_title,
                                           old_path, new_path, status)
                      VALUES (?, NULL, ?, 'Brent Weeks', 'Perfect Shadow. Created', ?, ?, 'pending_fix')''',
                   (book_id, OLD_TITLE, path, '/library/Brent Weeks/Perfect Shadow. Created'))
    return book_id, cursor.lastrowid


def book(book_id):
    conn = database.get_db()
    row = conn.execute('SELECT current_author, current_title, status, profile FROM books WHERE id = ?',
                       (book_id,)).fetchone()
    conn.close()
    return row['current_author'], row['current_title'], row['status'], json.loads(row['profile'])


def assert_identity_cleared(label, book_id, expected_status):
    author, title, status, profile = book(book_id)
    check(f"{label}: author restored to pre-proposal value", author is None, f"got: {author!r}")
    check(f"{label}: title restored to pre-proposal value", title == OLD_TITLE, f"got: {title!r}")
    check(f"{label}: status is {expected_status}", status == expected_status, f"got: {status}")
    check(f"{label}: no Skaldleita identity remains",
          not skaldleita_identity(profile).get('skaldleita_book_id') and 'skaldleita_source_url' not in profile,
          f"got: {profile}")
    check(f"{label}: rejected book_id removed", 'book_id' not in profile, f"got: {profile.get('book_id')}")
    check(f"{label}: rejected metadata fields removed",
          not any(k in profile for k in ('author', 'title', 'narrator')), f"got: {sorted(profile)}")
    check(f"{label}: rejected verdict (confidence, layers) removed",
          'overall_confidence' not in profile and 'verification_layers_used' not in profile,
          f"got: {sorted(profile)}")
    check(f"{label}: user/audio language data kept",
          profile.get('languages') == ['en'] and profile.get('detected_language') == 'en',
          f"got: {profile}")


with tempfile.TemporaryDirectory() as tmp:
    db_path = Path(tmp) / 'library.db'
    database.set_db_path(str(db_path))
    database.init_db(str(db_path))
    client = app_module.app.test_client()

    conn = database.get_db()
    c = conn.cursor()
    single_book, single_history = add_proposal(c, 1)
    all_books = [add_proposal(c, i)[0] for i in (2, 3)]
    conn.commit()
    conn.close()

    print("\n--- Single reject ---")
    response = client.post(f'/api/reject_fix/{single_history}')
    check("reject_fix succeeds", response.status_code == 200 and response.json.get('success'),
          f"got: {response.status_code} {response.get_data(as_text=True)[:200]}")
    assert_identity_cleared("reject_fix", single_book, 'verified')

    print("\n--- Reject all ---")
    response = client.post('/api/reject_all_pending')
    check("reject_all_pending succeeds", response.status_code == 200 and response.json.get('rejected') == 2,
          f"got: {response.status_code} {response.get_data(as_text=True)[:200]}")
    for book_id in all_books:
        assert_identity_cleared(f"reject_all book {book_id}", book_id, 'pending')

    print("\n--- An applied fix cannot be rejected ---")
    conn = database.get_db()
    c = conn.cursor()
    applied_book, applied_history = add_proposal(c, 4)
    c.execute("UPDATE history SET status = 'fixed' WHERE id = ?", (applied_history,))
    c.execute("UPDATE books SET status = 'fixed', current_title = 'Applied Title' WHERE id = ?", (applied_book,))
    conn.commit()
    conn.close()
    response = client.post(f'/api/reject_fix/{applied_history}')
    check("reject of a fixed row is refused", response.status_code == 409 and not response.json.get('success'),
          f"got: {response.status_code} {response.get_data(as_text=True)[:200]}")
    conn = database.get_db()
    still = conn.execute('SELECT status FROM history WHERE id = ?', (applied_history,)).fetchone()
    applied = conn.execute('SELECT current_title, status FROM books WHERE id = ?', (applied_book,)).fetchone()
    conn.close()
    check("applied history row (and its receipt link) kept", still is not None and still['status'] == 'fixed')
    check("applied book untouched", applied['current_title'] == 'Applied Title' and applied['status'] == 'fixed',
          f"got: {dict(applied)}")

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
