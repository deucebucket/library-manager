#!/usr/bin/env python3
"""Issue #339: Library's default "All" view must give each row its history id.

The row actions (Apply / Reject / Undo / Dismiss) post item.id to endpoints
that take a history (fix) id. The All view used the book id, so with book 2
holding fix #1 and book 6 holding fix #2, Apply on book 2 applied book 6's fix.
"""
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app as app_module  # noqa: E402
from library_manager import database  # noqa: E402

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


with tempfile.TemporaryDirectory() as tmp:
    lib = Path(tmp) / 'library'
    lib.mkdir()
    db_path = Path(tmp) / 'library.db'
    database.set_db_path(str(db_path))
    database.init_db(str(db_path))
    config = {'library_paths': [str(lib)], 'naming_format': 'author/title'}
    app_module.load_config = lambda: dict(config)
    app_module.get_cached_orphans = lambda *a, **k: []

    conn = database.get_db()
    c = conn.cursor()
    books = {}
    for name in ('Alpha', 'Witcher', 'Gamma', 'Delta', 'Epsilon', 'Storms', 'Eta', 'Theta', 'Iota', 'Kappa'):
        c.execute('''INSERT INTO books (path, current_author, current_title, status)
                     VALUES (?, 'Author', ?, 'verified')''', (str(lib / 'Author' / name), name))
        books[name] = c.lastrowid
    assert books['Witcher'] == 2 and books['Storms'] == 6

    def add_history(book, status, new_title):
        c.execute('''INSERT INTO history (book_id, old_author, old_title, new_author, new_title,
                                          old_path, new_path, status)
                     VALUES (?, 'Author', ?, 'Author', ?, ?, ?, ?)''',
                  (books[book], book, new_title, str(lib / 'Author' / book),
                   str(lib / 'Author' / new_title), status))
        return c.lastrowid

    witcher_fix = add_history('Witcher', 'pending_fix', 'The Last Wish')      # history 1 for book 2
    storms_fix = add_history('Storms', 'pending_fix', 'Season of Storms II')  # history 2 for book 6
    # A book with an old applied fix AND a newer pending fix: one row, the pending one.
    add_history('Gamma', 'fixed', 'Gamma Old')
    gamma_pending = add_history('Gamma', 'pending_fix', 'Gamma New')
    # A book with an error then a later fixed entry: one row, the newest (fixed).
    add_history('Delta', 'error', 'Delta Err')
    delta_fixed = add_history('Delta', 'fixed', 'Delta Done')
    # Review findings: a pending fix older than a later entry still wins, and a
    # fixed book's Undo targets its applied fix, not a later 'undone'/'error' row.
    theta_pending = add_history('Theta', 'pending_fix', 'Theta New')
    add_history('Theta', 'error', 'Theta Err')
    iota_fixed = add_history('Iota', 'fixed', 'Iota Done')
    add_history('Iota', 'undone', 'Iota Done')
    kappa_fixed = add_history('Kappa', 'fixed', 'Kappa Done')
    add_history('Kappa', 'error', 'Kappa Err')
    c.execute("UPDATE books SET status = 'fixed' WHERE id IN (?, ?)", (books['Iota'], books['Kappa']))
    for name in ('Witcher', 'Storms', 'Gamma', 'Theta'):
        c.execute("UPDATE books SET status = 'pending_fix' WHERE id = ?", (books[name],))
    c.execute("UPDATE books SET status = 'fixed' WHERE id = ?", (books['Delta'],))
    conn.commit()
    conn.close()

    client = app_module.app.test_client()
    data = client.get('/api/library').get_json()
    rows = {}
    for item in data['items']:
        rows.setdefault(item['book_id'], []).append(item)

    check("one row per book (no duplicates from multiple history rows)",
          all(len(v) == 1 for v in rows.values()), f"got: { {k: len(v) for k, v in rows.items()} }")
    witcher = rows[books['Witcher']][0]
    storms = rows[books['Storms']][0]
    gamma = rows[books['Gamma']][0]
    delta = rows[books['Delta']][0]
    alpha = rows[books['Alpha']][0]
    check("Witcher row id is its fix id (1), not its book id (2)",
          witcher['id'] == witcher_fix and witcher['book_id'] == 2, f"got: {witcher['id']}/{witcher['book_id']}")
    check("Storms row id is its fix id (2), not its book id (6)",
          storms['id'] == storms_fix and storms['book_id'] == 6, f"got: {storms['id']}/{storms['book_id']}")
    check("book with fixed + pending shows the pending fix",
          gamma['type'] == 'pending_fix' and gamma['id'] == gamma_pending and gamma['new_title'] == 'Gamma New',
          f"got: {gamma}")
    check("book with error then fixed shows the newest (fixed) entry",
          delta['id'] == delta_fixed and delta['type'] == 'fixed', f"got: {delta}")
    check("book without history keeps its book id", alpha['id'] == books['Alpha'] and alpha['type'] == 'book',
          f"got: {alpha}")

    theta = rows[books['Theta']][0]
    iota = rows[books['Iota']][0]
    kappa = rows[books['Kappa']][0]
    check("an older pending fix beats a newer error row",
          theta['id'] == theta_pending and theta['type'] == 'pending_fix', f"got: {theta}")
    check("fixed book: Undo targets the applied fix, not a later 'undone' row",
          iota['id'] == iota_fixed and iota['type'] == 'fixed', f"got: {iota['id']} {iota['type']}")
    check("fixed book: Undo targets the applied fix, not a later 'error' row",
          kappa['id'] == kappa_fixed and kappa['type'] == 'fixed', f"got: {kappa['id']} {kappa['type']}")

    for sort in ('status', 'author', 'title'):
        r = client.get(f'/api/library?sort={sort}')
        check(f"All view sorts by {sort} without error", r.status_code == 200, f"got: {r.status_code}")

    # The real consequence: Reject on the Witcher row must reject the Witcher fix.
    r = client.post(f"/api/reject_fix/{witcher['id']}")
    check("reject via the Witcher row succeeds", r.status_code == 200 and r.get_json().get('success'),
          f"got: {r.status_code} {r.get_data(as_text=True)[:200]}")
    conn = database.get_db()
    statuses = dict(conn.execute('SELECT book_id, status FROM history WHERE status = ?',
                                 ('pending_fix',)).fetchall())
    conn.close()
    check("the Witcher fix is gone", books['Witcher'] not in statuses, f"pending: {statuses}")
    check("the Season of Storms fix is untouched", statuses.get(books['Storms']) == 'pending_fix',
          f"pending: {statuses}")

    # The Pending filter and the All view agree on the id.
    pending = {i['book_id']: i['id'] for i in client.get('/api/library?filter=pending').get_json()['items']}
    check("All view and Pending filter give the same fix id",
          pending.get(books['Storms']) == storms['id'], f"pending: {pending}, all: {storms['id']}")

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
