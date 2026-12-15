#!/usr/bin/env python3
"""Issue #327: a History Undo interrupted by a hard kill is reconciled at startup.

Before: files could be back at the original path while books.path/history still
said 'fixed', and startup recovery only looked at 'applying' rows.
"""
import importlib.util
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

_spec = importlib.util.spec_from_file_location('apply_fix_fixtures', HERE / 'test-apply-fix-atomicity.py')
fixtures = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fixtures)

app_module = fixtures.app_module
database = fixtures.database
from library_manager.file_transactions import (  # noqa: E402
    build_file_inventory,
    mark_undo_started,
    recover_interrupted_undos,
    rollback_filesystem_move,
    store_inventory,
)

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


class Killed(BaseException):
    """Stands in for SIGKILL/power loss: no `except Exception` handler sees it."""


def rows(case):
    conn = database.get_db()
    history = conn.execute('SELECT * FROM history WHERE id = ?', (case['history_id'],)).fetchone()
    book = conn.execute('SELECT * FROM books WHERE id = ?', (case['book_id'],)).fetchone()
    op = conn.execute('SELECT * FROM file_operations WHERE history_id = ? ORDER BY id DESC LIMIT 1',
                      (case['history_id'],)).fetchone()
    conn.close()
    return history, book, op


def config(case):
    return fixtures.test_config(case['library_root'])


def undo(case):
    with patch.object(app_module, 'load_config', return_value=config(case)):
        return app_module.app.test_client().post(f"/api/undo/{case['history_id']}")


def applied_case(temp_dir, **kw):
    case = fixtures.create_case(Path(temp_dir), **kw)
    success, message = fixtures.run_apply(case)
    assert success, message
    _, _, op = rows(case)
    case['applied'] = Path(op['destination_path'])
    case['op_id'] = op['id']
    return case


def start_undo_marker(case, operation_id=None):
    """Exactly what api_undo persists before it moves anything."""
    conn = database.get_db()
    c = conn.cursor()
    op = operation_id or case['op_id']
    inv = build_file_inventory(case['applied'], [case['library_root']])
    assert mark_undo_started(c, case['history_id'], op)
    store_inventory(c, op, 'undo', inv)
    conn.commit()
    conn.close()


print("1. Killed after the files moved back, before the database commit")
for source_is_file in (False, True):
    kind = 'file' if source_is_file else 'folder'
    with tempfile.TemporaryDirectory() as tmp:
        case = applied_case(tmp, source_is_file=source_is_file)
        real_inventory = app_module.build_file_inventory
        calls = {'n': 0}

        def killing_inventory(*a, **k):
            calls['n'] += 1
            if calls['n'] == 2:  # 1st: what moves; 2nd: verifying the restored files
                raise Killed()
            return real_inventory(*a, **k)

        try:
            with patch.object(app_module, 'build_file_inventory', side_effect=killing_inventory):
                undo(case)
            check(f"[{kind}] kill simulated", False, "undo returned normally")
        except Killed:
            pass
        history, book, op = rows(case)
        check(f"[{kind}] files are at the original path", case['source'].exists() and not case['applied'].exists())
        check(f"[{kind}] the interrupted state is recorded as 'undoing'", history['status'] == 'undoing',
              history['status'])

        result = recover_interrupted_undos(database.get_db, config(case))
        history, book, op = rows(case)
        check(f"[{kind}] recovery completes the undo", result == {'completed': 1, 'reverted': 0, 'manual_recovery': 0},
              result)
        check(f"[{kind}] history undone", history['status'] == 'undone', history['status'])
        check(f"[{kind}] book path is the original, protected",
              book['path'] == str(case['source']) and book['status'] == 'protected'
              and book['current_title'] == 'Old Title', dict(book))
        check(f"[{kind}] receipt rolled back with a digest", op['status'] == 'rolled_back' and op['rollback_digest'],
              dict(op))
        check(f"[{kind}] empty 'New Author' folder removed", not (case['library_root'] / 'New Author').exists())

print("2. Killed before anything moved")
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    start_undo_marker(case)
    result = recover_interrupted_undos(database.get_db, config(case))
    history, book, op = rows(case)
    check("recovery leaves the fix applied", result == {'completed': 0, 'reverted': 1, 'manual_recovery': 0}, result)
    check("history back to fixed, receipt back to committed",
          history['status'] == 'fixed' and op['status'] == 'committed', (history['status'], op['status']))
    check("book still points at the applied location", book['path'] == str(case['applied']))
    payload = undo(case).get_json()
    check("Undo can be retried afterwards", payload['success'] is True and case['source'].exists(), payload)

print("3. Restored files do not match what was moving")
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    start_undo_marker(case)
    ok, detail = rollback_filesystem_move(case['source'], case['applied'], [case['library_root']])
    assert ok, detail
    (case['source'] / 'Part 01.mp3').write_bytes(b'truncated')
    result = recover_interrupted_undos(database.get_db, config(case))
    history, book, op = rows(case)
    check("mismatch needs manual recovery", result['manual_recovery'] == 1 and history['status'] == 'error', result)
    check("message says manual recovery", 'manual recovery' in (history['error_message'] or ''))
    check("receipt marked rollback_failed", op['status'] == 'rollback_failed')
    check("files left where they are", (case['source'] / 'Part 01.mp3').read_bytes() == b'truncated')

print("4. Both paths exist (partial cross-device copy)")
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    start_undo_marker(case)
    case['source'].mkdir(parents=True)
    (case['source'] / 'partial.mp3').write_bytes(b'half')
    result = recover_interrupted_undos(database.get_db, config(case))
    history, _, _ = rows(case)
    check("both paths -> manual recovery, nothing deleted",
          result['manual_recovery'] == 1 and history['status'] == 'error'
          and case['applied'].exists() and (case['source'] / 'partial.mp3').exists(), result)

print("5. Fix applied before receipts existed")
with tempfile.TemporaryDirectory() as tmp:
    case = fixtures.create_case(Path(tmp))
    case['applied'] = case['destination']
    case['applied'].parent.mkdir(parents=True, exist_ok=True)
    case['source'].rename(case['applied'])
    conn = database.get_db()
    conn.execute("UPDATE history SET status = 'fixed' WHERE id = ?", (case['history_id'],))
    conn.execute("UPDATE books SET path = ?, status = 'fixed' WHERE id = ?", (str(case['applied']), case['book_id']))
    conn.commit()
    conn.close()
    real_move = app_module.rollback_filesystem_move
    calls = {'n': 0}

    def move_then_die(*a, **k):
        calls['n'] += 1
        out = real_move(*a, **k)
        if calls['n'] == 1:
            raise Killed()
        return out

    try:
        with patch.object(app_module, 'rollback_filesystem_move', side_effect=move_then_die):
            undo(case)
    except Killed:
        pass
    history, _, op = rows(case)
    check("legacy undo leaves an undo_fix receipt in 'undoing'",
          op is not None and op['operation_type'] == 'undo_fix' and history['status'] == 'undoing',
          (dict(op) if op else None, history['status']))
    result = recover_interrupted_undos(database.get_db, config(case))
    history, book, _ = rows(case)
    check("legacy interrupted undo is completed", result['completed'] == 1 and history['status'] == 'undone'
          and book['path'] == str(case['source']), result)

print("6. A second Undo while one is in progress is refused")
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    start_undo_marker(case)
    response = undo(case)
    history, _, _ = rows(case)
    check("409 and nothing moved", response.status_code == 409 and case['applied'].exists()
          and not case['source'].exists() and history['status'] == 'undoing', response.get_json())

print("7. Reviewer findings")
# 7a. DB failure after restoring into a folder that existed empty before apply:
#     the reverse must not trip over a recreated empty folder.
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp, destination_exists=True)
    with patch.object(app_module, 'record_undo_completion', side_effect=RuntimeError('disk full')):
        payload = undo(case).get_json()
    history, book, op = rows(case)
    check("empty-destination DB failure: files back at the applied location",
          case['applied'].exists() and any(case['applied'].iterdir()) and not case['source'].exists(), payload)
    check("empty-destination DB failure: fix stands, receipt committed, no false manual recovery",
          history['status'] == 'fixed' and op['status'] == 'committed'
          and 'MANUAL RECOVERY' not in payload.get('error', ''), (history['status'], op['status'], payload))

# 7b. A second Undo is refused before it touches tags.
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    conn = database.get_db()
    conn.execute("UPDATE history SET status = 'undoing' WHERE id = ?", (case['history_id'],))
    conn.commit()
    conn.close()
    import audio_tagging
    with patch.object(audio_tagging, 'restore_tags_from_sidecar') as restore:
        response = undo(case)
    check("second Undo: 409 without restoring tags", response.status_code == 409 and not restore.called,
          (response.status_code, restore.called))

# 7c. Library root not mounted at startup: leave the row for a later start.
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    start_undo_marker(case)
    unmounted = Path(tmp) / 'library-unmounted'
    case['library_root'].rename(unmounted)
    result = recover_interrupted_undos(database.get_db, config(case))
    history, _, _ = rows(case)
    check("unmounted root: left as undoing", history['status'] == 'undoing' and result.get('waiting') == 1, result)
    unmounted.rename(case['library_root'])
    result = recover_interrupted_undos(database.get_db, config(case))
    history, _, _ = rows(case)
    check("once mounted: reconciled", history['status'] == 'fixed' and result['reverted'] == 1, result)

# 7d. An unexpected error mid-undo is reconciled at once, not left 'undoing'.
for when in ('before the move', 'after the move'):
    with tempfile.TemporaryDirectory() as tmp:
        case = applied_case(tmp)
        real_move = app_module.rollback_filesystem_move

        def boom_before(*a, **k):
            raise RuntimeError('unexpected')

        def boom_after(*a, **k):
            out = real_move(*a, **k)
            raise RuntimeError('unexpected')
        with patch.object(app_module, 'rollback_filesystem_move',
                          side_effect=boom_before if when == 'before the move' else boom_after):
            response = undo(case)
        history, book, _ = rows(case)
        expected = 'fixed' if when == 'before the move' else 'undone'
        check(f"unexpected error {when}: settled as {expected}",
              response.status_code == 500 and history['status'] == expected, (response.status_code, history['status']))
        if expected == 'undone':
            check("... and the book points at the original path", book['path'] == str(case['source']))

# 7e. An abandoned legacy undo leaves no stale receipt behind.
with tempfile.TemporaryDirectory() as tmp:
    case = fixtures.create_case(Path(tmp))
    case['applied'] = case['destination']
    case['applied'].parent.mkdir(parents=True, exist_ok=True)
    case['source'].rename(case['applied'])
    conn = database.get_db()
    conn.execute("UPDATE history SET status = 'fixed' WHERE id = ?", (case['history_id'],))
    conn.execute("UPDATE books SET path = ? WHERE id = ?", (str(case['applied']), case['book_id']))
    conn.commit()
    conn.close()
    with patch.object(app_module, 'rollback_filesystem_move', return_value=(False, 'refused for test')):
        payload = undo(case).get_json()
    history, _, op = rows(case)
    check("legacy refused undo: fix stands, no leftover receipt", history['status'] == 'fixed' and op is None,
          (history['status'], dict(op) if op else None))

# 7f. Refused move / verification failure leave the receipt as it was.
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    with patch.object(app_module, 'rollback_filesystem_move', return_value=(False, 'refused for test')):
        undo(case)
    history, _, op = rows(case)
    conn = database.get_db()
    undo_rows = conn.execute("SELECT COUNT(*) FROM file_operation_inventory WHERE operation_id = ? AND phase = 'undo'",
                             (op['id'],)).fetchone()[0]
    conn.close()
    check("refused move: fixed / committed, undo inventory cleared",
          history['status'] == 'fixed' and op['status'] == 'committed' and undo_rows == 0,
          (history['status'], op['status'], undo_rows))
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    with patch.object(app_module, 'inventories_match', return_value=False):
        undo(case)
    history, _, op = rows(case)
    check("verification failure: fixed / committed, files at the applied location",
          history['status'] == 'fixed' and op['status'] == 'committed' and case['applied'].exists())

# 7g. Recovery edge cases.
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp, destination_exists=True)
    start_undo_marker(case)
    ok, _ = rollback_filesystem_move(case['source'], case['applied'], [case['library_root']])
    assert ok
    result = recover_interrupted_undos(database.get_db, config(case))
    check("recovery recreates a folder that existed empty before apply",
          result['completed'] == 1 and case['applied'].is_dir() and not any(case['applied'].iterdir()), result)
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp, destination_exists=True)
    start_undo_marker(case)
    ok, _ = rollback_filesystem_move(case['source'], case['applied'], [case['library_root']],
                                     recreate_empty_destination=True)
    assert ok
    result = recover_interrupted_undos(database.get_db, config(case))
    check("an empty pre-existing folder at the applied path counts as moved", result['completed'] == 1, result)
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    start_undo_marker(case)
    other = Path(tmp) / 'elsewhere'
    other.mkdir()
    result = recover_interrupted_undos(database.get_db, {**config(case), 'library_paths': [str(other)]})
    history, _, _ = rows(case)
    check("paths outside the configured roots -> manual, nothing moved",
          result['manual_recovery'] == 1 and history['status'] == 'error' and case['applied'].exists(), result)
with tempfile.TemporaryDirectory() as tmp:
    case = applied_case(tmp)
    conn = database.get_db()
    conn.execute("UPDATE history SET status = 'undoing' WHERE id = ?", (case['history_id'],))
    conn.commit()
    conn.close()
    result = recover_interrupted_undos(database.get_db, config(case))
    history, _, _ = rows(case)
    check("'undoing' with no undo receipt -> manual", result['manual_recovery'] == 1 and history['status'] == 'error',
          result)

print("8. Startup wiring")
source = (HERE.parent / 'app.py').read_text()
check("startup runs recover_interrupted_undos", 'recover_interrupted_undos(get_db, load_config())' in source)

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
