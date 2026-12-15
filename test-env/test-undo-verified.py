#!/usr/bin/env python3
"""Issue #321: History Undo must be a verified, receipted transfer.

E2e repro: undoing an applied fix moved files back with a plain shutil.move,
left the apply receipt at 'committed' with no rollback digest, and left the
now-empty author folder behind.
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


def undo(case):
    with patch.object(app_module, 'load_config', return_value=fixtures.test_config(case['library_root'])):
        return app_module.app.test_client().post(f"/api/undo/{case['history_id']}")


def receipt(case):
    conn = database.get_db()
    op = conn.execute('SELECT * FROM file_operations WHERE history_id = ? ORDER BY id DESC LIMIT 1',
                      (case['history_id'],)).fetchone()
    rollback_rows = conn.execute(
        "SELECT verified FROM file_operation_inventory WHERE operation_id = ? AND phase = 'rollback'",
        (op['id'],)).fetchall()
    history = conn.execute('SELECT status FROM history WHERE id = ?', (case['history_id'],)).fetchone()
    book = conn.execute('SELECT path, status FROM books WHERE id = ?', (case['book_id'],)).fetchone()
    conn.close()
    return op, rollback_rows, history, book


def snapshot(root):
    return {str(p.relative_to(root)): p.read_bytes() for p in sorted(root.rglob('*')) if p.is_file()}


def test_undo_records_verified_rollback_receipt():
    for source_is_file in (False, True):
        with tempfile.TemporaryDirectory() as temp_dir:
            case = fixtures.create_case(Path(temp_dir), source_is_file=source_is_file)
            before = snapshot(case['library_root'])
            success, message = fixtures.run_apply(case)
            assert success, message
            applied_op, _, _, _ = receipt(case)
            destination = Path(applied_op['destination_path'])

            response = undo(case)
            payload = response.get_json()
            assert response.status_code == 200 and payload['success'] is True, payload

            op, rollback_rows, history, book = receipt(case)
            kind = 'file' if source_is_file else 'folder'
            assert op['id'] == applied_op['id'], 'undo must annotate the apply receipt'
            assert op['status'] == 'rolled_back', f"{kind}: receipt status {op['status']}"
            assert op['rollback_digest'] == op['source_digest'], f"{kind}: rollback digest must match source"
            assert rollback_rows and all(r['verified'] for r in rollback_rows), f"{kind}: rollback inventory unverified"
            assert history['status'] == 'undone' and book['path'] == str(case['source'])
            assert snapshot(case['library_root']) == before, f"{kind}: library not byte-identical after undo"
            assert not destination.exists()
            assert not (case['library_root'] / 'New Author').exists(), f"{kind}: empty author folder left behind"
    print('[PASS] undo writes a verified rollback receipt and removes the empty author folder')


def test_undo_mismatch_restores_applied_state():
    with tempfile.TemporaryDirectory() as temp_dir:
        case = fixtures.create_case(Path(temp_dir))
        success, message = fixtures.run_apply(case)
        assert success, message
        applied_op, _, _, _ = receipt(case)
        destination = Path(applied_op['destination_path'])
        applied = snapshot(case['library_root'])

        with patch.object(app_module, 'inventories_match', return_value=False):
            response = undo(case)
        payload = response.get_json()
        assert payload['success'] is False, payload

        op, _, history, book = receipt(case)
        assert destination.exists() and not case['source'].exists(), 'failed undo must move files back'
        assert snapshot(case['library_root']) == applied, 'failed undo must leave the applied library intact'
        assert op['status'] == 'committed', f"receipt status {op['status']}"
        assert history['status'] == 'fixed' and book['path'] == str(destination)
    print('[PASS] an unverifiable undo is reversed and the applied state is kept')


def test_undo_database_failure_moves_files_back():
    with tempfile.TemporaryDirectory() as temp_dir:
        case = fixtures.create_case(Path(temp_dir))
        success, message = fixtures.run_apply(case)
        assert success, message
        applied_op, _, _, _ = receipt(case)
        destination = Path(applied_op['destination_path'])
        applied = snapshot(case['library_root'])

        with patch.object(app_module, 'record_undo_completion', side_effect=RuntimeError('disk full')):
            response = undo(case)
        payload = response.get_json()
        assert payload['success'] is False and 'disk full' in payload['error'], payload

        op, rollback_rows, history, book = receipt(case)
        assert destination.exists() and not case['source'].exists(), 'files must return to the applied location'
        assert snapshot(case['library_root']) == applied
        assert op['status'] == 'committed' and not rollback_rows
        assert history['status'] == 'fixed' and book['path'] == str(destination)
    print('[PASS] a failed undo record puts the files back and keeps disk and database in agreement')


def test_inventory_error_after_move_restores_applied_state():
    with tempfile.TemporaryDirectory() as temp_dir:
        case = fixtures.create_case(Path(temp_dir))
        success, message = fixtures.run_apply(case)
        assert success, message
        applied_op, _, _, _ = receipt(case)
        destination = Path(applied_op['destination_path'])
        applied = snapshot(case['library_root'])
        real_build = app_module.build_file_inventory
        calls = {'n': 0}

        def flaky(path, roots):
            calls['n'] += 1
            if calls['n'] == 2:  # the post-move inventory of the restored files
                raise app_module.InventoryError('file changed while hashing')
            return real_build(path, roots)

        with patch.object(app_module, 'build_file_inventory', side_effect=flaky):
            payload = undo(case).get_json()
        assert payload['success'] is False and 'changed while hashing' in payload['error'], payload
        op, _, history, book = receipt(case)
        assert destination.exists() and not case['source'].exists(), 'files must not be stranded at the source'
        assert snapshot(case['library_root']) == applied
        assert op['status'] == 'committed' and history['status'] == 'fixed' and book['path'] == str(destination)
    print('[PASS] an inventory error after the move puts the files back')


def test_changed_content_is_noted_on_receipt():
    with tempfile.TemporaryDirectory() as temp_dir:
        case = fixtures.create_case(Path(temp_dir))
        success, message = fixtures.run_apply(case)
        assert success, message
        applied_op, _, _, _ = receipt(case)
        destination = Path(applied_op['destination_path'])
        (destination / 'Part 01.mp3').write_bytes(b'first verified track\x00\x01 + embedded tags')
        payload = undo(case).get_json()
        assert payload['success'] is True, payload
        assert 'differ from the original source' in payload['message'], payload
        op, rollback_rows, history, _ = receipt(case)
        assert op['status'] == 'rolled_back' and op['rollback_digest'] != op['source_digest']
        assert 'differ from the original source' in (op['error_message'] or '')
        assert any(not r['verified'] for r in rollback_rows)
        assert history['status'] == 'undone'
    print('[PASS] a restore that differs from the original source is flagged, not called identical')


def test_refused_undo_touches_nothing():
    with tempfile.TemporaryDirectory() as temp_dir:
        case = fixtures.create_case(Path(temp_dir))
        success, message = fixtures.run_apply(case)
        assert success, message
        applied_op, _, _, _ = receipt(case)
        case['source'].mkdir(parents=True)
        (case['source'] / 'someone else.mp3').write_bytes(b'new file in the way')
        before = snapshot(case['library_root'])
        response = undo(case)
        payload = response.get_json()
        assert response.status_code == 409 and payload['success'] is False, payload
        assert snapshot(case['library_root']) == before
        op, _, history, _ = receipt(case)
        assert op['status'] == 'committed' and history['status'] == 'fixed'
    print('[PASS] undo refuses to overwrite and changes nothing')


def test_preexisting_empty_destination_is_recreated():
    with tempfile.TemporaryDirectory() as temp_dir:
        case = fixtures.create_case(Path(temp_dir), destination_exists=True)
        success, message = fixtures.run_apply(case)
        assert success, message
        applied_op, _, _, _ = receipt(case)
        payload = undo(case).get_json()
        assert payload['success'] is True, payload
        destination = Path(applied_op['destination_path'])
        assert destination.is_dir() and not any(destination.iterdir()), 'pre-existing empty folder must be left as found'
    print('[PASS] a folder that existed empty before apply is left in place after undo')


def test_legacy_fix_without_receipt_still_undoes():
    with tempfile.TemporaryDirectory() as temp_dir:
        case = fixtures.create_case(Path(temp_dir))
        destination = case['destination']
        destination.parent.mkdir(parents=True, exist_ok=True)
        case['source'].rename(destination)
        conn = database.get_db()
        conn.execute("UPDATE history SET status = 'fixed' WHERE id = ?", (case['history_id'],))
        conn.execute('UPDATE books SET path = ?, status = ? WHERE id = ?',
                     (str(destination), 'fixed', case['book_id']))
        conn.commit()
        conn.close()

        response = undo(case)
        payload = response.get_json()
        assert response.status_code == 200 and payload['success'] is True, payload
        assert case['source'].exists() and not destination.exists()
    print('[PASS] pre-receipt fixes still undo')


def main():
    test_undo_records_verified_rollback_receipt()
    test_undo_mismatch_restores_applied_state()
    test_undo_database_failure_moves_files_back()
    test_inventory_error_after_move_restores_applied_state()
    test_changed_content_is_noted_on_receipt()
    test_refused_undo_touches_nothing()
    test_preexisting_empty_destination_is_recreated()
    test_legacy_fix_without_receipt_still_undoes()
    print('\nAll verified-undo tests passed')


if __name__ == '__main__':
    main()
