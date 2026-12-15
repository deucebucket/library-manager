#!/usr/bin/env python3
"""Issue #351: with no AI provider, Layer 4 keeps folder-backed database matches.

Layer 4 looked every book up in the metadata databases and then threw the
matches away because the AI call failed. It refetched the same batch three
times and marked everything Needs Attention. With no AI provider configured,
a database match that agrees with the folder name is now a pending fix (never
applied automatically), and every other book goes to Needs Attention on its
own, so the queue moves on.

Runs the real app.call_ai and Layer 4 process_queue against a temp database,
with the metadata lookups faked.
"""
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import app as app_module  # noqa: E402
from library_manager import database  # noqa: E402
from library_manager.pipeline.layer_ai_queue import text_ai_configured  # noqa: E402

passed = failed = 0


def check(name, cond, detail=''):
    global passed, failed
    if cond:
        passed += 1
        print(f'  PASS {name}')
    else:
        failed += 1
        print(f'  FAIL {name} {detail}')


print('Is a text AI provider configured?')
check('no keys, default chain -> no', not text_ai_configured({}, {}))
check('Gemini selected without a key (the setup-wizard case) -> no',
      not text_ai_configured({'ai_provider': 'gemini'}, {'gemini_api_key': '  '}))
check('Gemini key -> yes', text_ai_configured({}, {'gemini_api_key': 'k'}))
check('OpenRouter key -> yes', text_ai_configured({}, {'openrouter_api_key': 'k'}))
check('Ollama as primary provider -> yes', text_ai_configured({'ai_provider': 'ollama'}, {}))
check('OpenAI-compatible in the chain -> yes',
      text_ai_configured({'text_provider_chain': ['openai_compatible']}, {}))

# Folder name -> what the metadata lookup "finds" for it
BOOKS = {
    ('Clive Barker', 'Absolute Midnight (Ungekurzt)'): {
        'author': 'Clive Barker', 'title': 'Absolute Midnight', 'series': 'Abarat', 'series_num': 3,
        'source': 'bookdb'},
    ('J. L. Bourne', 'Day by day armageddon'): {
        'author': 'J. L. Bourne', 'title': 'Day by Day Armageddon', 'source': 'openlibrary'},
    ('Stephen King', 'Finn'): {  # right title, unrelated author
        'author': 'Jane Doe', 'title': 'Finn', 'source': 'googlebooks'},
    ('Kurt Vonnegut', 'Player Piano'): {  # right author, different book
        'author': 'Kurt Vonnegut', 'title': 'Slaughterhouse-Five', 'source': 'openlibrary'},
    ('Some Author', 'Nothing Matches This'): None,
}
# Database title differs from the folder's -> pending fix for review
BACKED = {'Day by day armageddon'}
# Database title is the folder title minus a tag; the existing "don't shorten
# the title" guard keeps the folder's, so nothing changes -> verified
AGREES = 'Absolute Midnight (Ungekurzt)'


def fake_lookup(messy_name, config, folder_path=None):
    for (author, title), found in BOOKS.items():
        if messy_name.startswith(f'{author} - {title}'):
            return dict(found) if found else None
    return None


def setup(base, layer=4):
    lib = base / 'library'
    db_path = base / 'library.db'
    database.set_db_path(str(db_path))
    database.init_db(str(db_path))
    conn = database.get_db()
    c = conn.cursor()
    for author, title in BOOKS:
        folder = lib / author / title
        folder.mkdir(parents=True)
        (folder / 'book.m4b').write_bytes(b'synthetic')
        c.execute('''INSERT INTO books (path, current_author, current_title, status, verification_layer)
                     VALUES (?, ?, ?, 'pending', ?)''', (str(folder), author, title, layer))
        c.execute("INSERT INTO queue (book_id, reason) VALUES (?, 'test')", (c.lastrowid,))
    conn.commit()
    conn.close()
    return {
        'library_paths': [str(lib)], 'watch_folder': '', 'watch_output_folder': '',
        'auto_fix': True,  # must still not auto-apply a lookup-only match
        'batch_size': 10, 'max_requests_per_hour': 1000,
        'ai_provider': 'gemini', 'text_provider_chain': ['gemini', 'openrouter'],
        'enable_audio_analysis': False, 'metadata_embedding_enabled': False,
    }


def books():
    conn = database.get_db()
    rows = conn.execute('SELECT id, current_title, status, error_message, path, profile FROM books').fetchall()
    # Keyed by the folder title the book was added with (ids follow BOOKS order),
    # so a book that got renamed is still found
    titles = [title for _, title in BOOKS]
    out = {titles[r['id'] - 1]: dict(r) for r in rows}
    conn.close()
    return out


def history():
    conn = database.get_db()
    rows = conn.execute('''SELECT h.book_id, h.new_author, h.new_title, h.status, h.error_message
                           FROM history h''').fetchall()
    conn.close()
    titles = [title for _, title in BOOKS]
    return {titles[r['book_id'] - 1]: dict(r) for r in rows}


def queue_size():
    conn = database.get_db()
    n = conn.execute('SELECT COUNT(*) FROM queue').fetchone()[0]
    conn.close()
    return n


chain_calls = []


def no_ai_chain(*a, **k):
    # What the real chain does with no keys: skips every provider, returns None
    chain_calls.append(1)
    return None


print()
print('No AI provider: Layer 4 keeps the folder-backed matches')
with tempfile.TemporaryDirectory(prefix='lm351-') as d:
    config = setup(Path(d))
    with patch.object(app_module, 'lookup_book_metadata', side_effect=fake_lookup), \
            patch.object(app_module, 'load_secrets', return_value={}), \
            patch.object(app_module, 'call_text_provider_chain', side_effect=no_ai_chain):
        processed, fixed = app_module.process_queue(config, verification_layer=4)
        again = app_module.process_queue(config, verification_layer=4)
    b, h = books(), history()
    check('the AI provider chain is not even tried', not chain_calls, len(chain_calls))
    check('one batch handles every book', processed == len(BOOKS), (processed, fixed))
    check('the queue is empty afterwards: no refetching the same batch', queue_size() == 0, queue_size())
    check('a second pass finds nothing left to do', again == (0, 0), again)
    for title in BACKED:
        check(f'backed match -> pending fix: {title}', b[title]['status'] == 'pending_fix', b[title])
        check(f'...with the database author/title: {title}',
              h.get(title, {}).get('new_title') == 'Day by Day Armageddon', h.get(title))
        check(f'...labelled as a no-AI database match for review: {title}',
              'No AI provider' in (h.get(title, {}).get('error_message') or ''), h.get(title))
        check(f'...and not applied even with auto_fix on: {title}',
              b[title]['current_title'] == title and Path(b[title]['path']).exists(), b[title])
    check('database agrees with the folder -> verified', b[AGREES]['status'] == 'verified', b[AGREES])
    check("...credited to the database that answered, not to 'ai'",
          '"bookdb"' in (b[AGREES]['profile'] or '') and '"ai"' not in (b[AGREES]['profile'] or ''),
          (b[AGREES]['profile'] or '')[:300])
    for title in ('Finn', 'Player Piano', 'Nothing Matches This'):
        check(f'unbacked or missing match -> Needs Attention: {title}',
              b[title]['status'] == 'needs_attention' and title not in h, (b[title], h.get(title)))
        check(f'...saying why: {title}', 'No AI provider configured' in (b[title]['error_message'] or ''),
              b[title]['error_message'])

print()
print('An AI provider is configured but fails: behaviour unchanged (wait and retry)')
with tempfile.TemporaryDirectory(prefix='lm351-') as d:
    config = setup(Path(d))
    with patch.object(app_module, 'lookup_book_metadata', side_effect=fake_lookup), \
            patch.object(app_module, 'load_secrets', return_value={'gemini_api_key': 'k'}), \
            patch.object(app_module, 'call_text_provider_chain', return_value=None):
        r = app_module.process_queue(config, verification_layer=4)
    check('nothing is processed, so the worker waits and retries', r == (0, 0), r)
    check('every book is still queued', queue_size() == len(BOOKS), queue_size())
    check('no pending fixes were made from lookups', not history(), history())

print()
print('Earlier layers never settle books from lookups')
with tempfile.TemporaryDirectory(prefix='lm351-') as d:
    config = setup(Path(d), layer=2)
    with patch.object(app_module, 'lookup_book_metadata', side_effect=fake_lookup), \
            patch.object(app_module, 'load_secrets', return_value={}), \
            patch.object(app_module, 'call_text_provider_chain', side_effect=no_ai_chain):
        r = app_module.process_queue(config, verification_layer=2)
    check('Layer 2 leaves the batch alone', r == (0, 0) and queue_size() == len(BOOKS), (r, queue_size()))
    check('...with no status changes', {v['status'] for v in books().values()} == {'pending'}, books())

print()
print(f'RESULTS: {passed} passed, {failed} failed')
sys.exit(1 if failed else 0)
