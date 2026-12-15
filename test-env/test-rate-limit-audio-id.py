#!/usr/bin/env python3
"""Issue #358: a Skaldleita rate limit must not cost a book its audio identification.

A 429 used to look exactly like "no identification": Layer 1 moved every waiting
book to Layer 2, and none of them got audio ID once the limit cleared. Now the
Skaldleita call says when it couldn't answer, and Layer 1 keeps those books,
pauses audio ID until Retry-After, and tries again.
"""
import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import requests  # noqa: E402
from library_manager.providers import bookdb  # noqa: E402
from library_manager.pipeline import layer_audio_id as L  # noqa: E402
from library_manager import database  # noqa: E402

passed = failed = 0


def check(name, cond, detail=''):
    global passed, failed
    if cond:
        passed += 1
        print(f'  PASS {name}')
    else:
        failed += 1
        print(f'  FAIL {name} {detail}')


def call_sl(post, get=None, sleeps=None):
    """Run the real identify_audio_with_bookdb with a faked HTTP submit (and polls)."""
    with tempfile.TemporaryDirectory() as d:
        audio = Path(d) / 'fixture.mp3'
        audio.write_bytes(b'synthetic source')

        def ffmpeg(command, **kwargs):
            Path(command[-1]).write_bytes(b'synthetic clip' * 100)
            return SimpleNamespace(returncode=0)
        with patch.object(bookdb, 'get_terminal_server_denial', return_value=None), \
                patch.object(bookdb.subprocess, 'run', side_effect=ffmpeg), \
                patch.object(bookdb, 'is_voice_embedding_available', return_value=False), \
                patch.object(bookdb, 'get_bookdb_headers', return_value={}), \
                patch.object(bookdb.requests, 'post', side_effect=post), \
                patch.object(bookdb.requests, 'get', side_effect=get or AssertionError('unexpected poll')), \
                patch.object(bookdb.time, 'sleep', side_effect=(sleeps.append if sleeps is not None else None)):
            return bookdb.identify_audio_with_bookdb(str(audio), bookdb_url='https://sl.example')


def status(code, headers=None):
    def post(*a, **k):
        return Mock(status_code=code, headers=headers or {}, json=Mock(return_value={}))
    return post


def raises(exc):
    def post(*a, **k):
        raise exc
    return post


print('The Skaldleita call says why it has no answer')
r = call_sl(status(429, {'Retry-After': '2076'}))
check('429 -> rate_limited with Retry-After', r == {'sl_unavailable': 'rate_limited', 'retry_after': 2076}, r)
r = call_sl(status(429))
check('429 without Retry-After -> rate_limited, 300 s', r and r['sl_unavailable'] == 'rate_limited' and r['retry_after'] == 300, r)
r = call_sl(status(503))
check('503 -> server_error', r and r.get('sl_unavailable') == 'server_error', r)
r = call_sl(raises(requests.exceptions.Timeout()))
check('timeout -> timeout', r and r.get('sl_unavailable') == 'timeout', r)
r = call_sl(raises(requests.exceptions.ConnectionError('refused')))
check('unreachable -> unreachable', r and r.get('sl_unavailable') == 'unreachable', r)
r = call_sl(status(404))
check('404 is still a plain no-answer', r is None, r)
bookdb.API_CIRCUIT_BREAKER.clear() if hasattr(bookdb, 'API_CIRCUIT_BREAKER') else None


def queued(eta=12):
    def post(*a, **k):
        return Mock(status_code=200, headers={},
                    json=Mock(return_value={'ticket_id': 'abc', 'queue_position': 1, 'estimated_seconds': eta}))
    return post


def polls(*responses, calls=None):
    """Answer each poll in turn: an int is an HTTP status, a dict is a 200 body."""
    seq = list(responses)

    def get(*a, **k):
        if calls is not None:
            calls.append(1)
        item = seq.pop(0) if len(seq) > 1 else seq[0]
        if isinstance(item, dict):
            return Mock(status_code=200, headers={}, json=Mock(return_value=item))
        return Mock(status_code=item, headers={'Retry-After': '1800'} if item == 429 else {},
                    json=Mock(return_value={}))
    return get


print()
print('Polling a queued ticket (#364)')
processing = {'status': 'processing', 'queue_position': 0}
done = {'status': 'complete', 'result': {'author': 'Greig Beck', 'title': 'Hammer of God'}}
calls, sleeps = [], []
r = call_sl(queued(12), polls(processing, processing, processing, done, calls=calls), sleeps)
check('a finished job still returns its result', isinstance(r, dict) and not r.get('sl_unavailable'), r)
check('first poll waits for the server estimate', sleeps[:1] == [12], sleeps)
check('later polls back off instead of every 2 s', sleeps[1:4] == [5, 8, 13], sleeps)
check('four polls for a ~40 s job (was ~20)', len(calls) == 4, calls)

bookdb.API_CIRCUIT_BREAKER.clear() if hasattr(bookdb, 'API_CIRCUIT_BREAKER') else None
calls = []
r = call_sl(queued(), polls(processing, 429, calls=calls), [])
check('a 429 on a poll returns rate_limited with Retry-After',
      r == {'sl_unavailable': 'rate_limited', 'retry_after': 1800}, r)
check('...and stops polling at once (was up to 150 more)', len(calls) == 2, len(calls))

bookdb.API_CIRCUIT_BREAKER.clear() if hasattr(bookdb, 'API_CIRCUIT_BREAKER') else None
calls = []
r = call_sl(queued(), polls(502, calls=calls), [])
check('repeated 5xx polls give up as server_error', r and r.get('sl_unavailable') == 'server_error', r)
check(f'...after {bookdb.AUDIO_POLL_MAX_ERRORS} polls', len(calls) == bookdb.AUDIO_POLL_MAX_ERRORS, len(calls))

calls = []
r = call_sl(queued(), polls(502, 502, processing, 502, 502, 502, done, calls=calls), [])
check('a good poll resets the error count', isinstance(r, dict) and not r.get('sl_unavailable'), r)

def hinted(body, after):
    return lambda *a, **k: Mock(status_code=200, headers={'Retry-After': after}, json=Mock(return_value=body))


seq = [hinted(processing, '4'), hinted(processing, '0'), hinted(done, '')]
sleeps = []
r = call_sl(queued(12), lambda *a, **k: seq.pop(0)(), sleeps)
check("a running job's Retry-After sets the next wait (clamped to >= 2 s)",
      sleeps == [12, 4, 2], sleeps)

sleeps = []
r = call_sl(queued(), lambda *a, **k: hinted(processing, '2')(), sleeps)
check('short server hints keep polling for the full 5 minutes, not a fixed poll count',
      r and r.get('sl_unavailable') == 'timeout' and sum(sleeps) == 300, (r, sum(sleeps)))

sleeps = []
r = call_sl(queued(), lambda *a, **k: hinted(processing, '30')(), sleeps)
check('server hints still give up within 5 minutes', r and r.get('sl_unavailable') == 'timeout'
      and sum(sleeps) <= 300, (r, sum(sleeps)))

calls, sleeps = [], []
r = call_sl(queued(), polls(processing, calls=calls), sleeps)
check('a job that never finishes times out', r and r.get('sl_unavailable') == 'timeout', r)
check('...within 5 minutes, at most 23 polls', sum(sleeps) <= 300 and len(calls) <= 23, (sum(sleeps), len(calls)))

print('Layer 1 keeps rate-limited books (temp database, fake Skaldleita)')
tmp = tempfile.mkdtemp(prefix='lm358-')
try:
    db = os.path.join(tmp, 'library.db')
    database.init_db(db)

    def get_db():
        conn = sqlite3.connect(db, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    def add_book(name):
        path = os.path.join(tmp, 'lib', name)
        os.makedirs(path, exist_ok=True)
        open(os.path.join(path, '01.mp3'), 'wb').write(b'\0' * 64)
        conn = get_db()
        cur = conn.execute("INSERT INTO books (path, current_author, current_title, status, verification_layer) "
                           "VALUES (?, NULL, ?, 'pending', 1)", (path, name))
        conn.execute("INSERT INTO queue (book_id, reason, priority) VALUES (?, 'test', 1)", (cur.lastrowid,))
        conn.commit()
        conn.close()
        return cur.lastrowid

    def layers():
        conn = get_db()
        out = {r['id']: r['verification_layer'] for r in conn.execute('SELECT id, verification_layer FROM books')}
        conn.close()
        return out

    def fixes():
        conn = get_db()
        out = {r['book_id']: (r['new_author'], r['new_title']) for r in conn.execute('SELECT * FROM history')}
        conn.close()
        return out

    books = {n: add_book(n) for n in ('book-a', 'book-b', 'book-c')}
    calls = []
    mode = {'answer': 'rate_limited'}

    def identify(f, **k):
        name = os.path.basename(os.path.dirname(str(f)))
        calls.append(name)
        if mode['answer'] == 'ok':
            return {'author': 'Daniel Woodrell', 'title': f'Title {name}', 'sl_source': 'database',
                    'source': 'bookdb_audio', 'confidence': 'high', 'matched_count': 1}
        return {'sl_unavailable': mode['answer'], 'retry_after': 2076 if mode['answer'] == 'rate_limited' else None}

    transcribe = {'fn': lambda f: None}
    config = {'batch_size': 10, 'enable_voice_id': False, 'bookdb_api_key': 'x',
              'use_skaldleita_for_audio': True, 'library_paths': [os.path.join(tmp, 'lib')]}

    def run():
        return L.process_layer_1_audio(
            config=config, get_db=get_db,
            identify_ebook_from_filename=lambda *a, **k: None,
            identify_audio_with_bookdb=identify,
            transcribe_audio_intro=lambda f: transcribe['fn'](f),
            parse_transcript_with_ai=lambda t, hint, cfg: {'author': 'Local Whisper', 'title': 'Heard Locally',
                                                           'confidence': 'medium'},
            is_circuit_open=lambda name: False, get_circuit_breaker=lambda name: {},
            load_config=lambda: config,
            build_new_path=lambda lib, author, title, **k: os.path.join(str(lib), author or 'Unknown', title or 'Unknown'))

    L._sl_audio_paused_until = 0.0
    processed, resolved = run()
    check('a 429 leaves every book at Layer 1', set(layers().values()) == {1}, layers())
    check('rate-limited books are not counted as processed', processed == 0, processed)
    check('one Skaldleita call, not one per book', calls == ['book-a'], calls)
    check('audio ID paused for Retry-After', L._sl_audio_paused_until - __import__('time').time() > 2000)

    n = len(calls)
    run()
    check('while paused, Skaldleita is not called again', len(calls) == n, calls)
    check('...and the books still wait at Layer 1', set(layers().values()) == {1}, layers())

    mode['answer'] = 'ok'
    L._sl_audio_paused_until = 0.0  # Retry-After has passed
    processed, resolved = run()
    got = fixes()
    check('after the limit clears every book is identified from audio',
          all(got.get(b) == ('Daniel Woodrell', f'Title {n}') for n, b in books.items()), got)

    print('A local transcriber is still used while Skaldleita is rate-limited')
    bk = add_book('book-local')
    mode['answer'] = 'rate_limited'
    L._sl_audio_paused_until = 0.0
    transcribe['fn'] = lambda f: 'This is Heard Locally, by Local Whisper.'
    run()
    check('book with a local transcript is identified, not held',
          fixes().get(bk) == ('Local Whisper', 'Heard Locally'), fixes().get(bk))
    transcribe['fn'] = lambda f: None

    print('A real outage moves the book on after a few tries')
    bo = add_book('book-outage')
    mode['answer'] = 'unreachable'
    tries = []
    for i in range(L._SL_OUTAGE_TRIES):
        L._sl_audio_paused_until = 0.0
        run()
        tries.append(layers()[bo])
    check(f'held for the first {L._SL_OUTAGE_TRIES - 1} outages',
          tries[:L._SL_OUTAGE_TRIES - 1] == [1] * (L._SL_OUTAGE_TRIES - 1), tries)
    check(f'advanced to Layer 2 on outage {L._SL_OUTAGE_TRIES}', tries[-1] == 2, tries)
finally:
    shutil.rmtree(tmp, ignore_errors=True)

print(f'\nRESULTS: {passed} passed, {failed} failed')
sys.exit(1 if failed else 0)
