#!/usr/bin/env python3
"""Issue #360: a Skaldleita transcript-only guess must not become a proposed fix.

When Skaldleita finds no catalog match it still parses the spoken intro, and that
parse used to be stored as a pending fix. Its titles are often right; its authors
are often the narrator ("Sean Mangan - Hammer of God") or junk ("One Onto The
Filthy Grass - null"). The guess now becomes an answer only when the catalog has
the same title and something independent (the guess, the folder name or the
intro itself) backs the catalog's author. Cases are the real ones from a
Booknado run on 2026-12-15.
"""
import os
import shutil
import sqlite3
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from library_manager.providers.bookdb import _map_identify_audio_result  # noqa: E402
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


def guess(author, title, transcript='an intro the parser read'):
    """What Skaldleita's mapper returns for a transcript-only parse."""
    return _map_identify_audio_result({'author': author, 'title': title, 'source': 'audio',
                                       'requeue_suggested': True, 'transcript': transcript,
                                       'matched_books': []}, 'https://sl.example')


class Catalog:
    """Fake catalog search: answers by title word, records every query."""
    def __init__(self, books):
        self.books, self.queries = books, []

    def __call__(self, title, author=None):
        self.queries.append((title, author))
        for key, book in self.books.items():
            if key in title.lower():
                return dict(book)
        return None


print('Placeholder values and the match count')
g = guess('One Onto The Filthy Grass', 'null')
check("title 'null' is dropped", g.get('title') is None and 'author' not in g, g)
check('transcript kept for later layers', 'transcript' in g or g.get('title') is None)
for v in ('N/A', 'Unknown', 'none', ' NULL ', ''):
    check(f'author {v!r} is dropped', not guess(v, 'Hammer of God').get('author'), guess(v, 'Hammer of God'))
r = _map_identify_audio_result({'author': 'Daniel Woodrell', 'title': "Winter's Bone", 'source': 'database',
                                'matched_books': [{'title': "Winter's Bone", 'author_name': 'Daniel Woodrell'}]},
                               'https://sl.example')
check('database match counts its matches', r['matched_count'] == 1, r.get('matched_count'))
check('transcript guess has 0 matches', guess('Sean Mangan', 'Hammer of God')['matched_count'] == 0)
check("a real title like 'None of the Above' survives", guess('Someone', 'None of the Above')['title'] == 'None of the Above')

print('Title agreement')
check('series prefix still agrees', L._titles_agree('Goosebumps Horrorland 9. Welcome to Camp Slither', 'Welcome to Camp Slither'))
check('same title', L._titles_agree('Hammer of God', 'Hammer of God'))
check('"A novel" names no book', not L._titles_agree('A novel', 'Anxious People: A Novel'))
check('different book', not L._titles_agree("You're listening to the Belinda  Audio Edition", 'Beneath the Dark Ice'))

print('Author evidence')
check('misheard author sharing a name', L._author_evidence('Erin Hunter', 'Aaron Hunter', 'None - Seekers Band 1', '/lib/Seekers Band 1', ''))
check('folder name', L._author_evidence('Fredrik Backman', 'Marin Ireland', 'Fredrik Backman - Anxious People', '/lib/x', ''))
check('squashed folder name', L._author_evidence('Erin Hunter', 'One Onto', 'None - erinhunter-fireandice', '/lib/erinhunter-fireandice', ''))
check('spoken intro', L._author_evidence('Greig Beck', 'Sean Mangan', 'None - 5b2d50', '/lib/Unknown/5b2d50',
                                         'Hammer of God, written by Greig Beck, read by Sean Mangan'))
check('nothing backs it', not L._author_evidence('Arthur C. Clarke', 'Sean Mangan', 'None - 5b2d50', '/lib/Unknown/5b2d50',
                                                  'Hammer of God, read by Sean Mangan'))
check('initials-only surname is not enough', not L._author_evidence('Ed Li', 'Sean Mangan', 'None - x', '/lib/x', 'li'))

print('Confirming real guesses from the Booknado run')
cat = Catalog({
    'quest begins': {'author': 'Erin Hunter', 'title': 'The Quest Begins', 'series': 'Seekers', 'series_num': 1},
    'anxious people': {'author': 'Fredrik Backman', 'title': 'Anxious People', 'asin': 'B08'},
    'camp slither': {'author': 'R.L. Stine', 'title': 'Welcome to Camp Slither'},
    'hammer of god': {'author': 'Arthur C. Clarke', 'title': 'The Hammer of God'},
    'belinda': {'author': 'Someone Else', 'title': 'Belinda'},
})
c = L._confirm_transcript_guess(guess('Aaron Hunter', 'Seekers The Quest Begins'),
                                'None - Seekers Band 1 - The Quest Begins', '/lib/Seekers Band 1 - The Quest Begins', cat)
check('Aaron Hunter -> Erin Hunter', c.get('author') == 'Erin Hunter' and c.get('title') == 'The Quest Begins', c)
check('confirmed guess is medium, not requeued', c.get('confidence') == 'medium' and c.get('requeue_suggested') is False)
check('series comes from the catalog', c.get('series') == 'Seekers')

c = L._confirm_transcript_guess(guess('Marin Ireland', 'Anxious People'),
                                'Fredrik Backman - Anxious People (2008) [sbREBb]', '/lib/Fredrik Backman - Anxious People (2008) [sbREBb]', cat)
check('narrator Marin Ireland -> Fredrik Backman', c.get('author') == 'Fredrik Backman', c)
check('folder author is tried first', cat.queries[-1] == ('Anxious People', 'Fredrik Backman') or ('Anxious People', 'Fredrik Backman') in cat.queries)

c = L._confirm_transcript_guess(guess('Andrew Rance', 'Goosebumps Horrorland 9. Welcome to Camp Slither'),
                                'Robert Lawrence Stine - Welcome to Camp Slither (2002) [aVnVB(]',
                                '/lib/Robert Lawrence Stine - Welcome to Camp Slither (2002) [aVnVB(]', cat)
check('narrator Andrew Rance -> R.L. Stine', c.get('author') == 'R.L. Stine', c)

c = L._confirm_transcript_guess(guess('Sean Mangan', 'Hammer of God', 'Hammer of God. Read by Sean Mangan.'),
                                'None - 5b2d50', '/lib/Unknown/5b2d50', cat)
check('Hammer of God with nothing backing Clarke stays a hint', not c.get('author') and c.get('sl_guess'), c)

cat2 = Catalog({'hammer of god': {'author': 'Greig Beck', 'title': 'Hammer of God'}})
c = L._confirm_transcript_guess(guess('Sean Mangan', 'Hammer of God', 'Hammer of God, by Greig Beck. Read by Sean Mangan.'),
                                'None - 5b2d50', '/lib/Unknown/5b2d50', cat2)
check('...but the intro naming Greig Beck confirms it', c.get('author') == 'Greig Beck', c)

n = len(cat.queries)
c = L._confirm_transcript_guess(guess('Frederick Bachman', 'A novel'), 'None - x', '/lib/x', cat)
check('"A novel" is a hint, and costs no catalog call', not c.get('author') and len(cat.queries) == n, c)

c = L._confirm_transcript_guess(guess('Sean Mangan', "You're listening to the Belinda  Audio Edition"),
                                'None - Greig Be...', '/lib/Greig Be...', cat)
check('publisher line is a hint', not c.get('author'), c)


def boom(title, author=None):
    raise RuntimeError('catalog down')


c = L._confirm_transcript_guess(guess('Aaron Hunter', 'Seekers The Quest Begins'), 'None - x', '/lib/x', boom)
check('a failing catalog keeps the book as a hint', not c.get('author') and c.get('transcript') is not None, c)
c = L._confirm_transcript_guess(guess('Aaron Hunter', 'Seekers The Quest Begins'), 'None - x', '/lib/x', None)
check('no catalog search available: hint', not c.get('author'))

print('Layer 1 end to end (temp database, fake Skaldleita)')
tmp = tempfile.mkdtemp(prefix='lm360-')
try:
    db = os.path.join(tmp, 'library.db')
    database.init_db(db)

    def get_db():
        conn = sqlite3.connect(db, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    def add_book(folder, author, title):
        path = os.path.join(tmp, 'lib', folder)
        os.makedirs(path, exist_ok=True)
        open(os.path.join(path, '01.mp3'), 'wb').write(b'\0' * 64)
        conn = get_db()
        cur = conn.execute("INSERT INTO books (path, current_author, current_title, status, verification_layer) "
                           "VALUES (?, ?, ?, 'pending', 1)", (path, author, title))
        conn.execute("INSERT INTO queue (book_id, reason, priority) VALUES (?, 'test', 1)", (cur.lastrowid,))
        conn.commit()
        conn.close()
        return cur.lastrowid

    answers = {
        '5b2d50': guess('Sean Mangan', 'Hammer of God', 'Hammer of God. Read by Sean Mangan.'),
        'erinhunter-fireandice': guess('One Onto The Filthy Grass', 'null', 'One onto the filthy grass...'),
        'Seekers Band 1 - The Quest Begins': guess('Aaron Hunter', 'Seekers The Quest Begins'),
    }
    ids = {
        '5b2d50': add_book('5b2d50', None, '5b2d50'),
        'erinhunter-fireandice': add_book('erinhunter-fireandice', None, 'erinhunter-fireandice'),
        'Seekers Band 1 - The Quest Begins': add_book('Seekers Band 1 - The Quest Begins', None, 'Seekers Band 1 - The Quest Begins'),
    }
    config = {'batch_size': 10, 'enable_voice_id': False, 'bookdb_api_key': 'x', 'use_skaldleita_for_audio': True,
              'enable_audio_analysis': True, 'library_paths': [os.path.join(tmp, 'lib')]}
    L.process_layer_1_audio(
        config=config, get_db=get_db,
        identify_ebook_from_filename=lambda *a, **k: None,
        identify_audio_with_bookdb=lambda f, **k: dict(answers[os.path.basename(os.path.dirname(str(f)))]),
        transcribe_audio_intro=lambda f: None,
        parse_transcript_with_ai=lambda *a, **k: None,
        is_circuit_open=lambda name: False,
        get_circuit_breaker=lambda name: {},
        load_config=lambda: config,
        build_new_path=lambda lib, author, title, **k: os.path.join(str(lib), author or 'Unknown', title or 'Unknown'),
        search_catalog=cat,
    )
    conn = get_db()
    hist = {r['book_id']: dict(r) for r in conn.execute('SELECT * FROM history')}
    conn.close()
    check('no fix proposed from "Sean Mangan - Hammer of God"', ids['5b2d50'] not in hist, hist.get(ids['5b2d50']))
    check('no fix proposed from "... - null"', ids['erinhunter-fireandice'] not in hist, hist.get(ids['erinhunter-fireandice']))
    h = hist.get(ids['Seekers Band 1 - The Quest Begins'])
    check('confirmed guess is proposed with the catalog author',
          h is not None and h['new_author'] == 'Erin Hunter' and h['new_title'] == 'The Quest Begins', h)
finally:
    shutil.rmtree(tmp, ignore_errors=True)

print(f'\nRESULTS: {passed} passed, {failed} failed')
sys.exit(1 if failed else 0)
