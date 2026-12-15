#!/usr/bin/env python3
"""Issue #337: the "Preferred" naming mode offers a book's official title in
the user's language, as a suggestion the user confirms.

Before #337 the mode did nothing: get_localized_title_via_ai had no caller.
"""
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app as app_module  # noqa: E402
from library_manager import database  # noqa: E402
from library_manager.utils import title_localization as tl  # noqa: E402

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


print("\n--- Checking a proposed localized title ---")
for original, candidate, lang, ok in [
        ("The Name of the Wind", "Der Name des Windes", 'de', True),
        ("The Way of Kings", "Der Weg der Könige", 'de', True),
        ("Mistborn", "Kinder des Nebels", 'de', True),
        ("The Name of the Wind", "Sturmlicht", 'de', True),            # no evidence either way: allowed
        ("The Name of the Wind", "The Name of the Wind", 'de', False),  # unchanged
        ("The Name of the Wind", "the name of the wind ", 'de', False),
        ("The Name of the Wind", "El nombre del viento", 'de', False),   # Spanish, not German
        ("The Name of the Wind", "Le Nom du vent", 'de', False),         # French
        ("The Name of the Wind", "Unknown", 'de', False),
        ("The Name of the Wind", "", 'de', False),
        ("The Name of the Wind", "x" * 201, 'de', False),
        ("The Master and Margarita", "Мастер и Маргарита", 'ru', True),
        ("The Master and Margarita", "Master i Margarita", 'ru', False),  # Russian must be Cyrillic
        ("El nombre del viento", "The Name of the Wind", 'en', True),     # English users can use it too
        ("Sturmlicht", "sturmlicht", 'de', False),                       # only the same-title check catches this
        ("The Hobbit", "Bilbo le Hobbit", 'fr', True),                    # also matches Italian words; has French
        ("Dune", "Dune: Messiah", 'de', False),                          # a different book, not a translation
        ("Neuromancer", "Neuromancer (Roman)", 'de', False),
        ("Harry Potter and the Philosopher's Stone", "Harry Potter und der Stein der Weisen", 'de', True),
        ("Dune", "Der Wüstenplanet", 'de', True),
        # Re-review: translations that keep the original name add target words.
        ("Foundation", "Foundation: Die Stiftung", 'de', True),
        ("Wool", "Wool: Die Kolonie", 'de', True),
        ("Atomic Habits", "Atomic Habits: Die kleinen Gewohnheiten", 'de', True),
        ("Hyperion", "Hyperion: Die Gesänge", 'de', True),
        ("Dune", "Dune - Wüstenplanet", 'de', True),
        ("Mistborn", "Mistborn: El imperio final", 'es', True),
        ("Dune", "Dune: The Messiah", 'de', False),                       # added words are English
]:
    got, reason = tl.check_localized_title(original, candidate, lang)
    check(f"{lang}: {candidate[:30]!r} for {original!r} -> {ok}", got is ok, f"got: {got} ({reason})")


print("\n--- Lookup through sources ---")
calls = []


def source_ok(title, author, language, config):
    calls.append((title, language))
    return {'localized_title': 'Der Name des Windes', 'is_translation': True, 'notes': 'Klett-Cotta 2008'}


tl.clear_cache()
res = tl.find_localized_title("The Name of the Wind", "Patrick Rothfuss", 'de', {}, [('ai', source_ok)])
check("source answer returned", res.get('title') == 'Der Name des Windes' and res.get('source') == 'ai', f"got: {res}")
res = tl.find_localized_title("The Name of the Wind", "Patrick Rothfuss", 'ger', {}, [('ai', source_ok)])
check("ISO 639-2 language normalized and cached (no second call)",
      res.get('title') == 'Der Name des Windes' and len(calls) == 1, f"got: {res}, calls={len(calls)}")

tl.clear_cache()
res = tl.find_localized_title("The Name of the Wind", "Patrick Rothfuss", 'de', {},
                              [('ai', lambda *a: {'localized_title': 'The Name of the Wind', 'is_translation': False})])
check("is_translation false -> no title", res.get('title') is None and res.get('reason') == 'not_found', f"got: {res}")

tl.clear_cache()
res = tl.find_localized_title("The Name of the Wind", "Patrick Rothfuss", 'de', {},
                              [('ai', lambda *a: {'localized_title': 'El nombre del viento', 'is_translation': True})])
check("wrong-language answer rejected", res.get('title') is None and res.get('reason') == 'rejected_looks_es', f"got: {res}")


def broken(*a):
    raise RuntimeError("boom")


tl.clear_cache()
res = tl.find_localized_title("The Name of the Wind", "Patrick Rothfuss", 'de', {},
                              [('catalog', broken), ('ai', source_ok)])
check("a failing source falls through to the next", res.get('title') == 'Der Name des Windes', f"got: {res}")

tl.clear_cache()
calls.clear()
res = tl.find_localized_title("The Name of the Wind", "Patrick Rothfuss", 'de', {}, [('ai', lambda *a: None)])
check("no source answered -> no_source", res.get('reason') == 'no_source', f"got: {res}")
res = tl.find_localized_title("The Name of the Wind", "Patrick Rothfuss", 'de', {}, [('ai', source_ok)])
check("no_source is not cached (a later try can succeed)", res.get('title') == 'Der Name des Windes', f"got: {res}")

check("Russian title in Cyrillic accepted even if langdetect says bg",
      tl.check_localized_title("Metro 2033", "Метро 2033", 'ru')[0] is True)
check("AI lookup no longer refuses English as a target",
      "if not target_language or target_language == 'en':" not in Path(app_module.__file__).read_text())


# Review finding: a miss must not stick after the user changes model.
tl.clear_cache()
weak = lambda *a: {'localized_title': 'Dune', 'is_translation': False}  # noqa: E731
res = tl.find_localized_title("Dune", "Frank Herbert", 'de', {'localization_provider': 'ollama', 'localization_model': 'tiny'},
                              [('ai', weak)])
check("weak model: no title", res.get('title') is None, f"got: {res}")
strong = lambda *a: {'localized_title': 'Der Wüstenplanet', 'is_translation': True}  # noqa: E731
res = tl.find_localized_title("Dune", "Frank Herbert", 'de', {'localization_provider': 'ollama', 'localization_model': 'big'},
                              [('ai', strong)])
check("after switching model the new model is asked (miss not cached across slots)",
      res.get('title') == 'Der Wüstenplanet', f"got: {res}")
res = tl.find_localized_title("Dune", "Frank Herbert", 'de', {'localization_provider': 'ollama', 'localization_model': 'tiny'},
                              [('ai', strong)])
check("same slot still served from cache", res.get('title') is None, f"got: {res}")

# Re-review: with no dedicated slot, the chain and the chain's models are the slot.
for label, change in [("text_provider_chain", {'text_provider_chain': ['ollama']}),
                      ("ai_provider", {'ai_provider': 'ollama'}),
                      ("chain model (ollama_model)", {'ollama_model': 'big'})]:
    tl.clear_cache()
    base = {'text_provider_chain': ['gemini'], 'ai_provider': 'gemini', 'ollama_model': 'tiny'}
    tl.find_localized_title("Dune", "Frank Herbert", 'de', base, [('ai', weak)])
    res = tl.find_localized_title("Dune", "Frank Herbert", 'de', {**base, **change}, [('ai', strong)])
    check(f"changing {label} asks again", res.get('title') == 'Der Wüstenplanet', f"got: {res}")


print("\n--- Model slot ---")
cfg = {'gemini_api_key': 'k', 'openrouter_api_key': '', 'text_provider_chain': ['gemini', 'openrouter'],
       'ai_provider': 'gemini', 'ollama_model': 'llama3', 'localization_provider': '', 'localization_model': 'qwen'}
got = [p for p, _ in app_module._localization_provider_configs(cfg)]
check("empty slot uses the text chain, skipping keyless cloud providers", got == ['gemini'], f"got: {got}")
check("model override ignored without a specific provider",
      all(c.get('gemini_model') != 'qwen' for _, c in app_module._localization_provider_configs(cfg)))
cfg.update(localization_provider='ollama')
pairs = list(app_module._localization_provider_configs(cfg))
check("specific provider used alone", [p for p, _ in pairs] == ['ollama'], f"got: {pairs}")
check("model slot overrides that provider's model", pairs[0][1].get('ollama_model') == 'qwen')
check("global config not mutated", cfg.get('ollama_model') == 'llama3')
cfg.update(localization_provider='openrouter')
check("chosen cloud provider without a key -> nothing to try",
      list(app_module._localization_provider_configs(cfg)) == [])
cfg.update(localization_provider='bogus')
check("unknown provider falls back to the chain",
      [p for p, _ in app_module._localization_provider_configs(cfg)] == ['gemini'])

seen = []
_saved_simple = (app_module._call_ollama_simple, app_module._call_gemini_simple)
try:
    app_module._call_ollama_simple = lambda prompt, c: seen.append(('ollama', c.get('ollama_model'))) or {
        'localized_title': 'Der Name des Windes', 'is_translation': True}
    app_module._call_gemini_simple = lambda prompt, c: seen.append(('gemini', None)) or None
    out = app_module.get_localized_title_via_ai('The Name of the Wind', 'Patrick Rothfuss', 'de',
                                                {'localization_provider': 'ollama', 'localization_model': 'qwen',
                                                 'gemini_api_key': 'k', 'text_provider_chain': ['gemini']})
    check("lookup runs on the slot's provider+model only",
          out and out.get('localized_title') == 'Der Name des Windes' and seen == [('ollama', 'qwen')], f"seen: {seen}")
    seen.clear()
    out = app_module.get_localized_title_via_ai('El nombre del viento', 'Patrick Rothfuss', 'en',
                                                {'localization_provider': 'ollama'})
    check("English target is looked up (provider's own model)", seen == [('ollama', None)], f"seen: {seen}")
finally:
    app_module._call_ollama_simple, app_module._call_gemini_simple = _saved_simple


print("\n--- Endpoints ---")
BASE_CONFIG = {
    'multilang_naming_mode': 'preferred', 'preferred_language': 'de',
    'naming_format': 'author/title', 'series_grouping': False,
}

with tempfile.TemporaryDirectory() as tmp:
    lib = Path(tmp) / 'library'
    lib2 = Path(tmp) / 'library2'
    (lib2 / 'Rothfuss' / 'name of the wind').mkdir(parents=True)
    lib.mkdir()
    db_path = Path(tmp) / 'library.db'
    database.set_db_path(str(db_path))
    database.init_db(str(db_path))
    config = dict(BASE_CONFIG, library_paths=[str(lib), str(lib2)])
    app_module.load_config = lambda: dict(config)
    ai_calls = []

    def fake_ai(title, author, language, cfg):
        ai_calls.append((title, language))
        return {'localized_title': 'Der Name des Windes', 'is_translation': True, 'notes': 'Klett-Cotta'}
    app_module.get_localized_title_via_ai = fake_ai
    tl.clear_cache()

    old_path = str(lib2 / 'Rothfuss' / 'name of the wind')
    conn = database.get_db()
    c = conn.cursor()
    c.execute('''INSERT INTO books (path, current_author, current_title, status, profile)
                 VALUES (?, 'Rothfuss', 'name of the wind', 'pending_fix', NULL)''', (old_path,))
    book_id = c.lastrowid
    c.execute('''INSERT INTO history (book_id, old_author, old_title, new_author, new_title, old_path, new_path,
                                      status, new_narrator, new_series, new_series_num, new_year)
                 VALUES (?, 'Rothfuss', 'name of the wind', 'Patrick Rothfuss', 'The Name of the Wind', ?, ?,
                         'pending_fix', 'Nick Podehl', 'Kingkiller Chronicle', '1', '2007')''',
              (book_id, old_path, str(lib2 / 'Patrick Rothfuss' / 'The Name of the Wind')))
    fix_id = c.lastrowid
    c.execute('''INSERT INTO books (path, current_author, current_title, status) VALUES ('/x/y', 'A', 'B', 'fixed')''')
    c.execute('''INSERT INTO history (book_id, old_author, old_title, new_author, new_title, old_path, new_path, status)
                 VALUES (?, 'A', 'B', 'A', 'The Name of the Wind', '/x/y', '/x/z', 'fixed')''', (c.lastrowid,))
    applied_id = c.lastrowid
    conn.commit()
    conn.close()
    client = app_module.app.test_client()

    def fix_row():
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        row = conn.execute('SELECT h.*, b.user_locked FROM history h JOIN books b ON b.id = h.book_id WHERE h.id = ?',
                           (fix_id,)).fetchone()
        conn.close()
        return row

    r = client.post(f'/api/localized_title/{fix_id}')
    check("lookup offers the official title", r.status_code == 200 and r.json.get('title') == 'Der Name des Windes'
          and r.json.get('language_name') == 'German' and r.json.get('current_title') == 'The Name of the Wind',
          f"got: {r.status_code} {r.get_data(as_text=True)[:200]}")
    check("lookup changes nothing", fix_row()['new_title'] == 'The Name of the Wind' and not fix_row()['user_locked'])

    r = client.post(f'/api/localized_title/{fix_id}/use', json={'title': 'Something Else Entirely'})
    check("use refuses a title that was not offered", r.status_code == 409, f"got: {r.status_code}")
    check("refused use changes nothing", fix_row()['new_title'] == 'The Name of the Wind')

    r = client.post(f'/api/localized_title/{fix_id}/use', json={'title': 'Der Name des Windes'})
    row = fix_row()
    check("use succeeds", r.status_code == 200 and r.json.get('success'), f"got: {r.status_code} {r.get_data(as_text=True)[:200]}")
    check("fix title replaced", row['new_title'] == 'Der Name des Windes', f"got: {row['new_title']}")
    check("destination stays in the book's own library (not library_paths[0])",
          row['new_path'].startswith(str(lib2) + '/'), f"got: {row['new_path']}")
    check("destination folder uses the new title, not the old one",
          'Der Name des Windes' in Path(row['new_path']).name and 'Name of the Wind' not in row['new_path'],
          f"got: {row['new_path']}")
    check("narrator and year still in the rebuilt folder name",
          'Nick Podehl' in row['new_path'] and '2007' in row['new_path'], f"got: {row['new_path']}")
    check("series/narrator/year kept on the fix",
          row['new_series'] == 'Kingkiller Chronicle' and row['new_narrator'] == 'Nick Podehl' and row['new_year'] == '2007')
    check("still pending (user applies it as usual)", row['status'] == 'pending_fix')
    check("book locked against rescans", row['user_locked'] == 1)
    check("one AI call for lookup + use (cached)", len(ai_calls) == 1, f"calls: {ai_calls}")

    r = client.post(f'/api/localized_title/{applied_id}')
    check("applied fix cannot be retitled", r.status_code == 409, f"got: {r.status_code}")
    r = client.post(f'/api/localized_title/{applied_id}/use', json={'title': 'Der Name des Windes'})
    check("applied fix cannot be retitled via use", r.status_code == 409, f"got: {r.status_code}")
    r = client.post('/api/localized_title/999999')
    check("missing fix -> 404", r.status_code == 404, f"got: {r.status_code}")

    config['multilang_naming_mode'] = 'native'
    r = client.post(f'/api/localized_title/{fix_id}')
    check("native mode -> 409, no AI call", r.status_code == 409 and len(ai_calls) == 1, f"got: {r.status_code}")
    config['multilang_naming_mode'] = 'preferred'

    # A title already in the preferred language is not looked up.
    r = client.post(f'/api/localized_title/{fix_id}')
    check("title already German -> no suggestion, no AI call",
          r.status_code == 200 and r.json.get('title') is None and len(ai_calls) == 1,
          f"got: {r.get_data(as_text=True)[:200]} calls={len(ai_calls)}")

    # Review finding: an English title langdetect calls German must still be looked up
    # (was answered "already looks German" before #336's evidence rule).
    conn = database.get_db()
    c = conn.cursor()
    c.execute("""INSERT INTO books (path, current_author, current_title, status, profile)
                 VALUES (?, 'Card', 'enders game', 'pending_fix', ?)""",
              (str(lib / 'Card' / 'enders game'), '{"languages": ["en", "de"]}'))
    ender_book = c.lastrowid
    c.execute("""INSERT INTO history (book_id, old_author, old_title, new_author, new_title, old_path, new_path, status)
                 VALUES (?, 'Card', 'enders game', 'Orson Scott Card', "Ender's Game", ?, ?, 'pending_fix')""",
              (ender_book, str(lib / 'Card' / 'enders game'), str(lib / 'Orson Scott Card' / "Ender's Game")))
    ender_fix = c.lastrowid
    conn.commit()
    conn.close()
    app_module.get_localized_title_via_ai = lambda *a: (ai_calls.append(a[0]) or
                                                        {'localized_title': 'Das große Spiel', 'is_translation': True})
    before = len(ai_calls)
    r = client.post(f'/api/localized_title/{ender_fix}')
    check("'Ender's Game' is looked up for a German user", len(ai_calls) == before + 1 and
          r.get_json().get('title') == 'Das große Spiel', f"got: {r.get_data(as_text=True)[:200]}")

    # The profile's language list reaches the path builder, as in apply_fix.
    captured = {}
    real_build = app_module.build_new_path

    def capture_build(*a, **k):
        captured.update(k)
        return real_build(*a, **k)
    app_module.build_new_path = capture_build

    # Review finding: an edit between lookup and update must win.
    real_lookup = app_module._lookup_localized_title

    def lookup_then_edit(*a, **k):
        result = real_lookup(*a, **k)
        conn2 = sqlite3.connect(db_path)
        conn2.execute("UPDATE history SET new_author = 'O. S. Card' WHERE id = ?", (ender_fix,))
        conn2.commit()
        conn2.close()
        return result
    app_module._lookup_localized_title = lookup_then_edit
    r = client.post(f'/api/localized_title/{ender_fix}/use', json={'title': 'Das große Spiel'})
    app_module._lookup_localized_title = real_lookup
    app_module.build_new_path = real_build
    conn = sqlite3.connect(db_path)
    ender_title = conn.execute('SELECT new_title FROM history WHERE id = ?', (ender_fix,)).fetchone()[0]
    conn.close()
    check("profile languages passed to the path builder", captured.get('languages') == ['en', 'de'],
          f"got: {captured.get('languages')}")
    check("a concurrent edit makes /use refuse (409)", r.status_code == 409, f"got: {r.status_code}")
    check("a concurrent edit is not overwritten", ender_title == "Ender's Game", f"got: {ender_title}")

    # Re-review: the guard covers every field the path is built from, not just title/author.
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE history SET new_author = 'Orson Scott Card' WHERE id = ?", (ender_fix,))
    conn.commit()
    conn.close()

    def lookup_then_edit_narrator(*a, **k):
        result = real_lookup(*a, **k)
        conn2 = sqlite3.connect(db_path)
        conn2.execute("UPDATE history SET new_narrator = 'Stefan Rudnicki' WHERE id = ?", (ender_fix,))
        conn2.commit()
        conn2.close()
        return result
    app_module._lookup_localized_title = lookup_then_edit_narrator
    r = client.post(f'/api/localized_title/{ender_fix}/use', json={'title': 'Das große Spiel'})
    app_module._lookup_localized_title = real_lookup
    conn = sqlite3.connect(db_path)
    narrator, ender_title = conn.execute('SELECT new_narrator, new_title FROM history WHERE id = ?',
                                         (ender_fix,)).fetchone()
    conn.close()
    check("a concurrent narrator edit makes /use refuse (409)", r.status_code == 409, f"got: {r.status_code}")
    check("the narrator edit survives and the title is unchanged",
          narrator == 'Stefan Rudnicki' and ender_title == "Ender's Game", f"got: {narrator}, {ender_title}")

    print("\n--- Pages ---")
    for page in ('/library', '/history'):
        html = client.get(page).get_data(as_text=True)
        check(f"{page} renders the translate control in preferred mode",
              ('German' in html and 'findLocalizedTitle' in html), "missing")
    config['multilang_naming_mode'] = 'native'
    html = client.get('/history').get_data(as_text=True)
    check("history has no translate button in native mode", 'Find official' not in html)
    html = client.get('/library').get_data(as_text=True)
    check("library has LOCALIZE_LANGUAGE = null in native mode", 'const LOCALIZE_LANGUAGE = null;' in html)

settings_html = (Path(app_module.__file__).parent / 'templates' / 'settings.html').read_text()
check("model box is read-only in text-chain mode (bot review: it has no effect there)",
      'onchange="syncLocalizationModelField()"' in settings_html and 'model.readOnly = chain;' in settings_html
      and "addEventListener('DOMContentLoaded', syncLocalizationModelField)" in settings_html)

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
