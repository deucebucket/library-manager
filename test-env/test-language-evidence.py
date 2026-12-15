#!/usr/bin/env python3
"""Issue #318: only evidence-backed languages may become a book's language.

Two false sources were observed in a live e2e run against Skaldleita:
- Skaldleita's ``language`` is the catalog language of the first matched
  edition (Lasher matched a Spanish OpenLibrary edition), not the audio.
- langdetect on short titles is confidently wrong ("Alien: Covenant Origins"
  -> Dutch at p=1.00, "Sapiens" -> Latvian, "Dune" -> French).
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from library_manager.pipeline.layer_audio_id import (  # noqa: E402
    _detect_title_language,
    _resolve_metadata_language,
)
from library_manager.providers.bookdb import _map_identify_audio_result  # noqa: E402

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


print("\n--- Title language needs evidence for a non-preferred language ---")
# Live false positives: none of these titles may produce a foreign language.
for title in ["Alien: Covenant Origins", "Sapiens", "Dune", "Night Angel",
              "Edgedancer", "Artemis"]:
    lang = _detect_title_language(title, preferred_language='en')
    check(f"{title!r} is not guessed as a foreign language",
          lang in (None, 'en'), f"got: {lang}")

# Genuine foreign titles keep working (function-word evidence present).
for title, expected in [("Der Herr der Ringe", 'de'),
                        ("Der Wuestenplanet", 'de'),
                        ("Cien años de soledad", 'es'),
                        ("El nombre del viento", 'es'),
                        ("Le Petit Prince", 'fr'),
                        ("De ontdekking van de hemel", 'nl'),
                        ("Il nome della rosa", 'it')]:
    lang = _detect_title_language(title, preferred_language='en')
    check(f"{title!r} -> {expected}", lang == expected, f"got: {lang}")

# Script-distinct languages need no function words: the gate passes the
# detector's answer through (choosing between Cyrillic languages is langdetect's job).
lang = _detect_title_language("Мастер и Маргарита", preferred_language='en')
check("Cyrillic title passes the gate", lang not in (None, 'en'), f"got: {lang}")
lang = _detect_title_language("ノルウェイの森", preferred_language='en')
check("Japanese title -> ja", lang == 'ja', f"got: {lang}")

# Review of #324: languages without a function-word list still pass on
# letters distinctive to them; generic accents are not evidence.
for title, expected in [("Pán prstenů", 'cs'), ("Stăpânul inelelor", 'ro')]:
    lang = _detect_title_language(title, preferred_language='en')
    check(f"{title!r} -> {expected} (distinctive letters)", lang == expected, f"got: {lang}")
for title in ["Pokémon Adventures", "Café Society"]:
    lang = _detect_title_language(title, preferred_language='en')
    check(f"{title!r}: a generic accent is not foreign evidence", lang in (None, 'en'), f"got: {lang}")

# Bot review of #324: a function word that is also English is not evidence alone.
for title in ["Live and Let Die", "To Die For", "I Am Legend", "As I Lay Dying", "In Cold Blood"]:
    lang = _detect_title_language(title, preferred_language='en')
    check(f"{title!r} stays English/unknown", lang in (None, 'en'), f"got: {lang}")
lang = _detect_title_language("Die unendliche Geschichte", preferred_language='en')
check("'Die unendliche Geschichte' still German via langdetect + Latin gate", lang in ('de', None), f"got: {lang}")

# Apply-fix path passes the user's preferred language like every other caller.
import inspect  # noqa: E402
import app as app_module  # noqa: E402
apply_source = inspect.getsource(app_module.apply_fix)
check("apply_fix title detection passes preferred_language",
      "detect_title_language(\n            fix_title, load_config().get('preferred_language', 'en'))" in apply_source)

# The preferred language is accepted without function-word proof.
lang = _detect_title_language("Lasher", preferred_language='en')
check("'Lasher' with preferred en -> en", lang == 'en', f"got: {lang}")

# A German-preferring user: an English title without evidence stays unknown
# rather than being forced, and a German title is still German.
lang = _detect_title_language("Der Schwarm", preferred_language='de')
check("preferred de: 'Der Schwarm' -> de", lang == 'de', f"got: {lang}")

lang = _resolve_metadata_language(None, "Alien: Covenant Origins", {'preferred_language': 'en'})
check("resolver does not return nl for 'Alien: Covenant Origins'",
      lang in (None, 'en'), f"got: {lang}")


print("\n--- Skaldleita edition language is not the audio language ---")
LASHER_RESPONSE = {
    'source': 'database',
    'author': 'Anne Rice',
    'title': 'Lasher',
    'language': 'spa',            # catalog language of the first matched edition
    'detected_language': None,    # audio language: unknown on the Groq path
    'transcript': 'LASHER by Anne Rice ...',
    'matched_books': [
        {'id': 4387281, 'title': 'Lasher', 'author_name': 'Anne Rice', 'language': 'spa'},
        {'id': 1, 'title': 'Lasher', 'author_name': 'Anne Rice', 'language': 'eng'},
    ],
}
result = _map_identify_audio_result(LASHER_RESPONSE, 'https://bookdb.example')
check("mapped result exists", bool(result))
check("edition language does not become result language",
      result.get('language') is None, f"got: {result.get('language')}")
check("edition language kept for reference",
      result.get('edition_language') == 'spa', f"got: {result.get('edition_language')}")

detected = dict(LASHER_RESPONSE, detected_language='en')
result = _map_identify_audio_result(detected, 'https://bookdb.example')
check("Skaldleita detected_language is the result language",
      result.get('language') == 'en' and result.get('detected_language') == 'en',
      f"got: {result.get('language')}/{result.get('detected_language')}")

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
