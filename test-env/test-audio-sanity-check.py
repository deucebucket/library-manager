#!/usr/bin/env python3
"""Issue #317: the audio-ID path sanity check must only use real path evidence.

E2e repro: Skaldleita identified ``Unknown/a7f3k2/01.m4b`` (tags stripped) as
Brandon Sanderson - Edge Dancer from the database, and LM vetoed it because
library-root words ("rag_data", "library") and placeholders ("unknown")
counted as path hints that the answer didn't overlap.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from library_manager.pipeline.layer_audio_id import _validate_ai_result_against_path  # noqa: E402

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


def run(author, title, folder_hint, book_path):
    result = {'author': author, 'title': title, 'confidence': 'high'}
    return _validate_ai_result_against_path(result, folder_hint, book_path)


print("\n--- Folders with no information cannot veto ---")
r = run('Brandon Sanderson', 'Edge Dancer', 'Unknown - a7f3k2',
        '/mnt/rag_data/lm-e2e/library/Unknown/a7f3k2')
check("hash folder under Unknown: DB match kept", not r.get('sanity_failed'), f"got: {r}")

r = run('Brandon Sanderson', 'Edgedancer', 'None - 9f8e7d6c5b4a',
        '/data/audiobooks/library/9f8e7d6c5b4a')
check("flat hash folder with None author: kept", not r.get('sanity_failed'), f"got: {r}")

r = run('Andy Weir', 'Artemis', 'Unknown - Audiobook',
        '/mnt/media/Audiobooks/Unknown/Audiobook')
check("placeholder-only folder: kept", not r.get('sanity_failed'), f"got: {r}")

print("\n--- Library root words are not evidence ---")
r = run('Brandon Sanderson', 'Edgedancer', 'Unknown - 01',
        '/srv/library-manager/media/library/Unknown/01')
check("root path words ignored", not r.get('sanity_failed'), f"got: {r}")

print("\n--- Informative folders still veto mismatches ---")
r = run('And Charles R', 'Allen, Jr', 'ANNIE JACOBSEN - Operation Paperclip',
        '/library/ANNIE JACOBSEN/Operation Paperclip')
check("docstring case: misparse vetoed", r.get('sanity_failed') is True, f"got: {r}")

r = run('Anne Rice', 'Lasher', 'Stephen King - It',
        '/library/Stephen King/It')
check("wrong DB match against a clear folder: vetoed", r.get('sanity_failed') is True, f"got: {r}")

print("\n--- Matching answers pass ---")
r = run('Brent Weeks', 'Perfect Shadow', 'None - [audiobookbay] A.Perfect.Shadow.Night.Angel.0.5.Brent.Weeks.M4B',
        '/library/[audiobookbay] A.Perfect.Shadow.Night.Angel.0.5.Brent.Weeks.M4B')
check("torrent-named folder with overlap: kept", not r.get('sanity_failed'), f"got: {r}")
check("torrent-named folder keeps high confidence", r.get('confidence') == 'high', f"got: {r.get('confidence')}")

print("\n--- Review of #326: one distinctive word still vetoes, junk words don't ---")
for hint in ("Unknown - Dune", "Unknown - The Book Thief"):
    r = run('Brandon Sanderson', 'Mistborn', hint, f'/library/{hint}')
    check(f"wrong ID vs '{hint}': vetoed", r.get('sanity_failed') is True, f"got: {r}")
r = run('Andy Weir', 'Project Hail Mary', 'Downloads', '/library/Downloads')
check("junk-only folder 'Downloads' can't veto a match", not r.get('sanity_failed'), f"got: {r}")
for hint, author, title in [
        ('artemis_weir_audiobook', 'Andy Weir', 'Artemis'),
        ('Anne Rice [Mayfair witches 02] Lasher', 'Anne Rice', 'Lasher'),
        ('Alien Covenant Origins (2017) - Foster', 'Alan Dean Foster', 'Alien: Covenant Origins'),
        ('last wish unabridged', 'Andrzej Sapkowski', 'The Last Wish')]:
    r = run(author, title, hint, f'/library/{hint}')
    check(f"e2e folder '{hint}': correct ID kept at high", not r.get('sanity_failed') and r.get('confidence') == 'high',
          f"got: {r}")

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
