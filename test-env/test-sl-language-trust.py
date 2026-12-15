#!/usr/bin/env python3
"""Issue #347: how much to trust Skaldleita's spoken-language detection.

Since skaldleita#214, /api/identify_audio returns detected_language and
language_confidence. Confidence is null for most jobs (Groq reports a language
but no probability), so null must mean "detected, unscored": never 0, never 1.
"""
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from library_manager.pipeline import layer_audio_id as lai  # noqa: E402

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


class Detector:
    def __init__(self, answer):
        self.answer = answer
        self.calls = 0

    def __call__(self, path, config):
        self.calls += 1
        return {'language': self.answer} if self.answer else None


AUDIO = Path('/tmp/book/01.mp3')
ON = {'detect_language_from_audio': True, 'preferred_language': 'en'}
OFF = {'detect_language_from_audio': False, 'preferred_language': 'en'}


def resolve(config, detector, sl_lang, sl_conf, title="Der letzte Wunsch", series=None):
    with patch.object(lai, 'get_series_language_override', return_value=None):
        return lai._resolve_metadata_language(AUDIO, title, config, detect_audio_language_fn=detector,
                                              series_name=series, audio_language=sl_lang,
                                              audio_language_confidence=sl_conf)


print("Scored and trusted")
d = Detector('en')
check("p=0.95 'de' is used as-is", resolve(ON, d, 'de', 0.95) == 'de')
check("... without running local detection", d.calls == 0, f"calls={d.calls}")
check("exactly at the threshold is trusted", resolve(ON, Detector('en'), 'de', lai.SKALDLEITA_LANGUAGE_TRUST) == 'de')

print("Unscored (Groq): detected, not trusted outright")
d = Detector('de')
check("null confidence + local detection on -> local detection runs", resolve(ON, d, 'nl', None) == 'de' and d.calls == 1,
      f"calls={d.calls}")
d = Detector(None)
check("local detection finds nothing -> Skaldleita's language, not the title guess",
      resolve(ON, d, 'nl', None, title="The Last Wish") == 'nl')
check("local detection off -> Skaldleita's language beats a title guess",
      resolve(OFF, Detector('xx'), 'de', None, title="The Last Wish") == 'de')
check("null is not 0: an unscored detection is not thrown away", resolve(OFF, None, 'de', None, title=None) == 'de')

print("Low score")
d = Detector('en')
check("p=0.40 -> local detection runs and wins", resolve(ON, d, 'de', 0.40) == 'en' and d.calls == 1)

print("Junk confidence values are treated as unscored, not as numbers")
for junk in ('0.99', True, 1.5, -0.2, float('nan')):
    d = Detector('fr')
    check(f"confidence {junk!r} -> unscored", resolve(ON, d, 'de', junk) == 'fr' and d.calls == 1, f"calls={d.calls}")

print("Missing (jobs before skaldleita#214) = unknown, never English")
check("no SL language, detection off -> title evidence decides",
      resolve(OFF, None, None, None, title="Der Name des Windes") == 'de')
check("no SL language, no title evidence -> not defaulted to English by this path",
      resolve(OFF, None, None, None, title=None) is None)

print("A series lock still wins")
with patch.object(lai, 'get_series_language_override', return_value='pl'):
    got = lai._resolve_metadata_language(AUDIO, "x", ON, detect_audio_language_fn=Detector('de'), series_name='Wiedźmin',
                                         audio_language='de', audio_language_confidence=0.99)
check("series override beats a trusted Skaldleita detection", got == 'pl', got)

print("Skaldleita client passes language_confidence through")
source = (Path(lai.__file__).resolve().parents[1] / 'providers' / 'bookdb.py').read_text()
check("bookdb result carries language_confidence", "'language_confidence': data.get('language_confidence')" in source)
caller = Path(lai.__file__).read_text()
check("audio-ID caller sends detected_language as audio evidence, not as a hard hint",
      "audio_language=result.get('detected_language')" in caller
      and "language_hint=None if result.get('detected_language')" in caller)

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
