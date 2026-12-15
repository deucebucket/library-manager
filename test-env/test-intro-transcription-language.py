#!/usr/bin/env python3
"""Issue #344: intro transcription must not force English.

transcribe_audio_intro passed language="en" to Whisper, so German/Dutch/...
audiobook intros were transcribed as phonetic English gibberish and the title
and author parsed from them were wrong.
"""
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app as app_module  # noqa: E402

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


class FakeWhisper:
    """Records the kwargs Whisper was called with; 'hears' German."""

    def __init__(self):
        self.calls = []

    def transcribe(self, path, **kwargs):
        self.calls.append(kwargs)
        text = ("Dies ist Der letzte Wunsch von Andrzej Sapkowski, gelesen von Oliver Siebeck."
                if kwargs.get('language') in (None, 'de') else "These is there let's tvoonsh fon")
        info = SimpleNamespace(language=kwargs.get('language') or 'de', language_probability=0.98)
        return [SimpleNamespace(text=text)], info


fake = FakeWhisper()
real_run = subprocess.run
real_loader = app_module.get_whisper_model
try:
    # Clip extraction (ffmpeg) is not what's under test.
    subprocess.run = lambda *a, **k: SimpleNamespace(returncode=0, stdout=b'', stderr=b'')
    app_module.get_whisper_model = lambda *a, **k: fake
    with tempfile.TemporaryDirectory() as tmp:
        book = Path(tmp) / 'Andrzej Sapkowski' / 'Der letzte Wunsch'
        book.mkdir(parents=True)
        audio = book / '01.mp3'
        audio.write_bytes(b'\x00' * 1024)

        text = app_module.transcribe_audio_intro(str(audio))
        check("Whisper is not forced to English", 'language' in fake.calls[-1] and fake.calls[-1]['language'] is None,
              f"got: {fake.calls[-1].get('language')!r}")
        check("German intro comes back as German text",
              text and 'Der letzte Wunsch' in text and 'Sapkowski' in text, f"got: {text!r}")

        # Bot review: an info object without a numeric probability must not crash the log line.
        real_transcribe = fake.transcribe

        def odd_info(path, **kwargs):
            segments, _ = real_transcribe(path, **kwargs)
            return segments, SimpleNamespace(language='de', language_probability=None)
        fake.transcribe = odd_info
        text = app_module.transcribe_audio_intro(str(audio))
        check("missing language probability doesn't break transcription", bool(text), f"got: {text!r}")
        fake.transcribe = lambda path, **kw: (real_transcribe(path, **kw)[0], SimpleNamespace())
        text = app_module.transcribe_audio_intro(str(audio))
        check("info without a language attribute doesn't break transcription", bool(text), f"got: {text!r}")
        fake.transcribe = real_transcribe

        text = app_module.transcribe_audio_intro(str(audio), language='de')
        check("a known language is passed through as a hint", fake.calls[-1].get('language') == 'de',
              f"got: {fake.calls[-1].get('language')!r}")
        check("hinted transcription still returns text", bool(text))
finally:
    subprocess.run = real_run
    app_module.get_whisper_model = real_loader

source = Path(app_module.__file__).read_text()
check("no hard-coded English left in transcribe_audio_intro",
      'language="en",  # Assume English' not in source)

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
