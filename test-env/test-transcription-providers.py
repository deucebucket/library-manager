#!/usr/bin/env python3
"""Issue #343: one transcription step with a configurable provider order.

Local Whisper, the user's own Whisper server (any OpenAI-compatible
/audio/transcriptions endpoint) and Gemini, tried in the user's order. A real
local HTTP server stands in for the Whisper server and for Gemini.
"""
import json
import os
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

DATA = tempfile.mkdtemp(prefix='lm-tx-')
os.environ['DATA_DIR'] = DATA
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import app as app_module  # noqa: E402
from library_manager.providers import transcription as tx  # noqa: E402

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


# ---------------------------------------------------------------- fake server
REQUESTS = []
BEHAVIOUR = {'whisper_status': 200, 'whisper_text': 'Dies ist Der letzte Wunsch von Andrzej Sapkowski.',
             'gemini_status': 200, 'gemini_text': 'This is The Last Wish by Andrzej Sapkowski.'}


class Fake(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        REQUESTS.append({'path': self.path, 'headers': dict(self.headers), 'body': body})
        if self.path.endswith('/audio/transcriptions'):
            status, payload = BEHAVIOUR['whisper_status'], {'text': BEHAVIOUR['whisper_text']}
        elif ':generateContent' in self.path:
            status = BEHAVIOUR['gemini_status']
            payload = {'candidates': [{'content': {'parts': [{'text': BEHAVIOUR['gemini_text']}]}}]}
        else:
            status, payload = 404, {'error': 'no'}
        if status != 200:
            payload = {'error': {'message': 'quota exceeded, limit: 0'}}
        out = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(out)))
        self.end_headers()
        self.wfile.write(out)


server = HTTPServer(('127.0.0.1', 0), Fake)
threading.Thread(target=server.serve_forever, daemon=True).start()
BASE = f"http://127.0.0.1:{server.server_port}"
tx.GEMINI_API_URL = f"{BASE}/v1beta/models"

clip = Path(DATA) / 'clip.mp3'
clip.write_bytes(b'ID3' + b'\x00' * 2048)


def field(req, name):
    """Value of a multipart form field."""
    marker = f'name="{name}"'.encode()
    body = req['body']
    i = body.find(marker)
    if i < 0:
        return None
    start = body.find(b'\r\n\r\n', i) + 4
    return body[start:body.find(b'\r\n--', start)].decode()


class FakeLocal:
    def __init__(self, text):
        self.text, self.calls = text, []

    def transcribe(self, path, **kw):
        self.calls.append(kw)
        return [SimpleNamespace(text=self.text)], SimpleNamespace(language='de', language_probability=0.9)


print("Chain order")
check("never set -> local, server, Gemini", tx.provider_chain({}) == ['local', 'whisper_server', 'gemini'])
check("empty list means off, not the default", tx.provider_chain({'transcription_provider_chain': []}) == [])
check("comma string, unknown names and duplicates cleaned",
      tx.provider_chain({'transcription_provider_chain': 'gemini, bogus,gemini,local'}) == ['gemini', 'local'])

print("Server URL")
for raw, want in [('http://h:8000', 'http://h:8000/v1'), ('http://h:8000/v1/', 'http://h:8000/v1'),
                  ('http://h:8000/v1/audio/transcriptions', 'http://h:8000/v1'), ('', '')]:
    check(f"normalize {raw!r}", tx.normalize_server_url(raw) == want, tx.normalize_server_url(raw))
check("legacy openai_api_key still works without a URL",
      tx.whisper_server_settings({'openai_api_key': 'sk-old'}) == ('https://api.openai.com/v1', 'whisper-1', 'sk-old'))
check("nothing set -> no server", tx.whisper_server_settings({}) is None)

print("Your Whisper server")
cfg = {'transcription_provider_chain': ['whisper_server'], 'whisper_server_url': BASE,
       'whisper_server_model': 'Systran/faster-whisper-small', 'whisper_server_api_key': 'k-123'}
REQUESTS.clear()
got = tx.transcribe_clip(str(clip), cfg, prompt='Possible names: Sapkowski', language='de')
req = REQUESTS[-1] if REQUESTS else {}
check("transcribed by the server", got == {'text': BEHAVIOUR['whisper_text'], 'provider': 'whisper_server'}, got)
check("posted to {url}/v1/audio/transcriptions", req.get('path') == '/v1/audio/transcriptions', req.get('path'))
check("bearer key sent", req.get('headers', {}).get('Authorization') == 'Bearer k-123')
check("model, language and prompt sent",
      field(req, 'model') == 'Systran/faster-whisper-small' and field(req, 'language') == 'de'
      and field(req, 'prompt') == 'Possible names: Sapkowski', (field(req, 'model'), field(req, 'language')))
REQUESTS.clear()
tx.transcribe_clip(str(clip), {**cfg, 'whisper_server_api_key': ''})
check("no key -> no Authorization header (local servers)", 'Authorization' not in REQUESTS[-1]['headers'])
REQUESTS.clear()
tx.transcribe_clip(str(clip), cfg)
check("no language -> server detects it (no language field)", field(REQUESTS[-1], 'language') is None)

print("Fallback order")
local = FakeLocal('Local whisper heard this intro clearly.')
both = {**cfg, 'transcription_provider_chain': ['local', 'whisper_server'], 'whisper_model': 'small'}
REQUESTS.clear()
got = tx.transcribe_clip(str(clip), both, local_model_loader=lambda name: local)
check("local first when it works; server not called", got['provider'] == 'local' and not REQUESTS, got)
got = tx.transcribe_clip(str(clip), both, local_model_loader=lambda name: None)
check("no local Whisper -> server", got and got['provider'] == 'whisper_server', got)
BEHAVIOUR['whisper_status'] = 500
gem = {**both, 'transcription_provider_chain': ['whisper_server', 'gemini'], 'gemini_api_key': 'g-key',
       'gemini_model': 'gemini-2.5-flash'}
REQUESTS.clear()
got = tx.transcribe_clip(str(clip), gem)
check("server error -> Gemini", got and got['provider'] == 'gemini', got)
check("Gemini got the audio inline with the key header",
      any(':generateContent' in r['path'] and r['headers'].get('x-goog-api-key') == 'g-key'
          and b'inline_data' in r['body'] for r in REQUESTS))
BEHAVIOUR['whisper_status'] = 200
got = tx.transcribe_clip(str(clip), {**both, 'transcription_provider_chain': ['local', 'whisper_server']},
                         local_model_loader=lambda name: FakeLocal('hi'), min_chars=21)
check("too-short answer moves on to the next provider", got and got['provider'] == 'whisper_server', got)
REQUESTS.clear()
check("empty chain -> no transcription, no calls",
      tx.transcribe_clip(str(clip), {**cfg, 'transcription_provider_chain': []}) is None and not REQUESTS)

print("Gemini quota trips the circuit breaker")
BEHAVIOUR['gemini_status'] = 429
with patch('library_manager.providers.rate_limiter.record_api_failure') as failure:
    tx.transcribe_clip(str(clip), {**gem, 'transcription_provider_chain': ['gemini']})
check("quota exhausted -> recorded twice (trips now)", failure.call_count == 2, failure.call_count)
BEHAVIOUR['gemini_status'] = 200

print("Settings test helper")
check("server OK", tx.test_provider('whisper_server', str(clip), cfg)['ok'] is True)
BEHAVIOUR['whisper_status'] = 401
res = tx.test_provider('whisper_server', str(clip), cfg)
check("server error is shown", res['ok'] is False and '401' in res['detail'], res)
BEHAVIOUR['whisper_status'] = 200
check("no URL -> says so", tx.test_provider('whisper_server', str(clip), {})['detail'] == 'No server URL set')
check("Gemini without key -> says so", 'Gemini API key' in tx.test_provider('gemini', str(clip), {})['detail'])
check("no local Whisper -> says so", tx.test_provider('local', str(clip), {}, local_model_loader=lambda n: None)['ok'] is False)

print("App wrappers use the chain")
def fake_ffmpeg(cmd, *a, **k):
    """Stand-in for ffmpeg: writes some bytes to the output path (the last argument)."""
    Path(cmd[-1]).write_bytes(b'ID3' + b'\x00' * 512)
    return SimpleNamespace(returncode=0, stdout=b'', stderr=b'')
server_cfg = {**app_module.load_config(), **cfg, 'transcription_provider_chain': ['local', 'whisper_server']}
with tempfile.TemporaryDirectory() as tmp:
    book = Path(tmp) / 'Andrzej Sapkowski' / 'Der letzte Wunsch'
    book.mkdir(parents=True)
    audio = book / '01.mp3'
    audio.write_bytes(b'\x00' * 1024)
    with patch('subprocess.run', side_effect=fake_ffmpeg), \
            patch.object(app_module, 'load_config', return_value=server_cfg), \
            patch.object(app_module, 'get_whisper_model', return_value=None):
        REQUESTS.clear()
        text = app_module.transcribe_audio_intro(str(audio), language='de')
        check("intro: no local Whisper -> your server transcribes it", text == BEHAVIOUR['whisper_text'], text)
        req = REQUESTS[-1] if REQUESTS else {}
        check("intro: folder hints reach the server as a prompt", 'Sapkowski' in (field(req, 'prompt') or ''),
              field(req, 'prompt'))
        check("intro: language hint reaches the server", field(req, 'language') == 'de')
        REQUESTS.clear()
        text = app_module.transcribe_audio_clip(str(audio))
        check("content clip: no longer OpenAI-only", text == BEHAVIOUR['whisper_text'] and REQUESTS
              and REQUESTS[-1]['path'] == '/v1/audio/transcriptions', text)
        with patch.object(app_module, 'extract_audio_sample', return_value=str(clip)), \
                patch('os.unlink'):
            check("audio chain helper uses the configured step",
                  app_module.transcribe_audio_local(str(audio)) == BEHAVIOUR['whisper_text'])
        check("layer 4 helper uses the configured step",
              app_module.transcribe_with_whisper(str(clip), server_cfg) == BEHAVIOUR['whisper_text'])

print("Settings save and secrets")
client = app_module.app.test_client()
config_path = Path(DATA) / 'config.json'
secrets_path = Path(DATA) / 'secrets.json'
secrets = json.loads(secrets_path.read_text()) if secrets_path.exists() else {}
secrets['openai_api_key'] = 'sk-legacy'
secrets_path.write_text(json.dumps(secrets))
r = client.post('/settings', data={
    'transcription_provider_chain': 'whisper_server,gemini,bogus', 'whisper_server_url': f'{BASE}/v1',
    'whisper_server_model': 'small', 'whisper_server_api_key': 'k-secret', 'transcription_gemini_model': '',
})
saved = json.loads(config_path.read_text())
secrets = json.loads(secrets_path.read_text())
check("settings save redirects", r.status_code in (302, 303), r.status_code)
check("chain saved, unknown dropped", saved.get('transcription_provider_chain') == ['whisper_server', 'gemini'],
      saved.get('transcription_provider_chain'))
check("server URL and model saved", saved.get('whisper_server_url') == f'{BASE}/v1' and saved.get('whisper_server_model') == 'small')
check("server key goes to secrets, not config.json",
      secrets.get('whisper_server_api_key') == 'k-secret' and 'whisper_server_api_key' not in saved)
check("legacy openai_api_key is not copied into config.json", 'openai_api_key' not in saved)
client.post('/settings', data={'transcription_provider_chain': 'local', 'whisper_server_url': 'ftp://nope',
                               'whisper_server_model': '', 'transcription_gemini_model': ''})
saved = json.loads(config_path.read_text())
check("non-http URL refused", saved.get('whisper_server_url') == '', saved.get('whisper_server_url'))
check("blank key keeps the saved key", json.loads(secrets_path.read_text()).get('whisper_server_api_key') == 'k-secret')
client.post('/settings', data={'transcription_provider_chain': '', 'whisper_server_url': '',
                               'whisper_server_model': '', 'transcription_gemini_model': ''})
check("all providers unchecked saves an empty chain",
      json.loads(config_path.read_text()).get('transcription_provider_chain') == [])
html = client.get('/settings').get_data(as_text=True)
check("settings page shows the chain, fields and Test buttons",
      'id="transcription-provider-chain"' in html and 'id="whisper_server_url"' in html
      and "testTranscription('whisper_server', this)" in html)
check("saved key value is never sent to the browser", 'k-secret' not in html and 'sk-legacy' not in html)

print("Test endpoint")
REQUESTS.clear()
r = client.post('/api/test_transcription', json={'provider': 'whisper_server', 'whisper_server_url': BASE})
check("test endpoint reaches an unsaved server URL", r.status_code == 200 and r.json.get('ok') is True,
      r.get_data(as_text=True)[:200])
sent = REQUESTS[-1] if REQUESTS else {}
check("test clip is a real WAV, sent as audio/wav, with the saved key",
      b'Content-Type: audio/wav' in sent.get('body', b'') and b'RIFF' in sent.get('body', b'')
      and sent.get('headers', {}).get('Authorization') == 'Bearer k-secret')
r = client.post('/api/test_transcription', json={'provider': 'whisper_server', 'whisper_server_url': 'file:///etc/passwd'})
check("test endpoint refuses non-http URLs", r.json.get('ok') is False and 'http' in r.json.get('detail', ''))
r = client.post('/api/test_transcription', json={'provider': 'shell'})
check("unknown provider -> 400", r.status_code == 400)

server.shutdown()
print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
