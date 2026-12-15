"""One transcription step with a configurable provider order (Issue #343).

Library Manager is local-first: transcription can run on Whisper inside LM, on
the user's own Whisper server (any OpenAI-compatible ``/audio/transcriptions``
endpoint: Speaches/faster-whisper-server, whisper.cpp server, LocalAI, Groq,
OpenAI itself) or on Gemini, which hears audio natively. The order comes from
``transcription_provider_chain``; providers that aren't set up are skipped.

Callers hand in an already-extracted audio clip; clip extraction stays where it
was. Skaldleita keeps transcribing inside its own identification call.
"""
import base64
import logging
import os
import shutil
import subprocess

import requests

logger = logging.getLogger(__name__)

PROVIDERS = ('local', 'whisper_server', 'gemini')
DEFAULT_CHAIN = ['local', 'whisper_server', 'gemini']
OPENAI_TRANSCRIPTION_URL = 'https://api.openai.com/v1'
GEMINI_API_URL = 'https://generativelanguage.googleapis.com/v1beta/models'

GEMINI_PROMPT = (
    "Transcribe this audio verbatim. Return only the spoken words, in the language "
    "they are spoken, with no commentary, labels, timestamps or translation. "
    "If nothing is spoken, return an empty response."
)


_MIME_TYPES = {'.mp3': 'audio/mpeg', '.wav': 'audio/wav', '.m4a': 'audio/mp4', '.ogg': 'audio/ogg',
               '.flac': 'audio/flac', '.webm': 'audio/webm'}


def _mime_type(path):
    return _MIME_TYPES.get(os.path.splitext(path)[1].lower(), 'audio/mpeg')


def provider_chain(config):
    """The configured order, keeping only known providers, without duplicates."""
    chain = config.get('transcription_provider_chain')
    if chain is None:
        chain = DEFAULT_CHAIN  # never set; an empty list means the user turned every provider off
    if isinstance(chain, str):
        chain = [p.strip() for p in chain.split(',')]
    seen = []
    for provider in chain:
        provider = str(provider).strip().lower()
        if provider in PROVIDERS and provider not in seen:
            seen.append(provider)
    return seen


def normalize_server_url(url):
    """Base URL ending in /v1, from whatever the user pasted."""
    base = (url or '').strip().rstrip('/')
    for suffix in ('/audio/transcriptions', '/audio', '/models'):
        if base.endswith(suffix):
            base = base[:-len(suffix)].rstrip('/')
    if base and not base.endswith('/v1'):
        base = f'{base}/v1'
    return base


def whisper_server_settings(config):
    """(url, model, key) for the Whisper server, or None if not set up.

    A legacy ``openai_api_key`` in secrets.json (the only way OpenAI's Whisper
    was ever configured) still works when no server URL is set.
    """
    url = normalize_server_url(config.get('whisper_server_url'))
    key = (config.get('whisper_server_api_key') or '').strip()
    model = (config.get('whisper_server_model') or '').strip()
    if url:
        return url, model or 'whisper-1', key
    legacy_key = (config.get('openai_api_key') or '').strip()
    if legacy_key:
        return OPENAI_TRANSCRIPTION_URL, model or 'whisper-1', legacy_key
    return None


def _local(sample_path, config, prompt, language, local_model_loader, local_options):
    model = local_model_loader(config.get('whisper_model') or None) if local_model_loader else None
    if model is not None:
        kwargs = dict(local_options or {})
        if prompt:
            kwargs.setdefault('initial_prompt', prompt)
        if language:
            kwargs.setdefault('language', language)
        kwargs.setdefault('beam_size', 5)
        segments, _info = model.transcribe(sample_path, **kwargs)
        return ' '.join(seg.text for seg in segments).strip()

    whisper_cpp = shutil.which('whisper.cpp') or shutil.which('whisper-cpp')
    if whisper_cpp:
        result = subprocess.run([whisper_cpp, '-f', sample_path, '-otxt', '-np'],
                                capture_output=True, text=True, timeout=300)
        txt_path = sample_path + '.txt'
        if result.returncode == 0 and os.path.exists(txt_path):
            try:
                with open(txt_path, 'r') as f:
                    return f.read().strip()
            finally:
                os.unlink(txt_path)
    return None


def _whisper_server(sample_path, config, prompt, language, *_):
    settings = whisper_server_settings(config)
    if not settings:
        return None
    url, model, key = settings
    data = {'model': model, 'response_format': 'json'}
    if prompt:
        data['prompt'] = prompt
    if language:
        data['language'] = language
    headers = {'Authorization': f'Bearer {key}'} if key else {}
    with open(sample_path, 'rb') as audio:
        resp = requests.post(f'{url}/audio/transcriptions', headers=headers,
                             files={'file': (os.path.basename(sample_path), audio, _mime_type(sample_path))},
                             data=data, timeout=180)
    if resp.status_code != 200:
        raise TranscriptionError(f"Whisper server {url} answered {resp.status_code}: {resp.text[:200]}")
    try:
        return (resp.json().get('text') or '').strip()
    except ValueError:
        return resp.text.strip()  # servers asked for json sometimes send plain text


def _gemini_settings(config):
    """(key, model) for Gemini transcription, or None if not set up."""
    key = (config.get('gemini_api_key') or '').strip()
    model = (config.get('transcription_gemini_model') or config.get('gemini_model') or '').strip()
    return (key, model) if key and model else None


def _gemini(sample_path, config, prompt, language, *_):
    settings = _gemini_settings(config)
    if not settings:
        return None
    key, model = settings
    try:
        from library_manager.providers.rate_limiter import (
            is_circuit_open, rate_limit_wait, record_api_failure)
    except ImportError:  # pragma: no cover - layout guard
        is_circuit_open = rate_limit_wait = record_api_failure = None
    if is_circuit_open and is_circuit_open('gemini'):
        raise TranscriptionError("Gemini is paused after repeated errors (circuit breaker); try again later")
    if rate_limit_wait:
        rate_limit_wait('gemini')
    instructions = GEMINI_PROMPT
    if prompt:
        instructions += f" Context for spelling names: {prompt}"
    with open(sample_path, 'rb') as audio:
        encoded = base64.b64encode(audio.read()).decode('ascii')
    resp = requests.post(
        f"{GEMINI_API_URL}/{model}:generateContent",
        headers={'Content-Type': 'application/json', 'x-goog-api-key': key},
        json={'contents': [{'parts': [{'text': instructions},
                                      {'inline_data': {'mime_type': _mime_type(sample_path), 'data': encoded}}]}],
              'generationConfig': {'temperature': 0}},
        timeout=180)
    if resp.status_code != 200:
        detail = resp.text[:300]
        logger.info(f"[TRANSCRIBE] Gemini answered {resp.status_code}: {detail[:200]}")
        if record_api_failure and resp.status_code == 429:
            record_api_failure('gemini')
            if 'limit: 0' in detail or 'exceeded' in detail.lower():
                record_api_failure('gemini')  # daily quota gone: trip the breaker now
        raise TranscriptionError(f"Gemini answered {resp.status_code}: {detail[:200]}")
    parts = (resp.json().get('candidates') or [{}])[0].get('content', {}).get('parts') or []
    return ' '.join(p.get('text', '') for p in parts).strip()


class TranscriptionError(Exception):
    """A provider answered with an error (shown by the Settings test)."""


_PROVIDER_FUNCS = {'local': _local, 'whisper_server': _whisper_server, 'gemini': _gemini}


def transcribe_clip(sample_path, config, prompt=None, language=None, local_model_loader=None,
                    local_options=None, min_chars=1, chain=None):
    """Transcribe an audio clip with the first provider in the chain that answers.

    Returns ``{'text': ..., 'provider': ...}`` or None. ``language`` is an ISO
    639-1 hint (None = let the provider detect it). ``chain`` overrides the
    configured order (used by the Settings test button).
    """
    if not sample_path or not os.path.exists(sample_path):
        return None
    for provider in (chain or provider_chain(config)):
        func = _PROVIDER_FUNCS.get(provider)
        if not func:
            continue
        try:
            text = func(sample_path, config, prompt, language, local_model_loader, local_options)
        except Exception as e:
            logger.warning(f"[TRANSCRIBE] {provider} failed: {e}")
            continue
        if text and len(text.strip()) >= min_chars:
            logger.info(f"[TRANSCRIBE] {len(text)} chars via {provider}")
            return {'text': text.strip(), 'provider': provider}
        logger.debug(f"[TRANSCRIBE] {provider} gave no usable transcript")
    return None


def configured_providers(config, local_model_available):
    """Which providers in the chain are set up, for the Settings status line."""
    status = {}
    for provider in provider_chain(config):
        if provider == 'local':
            status[provider] = bool(local_model_available or shutil.which('whisper.cpp') or shutil.which('whisper-cpp'))
        elif provider == 'whisper_server':
            status[provider] = whisper_server_settings(config) is not None
        elif provider == 'gemini':
            status[provider] = _gemini_settings(config) is not None
    return status


def test_provider(provider, sample_path, config, local_model_loader=None):
    """Run one provider on a clip for the Settings test button.

    Returns ``{'ok': bool, 'detail': str}``. A reachable provider that hears no
    speech in the test clip still counts as working.
    """
    func = _PROVIDER_FUNCS.get(provider)
    if not func:
        return {'ok': False, 'detail': f'Unknown provider: {provider}'}
    if provider == 'whisper_server' and not whisper_server_settings(config):
        return {'ok': False, 'detail': 'No server URL set'}
    if provider == 'gemini' and not _gemini_settings(config):
        return {'ok': False, 'detail': 'Needs a Gemini API key and model'}
    try:
        text = func(sample_path, config, None, None, local_model_loader, None)
    except Exception as e:
        return {'ok': False, 'detail': str(e)[:300]}
    if text is None:
        if provider == 'local':
            return {'ok': False, 'detail': 'No local Whisper (faster-whisper or whisper.cpp) available'}
        return {'ok': False, 'detail': 'No answer'}
    return {'ok': True, 'detail': f'Working ({len(text)} chars from the test clip)'}
