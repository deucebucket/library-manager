"""Skaldleita API provider for Library Manager.

This module provides access to Skaldleita (formerly BookDB), our metadata service with:
- Fuzzy matching via Qdrant vectors (great for messy filenames)
- Large, live book metadata index
- GPU-powered Whisper audio identification
- Series info including book position
- Local/P2P cache support

Note: Internal names use 'bookdb' for backwards compatibility with existing configs.
"""

import os
import re
import time
import logging
import subprocess
import tempfile
import threading
import requests
from pathlib import Path

from library_manager.providers.rate_limiter import (
    rate_limit_wait,
    is_circuit_open,
    record_api_failure,
    record_api_success,
    handle_rate_limit_response,
    API_CIRCUIT_BREAKER,
    API_RATE_LIMITS,
    API_RATE_LOCK,
)
from library_manager.utils.voice_embedding import (
    is_voice_embedding_available,
    extract_voice_embedding_from_clip,
)
from library_manager.utils.audio import build_limited_ffmpeg_command
from library_manager.utils.validation import strip_credit_bleed
from library_manager.utils.skaldleita_identity import (
    provider_skaldleita_identity, skaldleita_identity, canonical_skaldleita_source_url,
)

logger = logging.getLogger(__name__)

# Issue #208: Skaldleita can signal "stop retrying this task" via a server_notice
# in the JSON response. We stash the notice in a thread-local so the caller
# (e.g. the watch-folder worker) can pick it up and mark the item as aborted
# without a 30-second retry loop. Thread-local keeps the signal scoped to the
# thread that issued the matching request.
_abort_state = threading.local()
_terminal_denial_lock = threading.Lock()
_terminal_denial = None

_TERMINAL_CODES = {
    'authentication_required',
    'client_blocked',
    'invalid_client',
    'upgrade_required',
}
_MAX_DENIAL_BODY = 16 * 1024
_MAX_DENIAL_TEXT = 500


def get_and_clear_server_abort():
    """Return (and clear) the last server_notice with action=abort_task seen
    on this thread, or None. Safe to call when none was set."""
    notice = getattr(_abort_state, 'notice', None)
    if notice is not None:
        _abort_state.notice = None
    return notice


def get_terminal_server_denial():
    """Return the process-wide terminal Skaldleita denial, if one was received.

    A terminal 401/403 must stop every provider path from trying another
    Skaldleita credential or endpoint.  The state intentionally lasts until the
    process restarts or a user explicitly replaces the configured key.
    """
    with _terminal_denial_lock:
        return dict(_terminal_denial) if _terminal_denial else None


def clear_terminal_server_denial():
    """Clear terminal denial state after an explicit credential change."""
    global _terminal_denial
    with _terminal_denial_lock:
        _terminal_denial = None


def _bounded_denial_text(value, default=''):
    """Return bounded single-line text safe for logs and user-facing notices."""
    if not isinstance(value, str):
        return default
    value = re.sub(r'[\x00-\x1f\x7f]+', ' ', value)
    value = re.sub(r'<[^>]+>', '', value).strip()
    return value[:_MAX_DENIAL_TEXT] or default


def _denial_detail(response):
    """Parse only the bounded public fields from an auth-denial response."""
    status = getattr(response, 'status_code', 0)
    default_code = 'authentication_required' if status == 401 else 'invalid_client'
    default_message = ('Skaldleita authentication was rejected.' if status == 401
                       else 'Skaldleita denied this Library Manager client.')
    payload = {}
    content = getattr(response, 'content', b'') or b''
    if len(content) <= _MAX_DENIAL_BODY:
        try:
            parsed = response.json()
            if isinstance(parsed, dict):
                payload = parsed
        except (TypeError, ValueError):
            pass
    detail = payload.get('detail', payload)
    if not isinstance(detail, dict):
        detail = {'message': detail}
    code = _bounded_denial_text(detail.get('code'), default_code)
    if code not in _TERMINAL_CODES:
        code = default_code
    return {
        'severity': 'error',
        'code': code,
        'message': _bounded_denial_text(detail.get('message'), default_message),
        'action': 'abort_task',
        'upgrade_url': _bounded_denial_text(detail.get('upgrade_url')),
        'status_code': status,
    }


def handle_terminal_auth_response(response, context='Skaldleita'):
    """Persist a terminal 401/403 and prevent credential downgrade/retry.

    Public-key fallback is selected before a request only when no personal key
    exists.  It is never attempted in response to a rejected personal key.
    """
    global _terminal_denial
    if getattr(response, 'status_code', 0) not in (401, 403):
        return None
    notice = _denial_detail(response)
    with _terminal_denial_lock:
        _terminal_denial = dict(notice)
    _abort_state.notice = dict(notice)
    logger.error('[%s] terminal denial [%s] (HTTP %s): %s',
                 context, notice['code'], notice['status_code'], notice['message'])
    if notice.get('upgrade_url'):
        logger.error('[%s] upgrade: %s', context, notice['upgrade_url'])
    return notice


def _sanitize_api_response(data, context='bookdb'):
    """Sanitize string fields from API responses to prevent path traversal, XSS, and oversized data."""
    if not isinstance(data, dict):
        return data

    MAX_FIELD_LENGTH = 500
    sanitized = {}
    string_fields = ('title', 'author', 'author_name', 'narrator', 'series', 'series_name', 'name', 'variant', 'edition')

    for key, value in data.items():
        if key in string_fields and isinstance(value, str):
            original = value
            # Strip null bytes and control characters (keep newlines for descriptions)
            value = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]', '', value)
            # Strip HTML tags
            value = re.sub(r'<[^>]+>', '', value)
            # Truncate oversized fields
            if len(value) > MAX_FIELD_LENGTH:
                value = value[:MAX_FIELD_LENGTH]
            # Issue #319: names/titles parsed from a spoken intro can carry the
            # next sentence ("Perfect Shadow. Created"); they become folder names.
            if context == 'SKALDLEITA' and key in ('title', 'narrator'):
                value = strip_credit_bleed(value, key)
            # Log if sanitization changed the value
            if value != original:
                logger.warning(f"[{context}] Sanitized '{key}': {original[:100]!r} → {value[:100]!r}")
        sanitized[key] = value

    return sanitized


def _first_book_field(books, *keys):
    """Return the first non-empty value for any of *keys* across a list of books."""
    if not books:
        return None
    for book in books:
        for key in keys:
            value = book.get(key)
            if value:
                return value
    return None


# Skaldleita API endpoint (our metadata service, legacy name: BookDB)
BOOKDB_API_URL = "https://bookdb.deucebucket.com"  # URL unchanged for backwards compatibility
# Public API key for Library Manager users (no config needed)
BOOKDB_PUBLIC_KEY = "lm-public-2024_85TbJ2lbrXGm38tBgliPAcAexLA_AeWxyqvHPbwRIrA"

# User-Agent for tracking requests (helps identify Library Manager traffic)
def get_lm_version():
    """Get the version from the loaded Library Manager application module.

    Docker and Unraid launch ``python app.py``, which registers the application
    as ``__main__`` rather than ``app``. Check both names so production requests
    are never signed as ``LibraryManager/unknown`` merely because of the entry
    point used to start the same application.
    """
    try:
        import sys
        for module_name in ('app', '__main__'):
            module = sys.modules.get(module_name)
            version = getattr(module, 'APP_VERSION', None) if module else None
            if isinstance(version, str) and version.strip():
                return version.strip()
    except (AttributeError, TypeError):
        pass
    return 'unknown'


def get_user_agent():
    """Get the Library Manager User-Agent for Skaldleita requests."""
    return f"LibraryManager/{get_lm_version()}"


# Request signing - uses shared module for Skaldleita sync
# See library_manager/signing.py for constants and derivation logic
# Skaldleita fetches that file to stay in sync automatically
from library_manager.signing import generate_signature, generate_nonce


def get_signed_headers():
    """
    Generate signed headers for Skaldleita API requests.

    Returns dict with User-Agent, X-LM-Signature, X-LM-Timestamp, and X-LM-Nonce.
    Secret is derived from version - changes with each release.
    Nonce prevents replay attacks within the timestamp tolerance window.
    Skaldleita fetches signing.py to stay in sync.

    See library_manager/signing.py for derivation logic.
    """
    timestamp = str(int(time.time()))
    lm_version = get_lm_version()
    nonce = generate_nonce()
    signature = generate_signature(lm_version, timestamp, nonce=nonce)

    return {
        'User-Agent': f'LibraryManager/{lm_version}',
        'X-LM-Signature': signature,
        'X-LM-Timestamp': timestamp,
        'X-LM-Nonce': nonce,
    }


def get_bookdb_api_key(api_key=None):
    """Choose one credential before a request; never downgrade after denial."""
    return api_key.strip() if isinstance(api_key, str) and api_key.strip() else BOOKDB_PUBLIC_KEY


def get_bookdb_headers(api_key=None, content_type=None):
    """Build the common signed and authenticated Skaldleita headers."""
    headers = get_signed_headers()
    headers['X-API-Key'] = get_bookdb_api_key(api_key)
    if content_type:
        headers['Content-Type'] = content_type
    return headers


def get_bookdb_url(bookdb_url=None):
    """Resolve the configured Skaldleita URL without changing its authority."""
    value = bookdb_url or os.environ.get('BOOKDB_URL') or BOOKDB_API_URL
    return str(value).rstrip('/')


def search_bookdb(title, author=None, api_key=None, retry_count=0, bookdb_url=None, config=None,
                  data_dir=None, cache_getter=None):
    """
    Search our Skaldleita metadata service.
    Uses fuzzy matching via Qdrant vectors - great for messy filenames.
    Returns series info including book position if found.

    Now with local/P2P cache support - checks cache first, falls back to API.

    Args:
        title: Book title to search for
        author: Optional author name for better matching
        api_key: Skaldleita API key (uses public key if not provided)
        retry_count: Internal retry counter for rate limiting
        bookdb_url: Custom Skaldleita URL (uses default if not provided)
        config: App config dict for cache settings
        data_dir: Data directory path for cache storage
        cache_getter: Function to get cache instance (for dependency injection)

    Returns:
        dict with title, author, year, series, series_num, etc. or None
    """
    if get_terminal_server_denial():
        logger.debug("Skaldleita: terminal denial active, skipping search")
        return None
    api_key = get_bookdb_api_key(api_key)

    # Check cache first (local + P2P if enabled)
    if cache_getter and config and data_dir:
        try:
            cache = cache_getter(
                data_dir=data_dir,
                enable_p2p=config.get('enable_p2p_cache', False)
            )
            if cache:
                cached = cache.get(title, author)
                if cached:
                    cached = dict(cached)
                    identity = skaldleita_identity(cached)
                    if identity.get('skaldleita_source_url') != canonical_skaldleita_source_url(get_bookdb_url(bookdb_url)):
                        cached.pop('skaldleita_book_id', None)
                        cached.pop('skaldleita_source_url', None)
                    logger.info(f"[CACHE] Hit for: {author} - {title} (source: {cached.get('_cache_source', 'local')})")
                    return cached
        except Exception as e:
            logger.debug(f"Cache lookup error (continuing to API): {e}")

    # Check circuit breaker - skip if we've been rate limited too much
    cb = API_CIRCUIT_BREAKER.get('bookdb', {})
    if cb.get('circuit_open_until', 0) > time.time():
        remaining = int(cb['circuit_open_until'] - time.time())
        logger.debug(f"Skaldleita: Circuit open, skipping ({remaining}s remaining)")
        return None

    rate_limit_wait('bookdb')  # 12.0s delay = max 300/hr (API key tier), never skips

    # Use configured URL or fall back to default cloud URL
    base_url = get_bookdb_url(bookdb_url)

    try:
        # Build the filename to match - include author if we have it
        filename = f"{author} - {title}" if author else title

        resp = requests.post(
            f"{base_url}/match",
            json={"filename": filename},
            headers=get_bookdb_headers(api_key),
            timeout=10
        )

        # Handle rate limiting with exponential backoff
        if resp.status_code == 429:
            rl = handle_rate_limit_response(resp, 'bookdb', retry_count)
            # Adaptive: if BookDB says slow down via Retry-After, increase our
            # min_delay so future requests are paced more conservatively
            if rl['retry_after']:
                try:
                    retry_secs = int(rl['retry_after'])
                    with API_RATE_LOCK:
                        current_delay = API_RATE_LIMITS['bookdb']['min_delay']
                        if retry_secs > current_delay:
                            API_RATE_LIMITS['bookdb']['min_delay'] = float(retry_secs)
                            logger.info(f"[BOOKDB] Adaptive rate limit: increased min_delay "
                                        f"from {current_delay}s to {retry_secs}s per Retry-After header")
                except (ValueError, TypeError):
                    pass
            if rl['should_retry']:
                time.sleep(rl['wait_seconds'])
                return search_bookdb(title, author, api_key, retry_count + 1, bookdb_url,
                                     config, data_dir, cache_getter)
            return None

        if handle_terminal_auth_response(resp, 'SKALDLEITA MATCH'):
            return None

        if resp.status_code != 200:
            logger.debug(f"Skaldleita returned status {resp.status_code}")
            return None

        # Success - reset circuit breaker failures
        if 'bookdb' in API_CIRCUIT_BREAKER:
            API_CIRCUIT_BREAKER['bookdb']['failures'] = 0

        data = resp.json()
        data = _sanitize_api_response(data)

        # Issue #208: honor Skaldleita server_notice. Log every notice; on
        # action=abort_task, stash in thread-local so the watch-folder worker
        # can stop retrying instead of hammering /match every 30s.
        notice = data.get('server_notice')
        if notice:
            code = notice.get('code', 'unknown')
            msg = notice.get('message', '')
            upgrade_url = notice.get('upgrade_url')
            severity = notice.get('severity', 'info')
            logger.warning(f"[SKALDLEITA] server notice ({severity}) [{code}]: {msg}")
            if upgrade_url:
                logger.warning(f"[SKALDLEITA] upgrade: {upgrade_url}")
            if notice.get('action') == 'abort_task':
                _abort_state.notice = notice

        # Check confidence threshold
        if data.get('confidence', 0) < 0.5:
            logger.debug(f"Skaldleita match below confidence threshold: {data.get('confidence')}")
            return None

        series = data.get('series')
        books = data.get('books', [])

        # Need either series or books to return a result
        if not series and not books:
            return None

        # Find the best matching book
        best_book = None
        if books:
            # Try to match title to a specific book
            title_lower = title.lower()
            for book in books:
                book_title = book.get('title', '').lower()
                if title_lower in book_title or book_title in title_lower:
                    best_book = book
                    break
            # If no specific match, use first book
            if not best_book:
                best_book = books[0]

        if best_book:
            best_book = _sanitize_api_response(best_book)

        # Issue #273/#274: Capture ASIN/book_id and language from Skaldleita text match
        # so it can be persisted into the book profile and used for Audible region URLs.
        # ASIN and language may be spread across multiple edition records.
        asin = (data.get('asin')
                or _first_book_field(books, 'asin', 'audible_asin')
                or (best_book.get('asin') if best_book else None)
                or (best_book.get('audible_asin') if best_book else None))
        book_id = data.get('book_id') or (best_book.get('id') if best_book else None)
        language = (data.get('language')
                    or _first_book_field(books, 'language')
                    or (best_book.get('language') if best_book else None))

        # Build result - handle standalone books (no series) and series books
        result = {
            'title': best_book.get('title') if best_book else (series.get('name') if series else None),
            'author': best_book.get('author_name') if best_book else (series.get('author_name', '') if series else ''),
            'year': best_book.get('year_published') if best_book else None,
            'series': series.get('name') if series else None,
            'series_num': best_book.get('series_position') if best_book else None,
            'variant': series.get('variant') if series else None,
            'edition': best_book.get('edition') if best_book else None,
            'asin': asin,
            'book_id': book_id,
            'language': language,
            'source': 'bookdb',
            'confidence': data.get('confidence', 0)
        }
        result.update(provider_skaldleita_identity(data, base_url))

        # Defense-in-depth: also checked in BookProfile.finalize(), but catching
        # here prevents bad data propagation through cache and downstream layers
        # Skaldleita bug #90 - series name imported as author entity
        if result.get('author') and result.get('series'):
            if result['author'].lower().strip() == result['series'].lower().strip():
                logger.warning(f"[BOOKDB] Corrupt data: author '{result['author']}' equals series name, discarding")
                result['author'] = None

        if result['title'] and result['author']:
            logger.info(f"Skaldleita found: {result['author']} - {result['title']}" +
                       (f" ({result['series']} #{result['series_num']})" if result['series'] else "") +
                       f" [confidence: {result['confidence']:.2f}]")

            # Cache successful result (local + P2P if enabled)
            if cache_getter and config and data_dir:
                try:
                    cache = cache_getter(
                        data_dir=data_dir,
                        enable_p2p=config.get('enable_p2p_cache', False)
                    )
                    if cache:
                        cache.put(title, author, result,
                                  source='bookdb',
                                  confidence=result.get('confidence', 0))
                        logger.debug(f"[CACHE] Stored: {author} - {title}")
                except Exception as e:
                    logger.debug(f"Cache write error (non-fatal): {e}")

            return result
        return None

    except Exception as e:
        logger.debug(f"Skaldleita search failed: {e}")
        return None


# Issue #360: values Skaldleita's transcript parser returns when it has nothing.
# They must never become an author, title or narrator - or a folder name.
_PLACEHOLDER_VALUES = {'null', 'none', 'nil', 'n/a', 'na', 'unknown', 'undefined', '-', '?'}


def _drop_placeholder(value):
    """Return None for empty or placeholder strings ("null", "N/A", "Unknown")."""
    if not isinstance(value, str):
        return value
    if value.strip().strip('.').lower() in _PLACEHOLDER_VALUES or not value.strip():
        return None
    return value


def _map_identify_audio_result(data, url):
    """Map a completed Skaldleita identify_audio payload to an LM result.

    Returns the identification dict, a transcript-only dict for AI fallback,
    or None.
    """
    transcript = data.get('transcript') or ''
    matched_books = data.get('matched_books') or []
    logger.info(f"[SKALDLEITA] Result received - transcript: {len(transcript)} chars, matches: {len(matched_books)}")

    if data.get('error'):
        logger.warning(f"[SKALDLEITA] API error: {data['error']}")
        return None

    # Use the top match for author/title/series. ASIN is extracted
    # independently from the matched_books list because Skaldleita may
    # return several editions (common with OpenLibrary/audible data).
    best_match = matched_books[0] if matched_books else None

    # Phase 2: Capture source and requeue_suggested from SL response
    sl_source = data.get('source', 'audio')  # 'database', 'audio', or 'live_scrape'
    requeue_suggested = data.get('requeue_suggested', False)

    # Map sl_source to differentiated source names for trust weighting
    # database = verified DB match (highest), audio = Whisper only, live_scrape = web scraping
    source_map = {
        'database': 'bookdb_audio',
        'audio': 'bookdb_transcript',
        'live_scrape': 'bookdb_scrape',
    }
    mapped_source = source_map.get(sl_source, 'bookdb_audio')

    # Issue #273/#274: Preserve ASIN from Skaldleita response.
    asin = (data.get('asin')
            or _first_book_field(matched_books, 'asin', 'audible_asin')
            or (best_match.get('asin') if best_match else None)
            or (best_match.get('audible_asin') if best_match else None))
    book_id = data.get('book_id') or (best_match.get('id') if best_match else None)
    # Issue #318: Skaldleita's 'language' is the catalog language of one matched
    # edition (Lasher matched a Spanish edition first), not what the audio is
    # spoken in. Only 'detected_language' describes the audio; keep the edition
    # value for reference but never let it drive naming or language prompts.
    detected_language = data.get('detected_language') or None
    edition_language = (data.get('language')
                        or _first_book_field(matched_books, 'language'))

    result = {
        'author': data.get('author') or (best_match.get('author_name') if best_match else None),
        'title': data.get('title') or (best_match.get('title') if best_match else None),
        'narrator': data.get('narrator'),
        'series': best_match.get('series_name') if best_match else None,
        'series_num': best_match.get('series_position') if best_match else None,
        'book_id': book_id,
        'asin': asin,
        'language': detected_language,
        'detected_language': detected_language,
        # Issue #347: null for most jobs (Groq reports no probability) = unscored.
        'language_confidence': data.get('language_confidence'),
        'edition_language': edition_language,
        'source': mapped_source,
        'sl_source': sl_source,  # Where SL got the data: 'database', 'audio', or 'live_scrape'
        'requeue_suggested': requeue_suggested,  # True if LM should retry later
        'confidence': 'high' if best_match or sl_source == 'database' else 'medium',
        # Issue #360: 0 means SL only parsed the transcript; nothing in its catalog backs it.
        'matched_count': len(matched_books),
        'transcript': transcript[:500],
    }
    result = _sanitize_api_response(result, context='SKALDLEITA')
    for field in ('author', 'title', 'narrator'):
        if result.get(field) is not None and _drop_placeholder(result[field]) is None:
            logger.info(f"[SKALDLEITA] Ignoring placeholder {field}: {result[field]!r}")
            result[field] = None
    result.update(provider_skaldleita_identity(data, url))

    if result['author'] and result['title']:
        logger.info(f"[SKALDLEITA] Identified: {result['author']} - {result['title']}" +
                    (f" ({result['series']} #{result['series_num']})" if result.get('series') else ""))
        return result

    if transcript:
        logger.info(f"[SKALDLEITA] No match but got transcript ({len(transcript)} chars) - returning for AI fallback")
        return {'transcript': transcript, 'source': mapped_source}

    logger.warning("[SKALDLEITA] No identification and no transcript returned")
    return None


def sl_unavailable(reason, retry_after=None):
    """Issue #358: Skaldleita couldn't answer right now (rate limit, server error, timeout).

    Distinct from None ("no identification"), so Layer 1 can keep the book for
    audio ID and try again later instead of moving it on for good.
    """
    return {'sl_unavailable': reason, 'retry_after': retry_after}


# Issue #364: audio ID polls its ticket until the job finishes. SL counts every
# poll against the key's hourly limit, so poll on a growing interval instead of
# every 2 seconds, and stop at the first 429 instead of polling into it.
AUDIO_POLL_INTERVALS = (3, 5, 8, 13)  # seconds; the last one repeats
AUDIO_POLL_MAX_INTERVAL = 15
AUDIO_POLL_FIRST_WAIT_MAX = 30
AUDIO_POLL_MAX_ERRORS = 5  # consecutive failed polls before giving up on the ticket


def audio_poll_waits(estimated_seconds):
    """Yield the sleep before each poll of an audio ID ticket, without end.

    The first wait follows the server's estimate (3-30 s), the rest back off
    through AUDIO_POLL_INTERVALS and then stay at AUDIO_POLL_MAX_INTERVAL.
    The caller stops polling at its own time limit.
    """
    try:
        first = float(estimated_seconds)
    except (TypeError, ValueError):
        first = AUDIO_POLL_INTERVALS[0]
    yield min(max(first, AUDIO_POLL_INTERVALS[0]), AUDIO_POLL_FIRST_WAIT_MAX)
    yield from AUDIO_POLL_INTERVALS[1:]
    while True:
        yield AUDIO_POLL_MAX_INTERVAL


def _poll_retry_after(response):
    """Seconds Skaldleita asks us to wait before the next poll of a running job, or None.

    SL sends Retry-After (2-30 s) on queued/processing polls; anything outside that
    range is clamped so a bad header can't make LM poll every second or stall.
    """
    try:
        value = float(response.headers.get('Retry-After', ''))
    except (TypeError, ValueError, AttributeError):
        return None
    return min(max(value, 2.0), float(AUDIO_POLL_FIRST_WAIT_MAX))


def _audio_rate_limited(response, what):
    """Record a 429 from audio ID and return the rate-limit marker (#358, #364)."""
    rl = handle_rate_limit_response(response, 'bookdb')
    retry_secs = None
    if rl['retry_after']:
        try:
            retry_secs = int(rl['retry_after'])
            with API_RATE_LOCK:
                current_delay = API_RATE_LIMITS['bookdb']['min_delay']
                if retry_secs > current_delay:
                    API_RATE_LIMITS['bookdb']['min_delay'] = float(retry_secs)
                    logger.info(f"[SKALDLEITA] Adaptive rate limit: increased min_delay "
                                f"from {current_delay}s to {retry_secs}s per Retry-After header")
        except (ValueError, TypeError):
            pass
    logger.warning(f"[SKALDLEITA] Rate limited (429) on {what}")
    return sl_unavailable('rate_limited', retry_secs or 300)


def identify_audio_with_bookdb(audio_file, extract_seconds=90, bookdb_url=None, api_key=None):
    """
    Use Skaldleita's GPU-powered Whisper API to identify a book from audio.

    This uses a fair round-robin queue system:
    1. Submit audio, get ticket + queue position
    2. Poll for result (shows queue progress to user)
    3. Return result when complete

    This is PREFERRED over local transcription + Gemini because:
    1. Skaldleita has a GTX 1080 running Whisper (faster)
    2. No Gemini rate limits
    3. Skaldleita cross-references against its live metadata index
    4. Fair multi-user access via round-robin queue

    Args:
        audio_file: Path to the audio file
        extract_seconds: How many seconds to extract (default 90)
        bookdb_url: Custom Skaldleita URL (uses BOOKDB_URL env var or default if not provided)
        api_key: Skaldleita API key (defaults to BOOKDB_PUBLIC_KEY)

    Returns:
        dict with author, title, narrator, series, etc. or None
    """
    if get_terminal_server_denial():
        logger.debug("[SKALDLEITA] Terminal denial active, skipping audio identification")
        return None
    url = get_bookdb_url(bookdb_url)
    api_key = get_bookdb_api_key(api_key)
    logger.info(f"[SKALDLEITA] Starting identification for: {audio_file}")
    logger.debug(f"[SKALDLEITA] Using API URL: {url}")

    try:
        audio_path = Path(audio_file)
        if not audio_path.exists():
            logger.warning(f"[SKALDLEITA] File not found: {audio_file}")
            return None

        # Extract first N seconds to a temp file
        with tempfile.NamedTemporaryFile(suffix='.mp3', delete=False) as tmp:
            tmp_path = tmp.name

        try:
            # Use ffmpeg to extract the intro - use fast seek for large files
            logger.debug(f"[SKALDLEITA] Extracting {extract_seconds}s from {audio_path.name}")
            cmd = build_limited_ffmpeg_command([
                '-y',
                '-ss', '0',  # Fast input seek
                '-i', str(audio_path),
                '-t', str(extract_seconds),
                '-map', '0:a:0', '-vn', '-sn', '-dn',
                '-acodec', 'libmp3lame', '-q:a', '5',
                '-loglevel', 'error',
                tmp_path
            ])
            result = subprocess.run(cmd, capture_output=True, timeout=60)

            if result.returncode != 0:
                logger.warning(f"[SKALDLEITA] ffmpeg extraction failed: {result.stderr.decode()[:200]}")
                return None

            # Check file size to ensure it's valid
            tmp_size = os.path.getsize(tmp_path)
            logger.debug(f"[SKALDLEITA] Extracted file size: {tmp_size} bytes")
            if tmp_size < 1000:
                logger.warning(f"[SKALDLEITA] Extracted file too small ({tmp_size} bytes), likely invalid audio")
                return None

            # Extract voice embedding while we have the clip (contributes to narrator ID)
            voice_embedding = None
            if is_voice_embedding_available():
                logger.debug("[SKALDLEITA] Extracting voice embedding from clip...")
                voice_embedding = extract_voice_embedding_from_clip(tmp_path)
                if voice_embedding:
                    logger.info("[SKALDLEITA] Voice embedding extracted (256-dim)")
                else:
                    logger.debug("[SKALDLEITA] Voice embedding extraction failed (non-fatal)")

            # Submit to Skaldleita queue
            logger.info(f"[SKALDLEITA] Submitting to queue: {url}/api/identify_audio")
            with open(tmp_path, 'rb') as f:
                # Build request with optional voice embedding
                files = {'audio': (audio_path.name, f, 'audio/mpeg')}
                data = {}
                if voice_embedding:
                    # Send pre-computed embedding - Skaldleita won't need to extract it
                    import json
                    data['voice_embedding'] = json.dumps(voice_embedding)
                    logger.debug("[SKALDLEITA] Including voice embedding in request")

                response = requests.post(
                    f"{url}/api/identify_audio",
                    files=files,
                    data=data,
                    headers=get_bookdb_headers(api_key),
                    timeout=30  # Just submitting, should be fast
                )

            # Handle 429 rate limiting specifically — record the failure and
            # adaptively increase min_delay if Retry-After header is present
            if response.status_code == 429:
                return _audio_rate_limited(response, 'audio identify')

            if handle_terminal_auth_response(response, 'SKALDLEITA AUDIO SUBMIT'):
                return None

            if response.status_code != 200:
                logger.warning(f"[SKALDLEITA] API returned {response.status_code}")
                if response.status_code >= 500:
                    return sl_unavailable('server_error')
                return None

            submit_data = response.json()

            # Issue #253: Check server_notice on the submit response itself.
            # BookDB may signal abort before we even enter the poll loop.
            notice = submit_data.get('server_notice')
            if notice:
                code = notice.get('code', 'unknown')
                msg = notice.get('message', '')
                upgrade_url = notice.get('upgrade_url')
                severity = notice.get('severity', 'info')
                logger.warning(f"[SKALDLEITA] server notice ({severity}) [{code}]: {msg}")
                if upgrade_url:
                    logger.warning(f"[SKALDLEITA] upgrade: {upgrade_url}")
                if notice.get('action') == 'abort_task':
                    _abort_state.notice = notice
                    return None

            # Check if it's the new queue system (has ticket_id) or old sync system
            if 'ticket_id' in submit_data:
                # New queue system - poll for result
                ticket_id = submit_data['ticket_id']
                queue_position = submit_data.get('queue_position', '?')
                estimated_seconds = submit_data.get('estimated_seconds', '?')

                logger.info(f"[SKALDLEITA] Queued! Position: {queue_position}, ETA: ~{estimated_seconds}s (ticket: {ticket_id})")

                # Poll for result
                poll_url = f"{url}/api/identify_audio/{ticket_id}"
                max_wait = 300  # 5 minutes max
                last_position = queue_position
                failed_polls = 0
                server_wait = None  # Retry-After from the last queued/processing poll
                waited = 0.0

                for poll_wait in audio_poll_waits(estimated_seconds):
                    if server_wait is not None:
                        poll_wait, server_wait = server_wait, None
                    poll_wait = min(poll_wait, max_wait - waited)
                    if poll_wait <= 0:
                        logger.warning(f"[SKALDLEITA] Timed out waiting for result after {max_wait}s")
                        return sl_unavailable('timeout')
                    time.sleep(poll_wait)
                    waited += poll_wait

                    try:
                        poll_response = requests.get(
                            poll_url, headers=get_bookdb_headers(api_key), timeout=10)
                        if handle_terminal_auth_response(
                                poll_response, 'SKALDLEITA AUDIO POLL'):
                            return None
                        if poll_response.status_code == 429:
                            # Issue #364: polling into a 429 only burns more of the limit.
                            return _audio_rate_limited(poll_response, 'audio poll')
                        if poll_response.status_code != 200:
                            failed_polls += 1
                            if failed_polls >= AUDIO_POLL_MAX_ERRORS:
                                logger.warning(f"[SKALDLEITA] Poll failed {failed_polls} times in a row "
                                               f"(last HTTP {poll_response.status_code}); giving up on this ticket")
                                return sl_unavailable('server_error')
                            continue
                        failed_polls = 0
                        server_wait = _poll_retry_after(poll_response)

                        status_data = poll_response.json()
                        status = status_data.get('status')

                        # Update user on queue position changes
                        new_position = status_data.get('queue_position')
                        if new_position and new_position != last_position:
                            logger.info(f"[SKALDLEITA] Queue position: {new_position}")
                            last_position = new_position

                        if status == 'processing':
                            logger.info("[SKALDLEITA] Processing audio...")

                        elif status == 'complete':
                            # Got result!
                            data = status_data.get('result', {})
                            logger.info("[SKALDLEITA] Complete! Processing result...")

                            # Issue #253: Check server_notice in the poll result
                            notice = status_data.get('server_notice')
                            if notice:
                                code = notice.get('code', 'unknown')
                                msg = notice.get('message', '')
                                upgrade_url = notice.get('upgrade_url')
                                severity = notice.get('severity', 'info')
                                logger.warning(f"[SKALDLEITA] server notice ({severity}) [{code}]: {msg}")
                                if upgrade_url:
                                    logger.warning(f"[SKALDLEITA] upgrade: {upgrade_url}")
                                if notice.get('action') == 'abort_task':
                                    _abort_state.notice = notice
                                    return None

                            break

                        elif status == 'error':
                            logger.warning(f"[SKALDLEITA] Job failed: {status_data.get('error')}")
                            return None

                    except Exception as poll_err:
                        failed_polls += 1
                        logger.debug(f"[SKALDLEITA] Poll error (will retry): {poll_err}")
                        if failed_polls >= AUDIO_POLL_MAX_ERRORS:
                            logger.warning(f"[SKALDLEITA] Poll failed {failed_polls} times in a row; "
                                           "giving up on this ticket")
                            return sl_unavailable('unreachable')
                        continue

            else:
                # Old sync system - response has result directly
                data = submit_data

            # Issue #253: Check server_notice in the final result data.
            # Covers the old sync path and acts as a catch-all for the queue path.
            notice = data.get('server_notice')
            if notice:
                code = notice.get('code', 'unknown')
                msg = notice.get('message', '')
                upgrade_url = notice.get('upgrade_url')
                severity = notice.get('severity', 'info')
                logger.warning(f"[SKALDLEITA] server notice ({severity}) [{code}]: {msg}")
                if upgrade_url:
                    logger.warning(f"[SKALDLEITA] upgrade: {upgrade_url}")
                if notice.get('action') == 'abort_task':
                    _abort_state.notice = notice
                    return None

            # Process result (same for both systems)
            return _map_identify_audio_result(data, url)

        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    except requests.exceptions.Timeout:
        logger.warning("[SKALDLEITA] Request timed out")
        return sl_unavailable('timeout')
    except requests.exceptions.ConnectionError as e:
        logger.warning(f"[SKALDLEITA] Can't reach Skaldleita: {e}")
        return sl_unavailable('unreachable')
    except Exception as e:
        logger.warning(f"[SKALDLEITA] Error: {e}")
        return None


def contribute_to_bookdb(title, author=None, narrator=None, series=None,
                         series_position=None, source='unknown', confidence='medium',
                         bookdb_url=None, api_key=None):
    """
    Contribute book metadata to the Skaldleita community database.

    This allows users who identify books via Gemini, OpenRouter, local Whisper,
    or other methods to contribute back to the community database. Even users
    who don't use Skaldleita for identification can help enrich it.

    Args:
        title: Book title (required)
        author: Author name
        narrator: Narrator name (for audiobooks)
        series: Series name
        series_position: Position in series (float, e.g., 1.0, 2.5)
        source: How this book was identified (gemini, openrouter, whisper, folder_parse, manual, etc.)
        confidence: How confident we are (low, medium, high)
        bookdb_url: Custom Skaldleita URL (uses default if not provided)

    Returns:
        dict with status, is_new, consensus_count or None on failure
    """
    if not title or len(title.strip()) < 2:
        logger.debug("[SKALDLEITA CONTRIBUTE] Title too short, skipping")
        return None

    if get_terminal_server_denial():
        logger.debug("[SKALDLEITA CONTRIBUTE] Terminal denial active, skipping")
        return None

    # Check circuit breaker - don't spam if rate limited
    cb = API_CIRCUIT_BREAKER.get('bookdb', {})
    if cb.get('circuit_open_until', 0) > time.time():
        logger.debug("[SKALDLEITA CONTRIBUTE] Circuit open, skipping")
        return None

    url = get_bookdb_url(bookdb_url)

    rate_limit_wait('bookdb')

    try:
        payload = {
            "title": title.strip(),
            "author": author.strip() if author else None,
            "narrator": narrator.strip() if narrator else None,
            "series": series.strip() if series else None,
            "series_position": series_position,
            "source": source,
            "confidence": confidence,
        }

        response = requests.post(
            f"{url}/api/contribute",
            json=payload,
            headers=get_bookdb_headers(api_key),
            timeout=10
        )

        if response.status_code == 429:
            logger.debug("[SKALDLEITA CONTRIBUTE] Rate limited, skipping")
            return None

        if handle_terminal_auth_response(response, 'SKALDLEITA CONTRIBUTE'):
            return None

        if response.status_code != 200:
            logger.debug(f"[SKALDLEITA CONTRIBUTE] API returned {response.status_code}")
            return None

        data = response.json()

        if data.get('status') == 'accepted':
            is_new = data.get('is_new', False)
            consensus = data.get('consensus_count', 1)
            logger.info(f"[SKALDLEITA CONTRIBUTE] {'New' if is_new else 'Existing'} contribution accepted: "
                       f"{author} - {title} (source: {source}, consensus: {consensus})")
            return data

        return None

    except requests.exceptions.Timeout:
        logger.debug("[SKALDLEITA CONTRIBUTE] Request timed out")
        return None
    except Exception as e:
        logger.debug(f"[SKALDLEITA CONTRIBUTE] Error: {e}")
        return None


def lookup_community_consensus(title, author=None, bookdb_url=None, api_key=None):
    """
    Look up community consensus for a book.

    This checks if other users have contributed metadata for this book.
    Useful as a fallback when Skaldleita's main database doesn't have a match.

    Args:
        title: Book title (required)
        author: Optional author name for better matching
        bookdb_url: Custom Skaldleita URL (uses default if not provided)

    Returns:
        dict with book metadata if found, None otherwise
    """
    if not title or len(title.strip()) < 2:
        return None

    if get_terminal_server_denial():
        logger.debug("[SKALDLEITA COMMUNITY] Terminal denial active, skipping")
        return None

    # Check circuit breaker - skip if we've been rate limited too much
    if is_circuit_open('bookdb'):
        logger.debug("[SKALDLEITA COMMUNITY] Circuit open, skipping")
        return None

    url = get_bookdb_url(bookdb_url)

    rate_limit_wait('bookdb')

    try:
        params = {"title": title.strip()}
        if author:
            params["author"] = author.strip()

        response = requests.get(
            f"{url}/api/community/lookup",
            params=params,
            headers=get_bookdb_headers(api_key),
            timeout=10
        )

        if handle_terminal_auth_response(response, 'SKALDLEITA COMMUNITY'):
            return None

        if response.status_code != 200:
            return None

        data = response.json()

        if data.get('found'):
            logger.info(f"[SKALDLEITA COMMUNITY] Found consensus for {title}: "
                       f"{data.get('author')} (contributors: {data.get('contributor_count', 1)})")
            return data

        return None

    except Exception as e:
        logger.debug(f"[SKALDLEITA COMMUNITY] Lookup error: {e}")
        return None


__all__ = [
    'BOOKDB_API_URL',
    'BOOKDB_PUBLIC_KEY',
    '_sanitize_api_response',
    'get_signed_headers',
    'get_bookdb_api_key',
    'get_bookdb_headers',
    'get_bookdb_url',
    'get_terminal_server_denial',
    'clear_terminal_server_denial',
    'handle_terminal_auth_response',
    'get_and_clear_server_abort',
    'search_bookdb',
    'identify_audio_with_bookdb',
    'contribute_to_bookdb',
    'lookup_community_consensus',
]
