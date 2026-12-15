"""Layer 1: Audio Transcription + AI Parsing + Voice ID

Philosophy: Audio is the source of truth. Narrators announce the book.
1. Transcribe first 90 seconds (the intro)
2. AI extracts: author, title, narrator, series
3. Voice fingerprint identifies narrator even when not mentioned
4. High confidence → identified
5. Low confidence → advance to Layer 2

This replaces the old "trust folder names" approach.
Part of the Skaldleita voice ID system - "Shazam for audiobook narrators"
"""

import json
import logging
import os
import re
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Dict, Optional, Tuple

from library_manager.config import use_skaldleita_for_audio
from library_manager.utils.audio import natural_sort_key
from library_manager.database import insert_history_entry, get_series_language_override
from library_manager.utils.skaldleita_identity import skaldleita_identity
from library_manager.utils.path_safety import ISO_639_2_TO_1
from library_manager.utils.title_language import detect_title_language as _detect_title_language
from library_manager.utils.validation import (
    is_garbage_author_match, is_placeholder_author,
    is_valid_author_for_recommendation, is_valid_title_for_recommendation
)
from library_manager.worker import set_current_provider, set_api_latency, set_confidence


def _normalize_language_code(language_code):
    """Normalize a language identifier to the region map format used by the app.

    Returns ISO 639-1 two-letter codes. Three-letter ISO 639-2 codes
    (e.g. 'eng', 'ger' from Skaldleita) are mapped to their 639-1 equivalent
    so downstream lookups (LANGUAGE_NAMES, region maps, tag formats) work.
    """
    if not language_code:
        return None
    normalized = str(language_code).lower().strip()
    if not normalized:
        return None
    # Keep ISO-639-1 values in 2-letter form where possible
    if '-' in normalized:
        normalized = normalized.split('-')[0].strip()
    if normalized in ('', 'none', 'null', 'und'):
        return None
    # Map ISO 639-2 three-letter codes (eng, ger, ...) to ISO 639-1
    if len(normalized) == 3 and normalized in ISO_639_2_TO_1:
        normalized = ISO_639_2_TO_1[normalized]
    return normalized


def _extract_book_id(result: Dict) -> Optional[str]:
    """Extract a best-effort book identifier from an identification payload."""
    if not isinstance(result, Dict):
        return None

    for key in ('asin', 'audible_id', 'book_id', 'id', 'bookdb_id', 'audio_id'):
        value = result.get(key)
        if value:
            value_str = str(value).strip()
            if value_str:
                return value_str

    return None


# Issue #347: Skaldleita's spoken-language detection is trusted outright only
# when it comes with a probability at least this high.
SKALDLEITA_LANGUAGE_TRUST = 0.80


def _parse_confidence(value) -> Optional[float]:
    """A probability in [0, 1], or None when missing or not a number (never 0)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if 0.0 <= value <= 1.0 else None


def _resolve_metadata_language(
    audio_file: Optional[Path],
    title: Optional[str],
    config: Dict,
    detect_audio_language_fn=None,
    language_hint: Optional[str] = None,
    series_name: Optional[str] = None,
    audio_language: Optional[str] = None,
    audio_language_confidence=None,
):
    """Resolve metadata language using an explicit hint, configured audio detection, or title fallback.

    ``audio_language`` is a spoken-language detection made elsewhere (Skaldleita's
    ``detected_language``) with its ``audio_language_confidence``. Issue #347:
    a scored detection at or above SKALDLEITA_LANGUAGE_TRUST is used as-is. An
    unscored one (Groq reports a language but no probability) or a low-scored
    one is "detected, unscored": LM's own audio detection runs when enabled and
    wins; the Skaldleita value is used when LM can't detect, ahead of a title guess.
    """
    # Issue #281: A series language lock is a hard override - skip detection entirely
    if series_name:
        override = get_series_language_override(series_name)
        if override:
            logger.info(f"[LANG] Series '{series_name}' locked to language '{override}' - skipping detection")
            return override

    if language_hint:
        hinted = _normalize_language_code(language_hint)
        if hinted:
            logger.debug(f"Using provided language hint '{hinted}' for metadata language")
            return hinted

    remote_language = _normalize_language_code(audio_language) if audio_language else None
    remote_confidence = _parse_confidence(audio_language_confidence)
    if remote_language and remote_confidence is not None and remote_confidence >= SKALDLEITA_LANGUAGE_TRUST:
        logger.info(f"[LANG] Skaldleita heard '{remote_language}' (p={remote_confidence:.2f}) - using it")
        return remote_language

    if audio_file and config.get('detect_language_from_audio') and detect_audio_language_fn:
        try:
            detection = detect_audio_language_fn(str(audio_file), config)
        except Exception:
            detection = None

        if detection and detection.get('language'):
            audio_language = _normalize_language_code(detection['language'])
            if audio_language:
                logger.debug(f"Audio language detected as '{audio_language}' from '{audio_file.name}'")
                if remote_language and remote_language != audio_language:
                    logger.info(f"[LANG] Skaldleita heard '{remote_language}' (unscored), local detection "
                                f"'{audio_language}' - using local")
                return audio_language

    if remote_language:
        # A real spoken-language detection beats a guess from the title text.
        logger.info(f"[LANG] Using Skaldleita's spoken language '{remote_language}' (unscored or low score)")
        return remote_language

    if title:
        return _detect_title_language(title, (config or {}).get('preferred_language', 'en'))

    return None

logger = logging.getLogger(__name__)


INTRO_EXT_PRIORITY = ['.m4b', '.mp3', '.m4a', '.flac', '.ogg']


def pick_intro_audio_file(book_path) -> Optional[Path]:
    """Return the audio file that holds the book's opening (the narrator's intro).

    Issue #350: this used Path.glob()[0], which is directory order (effectively
    random), so a multi-file book sent a random chapter to identification.
    Now: the preferred extension first (a single .m4b beats loose .mp3 samples),
    then the natural-sorted first name ("Part 2" before "Part 10"). Extensions
    match in any case (".Mp3" exists in real libraries). Returns None for a
    file path or a folder without audio.
    """
    try:
        candidates = [p for p in Path(book_path).iterdir()
                      if p.is_file() and p.suffix.lower() in INTRO_EXT_PRIORITY]
    except (NotADirectoryError, FileNotFoundError, PermissionError):
        return None
    if not candidates:
        return None
    return min(candidates, key=lambda p: (INTRO_EXT_PRIORITY.index(p.suffix.lower()),
                                          natural_sort_key(p)))

# Voice ID integration - lazy imported to avoid startup penalty
_voice_id_available = None


def _check_voice_id() -> bool:
    """Check if voice ID is available (pyannote installed)."""
    global _voice_id_available
    if _voice_id_available is None:
        try:
            from library_manager.providers.fingerprint import extract_voice_embedding
            _voice_id_available = True
            logger.info("[VOICE] Voice ID module available")
        except ImportError:
            _voice_id_available = False
            logger.debug("[VOICE] Voice ID not available (pyannote not installed)")
    return _voice_id_available


def _store_voice_and_identify_narrator(
    audio_path: str,
    result: Dict,
    config: Dict
) -> Optional[str]:
    """
    Store voice signature and try to identify narrator by voice.

    When use_skaldleita_for_audio=true (default), Skaldleita handles voice ID
    server-side, so this function does nothing. Local voice ID via pyannote
    is only used when the user explicitly disables Skaldleita audio.

    Returns:
        Narrator name if identified by voice, None otherwise
    """
    # When Skaldleita handles audio, voice ID is done server-side
    # No need for local pyannote - skip entirely
    if use_skaldleita_for_audio(config):
        return None

    if not _check_voice_id():
        return None

    try:
        from library_manager.providers.fingerprint import (
            store_voice_after_identification,
            identify_narrator_by_voice
        )

        api_key = config.get('bookdb_api_key', '')

        # First, try to identify narrator by voice alone
        identified_narrator = None
        if not result.get('narrator'):
            identified_narrator = identify_narrator_by_voice(
                str(audio_path),
                threshold=0.6,
                api_key=api_key,
                bookdb_url=config.get('bookdb_url'),
            )
            if identified_narrator:
                logger.info(f"[VOICE] Identified narrator by voice: {identified_narrator}")

        # Always store the voice signature for future matching
        # Include narrator from either transcript or voice match
        store_result = result.copy()
        if identified_narrator and not store_result.get('narrator'):
            store_result['narrator'] = identified_narrator

        stored = store_voice_after_identification(
            str(audio_path),
            store_result,
            api_key=api_key,
            bookdb_url=config.get('bookdb_url'),
        )

        if stored:
            logger.debug(f"[VOICE] Stored voice signature for: {result.get('title', 'Unknown')}")

        return identified_narrator

    except Exception as e:
        logger.warning(f"[VOICE] Voice ID error (non-fatal): {e}")
        return None


# Words that appear in folder names without saying which book it is.
_NO_IDENTITY_PATH_WORDS = {
    'unknown', 'none', 'null', 'audiobook', 'audiobooks', 'audio', 'book', 'books',
    'unabridged', 'abridged', 'various', 'author', 'authors', 'title', 'untitled',
    'part', 'disc', 'chapter', 'track', 'tracks', 'new', 'unsorted', 'misc',
    'download', 'downloads', 'torrent', 'torrents', 'complete', 'completed', 'collection',
    'ripped', 'library', 'media', 'files', 'folder', 'temp', 'incoming', 'sorted', 'audiobookbay',
}


def _validate_ai_result_against_path(result: Dict, folder_hint: str, book_path: str) -> Dict:
    """
    Sanity check: Compare AI result against path/folder information.

    If the AI returned something completely different from what the path suggests,
    reduce confidence. This catches cases like:
    - Path: "ANNIE JACOBSEN/Operation Paperclip"
    - AI: Author="And Charles R", Title="Allen, Jr"  (completely wrong)

    Returns the result with potentially modified confidence.
    """
    if not result or not folder_hint:
        return result

    ai_author = (result.get('author') or '').lower()
    ai_title = (result.get('title') or '').lower()

    # Issue #317: Only the book's own folder/file name and the folder hint are
    # evidence. The rest of an absolute path (library root, mount points) is not
    # about this book, and words from it made hash-named folders like
    # "Unknown/a7f3k2" veto correct Skaldleita database matches.
    path_parts = Path(book_path).name.lower() if book_path else ''
    hint_parts = folder_hint.lower()

    # Clean up - remove common noise
    def clean_text(text):
        # Remove brackets, hashes, special chars
        text = re.sub(r'\[[^\]]*\]', ' ', text)
        text = re.sub(r'[^a-z0-9\s]', ' ', text)
        return set(text.split())

    path_words = clean_text(path_parts)
    hint_words = clean_text(hint_parts)
    ai_author_words = clean_text(ai_author)
    ai_title_words = clean_text(ai_title)

    # Check if ANY significant word from AI matches path/hint. Placeholders
    # ("Unknown", a None author) and tokens with digits (hashes, years,
    # part numbers) carry no identity, so they can't contradict an answer.
    significant_ai_words = {w for w in (ai_author_words | ai_title_words) if len(w) > 3}
    path_hint_words = {w for w in (path_words | hint_words)
                       if len(w) > 3 and w not in _NO_IDENTITY_PATH_WORDS and not any(ch.isdigit() for ch in w)}

    overlap = significant_ai_words & path_hint_words

    # If no overlap at all and we have significant words from both, this is suspicious
    # One distinctive word is enough to contradict an answer ("Unknown - Dune" vs
    # Mistborn): placeholders and junk are already filtered out above (#326 review).
    if len(significant_ai_words) >= 2 and path_hint_words and not overlap:
        logger.warning(f"[SANITY CHECK] AI result has NO overlap with path info!")
        logger.warning(f"  AI: {result.get('author')} - {result.get('title')}")
        logger.warning(f"  Path hint: {folder_hint}")

        # Severely reduce confidence - this is likely a misparse
        result['confidence'] = 'none'
        result['sanity_failed'] = True
        result['sanity_reason'] = 'AI result completely mismatched path info'
        return result

    # If only partial overlap (less than 50% of AI words match), reduce confidence
    if len(significant_ai_words) > 0:
        match_ratio = len(overlap) / len(significant_ai_words)
        if match_ratio < 0.3:  # Less than 30% match
            logger.info(f"[SANITY CHECK] Low overlap ({match_ratio:.0%}) - reducing confidence")
            if result.get('confidence') == 'high':
                result['confidence'] = 'medium'
            elif result.get('confidence') == 'medium':
                result['confidence'] = 'low'

    return result


# Issue #358: while Skaldleita is rate-limited (or briefly down), audio ID is
# paused instead of moving every waiting book past it for good.
_sl_audio_paused_until = 0.0
# Real outages (not rate limits) per book; after this many the book moves on, so
# an install that can't reach Skaldleita at all still gets the other layers.
_SL_OUTAGE_TRIES = 3
_sl_outage_tries: Dict[int, int] = {}


# Words that say nothing about which book a title is ("A novel" matched any
# "...: A Novel" in the catalog).
_GENERIC_TITLE_WORDS = {
    'a', 'an', 'the', 'of', 'and', 'to', 'in', 'on', 'novel', 'book', 'audiobook', 'audio',
    'edition', 'unabridged', 'abridged', 'part', 'volume', 'vol', 'series', 'listening', 'presents',
}


def _title_words(title: str) -> set:
    words = re.sub(r'[^a-z0-9\s]', ' ', (title or '').lower()).split()
    return {w for w in words if w not in _GENERIC_TITLE_WORDS and not w.isdigit()}


def _titles_agree(guess: str, catalog: str) -> bool:
    """True when the catalog title is the book the transcript named.

    Every distinctive word of the shorter title must appear in the longer one
    ("Goosebumps Horrorland 9. Welcome to Camp Slither" names "Welcome to Camp
    Slither"), and there must be at least one distinctive word to compare.
    """
    a, b = _title_words(guess), _title_words(catalog)
    if not a or not b:
        return False
    shorter, longer = (a, b) if len(a) <= len(b) else (b, a)
    return shorter <= longer


def _author_name_parts(name: str) -> set:
    return {p for p in re.sub(r'[^a-z\s]', ' ', (name or '').lower()).split() if len(p) > 2}


def _author_evidence(catalog_author: str, guessed_author: str, folder_hint: str,
                     book_path: str, transcript: str) -> Optional[str]:
    """Say what independently backs a catalog author, or None.

    A transcript guess's author is usually the narrator or a mishearing
    ("Aaron Hunter" for Erin Hunter), so the catalog author has to be backed by
    the guess sharing a name, the folder name, or the spoken intro itself.
    """
    parts = _author_name_parts(catalog_author)
    if not parts:
        return None
    if parts & _author_name_parts(guessed_author):
        return 'guessed author shares a name'
    # The surname is the last word ("R.L. Stine" -> stine, "Melissa de la Cruz" -> cruz)
    surname = re.sub(r'[^a-z]', '', catalog_author.lower().split()[-1])
    if len(surname) < 4:
        return None
    folder_text = re.sub(r'[^a-z0-9]', '', f"{Path(book_path).name if book_path else ''} {folder_hint or ''}".lower())
    if surname in folder_text:
        return 'folder name'
    if re.search(r'\b' + re.escape(surname) + r'\b', (transcript or '').lower()):
        return 'spoken intro'
    return None


def _confirm_transcript_guess(guess: Dict, folder_hint: str, book_path: str,
                              search_catalog: Optional[Callable]) -> Dict:
    """Issue #360: turn a Skaldleita transcript-only guess into an answer, or into a hint.

    With no catalog match, SL's author/title is a parse of the spoken intro. Its
    titles are often right; its authors are often the narrator. The guess becomes
    an identification only when a catalog record has the same title and its
    author is backed by something independent (see _author_evidence). Otherwise
    only the transcript is kept, for the AI/later layers, and nothing is proposed.
    """
    hint_only = {'transcript': guess.get('transcript'), 'source': guess.get('source'),
                 'sl_guess': f"{guess.get('author')} - {guess.get('title')}"}
    guessed_author, guessed_title = guess.get('author') or '', guess.get('title') or ''
    if not search_catalog or not _title_words(guessed_title):
        logger.info(f"[LAYER 1/AUDIO] Transcript-only guess kept as a hint: {guessed_author} - {guessed_title}")
        return hint_only

    path_author = (folder_hint or '').split(' - ', 1)[0].strip()
    queries = []
    if path_author and not is_placeholder_author(path_author) and path_author.lower() != 'none':
        queries.append(path_author)
    queries.append(None)
    for author_query in queries:
        try:
            hit = search_catalog(guessed_title, author_query)
        except Exception as e:  # a failed lookup must not lose the book
            logger.warning(f"[LAYER 1/AUDIO] Catalog lookup for transcript guess failed: {e}")
            hit = None
        if not hit or not hit.get('author') or not hit.get('title'):
            continue
        if not _titles_agree(guessed_title, hit['title']):
            continue
        why = _author_evidence(hit['author'], guessed_author, folder_hint, book_path, guess.get('transcript'))
        if not why:
            logger.info(f"[LAYER 1/AUDIO] Catalog has '{hit['author']} - {hit['title']}' for transcript "
                        f"guess '{guessed_author} - {guessed_title}', but nothing backs that author")
            continue
        logger.info(f"[LAYER 1/AUDIO] Transcript guess '{guessed_author} - {guessed_title}' confirmed by catalog: "
                    f"{hit['author']} - {hit['title']} ({why})")
        confirmed = dict(guess)
        confirmed.update({
            'author': hit['author'], 'title': hit['title'],
            'series': hit.get('series'), 'series_num': hit.get('series_num'),
            'asin': hit.get('asin') or guess.get('asin'), 'book_id': hit.get('book_id'),
            'confidence': 'medium', 'sl_source': 'audio_confirmed', 'requeue_suggested': False,
            'matched_count': 1,
        })
        if hit.get('skaldleita_book_id'):
            confirmed['skaldleita_book_id'] = hit['skaldleita_book_id']
            confirmed['skaldleita_source_url'] = hit.get('skaldleita_source_url')
        return confirmed

    logger.info(f"[LAYER 1/AUDIO] Transcript-only guess not confirmed, kept as a hint: {guessed_author} - {guessed_title}")
    return hint_only


def _complete_result_from_path(result: Dict, folder_hint: str, book_path: str) -> Dict:
    """
    Use path info to complete partial/truncated Skaldleita results.

    When SL returns a truncated name (e.g., "James S. A" instead of "James S. A. Corey"),
    the file path often contains the full name. If the path version starts with the SL
    version, use the longer path version.

    Only completes - never replaces a longer SL result with a shorter path fragment.

    Args:
        result: The identification result dict (author, title, series, etc.)
        folder_hint: "current_author - current_title" string from path parsing
        book_path: Full filesystem path to the book folder

    Returns:
        The result dict with potentially completed fields.
    """
    if not result or not folder_hint:
        return result

    # Parse the folder hint into author and title components
    # folder_hint format: "current_author - current_title"
    hint_parts = folder_hint.split(' - ', 1)
    path_author = hint_parts[0].strip() if len(hint_parts) >= 1 else ''
    path_title = hint_parts[1].strip() if len(hint_parts) >= 2 else ''

    def _is_truncated_version(shorter: str, longer: str) -> bool:
        """Check if 'shorter' is a truncated prefix of 'longer'.

        Returns True if the shorter string is a prefix of the longer string
        (case-insensitive), and the longer string has meaningful additional content.
        Requires the shorter version to be at least 4 characters to avoid false
        matches on trivial prefixes.
        """
        if not shorter or not longer:
            return False
        s = shorter.strip()
        lng = longer.strip()
        if len(s) < 4 or len(s) >= len(lng):
            return False
        return lng.lower().startswith(s.lower())

    completed_any = False

    # Complete author if truncated
    sl_author = result.get('author', '') or ''
    if sl_author and path_author and _is_truncated_version(sl_author, path_author):
        logger.info(f"[PATH COMPLETE] Author: '{sl_author}' -> '{path_author}' (path has full name)")
        result['author'] = path_author
        result['path_completed_author'] = True
        completed_any = True

    # Complete title if truncated
    sl_title = result.get('title', '') or ''
    if sl_title and path_title and _is_truncated_version(sl_title, path_title):
        logger.info(f"[PATH COMPLETE] Title: '{sl_title}' -> '{path_title}' (path has full name)")
        result['title'] = path_title
        result['path_completed_title'] = True
        completed_any = True

    # Try to extract series info from path if SL returned none
    # Path often has patterns like "The Stormlight Archive 01" or "Series Name/Book 01"
    sl_series = result.get('series', '') or ''
    if not sl_series and path_title:
        # Check for series number patterns in the path title
        # e.g., "The Way of Kings (Stormlight Archive 01)" or "Book Title - Series Name 01"
        # Look for series patterns in the full path (parent directories)
        path_obj = Path(book_path) if book_path else None
        if path_obj:
            # Check parent directory names for series info not captured by SL
            # Typical structure: library/Author/SeriesOrTitle/BookTitle
            # Only check the last 3-4 relevant dirs, not filesystem root
            parts = path_obj.parts
            for part in parts[-4:-1]:
                # Match patterns like "Series Name 01" or "Series Name - Book 01"
                series_match = re.match(
                    r'^(.+?)\s*[-–]\s*(?:Book\s+)?(\d+(?:\.\d+)?)\s*$',
                    part, re.IGNORECASE
                )
                if not series_match:
                    series_match = re.match(
                        r'^(.+?)\s+(\d+(?:\.\d+)?)\s*$',
                        part, re.IGNORECASE
                    )
                if series_match:
                    potential_series = series_match.group(1).strip()
                    potential_num = series_match.group(2).strip()
                    # Min length 3 to avoid false matches like "The" or "No"
                    if (len(potential_series) >= 3
                            and potential_series.lower() != sl_title.lower()
                            and potential_series.lower() != (result.get('author') or '').lower()):
                        logger.info(f"[PATH COMPLETE] Series: '{potential_series}' #{potential_num} (extracted from path)")
                        result['series'] = potential_series
                        result['series_num'] = potential_num
                        result['path_completed_series'] = True
                        completed_any = True
                        break

    # If we completed anything, give a small confidence boost since path corroborates SL
    if completed_any:
        raw_conf = result.get('confidence', 0.7)
        try:
            if isinstance(raw_conf, str):
                # SL can return string levels or numeric strings like "0.7"
                try:
                    numeric = float(raw_conf)
                    if numeric <= 1:
                        result['confidence'] = min(0.95, numeric + 0.05)
                    else:
                        result['confidence'] = min(95, numeric + 5)
                except ValueError:
                    # Named confidence levels - bump up one tier
                    if raw_conf == 'low':
                        result['confidence'] = 'medium'
                    elif raw_conf == 'medium':
                        result['confidence'] = 'high'
                    # 'high' stays high
            elif isinstance(raw_conf, (int, float)):
                # Numeric confidence - small boost (5%) for path agreement, cap at 0.95
                if raw_conf <= 1:
                    result['confidence'] = min(0.95, raw_conf + 0.05)
                else:
                    result['confidence'] = min(95, raw_conf + 5)
        except (ValueError, TypeError):
            pass  # Leave confidence unchanged if we can't parse it

    return result


def process_layer_1_audio(
    config: Dict,
    get_db: Callable,
    identify_ebook_from_filename: Callable,
    identify_audio_with_bookdb: Callable,
    transcribe_audio_intro: Callable,
    parse_transcript_with_ai: Callable,
    is_circuit_open: Callable,
    get_circuit_breaker: Callable,
    load_config: Callable,
    build_new_path: Callable,
    update_processing_status: Optional[Callable] = None,
    set_current_book: Optional[Callable] = None,
    detect_audio_language: Optional[Callable] = None,
    limit: Optional[int] = None,
    search_catalog: Optional[Callable] = None
) -> Tuple[int, int]:
    """
    Layer 1: Audio Transcription + AI Parsing

    Processes items at verification_layer 0/1 using audio transcription.
    Items that get a confident match are marked complete.
    Items that fail are advanced to Layer 2.

    Args:
        config: App configuration dict
        get_db: Function to get database connection
        identify_ebook_from_filename: Function to identify ebooks from filename
        identify_audio_with_bookdb: Function to identify audio via Skaldleita API
        transcribe_audio_intro: Function to transcribe audio locally
        parse_transcript_with_ai: Function to parse transcript with AI
        is_circuit_open: Function to check if circuit breaker is open
        get_circuit_breaker: Function to get circuit breaker state dict
        load_config: Function to load config (for path building)
        build_new_path: Function to build new paths
        update_processing_status: Optional function to update processing status
        detect_audio_language: Optional language detector for metadata language
        limit: Maximum batch size (overrides config)

    Returns:
        Tuple of (processed_count, resolved_count)
    """
    batch_size = limit or config.get('batch_size', 3)

    # Get items from queue
    conn = get_db()
    c = conn.cursor()

    # Process items that haven't been through audio identification yet
    # Exclude needs_attention - items requiring human review should not be auto-processed
    c.execute('''SELECT q.id as queue_id, q.book_id, q.reason,
                        b.path, b.current_author, b.current_title, b.verification_layer
                 FROM queue q
                 JOIN books b ON q.book_id = b.id
                 WHERE b.verification_layer IN (0, 1)
                   AND b.status NOT IN ('verified', 'fixed', 'series_folder', 'multi_book_files', 'needs_attention')
                   AND (b.user_locked IS NULL OR b.user_locked = 0)
                 ORDER BY q.priority, q.added_at
                 LIMIT ?''', (batch_size,))
    batch = [dict(row) for row in c.fetchall()]
    conn.close()

    if not batch:
        return 0, 0

    logger.info(f"[LAYER 1/AUDIO] Processing {len(batch)} items via audio transcription")

    processed = 0
    resolved = 0

    for row in batch:
        book_path = row['path']
        folder_hint = f"{row['current_author']} - {row['current_title']}"

        # Update status bar with current book
        if set_current_book:
            set_current_book(
                row['current_author'] or 'Unknown',
                row['current_title'] or 'Unknown',
                "Identifying via audio intro..."
            )

        audio_file = pick_intro_audio_file(book_path)
        sl_unavailable_reason = None

        if not audio_file:
            # No audio file - this is likely an ebook. Try to identify from filename + Skaldleita
            filename = os.path.basename(book_path)
            logger.debug(f"[EBOOK] No audio, trying filename + Skaldleita for: {filename}")
            ebook_result = identify_ebook_from_filename(filename, book_path, config)

            if ebook_result and ebook_result.get('author') and ebook_result.get('title'):
                # Got identification from filename + Skaldleita!
                author = ebook_result.get('author')
                title = ebook_result.get('title')
                confidence = ebook_result.get('confidence', 'medium')
                source = ebook_result.get('source', 'bookdb')
                ebook_book_id = _extract_book_id(ebook_result)

                logger.info(f"[EBOOK] Identified via {source}: {author} - {title} ({confidence})")

                # Check if different from current
                current_author = row['current_author'] or ''
                current_title = row['current_title'] or ''
                if author.lower() != current_author.lower() or title.lower() != current_title.lower():
                    conn = get_db()
                    c = conn.cursor()

                    # Update book with ebook-identified info
                    profile = {
                        'author': {'value': author, 'source': source, 'confidence': 80 if confidence == 'high' else 50},
                        'title': {'value': title, 'source': source, 'confidence': 80 if confidence == 'high' else 50},
                    }
                    if ebook_book_id:
                        profile['book_id'] = ebook_book_id
                    profile.update(skaldleita_identity(ebook_result))
                    if ebook_result.get('series'):
                        profile['series'] = {'value': ebook_result['series'], 'source': source, 'confidence': 70}
                    if ebook_result.get('series_num'):
                        profile['series_num'] = {'value': ebook_result['series_num'], 'source': source, 'confidence': 70}

                    c.execute('''UPDATE books SET status = 'pending',
                                profile = ?, confidence = ?, verification_layer = 2
                                WHERE id = ?''',
                              (json.dumps(profile), 80 if confidence == 'high' else 50, row['book_id']))

                    # Compute paths for history entry (Issue #64: prevent stale path errors)
                    old_path_str = book_path
                    current_config = load_config()
                    library_paths = current_config.get('library_paths', [])
                    new_path_str = None
                    if library_paths:
                        # Issue #135: Use output folder for watch folder items
                        dest_path = Path(library_paths[0])
                        watch_folder = current_config.get('watch_folder', '').strip()
                        watch_output = current_config.get('watch_output_folder', '').strip()
                        if watch_folder and watch_output:
                            try:
                                if Path(book_path).resolve().is_relative_to(Path(watch_folder).resolve()):
                                    dest_path = Path(watch_output)
                            except Exception as e:
                                logger.debug(f"Watch folder path check failed: {e}")
                        # Detect language for multi-language naming
                        lang_code = _resolve_metadata_language(
                            audio_file,
                            title,
                            current_config,
                            detect_audio_language_fn=detect_audio_language,
                            language_hint=ebook_result.get('language'),
                            series_name=ebook_result.get('series')
                        )
                        if lang_code:
                            profile['detected_language'] = lang_code
                        computed_path = build_new_path(
                            dest_path, author, title,
                            series=ebook_result.get('series'),
                            series_num=ebook_result.get('series_num'),
                            language_code=lang_code,
                            config=current_config
                        )
                        if computed_path:
                            new_path_str = str(computed_path)

                    # Validate before creating pending_fix (reject garbage recommendations)
                    if not is_valid_author_for_recommendation(author):
                        logger.warning(f"[LAYER 1] Rejected garbage author: '{author}' for {row['current_title']}")
                        conn.close()
                        continue
                    if not is_valid_title_for_recommendation(title):
                        logger.warning(f"[LAYER 1] Rejected garbage title: '{title}' for {row['current_author']}")
                        conn.close()
                        continue

                    # Add to history as pending fix (with paths to prevent stale references)
                    # Issue #79: Use helper function to prevent duplicates
                    insert_history_entry(
                        c, row['book_id'], row['current_author'], row['current_title'],
                        author, title, old_path_str, new_path_str, 'pending_fix',
                        new_series=ebook_result.get('series'),
                        new_series_num=ebook_result.get('series_num')
                    )

                    # Remove from queue
                    c.execute('DELETE FROM queue WHERE id = ?', (row['queue_id'],))
                    conn.commit()
                    conn.close()
                    resolved += 1
                else:
                    # Only mark as verified if we have confidence in the identification
                    book_confidence = row.get('confidence', 0) or 0
                    conn = get_db()
                    c = conn.cursor()
                    if book_confidence >= 40:
                        logger.info(f"[EBOOK] Already correct (conf={book_confidence}): {current_author}/{current_title}")
                        c.execute('UPDATE books SET status = ?, verification_layer = 2 WHERE id = ?',
                                  ('verified', row['book_id']))
                        resolved += 1
                    else:
                        logger.info(f"[EBOOK] Needs attention (low conf={book_confidence}): {current_author}/{current_title}")
                        c.execute('UPDATE books SET status = ?, verification_layer = 2, error_message = ? WHERE id = ?',
                                  ('needs_attention', f'Low confidence ({book_confidence}) - ebook needs manual verification', row['book_id']))
                    conn.commit()
                    conn.close()

                processed += 1
                continue

            # Ebook identification failed - advance to Layer 2 for API lookups
            logger.debug(f"[EBOOK] Filename parsing failed, advancing to Layer 2: {book_path}")
            conn = get_db()
            c = conn.cursor()
            c.execute('UPDATE books SET verification_layer = 2 WHERE id = ?', (row['book_id'],))
            conn.commit()
            conn.close()
            processed += 1
            continue

        # === TRY SKALDLEITA API FIRST (GPU Whisper + live metadata index) ===
        # This avoids Gemini rate limits and is faster
        result = None
        transcript = None

        if use_skaldleita_for_audio(config):
            # Issue #74: Check if Skaldleita circuit breaker is open - wait instead of skipping
            if is_circuit_open('bookdb'):
                cb = get_circuit_breaker('bookdb')
                remaining = int(cb.get('circuit_open_until', 0) - time.time())
                if remaining > 0:
                    wait_time = min(remaining, 60)  # Wait up to 60s at a time
                    logger.info(f"[LAYER 1/AUDIO] Skaldleita circuit breaker open, waiting {wait_time}s ({remaining}s total remaining)")
                    set_current_provider("Skaldleita", f"Circuit breaker open ({remaining}s)", is_free=True)
                    if update_processing_status:
                        update_processing_status(f"Layer 1: Waiting for Skaldleita ({remaining}s)")
                    time.sleep(wait_time)
                    # After waiting, continue to next item - circuit breaker may have closed
                    processed += 1
                    continue

            # Show status: Using Skaldleita (free, GPU Whisper)
            set_current_provider("Skaldleita", "Transcribing audio with GPU Whisper...", is_free=True)
            api_start = time.time()
            global _sl_audio_paused_until
            if time.time() < _sl_audio_paused_until:
                bookdb_result = {'sl_unavailable': 'paused'}
            else:
                bookdb_result = identify_audio_with_bookdb(
                    audio_file,
                    bookdb_url=config.get('bookdb_url'),
                    api_key=config.get('bookdb_api_key')
                )
                set_api_latency(int((time.time() - api_start) * 1000))

            # Issue #358: "couldn't answer now" is not "no identification"
            if bookdb_result and bookdb_result.get('sl_unavailable'):
                sl_unavailable_reason = bookdb_result['sl_unavailable']
                if sl_unavailable_reason != 'paused':
                    pause = bookdb_result.get('retry_after') or 120
                    _sl_audio_paused_until = time.time() + pause
                    logger.warning(f"[LAYER 1/AUDIO] Skaldleita unavailable ({sl_unavailable_reason}); "
                                   f"pausing audio ID for {int(pause)}s")
                    if sl_unavailable_reason != 'rate_limited':
                        _sl_outage_tries[row['book_id']] = _sl_outage_tries.get(row['book_id'], 0) + 1
                bookdb_result = None

            # Issue #360: SL only parsed the transcript (no catalog match). Confirm the
            # guess against the catalog before it can become a proposed fix.
            if (bookdb_result and bookdb_result.get('sl_source') == 'audio'
                    and bookdb_result.get('matched_count') == 0
                    and bookdb_result.get('author') and bookdb_result.get('title')):
                bookdb_result = _confirm_transcript_guess(bookdb_result, folder_hint, book_path, search_catalog)

            # Phase 5: Handle requeue_suggested from SL (Skaldleita backbone)
            # If SL has author/title but suggests requeue (live scrape added to staging),
            # create a pending_fix NOW but schedule recheck for tomorrow
            if bookdb_result and bookdb_result.get('requeue_suggested', False):
                sl_source = bookdb_result.get('sl_source', 'unknown')
                sl_author = bookdb_result.get('author')
                sl_title = bookdb_result.get('title')
                sl_book_id = _extract_book_id(bookdb_result)

                if sl_author and sl_title:
                    # SL found author/title - trust it but schedule requeue for nightly merge
                    logger.info(f"[LAYER 1/AUDIO] SL requeue with partial ID (source: {sl_source}): {sl_author} - {sl_title}")

                    # Store as pending_fix - this is trusted SL identification
                    result = {
                        'author': sl_author,
                        'title': sl_title,
                        'book_id': sl_book_id,
                        'narrator': bookdb_result.get('narrator'),
                        'series': bookdb_result.get('series'),
                        'series_num': bookdb_result.get('series_num'),
                        'confidence': bookdb_result.get('confidence', 0.75),
                        'sl_source': sl_source,
                        'requeue_suggested': True
                    }
                    result.update(skaldleita_identity(bookdb_result))
                    # Issue #127: Complete truncated SL results using path info
                    result = _complete_result_from_path(result, folder_hint, book_path)
                    # Continue processing - let the normal flow create pending_fix
                    # The requeue flag will be used to schedule a future recheck
                else:
                    # No author/title - just advance to layer 2 for AI
                    logger.info(f"[LAYER 1/AUDIO] SL requeue no ID (source: {sl_source}) - trying AI: {book_path}")
                    conn = get_db()
                    c = conn.cursor()
                    c.execute('UPDATE books SET verification_layer = 2 WHERE id = ?', (row['book_id'],))
                    conn.commit()
                    conn.close()
                    processed += 1
                    continue
            elif bookdb_result and bookdb_result.get('author') and bookdb_result.get('title'):
                # Skaldleita got a full identification - validate against path first
                sl_source = bookdb_result.get('sl_source', 'audio')
                # Safely parse confidence - Skaldleita may return 0-1 float or 0-100 int
                raw_confidence = bookdb_result.get('confidence', 0.8)
                try:
                    conf_float = float(raw_confidence) if isinstance(raw_confidence, (int, float, str)) else 0.8
                    # Scale detection: values > 1.0 are already percentages
                    if conf_float > 1.0:
                        sl_confidence = int(conf_float)
                    else:
                        sl_confidence = int(conf_float * 100)
                    # Clamp to valid range
                    sl_confidence = min(100, max(0, sl_confidence))
                except (ValueError, TypeError):
                    sl_confidence = 80  # Default if parsing fails
                set_current_provider("Skaldleita", f"Identified from {sl_source}", is_free=True)
                set_confidence(sl_confidence)
                logger.info(f"[LAYER 1/AUDIO] Skaldleita identified (source: {sl_source}): {bookdb_result['author']} - {bookdb_result['title']}")
                # Sanity check: validate against path info to catch misparses
                bookdb_result = _validate_ai_result_against_path(bookdb_result, folder_hint, book_path)
                if bookdb_result.get('sanity_failed'):
                    logger.warning(f"[LAYER 1/AUDIO] Skaldleita result failed sanity check - will try AI fallback")
                    transcript = bookdb_result.get('transcript')  # Keep transcript for AI
                    result = None  # Clear to trigger AI fallback
                else:
                    # Issue #127: Complete truncated SL results using path info
                    bookdb_result = _complete_result_from_path(bookdb_result, folder_hint, book_path)
                    result = bookdb_result  # Passed sanity check
            else:
                # Skaldleita didn't get a full match - might have a transcript though
                transcript = bookdb_result.get('transcript') if bookdb_result else None
                result = None  # Clear partial result to trigger AI fallback
        else:
            logger.info(f"[LAYER 1/AUDIO] Skaldleita audio disabled, using local transcription + AI")
            set_current_provider("Local Whisper", "Transcribing audio locally...", is_free=True)

        # If no result yet, try local transcription + AI
        if not result:
            if not transcript:
                # No transcript from Skaldleita (or Skaldleita disabled), do local transcription
                set_current_provider("Local Whisper", "Transcribing audio locally...", is_free=True)
                transcript = transcribe_audio_intro(audio_file)

            if not transcript and sl_unavailable_reason and (
                    sl_unavailable_reason in ('rate_limited', 'paused')
                    or _sl_outage_tries.get(row['book_id'], 0) < _SL_OUTAGE_TRIES):
                # Issue #358: keep the book for audio ID; don't count it, so the worker
                # moves on to other layers and comes back once Skaldleita answers again.
                wait = max(0, int(_sl_audio_paused_until - time.time()))
                logger.info(f"[LAYER 1/AUDIO] Skaldleita unavailable ({sl_unavailable_reason}) - keeping "
                            f"{len(batch) - processed} book(s) for audio ID, retrying in ~{wait}s")
                if update_processing_status:
                    update_processing_status(f"Layer 1: Skaldleita busy, retrying in ~{wait}s")
                break

            if not transcript:
                _sl_outage_tries.pop(row['book_id'], None)
                logger.warning(f"[LAYER 1/AUDIO] Transcription failed, advancing to Layer 2: {book_path}")
                conn = get_db()
                c = conn.cursor()
                # Reset status to pending if it was needs_attention - we still have more layers to try
                c.execute('''UPDATE books SET verification_layer = 2,
                            status = CASE WHEN status = 'needs_attention' THEN 'pending' ELSE status END
                            WHERE id = ?''', (row['book_id'],))
                conn.commit()
                conn.close()
                processed += 1
                continue

            # Parse with AI (fallback path - when Skaldleita disabled or didn't identify)
            ai_provider = config.get('ai_provider', 'gemini')
            provider_name = 'llama.cpp / Compatible API' if ai_provider == 'openai_compatible' else ai_provider.title()
            set_current_provider(provider_name, "Parsing transcript with AI...", is_free=(ai_provider == 'ollama'))
            result = parse_transcript_with_ai(transcript, folder_hint, config)

            # Sanity check: validate AI result against path info
            # This catches cases where AI completely misparses (e.g., narrator name as author)
            if result:
                result = _validate_ai_result_against_path(result, folder_hint, book_path)
                # Issue #127: Complete truncated AI results using path info
                if result and not result.get('sanity_failed'):
                    result = _complete_result_from_path(result, folder_hint, book_path)

        if result and result.get('author') and result.get('title') and result.get('confidence') != 'none':
            # Got identification from audio!
            author = result.get('author')
            title = result.get('title')
            narrator = result.get('narrator')
            series = result.get('series')
            series_num = result.get('series_num')
            confidence = result.get('confidence', 'medium')
            result_book_id = _extract_book_id(result)

            logger.info(f"[LAYER 1/AUDIO] Identified from audio: {author} - {title} ({confidence})")

            # === SKALDLEITA VOICE ID ===
            # Store voice signature and try to identify narrator by voice
            # This builds the narrator voice library and fills in missing narrator info
            if audio_file and config.get('enable_voice_id', True):
                voice_narrator = _store_voice_and_identify_narrator(
                    str(audio_file), result, config
                )
                if voice_narrator and not narrator:
                    narrator = voice_narrator
                    result['narrator'] = narrator
                    logger.info(f"[LAYER 1/AUDIO] Narrator identified by voice: {narrator}")

            # Check if different from current (handle None values)
            current_author = row['current_author'] or ''
            current_title = row['current_title'] or ''
            if author.lower() != current_author.lower() or title.lower() != current_title.lower():
                # Validate that the extracted author isn't garbage
                # "earth" from "Middle-earth" or single words shouldn't replace real authors
                author_is_garbage = False
                if author and len(author) < 4:
                    # Too short to be a real author name
                    author_is_garbage = True
                    logger.info(f"[LAYER 1/AUDIO] Rejecting garbage author (too short): '{author}'")
                elif current_author and not is_placeholder_author(current_author):
                    # Current author is real - check if new author is garbage match
                    if is_garbage_author_match(current_author, author):
                        author_is_garbage = True
                        logger.info(f"[LAYER 1/AUDIO] Rejecting garbage author match: '{current_author}' -> '{author}'")

                if author_is_garbage:
                    # Don't create pending fix with garbage author - advance to layer 2
                    conn = get_db()
                    c = conn.cursor()
                    c.execute('UPDATE books SET verification_layer = 2 WHERE id = ?', (row['book_id'],))
                    conn.commit()
                    conn.close()
                    logger.info(f"[LAYER 1/AUDIO] Garbage author rejected, advancing to Layer 2: {current_author}/{current_title}")
                    processed += 1
                    continue

                # Needs fix - will be handled by existing fix mechanism
                conn = get_db()
                c = conn.cursor()

                # Update book with audio-identified info
                # Use the mapped source name (bookdb_audio/bookdb_transcript/bookdb_scrape)
                # for proper trust weighting in BookProfile, falling back to sl_source
                profile_source = result.get('source', result.get('sl_source', 'audio_transcription'))
                base_confidence = 85 if confidence == 'high' else 70
                profile = {
                    'author': {'value': author, 'source': profile_source, 'confidence': base_confidence},
                    'title': {'value': title, 'source': profile_source, 'confidence': base_confidence},
                }
                if result_book_id:
                    profile['book_id'] = result_book_id
                profile.update(skaldleita_identity(result))
                if narrator:
                    profile['narrator'] = {'value': narrator, 'source': profile_source, 'confidence': 80}
                if series:
                    profile['series'] = {'value': series, 'source': profile_source, 'confidence': 75}
                if series_num:
                    profile['series_num'] = {'value': str(series_num), 'source': profile_source, 'confidence': 75}

                # Issue #227: Save original author/title BEFORE updating the DB.
                # If validation fails later, we must revert these to prevent
                # garbage values from persisting permanently.
                original_author = row['current_author']
                original_title = row['current_title']

                # Phase 5: Track SL requeue suggestion for future re-verification
                # After nightly merge, the book should be re-checked against main DB
                if result.get('requeue_suggested'):
                    # Schedule requeue for tomorrow at 6am (after nightly merge at 4am)
                    tomorrow_6am = (datetime.now() + timedelta(days=1)).replace(hour=6, minute=0, second=0)
                    profile['sl_requeue'] = {
                        'suggested_at': datetime.now().isoformat(),
                        'requeue_after': tomorrow_6am.isoformat(),
                        'reason': 'SL live scrape - pending nightly merge'
                    }
                    logger.info(f"[LAYER 1/AUDIO] Scheduled SL requeue for {tomorrow_6am.strftime('%Y-%m-%d %H:%M')}: {author} - {title}")

                c.execute('''UPDATE books SET
                        current_author = ?, current_title = ?,
                        status = 'pending_fix', verification_layer = 3,
                        profile = ?, confidence = ?
                        WHERE id = ?''',
                     (author, title, json.dumps(profile),
                      85 if confidence == 'high' else 70, row['book_id']))

                # Compute paths for history entry (Issue #64: prevent stale path errors)
                old_path_str = book_path
                audio_config = load_config()
                library_paths = audio_config.get('library_paths', [])
                new_path_str = None
                if library_paths:
                    # Issue #135: Use output folder for watch folder items
                    dest_path = Path(library_paths[0])
                    watch_folder = audio_config.get('watch_folder', '').strip()
                    watch_output = audio_config.get('watch_output_folder', '').strip()
                    if watch_folder and watch_output:
                        try:
                            if Path(book_path).resolve().is_relative_to(Path(watch_folder).resolve()):
                                dest_path = Path(watch_output)
                        except Exception:
                            pass
                    # Detect language for multi-language naming
                    lang_code = _resolve_metadata_language(
                        audio_file,
                        title,
                        audio_config,
                        detect_audio_language_fn=detect_audio_language,
                        # Issue #347: Skaldleita's detected_language is spoken-language
                        # evidence with its own trust rule; other results keep the hint.
                        language_hint=None if result.get('detected_language') else result.get('language'),
                        series_name=series,
                        audio_language=result.get('detected_language'),
                        audio_language_confidence=result.get('language_confidence'),
                    )
                    if lang_code:
                        profile['detected_language'] = lang_code
                        # Issue #275: Persist detected language back to the stored profile
                        c.execute('UPDATE books SET profile = ? WHERE id = ?',
                                  (json.dumps(profile), row['book_id']))
                    computed_path = build_new_path(
                        dest_path, author, title,
                        series=series, series_num=series_num, narrator=narrator,
                        language_code=lang_code,
                        config=audio_config
                    )
                    if computed_path:
                        new_path_str = str(computed_path)

                # Validate before creating pending_fix (Issue #92: prevent garbage recommendations)
                if not is_valid_author_for_recommendation(author):
                    logger.warning(f"[LAYER 1/AUDIO] Rejected garbage author: '{author}' for {row['current_title']}")
                    # Issue #227: Revert current_author/current_title corrupted by the UPDATE above
                    # Don't create garbage pending_fix - advance to Layer 2 instead
                    c.execute('''UPDATE books SET current_author = ?, current_title = ?,
                                verification_layer = 2,
                                status = CASE WHEN status = 'needs_attention' THEN 'pending' ELSE status END
                                WHERE id = ?''', (original_author, original_title, row['book_id']))
                    c.execute('DELETE FROM queue WHERE id = ?', (row['queue_id'],))
                    conn.commit()
                    conn.close()
                    continue

                if not is_valid_title_for_recommendation(title):
                    logger.warning(f"[LAYER 1/AUDIO] Rejected garbage title: '{title}' for {row['current_author']}")
                    # Issue #227: Revert current_author/current_title corrupted by the UPDATE above
                    # Don't create garbage pending_fix - advance to Layer 2 instead
                    c.execute('''UPDATE books SET current_author = ?, current_title = ?,
                                verification_layer = 2,
                                status = CASE WHEN status = 'needs_attention' THEN 'pending' ELSE status END
                                WHERE id = ?''', (original_author, original_title, row['book_id']))
                    c.execute('DELETE FROM queue WHERE id = ?', (row['queue_id'],))
                    conn.commit()
                    conn.close()
                    continue

                # Add to history (with paths to prevent stale references)
                # Issue #79: Use helper function to prevent duplicates
                insert_history_entry(
                    c, row['book_id'], row['current_author'], row['current_title'],
                    author, title, old_path_str, new_path_str, 'pending_fix',
                    new_narrator=narrator, new_series=series, new_series_num=series_num
                )

                # Remove from queue
                c.execute('DELETE FROM queue WHERE id = ?', (row['queue_id'],))
                conn.commit()
                conn.close()

                resolved += 1
            else:
                # Already correct - but update confidence since we did identify via audio
                audio_confidence = 85 if confidence == 'high' else 70

                # Store voice signature for correctly-named books too
                # This builds the narrator library from verified audiobooks
                if audio_file and config.get('enable_voice_id', True):
                    _store_voice_and_identify_narrator(str(audio_file), result, config)

                conn = get_db()
                c = conn.cursor()
                c.execute('SELECT profile FROM books WHERE id = ?', (row['book_id'],))
                stored = c.fetchone()
                try:
                    profile = json.loads(stored['profile'] or '{}') if stored else {}
                except (ValueError, TypeError):
                    profile = {}
                if not isinstance(profile, dict):
                    profile = {}
                profile.pop('skaldleita_book_id', None)
                profile.pop('skaldleita_source_url', None)
                profile.update(skaldleita_identity(result))
                if result_book_id and not _extract_book_id(profile):
                    profile['book_id'] = result_book_id
                c.execute('UPDATE books SET profile = ? WHERE id = ?',
                          (json.dumps(profile), row['book_id']))
                c.execute('UPDATE books SET status = ?, verification_layer = 3, confidence = ? WHERE id = ?',
                         ('verified', audio_confidence, row['book_id']))
                c.execute('DELETE FROM queue WHERE id = ?', (row['queue_id'],))
                conn.commit()
                conn.close()

                logger.info(f"[LAYER 1/AUDIO] Already correct (conf={audio_confidence}): {author}/{title}")
                resolved += 1
        else:
            # Couldn't identify from transcript, advance to Layer 2
            logger.info(f"[LAYER 1/AUDIO] Unclear transcript, advancing to Layer 2: {folder_hint}")
            conn = get_db()
            c = conn.cursor()
            # Reset status to pending if it was needs_attention - we still have more layers to try
            c.execute('''UPDATE books SET verification_layer = 2,
                        status = CASE WHEN status = 'needs_attention' THEN 'pending' ELSE status END
                        WHERE id = ?''', (row['book_id'],))
            conn.commit()
            conn.close()

        processed += 1

    logger.info(f"[LAYER 1/AUDIO] Processed {processed}, resolved {resolved} via audio transcription")
    return processed, resolved


__all__ = ['process_layer_1_audio']
