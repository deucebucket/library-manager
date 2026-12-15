"""Official localized titles for the "Preferred" naming mode (Issue #337).

A localized title is only ever a *suggestion*: the user asks for it on a
pending fix and confirms it before it is used. Nothing here renames files.

Lookups go through a list of sources, each ``fn(title, author, language,
config) -> dict | None`` returning at least ``localized_title``. Today the only
source is the AI prompt in app.py; a catalog source (Skaldleita, once it links
works to their translations) can be added in front of it without changing
callers. Every answer is checked before it is offered, because an LLM asked for
an "official" title will sometimes invent one.
"""
import logging
import re
import threading
from collections import OrderedDict

from library_manager.utils.title_language import (
    _TITLE_FUNCTION_WORDS,
    _has_non_latin_letters,
    _normalize,
    detect_title_language,
    has_language_evidence,
    title_words,
)

logger = logging.getLogger(__name__)

# Languages written in their own script: an official title in one of these
# must contain non-Latin letters.
_NON_LATIN_LANGUAGES = {
    'ru', 'uk', 'be', 'bg', 'mk', 'sr', 'kk', 'el', 'ja', 'zh', 'ko', 'ar', 'fa',
    'ur', 'he', 'yi', 'hi', 'mr', 'ne', 'bn', 'pa', 'gu', 'ta', 'te', 'kn', 'ml',
    'th', 'lo', 'km', 'my', 'ka', 'hy', 'am',
}

_CACHE_SIZE = 512
_cache = OrderedDict()
_cache_lock = threading.Lock()


def _cache_key(title, author, language, config):
    # The slot is part of the key: a miss from one model must not hide the
    # answer a different provider/model would give after the user switches.
    config = config or {}
    slot = (
        (config.get('localization_provider') or '').strip().lower(),
        (config.get('localization_model') or '').strip(),
        tuple(config.get('text_provider_chain') or ()),
        (config.get('ai_provider') or '').strip().lower(),
        # With no dedicated slot the chain's own models answer.
        tuple((config.get(k) or '').strip() for k in (
            'gemini_model', 'openrouter_model', 'ollama_model', 'openai_compatible_model')),
    )
    return ((title or '').strip().lower(), (author or '').strip().lower(), language, slot)


def clear_cache():
    with _cache_lock:
        _cache.clear()


def _added_words_point_at(original_title, candidate, language):
    """True when the words a candidate ADDS to the original are in ``language``.

    A translation that keeps the original name ("Foundation: Die Stiftung",
    "Dune - Wüstenplanet") adds a target-language article or an accented word.
    Lookalikes such as "die" are no evidence for a title on its own, but one
    the translation added next to the original is. "Dune: Messiah" adds an
    English word, so it still counts as a different book.
    """
    original = set(re.findall(r"[^\W\d_]+", (original_title or '').lower()))
    added = set(re.findall(r"[^\W\d_]+", candidate.lower())) - original
    if added & _TITLE_FUNCTION_WORDS.get(language, set()):
        return True
    return any(not word.isascii() for word in added)


def check_localized_title(original_title, candidate, language):
    """Return (ok, reason) for a proposed localized title."""
    if not candidate or not isinstance(candidate, str):
        return False, 'empty'
    candidate = candidate.strip()
    if not candidate or len(candidate) > 200:
        return False, 'empty' if not candidate else 'too_long'
    if candidate.lower() == (original_title or '').strip().lower():
        return False, 'same_as_original'
    if candidate.lower() in {'unknown', 'none', 'null', 'n/a'}:
        return False, 'placeholder'
    if language in _NON_LATIN_LANGUAGES:
        # The script is the evidence. langdetect confuses languages that share
        # one (it calls "Мастер и Маргарита" Bulgarian), so don't ask it.
        if not _has_non_latin_letters(candidate):
            return False, 'wrong_script'
        return True, 'ok'
    target_evidence = has_language_evidence(candidate, language)
    detected = detect_title_language(candidate, language)
    if detected and detected != language and not target_evidence:
        # "Bilbo le Hobbit" also matches Italian function words; only reject
        # when nothing in the title points at the target language.
        return False, f'looks_{detected}'
    original_words = title_words(original_title)
    if (original_words and original_words <= title_words(candidate) and not target_evidence
            and not _added_words_point_at(original_title, candidate, language)):
        # "Dune" -> "Dune: Messiah": every original word kept, nothing of the
        # target language added. A different book or a subtitle, not a translation.
        return False, 'not_translated'
    return True, 'ok'


def find_localized_title(title, author, language, config, sources):
    """Ask each source in turn for the official ``language`` title.

    Returns ``{'title', 'source', 'notes'}`` for the first answer that passes
    :func:`check_localized_title`, or ``{'title': None, 'reason': ...}``.
    Results (including "none found") are cached per title/author/language.
    """
    language = _normalize(language)
    if not title or not language:
        return {'title': None, 'reason': 'missing_input'}

    key = _cache_key(title, author, language, config)
    with _cache_lock:
        if key in _cache:
            _cache.move_to_end(key)
            return dict(_cache[key])

    result = {'title': None, 'reason': 'not_found'}
    any_source_answered = False
    for name, source in sources:
        try:
            answer = source(title, author, language, config)
        except Exception as e:  # a broken source must not break the others
            logger.warning(f"[LOCALIZE] {name} lookup failed for {title!r}: {e}")
            continue
        if answer is None:
            continue
        any_source_answered = True
        candidate = (answer.get('localized_title') or '').strip() if isinstance(answer, dict) else ''
        if isinstance(answer, dict) and answer.get('is_translation') is False:
            logger.info(f"[LOCALIZE] {name}: no official {language} title for {title!r}")
            continue
        ok, reason = check_localized_title(title, candidate, language)
        if not ok:
            logger.info(f"[LOCALIZE] {name}: rejected {candidate!r} for {title!r} ({reason})")
            result = {'title': None, 'reason': f'rejected_{reason}'}
            continue
        result = {'title': candidate, 'source': name, 'notes': (answer.get('notes') or '')[:300]}
        break

    if not any_source_answered and result.get('reason') == 'not_found':
        # Nothing answered at all (no provider configured, network down):
        # don't cache, so a later attempt can succeed.
        return {'title': None, 'reason': 'no_source'}

    with _cache_lock:
        _cache[key] = dict(result)
        _cache.move_to_end(key)
        while len(_cache) > _CACHE_SIZE:
            _cache.popitem(last=False)
    return result
