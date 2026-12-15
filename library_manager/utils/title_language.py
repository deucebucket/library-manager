"""Evidence-gated language detection for book titles (Issue #318).

langdetect is confidently wrong on short Latin-script titles: in a live run
"Alien: Covenant Origins" came back Dutch at p=1.00, "Sapiens" Latvian and
"Dune" French. Its probability is useless as a confidence signal there, so a
non-preferred Latin-script language is only accepted when the title contains
one of that language's function words. Unknown beats a confident wrong guess:
a wrong language drives naming tags and the multi-language sort prompt.
"""
import logging
import re

from library_manager.utils.path_safety import ISO_639_2_TO_1

logger = logging.getLogger(__name__)

_TITLE_FUNCTION_WORDS = {
    'en': {'the', 'of', 'and', 'a', 'an', 'in', 'to', 'for', 'with', 'from', 'on', 'at', 'my', 'is'},
    'de': {'der', 'die', 'das', 'und', 'des', 'dem', 'den', 'ein', 'eine', 'einer', 'im', 'vom',
           'zum', 'zur', 'mit', 'auf', 'von', 'für', 'ist'},
    'fr': {'le', 'la', 'les', 'l', 'du', 'des', 'un', 'une', 'et', 'de', 'au', 'aux', 'en', 'dans',
           'sur', 'pour', 'est'},
    'es': {'el', 'la', 'los', 'las', 'del', 'de', 'un', 'una', 'y', 'en', 'con', 'por', 'para', 'al', 'es'},
    'it': {'il', 'lo', 'la', 'gli', 'le', 'i', 'del', 'della', 'dei', 'delle', 'di', 'un', 'una', 'e',
           'nel', 'nella', 'per', 'con'},
    'nl': {'de', 'het', 'een', 'van', 'en', 'in', 'op', 'met', 'voor', 'naar', 'uit', 'bij', 'is'},
    'pt': {'o', 'a', 'os', 'as', 'do', 'da', 'dos', 'das', 'de', 'um', 'uma', 'e', 'no', 'na', 'em',
           'com', 'para'},
    'sv': {'och', 'en', 'ett', 'den', 'det', 'av', 'på', 'i', 'med', 'till', 'för', 'som'},
    'da': {'og', 'en', 'et', 'den', 'det', 'af', 'på', 'i', 'med', 'til', 'for', 'som'},
    'no': {'og', 'en', 'et', 'den', 'det', 'av', 'på', 'i', 'med', 'til', 'for', 'som'},
    'pl': {'i', 'w', 'z', 'na', 'do', 'nie', 'się', 'o', 'od', 'dla', 'oraz'},
}


def _normalize(code):
    if not code:
        return None
    value = str(code).lower().strip().split('-')[0].split('_')[0]
    return ISO_639_2_TO_1.get(value, value) or None


def _has_non_latin_letters(text):
    """True when the text contains letters outside Latin/Latin Extended."""
    return any(ch.isalpha() and ord(ch) > 0x024F for ch in text)


# Function words that are also everyday English words. On their own they are
# no evidence that an English-looking title is foreign.
_ENGLISH_LOOKALIKES = {
    'a', 'an', 'as', 'at', 'do', 'no', 'i', 'in', 'is', 'for', 'die', 'den', 'till',
    'con', 'per', 'met', 'my', 'of', 'on', 'to', 'the', 'and', 'so', 'am', 'man',
}


# Letters that occur in one Latin-script language (or a close pair) and almost
# never in English titles. Generic accents like é/ü are NOT evidence on their
# own: langdetect calls "Pokémon Adventures" Czech.
_DISTINCTIVE_LETTERS = {
    'cs': 'ěřů', 'sk': 'ľĺŕô', 'ro': 'ășțşţ', 'tr': 'ğış', 'hu': 'őű', 'et': 'õ',
    'lv': 'āēīūķļņģ', 'lt': 'ėįų', 'hr': 'đć', 'sl': 'č', 'is': 'ðþ', 'fo': 'ð',
    'vi': 'ơưạảấầẩẫậắằẳẵặẹẻẽếềểễệỉịọỏốồổỗộớờởỡợụủứừửữựỳỵỷỹ', 'ca': 'ŀ',
    'cy': 'ŵŷ', 'mt': 'ħġż', 'sq': 'ë',
}


def has_language_evidence(text, language):
    """True when a Latin-script title carries evidence of ``language``: one of
    its function words, or a letter distinctive to it."""
    language = _normalize(language)
    if not text or not language:
        return False
    function_words = _TITLE_FUNCTION_WORDS.get(language)
    if function_words:
        found = set(re.findall(r"[^\W\d_]+", text.lower())) & function_words
        if language != 'en':
            # "Live and Let Die" is not German: a word that is also common English
            # only counts next to a second function word.
            ambiguous = found & _ENGLISH_LOOKALIKES
            if found - ambiguous or len(ambiguous) >= 2:
                return True
        elif found:
            return True
    distinctive = _DISTINCTIVE_LETTERS.get(language)
    return bool(distinctive and any(ch in distinctive for ch in text.lower()))


def detect_title_language(text, preferred_language=None):
    """Return a title's language code, or None when the guess lacks evidence.

    - English is accepted as-is for an English-preferring user; every other
      preferred language needs evidence like any other language (Issue #336).
    - Script-distinct languages (Cyrillic, Greek, CJK, ...) are trusted: the
      script itself is the evidence.
    - Any other Latin-script guess needs one of its function words in the title,
      or (for languages without a function-word list) a letter distinctive to it.
    """
    if not text or len(text) < 3:
        return None
    try:
        from langdetect import detect, DetectorFactory
        DetectorFactory.seed = 0
        detected = detect(text)
    except Exception:
        return None
    if not detected:
        return None

    # Only English skips the evidence check, and only for an English-preferring
    # user: catalog metadata is overwhelmingly English, so an unmarked title is
    # most likely English. Any other preferred language needs evidence like the
    # rest (Issue #336: "Alien: Covenant Origins" came back nl for a Dutch user).
    if detected == 'en' and _normalize(preferred_language or 'en') == 'en':
        return detected
    if _has_non_latin_letters(text):
        return detected
    if has_language_evidence(text, detected):
        return detected
    logger.debug(f"[LANG] Ignoring title language guess '{detected}' without evidence for {text!r}")
    return None


def raw_title_language_guess(text):
    """langdetect's unguarded guess, or None. Not evidence on its own: only for
    callers that combine it with another signal (see should_preserve_original_title)."""
    if not text or len(text) < 3:
        return None
    try:
        from langdetect import detect, DetectorFactory
        DetectorFactory.seed = 0
        return detect(text) or None
    except Exception:
        return None


def title_words(text):
    """Lower-cased words of 3+ letters, for comparing two titles."""
    return {w for w in re.findall(r"[^\W\d_]+", (text or '').lower()) if len(w) >= 3}
