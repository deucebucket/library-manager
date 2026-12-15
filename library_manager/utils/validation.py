"""Validation utilities for detecting garbage matches and placeholder values."""
import re
import logging

logger = logging.getLogger(__name__)

# Import from sibling module
from library_manager.utils.naming import calculate_title_similarity


def is_unsearchable_query(title):
    """
    Check if a title is clearly not a book title and shouldn't be searched.
    Returns True for things like:
    - chapter1, chapter2, Chapter 19
    - 01.mp3, track_05
    - audiobook, full audiobook
    - disc1, cd2, part3
    """
    if not title:
        return True

    title_lower = title.lower().strip()

    # Just numbers (01, 001, 1)
    if re.match(r'^\d+$', title_lower):
        return True

    # Chapter + number patterns (chapter1, chapter 5, ch01)
    if re.match(r'^(?:chapter|ch|chap)\s*\d+$', title_lower):
        return True

    # Track/disc/part patterns (track01, disc2, part 3, cd1)
    if re.match(r'^(?:track|disc|cd|part|pt)\s*\d+$', title_lower):
        return True

    # Just "audiobook" or "full audiobook"
    if re.match(r'^(?:full\s+)?audiobook$', title_lower):
        return True

    # Very short titles (1-2 chars) are usually garbage
    if len(title_lower) <= 2:
        return True

    return False


def is_garbage_author_match(original_author, suggested_author, threshold=0.2):
    """
    Check if a suggested author is garbage (completely different person).
    Returns True if the match should be rejected.

    Examples that should be rejected:
    - "John Green" -> "Trivion Books" (completely different, not even a person)
    - "Jordan B. Peterson" -> "Peter Jackson" (different person)
    - "Mark Cain" -> "Mark Kane" -> allowed (close enough, could be typo)

    Returns False (allow) if:
    - Original author is a placeholder (Unknown, Various, etc.)
    - Authors share significant name overlap
    - One name contains the other's last name
    """
    # If no original author, can't validate - allow the match
    if not original_author:
        return False

    # If original is a placeholder, any real author is an improvement
    if is_placeholder_author(original_author):
        return False

    # If no suggested author, that's garbage
    if not suggested_author:
        return True

    # Normalize names
    orig_lower = original_author.lower().strip()
    sugg_lower = suggested_author.lower().strip()

    # Exact match is fine
    if orig_lower == sugg_lower:
        return False

    # Extract name parts (remove punctuation)
    def get_name_parts(name):
        clean = re.sub(r'[^\w\s]', ' ', name.lower())
        return set(p for p in clean.split() if len(p) > 1)

    orig_parts = get_name_parts(original_author)
    sugg_parts = get_name_parts(suggested_author)

    if not orig_parts or not sugg_parts:
        return True  # No usable name parts = garbage

    # Check for any overlap
    overlap = orig_parts.intersection(sugg_parts)

    if overlap:
        # Some name parts match - probably same person or close variant
        return False

    # No direct overlap - check if last names match
    # Last name is usually the longest word or actual last word
    orig_last = max(orig_parts, key=len) if orig_parts else ""
    sugg_last = max(sugg_parts, key=len) if sugg_parts else ""

    # Check if one contains the other (handles "Tolkien" vs "J.R.R. Tolkien")
    if orig_last and sugg_last:
        if orig_last in sugg_last or sugg_last in orig_last:
            return False

    # Calculate similarity as fallback
    similarity = calculate_title_similarity(original_author, suggested_author)
    if similarity >= threshold:
        return False

    # No overlap, no last name match, low similarity = garbage
    logger.info(f"Garbage author match rejected: '{original_author}' -> '{suggested_author}' (similarity: {similarity:.2f})")
    return True


def is_garbage_match(original_title, suggested_title, threshold=0.3):
    """
    Check if an API suggestion is garbage (very low title similarity).
    Returns True if the match should be rejected.

    Examples that should be rejected:
    - "Chapter 19" -> "College Accounting, Chapters 1-9" (only matches "chapter")
    - "Death Genesis" -> "The Darkborn AfterLife Genesis" (only matches "genesis")
    - "Mr. Murder" -> "Frankenstein" (no overlap)
    - "Expeditionary Force Book 14 - Match Game" -> "Match Game" (lost series context!)

    Threshold of 0.3 means at least 30% word overlap required.
    """
    similarity = calculate_title_similarity(original_title, suggested_title)

    # Count significant words (3+ chars)
    orig_words = [w for w in original_title.lower().split() if len(w) > 2]
    sugg_words = [w for w in suggested_title.lower().split() if len(w) > 2]
    orig_count = len(orig_words)
    sugg_count = len(sugg_words)

    # If original is very short (1-2 words), be more lenient
    if orig_count <= 2 and similarity >= 0.2:
        return False

    # Issue #76: If original has MANY words (like series info) but suggested is much shorter,
    # the match likely lost important context (series name, book number, etc.)
    # "Expeditionary Force Book 14 - Match Game" (7 words) -> "Match Game" (2 words) = suspicious
    # BUT: If suggested is contained in original, it might be correct (just the standalone title)
    sugg_in_orig = suggested_title.lower() in original_title.lower()
    if orig_count >= 5 and sugg_count <= 2 and not sugg_in_orig:
        # Suggested title is tiny compared to original - require higher similarity
        if similarity < 0.5:
            logger.info(f"Garbage match rejected (context loss): '{original_title}' -> '{suggested_title}' "
                       f"(similarity: {similarity:.2f}, {orig_count} words -> {sugg_count} words)")
            return True

    # Issue #76: Also check if series indicators are lost
    # If original contains "Book X", "Series", "#X" but suggested doesn't, be suspicious
    # BUT: If suggested title is contained in original (like "Storm Front" in "Dresden Files Book 1 Storm Front"),
    # that's likely correct - the API just returned the standalone title
    series_indicators = ['book', 'series', 'volume', 'vol', 'part', 'chapter']
    orig_has_series = any(ind in original_title.lower() for ind in series_indicators)
    sugg_has_series = any(ind in suggested_title.lower() for ind in series_indicators)

    if orig_has_series and not sugg_has_series and similarity < 0.5 and not sugg_in_orig:
        logger.info(f"Garbage match rejected (series context lost): '{original_title}' -> '{suggested_title}' "
                   f"(similarity: {similarity:.2f})")
        return True

    if similarity < threshold:
        logger.info(f"Garbage match rejected: '{original_title}' vs '{suggested_title}' (similarity: {similarity:.2f})")
        return True

    return False


# Issue #291: Third-party summary/derivative publishers ("summary mills").
# Candidates from these are almost never the primary audiobook the user has.
SUMMARY_MILL_AUTHORS = {
    'irb media', 'start publishing notes', 'start publishing llc',
    'instaread', 'instaread summaries', 'trivion books', 'summareads',
    'summareads media', 'zip reads', 'readtrepreneur publishing',
    'executive book summaries', 'getabstract', 'book analysis',
    'concise reading', 'quickreads', 'quick reads',
}

# Title phrases that mark a derivative summary/study-aid edition.
SUMMARY_TITLE_PATTERNS = [
    r'\bsummary\b',
    r'\bsummarized\b',
    r'\bstudy\s+guide\b',
    r'\banalysis\s+of\b',
    r'\bkey\s+takeaways\b',
    r'\bchapter\s+by\s+chapter\b',
]


def is_summary_match(original_title, candidate_title, candidate_author=None):
    """
    Check if a candidate is a third-party summary/derivative of the real book
    (Issue #291). Returns True if the candidate should be rejected/penalized.

    Examples that should be rejected (querying "Atomic Habits"):
    - "Summary of Atomic Habits" by "IRB Media"
    - "Summary: Atomic Habits: An Easy & Proven Way..." by "Start Publishing Notes"

    Returns False (allow) if the user's own title explicitly says "summary" -
    some users genuinely own summary audiobooks and search for them by name.
    """
    if not candidate_title and not candidate_author:
        return False

    orig = (original_title or '').lower()
    # If the source material itself is a summary, matching one is correct.
    if any(re.search(p, orig) for p in SUMMARY_TITLE_PATTERNS):
        return False

    cand_title = (candidate_title or '').lower()
    cand_author = (candidate_author or '').lower().strip()

    if any(re.search(p, cand_title) for p in SUMMARY_TITLE_PATTERNS):
        logger.info(f"Summary/derivative match rejected: '{original_title}' -> '{candidate_title}'")
        return True

    if cand_author and cand_author in SUMMARY_MILL_AUTHORS:
        logger.info(f"Summary-mill author rejected: '{candidate_author}' for '{candidate_title}'")
        return True

    return False


def is_placeholder_author(name):
    """Check if an author name is a placeholder/system name that should be replaced."""
    if not name:
        return True
    name_lower = name.lower().strip()
    placeholder_authors = {'unknown', 'unknown author', 'various', 'various authors', 'va', 'n/a', 'none',
                           'audiobook', 'audiobooks', 'ebook', 'ebooks', 'book', 'books',
                           'author', 'authors', 'narrator', 'untitled', 'no author',
                           'metadata', 'tmp', 'temp', 'streams', 'cache', 'data', 'log', 'logs',
                           'audio', 'media', 'files', 'downloads', 'torrents',
                           # Issue #46: Common watch/import folder names
                           'watch', 'incoming', 'new', 'import', 'imports', 'inbox', 'input', 'drop'}
    return name_lower in placeholder_authors


def is_drastic_author_change(old_author, new_author):
    """
    Check if an author change is "drastic" (completely different person)
    vs just formatting (case change, initials expanded, etc.)

    Returns True if the change is drastic and should require approval.
    """
    if not old_author or not new_author:
        return False

    # Normalize for comparison
    old_norm = old_author.lower().strip()
    new_norm = new_author.lower().strip()

    # Placeholder authors - going FROM these to a real author is NOT drastic
    placeholder_authors = {'unknown', 'various', 'various authors', 'va', 'n/a', 'none',
                           'audiobook', 'audiobooks', 'ebook', 'ebooks', 'book', 'books',
                           'author', 'authors', 'narrator', 'untitled', 'no author',
                           'metadata', 'tmp', 'temp', 'streams', 'cache'}  # System folders too
    if old_norm in placeholder_authors:
        return False  # Finding the real author is always good


    # If they're the same after normalization, not drastic
    if old_norm == new_norm:
        return False

    # Extract key words (remove common prefixes/suffixes)
    def get_name_parts(name):
        # Remove punctuation and split
        clean = re.sub(r'[^\w\s]', ' ', name.lower())
        parts = [p for p in clean.split() if len(p) > 1]
        return set(parts)

    old_parts = get_name_parts(old_author)
    new_parts = get_name_parts(new_author)

    # If no overlap at all, definitely drastic
    if not old_parts.intersection(new_parts):
        # Check for initials match (e.g., "J.R.R. Tolkien" vs "Tolkien")
        # Get last names (usually the longest word or last word)
        old_last = max(old_parts, key=len) if old_parts else ""
        new_last = max(new_parts, key=len) if new_parts else ""

        if old_last and new_last and (old_last in new_last or new_last in old_last):
            return False  # Probably same person

        return True  # Completely different

    # Some overlap - check how much
    overlap = len(old_parts.intersection(new_parts))
    total = max(len(old_parts), len(new_parts))

    # If less than 30% overlap, consider it drastic
    if total > 0 and overlap / total < 0.3:
        return True

    return False


def is_valid_author_for_recommendation(author: str) -> bool:
    """
    Validate that an author string is suitable for a pending_fix recommendation.
    Prevents garbage like 'earth', '[SCAN] Vol 13', 'World War I', "Don't Panic".
    """
    if not author or not isinstance(author, str):
        return False

    author = author.strip()

    # Too short
    if len(author) < 3:
        return False

    # Contains brackets (filename garbage)
    if re.search(r'[\[\]()]', author):
        return False

    # Starts with numbers
    if re.match(r'^\d', author):
        return False

    # Single word blacklist
    blacklist = {
        'earth', 'world', 'war', 'book', 'vol', 'volume', 'part', 'chapter',
        'series', 'saga', 'chronicles', 'collection', 'anthology', 'edition',
        'complete', 'unabridged', 'abridged', 'audio', 'audiobook', 'ebook',
        'scan', 'index', 'the', 'a', 'an', 'of', 'and', 'or', 'in',
        'unknown', 'various', 'anonymous', 'n/a', 'na', 'none', 'null', 'panic',
    }
    if author.lower() in blacklist:
        return False

    # Multi-word garbage phrases
    phrase_blacklist = {
        "don't panic", "don t panic", "world war", "the end",
        "the beginning", "the return", "the rise", "the fall",
    }
    if author.lower().strip() in phrase_blacklist:
        return False

    # Topic patterns (not person names)
    topic_patterns = [
        r'^(the|a|an)\s+\w+\s+(of|and|or|in)\s+',
        r'^world\s+war',
        r'^\d+\s+(things|ways|secrets|lessons)',
        r'^(vol|volume|book|part|chapter)\s*\d',
    ]
    for pattern in topic_patterns:
        if re.match(pattern, author.lower()):
            return False

    return True


def is_valid_title_for_recommendation(title: str) -> bool:
    """
    Validate that a title string is suitable for a pending_fix recommendation.
    Prevents truncated garbage and metadata pollution.
    """
    if not title or not isinstance(title, str):
        return False

    title = title.strip()

    if len(title) < 2:
        return False

    # Starts with lowercase fragment (truncated like "ital present")
    if re.match(r'^[a-z]{2,6}\s+', title) and not title[0].isupper():
        return False

    # Audio publisher pollution
    pollution_patterns = [
        r'modern library c\.\s*\d{4}',
        r'\b(hardcover|paperback|mass market)\b',
        r'\bfirst edition\b',
        r'\b\d{4}\s*(edition|printing|ed\.)\b',
        r'\btantor\s+audio\b',
        r'\brecorded\s+books\b',
        r'\bbrilliance\s+audio\b',
        r'\bpodium\s+audio\b',
        r'\bblackstone\s+audio\b',
        r'\baudible\s+studios\b',
        r'\bdivision\s+of\b',
        r',\s*written\s+(and\s+)?read\s+',
        r'\bpresents?\s+',
    ]
    for pattern in pollution_patterns:
        if re.search(pattern, title, re.IGNORECASE):
            return False

    return True


def looks_like_asin(value) -> bool:
    """Return True if value looks like an Amazon ASIN (10 alphanumeric chars).

    Used to avoid treating numeric database ids or other identifiers as ASINs
    when building Audible URLs or calling Audnexus.
    """
    if not value:
        return False
    s = str(value).strip().upper()
    return len(s) == 10 and s.isalnum()


__all__ = [
    'is_unsearchable_query',
    'is_garbage_author_match',
    'is_garbage_match',
    'is_summary_match',
    'SUMMARY_MILL_AUTHORS',
    'SUMMARY_TITLE_PATTERNS',
    'is_placeholder_author',
    'is_drastic_author_change',
    'is_valid_author_for_recommendation',
    'is_valid_title_for_recommendation',
    'looks_like_asin',
]


# Issue #319: words that start the next sentence of an audiobook intro, never a
# name ("Read by Kate Redding. Chapter One", "... Margolin For These with Love").
_CREDIT_WORDS = (
    'created', 'written', 'narrated', 'read', 'performed', 'presented', 'presents',
    'produced', 'directed', 'adapted', 'translated', 'copyright', 'published',
    'chapter', 'prologue', 'epilogue', 'part', 'book', 'unabridged', 'abridged',
    'introduction', 'foreword',
)
# Narrator cut words only count when Capitalized: run-on transcripts capitalize
# the next sentence ("Margolin For These"), while real credits use lowercase
# joins ("Rob Inglis with Full Cast"). Words common in genuine credits
# (The, From, Book, Part, Read) are left out entirely.
_NARRATOR_BLEED_WORDS = {
    'For', 'These', 'This', 'That', 'Welcome', 'With', 'Chapter', 'Prologue', 'Epilogue',
    'Introduction', 'Foreword', 'Copyright', 'Published', 'Produced', 'Presented',
    'Presents', 'Created', 'Written', 'Narrated', 'Performed', 'Directed', 'Adapted',
    'Translated', 'Unabridged', 'Abridged',
}
# A trailing period on these is an abbreviation, not the end of a sentence.
_NAME_ABBREVIATIONS = {'mr', 'mrs', 'ms', 'dr', 'st', 'jr', 'sr', 'prof', 'rev', 'capt',
                       'col', 'gen', 'sgt', 'lt', 'mt', 'ft', 'esq'}
_TRAILING_JOINERS = {'and', '&', 'with', ','}
_TITLE_BLEED_RE = re.compile(r'\.\s+(?:' + '|'.join(_CREDIT_WORDS) + r')\b.*$', re.IGNORECASE)


def strip_credit_bleed(value, field):
    """Cut transcript text that ran past the end of a narrator or title.

    Skaldleita parses these from spoken intros, and a missed sentence boundary
    glues the next words on ("Perfect Shadow. Created", "Kate Redding T"). The
    value becomes a folder name, so trim only text that cannot belong to it.
    """
    if not value or not isinstance(value, str):
        return value
    text = value.strip()

    if field == 'title':
        return _TITLE_BLEED_RE.sub('', text).strip() or text

    if field != 'narrator':
        return text

    tokens = text.split()
    kept = []
    for index, token in enumerate(tokens):
        word = token.strip('.,;:!?')
        if index > 0:
            if word in _NARRATOR_BLEED_WORDS:
                break
            # An ALL-CAPS word after a normally capitalized name is the next
            # heading ("Kate Redding TALES Prologue"). Short ones are initials
            # or acronyms ("RC Bray", "BBC Radio") and stay.
            if len(word) >= 4 and word.isalpha() and word.isupper() and not all(t.isupper() for t in kept):
                break
        kept.append(token)
        # "Scott Brick. Chapter One": a full word (not an initial like "R.C." or
        # an abbreviation like "Dr." / "Jr.") ending a sentence before a new one.
        nxt = tokens[index + 1] if index + 1 < len(tokens) else ''
        if (token.endswith('.') and len(word) >= 3 and '.' not in word
                and word.lower() not in _NAME_ABBREVIATIONS and nxt[:1].isupper()):
            break
    # A trailing bare capital is a clipped word ("Kate Redding T"), unless the
    # name would be left with a single word ("Malcolm X").
    if len(kept) > 2 and len(kept[-1]) == 1 and kept[-1].isupper():
        kept.pop()
    # A cut can strand a joiner ("Stephen Fry and").
    while len(kept) > 1 and kept[-1].strip(',').lower() in _TRAILING_JOINERS | {''}:
        kept.pop()
    cleaned = ' '.join(kept).rstrip('.,;: ')
    return cleaned or text
