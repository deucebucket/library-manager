# Configuration

All settings are configured through the web UI at **Settings**. The current UI groups options into **Library**, **Engine**, **Pipeline**, and **Integrations** tabs.

## Settings Tabs

### Library tab

| Setting | Default | Description |
|---------|---------|-------------|
| Library Paths | `[]` | Folders to scan (one per line) |
| Naming Format | `author/title` | Folder structure for renames |
| Series Grouping | `false` | Enable `Author/Series/# - Title` format |
| Auto-Fix | `false` | Automatically apply safe fixes |
| Protect Author Changes | `true` | Require approval for drastic author changes |
| Ebook Management | `false` | Organize ebooks alongside audiobooks |
| Metadata Embedding | `false` | Write tags into audio files on fix |
| Scan Interval | `6 hours` | How often to auto-scan |
| Verified Pre-sort | `false` | Plan watch-folder splits, multipart folder merges, and redundant-folder flattening before ingestion |
| Pre-sort Auto-apply | `false` | Apply only fully assigned high-confidence plans without review |
| Pre-sort Fingerprints | `true` | Use Skaldleita fingerprints to resolve ambiguous multi-book bundles |
| Pre-sort Settle Time | `300 seconds` | Require every source in a plan to remain unchanged before planning |

### Engine tab

| Setting | Description |
|---------|-------------|
| AI Provider | Gemini, OpenRouter, Ollama, or a llama.cpp/OpenAI-compatible server |
| API Key | Provider key; optional for self-hosted compatible servers |
| Model | Loaded live from the selected provider, with manual IDs supported |
| API Base URL | User-selected endpoint for Ollama or OpenAI-compatible servers |

Library Manager continues to use Skaldleita for hosted metadata and audio identification. A self-hosted AI endpoint is an optional fallback for text verification and for parsing transcripts that Skaldleita or Library Manager's own transcription step produced.

### Transcription (speech to text)

When Library Manager transcribes audio itself (the spoken intro, Layer 4 content analysis, and the text-AI fallbacks in the audio chain), it uses one **Transcription** step: *Settings → Provider Fallback Chains → Transcription*. Skaldleita transcribes inside its own identification call and isn't part of this list.

| Provider | What it needs | Notes |
|----------|---------------|-------|
| Whisper in Library Manager | `faster-whisper` (or a `whisper.cpp` binary) | Local and free. The model is *Speech-to-Text Model* under Layer 4. |
| Your Whisper server | `whisper_server_url`, optional `whisper_server_model` and key | Any OpenAI-style `/audio/transcriptions` endpoint: Speaches / faster-whisper-server, whisper.cpp server, LocalAI, Groq, or OpenAI. Paste the base URL (for example `http://whisper:8000/v1`). A blank model sends `whisper-1`. |
| Gemini | Gemini key + model | Gemini hears audio natively. `transcription_gemini_model` overrides the Gemini model for this step only. |

Providers are tried in order and skipped when not set up; drag to reorder, uncheck to turn one off (unchecking all turns transcription off). Each row has a **Test** button that sends a 2-second silent clip with the values on the form, so it checks the URL, key and model before you save. The server key is stored in `secrets.json` (`whisper_server_api_key`). An older `openai_api_key` in `secrets.json` keeps working for OpenAI's hosted Whisper until a server URL is set. The spoken language is detected, not assumed; see [language preference](FEATURE-language-preference.md).

### Skaldleita access

No signup is required for the default hosted service. If `bookdb_api_key` is empty,
Library Manager selects its bundled shared key before each request; that tier allows
300 requests/hour per source IP. A configured personal key is preferred, allows 300
requests/hour per key, and is never retried with the shared key after a rejection. Audio
identification additionally allows 10 uploads/minute per source IP and 100 GPU jobs/hour
per authenticated caller. Every protected Skaldleita route receives signed client/version
headers, including metadata search, ISBN, fingerprint, narrator, voice, community
contribution, and audio identification.

The hosted service requires Library Manager `0.9.0-beta.168` or newer. Beta.168 is the
first Docker/Unraid release that signs the real application version from its `python
app.py` entrypoint; older containers report an invalid version and are intentionally
denied with upgrade guidance.

![Optional personal key and no-signup shared access](images/skaldleita-shared-access-settings.png)

Authentication responses are intentionally fail-closed: `401` and `403` stop the current
task and suppress further protected metadata/audio workflow traffic until Library
Manager restarts or the user explicitly replaces/removes the personal credential.
Settings key validation reports a rejection without arming that workflow denial state.
`429` is temporary and uses the server's `Retry-After` guidance. Server-side client
blocks and minimum-version checks happen before key authorization, so an old or
quarantined instance cannot bypass its denial by switching between personal and shared
keys.

Self-hosted compatible deployments can set `bookdb_url` in `config.json`; the default is
`https://bookdb.deucebucket.com`.

When Skaldleita supplies its dedicated `skaldleita_book_id`, development builds
retain it in the book profile separately from the existing ASIN/ISBN `book_id`.
The accompanying `skaldleita_source_url` identifies the configured server; numeric
IDs from different servers must not be treated as the same book. Older profiles
without this explicit provenance remain unmapped. The unreleased corrections
client (#205) uses this identity for its opt-in review workflow. Receiving and
automatic application are disabled by default; enabling them requires a compatible
deployed corrections feed. See [Metadata corrections](#metadata-corrections-unreleased)
for matching limits, review, and checkpoint behavior.

### Self-Hosted AI

Ollama model IDs are loaded from its `/api/tags` endpoint. Other local servers use the OpenAI-compatible `/v1/models` and `/v1/chat/completions` endpoints. When a server returns one model, Library Manager selects it automatically; when it returns several, choose from the live list.

For Docker installs, the API base URL must be reachable from inside the Library Manager container. `localhost` refers to the container itself.

### Pipeline and Integrations tabs

- Danger Zone (reset database, clear history)
- Bug report generator
- Live logs

## Naming Formats

| Format | Example |
|--------|---------|
| `author/title` | `Brandon Sanderson/Mistborn/` |
| `author - title` | `Brandon Sanderson - Mistborn/` |

Custom templates support `{author}`, `{author_first}`, `{author_last}`, `{author_lf}`, `{author_fl}`, `{title}`, `{series}`, `{series_num}`, `{series_num.pad(N)}`, `{narrator}`, `{year}`, `{edition}`, `{variant}`, `{language}`, `{lang_code}`, `{lang_flag}`, `{asin}`, and `{ripper}`. `{asin}` is emitted only for a validated Audible ASIN; `{ripper}` is emitted only when an enabled ripper/release tag matches the original name. Missing optional fields are cleaned up.

## Series Grouping

When enabled, books in a series get organized as:

```
Author/Series Name/1 - Book Title/
Author/Series Name/2 - Book Title/
```

Standalone books stay as `Author/Title/`.

## Multi-Language Naming

For libraries with books in more than one language. All of this is opt-in - by default LM uses "native" naming (a German book gets its German title, no tags, no extra folders).

| Setting | Default | Description |
|---------|---------|-------------|
| Naming mode | `native` | `native` = book's own language, `preferred` = always your library language, `tagged` = preferred + language tag |
| Add Language Tags | `false` | Master switch for language tags/folders |
| Tag Format | `bracket_full` | `(Polish)`, `[pl]`, `Polish`, `_pl`, or `🇵🇱` (emoji flag) |
| Tag Position | `after_title` | `after_title`, `before_title`, `subfolder` (`Author/Language/Title`), or `top_folder` (`Language/Author/Title`) |
| Code Format | `iso639-1` | Two-letter (`pl`) or three-letter ISO 639-2 bibliographic codes (`pol`, `ger`) for code-based tags and `{lang_code}` |

Notes:

- `top_folder` partitions the **whole** library by language, including books in your preferred language: `German/Brandon Sanderson/Mistborn/01 - The Final Empire`. It wraps every naming format, including custom templates.
- Tags are only added to books whose language differs from your preferred language (except `top_folder`, which always applies).
- Custom templates also support `{language}` (full name), `{lang_code}`, and `{lang_flag}` (flag emoji).
- Three-letter codes from Skaldleita (`eng`, `ger`) are normalized to two-letter internally; the Code Format setting only controls output.

**How a book's language is decided.** A series language override wins; next comes a language actually detected from the audio (your *Detect language from audio* setting or Skaldleita's audio detection); otherwise the matched metadata record's language or a guess from the title is used. The edition language attached to a Skaldleita *audio* match is not used, because one recording can match editions in several languages. Title guesses are evidence-gated: non-Latin scripts are accepted, and so is English when English is your preferred language, but any other Latin-script language (your preferred language included) needs a function word in the title (`Der Herr der Ringe` → German; `Alien: Covenant Origins` → unknown, not Dutch, even when Dutch is your preferred language) or, for languages LM has no word list for, a letter distinctive to that language (`Pán prstenů` → Czech; a generic accent as in `Pokémon` is not enough). *Keep original titles* doesn't depend on that label alone: an original title that langdetect leans toward your preferred language is kept over a suggestion that shares no words with it (a translation, e.g. `Tintenherz` → `Inkheart`), while a correction that shares words goes through. A book whose language stays unknown gets no language tag (with `top_folder` it stays at `Author/Title` outside the language folders) and isn't counted in the multi-language prompt; set a series override or edit the book's languages to place it.

### Series Language Overrides

Settings > Library > **Series Language Overrides**: lock a series to a language (e.g. the German edition of Mistborn → `de`). Books in a locked series skip audio/title language detection entirely. Set to `auto` (or remove the override) to detect per book again. Only applies when the book's series is known. API: `GET/POST/DELETE /api/series-language-overrides`.

### Multi-Language Books

For books containing multiple languages (language courses, dual narration): edit the book in the Library page and pick multiple languages (first = primary). Folder tags show all of them: `Title (German, English)`, `[de,en]`, `🇩🇪 🇬🇧`. The primary language drives the Audible region hint; the full list is kept on the profile for downstream tools. API: `GET/POST /api/books/<id>/languages`.

### Multi-Language Onboarding Prompt

When a scan finds books in multiple languages (or in a language other than your preferred one), a dismissible dashboard banner offers one-click setup: keep native naming, tag non-preferred titles, or sort into language folders. The choice applies to future processing only - existing books are not moved until you reprocess them through the queue.

## Metadata Embedding (Beta)

When enabled, the app will write verified metadata directly into audio file tags when fixes are applied.

| Setting | Default | Description |
|---------|---------|-------------|
| Enable Embedding | `false` | Write tags when fixes are applied |
| Overwrite Tags | `true` | Overwrite existing managed fields |
| Backup Tags | `true` | Save original tags before modifying |

### Supported Formats

- **MP3** - ID3v2 tags (TIT2, TALB, TPE1, etc.)
- **M4B/M4A/AAC** - MP4 atoms with iTunes freeform tags
- **FLAC/Ogg/Opus** - Vorbis comments
- **WMA** - ASF tags

### Tags Written

| Field | Standard Tag | Custom Tag |
|-------|-------------|------------|
| Title | ALBUM (book title) | - |
| Author | ARTIST, ALBUMARTIST | - |
| Year | DATE/TDRC | - |
| Series | - | SERIES |
| Series # | - | SERIESNUMBER |
| Narrator | - | NARRATOR |
| Audible Region URL | - | WWWAUDIOFILE |
| Edition | - | EDITION |
| Variant | - | VARIANT |

`WWWAUDIOFILE` holds the per-book Audible product URL (e.g. `https://www.audible.com/pd/B001180MB2`), built from the audio-detected language so downstream tools (beets-audible, etc.) pick the correct marketplace per book instead of relying on one global region setting.

### Backup Files

When "Backup Tags" is enabled, original tags are saved to `.library-manager.tags.json` in each book folder before any modifications. This allows manual recovery if needed.

## Rate Limits

| Provider | Limits |
|----------|--------|
| Gemini | Provider/account limit varies; check Google AI Studio |
| OpenRouter | Provider/account/model terms vary |
| Ollama / local compatible API | Determined by the self-hosted server |

Library Manager defaults to 200 requests/hour and clamps the Settings value to 10–500 requests/hour. Provider-specific backoff and circuit breakers apply when a service returns rate-limit responses.

## Config Files

Settings are stored in:
- `config.json` - General settings
- `secrets.json` - API keys (gitignored)
- `library.db` - Database

For Docker, these are stored in the `/data` volume.

## Metadata corrections (unreleased)

Under **Settings → Integrations**, `receive_corrections` opts into Skaldleita
correction checks at startup and every 24 hours. It defaults to `false`.
`auto_apply_corrections` is a separate opt-in, also `false` by default, and only
has effect while receiving is enabled. A compatible deployed corrections feed
is required; an older server reporting feature unavailable is not an empty feed.

The dashboard links to the **Corrections** page when decisions await review.
Use **Check now** for a bounded background check; authentication and quota
cooldowns still apply. Review shows the reason, stored/proposed metadata,
conflicts, and decision receipts. Status filters show total counts;
**Older decisions** and **Newest decisions**
navigate bounded 100-decision pages so older pending reviews remain reachable.
Application changes the stored LM metadata
only: it does not rename folders, move media, or write tags. Use ordinary
organizer workflows separately for file changes. User locks, stale prior values,
and conflicting matches are protected; identity replacements require explicit
review. A missing or ambiguous canonical identity is not guessed from ASIN,
Chromaprint, a transfer receipt, or the old mixed book-ID field.
The initial client matches canonical numeric IDs only. Hash-only and opaque
SL-ID-only targets remain unmatched and reviewable; re-identification can add
canonical provenance to a legacy profile. Unsupported identity patches do not
silently apply their other fields.

Feed checkpoints advance only after durable page ingestion. Replayed immutable
events are deduplicated. If the backend reports a reset, review retained
decisions before confirming **Review feed restart**; this retains prior work
and begins a separate local feed generation. A malformed request or temporary
failure never silently clears the checkpoint. Metadata receipts are distinct
from filesystem transfer/Undo receipts; this page does not provide file Undo.

These screenshots show the unreleased beta.171 client with synthetic audiobooks
and the pinned backend contract fixture, not a production corrections rollout.

![Corrections opt-in settings](images/corrections-settings.png)
![Corrections review list](images/corrections-review.png)
![Older correction decisions remain reachable](images/corrections-pagination.png)
![Pending status filter with total count](images/corrections-filtered-review.png)
![Explicit identity correction review](images/corrections-identity-review.png)
![Applied metadata receipt](images/corrections-receipt.png)
![Conflicting correction remains blocked](images/corrections-conflict.png)

## Transfer receipts (beta.161 develop)

Apply-fix operations record a complete source inventory, destination handoff, and rollback inventory in SQLite. File entries include sizes, types, and SHA-256 hashes. The destination must match the source inventory before the database path/history/queue transaction commits. History shows a receipt badge and an inventory modal for operations with receipts; interrupted operations are verified on startup when recovery is possible. Receipts improve auditability but are not a substitute for filesystem or hardware backups.

![History transfer receipts](images/transfer-receipts-history.png)
![Committed transfer receipt](images/transfer-receipt-committed.png)
![Rollback transfer receipt](images/transfer-receipt-rollback.png)

## Verified pre-sort (beta.162 develop)

Verified Pre-sort is under **Settings → Library → Watch Folder** and is opt-in. It operates on direct children of `watch_folder` before normal watch ingestion. Pending plans reserve their sources so the ordinary watcher cannot consume half of a proposed handoff; a multipart group waits until every sibling part is settled.

`presort_auto_apply` is deliberately narrower than general auto-fix: it applies only high-confidence plans with every inventory item assigned. Medium-confidence bundles, shared companion files, symlinks, collisions, or incomplete fingerprint results always wait or remain blocked. The Pre-sort page shows the exact source/destination mapping and retained receipt.

![Pre-sort review](images/presort-review.png)
![Committed pre-sort receipt](images/presort-committed-receipt.png)
![Rolled-back pre-sort receipt](images/presort-rollback-receipt.png)
