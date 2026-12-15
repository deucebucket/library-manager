# Library Manager Wiki

**Smart Audiobook Library Organizer with Multi-Source Metadata & AI Verification**

Welcome! This wiki contains detailed documentation for Library Manager.

## Quick Links

- [[Installation]] - Get up and running
- [[Docker Setup]] - Docker/UnRaid/Synology guide
- [[Configuration]] - All settings explained
- [[How It Works]] - Understanding the metadata pipeline
- [[Troubleshooting]] - Common issues and fixes
- [[FAQ]] - Frequently asked questions
- [[Release and PR Workflow]] - Documentation, screenshot, and verification requirements

## What Is This?

Library Manager automatically fixes messy audiobook folder names using real book databases + AI verification.

**Before:**
```
├── Shards of Earth/Adrian Tchaikovsky/     # Swapped!
├── Boyett/The Hollow Man/                   # Missing first name
├── The Expanse 2019/Leviathan Wakes/       # Year in wrong place
└── Unknown/Mistborn Book 1/                 # No author
```

**After:**
```
├── Adrian Tchaikovsky/Shards of Earth/
├── Steven Boyett/The Hollow Man/
├── James S.A. Corey/Leviathan Wakes/
└── Brandon Sanderson/Mistborn/1 - The Final Empire/
```

## Features

- Multi-source metadata (Skaldleita/BookDB, Audnexus, OpenLibrary, Google Books, Hardcover)
- AI verification with Gemini, OpenRouter, Ollama, llama.cpp, or another OpenAI-compatible server
- Series grouping (Audiobookshelf-compatible)
- Smart narrator preservation
- Undo any fix and inspect transfer receipts in History
- Verified watch-folder pre-sort for multi-book splits, multipart folder merges, and redundant nesting
- Web dashboard

The develop branch currently reports beta.195: with no AI provider configured, folder-name database matches go to review instead of being discarded, and the rest go to Needs Attention with the reason. Since beta.194: a Skaldleita rate limit pauses audio identification until it clears instead of moving waiting books past it for good, and it polls each upload about 4 times instead of 10-19 and stops polling at a rate limit. Since beta.193, a Skaldleita guess parsed from the spoken intro with no catalog match is only proposed when the catalog confirms it and something independent backs its author, and `null`/`Unknown` values are dropped. Release beta.192 (2026-12-15) is on `main` and the `:latest` image. It is the first release since beta.157, and it restores Skaldleita audio identification for `:latest` users (Skaldleita refuses clients older than beta.168). Since beta.172: audio identification samples the first file of a multi-file book (it took a random chapter) and finds audio in `[bracketed]` folders; History Undo is a verified, receipted transfer like Apply, and an undo interrupted by a crash is finished or reversed at startup; rejecting a suggestion discards its identification; book language comes from the audio, never a matched edition's catalog language, and title guesses need evidence, your preferred language included; local Whisper detects the spoken language of an intro instead of assuming English, and Skaldleita's spoken-language result is double-checked unless it is scored; audio matches are no longer vetoed by placeholder folder names; narrator/title text that bled in from a spoken intro is trimmed; `Series/title` folders such as `The Witcher/…` are queued instead of passing as correct; Edit buttons work on titles with apostrophes; Library row actions in the All view target the row's own fix; and the voice-ID model is cached under the data folder. The loopback video organizer now uses one symlink-free, private-parent, inode-bound connection path for startup, apply, and verify; it creates or tightens the receipt ledger as mode 0600 before schema initialization, validates exact application/schema markers, and refuses substituted files, hard links, non-regular paths, or added SQLite objects. Exact Jellyfin 10.11 video-move verification scans only the configured destination library with a bounded exact-identity check instead of relying on a removed server-side provider filter. Skaldleita works without signup through a heavily per-IP-limited shared key, while signed client/version policy keeps blocked or outdated instances denied before either shared or personal key authorization. The #292/#298 pre-sort and beta.161 #300 apply-fix flows retain exact, hash-verified transfer and rollback receipts. These controls improve auditability but are not a substitute for filesystem or hardware backups.

![Verified pre-sort review](images/presort-review.png)

## Getting Help

- [GitHub Issues](https://github.com/deucebucket/library-manager/issues) - Bug reports
- [GitHub Discussions](https://github.com/deucebucket/library-manager/discussions) - Questions & ideas
