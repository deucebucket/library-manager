"""
Audio Tagging Module for Library Manager

Handles embedding audiobook metadata into audio files using mutagen.
Supports MP3, M4B/M4A/AAC, FLAC, Ogg/Opus, and WMA formats.
Creates sidecar JSON backups of original tags before modification.
"""

import json
import logging
from pathlib import Path
from typing import Dict, List, Optional, Any
from datetime import datetime

logger = logging.getLogger(__name__)

# Audio extensions we can potentially tag
TAGGABLE_EXTENSIONS = {'.m4b', '.mp3', '.m4a', '.flac', '.ogg', '.opus', '.wma', '.aac'}

# Sidecar backup filename
SIDECAR_FILENAME = '.library-manager.tags.json'


def collect_audio_files(target_path: Path) -> List[Path]:
    """
    Collect all taggable audio files from a path.
    If target_path is a file, returns [target_path] if it's audio.
    If target_path is a directory, walks it recursively.
    """
    target = Path(target_path)
    audio_files = []

    if target.is_file():
        if target.suffix.lower() in TAGGABLE_EXTENSIONS:
            audio_files.append(target)
    elif target.is_dir():
        for ext in TAGGABLE_EXTENSIONS:
            audio_files.extend(target.rglob(f'*{ext}'))
            # Also check uppercase
            audio_files.extend(target.rglob(f'*{ext.upper()}'))
    
    # Deduplicate (in case of case-insensitive filesystem)
    seen = set()
    unique_files = []
    for f in audio_files:
        resolved = f.resolve()
        if resolved not in seen:
            seen.add(resolved)
            unique_files.append(f)
    
    return sorted(unique_files)


def snapshot_tags(file_path: Path) -> Optional[Dict[str, Any]]:
    """
    Read existing tags from an audio file and return a JSON-safe representation.
    Skips binary data like cover art.
    Returns None if file cannot be read.
    """
    try:
        from mutagen import File
        from mutagen.mp3 import MP3
        from mutagen.mp4 import MP4
        from mutagen.flac import FLAC
        from mutagen.oggvorbis import OggVorbis
        from mutagen.oggopus import OggOpus
        from mutagen.asf import ASF

        audio = File(str(file_path))
        if audio is None:
            return None

        snapshot = {
            'file': str(file_path.name),
            'format': type(audio).__name__,
            'timestamp': datetime.now().isoformat(),
            'tags': {}
        }

        if isinstance(audio, MP3) and audio.tags:
            # ID3 tags - extract text values only
            for key, value in audio.tags.items():
                if hasattr(value, 'text'):
                    # Text frames (TIT2, TPE1, etc.)
                    snapshot['tags'][key] = [str(t) for t in value.text]
                elif key.startswith('TXXX:'):
                    # User-defined text frames
                    snapshot['tags'][key] = [str(t) for t in value.text] if hasattr(value, 'text') else str(value)
                # Skip binary frames like APIC (cover art)

        elif isinstance(audio, MP4) and audio.tags:
            # MP4/M4B/M4A tags
            for key, value in audio.tags.items():
                if key.startswith('covr'):
                    continue  # Skip cover art
                if isinstance(value, list):
                    snapshot['tags'][key] = [str(v) if not isinstance(v, bytes) else None for v in value]
                    snapshot['tags'][key] = [v for v in snapshot['tags'][key] if v is not None]
                else:
                    if not isinstance(value, bytes):
                        snapshot['tags'][key] = str(value)

        elif isinstance(audio, (FLAC, OggVorbis, OggOpus)) and audio.tags:
            # Vorbis comments
            for key, value in audio.tags.items():
                if key.lower() in ('metadata_block_picture', 'coverart'):
                    continue  # Skip cover art
                snapshot['tags'][key] = list(value) if isinstance(value, list) else [str(value)]

        elif isinstance(audio, ASF) and audio.tags:
            # WMA/ASF tags
            for key, value in audio.tags.items():
                if 'picture' in key.lower():
                    continue  # Skip pictures
                if hasattr(value, 'value'):
                    snapshot['tags'][key] = str(value.value)
                else:
                    snapshot['tags'][key] = str(value)

        return snapshot

    except Exception as e:
        logger.debug(f"Could not snapshot tags from {file_path}: {e}")
        return None


def write_sidecar_backup(folder: Path, snapshots: List[Dict[str, Any]]) -> bool:
    """
    Write/update a sidecar JSON backup file with tag snapshots.
    If the sidecar already exists, merge new snapshots (update by filename).
    Returns True on success.
    """
    sidecar_path = Path(folder) / SIDECAR_FILENAME

    existing_data = {'version': 1, 'created': datetime.now().isoformat(), 'files': {}}

    # Load existing sidecar if present
    if sidecar_path.exists():
        try:
            with open(sidecar_path, 'r', encoding='utf-8') as f:
                existing_data = json.load(f)
        except Exception as e:
            logger.warning(f"Could not read existing sidecar {sidecar_path}: {e}")

    # Update with new snapshots
    for snap in snapshots:
        if snap and 'file' in snap:
            filename = snap['file']
            # Keep the first backup (original), don't overwrite
            if filename not in existing_data.get('files', {}):
                existing_data.setdefault('files', {})[filename] = snap

    # Ensure updated timestamp
    existing_data['updated'] = datetime.now().isoformat()

    try:
        with open(sidecar_path, 'w', encoding='utf-8') as f:
            json.dump(existing_data, f, indent=2, ensure_ascii=False)
        logger.debug(f"Wrote sidecar backup to {sidecar_path}")
        return True
    except Exception as e:
        logger.error(f"Failed to write sidecar backup {sidecar_path}: {e}")
        return False


def embed_tags_mp3(file_path: Path, metadata: Dict[str, Any], overwrite: bool = True) -> bool:
    """Embed tags into MP3 file using ID3v2."""
    try:
        from mutagen.mp3 import MP3
        from mutagen.id3 import ID3, TIT2, TALB, TPE1, TPE2, TDRC, TXXX

        audio = MP3(str(file_path))

        # Create ID3 tag if none exists
        if audio.tags is None:
            audio.add_tags()

        tags = audio.tags

        # Standard tags
        tag_mapping = [
            ('title', TIT2, 'TIT2'),       # Track/chapter title -> book title for albums
            ('album', TALB, 'TALB'),       # Album -> book title
            ('artist', TPE1, 'TPE1'),      # Artist -> author
            ('albumartist', TPE2, 'TPE2'), # Album artist -> author
        ]

        for meta_key, frame_class, frame_id in tag_mapping:
            value = metadata.get(meta_key)
            if value:
                if overwrite or frame_id not in tags:
                    tags[frame_id] = frame_class(encoding=3, text=[str(value)])

        # Year
        year = metadata.get('year')
        if year:
            if overwrite or 'TDRC' not in tags:
                tags['TDRC'] = TDRC(encoding=3, text=[str(year)])

        # Custom tags via TXXX frames
        custom_tags = [
            ('series', 'SERIES'),
            ('series_num', 'SERIESNUMBER'),
            ('narrator', 'NARRATOR'),
            ('narrator_id', 'NARRATORID'),
            ('audible_url', 'WWWAUDIOFILE'),
            ('edition', 'EDITION'),
            ('variant', 'VARIANT'),
            ('book_id', 'BOOKID'),
            ('audio_fingerprint', 'AUDIOFINGERPRINT'),
            ('version_id', 'VERSIONID'),
            ('libman_processed', 'LIBMANPROCESSED'),
        ]

        for meta_key, txxx_desc in custom_tags:
            value = metadata.get(meta_key)
            if value:
                txxx_key = f'TXXX:{txxx_desc}'
                if overwrite or txxx_key not in tags:
                    tags[txxx_key] = TXXX(encoding=3, desc=txxx_desc, text=[str(value)])

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to embed MP3 tags in {file_path}: {e}")
        return False


def embed_tags_mp4(file_path: Path, metadata: Dict[str, Any], overwrite: bool = True) -> bool:
    """Embed tags into MP4/M4B/M4A/AAC file."""
    try:
        from mutagen.mp4 import MP4

        audio = MP4(str(file_path))

        if audio.tags is None:
            audio.add_tags()

        tags = audio.tags

        # Standard MP4 tags
        standard_tags = [
            ('title', '\xa9nam'),      # Title
            ('album', '\xa9alb'),      # Album
            ('artist', '\xa9ART'),     # Artist
            ('albumartist', 'aART'),   # Album artist
        ]

        for meta_key, mp4_key in standard_tags:
            value = metadata.get(meta_key)
            if value:
                if overwrite or mp4_key not in tags:
                    tags[mp4_key] = [str(value)]

        # Year
        year = metadata.get('year')
        if year:
            if overwrite or '\xa9day' not in tags:
                tags['\xa9day'] = [str(year)]

        # Custom tags via freeform atoms (iTunes style)
        custom_tags = [
            ('series', 'SERIES'),
            ('series_num', 'SERIESNUMBER'),
            ('narrator', 'NARRATOR'),
            ('narrator_id', 'NARRATORID'),
            ('audible_url', 'WWWAUDIOFILE'),
            ('edition', 'EDITION'),
            ('variant', 'VARIANT'),
            ('book_id', 'BOOKID'),
            ('audio_fingerprint', 'AUDIOFINGERPRINT'),
            ('version_id', 'VERSIONID'),
            ('libman_processed', 'LIBMANPROCESSED'),
        ]

        for meta_key, tag_name in custom_tags:
            value = metadata.get(meta_key)
            if value:
                # Use ----:com.apple.iTunes:TAGNAME format
                freeform_key = f'----:com.apple.iTunes:{tag_name}'
                if overwrite or freeform_key not in tags:
                    # MP4FreeForm expects bytes
                    tags[freeform_key] = [str(value).encode('utf-8')]

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to embed MP4 tags in {file_path}: {e}")
        return False


def embed_tags_vorbis(file_path: Path, metadata: Dict[str, Any], overwrite: bool = True) -> bool:
    """Embed tags into FLAC/Ogg/Opus files using Vorbis comments."""
    try:
        from mutagen import File

        audio = File(str(file_path))
        if audio is None:
            return False

        if audio.tags is None:
            # Different file types have different ways to add tags
            if hasattr(audio, 'add_tags'):
                audio.add_tags()
            else:
                return False

        tags = audio.tags

        # Standard Vorbis comments (uppercase by convention)
        standard_tags = [
            ('title', 'TITLE'),
            ('album', 'ALBUM'),
            ('artist', 'ARTIST'),
            ('albumartist', 'ALBUMARTIST'),
            ('year', 'DATE'),
        ]

        for meta_key, vorbis_key in standard_tags:
            value = metadata.get(meta_key)
            if value:
                if overwrite or vorbis_key not in tags:
                    tags[vorbis_key] = [str(value)]

        # Custom tags (Vorbis comments are flexible)
        custom_tags = [
            ('series', 'SERIES'),
            ('series_num', 'SERIESNUMBER'),
            ('narrator', 'NARRATOR'),
            ('narrator_id', 'NARRATORID'),
            ('audible_url', 'WWWAUDIOFILE'),
            ('edition', 'EDITION'),
            ('variant', 'VARIANT'),
            ('book_id', 'BOOKID'),
            ('audio_fingerprint', 'AUDIOFINGERPRINT'),
            ('version_id', 'VERSIONID'),
            ('libman_processed', 'LIBMANPROCESSED'),
        ]

        for meta_key, vorbis_key in custom_tags:
            value = metadata.get(meta_key)
            if value:
                if overwrite or vorbis_key not in tags:
                    tags[vorbis_key] = [str(value)]

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to embed Vorbis tags in {file_path}: {e}")
        return False


def embed_tags_asf(file_path: Path, metadata: Dict[str, Any], overwrite: bool = True) -> bool:
    """Embed tags into WMA/ASF files."""
    try:
        from mutagen.asf import ASF

        audio = ASF(str(file_path))

        if audio.tags is None:
            audio.add_tags()

        tags = audio.tags

        # Standard ASF tags
        standard_tags = [
            ('title', 'Title'),
            ('album', 'WM/AlbumTitle'),
            ('artist', 'Author'),
            ('albumartist', 'WM/AlbumArtist'),
            ('year', 'WM/Year'),
        ]

        for meta_key, asf_key in standard_tags:
            value = metadata.get(meta_key)
            if value:
                if overwrite or asf_key not in tags:
                    tags[asf_key] = [str(value)]

        # Custom tags
        custom_tags = [
            ('series', 'WM/Series'),
            ('series_num', 'WM/SeriesNumber'),
            ('narrator', 'WM/Narrator'),
            ('narrator_id', 'WM/NarratorId'),
            ('audible_url', 'WM/WWWAudioFile'),
            ('edition', 'WM/Edition'),
            ('variant', 'WM/Variant'),
            ('book_id', 'WM/BookId'),
            ('audio_fingerprint', 'WM/AudioFingerprint'),
            ('version_id', 'WM/VersionId'),
            ('libman_processed', 'WM/LibmanProcessed'),
        ]

        for meta_key, asf_key in custom_tags:
            value = metadata.get(meta_key)
            if value:
                if overwrite or asf_key not in tags:
                    tags[asf_key] = [str(value)]

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to embed ASF tags in {file_path}: {e}")
        return False


def embed_tags(file_path: Path, metadata: Dict[str, Any], overwrite: bool = True) -> bool:
    """
    Embed metadata tags into an audio file.
    Dispatches to format-specific handler based on file extension.

    Args:
        file_path: Path to the audio file
        metadata: Dict with keys: title, album, artist, albumartist, year,
                  series, series_num, narrator, edition, variant
        overwrite: If True, overwrite existing managed fields. If False, only fill missing.

    Returns:
        True if successful, False otherwise.
    """
    file_path = Path(file_path)

    # CRITICAL: Never modify symlinked files - they point to source libraries!
    # This prevents corrupting original audiobook files when processing test/staging libraries.
    if file_path.is_symlink():
        logger.warning(f"Skipping tag embed for symlink (protects source): {file_path}")
        return False

    ext = file_path.suffix.lower()

    if ext == '.mp3':
        return embed_tags_mp3(file_path, metadata, overwrite)
    elif ext in ('.m4b', '.m4a', '.aac'):
        return embed_tags_mp4(file_path, metadata, overwrite)
    elif ext in ('.flac', '.ogg', '.opus'):
        return embed_tags_vorbis(file_path, metadata, overwrite)
    elif ext == '.wma':
        return embed_tags_asf(file_path, metadata, overwrite)
    else:
        logger.debug(f"Unsupported format for tagging: {ext}")
        return False


def build_metadata_for_embedding(
    author: str,
    title: str,
    series: Optional[str] = None,
    series_num: Optional[str] = None,
    narrator: Optional[str] = None,
    narrator_id: Optional[str] = None,
    audible_url: Optional[str] = None,
    year: Optional[str] = None,
    edition: Optional[str] = None,
    variant: Optional[str] = None,
    book_id: Optional[str] = None,
    audio_fingerprint: Optional[str] = None,
    version_id: Optional[str] = None,
    libman_processed: Optional[str] = None
) -> Dict[str, Any]:
    """
    Build a metadata dict suitable for embed_tags() from book info.
    Maps audiobook concepts to standard audio tag fields.

    Extended fields for tracking:
    - narrator_id: Unique narrator identifier (Audnexus ASIN, internal ID, etc.)
    - book_id: Book identifier (ISBN, ASIN, internal ID)
    - audible_url: Audible URL for this book
    - audio_fingerprint: Audio fingerprint hash (AcoustID, Chromaprint)
    - version_id: Unique version identifier for this specific recording
    - libman_processed: Timestamp when Library Manager processed this file
    """
    metadata = {
        'title': title,          # Track title (for single-file books) / Album title
        'album': title,          # Album = book title
        'artist': author,        # Artist = author (for compatibility)
        'albumartist': author,   # Album artist = author (more accurate for audiobooks)
    }

    if year:
        metadata['year'] = str(year)
    if series:
        metadata['series'] = series
    if series_num:
        metadata['series_num'] = str(series_num)
    if narrator:
        metadata['narrator'] = narrator
    if narrator_id:
        metadata['narrator_id'] = narrator_id
    if audible_url:
        metadata['audible_url'] = audible_url
    if edition:
        metadata['edition'] = edition
    if variant:
        metadata['variant'] = variant
    if book_id:
        metadata['book_id'] = book_id
    if audio_fingerprint:
        metadata['audio_fingerprint'] = audio_fingerprint
    if version_id:
        metadata['version_id'] = version_id
    if libman_processed:
        metadata['libman_processed'] = libman_processed

    return metadata


def restore_tags_mp3(file_path: Path, tags_snapshot: Dict[str, Any]) -> bool:
    """Restore MP3 tags from a snapshot."""
    try:
        from mutagen.mp3 import MP3
        from mutagen.id3 import ID3, TIT2, TALB, TPE1, TPE2, TDRC, TXXX

        audio = MP3(str(file_path))
        if audio.tags is None:
            audio.add_tags()

        tags = audio.tags
        snapshot_tags = tags_snapshot.get('tags', {})

        # Clear managed tags first, then restore from snapshot
        managed_frames = ['TIT2', 'TALB', 'TPE1', 'TPE2', 'TDRC']
        custom_descs = ['SERIES', 'SERIESNUMBER', 'NARRATOR', 'NARRATORID', 'WWWAUDIOFILE', 'EDITION', 'VARIANT']

        # Remove our managed tags
        for frame_id in managed_frames:
            if frame_id in tags:
                del tags[frame_id]
        for desc in custom_descs:
            txxx_key = f'TXXX:{desc}'
            if txxx_key in tags:
                del tags[txxx_key]

        # Restore from snapshot
        for key, value in snapshot_tags.items():
            if key in managed_frames:
                # Standard frame
                text_list = value if isinstance(value, list) else [value]
                if key == 'TIT2':
                    tags[key] = TIT2(encoding=3, text=text_list)
                elif key == 'TALB':
                    tags[key] = TALB(encoding=3, text=text_list)
                elif key == 'TPE1':
                    tags[key] = TPE1(encoding=3, text=text_list)
                elif key == 'TPE2':
                    tags[key] = TPE2(encoding=3, text=text_list)
                elif key == 'TDRC':
                    tags[key] = TDRC(encoding=3, text=text_list)
            elif key.startswith('TXXX:'):
                # User-defined text frame
                desc = key.split(':', 1)[1] if ':' in key else key
                text_list = value if isinstance(value, list) else [value]
                tags[key] = TXXX(encoding=3, desc=desc, text=text_list)

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to restore MP3 tags in {file_path}: {e}")
        return False


def restore_tags_mp4(file_path: Path, tags_snapshot: Dict[str, Any]) -> bool:
    """Restore MP4/M4B tags from a snapshot."""
    try:
        from mutagen.mp4 import MP4

        audio = MP4(str(file_path))
        if audio.tags is None:
            audio.add_tags()

        tags = audio.tags
        snapshot_tags = tags_snapshot.get('tags', {})

        # Standard and custom tag keys we manage
        managed_keys = ['\xa9nam', '\xa9alb', '\xa9ART', 'aART', '\xa9day']
        custom_keys = [f'----:com.apple.iTunes:{name}' for name in
                       ['SERIES', 'SERIESNUMBER', 'NARRATOR', 'NARRATORID', 'WWWAUDIOFILE',
                        'EDITION', 'VARIANT']]

        # Remove our managed tags
        for key in managed_keys + custom_keys:
            if key in tags:
                del tags[key]

        # Restore from snapshot
        for key, value in snapshot_tags.items():
            if key in managed_keys:
                tags[key] = value if isinstance(value, list) else [value]
            elif key.startswith('----:'):
                # Freeform tags need bytes
                if isinstance(value, list):
                    tags[key] = [v.encode('utf-8') if isinstance(v, str) else v for v in value]
                else:
                    tags[key] = [value.encode('utf-8') if isinstance(value, str) else value]

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to restore MP4 tags in {file_path}: {e}")
        return False


def restore_tags_vorbis(file_path: Path, tags_snapshot: Dict[str, Any]) -> bool:
    """Restore Vorbis comment tags from a snapshot."""
    try:
        from mutagen import File

        audio = File(str(file_path))
        if audio is None:
            return False

        if audio.tags is None:
            if hasattr(audio, 'add_tags'):
                audio.add_tags()
            else:
                return False

        tags = audio.tags
        snapshot_tags = tags_snapshot.get('tags', {})

        # Keys we manage
        managed_keys = ['TITLE', 'ALBUM', 'ARTIST', 'ALBUMARTIST', 'DATE',
                        'SERIES', 'SERIESNUMBER', 'NARRATOR', 'NARRATORID', 'WWWAUDIOFILE',
                        'EDITION', 'VARIANT']

        # Remove our managed tags (case-insensitive check)
        keys_to_remove = []
        for key in tags.keys():
            if key.upper() in managed_keys:
                keys_to_remove.append(key)
        for key in keys_to_remove:
            del tags[key]

        # Restore from snapshot
        for key, value in snapshot_tags.items():
            if key.upper() in managed_keys:
                tags[key] = value if isinstance(value, list) else [value]

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to restore Vorbis tags in {file_path}: {e}")
        return False


def restore_tags_asf(file_path: Path, tags_snapshot: Dict[str, Any]) -> bool:
    """Restore WMA/ASF tags from a snapshot."""
    try:
        from mutagen.asf import ASF

        audio = ASF(str(file_path))
        if audio.tags is None:
            audio.add_tags()

        tags = audio.tags
        snapshot_tags = tags_snapshot.get('tags', {})

        # Keys we manage
        managed_keys = ['Title', 'WM/AlbumTitle', 'Author', 'WM/AlbumArtist', 'WM/Year',
                        'WM/Series', 'WM/SeriesNumber', 'WM/Narrator', 'WM/NarratorId',
                        'WM/WWWAudioFile', 'WM/Edition', 'WM/Variant']

        # Remove our managed tags
        for key in managed_keys:
            if key in tags:
                del tags[key]

        # Restore from snapshot
        for key, value in snapshot_tags.items():
            if key in managed_keys:
                tags[key] = [value] if not isinstance(value, list) else value

        audio.save()
        return True

    except Exception as e:
        logger.error(f"Failed to restore ASF tags in {file_path}: {e}")
        return False


def restore_tags(file_path: Path, tags_snapshot: Dict[str, Any]) -> bool:
    """
    Restore tags to an audio file from a snapshot.
    Dispatches to format-specific handler based on file extension.
    """
    file_path = Path(file_path)
    ext = file_path.suffix.lower()

    if ext == '.mp3':
        return restore_tags_mp3(file_path, tags_snapshot)
    elif ext in ('.m4b', '.m4a', '.aac'):
        return restore_tags_mp4(file_path, tags_snapshot)
    elif ext in ('.flac', '.ogg', '.opus'):
        return restore_tags_vorbis(file_path, tags_snapshot)
    elif ext == '.wma':
        return restore_tags_asf(file_path, tags_snapshot)
    else:
        logger.debug(f"Unsupported format for tag restoration: {ext}")
        return False


def restore_tags_from_sidecar(
    target_path: Path,
    delete_sidecar_on_success: bool = False
) -> Dict[str, Any]:
    """
    Restore original tags to audio files from sidecar backup.
    
    Args:
        target_path: File or folder path containing audio files
        delete_sidecar_on_success: If True, delete the sidecar after successful restore
    
    Returns:
        Dict with 'success': bool, 'files_restored': int, 'files_failed': int,
        'sidecar_deleted': bool, 'error': str (if any)
    """
    target = Path(target_path)
    result = {
        'success': False,
        'files_restored': 0,
        'files_failed': 0,
        'files_skipped': 0,
        'sidecar_deleted': False,
        'errors': []
    }

    try:
        # Determine where sidecar should be
        if target.is_file():
            sidecar_folder = target.parent
            audio_files = [target] if target.suffix.lower() in TAGGABLE_EXTENSIONS else []
        else:
            sidecar_folder = target
            audio_files = collect_audio_files(target)

        sidecar_path = sidecar_folder / SIDECAR_FILENAME

        # Check if sidecar exists
        if not sidecar_path.exists():
            result['error'] = f"No sidecar backup found at {sidecar_path}"
            result['no_sidecar'] = True
            logger.debug(result['error'])
            # Not a failure - just nothing to restore
            result['success'] = True
            return result

        # Load sidecar data
        try:
            with open(sidecar_path, 'r', encoding='utf-8') as f:
                sidecar_data = json.load(f)
        except Exception as e:
            result['error'] = f"Failed to read sidecar backup: {e}"
            return result

        files_data = sidecar_data.get('files', {})
        if not files_data:
            result['error'] = "Sidecar backup contains no file data"
            result['success'] = True  # Empty but valid
            return result

        # Restore tags for each audio file
        for audio_file in audio_files:
            filename = audio_file.name
            
            if filename not in files_data:
                result['files_skipped'] += 1
                logger.debug(f"No backup data for {filename}, skipping")
                continue

            tags_snapshot = files_data[filename]
            
            try:
                if restore_tags(audio_file, tags_snapshot):
                    result['files_restored'] += 1
                    logger.info(f"Restored tags for {filename}")
                else:
                    result['files_failed'] += 1
                    result['errors'].append(f"Failed to restore: {filename}")
            except Exception as e:
                result['files_failed'] += 1
                result['errors'].append(f"{filename}: {str(e)}")

        # Delete sidecar if requested and restoration was successful
        if delete_sidecar_on_success and result['files_failed'] == 0 and result['files_restored'] > 0:
            try:
                sidecar_path.unlink()
                result['sidecar_deleted'] = True
                logger.info(f"Deleted sidecar backup: {sidecar_path}")
            except Exception as e:
                result['errors'].append(f"Could not delete sidecar: {e}")

        result['success'] = result['files_failed'] == 0

    except Exception as e:
        result['error'] = str(e)
        logger.error(f"Error restoring tags from sidecar at {target_path}: {e}")

    return result


def embed_tags_for_path(
    target_path: Path,
    metadata: Dict[str, Any],
    create_backup: bool = True,
    overwrite: bool = True
) -> Dict[str, Any]:
    """
    High-level function to embed tags into all audio files at a path.
    Creates sidecar backup before modifying if requested.
    
    Args:
        target_path: File or folder path
        metadata: Dict with book metadata (author, title, series, etc.)
        create_backup: Whether to create/update sidecar backup
        overwrite: Whether to overwrite existing managed fields
    
    Returns:
        Dict with 'success': bool, 'files_processed': int, 'files_failed': int, 
        'error': str (if any critical error)
    """
    target = Path(target_path)
    result = {
        'success': True,
        'files_processed': 0,
        'files_failed': 0,
        'errors': []
    }

    try:
        # Collect audio files
        audio_files = collect_audio_files(target)
        if not audio_files:
            logger.debug(f"No audio files found at {target}")
            return result

        # Determine backup folder (parent of file, or the folder itself)
        backup_folder = target if target.is_dir() else target.parent

        # Create backups before modifying
        if create_backup:
            snapshots = []
            for f in audio_files:
                snap = snapshot_tags(f)
                if snap:
                    snapshots.append(snap)
            
            if snapshots:
                write_sidecar_backup(backup_folder, snapshots)

        # Embed tags
        for audio_file in audio_files:
            try:
                success = embed_tags(audio_file, metadata, overwrite)
                if success:
                    result['files_processed'] += 1
                else:
                    result['files_failed'] += 1
                    result['errors'].append(f"Failed to tag: {audio_file.name}")
            except Exception as e:
                result['files_failed'] += 1
                result['errors'].append(f"{audio_file.name}: {str(e)}")

        # Overall success if any files were processed
        result['success'] = result['files_processed'] > 0 or (len(audio_files) == 0)

    except Exception as e:
        result['success'] = False
        result['error'] = str(e)
        logger.error(f"Error embedding tags at {target_path}: {e}")

    return result
