#!/usr/bin/env python3
"""Issue #333: the voice model lives under DATA_DIR, not ~/.cache.

- default location is DATA_DIR/models; LM_MODEL_CACHE overrides it
- a model already in the legacy ~/.cache location is moved over once
- downloads go to a .part file and only a complete file is kept
"""
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from library_manager.utils import voice_embedding as ve  # noqa: E402

passed = 0
failed = 0
BIG = b'x' * 2_000_000


def check(name, cond, details=""):
    global passed, failed
    if cond:
        passed += 1
        print(f"  PASS {name}")
    else:
        failed += 1
        print(f"  FAIL {name} {details}")


def fake_download(content):
    def _retrieve(url, filename):
        Path(filename).write_bytes(content)
        return filename, None
    return _retrieve


def env(tmp, **extra):
    values = {'HOME': str(tmp / 'home')}
    values.update(extra)
    return patch.dict(os.environ, values)


with tempfile.TemporaryDirectory() as raw:
    tmp = Path(raw)
    data_dir = tmp / 'data'

    print("\n--- default location is DATA_DIR/models ---")
    with env(tmp), patch.object(ve, 'DATA_DIR', data_dir), \
            patch('urllib.request.urlretrieve', side_effect=fake_download(BIG)):
        path = ve._get_model_path()
    check("model stored under DATA_DIR/models", path == data_dir / 'models' / ve.MODEL_FILENAME, f"got {path}")
    check("nothing written to ~/.cache", not (tmp / 'home' / '.cache').exists())
    check("no .part file left", not list((data_dir / 'models').glob('*.part')))

    print("\n--- LM_MODEL_CACHE overrides ---")
    custom = tmp / 'custom-models'
    with env(tmp, LM_MODEL_CACHE=str(custom)), patch.object(ve, 'DATA_DIR', data_dir), \
            patch('urllib.request.urlretrieve', side_effect=fake_download(BIG)):
        path = ve._get_model_path()
    check("LM_MODEL_CACHE honoured", path == custom / ve.MODEL_FILENAME, f"got {path}")

    print("\n--- legacy cache is moved, not re-downloaded ---")
    legacy = tmp / 'home' / '.cache' / 'library-manager' / 'models' / ve.MODEL_FILENAME
    legacy.parent.mkdir(parents=True)
    legacy.write_bytes(BIG)
    data2 = tmp / 'data2'
    with env(tmp), patch.object(ve, 'DATA_DIR', data2), \
            patch('urllib.request.urlretrieve', side_effect=AssertionError('should not download')):
        path = ve._get_model_path()
    check("legacy model moved into DATA_DIR", path == data2 / 'models' / ve.MODEL_FILENAME and path.exists(), f"got {path}")
    check("legacy copy removed", not legacy.exists())

    print("\n--- interrupted download is not kept ---")
    data3 = tmp / 'data3'

    def broken(url, filename):
        Path(filename).write_bytes(BIG[:1_500_000])
        raise OSError('connection reset')
    with env(tmp), patch.object(ve, 'DATA_DIR', data3), patch('urllib.request.urlretrieve', side_effect=broken):
        path = ve._get_model_path()
    check("failed download returns None", path is None, f"got {path}")
    check("no truncated model at the final path", not (data3 / 'models' / ve.MODEL_FILENAME).exists())
    check("partial file cleaned up", not list((data3 / 'models').glob('*.part')))

print(f"\nRESULTS: {passed} passed, {failed} failed")
sys.exit(1 if failed else 0)
