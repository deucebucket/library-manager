#!/usr/bin/env python3
"""Issue #350: identification must sample a book's opening file.

Layer 1 used Path.glob()[0] (directory order, effectively random), so a
multi-file book sent a random chapter to Skaldleita. get_first_audio_file()
used glob.glob(), which finds nothing in a folder named with [brackets].
Folders are created with files in shuffled order, so directory order can't
accidentally match the right answer.
"""
import os
import random
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..'))

from library_manager.pipeline.layer_audio_id import pick_intro_audio_file  # noqa: E402
from library_manager.utils.audio import get_first_audio_file, natural_sort_key  # noqa: E402

passed = failed = 0


def check(name, cond, detail=''):
    global passed, failed
    if cond:
        passed += 1
        print(f'  PASS {name}')
    else:
        failed += 1
        print(f'  FAIL {name} {detail}')


def make(folder, names, seed=0):
    folder.mkdir(parents=True, exist_ok=True)
    order = list(names)
    random.Random(seed).shuffle(order)
    for n in order:
        (folder / n).write_bytes(b'\xff\xfb' + n.encode())
    return folder


root = Path(tempfile.mkdtemp(prefix='lm-350-'))
try:
    print('natural sort')
    check('Part 2 before Part 10', sorted(['Part 10.mp3', 'Part 2.mp3', 'Part 1.mp3'],
                                          key=natural_sort_key) == ['Part 1.mp3', 'Part 2.mp3', 'Part 10.mp3'])

    print('multi-file books pick the opening, whatever the directory order')
    for seed in range(8):
        parts = make(root / f'parts{seed}', [f'Part {i}.mp3' for i in range(1, 68)], seed)
        got = pick_intro_audio_file(parts)
        check(f'Part 1 of 67 (seed {seed})', got and got.name == 'Part 1.mp3', f'got {got}')
    tracks = make(root / 'tracks', [f'track{i:02d}.mp3' for i in range(1, 12)], 3)
    check('track01 of 11', pick_intro_audio_file(tracks).name == 'track01.mp3')
    zeros = make(root / 'zeros', [f'{i:03d}.mp3' for i in range(1, 40)], 4)
    check('001 of 39', pick_intro_audio_file(zeros).name == '001.mp3')
    chapters = make(root / 'chapters', ['01 - Intro.mp3', '02 - Finn.mp3', '03 - About the Author.mp3'], 5)
    check('"01 - Intro" of a Scribd-style book', pick_intro_audio_file(chapters).name == '01 - Intro.mp3')

    print('extension preference and case')
    mixed = make(root / 'mixed', ['sample-a.mp3', 'sample-b.mp3', 'The Book.m4b'], 6)
    check('single .m4b preferred over loose .mp3', pick_intro_audio_file(mixed).name == 'The Book.m4b')
    caps = make(root / 'caps', ['Chapter 02.Mp3', 'Chapter 01.Mp3', 'cover.jpg', 'notes.txt'], 7)
    check('".Mp3" files are found', (pick_intro_audio_file(caps) or Path('')).name == 'Chapter 01.Mp3')

    print('bracketed folder names (glob patterns)')
    for name in ['[audiobookbay].Odd.Thomas.Dean.Koontz.M4B', 'The Year of Less (2019) [Ungekürzt]',
                 'Fredrik Backman - Anxious People (2008) [sbREBb]']:
        folder = make(root / name, ['Part 2.mp3', 'Part 1.mp3', 'Part 10.mp3'], 8)
        first = get_first_audio_file(str(folder))
        check(f'get_first_audio_file finds audio in {name!r}',
              first is not None and os.path.basename(first) == 'Part 1.mp3', f'got {first}')
        got = pick_intro_audio_file(folder)
        check(f'layer 1 picks Part 1 in {name!r}', got is not None and got.name == 'Part 1.mp3', f'got {got}')

    print('no audio / not a folder')
    empty = make(root / 'ebook only', ['book.epub', 'cover.jpg'], 9)
    check('folder without audio -> None', pick_intro_audio_file(empty) is None)
    check('get_first_audio_file without audio -> None', get_first_audio_file(str(empty)) is None)
    loose = root / 'loose.m4b'
    loose.write_bytes(b'x')
    check('file path (loose book) -> None, as before', pick_intro_audio_file(loose) is None)
    check('missing folder -> None', pick_intro_audio_file(root / 'gone') is None)
    check('get_first_audio_file on missing folder -> None', get_first_audio_file(str(root / 'gone')) is None)
finally:
    shutil.rmtree(root, ignore_errors=True)

print(f'\nRESULTS: {passed} passed, {failed} failed')
sys.exit(1 if failed else 0)
