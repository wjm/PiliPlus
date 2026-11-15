#!/usr/bin/env python3
"""This fork's changes to upstream PiliPlus's pubspec.yaml, applied mechanically.

Every media-kit package comes from <owner>/media-kit, which carries media_kit_stream and
NativePlayer.addStreamProtocol (multi-thread download), and media_kit_stream is a
dependency. Applying this to upstream's pubspec.yaml gives this fork's, so a merge
conflict in it can be resolved by taking upstream's file and applying it again; any
other change made to pubspec.yaml in this fork would be lost then.

  fork_pubspec.py apply <pubspec.yaml> <owner>     rewrite the file in place
  fork_pubspec.py sources <pubspec.yaml> <owner>   "<url> <ref>" of every other media-kit
                                                   fork the file uses, one per line
  fork_pubspec.py packages <pubspec.yaml> <owner>  the packages taken from <owner>/media-kit
  fork_pubspec.py unlock <pubspec.lock> <owner>    drop those packages from the lock, so that
                                                   `flutter pub get` pins them to the fork's
                                                   current commit (`pub upgrade <packages>`
                                                   may keep the old pin)
"""

import re
import sys

URL = re.compile(r'(url:\s*)(https://github\.com/([^/\s]+)/media-kit(?:\.git)?)')
GIT_BLOCK = re.compile(
    r'^  (\w+):\n'
    r'    git:\n'
    r'      url:\s*(https://github\.com/([^/\s]+)/media-kit(?:\.git)?)\s*\n'
    r'(?:      path:.*\n)?'
    r'      ref:\s*(\S+)',
    re.M,
)


def fork_url(owner: str) -> str:
    return f'https://github.com/{owner}/media-kit.git'


def apply(text: str, owner: str) -> str:
    text = URL.sub(lambda m: m.group(1) + fork_url(owner), text)
    if not re.search(r'^  media_kit_stream:', text, re.M):
        anchor = re.search(r'^  media_kit_video: \S.*\n', text, re.M)
        if not anchor:
            sys.exit('pubspec.yaml: no "media_kit_video: <version>" dependency '
                     'to add media_kit_stream after')
        block = (
            '  media_kit_stream:\n'
            '    git:\n'
            f'      url: {fork_url(owner)}\n'
            '      path: media_kit_stream\n'
            '      ref: native\n'
        )
        text = text[:anchor.end()] + block + text[anchor.end():]
    return text


def sources(text: str, owner: str) -> list[str]:
    pairs = {
        (m.group(2), m.group(4))
        for m in GIT_BLOCK.finditer(text)
        if m.group(3).lower() != owner.lower()
    }
    return [f'{url} {ref}' for url, ref in sorted(pairs)]


def packages(text: str, owner: str) -> list[str]:
    return sorted({
        m.group(1)
        for m in GIT_BLOCK.finditer(text)
        if m.group(3).lower() == owner.lower()
    })


LOCK_ENTRY = re.compile(r'^  [a-z0-9_]+:\n(?:    .*\n)+', re.M)


def unlock(text: str, owner: str) -> str:
    return LOCK_ENTRY.sub(
        lambda m: '' if fork_url(owner) in m.group(0) else m.group(0), text)


def main() -> None:
    if len(sys.argv) != 4 or sys.argv[1] not in ('apply', 'sources', 'packages', 'unlock'):
        sys.exit(__doc__)
    command, path, owner = sys.argv[1:]
    with open(path, encoding='utf-8') as f:
        text = f.read()
    if command == 'apply':
        with open(path, 'w', encoding='utf-8') as f:
            f.write(apply(text, owner))
    elif command == 'unlock':
        with open(path, 'w', encoding='utf-8') as f:
            f.write(unlock(text, owner))
    elif command == 'sources':
        print('\n'.join(sources(text, owner)))
    else:
        print('\n'.join(packages(text, owner)))


if __name__ == '__main__':
    main()
