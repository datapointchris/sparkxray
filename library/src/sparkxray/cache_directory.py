"""Where sparkxray keeps what it downloads, decodes and builds, how an entry is written whole, and when a superseded one goes."""

from __future__ import annotations

import contextlib
import importlib.metadata
import os
import secrets
import shutil
import time
from collections.abc import Iterator
from pathlib import Path

# An entry for an older version of a file stays this long after its last use, because a log opened
# before the file changed still reads it.
SUPERSEDED_KEPT_SECONDS = 24 * 60 * 60
# What a write in progress names its file or directory: `<entry>.part-<pid>-<token>`, renamed into place when done.
PARTIAL_MARK = '.part-'


def cache_root(cache_dir: str | os.PathLike[str] | None = None) -> Path:
    """The cache directory: `cache_dir` when given, else `$XDG_CACHE_HOME/sparkxray`, else `~/.cache/sparkxray`.

    A relative `XDG_CACHE_HOME` is ignored, as the XDG base directory specification requires.
    """
    if cache_dir is not None:
        return Path(cache_dir).expanduser().resolve()
    xdg = os.environ.get('XDG_CACHE_HOME', '')
    base = Path(xdg) if xdg and Path(xdg).is_absolute() else Path.home() / '.cache'
    return base / 'sparkxray'


def keep_owner_only(root: Path) -> None:
    """Create the default cache root readable by its owner alone, and narrow an existing one to that.

    The cache holds copies of event logs and S3 objects that their source keeps private. A root
    only its owner can enter keeps every entry beneath it private too, whatever the umask gave them.
    """
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    root.chmod(0o700)


def installed_version() -> str:
    """The installed sparkxray version, which every key for what sparkxray decodes or builds holds.

    Every change to what a decoder or a build writes ships in a new release. So an upgrade writes
    each entry afresh, and no constant has to be bumped by hand.
    """
    try:
        return importlib.metadata.version('sparkxray')
    except importlib.metadata.PackageNotFoundError:
        return 'unknown'


def used(path: Path) -> None:
    """Mark a cache entry as just used, so `remove_superseded` keeps it."""
    os.utime(path)


@contextlib.contextmanager
def written_whole(path: Path) -> Iterator[Path]:
    """A partial file beside `path` to write, which replaces `path` when the block ends and is removed when the block fails.

    `path`'s directory must exist. The partial's name is unique, so two writers of one path never share a file.
    """
    partial = _partial(path)
    try:
        yield partial
        partial.replace(path)
    finally:
        with contextlib.suppress(OSError):  # a directory that refused the write may refuse the cleanup too
            partial.unlink(missing_ok=True)


@contextlib.contextmanager
def partial_directory(entry: Path) -> Iterator[Path]:
    """A new partial directory beside `entry` to fill and pass to `keep_first`. It is removed when the block ends without that."""
    partial = _partial(entry)
    partial.mkdir(parents=True)
    try:
        yield partial
    finally:
        shutil.rmtree(partial, ignore_errors=True)


def keep_first(partial: Path, entry: Path, record: str) -> None:
    """Rename a filled partial directory to `entry`, unless another process put a whole one there first.

    `record` names the file each whole entry holds. One already in `entry` means that directory is kept.
    """
    try:
        partial.rename(entry)
    except OSError:
        if not (entry / record).is_file():
            raise


def _partial(entry: Path) -> Path:
    return entry.with_name(f'{entry.name}{PARTIAL_MARK}{os.getpid()}-{secrets.token_hex(4)}')


def remove_superseded(directory: Path, current: str) -> None:
    """Remove each entry in `directory`, a file or a directory, that went unused for a day and is not `current`'s.

    A partial write counts as no entry's, whatever it starts with, so one a killed process left
    behind goes too. No live write leaves its partial untouched for a day.
    """
    if not directory.is_dir():
        return
    horizon = time.time() - SUPERSEDED_KEPT_SECONDS
    for entry in directory.iterdir():
        if entry.name.startswith(current) and PARTIAL_MARK not in entry.name:
            continue
        try:
            if entry.stat().st_mtime >= horizon:
                continue
            if entry.is_dir():
                shutil.rmtree(entry, ignore_errors=True)
            else:
                entry.unlink(missing_ok=True)
        except OSError:
            continue  # another process removed or replaced it first
