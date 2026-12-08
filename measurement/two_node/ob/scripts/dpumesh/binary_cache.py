"""Remote content-addressed payload cache; mutable run files stay outside it.

Invoked with JSON arguments by the coordinator, never imported by the runtime.
Cache files are immutable snapshots, not links into a mutable build directory.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

CACHE = Path('/opt/dpumesh-ob-binary-cache/v1')


def digest(path):
    h = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def blob(sha, mode):
    if len(sha) != 64 or any(c not in '0123456789abcdef' for c in sha):
        raise ValueError('Invalid SHA-256')
    return CACHE / (sha + '-' + format(mode & 0o555, 'o'))


def present(path, sha):
    if not path.exists():
        return False
    if path.is_symlink() or digest(path) != sha or path.stat().st_mode & 0o222:
        raise RuntimeError('Invalid immutable cache entry: ' + str(path))
    return True


def install(stream, sha, mode):
    target = blob(sha, mode)
    CACHE.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix='.incoming-', dir=CACHE)
    try:
        with os.fdopen(fd, 'wb') as out:
            shutil.copyfileobj(stream, out)
        if digest(temporary) != sha:
            raise RuntimeError('Payload changed during cache transfer')
        os.chmod(temporary, mode & 0o555)
        # Publish complete snapshots atomically; concurrent identical writers
        # leave the first entry intact and discard their temporary file.
        try:
            os.link(temporary, target)
        except FileExistsError:
            present(target, sha)
    finally:
        os.unlink(temporary)
    return target


def link(target, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.is_symlink() or destination.is_file():
        destination.unlink()
    destination.symlink_to(target)


def main(args):
    action = args['action']
    if action == 'has':
        return present(blob(args['sha'], args['mode']), args['sha'])
    if action == 'install':
        return str(install(sys.stdin.buffer, args['sha'], args['mode']))
    if action == 'link':
        target = blob(args['sha'], args['mode'])
        if not present(target, args['sha']):
            raise RuntimeError('Missing cache entry: ' + str(target))
        link(target, Path(args['destination']))
        return str(target)
    if action != 'stage':
        raise ValueError(action)
    root = Path(args['destination'])
    root.mkdir(parents=True, exist_ok=False)
    records = []

    def stage(source, destination, cached):
        relative = destination.relative_to(root).as_posix()
        cached = cached or any(relative == p or relative.startswith(p + '/')
                               for p in args.get('cache_paths', []))
        if source.is_dir():
            destination.mkdir(parents=True, exist_ok=True)
            for child in sorted(source.iterdir()):
                stage(child, destination / child.name, cached)
        elif cached:
            sha = digest(source)
            mode = source.stat().st_mode & 0o555
            target = blob(sha, mode)
            hit = present(target, sha)
            if not hit:
                with source.open('rb') as stream:
                    install(stream, sha, mode)
            link(target, destination)
            records.append(dict(path=str(destination.relative_to(root)),
                                sha256=sha, cache=str(target), reused=hit))
        else:
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, destination)

    for entry in args['entries']:
        stage(Path(entry['source']), root / entry['path'], entry['cached'])
    return records


if __name__ == '__main__':
    print(json.dumps(main(json.loads(sys.argv[1]))))
