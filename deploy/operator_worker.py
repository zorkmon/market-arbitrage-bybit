"""Owned Windows worker: cooperative stop file interrupts the real entrypoint."""
import _thread
import argparse
import os
from pathlib import Path
import runpy
import sys
import threading
import time
from operator_control import ENTRIES, process_identity, save


def main():
    parser = argparse.ArgumentParser()
    for name in ('root', 'role', 'token', 'directory', 'entry'):
        parser.add_argument('--' + name, required=True)
    args = parser.parse_args()
    directory = Path(args.directory)
    save(directory / 'status.json', dict(pid=os.getpid(), identity=process_identity(os.getpid()), token=args.token))
    done = threading.Event()
    def monitor():
        while not done.wait(.2):
            try:
                if (directory / 'stop').read_text(encoding='utf-8') == args.token:
                    _thread.interrupt_main()
                    return
            except OSError:
                pass
    threading.Thread(target=monitor, daemon=True).start()
    entry = Path(args.root) / ENTRIES[args.role]
    if Path(args.entry).resolve() != entry.resolve():
        raise ValueError('Worker entrypoint identity mismatch')
    sys.path.insert(0, str(entry.parent))
    sys.argv = [str(entry)] + (['--agent-id', args.role] if args.role.startswith('executor-') else [])
    try:
        runpy.run_path(str(entry), run_name='__main__')
    except KeyboardInterrupt:
        print('Cooperative operator shutdown completed', flush=True)
    finally:
        done.set()
        save(directory / 'exit.json', dict(stopped=True, token=args.token, at=time.time()))


if __name__ == '__main__':
    main()
