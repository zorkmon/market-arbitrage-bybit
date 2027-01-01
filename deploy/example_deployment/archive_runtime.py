"""Archive only Bybit run history while all four services are stopped."""
import json
import os
from pathlib import Path
import sys

def archive(runtime, destination):
    runtime, destination = Path(runtime).resolve(), Path(destination).resolve()
    if destination == runtime or runtime in destination.parents:
        raise ValueError('Archive must be outside runtime')
    destination.mkdir(parents=True, exist_ok=False)
    relative_paths = [
        'bybit_public/bybit_ws_sanity_v0_2/logs',
        'bybit_public/bybit_ws_sanity_v0_2/paper_bridge',
        'bybit_public/bybit_ws_sanity_v0_2/state/scanner_state.json',
        'bybit_public/bybit_ws_sanity_v0_2/state/execution_agent_routes.jsonl',
        'bybit_public/bybit_ws_sanity_v0_2/state/rest_depth_fallback.json',
        'bybit_public/bybit_ws_sanity_v0_2/state/rest_depth_fallback_state.json',
        'bybit_public/bybit_execution_agent_v0_2/logs',
        'bybit_public/bybit_execution_agent_v0_2/audit',
        'bybit_public/bybit_execution_agent_v0_2/state',
    ]
    moved=[]
    for relative in relative_paths:
        source=runtime/relative
        if source.is_symlink() or not source.resolve().is_relative_to(runtime):
            raise ValueError('Unsafe runtime path: '+relative)
        if not source.exists(): continue
        info=source.stat();is_dir=source.is_dir()
        target=destination/relative
        target.parent.mkdir(parents=True,exist_ok=True)
        source.rename(target)
        if is_dir:
            source.mkdir(mode=info.st_mode & 0o777)
            if hasattr(os,'chown'):os.chown(source,info.st_uid,info.st_gid)
        moved.append(relative)
    (destination/'ARCHIVE_MANIFEST.json').write_text(json.dumps({'moved':moved},indent=2))
    return moved

if __name__=='__main__':
    print(json.dumps({'archived':archive(sys.argv[1],sys.argv[2])}))
