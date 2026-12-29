"""Авария дочернего grammers-процесса до подтверждения второй страницы."""
import asyncio
import hashlib
import json
import os
import sys
import tempfile
from pathlib import Path


def check(condition, reason):
    if not condition:
        raise RuntimeError(reason)


async def run(exe, before=0, checkpoint=None):
    proc = await asyncio.create_subprocess_exec(
        exe, "page-test", env={**os.environ, "T1_BEFORE": str(before)},
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    result = []
    try:
        for page in range(1 if before else 2):
            pending = []
            for _ in range(10):
                line = (await asyncio.wait_for(proc.stdout.readline(), 45)).split()
                check(len(line) == 3 and line[0] == b"ROW", "invalid or missing row")
                pending.append([int(line[1]), int(line[2])])
            marker = await asyncio.wait_for(proc.stdout.readline(), 5)
            check(marker.strip() == f"PAGE {page}".encode(), "incomplete page")
            if checkpoint and page == 1:
                # Процесс ожидает ACK. Новая страница ещё не зафиксирована.
                check(proc.returncode is None, "child already stopped")
                proc.kill()
                check(await proc.wait() != 0, "expected forced termination")
                return result
            result.extend(pending)
            if checkpoint:
                with checkpoint.open("xb") as f:
                    f.write(json.dumps(result).encode())
                    f.flush()
                    os.fsync(f.fileno())
                digest = hashlib.sha256(checkpoint.read_bytes()).digest()
            proc.stdin.write(b"ACK\n")
            await proc.stdin.drain()
            if checkpoint:
                check(hashlib.sha256(checkpoint.read_bytes()).digest() == digest, "checkpoint changed")
        check(await asyncio.wait_for(proc.wait(), 10) == 0, "child failed")
        return result
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def main(exe):
    baseline = await run(exe)
    with tempfile.TemporaryDirectory(prefix="t1-restart-") as tmp:
        path = Path(tmp) / "committed.json"
        first = await run(exe, checkpoint=path)
        saved = json.loads(path.read_bytes())
        check(saved == first == baseline[:10], "checkpoint mismatch after crash")
        tail = await run(exe, before=saved[-1][0])
        combined = saved + tail
        check(combined == baseline, "ID or date mismatch")
        check(len({row[0] for row in combined}) == 20, "duplicates")
        print("OK killed_before_ack=true committed=10 resumed=10 unique=20 ids_dates_match=true")


if __name__ == "__main__":
    asyncio.run(main(str(Path(sys.argv[1]).resolve(strict=True))))
