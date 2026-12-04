import os
import signal
import subprocess
import sys
from pathlib import Path


def test_run_guarded_handles_sigterm_gracefully(tmp_path: Path):
    """Regression #46: SIGTERM cancels tasks and runs finally cleanup before exiting 0."""
    marker = tmp_path / "cleaned_up"
    ready = tmp_path / "ready"

    script = f"""
import asyncio
from pathlib import Path
from client.cli import _run_guarded

async def main():
    try:
        Path({str(ready)!r}).write_text("ready")
        await asyncio.sleep(30)
    finally:
        Path({str(marker)!r}).write_text("done")

_run_guarded(main())
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        import time
        deadline = time.monotonic() + 5.0
        while not ready.exists() and time.monotonic() < deadline:
            assert proc.poll() is None, f"Child exited early: {proc.stderr.read()}"
            time.sleep(0.02)
        assert ready.exists(), "Child process did not reach ready state"

        proc.send_signal(signal.SIGTERM)
        stdout, stderr = proc.communicate(timeout=5)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()

    assert proc.returncode == 0, f"Expected exit 0 on SIGTERM, got {proc.returncode}; stderr={stderr}"
    assert marker.exists() and marker.read_text() == "done"
