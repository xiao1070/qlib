from __future__ import annotations

import os
import subprocess
import sys
import time
import ctypes
from datetime import datetime
from pathlib import Path

import fire

from .config import PROJECT_ROOT


LOG_DIR = PROJECT_ROOT / "logs"
SUPERVISOR_LOG = LOG_DIR / "factor_supervisor.log"
CHILD_LOG = LOG_DIR / "factor_full.log"
LOCK_FILE = LOG_DIR / "factor_supervisor.lock"
MODES = ("daily", "company", "index")


def process_exists(pid: int) -> bool:
    if pid <= 0:
        return False
    handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid)
    if not handle:
        return False
    ctypes.windll.kernel32.CloseHandle(handle)
    return True


def log(message: str) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    line = f"{datetime.now().isoformat(timespec='seconds')} {message}"
    with SUPERVISOR_LOG.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")
    print(line, flush=True)


class FactorSupervisor:
    def run(self, retry_seconds: int = 60) -> None:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        if LOCK_FILE.exists():
            try:
                pid = int(LOCK_FILE.read_text(encoding="utf-8").strip())
            except ValueError:
                pid = 0
            if process_exists(pid):
                log(f"Factor supervisor already running pid={pid}")
                return
        LOCK_FILE.write_text(str(os.getpid()), encoding="utf-8")
        log(f"Factor supervisor started pid={os.getpid()}")
        try:
            for mode in MODES:
                while True:
                    log(f"Starting factor mode={mode}")
                    with CHILD_LOG.open("a", encoding="utf-8") as handle:
                        handle.write(
                            f"\n===== {mode.upper()} "
                            f"{datetime.now().isoformat(timespec='seconds')} =====\n"
                        )
                        handle.flush()
                        result = subprocess.run(
                            [
                                sys.executable,
                                "-m",
                                "scripts.ashare_data.pipeline",
                                "factors",
                                "--mode",
                                mode,
                            ],
                            cwd=str(PROJECT_ROOT),
                            stdout=handle,
                            stderr=subprocess.STDOUT,
                            check=False,
                        )
                    log(f"Factor mode={mode} exited code={result.returncode}")
                    if result.returncode == 0:
                        break
                    time.sleep(retry_seconds)
            log("Factor full update completed")
        finally:
            try:
                if LOCK_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    LOCK_FILE.unlink()
            except FileNotFoundError:
                pass
            log(f"Factor supervisor stopped pid={os.getpid()}")


if __name__ == "__main__":
    fire.Fire(FactorSupervisor)
