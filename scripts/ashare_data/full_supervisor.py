from __future__ import annotations

import os
import subprocess
import ctypes
import sys
import time
from datetime import date, datetime
from pathlib import Path

import fire

from .config import PROJECT_ROOT, Settings
from .db import connect


LOG_DIR = PROJECT_ROOT / "logs"
SUPERVISOR_LOG = LOG_DIR / "full_tushare_supervisor.log"
CHILD_LOG = LOG_DIR / "full_tushare_child.log"
LOCK_FILE = LOG_DIR / "full_tushare_supervisor.lock"


def log(message: str) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    line = f"{datetime.now().isoformat(timespec='seconds')} {message}"
    with SUPERVISOR_LOG.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")
    print(line, flush=True)


def process_exists(pid: int) -> bool:
    if pid <= 0:
        return False
    process_query_limited_information = 0x1000
    handle = ctypes.windll.kernel32.OpenProcess(
        process_query_limited_information, False, pid
    )
    if not handle:
        return False
    ctypes.windll.kernel32.CloseHandle(handle)
    return True


def progress() -> tuple[date | None, date | None, str | None, int]:
    settings = Settings.from_env()
    conn = connect(settings)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT last_trade_date
            FROM qlib.ingest_watermark
            WHERE dataset = 'full:tushare'
            """
        )
        row = cur.fetchone()
        watermark = row["last_trade_date"] if row else None
        cur.execute(
            """
            SELECT max(trade_date) AS target
            FROM qlib.trading_calendar
            WHERE is_trading_day AND trade_date <= current_date
            """
        )
        target = cur.fetchone()["target"]
        cur.execute(
            """
            SELECT status
            FROM qlib.sync_runs
            WHERE source = 'tushare' AND run_type = 'full'
            ORDER BY run_id DESC
            LIMIT 1
            """
        )
        row = cur.fetchone()
        status = row["status"] if row else None
        cur.execute(
            """
            SELECT count(*) AS pending
            FROM qlib.instrument_sync_state
            WHERE data_source = 'tushare'
              AND (
                  qlib_last_date IS NULL
                  OR qlib_last_date < last_trade_date
              )
            """
        )
        pending_exports = int(cur.fetchone()["pending"])
        return watermark, target, status, pending_exports
    finally:
        conn.close()


def completed() -> bool:
    watermark, target, status, pending_exports = progress()
    qlib_ready = (Settings.from_env().qlib_data_dir / "instruments" / "all.txt").exists()
    settings = Settings.from_env()
    index_ready = (
        (settings.qlib_data_dir / "features" / "sh000300" / "close.day.bin").exists()
        and (settings.qlib_data_dir / "instruments" / "csi300.txt").exists()
    )
    if (
        watermark
        and target
        and watermark >= target
        and pending_exports == 0
        and qlib_ready
        and index_ready
    ):
        log(
            f"Full pipeline complete: watermark={watermark} target={target} "
            f"last_status={status} pending_exports={pending_exports} "
            f"qlib_ready={qlib_ready} index_ready={index_ready}"
        )
        return True
    return False


class FullSupervisor:
    def run(self, watch_pid: int = 0, retry_seconds: int = 60) -> None:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        if LOCK_FILE.exists():
            try:
                existing_pid = int(LOCK_FILE.read_text(encoding="utf-8").strip())
            except ValueError:
                existing_pid = 0
            if process_exists(existing_pid):
                log(f"Supervisor already running with pid={existing_pid}")
                return
        LOCK_FILE.write_text(str(os.getpid()), encoding="utf-8")
        log(f"Supervisor started pid={os.getpid()} watch_pid={watch_pid}")
        try:
            while not completed():
                if process_exists(watch_pid):
                    watermark, target, status, pending_exports = progress()
                    log(
                        f"Watching active pipeline pid={watch_pid} "
                        f"watermark={watermark} target={target} status={status} "
                        f"pending_exports={pending_exports}"
                    )
                    time.sleep(retry_seconds)
                    continue

                if watch_pid:
                    log(f"Pipeline pid={watch_pid} exited; checking resumable state")
                    watch_pid = 0
                    if completed():
                        break

                watermark, target, status, pending_exports = progress()
                log(
                    f"Restarting full pipeline from watermark={watermark} "
                    f"target={target} last_status={status} "
                    f"pending_exports={pending_exports}"
                )
                LOG_DIR.mkdir(parents=True, exist_ok=True)
                with CHILD_LOG.open("a", encoding="utf-8") as handle:
                    handle.write(
                        f"\n===== RESTART {datetime.now().isoformat(timespec='seconds')} =====\n"
                    )
                    handle.flush()
                    result = subprocess.run(
                        [
                            sys.executable,
                            "-m",
                            "scripts.ashare_data.pipeline",
                            "full",
                            "--start_date",
                            "1990-12-19",
                        ],
                        cwd=str(PROJECT_ROOT),
                        stdout=handle,
                        stderr=subprocess.STDOUT,
                        check=False,
                    )
                log(f"Child pipeline exited with code={result.returncode}")
                if result.returncode == 0:
                    time.sleep(2)
                    if completed():
                        break
                time.sleep(retry_seconds)
        finally:
            try:
                if LOCK_FILE.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    LOCK_FILE.unlink()
            except FileNotFoundError:
                pass
            log(f"Supervisor stopped pid={os.getpid()}")


if __name__ == "__main__":
    fire.Fire(FullSupervisor)
