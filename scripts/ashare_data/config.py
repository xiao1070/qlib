from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - dotenv is optional for library use
    load_dotenv = None


PROJECT_ROOT = Path(__file__).resolve().parents[2]
if load_dotenv is not None:
    load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class Settings:
    database_url: str
    qlib_data_dir: Path
    export_dir: Path
    tushare_token: str | None = None
    tushare_api_url: str = "https://api.tushare.pro"
    tushare_rpm: int = 50
    source: str = "tushare"
    schema: str = "qlib"

    @classmethod
    def from_env(cls) -> "Settings":
        database_url = (
            os.getenv("QLIB_DATABASE_URL")
            or os.getenv("DATABASE_URL")
            or "postgresql://postgres@127.0.0.1:5432/postgres"
        )
        qlib_data_dir = Path(
            os.getenv("QLIB_DATA_DIR", str(PROJECT_ROOT / "data" / "qlib_data" / "cn"))
        ).expanduser()
        export_dir = Path(
            os.getenv("QLIB_ASHARE_EXPORT_DIR", str(PROJECT_ROOT / "data" / "ashare" / "export"))
        ).expanduser()
        tushare_token = os.getenv("TUSHARE_TOKEN")
        tushare_api_url = os.getenv("TUSHARE_API_URL", "https://api.tushare.pro")
        tushare_rpm = int(os.getenv("TUSHARE_RPM", "50"))
        return cls(
            database_url=database_url,
            qlib_data_dir=qlib_data_dir.resolve(),
            export_dir=export_dir.resolve(),
            tushare_token=tushare_token,
            tushare_api_url=tushare_api_url,
            tushare_rpm=tushare_rpm,
        )


BAOSTOCK_SYMBOL_RE = re.compile(r"^(sh|sz|bj)\.(\d{6})$", re.IGNORECASE)
QLIB_SYMBOL_RE = re.compile(r"^(SH|SZ|BJ)(\d{6})$", re.IGNORECASE)

SH_A_SHARE_PREFIXES = ("600", "601", "603", "605", "688", "689")
SZ_A_SHARE_PREFIXES = ("000", "001", "002", "003", "300", "301", "302")
BJ_A_SHARE_PREFIXES = ("4", "8", "92")


def to_qlib_symbol(symbol: str) -> str:
    """Convert sh.600000/SH600000 to the upper-case Qlib form SH600000."""
    match = BAOSTOCK_SYMBOL_RE.match(symbol)
    if match:
        return f"{match.group(1).upper()}{match.group(2)}"
    match = QLIB_SYMBOL_RE.match(symbol)
    if match:
        return f"{match.group(1).upper()}{match.group(2)}"
    raise ValueError(f"Unsupported stock symbol: {symbol}")


def to_baostock_symbol(symbol: str) -> str:
    """Convert SH600000/to the baostock form sh.600000."""
    match = QLIB_SYMBOL_RE.match(symbol)
    if match:
        return f"{match.group(1).lower()}.{match.group(2)}"
    match = BAOSTOCK_SYMBOL_RE.match(symbol)
    if match:
        return f"{match.group(1).lower()}.{match.group(2)}"
    raise ValueError(f"Unsupported stock symbol: {symbol}")


def split_symbol(symbol: str) -> tuple[str, str]:
    normalized = to_qlib_symbol(symbol)
    return normalized[:2].lower(), normalized[2:]


def is_a_share_symbol(symbol: str, markets: tuple[str, ...] = ("sh", "sz")) -> bool:
    try:
        market, code = split_symbol(symbol)
    except ValueError:
        return False
    if market not in markets:
        return False
    prefixes = {
        "sh": SH_A_SHARE_PREFIXES,
        "sz": SZ_A_SHARE_PREFIXES,
        "bj": BJ_A_SHARE_PREFIXES,
    }
    return code.startswith(prefixes.get(market, ()))


def parse_symbols(value: str | Iterable[str] | None) -> list[str]:
    if not value:
        return []
    symbols = []
    values = [value] if isinstance(value, str) else value
    for raw_value in values:
        for item in re.split(r"[,;\s]+", str(raw_value).strip()):
            if item:
                symbols.append(to_qlib_symbol(item))
    return sorted(set(symbols))
