from __future__ import annotations

import fire

from .tushare_pipeline import DEFAULT_START_DATE, TusharePipeline, _parse_date, _parse_markets

__all__ = ["ASharePipeline", "DEFAULT_START_DATE", "TusharePipeline"]

ASharePipeline = TusharePipeline


if __name__ == "__main__":
    fire.Fire(TusharePipeline)
