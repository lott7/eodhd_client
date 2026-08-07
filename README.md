# eodhd_client

EODHD API wrapper + curated NYSE/NASDAQ EOD price ingest pipeline.

Package management is handled by [uv](https://github.com/astral-sh/uv) (Astral). The project uses a shared virtual environment at `%USERPROFILE%\.venvs\py313`, not a per-project venv:

```
source ~/.venvs/py313/Scripts/activate
```

## Package layout

- `src/eodhd_client/config.py`: `load_config()` reads the EODHD API token from `EODHD_CONFIG_PATH` (outside the repo, never committed).
- `src/eodhd_client/client.py`: `EodhdClient` — thin `requests`-based wrapper around `get_exchange_tickers()` and `get_eod_prices()`. Raises `EodhdApiError` on HTTP 401 or other non-200 responses.
- `src/eodhd_client/tickers.py`: `sync_tickers()` — pulls NYSE + NASDAQ `common_stock` tickers and upserts them into `util`'s `UsTickersTable` (`MarketLab.us_tickers`), preserving each row's existing `selected` flag across re-syncs.
- `src/eodhd_client/rate_limiter.py`: `RateLimiter` — persisted daily API call-budget tracker (state file under `data/`, gitignored), defaulting to the free tier's 20 calls/day.
- `src/eodhd_client/ingest.py`: `run_ingest()` — pulls EOD price history only for symbols flagged `selected = True` in `us_tickers`, bounded by the remaining daily call budget; `reset_ingest_state()` re-queues everything for a full backfill re-run (e.g. after upgrading to a paid plan).
- `scripts/sync_tickers.py`: manual/infrequent CLI to run `sync_tickers()` (costs 2 API calls).
- `scripts/run_ingest.py`: CLI to run one `run_ingest()` pass; runnable manually or via a scheduler.

## Curated ticker workflow

1. Run `python scripts/sync_tickers.py` to (re-)populate `MarketLab.us_tickers` with NYSE + NASDAQ common-stock tickers. Do this occasionally, not daily — it costs 2 of the free tier's 20 daily calls.
2. Review `MarketLab.us_tickers` and manually flag the symbols you want tracked, e.g.:
   ```sql
   UPDATE MarketLab.us_tickers SET selected = 1 WHERE symbol IN ('AAPL', 'MSFT', 'IBM');
   ```
3. Run `python scripts/run_ingest.py` to pull EOD price history for the selected symbols into `MarketLab.us_equities`. Re-running `sync_tickers.py` later won't clobber your `selected` flags.

## Configuration

The EODHD API token is kept out of the repo, at `EODHD_CONFIG_PATH`:

```json
{
  "api_token": "..."
}
```

## Notes on the free tier

- 20 calls/day, 20 requests/min, EOD history capped to the past year.
- `run_ingest.py`'s checkpoint (`data/state/ingest_checkpoint.json`) and call budget (`data/state/rate_limit.json`) let a run resume across days without re-processing already-`done` symbols.
- After upgrading to a paid plan, call `eodhd_client.ingest.reset_ingest_state()` to re-queue all selected symbols for a full backfill (the free tier's 1-year cap no longer applies).
