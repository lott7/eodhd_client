# eodhd_client

EODHD API wrapper + curated NYSE/NASDAQ EOD price ingest pipeline.

Package management is handled by [uv](https://github.com/astral-sh/uv) (Astral). The project uses a shared virtual environment at `%USERPROFILE%\.venvs\py313`, not a per-project venv:

```
source ~/.venvs/py313/Scripts/activate
```

## Package layout

- `src/eodhd_client/config/config.py`: `load_config()` reads the EODHD API token from `EODHD_CONFIG_PATH` (outside the repo, never committed).
- `src/eodhd_client/client.py`: `EodhdClient`, a thin `requests`-based wrapper around `get_exchange_tickers()` and `get_eod_prices()`. Raises `EodhdApiError` on HTTP 401 or other non-200 responses.
- `src/eodhd_client/tickers.py`: `sync_tickers()` pulls active + delisted NYSE/NASDAQ `common_stock` tickers and upserts them into `util`'s `UsTickersTable` (`MarketLab.us_tickers`), using `delisted=None` for active rows and `delisted=True` for inactive rows.
- `src/eodhd_client/rate_limiter.py`: `RateLimiter`, a persisted daily API call-budget tracker (state file under the external log root, see `paths.py`), defaulting to the free tier's 20 calls/day.
- `src/eodhd_client/ingest.py`: `run_ingest()` pulls EOD price history for all tracked symbols in `us_tickers` by default, or for an explicit `symbols=` subset; `reset_ingest_state()` re-queues everything for a full backfill re-run (e.g. after upgrading to a paid plan). It also updates `us_equities_ingest_status` with the pulled date range per `(symbol, exchange)` and marks confirmed-delisted symbols so they are pulled one final time and then skipped forever. Each symbol's `us_equities` + `us_equities_ingest_status` writes commit together, and the checkpoint is saved after each symbol.
- `scripts/sync_tickers.py`: manual/infrequent CLI to run `sync_tickers()` (costs 4 API calls).
- `scripts/run_ingest.py`: CLI to run one `run_ingest()` pass; supports `--symbols` for ad-hoc subsets and is still runnable manually or via a scheduler.

## Curated ticker workflow

1. Run `python scripts/sync_tickers.py` to (re-)populate `MarketLab.us_tickers` with active and delisted NYSE + NASDAQ common-stock tickers. Do this occasionally, not daily; it costs 4 of the free tier's 20 daily calls.
2. Use the `delisted` column in `MarketLab.us_tickers` to distinguish active rows (`NULL`) from inactive ones (`True`).
3. Run `python scripts/run_ingest.py` to pull EOD price history for all tracked symbols into `MarketLab.us_equities` (delisted ones get one final pull), or pass `--symbols AAPL,MSFT,IBM` for an ad-hoc subset.
4. The ad-hoc notebook under `notebooks/` is for one-off special pulls when you want to control the symbol list interactively.

## Configuration

The EODHD API token is kept out of the repo, at `EODHD_CONFIG_PATH`:

```json
{
  "api_token": "..."
}
```

## Notes on the free tier

- 20 calls/day, 20 requests/min, EOD history capped to the past year.
- `run_ingest.py`'s checkpoint (`ingest_checkpoint.json`) and call budget (`rate_limit.json`), both under `<external_log_root>\eodhd_client\state\`, let a run resume across days without re-processing already-`done` symbols; the checkpoint is refreshed after each symbol so a mid-pass crash keeps earlier committed progress.
- `us_equities_ingest_status` keeps track of the pulled date range per `(symbol, exchange)` and stores `delisted=True` once a symbol has been confirmed inactive and given its final pull.
- After upgrading to a paid plan, call `eodhd_client.ingest.reset_ingest_state()` to re-queue all tracked symbols for a full backfill (the free tier's 1-year cap no longer applies).
