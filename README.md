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
- `src/eodhd_client/ingest.py`: `run_ingest()` pulls EOD prices and records progress per `(symbol, exchange)`. In full-history mode it scans the requested dates once, then updates active symbols incrementally. Each symbol's prices and status commit together.
- `scripts/sync_tickers.py`: manual/infrequent CLI to run `sync_tickers()` (costs 4 API calls).
- `scripts/run_ingest.py`: CLI to run one `run_ingest()` pass manually or via a scheduler.
- `scripts/benchmark_ingest.py`: compare API history ranges and SQL Server drivers.

## Curated ticker workflow

1. Run `python scripts/sync_tickers.py` to (re-)populate `MarketLab.us_tickers` with active and delisted NYSE + NASDAQ common-stock tickers. Do this occasionally, not daily; it costs 4 of the free tier's 20 daily calls.
2. Use the `delisted` column in `MarketLab.us_tickers` to distinguish active rows (`NULL`) from inactive ones (`True`).
3. Before the first run with this version, run `scripts/migrate_ingest_status.sql` against the database if `dbo.us_equities_ingest_status` already exists. New tables include the columns automatically. The migration does not convert old placeholder coverage dates; recreating the status table starts a fresh scan.
4. Run `python scripts/run_ingest.py` to scan available history through today and store prices from
   December 1, 1999 onward. Later runs fetch new active-symbol prices.
5. The ad-hoc notebook under `notebooks/` is for one-off pulls with a selected symbol list.

For a subset, pass `symbols=[("AAPL", "NASDAQ"), ("IBM", "NYSE")]` to `run_ingest()`.
Each pair must match a tracked ticker. Use `symbols=None` to select all tracked tickers.

Use `--force` to scan the requested history again, including recorded delisted symbols.
Forced passes start from the first symbol rather than resuming a budget-limited pass.
Existing price rows before the cutoff are not deleted. Incremental updates do not refresh
historical adjusted prices after corporate actions; use `--force` when a refresh is needed.

Connection failures are retried after 5, 10, and 20 seconds. If the last attempt also fails,
the run stops; restart it when connectivity returns.

To benchmark both SQL Server drivers using the same API results:

```powershell
python scripts\benchmark_ingest.py --api-config <api-json-path> --db-config <db-json-path>
```

Replace the placeholders with paths to the JSON configuration files. Both drivers must be
installed. By default, the script requests full and post-1999 history for AAPL, MSFT and IBM:
six API calls before any retries. These calls are not added to the ingest rate-limit file.
Each database write targets `dbo.us_equities` inside a rolled-back transaction. Writes can
hold locks while they run. Use `--symbols AAPL:NASDAQ,IBM:NYSE` to select other symbols.

For delisted symbols, `last_trading_date` is the latest price returned by EODHD, not an
official delisting date. Dates before December 1, 1999 are also logged. It is `NULL` for active
symbols. If the status table contains older rows, rerun the migration script to clear any
active-symbol dates written previously.
An empty response is recorded as `no_data` and retried on a later UTC day, after symbols
that have never been attempted. Coverage dates are null when no prices are stored.
API errors are stored in the status table and retried only with `--force`.
The old JSON checkpoint is no longer read; the daily budget file is still used.

## Configuration

The EODHD API token is kept out of the repo, at `EODHD_CONFIG_PATH`:

```json
{
  "api_token": "..."
}
```

## Notes on the free tier

- 20 calls/day, 20 requests/min, EOD history capped to the past year.
- `run_ingest.py` stores progress in `dbo.us_equities_ingest_status`. The call budget remains under `<external_log_root>\eodhd_client\state\`.
- After upgrading to a paid plan, use `--force` to rescan history that may have been limited by the free tier.
