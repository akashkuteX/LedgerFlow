# LedgerFlow

A double-entry ledger service on PostgreSQL. v2 rewrite in progress; see
[docs/progress.md](docs/progress.md). Portfolio project with synthetic data only.

```bash
docker compose up -d --build --wait api     # http://127.0.0.1:18000/docs
docker compose up -d --wait testdb && uv sync && uv run pytest -n 4
```
