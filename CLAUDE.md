# EdOpt Chatbot

## Overview
Chatbot for EdOpt.org — helps NH families explore education options. Uses Claude API with tool-calling to search providers, look up RSA statutes, and track legislation.

## Data Sources
- **EdOpt.org WordPress API**: Providers, posts, pages, style taxonomy
- **GenCourt SQL Server** (66.211.150.69:1433): RSA statutes, legislation, sponsors, committees

## Stack
- FastAPI + uvicorn
- SQLite (edopt_chatbot.db) + SQLAlchemy
- Claude API (anthropic SDK) with tool-use
- sentence-transformers (all-MiniLM-L6-v2) for embeddings
- Embeddable JS chat widget

## Server
- **Primary VPS**: 138.197.20.97, port 5012
- **Domain**: chatbot.edopt.org
- **Service**: systemd `edopt-chatbot`
- **Staff pages**: `/conversations` and `/self-test-results` (and the data behind them) need `STAFF_PASSWORD` from `.env`
- **Deploy**: `ssh -i ~/ubuntu-key root@138.197.20.97 "cd /opt/edopt-chatbot && git pull && systemctl restart edopt-chatbot"`

## Key Commands
- **Ingest content**: `python3 ingest.py`
- **Run locally**: `uvicorn app:app --host 0.0.0.0 --port 5012 --reload`
- **Test widget**: Open http://localhost:5012/demo

## Bills
- The state keeps only the current term in `Legislation`; older years are in `PastLegislation`, `PastDocket`,
  `PastSponsors` and `PastLegislationText`. Raw bill ids start over each term, so bills are stored by term and
  bill number (`legislation_store.py`), never by the state's id.
- `refresh_legislation.py` loads the current term by itself; `--past 2026` loads a finished year.

## Embeddings
- `ingest.py` builds the whole new set, checks it, then replaces the old one in one transaction. A failure
  leaves the old set in place. Restart the service afterwards: it reads embeddings only at startup.
- The model is cached in `data/model_cache` (`HF_HOME`, set in `config.py`); the service user has no home folder.

## What providers say on their own websites (off unless switched on)
- `provider_details.py` adds a features filter and exact quotes (cost, schedule, ages and so on) to the provider
  tools. `PROVIDER_DETAILS=on` in `.env` turns it on; anything else is off, and then nothing changes. Restart after
  changing it or the file.
- The data is `data/provider_details.json`, made by `load_provider_details.py` from an EdOpt volunteer's two
  spreadsheets plus our own check of them. THIS REPO IS PUBLIC: never commit any of these files.
- A blank means "not stated", never "no". Only EdOpt's own tag counts for `efa_only`.

## Tests
- `python3 -m pytest tests` (no network, no keys)
