#!/usr/bin/env python3
"""
Lightweight legislation refresh — pulls current bill status from GenCourt
and updates local SQLite. Safe to run frequently via cron (no embeddings,
no heavy dependencies).

Usage: python3 refresh_legislation.py              the current term
       python3 refresh_legislation.py --past 2026  one finished session year
"""
import argparse
import logging
import sys

from gencourt_client import fetch_education_legislation
from legislation_store import store_bills
from models import SessionLocal

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("refresh_legislation")


def refresh(past_year: int = None) -> int:
    # Fetch everything before writing, so the database is only locked for a moment.
    bills = fetch_education_legislation(past_year)
    if not bills:
        raise RuntimeError("GenCourt returned 0 education bills; nothing was updated")

    db = SessionLocal()
    try:
        count = store_bills(db, bills)
    finally:
        db.close()
    logger.info(f"Updated {count} bills in local SQLite")
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--past", type=int, metavar="YEAR", help="load a finished session year")
    args = parser.parse_args()
    try:
        refresh(args.past)
    except Exception as e:
        logger.error(f"Legislation refresh failed: {e}", exc_info=True)
        sys.exit(1)
