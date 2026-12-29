"""
Storing bills in the local database.

A bill is identified by its term and bill number, never by the state's legislationID:
those ids start over every two-year term, so a 2027 bill would overwrite a 2026 one.
The local legislation.id is just a row number that sponsors and embeddings point at.
"""
from datetime import date, datetime, timezone

from sqlalchemy import text

from models import Legislation, LegislationSponsor


def term_years(year: int) -> tuple:
    """Both years of the two-year term: 2027 or 2028 -> (2027, 2028)."""
    first = year if year % 2 else year - 1
    return first, first + 1


def term_is_over(year: int, today: date = None) -> bool:
    """A term ends in early December of its second year, when the new House is seated."""
    return (today or date.today()) >= date(term_years(year)[1], 12, 2)


def store_bills(db, bills: list) -> int:
    """Insert or update bills and their sponsors, all together or not at all."""
    now = datetime.now(timezone.utc)
    try:
        db.execute(text(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_legislation_year_bill "
            "ON legislation (session_year, bill_number)"
        ))
        for b in bills:
            # Match on the term, not the year: a bill held over from 2027 to 2028 keeps
            # its number and changes year.
            row = (
                db.query(Legislation)
                .filter(
                    Legislation.bill_number == b["bill_number"],
                    Legislation.session_year.in_(term_years(b["session_year"])),
                )
                .order_by(Legislation.session_year.desc())
                .first()
            )
            if row is None:
                row = Legislation(bill_number=b["bill_number"])
                db.add(row)
            for field in (
                "title", "session_year", "general_status", "house_status", "senate_status",
                "subject_code", "bill_text_summary", "committee_name",
                "next_hearing_date", "next_hearing_room", "docket_summary",
            ):
                setattr(row, field, b[field])
            row.ingested_at = now
            db.flush()  # assigns row.id

            db.query(LegislationSponsor).filter_by(legislation_id=row.id).delete()
            db.add_all(LegislationSponsor(legislation_id=row.id, **s) for s in b["sponsors"])
        db.commit()
    except Exception:
        db.rollback()
        raise
    return len(bills)
