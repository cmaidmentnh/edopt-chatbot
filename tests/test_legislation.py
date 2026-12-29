from datetime import date

import pytest

import refresh_legislation
import tools
from legislation_store import store_bills, term_is_over, term_years
from models import Legislation, LegislationSponsor


def bill(number, year, title, status="02", sponsor="Smith"):
    return {
        "bill_number": number, "title": title, "session_year": year, "general_status": status,
        "house_status": None, "senate_status": None, "subject_code": "EDG",
        "bill_text_summary": "", "committee_name": "Education", "next_hearing_date": None,
        "next_hearing_room": None, "docket_summary": "",
        "sponsors": [{
            "person_id": 1, "first_name": "Pat", "last_name": sponsor, "party": "r",
            "district": "1", "legislative_body": "H", "is_prime_sponsor": True,
        }],
    }


@pytest.fixture(autouse=True)
def no_live(monkeypatch):
    monkeypatch.setattr(tools, "_live_bill", lambda number, year=None: None)
    monkeypatch.setattr(tools, "term_is_over", lambda y: term_is_over(y, date(2027, 1, 10)))
    monkeypatch.setattr(tools, "embedding_search", lambda *a, **k: [])


def test_terms():
    assert term_years(2027) == term_years(2028) == (2027, 2028)
    assert term_is_over(2025, date(2026, 12, 28)) and term_is_over(2026, date(2026, 12, 28))
    assert not term_is_over(2026, date(2026, 11, 30))
    assert not term_is_over(2027, date(2028, 6, 1))


def test_new_term_does_not_overwrite_old(db):
    store_bills(db, [bill("HB69", 2026, "old bill", sponsor="Oldname")])
    store_bills(db, [bill("HB69", 2027, "new bill", sponsor="Newname")])
    store_bills(db, [bill("HB69", 2027, "new bill, amended", sponsor="Newname")])
    assert [(b.session_year, b.title) for b in db.query(Legislation).order_by(Legislation.session_year)] == [
        (2026, "old bill"), (2027, "new bill, amended")]
    assert db.query(LegislationSponsor).count() == 2


def test_held_over_bill_changes_year(db):
    store_bills(db, [bill("HB69", 2027, "x")])
    store_bills(db, [bill("HB69", 2028, "x")])
    assert [b.session_year for b in db.query(Legislation)] == [2028]


def test_failed_store_changes_nothing(db):
    store_bills(db, [bill("HB69", 2027, "good")])
    broken = bill("HB70", 2027, "broken")
    del broken["title"]
    with pytest.raises(KeyError):
        store_bills(db, [bill("HB69", 2027, "changed"), broken])
    assert [b.title for b in db.query(Legislation)] == ["good"]


def test_lookup_newest_first_and_mentions_older(db):
    store_bills(db, [bill("HB69", 2026, "old bill"), bill("HB69", 2027, "new bill")])
    out = tools._handle_search_legislation(bill_number="hb 69")
    assert out.startswith("**HB69**: new bill\nSession: 2027\nStatus: In House")
    assert "2026 session: old bill [Session ended without it becoming law]" in out
    assert "old bill\nSession: 2026" in tools._handle_search_legislation(bill_number="HB69", session_year=2026)


def test_live_current_bill_beats_cached_old_one(db, monkeypatch):
    store_bills(db, [bill("HB112", 2026, "old education bill")])
    monkeypatch.setattr(tools, "_live_bill", lambda n, y=None: bill("HB112", 2027, "about boats"))
    out = tools._handle_search_legislation(bill_number="HB 112")
    assert out.startswith("**HB112**: about boats") and "old education bill" in out


def test_text_search_current_first(db):
    store_bills(db, [
        bill("HB1", 2026, "charter schools a", "05"), bill("HB9", 2027, "charter schools b")])
    out = tools._handle_search_legislation(search_text="charter")
    assert out.index("**HB9** (2027)") < out.index("earlier sessions") < out.index("**HB1** (2026)")
    only_old = tools._handle_search_legislation(search_text="charter", session_year=2026)
    assert "HB9" not in only_old


def test_text_search_says_when_nothing_is_current(db):
    store_bills(db, [bill("HB1", 2026, "charter schools a")])
    assert tools._handle_search_legislation(search_text="charter").startswith("No bills in the current session")


def test_refresh_fails_loudly_on_zero_bills(db, monkeypatch):
    monkeypatch.setattr(refresh_legislation, "fetch_education_legislation", lambda past: [])
    with pytest.raises(RuntimeError):
        refresh_legislation.refresh()
