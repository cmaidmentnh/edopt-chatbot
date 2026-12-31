"""search_providers can be limited to listings tagged as EFA providers."""
import pytest

import tools
from models import Provider

EFA = "Education Freedom Account Provider, Private School"


@pytest.fixture
def listings(db):
    keene = dict(latitude=42.9337, longitude=-72.2781, grade_start=1, grade_end=8)
    db.add_all([
        Provider(id=1, title="Tagged School", slug="p1", url="https://edopt.org/provider/p1/", styles_raw=EFA, education_style="private", **keene),
        Provider(id=2, title="Untagged School", slug="p2", url="https://edopt.org/provider/p2/", styles_raw="Private School", education_style="private", **keene),
        Provider(id=3, title="No Styles", slug="p3", url="https://edopt.org/provider/p3/", styles_raw=None, education_style="private", **keene),
        Provider(id=4, title="Tagged Online", slug="p4", url="https://edopt.org/provider/p4/", styles_raw=EFA, education_style="online", online_only=True),
        Provider(id=5, title="Untagged Online", slug="p5", url="https://edopt.org/provider/p5/", styles_raw="Online", education_style="online", online_only=True),
    ])
    db.commit()


def search(**kw):
    return tools.execute_tool("search_providers", kw)


def test_near_a_town(listings):
    out = search(location="Keene", efa_only=True)
    assert "Tagged School" in out and "Tagged Online" in out
    assert "Untagged" not in out and "No Styles" not in out
    assert "may still take EFAs" in out


def test_without_the_filter_nothing_changes(listings):
    out = search(location="Keene")
    for title in ("Tagged School", "Untagged School", "No Styles", "Tagged Online", "Untagged Online"):
        assert title in out
    assert "EFA FILTER" not in out


def test_statewide(listings):
    out = search(location="New Hampshire", efa_only=True)
    assert "**2 total providers**" in out and "tagged as EFA providers" in out
    assert "Untagged" not in out
    assert "**5 total providers**" in search(location="New Hampshire")


def test_works_with_the_other_filters_and_when_nothing_matches(listings):
    assert "Tagged School" in search(location="Keene", efa_only=True, grade="3", style="private")
    out = search(location="Keene", efa_only=True, keyword="zzzz qqqq")
    assert out.startswith("No providers found") and "tagged as EFA providers" in out and "may still take EFAs" in out


def test_the_model_is_told_about_it():
    tool = next(t for t in tools.TOOLS if t["name"] == "search_providers")
    assert tool["input_schema"]["properties"]["efa_only"]["type"] == "boolean"
    assert "efa_only" not in tool["input_schema"]["required"]
