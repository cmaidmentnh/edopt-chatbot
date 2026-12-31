"""Quotes from providers' own websites: the loader, the search, and the switch. All data here is made up."""
import csv
import json
import subprocess
import sys

import pytest

import config
import load_provider_details as loader
import provider_details
import tools
from models import Provider

ROOT = config.os.path.dirname(config.os.path.abspath(config.__file__))
EFA = "Education Freedom Account Provider"
KEENE = dict(latitude=42.9337, longitude=-72.2781, grade_start=1, grade_end=8)
COLUMNS = ["edopt_id", "website", "website_status", "website_read", "website_summary", "w_ended", "w_efa",
           *sorted({c for c, _ in loader.FEATURE_COLUMNS.values() if c} | {"secular", "faith", "nature", "arts", "stem",
                                                                          "sport", "trade", "classical", "montwald"})]


def provider(i, title, **kw):
    return Provider(**{**dict(id=i, title=title, slug=f"p{i}", url=f"https://edopt.org/provider/p{i}/", styles_raw="Homeschool Activities",
                              website=f"https://p{i}.example", education_style="homeschool"), **KEENE, **kw})


def row(i, **kw):
    return {**dict.fromkeys(COLUMNS, ""), "edopt_id": str(i), "website": f"https://p{i}.example", "website_status": "ok",
            "website_read": "2026-12-31", **kw}


def answer(i, question, text, **kw):
    return {**dict(edopt_id=str(i), question=question, answer=text, form="quote", out_of_date="",
                   page=f"https://p{i}.example/{question}", read_on="2026-12-31", site_covers_several_listings=""), **kw}


def check(i, field, quote, result="ok", page="", why=""):
    return dict(edopt_id=str(i), field=field, quote=quote, result=result, page=page, why=why)


@pytest.fixture
def listings(db):
    db.add_all([
        provider(1, "Maple Barn", styles_raw=EFA),
        provider(2, "Birch Room", styles_raw="Religious School"),
        provider(3, "Cedar Hall"),
        provider(4, "Willow Online", online_only=True, education_style="online"),
        provider(5, "Far Away Farm", latitude=44.5, longitude=-71.2),
    ])
    db.commit()
    return {str(p.id): p for p in db.query(Provider).all()}


def q(text, page="https://p.example/a", **kw):
    return dict(quote=text, page=page, read_on="2026-12-31", **kw)


@pytest.fixture
def on(listings, monkeypatch, tmp_path):
    data = {
        "1": {"features": {"part_time": q("two days a week"), "nature": {"basis": "listing"}, "summer": q("summer camp")},
              "answers": {"cost": q("$50 a day", "https://p1.example/cost"), "efa": q("we accept EFA funds")}, "find_text": ""},
        "2": {"features": {"part_time": q("mornings only")}, "answers": {}, "find_text": ""},
        "4": {"features": {"live_online": q("live lessons")}, "find_text": "It teaches falconry.",
              "answers": {"what": q("birds of prey, taught live"), "schedule": q("weekday evenings", shared=True)}},
        "5": {"features": {"boarding": q("our boarding house")}, "answers": {}, "find_text": ""},
    }
    path = tmp_path / "details.json"
    path.write_text(json.dumps({"providers": data}))
    monkeypatch.setattr(config, "PROVIDER_DETAILS", True)
    monkeypatch.setattr(provider_details, "_details", {})
    provider_details.load(str(path))


def search(**kw):
    return tools.execute_tool("search_providers", {"location": "Keene", **kw})


# ---- the switch

def test_off_is_the_default_and_ignores_the_new_inputs(listings, monkeypatch):
    monkeypatch.setattr(provider_details, "_details", {"1": {"features": {}, "answers": {"cost": q("$50 a day")}}})
    assert not provider_details.is_on()
    assert search() == search(features=["part_time"], topics=["cost"])
    for name in ("search_providers", "lookup_provider"):
        tool = next(t for t in tools.TOOLS if t["name"] == name)
        assert not {"features", "topics"} & set(tool["input_schema"]["properties"])


@pytest.mark.parametrize("switch, file_text, expected", [
    ("off", '{"providers": {"1": {}}}', "False False False"),
    ("on", '{"providers": {"1": {}}}', "True True True"),
    ("on", "not json", "False False False"),
])
def test_what_the_model_is_given(tmp_path, switch, file_text, expected):
    path = tmp_path / "d.json"
    path.write_text(file_text)
    code = ("import chat, provider_details as d;"
            "s = next(t for t in chat.TOOLS if t['name'] == 'search_providers')['input_schema']['properties'];"
            "print(d.is_on(), 'features' in s, 'OWN WEBSITES' in chat.SYSTEM_BLOCKS[0]['text'])")
    env = {**config.os.environ, "PROVIDER_DETAILS": switch, "PROVIDER_DETAILS_PATH": str(path), "ANTHROPIC_API_KEY": "x"}
    out = subprocess.run([sys.executable, "-c", code], cwd=ROOT, env=env, capture_output=True, text=True)
    assert out.stdout.strip() == expected, out.stderr


# ---- search

def test_features_say_what_they_rest_on(on):
    out = search(features=["part_time"])
    assert "Maple Barn" in out and "Birch Room" in out and "Cedar Hall" not in out
    assert '"two days a week" ([their page](https://p.example/a), read December 31, 2026)' in out
    assert "never that the provider does not offer" in out


def test_the_feature_that_was_dropped_is_named(on):
    out = search(features=["part_time", "boarding"])
    assert "[NOT FOUND: boarding." in out and "Maple Barn" in out
    assert "Boarding: we have not seen this stated, ask the provider" in out


def test_asking_for_secular_never_shows_a_religious_school(on):
    out = search(features=["part_time", "secular"])
    assert "[NOT FOUND: secular." in out and "Maple Barn" in out and "Birch Room" not in out


def test_only_online_matches_are_said_to_be_online(on):
    out = search(features=["live_online"])
    assert "Willow Online" in out and "None of these is within 20 miles of Keene" in out


def test_efa_only_still_means_the_edopt_tag(on, listings):
    provider_details._details["3"] = {"features": {"part_time": q("part time")}, "answers": {"efa": q("EFA approved")}}
    out = search(features=["part_time"], efa_only=True)
    assert "Maple Barn" in out and "Cedar Hall" not in out
    assert "we accept EFA funds" not in out
    assert "we accept EFA funds" in search(efa_only=True, topics=["efa"])


def test_keyword_finds_words_on_the_website_but_never_repeats_the_notes(on):
    out = search(keyword="falconry school")
    assert "Willow Online" in out and "not in its EdOpt listing" in out and "birds of prey" in out
    assert "It teaches falconry" not in out
    assert "Willow Online" in tools.execute_tool("search_providers", {"location": "New Hampshire", "keyword": "falconry"})


def test_the_word_school_does_not_match_every_school(on, db):
    db.add_all([provider(6, "Elm School"), provider(7, "Night Sky", description="Quran studies")])
    db.commit()
    out = search(keyword="Muslim school")
    assert "Night Sky" in out and "Elm School" not in out


def test_statewide_search_lists_local_matches(on):
    out = tools.execute_tool("search_providers", {"location": "NH", "features": ["boarding"]})
    assert "Far Away Farm" in out and "our boarding house" in out and "Maple Barn" not in out


def test_a_provider_saying_no_is_not_found_by_the_word(on):
    provider_details._details["3"] = {"features": {}, "answers": {"aid": q("We don't offer scholarships")}}
    assert "Cedar Hall" not in search(keyword="scholarships")


def test_unknown_features_are_ignored(on):
    assert search(features=["wizardry"]) == search()


# ---- lookup

def lookup(name, **kw):
    return tools.execute_tool("lookup_provider", {"name": name, **kw})


def test_lookup_quotes_only_what_was_asked(on):
    out = lookup("Maple Barn", topics=["cost", "ages"])
    assert '"$50 a day" ([their page](https://p1.example/cost), read December 31, 2026)' in out
    assert "Ages: we do not have this, ask the provider" in out
    assert "EFA funds" not in out
    plain = lookup("Maple Barn")
    assert "$50" not in plain and "(topics): cost" in plain and "efa" not in plain.split("(topics)")[1]


def test_a_site_shared_by_several_locations_says_so(on):
    assert "covers several locations" in lookup("Willow Online", topics=["schedule"])


def test_old_answers_about_openings_are_not_shown(on, monkeypatch):
    from datetime import date
    entry = provider_details._details["1"]["answers"]
    entry["openings"] = {**q("three spots left"), "read_on": date.today().isoformat()}
    assert "three spots left" in lookup("Maple Barn", topics=["openings"])
    entry["openings"]["read_on"] = "2020-01-01"
    assert "Openings: we do not have this" in lookup("Maple Barn", topics=["openings"])


# ---- the loader

def build(listings, rows, answers=(), checks=()):
    return loader.build(rows, answers, listings, checks)[0]


def test_providers_that_are_left_out(listings):
    rows = [row(1), row(2, w_ended="closed"), row(3, website_status="unread"), row(4), row(99),
            row(5, website="https://someone-else.example")]
    out = build(listings, rows, checks=[check(4, "*", "", "drop")])
    assert set(out) == {"1"}


def test_quotes_that_are_left_out(listings):
    answers = [
        answer(1, "schedule", "Mondays at nine"),
        answer(1, "openings", "Spots open for 2020", out_of_date="yes"),
        answer(1, "apply", "Call 603-555-0100"),
        answer(1, "ages", "Ask Susan Example about ages"),
        answer(1, "special", "write to [email]"),
        answer(1, "cost", "$10"),
        answer(1, "who", "Someone"),
        answer(2, "cost", "$20"),
        answer(3, "schedule", "wrong words"),
    ]
    out = build(listings, [row(1), row(2), row(3)], answers,
                [check(2, "cost", "$20"), check(3, "schedule", "wrong words", "drop")])
    assert set(out["1"]["answers"]) == {"schedule"}
    assert out["2"]["answers"]["cost"]["quote"] == "$20"
    assert out["3"]["answers"] == {}


def test_contact_details_already_on_the_listing_are_fine():
    assert loader.personal_details("Call (603) 555-0100", "Phone 603.555.0100") == ""
    assert loader.personal_details("write a@b.org", "") == "email"
    assert loader.personal_details("with Coach Example", "") == "name"
    assert loader.personal_details("at St. Joseph School, $1,000 to $2,000 a year", "") == ""


def test_features_need_a_page_and_keep_their_basis(listings):
    rows = [row(1, w_part_time="two days", w_summer="camp", w_self_paced="own pace", w_efa="takes EFA", nature="text", arts="text")]
    out = build(listings, rows, [answer(1, "schedule", "two days a week")],
                [check(1, "w_self_paced", "own pace", page="https://p1.example/x"), check(1, "arts", "text", "drop")])["1"]
    assert out["features"]["part_time"]["page"] == "https://p1.example/schedule"
    assert out["features"]["self_paced"]["page"] == "https://p1.example/x"
    assert out["features"]["nature"] == {"basis": "listing"}
    assert set(out["features"]) == {"part_time", "self_paced", "nature"}
    assert "efa" not in out["answers"]


def test_a_price_in_either_spreadsheet_counts(listings):
    out = build(listings, [row(1, w_price_stated="$5 a class"), row(2), row(3)],
                [answer(1, "what", "x"), answer(2, "cost", "$9 a day"), answer(3, "cost", "No tuition")],
                [check(1, "w_price_stated", "$5 a class", page="https://p1.example/x"), check(2, "cost", "$9 a day"),
                 check(3, "cost", "No tuition")])
    assert out["1"]["answers"]["cost"]["quote"] == "$5 a class"
    assert out["2"]["features"]["states_price"]["quote"] == "$9 a day"
    assert "states_price" not in out["3"]["features"]


def test_what_a_page_leaves_out_is_not_searchable(listings):
    out = build(listings, [row(1, website_summary="It teaches pottery. The page does not state financial aid.")],
                [answer(1, "schedule", "Mondays")])
    assert out["1"]["find_text"] == "It teaches pottery."


def test_a_good_file_is_never_replaced_by_a_smaller_one(tmp_path):
    path = str(tmp_path / "d.json")
    many = {str(i): {"answers": {"what": q("x")}, "features": {}} for i in range(10)}
    loader.write(many, path)
    for bad in ({}, {"1": {"answers": {}, "features": {}}}, dict(list(many.items())[:5])):
        with pytest.raises(loader.Refused):
            loader.write(bad, path)
    assert len(json.load(open(path))["providers"]) == 10
    loader.write(dict(list(many.items())[:9]), path)
    assert len(json.load(open(path))["providers"]) == 9
    assert len(json.load(open(path + ".previous"))["providers"]) == 10


def test_the_command_reads_the_two_spreadsheets(listings, tmp_path, capsys):
    out = tmp_path / "out.json"
    assert loader.main([str(tmp_path), "--out", str(out)]) == 1
    for name, rows in (("edopt-providers.csv", [row(1)]), ("edopt-provider-answers.csv", [answer(1, "what", "Wood carving")])):
        with open(tmp_path / name, "w", newline="") as f:
            w = csv.DictWriter(f, rows[0])
            w.writeheader()
            w.writerows(rows)
    assert loader.main([str(tmp_path), "--out", str(out)]) == 0
    assert json.load(open(out))["providers"]["1"]["answers"]["what"]["quote"] == "Wood carving"
    assert "1 providers, 1 facts" in capsys.readouterr().out


def test_two_words_for_one_faith_and_the_wrong_type_still_find_it(on, db):
    provider_details._details["4"]["answers"]["what"] = q("Quran reading, taught live")
    for place in ("Keene", "NH"):
        out = tools.execute_tool("search_providers", {"location": place, "keyword": "Muslim Islamic", "style": "private"})
        assert "Willow Online" in out and "No private listing matches" in out, place
        assert "Maple Barn" not in out


def test_nothing_of_any_type_still_says_none_found(on):
    out = search(keyword="zymurgy", style="private")
    assert out.startswith("No providers found")


def test_k12_is_found_however_it_is_written(on, db):
    db.add(provider(8, "Prairie State University K12"))
    db.commit()
    for name in ("Prairie State K-12", "Prairie State K12", "Prairie State University K-12"):
        assert "Prairie State University K12" in tools.execute_tool("lookup_provider", {"name": name}), name
