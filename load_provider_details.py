#!/usr/bin/env python3
"""
Build the file provider_details.py reads, from the volunteer's two spreadsheets.

Usage: python3 load_provider_details.py FOLDER [--checks checked.csv] [--out FILE] [--keep-unchecked]

FOLDER holds edopt-providers.csv and edopt-provider-answers.csv. checked.csv is our own review
(columns edopt_id, field, quote, result, page, why): "drop" removes a quote, or the whole provider
when field is "*"; "ok" confirms it and may give its page. Quotes about money (cost, financial help,
EFAs, prices) are used only when confirmed, unless --keep-unchecked.

Run it again for every new export, then restart the service. It never replaces a good file with an
empty or much smaller one, and keeps the last one as FILE.previous. None of these files go in git.
"""
import argparse
import collections
import csv
import json
import os
import re
import sys
from urllib.parse import urlparse

from config import PROVIDER_DETAILS_PATH
from provider_details import SAYS_NOT

ANSWER_QUESTIONS = ("what", "cost", "aid", "schedule", "ages", "apply", "openings", "special")
# feature: (column with a website quote, columns that say "text" when the EdOpt description shows it)
FEATURE_COLUMNS = {
    "part_time": ("w_part_time", ()), "full_time": ("w_full_time", ()),
    "secular": ("w_secular", ("secular",)), "faith_based": ("w_faith", ("faith",)),
    "special_needs": ("w_special_needs", ()), "summer": ("w_summer", ()), "boarding": ("w_boarding", ()),
    "live_online": ("w_live_online", ()), "self_paced": ("w_self_paced", ()),
    "states_price": ("w_price_stated", ()), "free": ("w_free", ()), "financial_help": ("w_aid", ()),
    "learner_led": ("w_learner_led", ()), "hands_on": ("w_project_based", ()),
    "nature": (None, ("nature",)), "arts": (None, ("arts",)), "stem": (None, ("stem",)),
    "sports": (None, ("sport",)), "trades": (None, ("trade",)), "classical": (None, ("classical",)),
    "montessori_waldorf": (None, ("montwald",)),
}
MONEY = {"cost", "aid", "w_price_stated", "w_aid", "w_efa", "w_free"}
KEEP_SHARE = 0.8  # a new file with less than this share of the old one is refused

EMAIL = re.compile(r"[\w.+-]+\s?@\s?[\w-]+\.\w+")
PHONE = re.compile(r"(?:\+?1[\s.-]?)?\(?\b\d{3}\)?[\s.-]?\d{3}[\s.-]?\d{4}\b")
REMOVED = re.compile(r"\[(?:phone|email|name|address)[^\]]*\]", re.I)
HONORIFIC = re.compile(r"\b(?:Mr|Mrs|Ms|Miss|Dr|Fr|Rev|Coach|Sensei|Sister|Pastor|Principal|Director)\b\.?\s+[A-Z][a-z]+")
FIRST_NAMES = set(
    "Aaron Abby Adam Alan Alex Alexandra Alice Alicia Alison Allison Amanda Amber Amy Andrea Andrew Angela Anita Ann Anna "
    "Anne Anthony Ashley Barbara Becky Ben Benjamin Beth Betsy Bill Bob Bonnie Brandon Brenda Brian Bruce Caitlin Carl "
    "Carol Caroline Carolyn Carrie Catherine Cathy Charles Cheryl Chris Christina Christine Christopher Cindy Claire "
    "Colleen Courtney Craig Crystal Cynthia Dan Daniel Danielle Dave David Dawn Deb Debbie Deborah Denise Dennis Diana "
    "Diane Don Donald Donna Doug Douglas Ed Edward Eileen Elaine Elizabeth Ellen Emily Eric Erica Erin Eva Frank Gail "
    "Gary George Gina Greg Gregory Hannah Heather Heidi Helen Holly Jack Jackie Jacob James Jamie Jan Jane Janet Janice "
    "Jason Jay Jean Jeff Jeffrey Jen Jenna Jennifer Jenny Jeremy Jessica Jill Jim Jo Joan Joanne Jodi Jody Joe John "
    "Jon Jonathan Joseph Josh Joshua Joyce Judith Judy Julia Julie Justin Karen Kate Katherine Kathleen Kathy Katie "
    "Keith Kelly Ken Kenneth Kerry Kevin Kim Kimberly Kris Kristen Kristin Kyle Larry Laura Lauren Laurie Leah Leslie "
    "Linda Lisa Lori Lynn Marcia Margaret Maria Marie Mark Martha Martin Mary Matt Matthew Megan Melanie Melissa "
    "Michael Michele Michelle Mike Molly Nancy Natalie Nate Nathan Nicholas Nick Nicole Pam Pamela Pat Patricia Patrick "
    "Paul Paula Peter Phil Philip Rachel Ralph Rebecca Renee Richard Rick Rob Robert Robin Roger Ron Ronald Rose Russell "
    "Ruth Ryan Sally Sam Samantha Sandra Sandy Sara Sarah Scott Sean Shannon Sharon Sheila Shelley Sherry Stacey Stacy "
    "Stephanie Stephen Steve Steven Sue Susan Tammy Tara Ted Teresa Terry Theresa Thomas Tim Timothy Tina Todd Tom Tracy "
    "Valerie Vanessa Vicki Victoria Wendy William Zachary".split()
)
NAME = re.compile(r"(?<!St\. )(?<!Saint )(?<!St )\b([A-Z][a-z]+)(?=(\s+(?:[A-Z]\.\s+)?[A-Z][a-z]+))")


class Refused(Exception):
    pass


def personal_details(text: str, public: str = "") -> str:
    """'email', 'phone' or 'name' when the text holds one the public listing does not show, else ''."""
    def digits(s):
        return re.sub(r"\D", "", s)[-10:]

    if REMOVED.search(text):
        return "contact details were cut out of it"
    if any(m.group().replace(" ", "").lower() not in public.lower() for m in EMAIL.finditer(text)):
        return "email"
    if any(digits(m.group()) not in re.sub(r"\D", "", public) for m in PHONE.finditer(text)):
        return "phone"
    names = [m.group() for m in HONORIFIC.finditer(text)]
    names += [m.group(1) + m.group(2) for m in NAME.finditer(text) if m.group(1) in FIRST_NAMES]
    return "name" if any(n not in public for n in names) else ""


def read_csv(path, needed):
    with open(path, encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    missing = [c for c in needed if not rows or c not in rows[0]]
    if missing:
        raise Refused(f"{path} is empty or lacks columns: {', '.join(missing)}")
    return rows


def _host(url):
    return urlparse(url or "").netloc.lower().removeprefix("www.")


def _clean(quote):
    return " ".join((quote or "").split()).strip('"').strip()


def build(rows, answers, listings, checks=(), keep_unchecked=False):
    """listings: {id: Provider}. Returns (providers, Counter of what was left out and why)."""
    left_out = collections.Counter()
    verdicts = {(c["edopt_id"], c["field"], _clean(c["quote"])): c for c in checks}
    whole = {c["edopt_id"] for c in checks if c["field"] == "*" and c["result"] == "drop"}
    by_id = collections.defaultdict(list)
    for a in answers:
        by_id[a["edopt_id"]].append(a)

    def usable(pid, field, quote, public):
        """(verdict row or None, whether the quote may be used)"""
        v = verdicts.get((pid, field, quote))
        if v and v["result"] == "drop":
            left_out["quote: dropped in our check"] += 1
            return v, False
        if field in MONEY and not keep_unchecked and not (v and v["result"] == "ok"):
            left_out["quote: about money and not confirmed"] += 1
            return v, False
        why = personal_details(quote, public)
        if why == "name" and v and v["result"] == "ok" and v.get("why") == "name is fine":
            why = ""
        if why:
            left_out[f"quote: personal details ({why})"] += 1
        return v, not why

    providers = {}
    for r in rows:
        pid = r["edopt_id"]
        listing = listings.get(pid)
        reason = (
            "no longer on edopt.org" if listing is None
            else "dropped in our check" if pid in whole
            else "website not read" if r["website_status"] != "ok"
            else "has closed" if r["w_ended"]
            else "website on the listing has changed" if _host(listing.website) != _host(r["website"])
            else ""
        )
        if reason:
            left_out[f"provider: {reason}"] += 1
            continue
        public = " ".join(filter(None, [
            listing.title, listing.description, listing.content_text, listing.contact_name,
            listing.contact_email, listing.contact_phone, listing.address,
        ]))
        d = {"answers": {}, "features": {}}
        pages = []
        for a in by_id[pid]:
            quote = _clean(a["answer"])
            if a["question"] not in ANSWER_QUESTIONS or not quote or a["form"] == "town only":
                continue
            if a["out_of_date"]:
                left_out["quote: out of date"] += 1
                continue
            if not a["page"].startswith("http"):
                left_out["quote: no page"] += 1
                continue
            _, ok = usable(pid, a["question"], quote, public)
            if ok:
                q = {"quote": quote, "page": a["page"], "read_on": a["read_on"]}
                if a["site_covers_several_listings"]:
                    q["shared"] = True
                d["answers"][a["question"]] = q
                pages.append(q)

        def website_quote(column):
            quote = _clean(r[column])
            if not quote or quote == "yes":
                return None
            v, ok = usable(pid, column, quote, public)
            if not ok:
                return None
            source = next((q for q in pages if quote in q["quote"]), {})
            page = (v or {}).get("page") or source.get("page")
            if not page:
                left_out["quote: no page"] += 1
                return None
            q = {"quote": quote, "page": page, "read_on": r["website_read"]}
            if any(a["site_covers_several_listings"] for a in by_id[pid]):
                q["shared"] = True
            return q

        for feature, (column, flags) in FEATURE_COLUMNS.items():
            q = website_quote(column) if column else None
            if q:
                d["features"][feature] = q
            elif any(r[f] == "text" and verdicts.get((pid, f, "text"), {}).get("result") != "drop" for f in flags):
                d["features"][feature] = {"basis": "listing"}
        efa = website_quote("w_efa")
        aid = d["answers"].get("aid", {})
        if not efa and re.search(r"\bEFA|Education Freedom Account", aid.get("quote", "")):
            efa = aid
        if efa:
            d["answers"]["efa"] = efa
        # The two spreadsheets do not always agree on who states a price.
        price, cost = d["features"].get("states_price"), d["answers"].get("cost")
        if price and not cost:
            d["answers"]["cost"] = price
        elif cost and not price and re.search(r"\$\s?[1-9]", cost["quote"]):
            d["features"]["states_price"] = cost
        # Only ever used to find a provider, never shown. The notes also list what a page leaves out: skip those.
        sentences = re.split(r"(?<=[.!?])\s+", r["website_summary"])
        d["find_text"] = " ".join(s for s in sentences if not SAYS_NOT.search(s) and not personal_details(s, public))
        providers[pid] = d
    return providers, left_out


def size(providers):
    return len(providers), sum(len(d["answers"]) + len(d["features"]) for d in providers.values())


def write(providers, path):
    """Replace the file in one step, unless the new one is empty or much smaller."""
    new = size(providers)
    if not all(new):
        raise Refused("nothing to write: no provider or no quote was left")
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                old = size(json.load(f)["providers"])
        except (ValueError, KeyError):
            old = (0, 0)  # a broken file is worth replacing
        if any(n < o * KEEP_SHARE for n, o in zip(new, old)):
            raise Refused(
                f"the new file has {new[0]} providers and {new[1]} facts, the one in use {old[0]} and {old[1]}. "
                f"Kept the one in use. If the drop is right, move {path} away first"
            )
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path + ".new", "w", encoding="utf-8") as f:
        json.dump({"version": 1, "providers": providers}, f, ensure_ascii=False, indent=1)
    if os.path.exists(path):
        os.replace(path, path + ".previous")
    os.replace(path + ".new", path)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("folder")
    ap.add_argument("--checks")
    ap.add_argument("--out", default=PROVIDER_DETAILS_PATH)
    ap.add_argument("--keep-unchecked", action="store_true")
    args = ap.parse_args(argv)

    from models import Provider, SessionLocal
    db = SessionLocal()
    try:
        listings = {str(p.id): p for p in db.query(Provider).all()}
    finally:
        db.close()
    try:
        if not listings:
            raise Refused("the chatbot's own listings are empty; run refresh_providers.py first")
        columns = {c for c, _ in FEATURE_COLUMNS.values() if c} | {f for _, fs in FEATURE_COLUMNS.values() for f in fs}
        rows = read_csv(os.path.join(args.folder, "edopt-providers.csv"),
                        ["edopt_id", "website", "website_status", "website_read", "website_summary", "w_ended", "w_efa",
                         *sorted(columns)])
        answers = read_csv(os.path.join(args.folder, "edopt-provider-answers.csv"),
                           ["edopt_id", "question", "answer", "form", "out_of_date", "page", "read_on",
                            "site_covers_several_listings"])
        checks = read_csv(args.checks, ["edopt_id", "field", "quote", "result", "page", "why"]) if args.checks else []
        providers, left_out = build(rows, answers, listings, checks, args.keep_unchecked)
        write(providers, args.out)
    except (Refused, OSError) as e:
        print(f"NOT CHANGED: {e}", file=sys.stderr)
        return 1
    print("Wrote {}: {} providers, {} facts".format(args.out, *size(providers)))
    for why, n in sorted(left_out.items()):
        print(f"  left out, {why}: {n}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
