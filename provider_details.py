"""
What providers say on their own websites, read by an EdOpt volunteer.

load_provider_details.py writes the file this reads (config.PROVIDER_DETAILS_PATH, never in git).
Off unless PROVIDER_DETAILS=on in .env. A blank always means "not stated", never "no".
"""
import copy
import json
import logging
import re
from datetime import date

import config

logger = logging.getLogger(__name__)

# feature: (words for a parent, EdOpt tags that show it). The website column of the same
# name, or a flag from the EdOpt description, is worked out by load_provider_details.py.
FEATURES = {
    "part_time": ("part time", ()),
    "full_time": ("full time", ()),
    "secular": ("secular", ()),
    "faith_based": ("faith based", ("religious school",)),
    "special_needs": ("special needs support", ("special education",)),
    "summer": ("summer program", ()),
    "boarding": ("boarding", ()),
    "live_online": ("live online teaching", ()),
    "self_paced": ("self paced", ()),
    "states_price": ("states a price", ()),
    "free": ("no cost to families", ()),
    "financial_help": ("financial help", ()),
    "homeschool_group": ("homeschool group", ("homeschool groups",)),
    "homeschool_activity": ("homeschool activity", ("homeschool activities",)),
    "tutoring": ("tutoring", ("tutoring",)),
    "learning_center": ("learning center", ("learning center", "microschool")),
    "microschool": ("microschool", ("microschool",)),
    "nature": ("nature or outdoors", ()),
    "arts": ("arts", ()),
    "stem": ("STEM", ()),
    "sports": ("sports", ()),
    "trades": ("trades", ("career & technical centers", "career &amp; technical centers")),
    "classical": ("classical", ()),
    "montessori_waldorf": ("Montessori or Waldorf", ()),
    "learner_led": ("child led", ()),
    "hands_on": ("hands on", ()),
}
# A listing that states one of these is not offered when the family asked for the other.
OPPOSITE = {"secular": "faith_based", "faith_based": "secular"}

# topic: (words for a parent, question names in the answers file)
TOPICS = {
    "about": ("What it offers", ("what",)),
    "cost": ("Cost", ("cost",)),
    "financial_help": ("Financial help", ("aid",)),
    "schedule": ("Schedule", ("schedule",)),
    "ages": ("Ages", ("ages",)),
    "apply": ("How to apply", ("apply",)),
    "openings": ("Openings", ("openings",)),
    "special_needs": ("Special needs", ("special",)),
    "efa": ("EFAs", ("efa",)),
}

OPENINGS_DAYS = 90

# Words that say "a provider" and nothing about which one.
GENERIC_WORDS = {"school", "schools", "program", "programs", "class", "classes", "lesson", "lessons",
                 "provider", "providers", "academy", "for", "and", "the", "a", "in", "of"}
SAYS_NOT = re.compile(r"\b(?:not|no|never|without|nor|cannot|unable)\b|n['’]t\b", re.I)
KEYWORD_SYNONYMS = {
    "muslim": ["quran", "islamic"],
    "islam": ["quran", "muslim"],
    "islamic": ["quran", "muslim"],
    "jewish": ["hebrew", "torah"],
}

_details = {}


def load(path=None) -> dict:
    """Read the file. A missing or broken one leaves the chatbot working as if switched off."""
    global _details
    path = path or config.PROVIDER_DETAILS_PATH
    try:
        with open(path, encoding="utf-8") as f:
            _details = json.load(f)["providers"]
    except (OSError, ValueError, KeyError) as e:
        logger.error(f"Provider details are switched on but {path} could not be read: {e}")
        _details = {}
    return _details


def is_on() -> bool:
    return bool(config.PROVIDER_DETAILS and _details)


def get(p) -> dict:
    return _details.get(str(p.id), {}) if is_on() else {}


# ---- features

def evidence(p, feature: str) -> dict | None:
    """Why a listing counts as having a feature, or None when nothing states it."""
    tags = {t.strip().lower() for t in (p.styles_raw or "").split(",")}
    quote = get(p).get("features", {}).get(feature)
    if quote and quote.get("quote"):
        return quote
    for tag in FEATURES[feature][1]:
        if tag in tags:
            return {"basis": f"EdOpt tag: {tag.replace('&amp;', '&').title()}"}
    return {"basis": "EdOpt listing"} if quote else None


def has_features(p, wanted, dropped=()) -> bool:
    if any(evidence(p, f) is None for f in wanted):
        return False
    # Asked for secular, never offer one that says it is religious (and the reverse).
    return not any(evidence(p, OPPOSITE[f]) for f in (*wanted, *dropped) if f in OPPOSITE)


def clean_choice(values, allowed, most=5) -> list:
    if isinstance(values, str):
        values = [values]
    return [v for v in dict.fromkeys(values or []) if v in allowed][:most]


def words(features) -> str:
    return ", ".join(FEATURES[f][0] for f in features)


# ---- keyword search

def _words(text: str) -> list:
    return re.findall(r"[a-z0-9]+", (text or "").lower())


def telling_words(keyword: str) -> list:
    return [w for w in _words(keyword) if w not in GENERIC_WORDS]


def title_words(keyword: str) -> str:
    """What to compare with provider names. "muslim school" is close to every "... school", so drop such words."""
    return (" ".join(telling_words(keyword)) if is_on() else "") or keyword


def website_match(p, keyword: str) -> bool:
    """True when every telling word of the keyword starts a word on the provider's website or listing."""
    wanted = telling_words(keyword)
    d = get(p)
    if not wanted or not d:
        return False
    texts = [a["quote"] for a in d.get("answers", {}).values()]
    texts += [f["quote"] for f in d.get("features", {}).values() if f.get("quote")]
    # "We do not offer financial aid" must not be found by "financial aid".
    texts = [t for t in texts if not SAYS_NOT.search(t)]
    have = set(_words(" ".join([*texts, d.get("find_text", ""), p.title or "", p.description or ""])))
    # The model often sends several words for one thing ("Muslim Islamic"), so a related word counts too.
    return all(any(h.startswith(x) for h in have for x in (w, *KEYWORD_SYNONYMS.get(w, ()))) for w in wanted)


# ---- what the model is shown

def _still_good(topic: str, q: dict) -> bool:
    """Openings change with the season, so an old answer about them is worse than none."""
    if topic != "openings":
        return True
    try:
        return (date.today() - date.fromisoformat(q.get("read_on"))).days <= OPENINGS_DAYS
    except (TypeError, ValueError):
        return False


def _day(iso: str) -> str:
    try:
        d = date.fromisoformat(iso)
        return f"{d:%B} {d.day}, {d.year}"
    except (TypeError, ValueError):
        return "an unknown date"


def _quote(q: dict) -> str:
    text = f"\"{q['quote']}\" ([their page]({q['page']}), read {_day(q.get('read_on'))})"
    if q.get("shared"):
        text += " [this website covers several locations, so it may describe another one]"
    return text


def _label(feature: str) -> str:
    text = FEATURES[feature][0]
    return text[0].upper() + text[1:]


def feature_lines(p, features, dropped=()) -> list:
    out = []
    for f in features:
        e = evidence(p, f)
        if e:
            label = _label(f)
            out.append(f"{label}: their website says {_quote(e)}" if e.get("quote") else f"{label}: {e['basis']}")
    out += [f"{_label(f)}: we have not seen this stated, ask the provider"
            for f in dropped if evidence(p, f) is None]
    return out


def topic_lines(p, topics) -> list:
    d = get(p)
    answers = d.get("answers", {})
    out = []
    for t in topics:
        label, questions = TOPICS[t]
        found = [answers[q] for q in questions if q in answers and _still_good(t, answers[q])]
        out += [f"{label}, in the provider's words: {_quote(a)}" for a in found]
        if not found:
            out.append(f"{label}: we do not have this, ask the provider")
    return out


def more_topics(p) -> str:
    """Names the topics there are quotes for, so the model can ask. EFAs are left out on purpose."""
    answers = get(p).get("answers", {})
    have = [t for t, (_, qs) in TOPICS.items() if t != "efa" and any(q in answers and _still_good(t, answers[q]) for q in qs)]
    return f"Quotes from their website available on request (topics): {', '.join(have)}" if have else ""


NOTE = (
    "\n[FROM PROVIDERS' WEBSITES: repeat quotes word for word with the page link and the date read, and suggest "
    "confirming with the provider. Where we do not have something, say \"I don't have their price\" (or schedule, or "
    "openings): never that the provider does not offer, state, post or publish it.]"
)
WEBSITE_MATCH_LINE = (
    "Found by a word on its website, not in its EdOpt listing. Do not say what it offers beyond what is shown here"
)


def website_match_lines(p) -> list:
    return [WEBSITE_MATCH_LINE] + (topic_lines(p, ["about"]) if "what" in get(p).get("answers", {}) else [])


PROMPT = """

WHAT PROVIDERS SAY ON THEIR OWN WEBSITES:
- When a family asks for something in the features list of search_providers (part time, secular, summer, and so on), pass it in features rather than keyword. When they ask about cost, schedule, ages, applying, openings, financial help or special needs, pass those topics to lookup_provider or search_providers. Pass only what they asked about.
- Give a provider's words as an exact quote with its page link and the date it was read, and say once to confirm with the provider. Do not add up, convert or compare prices, and do not guess whether a price is per week, month or year. A price quote may cover only one program or age group: say so and point to the page for the rest.
- What we have is incomplete: some websites could not be read. When something is missing, say "I don't have their price" (or schedule, openings, aid). NEVER say a provider does not offer it, and never say it is not on their website, not stated online or not posted. That goes for summaries too: write "I have prices for two of these", not "most don't post prices" or "where it's posted".
- Before saying you don't have something about a provider, look it up: call lookup_provider with that topic. When the question is about several providers you named, look up each one, all in the same step, and never answer for one you did not look up.
- When the result starts with NOT FOUND, tell the family which part of their request we could not find before listing the providers.
- Pass the efa topic only when the family asked about EFAs. A provider's own words about EFAs are not proof that it is approved now."""


def with_details(tools: list) -> list:
    """The tool list with the extra inputs. The original list is left alone."""
    tools = copy.deepcopy(tools)
    topics = {
        "type": "array",
        "items": {"type": "string", "enum": list(TOPICS)},
        "description": (
            "What the user asked about each provider. Adds exact quotes from the providers' own websites, with the "
            "page link and the date read. Pass only what was asked; pass 'efa' only when the user asked about EFAs."
        ),
    }
    for tool in tools:
        if tool["name"] == "search_providers":
            tool["input_schema"]["properties"]["features"] = {
                "type": "array",
                "items": {"type": "string", "enum": list(FEATURES)},
                "description": (
                    "Things the family needs; returns providers whose EdOpt listing or own website states all of "
                    "them, with the words it rests on. If none states them all, the result says which was dropped. "
                    "Use efa_only, not this, for EFAs."
                ),
            }
            tool["input_schema"]["properties"]["topics"] = topics
        elif tool["name"] == "lookup_provider":
            tool["input_schema"]["properties"]["topics"] = topics
    return tools


if config.PROVIDER_DETAILS:
    load()
