"""Decisions EdOpt has already made about items the monthly provider audit flags.

The audit compares the directory with state data every month, so anything EdOpt
chose to leave alone (a name the school itself uses, an address that is right for
the listing) would come back on every report. audit_decisions.json records those
choices; apply_decisions() drops the matching items and says which ones it dropped.
"""
import json
import os

PROVIDER_CATEGORIES = ("closures", "renames", "address_changes", "not_on_np_list")
DOE_CATEGORIES = ("missing_public", "missing_nonpublic")
DEFAULT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "audit_decisions.json")


def load_decisions(path=DEFAULT_PATH):
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return json.load(f).get("decisions", [])


def _matches(decision, item):
    cat = decision.get("category")
    doe_id = decision.get("doe_id")
    item_doe = str((item.get("doe") or {}).get("doe_id", ""))
    if cat in PROVIDER_CATEGORIES:
        if decision.get("provider_id") is None:
            return False
        if str(item["p"].get("id")) != str(decision["provider_id"]):
            return False
        return doe_id is None or item_doe == str(doe_id)
    if cat in DOE_CATEGORIES:
        return doe_id is not None and item_doe == str(doe_id)
    return False


def apply_decisions(doe, decisions=None):
    """Remove already-decided items from the compare_doe() result, in place.

    Returns the labels of the decisions that matched something this run.
    """
    if decisions is None:
        decisions = load_decisions()
    used = []
    for d in decisions:
        cat = d.get("category")
        if cat not in doe or not isinstance(doe[cat], list):
            continue
        kept = [item for item in doe[cat] if not _matches(d, item)]
        if len(kept) != len(doe[cat]):
            doe[cat] = kept
            used.append(d.get("label") or f"{cat} {d.get('provider_id') or d.get('doe_id')}")
    return used


def decisions_note(used):
    if not used:
        return ""
    return (f"{len(used)} item(s) left out because EdOpt already decided on them "
            f"(audit_decisions.json): " + "; ".join(used))
