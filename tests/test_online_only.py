"""Only a real tick, or an online style, makes a provider online-only."""
import pytest

import wp_client


def provider(monkeypatch, online_only, styles=()):
    item = {"id": 1, "slug": "a", "link": "https://edopt.org/provider/a/", "title": {"rendered": "A"},
            "content": {"rendered": ""}, "style": list(styles), "acf": {"online_only": online_only}}
    monkeypatch.setattr(wp_client, "_fetch_paginated", lambda *a, **k: [item])
    return wp_client.fetch_all_providers({5: {"name": "Online", "slug": "online"}})[0]


@pytest.mark.parametrize("value,online", [
    (["TRUE"], False), ([], False), ("", False), (None, False), (False, False), (["Online Only?"], True),
])
def test_the_box(monkeypatch, value, online):
    assert provider(monkeypatch, value)["online_only"] is online


def test_an_online_style_still_counts(monkeypatch):
    assert provider(monkeypatch, ["TRUE"], styles=[5])["online_only"] is True
