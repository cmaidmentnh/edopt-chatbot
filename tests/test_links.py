"""A web address the model mistyped must not reach a family."""
from chat import check_links

URLS = ["https://edopt.org/provider/maple-valley-academy/", "https://www.maplevalleyacademy.com/", "https://birch.example/contact"]


def test_good_links_are_left_alone():
    text = ("[Maple](https://edopt.org/provider/maple-valley-academy/) | [Website](https://maplevalleyacademy.com/cost) | "
            "[Fund](https://nh.scholarshipfund.org) | [Self-Test](https://chatbot.edopt.org/self-test)")
    assert check_links(text, "see https://nh.scholarshipfund.org.", URLS) == text


def test_a_nearly_right_website_is_corrected():
    assert check_links("[Site](https://maplevaleyacademy.com/cost)", "", URLS) == "[Site](https://www.maplevalleyacademy.com/cost)"


def test_an_unknown_website_keeps_only_the_words():
    assert check_links("See [their page](https://made-up.example/x) now", "", URLS) == "See their page now"


def test_a_listing_that_does_not_exist():
    assert check_links("[Maple](https://edopt.org/provider/maple-valley-acadamy/)", "", URLS) == f"[Maple]({URLS[0]})"
    assert check_links("[Oak](https://edopt.org/provider/oak/)", "", URLS) == "Oak"


def test_other_edopt_pages_are_kept():
    text = "[Add](https://edopt.org/add-your-provider/)"
    assert check_links(text, "", URLS) == text
