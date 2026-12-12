"""Tests for the forum parsing helpers, which need no database or network."""
from epic_parse.sources.blizzard_forums import categories_from_json, clean_text, realm_from_username, split_quotes


def test_clean_text_fixes_encoding_and_whitespace():
    assert clean_text("canâ€™t   stop\n\n now") == "can't stop now"
    assert clean_text(None) == ""


def test_split_quotes_separates_quoted_posts():
    html = (
        '<aside class="quote" data-username="Someone" data-post="3">'
        "<blockquote><p>10/28/2018 09:08 PMPosted by Someone the quoted part</p></blockquote></aside>"
        "<p>my reply</p>"
    )
    body, quotes = split_quotes(html)
    assert body == "my reply"
    assert quotes == [{"user": "Someone", "post_number": "3", "text": "the quoted part"}]


def test_split_quotes_handles_bare_blockquotes_and_empty_posts():
    body, quotes = split_quotes("<blockquote>old</blockquote><p>new</p>")
    assert body == "new"
    assert quotes == [{"user": None, "post_number": None, "text": "old"}]
    assert split_quotes(None) == ("", [])


def test_realm_from_username():
    assert realm_from_username("Rozzezz-malganis") == "malganis"
    assert realm_from_username("Someone-wyrmrest-accord-3387509") == "wyrmrest-accord"
    assert realm_from_username("Someone-area-52") == "area-52"
    assert realm_from_username("Someone") is None
    assert realm_from_username(None) is None


def test_categories_from_json_denies_realms_and_listed_names():
    data = {"category_list": {"categories": [
        {"id": 1, "name": "Gameplay", "slug": "gameplay", "subcategory_list": [
            {"id": 2, "name": "Area 52", "slug": "area-52", "category_metadata": {"is_realm": True}},
        ]},
        {"id": 3, "name": "Off-Topic", "slug": "off-topic", "subcategory_list": [
            {"id": 4, "name": "Anything", "slug": "anything"},
        ]},
    ]}}
    cats = categories_from_json(data)
    assert cats[1] == {"name": "Gameplay", "slug": "gameplay", "parent": None, "denied": False}
    assert cats[2]["denied"] and cats[2]["parent"] == "Gameplay"
    assert cats[3]["denied"] and cats[4]["denied"]
    assert categories_from_json(None) == {}
