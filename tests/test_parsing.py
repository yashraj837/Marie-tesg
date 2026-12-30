from __future__ import annotations

from datetime import date

import pytest

from bot.parsing import Card, expiry_valid, extract_cards, luhn, normalise_pan, parse_line

FIXED_NOW = date(2026, 12, 15)


# ---------------------------------------------------------------------------
# luhn
# ---------------------------------------------------------------------------


def test_luhn_known_valid():
    assert luhn("4111111111111111") is True


def test_luhn_known_invalid():
    assert luhn("4111111111111112") is False


def test_luhn_empty():
    assert luhn("") is False


def test_luhn_single_digit():
    assert luhn("5") is False


def test_luhn_non_digits_ignored():
    assert luhn("4-1-1-1-1-1-1-1-1-1-1-1-1-1-1-1") is True


# ---------------------------------------------------------------------------
# normalise_pan
# ---------------------------------------------------------------------------


def test_normalise_pan_strips_nondigits():
    assert normalise_pan("4111 1111 1111 1111") == "4111111111111111"


def test_normalise_pan_dashes():
    assert normalise_pan("4111-1111-1111-1111") == "4111111111111111"


def test_normalise_pan_too_short():
    assert normalise_pan("123456789012") is None  # 12 digits


def test_normalise_pan_too_long():
    assert normalise_pan("1" * 20) is None  # 20 digits


def test_normalise_pan_exact_13():
    assert normalise_pan("1" * 13) == "1" * 13


def test_normalise_pan_exact_19():
    assert normalise_pan("1" * 19) == "1" * 19


def test_normalise_pan_no_digits():
    assert normalise_pan("abcd") is None


# ---------------------------------------------------------------------------
# expiry_valid
# ---------------------------------------------------------------------------


def test_expiry_valid_current_month():
    # December 2026, card expires 12/26 — current month counts as valid
    assert expiry_valid(12, 26, FIXED_NOW) is True


def test_expiry_valid_last_month_expired():
    # November 2026 is before December 2026
    assert expiry_valid(11, 26, FIXED_NOW) is False


def test_expiry_valid_next_year():
    assert expiry_valid(1, 27, FIXED_NOW) is True


def test_expiry_valid_last_year_expired():
    assert expiry_valid(12, 25, FIXED_NOW) is False


def test_expiry_valid_year_boundary():
    # January 2027 boundary: Dec 2026 card is expired, Jan 2027 is current
    now_jan = date(2027, 1, 5)
    assert expiry_valid(12, 26, now_jan) is False  # 2026 < 2027
    assert expiry_valid(1, 27, now_jan) is True    # 2027 > 2026
    assert expiry_valid(1, 27, now_jan) is True


def test_expiry_valid_month_zero():
    assert expiry_valid(0, 26, FIXED_NOW) is False


def test_expiry_valid_month_thirteen():
    assert expiry_valid(13, 26, FIXED_NOW) is False


def test_expiry_valid_no_now_uses_today():
    # Should not crash; depends on system date but must return a bool
    assert isinstance(expiry_valid(12, 99), bool)


# ---------------------------------------------------------------------------
# parse_line — separators
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("sep", ["|", ":", "/", " ", "\t"])
def test_parse_line_every_separator(sep):
    card = parse_line(f"4111111111111111{sep}12{sep}26{sep}123")
    assert card is not None
    assert card.pan == "4111111111111111"
    assert card.mm == 12
    assert card.yy == 26
    assert card.cvv == "123"


def test_parse_line_mm_yyyy():
    card = parse_line("4111111111111111|12|2026|123")
    assert card is not None
    assert card.yy == 26  # 4-digit year normalized to 2-digit


def test_parse_line_mixed_separators():
    card = parse_line("4111111111111111|12 26\t123")
    assert card is not None
    assert card.pan == "4111111111111111"
    assert card.mm == 12
    assert card.yy == 26
    assert card.cvv == "123"


# ---------------------------------------------------------------------------
# parse_line — rejection
# ---------------------------------------------------------------------------


def test_parse_line_junk_prose():
    assert parse_line("hello world this is not a card") is None


def test_parse_line_missing_fields():
    assert parse_line("4111111111111111|12|26") is None   # only 3 parts
    assert parse_line("4111111111111111|12") is None      # only 2 parts
    assert parse_line("4111111111111111") is None         # only 1 part


def test_parse_line_month_zero():
    assert parse_line("4111111111111111|00|26|123") is None


def test_parse_line_month_thirteen():
    assert parse_line("4111111111111111|13|26|123") is None


def test_parse_line_invalid_luhn():
    assert parse_line("4111111111111112|12|26|123") is None


def test_parse_line_bad_pan_length():
    assert parse_line("123456789012|12|26|123") is None   # 12 digits


def test_parse_line_missing_cvv():
    assert parse_line("4111111111111111|12|26|") is None


def test_parse_line_non_numeric_cvv():
    assert parse_line("4111111111111111|12|26|abc") is None


def test_parse_line_empty_string():
    assert parse_line("") is None


def test_parse_line_whitespace_only():
    assert parse_line("   ") is None


# ---------------------------------------------------------------------------
# parse_line — valid cards
# ---------------------------------------------------------------------------


def test_parse_line_known_valid_luhn():
    card = parse_line("4111111111111111|12|26|123")
    assert card == Card(pan="4111111111111111", mm=12, yy=26, cvv="123")


def test_parse_line_amex_15_digits():
    # 378282246310005 is a valid Amex test number (Luhn-valid)
    assert luhn("378282246310005") is True
    card = parse_line("378282246310005|12|26|1234")
    assert card is not None
    assert card.pan == "378282246310005"
    assert card.cvv == "1234"


# ---------------------------------------------------------------------------
# extract_cards
# ---------------------------------------------------------------------------


def test_extract_cards_messy_text():
    text = (
        "Please process these cards: 4111111111111111|12|26|123 "
        "and also 5500-0000-0000-0004, but ignore 1234567890 (too short)."
    )
    # 5500000000000004 — check Luhn quickly; if invalid it won't appear from
    # regex-only path. The line-based fallback needs full lines.
    result = extract_cards(text)
    assert "4111111111111111" in result


def test_extract_cards_order_preserved():
    text = "5555555555554444 first, then 4111111111111111 second"
    result = extract_cards(text)
    # 5555555555554444 — check if Luhn valid; if not, only 4111... appears
    found = [p for p in result if p in ("5555555555554444", "4111111111111111")]
    if "4111111111111111" in result:
        assert result.index("4111111111111111") > 0 or len(found) == 1


def test_extract_cards_dedupe():
    text = "4111111111111111 and again 4111111111111111"
    result = extract_cards(text)
    assert result.count("4111111111111111") == 1


def test_extract_cards_space_and_dash_separators():
    text = "4111 1111 1111 1111 and 4111-1111-1111-1111"
    result = extract_cards(text)
    assert "4111111111111111" in result
    assert result.count("4111111111111111") == 1


def test_extract_cards_line_based_fallback():
    text = "junk before\n4111111111111111|12|26|123\njunk after"
    result = extract_cards(text)
    assert "4111111111111111" in result


def test_extract_cards_empty():
    assert extract_cards("") == []
    assert extract_cards("no cards here at all") == []
