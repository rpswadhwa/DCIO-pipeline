"""(2026-12-11) summary_attached: Boilermaker's 2025 print splits an amount's first digit off
("1 ,295,857", "5 06,290,663"); the pieces are rejoined so the closing line ends the run."""
from src.schedule_4i_text_parser import _sa_join_split_amounts as join


def test_split_first_digit_rejoined():
    assert join("The Carlyle Group Carlyle Power Partners II 1 ,295,857 1,623,183") == \
        "The Carlyle Group Carlyle Power Partners II 1,295,857 1,623,183"
    assert join("507,951,587 5 06,290,663") == "507,951,587 506,290,663"
    assert join("AQR Global Risk Premium Master Account Ltd. 6 5,000,000 199,044,948") == \
        "AQR Global Risk Premium Master Account Ltd. 65,000,000 199,044,948"
    assert join("17,666,287 BANK OF LABOR CKG #119671503 17,666,287 1 7,666,287") == \
        "17,666,287 BANK OF LABOR CKG #119671503 17,666,287 17,666,287"


def test_whole_amounts_untouched():
    for line in ("Acadian Fund 319,232,421 506,395,739", "725,000 AECOM 6% 8/01/33 730,134 743,024",
                 "Total 6,384,926,232 7,692,224,126"):
        assert join(line) == line


def test_boilermaker_attached_mmf_typed():
    """(2026-12-11) the detail's untyped Goldman government MMF lines are typed Money Market Fund
    (a name rule had made them MF); its GS mortgage bonds are not."""
    import re
    from src.schedule_4i_text_parser import PLAN_PARSERS
    types = PLAN_PARSERS["486168020-001"]["attached_row_asset_types"]

    def typ(text):
        return next((t for p, t in types if re.search(p, text, re.I)), "")
    assert typ("GS FINANCIAL SQUARE GOVERNMENT #465") == "Money Market Fund"
    assert typ("GS FINANCIAL SQUARE GOVERNMENT 465") == "Money Market Fund"
    assert typ("GS MTG SECS TR 2017- 3.469% 11/10/50") == ""
