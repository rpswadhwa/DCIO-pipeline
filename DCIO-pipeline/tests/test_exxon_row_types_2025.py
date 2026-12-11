"""(2026-12-11) ExxonMobil Pension Plan 2025: the registry's row_asset_types type the cash /
FX / margin / collateral lines, CDX/CDS swaps, commercial paper, insurance contracts and the
untyped stock names, so none reach the mutual fund table as blank-typed rows."""
import re
import src.schedule_4i_text_parser as sp

PID = "135409005-001"


def _type(name):
    rules = sp.PLAN_PARSERS[PID]["row_asset_types"] + sp._FCV_ASSET_TYPES
    return next((label for pat, label in rules if re.search(pat, name)), "")


def test_untyped_2025_rows_now_typed():
    cases = {
        "United States dollar - Pending foreign exchange purchases -": "Cash",
        "Euro - Cash Collateral Due to/from CCP Broker -": "Cash",
        "Australian dollar - Variation Margin -": "Cash",
        "United States dollar - Futures initial margin -": "Cash",
        "OTC DERIVATIVE CASH COLL PAY TO CITIBANK - 12/31/2040": "Cash",
        "TBA COLLATERAL PAYABLE TO MORGAN STANLEY - 12/31/2050": "Cash",
        "CDX CHASUS33 20/12/2030 SELL ITRAXX EUROPE CROSSOVE SWPC44TD6": "Derivative",
        "ICE_CDS MSNYUS33 20/12/2030 SELL DEUTSCHE BANK AG-REGIS SWPC0NZ33": "Derivative",
        "EDISON INTL DISC COML PAPER 4/2 YRS 3&4 01-05-2026 - 1/5/2026": "Short-Term Investment Fund",
        "STEPSTONE GROUP MIDCO 2 GMBH THE (EUR) TERM LOAN SENIOR SECURED 12-04-2031 - 12/4/2031": "Bond",
        "GAC MET LIFE SEPARATE ACCOUNT #377 ACCESS TO CORE LAGB FD RATE TBA MAT -": "Separate Account",
        "&&&PRUDENTIAL CONTRACT VALUE": "Insurance General Account",
        "GE AEROSPACE": "Common Stock",
        "CAMDEN PPTY TR SH BEN INT": "Common Stock",
        "MFO PIMCO LONG DURATION": "Mutual Fund",
        "MFB NORTHERN INSTL FDS TREAS PORT": "Money Market Fund",
    }
    for name, want in cases.items():
        assert _type(name) == want, name
