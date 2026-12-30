"""Export with a stand-in for Dhan: three files, matched by time."""
import csv
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "windows"))
import export_data  # noqa: E402

T = 1798602300      # 2026-12-30 09:15 IST


class Fake:
    def contract(self, symbol):
        return "NSE", {"SECURITY_ID": "1" if "C25200" in symbol else "2", "INSTRUMENT": "OPTIDX"}, 65

    def _call(self, method, path, json):
        stamps = [T, T + 60] if json["securityId"] == "1" else [T]
        return {"timestamp": stamps, **{f: [10] * len(stamps) for f in export_data.FIELDS}}


assert export_data.symbols("Nifty", "25200", "2027-01-05")["PE"] == "NSE:NIFTY270105P25200"
with tempfile.TemporaryDirectory() as folder:
    print(export_data.export(Fake(), "NIFTY", "25200", "2027-01-05", "2026-12-30", "", "1", folder))
    files = sorted(Path(folder).glob("*.csv"))
    assert len(files) == 3, files
    both = list(csv.DictReader(open(next(f for f in files if f.name.endswith("CE_PE.csv")))))
    assert [r["time"] for r in both] == ["2026-12-30 09:15", "2026-12-30 09:16"], both
    assert both[1]["CE_close"] == "10" and both[1]["PE_close"] == ""
print("export OK")
