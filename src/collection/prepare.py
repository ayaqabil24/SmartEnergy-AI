"""Prepare the pinned SmartEnergy AI workbook for chronological file replay."""

import argparse
import hashlib
import io
import json
from pathlib import Path
from zipfile import ZipFile
from xml.etree import ElementTree


FILENAME = "indicateurs-sectoriels-energie-et-eau.xlsx"
SHA256 = "4c8b7af3b7ad3b582faf8c67c75a238adea8f393ebb95431b3a94a59ba412be2"
RESOURCE = (
    "https://data.gov.ma/data/dataset/indicateurs-sectoriels-energie-et-eau-2010-2020"
    "/resource/354ca9a3-04ad-45e8-97d4-9ff2ddab543b"
)
PERIODS = ("2010-15", "2015/16", "2016/17", "2017/18", "2018/19", "2019/20")

# Row identifiers preserve distinctions between repeated source labels.
SECTIONS = {
    "production_energie": {
        "millier_tep": (8,), "pct": (10, 11, 12, 13),
    },
    "importations_energie": {
        "millier_tep": (14,), "pct": (15, 16, 17, 18, 19),
    },
    "consommation_energie": {
        "millier_tep": (20,), "pct": (22, 23, 24, 25),
    },
    "bilan_energetique": {"millier_tep": (26,), "pct": (27,)},
    "production_electrique": {"million_kwh": (31,), "pct": (29, 32, 33, 34)},
    "consommation_electrique": {"million_kwh": (35, 39, 40, 41), "pct": (37, 38)},
    "eau_potable_urbaine": {"million_m3": (43, 44)},
    "remplissage_barrages": {"pct": (45, 46, 47, 48, 49)},
}


def read_cells(source):
    with ZipFile(io.BytesIO(source)) as workbook:
        strings_xml = ElementTree.fromstring(workbook.read("xl/sharedStrings.xml"))
        strings = [
            "".join(node.text or "" for node in item.findall(".//{*}t"))
            for item in strings_xml
        ]
        sheet = ElementTree.fromstring(workbook.read("xl/worksheets/sheet1.xml"))

    cells = {}
    for cell in sheet.findall(".//{*}sheetData/{*}row/{*}c"):
        kind = cell.get("t", "n")
        value = cell.findtext("{*}v")
        if value is not None:
            cells[cell.attrib["r"]] = (kind, strings[int(value)] if kind == "s" else value)
    return cells


def extract_period(cells, column, index, period):
    records = []
    for section, units in SECTIONS.items():
        for unit, rows in units.items():
            for row in rows:
                address = f"{column}{row}"
                kind, raw = cells.get(address, (None, None))
                quality = {None: "blank", "e": "excel_error", "s": "text_marker", "n": "valid"}[kind]
                records.append({
                    "indicator_id": f"r{row:02d}",
                    "indicator": cells[f"A{row}"][1].strip(),
                    "section": section,
                    "unit": unit,
                    "period": period,
                    "period_type": "historical_average" if index == 0 else "observation",
                    "period_order": index,
                    "value": float(raw) if kind == "n" else None,
                    "quality": quality,
                    "source_value": raw,
                    "source_cell": address,
                })
    return records


def write_jsonl(path, records):
    with path.open("w", encoding="utf-8", newline="\n") as output:
        for record in records:
            output.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")


def main():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=root / "data" / "raw" / FILENAME)
    parser.add_argument("--output", type=Path, default=root / "data" / "prepared")
    args = parser.parse_args()

    source = args.source.read_bytes()
    if hashlib.sha256(source).hexdigest() != SHA256:
        parser.error("Le classeur ne correspond pas à la version validée de SmartEnergy AI.")
    cells = read_cells(source)
    periods = [extract_period(cells, column, index, period)
               for index, (column, period) in enumerate(zip("CDEFGH", PERIODS, strict=True))]

    raw = root / "data" / "raw" / FILENAME
    raw.parent.mkdir(parents=True, exist_ok=True)
    if raw.exists():
        if raw.read_bytes() != source:
            parser.error(f"Une autre version du fichier existe déjà à {raw}.")
    else:
        with raw.open("xb") as output:
            output.write(source)

    args.output.mkdir(parents=True, exist_ok=True)
    write_jsonl(args.output / "reference.jsonl", periods[0])
    replay = args.output / "replay"
    replay.mkdir(exist_ok=True)
    for index, records in enumerate(periods[1:], start=1):
        write_jsonl(replay / f"period-{index:02d}.jsonl", records)

    manifest = {
        "project": "SmartEnergy AI",
        "producer": "Ministère de l’Économie et des Finances",
        "license": "ODbL-1.0",
        "resource_url": RESOURCE,
        "filename": FILENAME,
        "sha256": SHA256,
        "size_bytes": len(source),
        "worksheet": "Energie & eau",
        "reference_period": PERIODS[0],
        "replay_periods": PERIODS[1:],
        "records_per_period": len(periods[0]),
    }
    (args.output / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(f"SmartEnergy AI | référence et {len(periods) - 1} lots préparés dans {args.output}")


if __name__ == "__main__":
    main()
