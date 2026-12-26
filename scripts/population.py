"""Rebuild data/london-population-history.csv from the Office for National Statistics (standard library only).

1961-1980: kept as they are in the file (London Datastore copy of the ONS estimates, not republished by region since).
1981-2010: ONS regional time series, a closed file.
2011 on:   table MYE4 of the newest ONS mid-year estimates, found from the dataset page.
data/london-population-projection.csv is a fixed 2016-based projection and is not touched.
"""
import csv
import io
import json
import re
import time
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path
from xml.etree import ElementTree

ONS = "https://www.ons.gov.uk"
DATASET = "/peoplepopulationandcommunity/populationandmigration/populationestimates/datasets/estimatesofthepopulationforenglandandwales"
REGIONAL = DATASET + "/regionalpopulationestimatesforenglandandwales1971to2023editionofthisdataset"
UA = "datahub-commons-refresh/1.0 (+https://github.com/datasets; hello@datahub.io)"
LONDON = "E12000007"
OUT = Path(__file__).resolve().parent.parent / "data" / "london-population-history.csv"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"


def get(url):
    time.sleep(3)  # ONS limits the rate of requests
    request = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(request, timeout=90) as response:
        return response.read()


def workbook(edition):
    name = json.loads(get(f"{ONS}{edition}/data"))["downloads"][0]["file"]
    return zipfile.ZipFile(io.BytesIO(get(f"{ONS}/file?uri={urllib.parse.quote(edition)}/{name}")))


def sheet(book, title):
    """Yield each row of a worksheet as {column letters: text}."""
    strings = ["".join(t.text or "" for t in si.iter("{%s}t" % NS["m"]))
               for si in ElementTree.fromstring(book.read("xl/sharedStrings.xml"))]
    links = {r.get("Id"): r.get("Target") for r in ElementTree.fromstring(book.read("xl/_rels/workbook.xml.rels"))}
    names = {s.get("name").strip(): links[s.get(REL)]
             for s in ElementTree.fromstring(book.read("xl/workbook.xml")).iterfind(".//m:sheet", NS)}
    path = names[title].lstrip("/")
    root = ElementTree.fromstring(book.read(path if path.startswith("xl/") else "xl/" + path))
    for row in root.iterfind(".//m:row", NS):
        cells = {}
        for c in row.iterfind("m:c", NS):
            v = c.find("m:v", NS)
            if v is not None:
                cells[re.match("[A-Z]+", c.get("r")).group()] = strings[int(v.text)] if c.get("t") == "s" else v.text
        yield cells


def main():
    with OUT.open(newline="") as f:
        values = {int(r["Year"][:4]): int(r["Value"]) for r in csv.DictReader(f) if int(r["Year"][:4]) < 1981}

    book = workbook(REGIONAL)
    for table in ("Table 3", "Table 4"):
        for row in sheet(book, table):
            if row.get("B") == LONDON:
                values[int(row["A"])] = int(float(row["D"]))

    editions = [d["uri"] for d in json.loads(get(f"{ONS}{DATASET}/data"))["datasets"]]
    newest = max((e for e in editions if re.search(r"/mid20\d\d20\d\dlocalauthority", e)),
                 key=lambda e: re.search(r"/mid(20\d\d)", e).group(1))
    header = None
    for row in sheet(workbook(newest), "MYE4"):
        if row.get("A") == "Code":
            header = {col: int(text[4:]) for col, text in row.items() if re.fullmatch(r"Mid-\d{4}", text)}
        elif row.get("A") == LONDON:
            values.update({year: int(float(row[col])) for col, year in header.items()})

    years = sorted(values)
    assert years == list(range(1961, years[-1] + 1)) and years[-1] >= 2025, years
    assert all(6_000_000 < v < 12_000_000 for v in values.values())
    with OUT.open("w", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["Year", "Value"])
        writer.writerows([f"{y}-01-01", values[y]] for y in years)
    print(f"{len(years)} years, {years[0]} to {years[-1]}: {values[years[-1]]:,} from {newest}")


if __name__ == "__main__":
    main()
