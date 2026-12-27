import sys
import csv
import copy
import json
import collections
import requests

archive = "archive/data.csv"
datapackage = "datapackage.json"
type_counts = "data/type-counts.csv"
# OurAirports' own daily copy on GitHub Pages; same files as ourairports.com/data,
# whose TLS certificate lapsed on 2026-11-06 and broke the nightly run.
source = "https://davidmegginson.github.io/ourairports-data/airports.csv"


def download():
    r = requests.get(source, timeout=60)
    r.raise_for_status()
    if len(r.content.splitlines()) < 2:
        sys.exit("Download from {} has no data rows".format(source))
    with open(archive, "wb") as f:
        f.write(r.content)


def process():
    with open(archive, "r", encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        with open("data/airport-codes.csv", "w", encoding="utf-8", newline="") as result:
            fieldnames = [
                "ident",
                "type",
                "name",
                "elevation_ft",
                "continent",
                "iso_country",
                "iso_region",
                "municipality",
                "icao_code",
                "iata_code",
                "gps_code",
                "local_code",
                "coordinates",
            ]
            writer = csv.DictWriter(
                result, fieldnames=fieldnames, extrasaction="ignore"
            )
            writer.writeheader()
            count = 0
            for row in reader:
                count += 1
                new_row = copy.deepcopy(row)
                new_row["coordinates"] = "{}, {}".format(
                    row["latitude_deg"], row["longitude_deg"]
                )
                writer.writerow(new_row)
    if count == 0:
        sys.exit("No data rows in {}".format(archive))


def type_label(raw):
    # large_airport -> Large Airport; closed -> Closed
    return raw.replace("_", " ").title()


def count_types():
    """Count facilities by type in the file just written, most common first."""
    with open("data/airport-codes.csv", "r", encoding="utf-8", newline="") as f:
        counts = collections.Counter(row["type"] for row in csv.DictReader(f))
    return [
        {"count": n, "type": type_label(t)}
        for t, n in sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    ]


# Names for the countries the airports-by-country chart may show; others show their code
COUNTRY_NAMES = {
    "US": "United States", "BR": "Brazil", "AU": "Australia", "MX": "Mexico",
    "CA": "Canada", "FR": "France", "GB": "Britain", "RU": "Russia",
    "DE": "Germany", "AR": "Argentina", "CO": "Colombia", "IT": "Italy",
    "PG": "Papua New Guinea", "ID": "Indonesia", "ZA": "South Africa",
    "CN": "China", "IN": "India", "PH": "Philippines", "KR": "South Korea",
    "JP": "Japan",
}


def count_countries(top=10):
    """Open small, medium and large airports in each of the ten leading countries."""
    with open("data/airport-codes.csv", "r", encoding="utf-8", newline="") as f:
        counts = collections.Counter(
            row["iso_country"] for row in csv.DictReader(f) if row["type"].endswith("_airport")
        )
    return [
        {"country": COUNTRY_NAMES.get(c, c), "airports": n, "label": "{:,}".format(n)}
        for c, n in counts.most_common(top)
    ]


def write_type_counts(rows):
    with open(type_counts, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["type", "count"], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def update_chart(rows_by_view):
    """Put each chart's own counts into its view in datapackage.json."""
    with open(datapackage, "r", encoding="utf-8", newline="") as f:
        package = json.load(f)
    for view in package["views"]:
        if view["name"] not in rows_by_view:
            continue
        for mark in view["spec"]["marks"]:
            if "staticData" in mark:
                mark["staticData"] = rows_by_view[view["name"]]
    with open(datapackage, "w", encoding="utf-8", newline="") as f:
        f.write(json.dumps(package, indent=2, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    try:
        download()
    except requests.RequestException as e:
        sys.exit("Download failed: {}".format(e))
    process()
    rows = count_types()
    write_type_counts(rows)
    update_chart({"airports-by-type": rows, "airports-by-country": count_countries()})
