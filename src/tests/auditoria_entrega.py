"""Read-only cross-checks for the archived 2021-2025 academic project."""
import csv
import hashlib
import re
import statistics
import zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "documentacao/parte_II/evidencias"


def check(ok, label):
    """Stop at the first discrepancy, including under python -O."""
    if not ok:
        raise ValueError(label)


def historical(path):
    """Read the original columns by position because V2 repeats headings."""
    annual, monthly = Counter(), Counter()
    excluded = negative = others = inside = 0
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.reader(stream, delimiter=";")
        header = next(rows)
        check(header[7] == "Energia Ativa" and header[9] == "Código Concelho", path)
        for row in rows:
            year = int(row[0])
            if not 2021 <= year <= 2025:
                excluded += 1
                continue
            inside += 1
            value = Decimal(row[7].replace(",", "."))
            negative += value < 0
            if row[4].upper().startswith("OUTROS"):
                others += 1
                continue
            annual[year] += value
            monthly[row[9], row[2]] += value
    print(path.name, inside, excluded, negative, others, len(monthly), sum(annual.values()))
    check(len(monthly) == 16680 and len({k[0] for k in monthly}) == 278, "coverage")
    check(sum(annual.values()) == Decimal("227689752420.753"), "energy")
    return monthly


def benchmark():
    """Recalculate the joint medians from the two validated v2 logs."""
    combined = {1: [], 5: [], 10: []}
    for suffix in ("27068_22373", "24413_28046"):
        log = (EVIDENCE / f"17_benchmark_energia_{suffix}.txt").read_text(encoding="utf-8-sig")
        check("BD17 SUCCESS" in log and "BD17 v2 fresh aggregation" in log, suffix)
        rows = re.findall(r"BD17 Round (\d+) \| (\d+)x \| ([\d.]+) s \| scanned=(\d+)", log)
        check(len(rows) == 18 and {(int(i),int(f)) for i,f,_,_ in rows} ==
              {(i,f) for i in range(1,7) for f in combined}, "rounds")
        for _,factor,elapsed,scanned in rows:
            check(int(scanned) == int(factor)*16680, "scan")
            combined[int(factor)].append(Decimal(elapsed)*1000)
    medians = [statistics.median(v) for v in combined.values()]
    check(medians == list(map(Decimal, ("59.11","64.7275","71.782"))), "median")
    print("Medians (ms)", *medians)


def main():
    """Validate archived evidence without accessing Docker or remote services."""
    paths = sorted((ROOT/"src/data/e-redes").glob("*_V[12].csv"))
    check(len(paths) == 2, "historical files")
    check(historical(paths[0]) == historical(paths[1]), "V1/V2 monthly totals")
    benchmark()
    archive = ROOT/"src/analytics/superset/dashboard_energia_portugal_2021_2025.zip"
    with zipfile.ZipFile(archive) as z:
        check(z.testzip() is None, "ZIP CRC")
        for folder,n in (("charts",6),("datasets",6),("dashboards",1),("databases",1)):
            check(sum(f"/{folder}/" in p and p.endswith(".yaml") for p in z.namelist()) == n, folder)
    print("Dashboard SHA256", hashlib.sha256(archive.read_bytes()).hexdigest())

    # Verify both delivery archives against their tested exports.
    for filename, expected in {
        "dashboard_historico.zip": "a14f3fb0ebd03a51b50adc35fe006919cecff466ebe2fcef35cb00319e61f7e6",
        "dashboard_streaming.zip": "cc8b5ff5a5efd195770d8a879047eb41220f230506c21cd1d59f10e38ce0d59d",
    }.items():
        dashboard = archive.with_name(filename)
        check(hashlib.sha256(dashboard.read_bytes()).hexdigest() == expected, filename)
        with zipfile.ZipFile(dashboard) as split:
            check(split.testzip() is None, filename)
        print("Dashboard OK", filename)
    print("OFFLINE REFERENCE CHECKS OK")


if __name__ == "__main__":
    main()
