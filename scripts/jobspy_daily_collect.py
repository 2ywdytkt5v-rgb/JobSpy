"""Collect public job-board metadata on a GitHub runner, not the chat container.

This only creates raw JobSpy checkpoints. Screening, official-JD verification,
Excel updating and actual Gmail delivery remain separate required stages.
"""
import argparse
import csv
from datetime import datetime, timezone, timedelta, date
import gzip
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

OUT = Path("jobspy-output")
FAMILIES = [
    ("credit-coverage", "credit analyst OR corporate banking OR client coverage"),
    ("rating-dcm", "rating analyst OR debt capital markets"),
    ("fixed-income", "fixed income OR credit research OR FICC"),
    ("treasury", "treasury analyst OR cash management"),
    ("finance-fpa", "financial analyst OR FP&A OR budgeting"),
    ("business-analytics", "business analyst OR business planning"),
    ("valuation-advisory", "valuation analyst OR transaction advisory"),
    ("research-investment", "research analyst OR investment analyst"),
    ("product-client", "product analyst OR client solutions OR sales support"),
    ("reporting-operations", "reporting analyst OR operations analyst"),
]
MARKETS = [
    ("Shanghai", "Shanghai, China", "China"),
    ("Hong Kong", "Hong Kong", "hong kong"),
]
# Separate current-window discovery from seven-day and 30-day backfills.
# All windows are stored explicitly; a platform date is not an official original date.
CORE = [
    ("credit", "credit analyst"), ("coverage", "corporate banking"),
    ("dcm", "debt capital markets"), ("ratings", "rating analyst"),
    ("credit-research", "credit research"), ("treasury", "treasury analyst"),
    ("fpa", "FP&A"), ("finance", "financial analyst"),
]
OTHER_MARKETS = [
    ("Beijing", "Beijing, China", "China"),
    ("Shenzhen", "Shenzhen, China", "China"),
    ("Guangzhou", "Guangzhou, China", "China"),
]
QUERIES = []
def add_queries(markets, families, hours, limit):
    for site in ("linkedin", "indeed"):
        for city, location, country in markets:
            for family, term in families:
                QUERIES.append(dict(site=site, city=city, location=location,
                    country=country, family=family, search_term=term,
                    hours_old=hours, results_wanted=limit))

add_queries(MARKETS, CORE, 72, 45)
add_queries(MARKETS, FAMILIES[5:], 72, 40)
add_queries([MARKETS[0]], [("credit-cn", "信用研究员"), ("finance-cn", "财务分析"), ("treasury-cn", "资金管理")], 72, 40)
add_queries(OTHER_MARKETS, [("credit-finance", "credit analyst OR financial analyst"),
    ("coverage-dcm", "corporate banking OR debt capital markets"),
    ("treasury-fpa", "treasury analyst OR FP&A")], 72, 35)
add_queries(MARKETS, FAMILIES, 168, 40)
add_queries(MARKETS, FAMILIES, 720, 45)

def actual_location(row):
    value = row.get("location")
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return ""
    text = str(value).strip()
    return "" if text.lower() in ("nan", "none", "null", "") else text

def date_status(row, hours, checked):
    try:
        posted = date.fromisoformat(str(row.get("date_posted"))[:10])
    except (ValueError, TypeError):
        return "UNKNOWN"
    local_date = checked.astimezone(timezone(timedelta(hours=8))).date()
    cutoff = (checked.astimezone(timezone(timedelta(hours=8))) - timedelta(hours=hours)).date()
    return "FUTURE_DATE" if posted > local_date else "OUTSIDE_WINDOW" if posted < cutoff else "IN_CALENDAR_WINDOW"


def dump(value):
    return json.dumps(value, ensure_ascii=False, default=str)


def worker(index):
    from jobspy import scrape_jobs
    q = QUERIES[index]
    args = dict(site_name=q["site"], search_term=q["search_term"],
                location=q["location"], results_wanted=q["results_wanted"], hours_old=q["hours_old"])
    if q["site"] == "linkedin":
        args["linkedin_fetch_description"] = False
    else:
        args["country_indeed"] = q["country"]
    data = scrape_jobs(**args).to_dict(orient="records")
    OUT.mkdir(exist_ok=True)
    (OUT / f"_query_{index:03d}.json").write_text(dump(data), encoding="utf-8")
    print(dump({"query": index, "rows": len(data)}))


def collect(smoke=False, site=None):
    OUT.mkdir(exist_ok=True)
    began = time.monotonic()
    # Smoke is diagnostic only; full runs may split sources in separate runner jobs.
    selected = [0, next(i for i, q in enumerate(QUERIES) if q["site"] == "indeed" and q["city"] == "Hong Kong")] if smoke else list(range(len(QUERIES)))
    selected = [i for i in selected if site is None or QUERIES[i]["site"] == site]
    rows, audits = [], []
    for index in selected:
        q = QUERIES[index]
        began_query = time.monotonic()
        attempts = 0
        try:
            if time.monotonic() - began > 108 * 60:
                raise RuntimeError("RUN_TIME_BUDGET_DEFERRED")
            while True:
                attempts += 1
                try:
                    p = subprocess.run([sys.executable, __file__, "--worker", str(index)],
                                       capture_output=True, text=True, timeout=80)
                except subprocess.TimeoutExpired:
                    if attempts < 2 and time.monotonic() - began < 106 * 60:
                        continue
                    raise
                if p.returncode:
                    raise RuntimeError((p.stderr or p.stdout)[-1800:])
                break
            found = json.loads((OUT / f"_query_{index:03d}.json").read_text(encoding="utf-8"))
            for record in found:
                record["location"] = actual_location(record)
                record["_query_hours_old"] = q["hours_old"]
                record["_query_index"] = index
                record["_source_site"] = q["site"]
                record["_query_family"] = q["family"]
                record["_query_location"] = q["location"]
                checked = datetime.now(timezone.utc)
                record["_checked_utc"] = checked.isoformat()
                record["_window_date_status"] = date_status(record, q["hours_old"], checked)
            rows.extend(found)
            status, error = "ok", ""
        except subprocess.TimeoutExpired:
            found, status, error = [], "timeout", "Query exceeded 80 seconds per attempt"
        except Exception as exc:
            found, status, error = [], "error", str(exc)[:1800]
        audits.append({**q, "status": status, "rows": len(found), "attempts": attempts,
                       "outside_window_rows": sum(r.get("_window_date_status") == "OUTSIDE_WINDOW" for r in found),
                       "unknown_date_rows": sum(r.get("_window_date_status") == "UNKNOWN" for r in found),
                       "cap_reached": len(found) >= q["results_wanted"],
                       "coverage_flag": ("ERROR" if status != "ok" else "CAP_REACHED" if len(found) >= q["results_wanted"] else "SPARSE" if len(found) < 5 else "RETURNED"),
                       "elapsed_seconds": round(time.monotonic() - began_query, 1),
                       "error": error})
        print(f"[{index + 1}/{len(QUERIES)}] {q['site']} {q['city']} "
              f"{q['family']}: {status} {len(found)}", flush=True)

    cols = ["site", "title", "company", "location", "city", "state", "country", "date_posted",
            "job_url", "job_url_direct", "description", "job_type", "min_amount",
            "max_amount", "currency", "_source_site", "_query_family",
            "_query_location", "_query_hours_old", "_query_index", "_window_date_status", "_checked_utc"]
    with (OUT / "jobs.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    # Regression guard: no returned location may disappear during CSV serialization.
    with (OUT / "jobs.csv").open(encoding="utf-8-sig", newline="") as f:
        exported = list(csv.DictReader(f))
    assert len(exported) == len(rows), "CSV row loss"
    assert all(x["location"] == actual_location(y) for x, y in zip(exported, rows)), "CSV location loss"
    with gzip.open(OUT / "raw_jobs.jsonl.gz", "wt", encoding="utf-8") as f:
        for row in rows:
            f.write(dump(row) + "\n")
    with (OUT / "query_audit.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(audits[0].keys()))
        writer.writeheader()
        writer.writerows(audits)
    summary = {
        "complete": not smoke and len(selected) > 0 and all(x["status"] == "ok" for x in audits),
        "source": site or "both",
        "smoke_test_only": smoke,
        "queries_requested": len(selected),
        "queries_succeeded": sum(x["status"] == "ok" for x in audits),
        "raw_rows": len(rows),
        "locations_present": sum(bool(actual_location(x)) for x in rows),
        "locations_missing": sum(not actual_location(x) for x in rows),
        "cap_reached_queries": sum(x["cap_reached"] for x in audits),
        "window_counts": {str(h): sum(x["hours_old"] == h for x in audits) for h in (72, 168, 720)},
        "run_id": os.environ.get("GITHUB_RUN_ID", ""),
        "head_sha": os.environ.get("GITHUB_SHA", ""),
        "unique_urls": len(set(str(x.get("job_url") or "") for x in rows if x.get("job_url"))),
        "elapsed_seconds": round(time.monotonic() - began, 1),
        "run_finished_utc": datetime.now(timezone.utc).isoformat(),
        "note": "Raw collection only; no official verification, historical dedupe, Excel or Gmail."
    }
    (OUT / "summary.json").write_text(dump(summary), encoding="utf-8")
    print(dump(summary), flush=True)
    return 0 if summary["queries_succeeded"] > 0 else 1


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--worker", type=int)
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--site", choices=("linkedin", "indeed"))
    parsed = p.parse_args()
    if parsed.worker is not None:
        worker(parsed.worker)
    else:
        sys.exit(collect(smoke=parsed.smoke, site=parsed.site))
