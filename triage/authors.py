#!/usr/bin/env python3
"""Look up who opened recent threads elsewhere on GitHub, to flag PR-farm personas.

Some accounts open a hundred or more PRs across dozens of unrelated projects in
a single day. That pattern is easy to see on a profile page but tedious to
check by hand for every submitter. For each recent non-maintainer author this
fetches their PRs from the past year (GitHub search, newest first), groups them
by UTC day and counts how many distinct repositories and repository *owners*
each day touched. Owners rather than repos, so that a person making the same
change across their own organisation's repos is not flagged.

A flag means "a maintainer should look at the profile", not a verdict. Real
maintainers trip it too, e.g. one fix pushed to every affected project in an
ecosystem on the same day; the merge counts in the reason help tell these apart.

Usage:
    python authors.py --snap snap                 # authors of threads from the last 90 days
    python authors.py --snap snap --days 30 --max-pages 3
    python authors.py --login SomeUser --login Other   # just these, print the result

Output: snap/authors.parquet, one row per author checked (see COLUMNS).

Cost: one users/ call plus 1 to --max-pages search calls per author. Search is
limited to 30 calls a minute, so the script paces itself (~2 s per call).
"""
import argparse
import datetime as dt
import json
import subprocess
import sys
import time
from collections import defaultdict

import pandas as pd

MAINTAINER = {"OWNER", "MEMBER", "COLLABORATOR"}
WATCH_OWNERS, HIGH_OWNERS = 10, 20   # distinct owners in one UTC day
SEARCH_PAUSE = 2.1
COLUMNS = ["login", "account_type", "account_created", "followers", "public_repos",
           "prs_year", "prs_fetched", "busiest_day", "busiest_day_prs",
           "busiest_day_repos", "busiest_day_owners", "days_5plus_owners",
           "merged_fetched", "closed_unmerged_fetched", "flag", "reason", "checked_utc"]


def gh_get(path, **params):
    cmd = ["gh", "api", "-X", "GET", "-H", "Accept: application/vnd.github+json", path]
    for k, v in params.items():
        cmd += ["-f", f"{k}={v}"]
    for attempt in range(4):
        p = subprocess.run(cmd, capture_output=True, text=True)
        if p.returncode == 0:
            return json.loads(p.stdout)
        if "rate limit" in (p.stderr + p.stdout).lower():
            print(f"  rate limited, waiting 60 s ({path})", file=sys.stderr)
            time.sleep(60)
            continue
        if "Not Found" in p.stdout or "404" in p.stderr:
            return None
        if "cannot be searched" in p.stdout:
            return {"refused": True}
        print(f"  gh api failed for {path}: {p.stderr.strip()[:200]}", file=sys.stderr)
        return None
    return None


def classify(day_owners_max):
    if day_owners_max >= HIGH_OWNERS:
        return "high"
    if day_owners_max >= WATCH_OWNERS:
        return "watch"
    return ""


def check_author(login, max_pages, now):
    user = gh_get(f"users/{login}")
    row = {"login": login, "checked_utc": now.isoformat()}
    if user is None:
        row.update(flag="", reason="account not found (deleted or renamed?)")
        return row
    row.update(account_type=user.get("type"), account_created=user.get("created_at"),
               followers=user.get("followers"), public_repos=user.get("public_repos"))
    if user.get("type") != "User":
        row.update(flag="", reason=f"{user.get('type')} account, not checked")
        return row
    since = (now - dt.timedelta(days=365)).date().isoformat()
    items, total = [], 0
    for page in range(1, max_pages + 1):
        res = gh_get("search/issues", q=f"type:pr author:{login} created:>={since}",
                     sort="created", order="desc", per_page=100, page=page)
        time.sleep(SEARCH_PAUSE)
        if res and res.get("refused"):
            row.update(flag="", reason="GitHub search will not list this user (restricted or hidden); check by hand")
            return row
        if not res:
            break
        total = res.get("total_count", 0)
        items += res.get("items", [])
        if len(res.get("items", [])) < 100:
            break
    days = defaultdict(list)
    merged = closed_unmerged = 0
    for it in items:
        repo = "/".join(it["repository_url"].split("/")[-2:])
        days[it["created_at"][:10]].append(repo)
        pr = it.get("pull_request") or {}
        if pr.get("merged_at"):
            merged += 1
        elif it.get("state") == "closed":
            closed_unmerged += 1
    stats = []
    for d, repos in days.items():
        owners = {r.split("/")[0] for r in repos}
        stats.append((len(owners), len(set(repos)), len(repos), d))
    best = max(stats) if stats else (0, 0, 0, None)
    flag = classify(best[0])
    reason = ""
    if flag:
        # the oldest fetched day may be cut off by --max-pages
        more = "+" if len(items) < total and best[3] == min(days) else ""
        reason = (f"{best[2]}{more} PRs to {best[1]} repos of {best[0]} owners on {best[3]}; "
                  f"{total} PRs in the past year; of the {len(items)} fetched, {merged} merged, "
                  f"{closed_unmerged} closed unmerged")
    row.update(prs_year=total, prs_fetched=len(items), busiest_day=best[3],
               busiest_day_prs=best[2], busiest_day_repos=best[1], busiest_day_owners=best[0],
               days_5plus_owners=sum(1 for s in stats if s[0] >= 5),
               merged_fetched=merged, closed_unmerged_fetched=closed_unmerged,
               flag=flag, reason=reason)
    return row


def recent_authors(snap, days, now):
    it = pd.read_parquet(f"{snap}/issues.parquet")
    it = it[it.created_at >= now - pd.Timedelta(days=days)]
    it = it[~it.author_association.isin(MAINTAINER) & it.author.notna()]
    it = it[~it.author.str.endswith("[bot]")]
    # PR authors first: that is where the pattern shows up
    order = it.groupby("author").is_pr.max().sort_values(ascending=False)
    return list(order.index)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--snap", default="snap")
    ap.add_argument("--days", type=int, default=90, help="check authors of threads created in the last N days")
    ap.add_argument("--max-pages", type=int, default=3, help="search pages (100 PRs each) per author")
    ap.add_argument("--max-authors", type=int, default=400)
    ap.add_argument("--login", action="append", help="check just these logins and print the result")
    a = ap.parse_args()
    now = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

    logins = a.login or recent_authors(a.snap, a.days, now)[: a.max_authors]
    print(f"checking {len(logins)} authors (~{len(logins) * SEARCH_PAUSE / 60:.0f}+ min)", file=sys.stderr)
    rows = []
    for i, login in enumerate(logins, 1):
        r = check_author(login, a.max_pages, now)
        rows.append(r)
        if r.get("flag") or i % 25 == 0:
            print(f"  [{i}/{len(logins)}] {login}: {r.get('flag') or 'ok'} {r.get('reason', '')}", file=sys.stderr)
    df = pd.DataFrame(rows).reindex(columns=COLUMNS)
    for c in ["followers", "public_repos", "prs_year", "prs_fetched", "busiest_day_prs",
              "busiest_day_repos", "busiest_day_owners", "days_5plus_owners",
              "merged_fetched", "closed_unmerged_fetched"]:
        df[c] = df[c].astype("Int32")
    df["flag"] = df.flag.fillna("")
    if a.login:
        print(df.drop(columns=["checked_utc"]).to_string(index=False))
        return
    df.to_parquet(f"{a.snap}/authors.parquet", index=False)
    print(df.flag.value_counts().to_dict())


if __name__ == "__main__":
    main()
