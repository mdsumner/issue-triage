# issue-triage

Read-only tools for understanding a GitHub issue tracker: an offline triage kit,
and **issuescope**, a static page that puts the whole tracker in DuckDB in your
browser. Nothing here writes to the tracker.

Default target: `OSGeo/gdal` (set the repository variable `TRACKER_REPO` to
point it elsewhere).

## issuescope (the page)

- **Search by description.** Describe the feature or bug you have in mind; BM25
  ranking over every issue and PR thread (titles, bodies and comments) finds the
  open issues it belongs with and the merged PRs that set the pattern.
- **Browse.** One-click listings with no query text, so the page opens on
  something: recently active (the default), newest, oldest, longest idle, most
  commented, most cross-referenced, no comments yet, open issues with an open
  PR claiming a fix, issues whose only fix attempts were closed unmerged, and
  threads by flagged authors. The Type / State / Label / Since filters apply,
  and each button shows its count under them.
- **Relationships.** For any thread: parsed `fixes #N` / `duplicate of #N` links,
  every `#N` mention in both directions, similar threads from its own key terms,
  and the full conversation.
- **Live.** The data files are a daily snapshot; "Refresh from GitHub" merges in
  everything changed since, from the public API (60 calls/hour without a token).
- **Calibration.** Mark results `+` / `-`; the page reports precision on your
  marks and can fit the ranking weights to them. Marks export as CSV.
- **SQL.** Every table is queryable, with presets (abandoned fix attempts, most
  cross-referenced issues, never-answered issues, BM25 by hand, ...).
- **Submitter check.** Recent non-maintainer authors are checked for PR-farm
  bursts (accounts that open dozens of PRs across unrelated projects in one
  day). Flagged authors get a badge in results; any thread's detail pane can
  re-run the check live. A flag is a reason to open the profile, not a verdict.
- **Agent export.** The top results, with full bodies and conversations, as one
  Markdown file.
- **From my tracker.** A picker over the open items of a downstream wish-list
  tracker (default: `wishes.json` from mdsumner/osgeo-upstream, written by its
  `scripts/wishes.py`). Choosing one runs its search words; marks are kept per
  wish (query label `tracker #N`). Set `window.ISSUESCOPE_WISHES` to another
  URL, or to `""` to hide the picker.
- **Deep links.** `#q=<words>` runs a search, `#wish=<N>` runs tracker item N,
  `#view=<key>` opens a browse view (`recent`, `newest`, `oldest`, `idle`,
  `talked`, `xref`, `silent`, `fixing`, `abandoned`, `flagged`),
  `#live` refreshes from GitHub on load. The address bar follows each search,
  so a result list can be shared as a link.

Tables: `items`, `postings`, `vocab`, `links`, `xrefs`, `xin`, `corpus_stats`,
`live_log`, `authors`, plus `bodies` and `comments` (loaded on first use).

### Deploy

1. Settings > Pages > Source: **GitHub Actions**.
2. Actions > harvest-and-deploy > Run workflow (it also runs daily and on push).

### Run locally

```sh
pip install pandas pyarrow duckdb scikit-learn
python triage/harvest.py --repo OSGeo/gdal --out snap      # needs an authenticated gh CLI
python triage/authors.py --snap snap                       # optional: submitter check
python build/build_data.py --snap snap --out site/data
cd site && python -m http.server 8000                      # then open http://localhost:8000
```

DuckDB-wasm and its parquet extension load from the jsDelivr and
extensions.duckdb.org CDNs. For fully offline use, set
`window.ISSUESCOPE_DUCKDB` to a local copy of the duckdb-wasm `dist/` folder and
`window.ISSUESCOPE_FORMAT = "arrow"` with Arrow IPC copies of the data files.

## triage (the offline kit)

- `triage/harvest.py` - snapshot issues, PRs and comments to Parquet (REST via `gh`)
- `triage/meta_sort.py` - metadata buckets for open issues (stale, never answered,
  waiting on reporter, needs funding, ...)
- `triage/dupes.py` - duplicate candidates by TF-IDF neighbours, with recall
  calibrated against issues already closed as duplicates
- `triage/authors.py` - for recent non-maintainer authors, their PRs anywhere on
  GitHub in the past year grouped by UTC day; flags days with PRs to 10+ (`watch`)
  or 20+ (`high`) distinct repository owners. `--login X` checks one account.

```sh
python triage/meta_sort.py --snap snap --out out
python triage/dupes.py --snap snap --out out --k 10 --min-score 0.12
```

The submitter check counts owners rather than repos so that someone updating
their own organisation's repos is not flagged, but real maintainers still trip
it: one fix pushed to every affected project in an ecosystem on the same day
looks the same by volume. The merge counts in each reason help tell these apart.

Text matching is lexical: duplicates worded differently can be missed, and every
suggestion needs a maintainer's judgement.
