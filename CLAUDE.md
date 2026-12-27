# CLAUDE.md

Cricket analytics R package with ball-by-ball player ratings and a 15-step prediction pipeline (steps 1-11: agnostic model, skills, full model, pre-match, projections; steps 12-15: in-match models, player game data, stat ratings, career ratings = BOUNCER). Entry point is `data-raw/run_full_pipeline.R`; complete technical documentation is in `data-raw/ARCHITECTURE.md`; column definitions for every DuckDB table are in `DATA_DICTIONARY.md`.

Git workflow (branch, PR-to-main) is in the global and parent CLAUDE.md. Verse-level docs (reviews, plans, decision log, work queue) live in the parent's `bouncerverse/docs/`; start at `../docs/HOME.md`. Data lives in the sibling `../bouncerdata/`.

## Rating systems

Three complementary approaches: 3-Way ELO (batter + bowler + venue, dual session/permanent), PageRank/Centrality (network-based quality adjustment that detects isolated-cluster inflation; it feeds 3-Way ELO's K-factor and inactivity decay, not the outcome models directly) and Bayesian per-game Stat Ratings (PSR, economy, SR...). Stat ratings feed the BOUNCER composite value system (`bouncer_rating.R`). Glicko is deprecated and archived in `data-raw/_deprecated/`. Skill updates are residual-based (`actual - agnostic_expected`). 3-Way ELO's expected-runs conversion is linear by default (`THREE_WAY_USE_LOGISTIC_CONVERSION = FALSE`, `R/constants_3way.R`). Constants vary by format (`R/constants.R`); 3-way ELO attribution weights are also gender-specific and differ between run and wicket dimensions (`get_run_elo_weights()` / `get_wicket_elo_weights()`).

> ### 3-Way ELO feeds the delivery-level models, but only since 2026-08-20/21
>
> A table-name bug (two readers built `paste0(format, "_3way_elo")` instead of using the gender-keyed name) meant every full model trained before that date had all three ELO features frozen at the neutral 1400, and `calculate_roster_elo()` scored any two rosters identically, while the pipeline printed a success line. Fixed by declaring the table name once in `three_way_elo_table()`; retrained on clean inputs, ELO coverage went to 100% and gave a matched, bootstrapped **T20 +1.80%, ODI +1.69%, Test +2.34%** logloss gain over the agnostic model (bouncerverse#63, #65). Whether 3-Way ELO is worth keeping past the ball-by-ball simulation is still an open call (the "decide" verdict in `../docs/reference/RATING-ARCHITECTURE.md`). As of 2026-09-17 `load_full_model()` / `predict_full_outcome()` are wired into `run_full_pipeline.R`, but whether the retrained model reaches live serving, not just training, has not been re-checked since (`../docs/reference/MODEL-INVENTORY.md`). Incident and retrain numbers: `../docs/reference/claude-md-detail.md`.

> ### WPA feeding the ratings is real, but it barely moves anything
>
> `batting_wpa`/`bowling_wpa` come from bouncer's own models (`build_cricinfo_win_probability()` / `build_cricinfo_test_win_probability()`, scoring every T20/ODI/Test delivery into `main.bouncer_wp_from_cricinfo`); the old scraped Cricinfo win probability is still selectable via `wp_source = "cricinfo"` for comparison. Ours wins on evidence (Brier and coverage); the temporal-holdout caveat on the headline Brier figure is in `../docs/2026-08-13-SESSION-HANDOVER.md` §8.
>
> **WPA contributes about 0.01% of the variance in the rating engine's inputs: do not expect a WPA change to move a rating until this changes.** The engine is `calculate_impact()` (per-match `raa + kappa*wpa`, kappa fitted: 150 T20, 272 ODI); `calculate_epr()` survives only as a deprecated alias. Do not "fix" the imbalance by standardising the two components: tested, and it made the anchor checks worse.
>
> **Two correctness rules that must not regress:** (1) the WPA delta is flipped to the batter's own team's perspective in `.wp_source_sql()` (`player_game_data.R`); never difference either WP column directly without it (summing raw deltas docked chasing batters for scoring). (2) `calculate_impact()`'s coverage warning must not be silenced: matches with no win probability reach it as `NA`, and `.merge_batting_bowling()` used to launder those into zeros instead.
>
> Full derivation, benchmark numbers and commit history: `../docs/reference/claude-md-detail.md`.

## Things the file names do not tell you

- **Market pricing / Betfair benchmark** (`live_post_toss.R`, `post_toss_pricing.R`, `derivative_markets.R`, `player_prop_markets.R`, `match_linear_physics.R`, `phase_xi_features.R`, `ridge_team_strength.R`...): the champion model is recorded in `model-card.json` (`champion_version`, currently v11). Its `market_benchmark` rule says Named-XI arms (e.g. v13) must be scored strictly against post-toss or closing prices, never pre-XI opening prices.
- **`player_rating_v2.R`** is the opponent/competition-adjusted rating tuned to predict the player's next match (D-P17); `rating_validation.R` is its forward-looking harness, not tied to any one rating.
- **Model validation:** `calibration_audit()` / `worst_calibration_buckets()` / `audit_low_information_state()` (`calibration_audit.R`) do per-cut calibration audits and the low-information-state leak check; protocol in `../docs/reference/MODEL-VALIDATION-PROTOCOL.md`. `full_model_frame.R` aborts when a skill join covers almost nothing.
- **`versebus.R` is vendored.** The canonical copy is `torpverse/torp/R/versebus.R`; `test-versebus-sync.R` pins only the `SHARED_VERSEBUS_FUNCTIONS` list (function by function, not the whole file). Never hand-edit those functions; sync them from torp. Two constants, `VB_TRUE_SIZE_TIMEOUT_SECS` and `VB_ASSET_CONFIRMED_ABSENT`, are defined locally at the top of the file (torp keeps them in `constants_data.R`) and their values must match torp's.
- **`debug/`** is gitignored and excluded from the package tarball: use it for throwaway debugging scripts instead of temp files at the package root. `data-raw/` is not part of the package. Pipeline-step mapping where the path is not obvious: `ratings/player/skill-indices/` = Step 3, `ratings/player/3way-elo/` = Step 5b, `models/in-match/` = Step 12, `ratings/player/stat-ratings/` = Steps 13-15.

## Database access

Never hardcode paths; use the helpers:

```r
conn <- get_db_connection(read_only = TRUE)
on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))
```

`get_db_path()` gives the path to `bouncer.duckdb`; `find_bouncerdata_dir()` the `bouncerdata/` directory. DuckDB allows only ONE write connection at a time; if locked, run `duckdb::duckdb_shutdown(duckdb::duckdb())`.

## Rules

- All exported functions need `@export` and a roxygen2 title/description (a bare `@export` generates a NAMESPACE entry but no man page, which breaks pkgdown). `_pkgdown.yml` must match NAMESPACE exactly; the `check-pkgdown` skill verifies it. Site: https://peteowen1.github.io/bouncer/ (deployed by GitHub Actions on push to `main`).
- **Rating calculations must be processed in strict chronological order** (sort by `match_date`, `match_id`, `delivery_id`) and never parallelised: each update depends on the previous skill state.

## Database schema notes

DuckDB schemas: `cricsheet.*` (Cricsheet), `cricinfo.*` (Cricinfo, with Hawkeye fields in `cricinfo.balls`), `main.*` (ratings, skills, predictions). Table and column lists: `DATA_DICTIONARY.md`.

- **Delivery ID format:** `"{match_id}_{batting_team}_{innings}_{over}_{ball}"`, over 3 digits zero-padded, ball 2 digits (e.g. `"64012_India_1_005_03"`).
- **`match_type` values:** `T20`, `IT20`, `ODI`, `ODM`, `Test`, `MDM`.
- **The live 3-way ELO tables are `main.{gender}_{format}_3way_elo`** (e.g. `mens_t20_3way_elo`; 100% coverage on all six as of 2026-08-20, bouncerverse#63). The name is declared once by `three_way_elo_table()` in `R/three_way_elo_tables.R`; do not rebuild it inline (two inline declarations drifting is what caused #63). The unprefixed `{format}_3way_elo` tables are a legacy, unpopulated set (`t20_3way_elo` is empty; `odi_3way_elo` and `test_3way_elo` hold stale women's-only rows), kept only because `database_maintenance.R` still indexes them.

## Predictions automation

Predictions run on GHA without the full DuckDB (about 22 GB and growing; see `../CLAUDE.md`), following the pannaverse pattern:

1. **Local:** run the heavy pipeline (steps 1-15), then `Rscript data-raw/release/upload_prediction_caches.R` uploads about 50 MB of cached aggregates to the `predictions-cache` release.
2. **GHA:** `predictions-pipeline.yml` downloads the caches, loads them into a temp DuckDB, predicts upcoming fixtures and uploads to `predictions-latest`.
3. **Trigger:** the Cricinfo daily scrape dispatches `cricinfo-complete` to bouncer after new Hawkeye data is uploaded (not the Cricsheet sync: predictions are gated on the Cricinfo Playwright scraper succeeding).

Manual trigger: `gh workflow run predictions-pipeline.yml --repo peteowen1/bouncer --ref dev`.
