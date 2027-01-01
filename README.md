# bouncer <img src="man/figures/logo.png" align="right" height="139" />

<!-- badges: start -->
[![Lifecycle: experimental](https://img.shields.io/badge/lifecycle-experimental-orange.svg)](https://lifecycle.r-lib.org/articles/stages.html#experimental)
[![pkgdown](https://github.com/peteowen1/bouncer/actions/workflows/pkgdown.yml/badge.svg)](https://peteowen1.github.io/bouncer/)
<!-- badges: end -->

Open-source cricket analytics R package, **open ball-by-ball Parquet datasets**, opponent-adjusted player ratings (**BOUNCER**), and match prediction models across **T20, ODI, and Test** cricket (Men's and Women's).

- **Live ratings, stats, predictions & simulator:** **[inthegame.blog/cricket](https://inthegame.blog/cricket/)**
- **Free open-source MCP server (Claude / Cursor / ChatGPT):** **[`mcp/`](mcp/README.md)** (zero auth, queries live public R2 Parquets directly)
- **Open ball-by-ball Parquet data (no API key required):** **[peteowen1/bouncerdata Releases](https://github.com/peteowen1/bouncerdata/releases)**
- **Package documentation:** **[peteowen1.github.io/bouncer](https://peteowen1.github.io/bouncer/)**

---

## Explore Ratings & Predictions Online

No code required - browse live player ratings, team power, Hawkeye metrics, and match simulations on **[In The Game](https://inthegame.blog/cricket/)**:

| Page | What's on it |
|------|--------------|
| **[Cricket Hub](https://inthegame.blog/cricket/)** | Live scores, featured pre-match predictions, top batters/bowlers & Team BOUNCER power rankings |
| **[Player Ratings](https://inthegame.blog/cricket/player-ratings)** | Opponent- & competition-adjusted batting, bowling, fielding & overall ratings (runs/match above average) across all 6 pools (Men's & Women's T20, ODI, Test) + career rating history |
| **[Impact Ratings & Fielding (xCatch)](https://inthegame.blog/cricket/impact-ratings)** | Causal ball-level RAA/WAA phase splits (powerplay, middle, death) & `xCatch` + ground fielding ratings (1999–present) |
| **[Player Stats & Profiles](https://inthegame.blog/cricket/player-stats)** | Batting, bowling, fielding, Hawkeye *Stuff+* (`Location+`, `Beat+`, `Control+`, `Shot-Making+`), WPA & per-match game logs |
| **[Live Scoreboard & Predictions](https://inthegame.blog/cricket/matches)** | Live scores, win probability & daily pre-match match forecasts |
| **[Team Strength & Venue Indices](https://inthegame.blog/cricket/predictions)** | International & franchise Team BOUNCER ratings + venue scoring profiles |
| **[Match & Series Simulator](https://inthegame.blog/cricket/simulator)** | Interactive Monte Carlo match & series simulator |
| **[Ball & Match Explorer](https://inthegame.blog/cricket/ball-finder)** | Filterable ball-by-ball & match explorer ([T20 Game Logs](https://inthegame.blog/cricket/game-logs) · [Player Comparison](https://inthegame.blog/cricket/compare) · [Definitions](https://inthegame.blog/cricket/definitions)) |

---

## Get the Data (Open Parquet - Python, DuckDB, or R)

All ball-by-ball datasets and pre-computed ratings are published as **public Parquet files** that you can query directly over HTTPS from Python, DuckDB, or R - no scraping, no API key, and no local database setup required.

### 1. Pre-Computed Ratings, Fielding, Hawkeye & Predictions

Served directly from `data.inthegame.blog/cricket/` (updated automatically by daily/weekly pipelines):

| File | Rows | Contents |
|------|------|----------|
| [`player-ratings-v3.parquet`](https://data.inthegame.blog/cricket/player-ratings-v3.parquet) | 13,100+ | Overall, batting, bowling & fielding player ratings across Men's & Women's T20, ODI & Test |
| [`impact-ratings.parquet`](https://data.inthegame.blog/cricket/impact-ratings.parquet) | 24,200+ | Causal ball-level opponent-adjusted RAA, WAA, phase splits & opposition quality |
| [`fielding-ratings.parquet`](https://data.inthegame.blog/cricket/fielding-ratings.parquet) | 5,900+ | `xCatch` catching & exact ground-fielding runs saved (1999-present, outfielders & wicketkeepers) |
| [`hawkeye-skill.parquet`](https://data.inthegame.blog/cricket/hawkeye-skill.parquet) | 2,400+ | Hawkeye *Stuff+* (`Location+`, `Beat+`, `Control+`, `Shot-Making+`) |
| [`player-hawkeye.parquet`](https://data.inthegame.blog/cricket/player-hawkeye.parquet) | 5,800+ | Per-player Hawkeye Line × Length pitchmaps (Test/ODI/T20 bowling & batting), wagon wheels & shot mixes |
| [`t20-teams.parquet`](https://data.inthegame.blog/cricket/t20-teams.parquet) / [`odi-teams.parquet`](https://data.inthegame.blog/cricket/odi-teams.parquet) / [`test-teams.parquet`](https://data.inthegame.blog/cricket/test-teams.parquet) | 860+ | Team BOUNCER ratings, Ridge Bradley-Terry strength & Expected XI ratings |
| [`t20-venues.parquet`](https://data.inthegame.blog/cricket/t20-venues.parquet) / [`odi-venues.parquet`](https://data.inthegame.blog/cricket/odi-venues.parquet) / [`test-venues.parquet`](https://data.inthegame.blog/cricket/test-venues.parquet) | 1,400+ | Ground scoring rates & venue profiles |
| [`predictions.parquet`](https://data.inthegame.blog/cricket/predictions.parquet) / [`t20_props_predictions.parquet`](https://data.inthegame.blog/cricket/t20_props_predictions.parquet) | Daily | Upcoming match win probabilities & T20 player prop distributions |

### 2. Ball-by-Ball Datasets ([`peteowen1/bouncerdata`](https://github.com/peteowen1/bouncerdata/releases))

Published on GitHub Releases as partitioned Parquet files:

| Release Tag | Coverage | Key Files |
|-------------|----------|-----------|
| **[`espn-playbyplay`](https://github.com/peteowen1/bouncerdata/releases/tag/espn-playbyplay)** | **37,100+ matches · 18.4M deliveries** (1999–present, updated daily) | `espn_balls_{test,odi,t20i,t20_club,fc,od_club}_{male,female}.parquet`, `espn_matches.parquet`, `espn_players.parquet`, `espn_squads.parquet` |
| **[`cricsheet`](https://github.com/peteowen1/bouncerdata/releases/tag/cricsheet)** | **23,500+ matches · 11.9M deliveries** ([Cricsheet](https://cricsheet.org)) | `deliveries_{T20,ODI,Test,IT20,ODM,MDM}_{male,female}.parquet`, `matches.parquet`, `players.parquet`, `match_innings.parquet`, `innings_powerplays.parquet` |
| **[`cricinfo`](https://github.com/peteowen1/bouncerdata/releases/tag/cricinfo)** | Hawkeye tracking bundles | Ball-by-ball pitch line/length, wagon wheel & shot-control parquets |
| **[`foxsports`](https://github.com/peteowen1/bouncerdata/releases/tag/foxsports)** | Australian domestic | BBL / WBBL / Sheffield Shield ball-by-ball parquets |
| **[`predictions-latest`](https://github.com/peteowen1/bouncerdata/releases/tag/predictions-latest)** | Daily forecasts | `predictions.parquet` / `.csv`, `t20_props_predictions.parquet` / `.csv` |

### Quick Start in Python (DuckDB - Zero Setup)

```python
import duckdb

# 1. Query current Men's T20 batting ratings straight over HTTPS
top_t20 = duckdb.sql("""
    SELECT rank_bat, player, country,
           ROUND(bat_rating, 2) AS bat_rating,
           ROUND(bouncer_rating, 2) AS bouncer_rating,
           matches
    FROM read_parquet('https://data.inthegame.blog/cricket/player-ratings-v3.parquet')
    WHERE bucket = 't20-male' AND NOT provisional AND rank_bat IS NOT NULL
    ORDER BY rank_bat
    LIMIT 10
""").df()
print(top_t20)

# 2. Query 2.5M+ Men's T20 ball-by-ball deliveries directly from GitHub Releases
t20_balls = duckdb.sql("""
    SELECT match_id, match_date, batting_team, batter_id, bowler_id,
           over, ball, runs_batter, is_wicket
    FROM read_parquet('https://github.com/peteowen1/bouncerdata/releases/download/cricsheet/deliveries_T20_male.parquet')
    WHERE match_date >= '2026-01-01'
    LIMIT 1000
""").df()
```

*(Swap in any [`espn-playbyplay`](https://github.com/peteowen1/bouncerdata/releases/tag/espn-playbyplay) file, e.g. [`espn_balls_test_male.parquet`](https://github.com/peteowen1/bouncerdata/releases/download/espn-playbyplay/espn_balls_test_male.parquet), to query the 1999-present ESPNcricinfo ball-by-ball archive.)*

### Quick Start in R (`bouncer` Package)

Install `bouncer` from GitHub:

```r
# install.packages("remotes")
remotes::install_github("peteowen1/bouncer")
```

**Option A - Query remote Parquet files immediately (no local DB required):**

```r
library(bouncer)

# See all available remote Cricsheet parquet tables
get_remote_tables()

# Load matches, players, or ball-by-ball deliveries straight from GitHub Releases
t20_matches <- load_matches(match_type = "T20", gender = "male", source = "remote")
players     <- load_players(source = "remote")
t20_balls   <- load_deliveries(match_type = "T20", gender = "male", source = "remote")

# Query player ratings directly via DuckDB
con <- DBI::dbConnect(duckdb::duckdb())
DBI::dbExecute(con, "INSTALL httpfs; LOAD httpfs;")
top_batters <- DBI::dbGetQuery(con, "
  SELECT rank_bat, player, country, ROUND(bat_rating, 2) AS bat_rating,
         ROUND(bouncer_rating, 2) AS bouncer_rating, matches
  FROM read_parquet('https://data.inthegame.blog/cricket/player-ratings-v3.parquet')
  WHERE bucket = 't20-male' AND NOT provisional AND rank_bat IS NOT NULL
  ORDER BY rank_bat
  LIMIT 10
")
DBI::dbDisconnect(con, shutdown = TRUE)
```

**Option B - Build a full local DuckDB database for player/match analysis & simulation:**

```r
library(bouncer)

# One-time setup: download & build local DuckDB from Cricsheet
install_all_bouncer_data()

# Player & team lookups
get_player("V Kohli", format = "t20")
analyze_player("JJ Bumrah", format = "t20")

# Pre-match win probability & ball-by-ball simulation
predict_match(team1 = "India", team2 = "Australia", venue = "MCG", format = "t20")
model <- load_full_model("t20")
quick_match_simulation(model, format = "t20")

# In-match win probability chart
plot_win_probability(match_id = "1415755")
```

---

## How the Models & Ratings Work

`bouncer` combines delivery-level context models with opponent-, competition-, and venue-adjusted rating engines across T20, ODI, and Test cricket:

- **BOUNCER Player Ratings:** Blends four independent opponent- and competition-adjusted estimators (Multi-Horizon Ridge, Adaptive Kalman filter, Plackett-Luce / Ball-Level Bradley-Terry, and Online Glicko-2) with bridge competition offsets, longitudinal within-player ageing curves, and Bayesian layoff decay. Every player's rating (in **runs per match above average**) breaks into five additive skills: batting runs, batting survival, bowling economy, bowling wickets, and fielding/wicketkeeping.
- **Team BOUNCER & Venue Profiles (`calculate_team_ratings_v3()`, `calculate_venue_profiles_v3()`):** Blends two-horizon Ridge Bradley-Terry results strength, delivery-level team batting/bowling RAA, and bottom-up Expected XI player quality, alongside causal ground scoring profiles.
- **Ball-Outcome & Win Probability Models (`fit_ball_outcome_dual_track()`, `compute_wp_full()`, `compute_test_wp_full()`):** Separates a player-blind context baseline (for fair player attribution and impact ratings) from a skill-aware model (phase skills, pace/spin matchups, and milestone states), alongside neutral (`wp_neutral`) and strength-informed (`wp_full`) live win probability across T20, ODI, and Test.
- **Hawkeye *Stuff+* & `xCatch` Fielding:** Hawkeye pitching and shot-making metrics (`Location+`, `Beat+`, `Control+`, `Shot-Making+`) plus outcome-masked `xCatch` catching and verbosity-normalized ground-fielding models across 101k+ fielding events (1999-present).
- **Pre-Match, Post-Toss & Player Prop Pricing:** Split international vs franchise/domestic antisymmetric linear-physics, Ridge Bradley-Terry, Joint opponent-adjusted Bat/Bowl Poisson Ridge (`fit_cricket_joint_bat_bowl()`), Named-XI phase/matchup skills, weather/dew features (`sportweather`), post-toss/confirmed-XI repricing (`reprice_cricket_post_toss()`), and Negative Binomial / ZINB T20 player prop distributions (`score_cricket_player_props()`).
- **Monte Carlo Simulation:** Interactive match and series simulator on [inthegame.blog/cricket/simulator](https://inthegame.blog/cricket/simulator), plus local R ball-by-ball and tournament simulation (`simulate_match_ballbyball()`, `simulate_season_n()`).

Full methodology and stat glossary live on [inthegame.blog/methods/cricket](https://inthegame.blog/methods/cricket) and [inthegame.blog/cricket/definitions](https://inthegame.blog/cricket/definitions) (plus [`data-raw/ARCHITECTURE.md`](data-raw/ARCHITECTURE.md) and [`DATA_DICTIONARY.md`](DATA_DICTIONARY.md)).

---

## Core R Functions

### Data Access & Management
- `load_matches()`, `load_deliveries()`, `load_players()`, `load_innings()`, `load_powerplays()` - Load from local DuckDB or remote GitHub Releases (`source = "remote"`)
- `get_remote_tables()` - List available Parquet tables on the remote release
- `install_all_bouncer_data()` / `install_bouncer_data()` - Build local DuckDB directly from Cricsheet
- `install_parquets_from_release()` - Download pre-built Parquet files locally
- `connect_to_bouncer()` / `disconnect_bouncer()` - DuckDB connection helpers

### Player & Team Analysis
- `get_player()`, `find_player()`, `search_players()`, `analyze_player()`, `compare_players()`, `rank_players()`
- `calculate_bouncer_v3_ratings()`, `calculate_player_rating_v2()`, `build_cricket_impact_ratings()`, `calculate_team_ratings_v3()`
- `player_batting_stats()`, `player_bowling_stats()`, `analyze_batter_vs_bowler()`
- `get_team()`, `compare_teams()`, `head_to_head()`, `team_batting_stats()`, `team_bowling_stats()`, `venue_stats()`

### Predictions, Props & Simulation
- `predict_match()`, `predict_match_outcome()`, `predict_win_probability()`, `compute_wp_full()`, `calculate_projected_score()`
- `reprice_cricket_post_toss()`, `price_cricket_innings_totals()`, `price_top_batter()`, `price_top_bowler()`
- `simulate_match_ballbyball()`, `quick_match_simulation()`, `simulate_season()`, `simulate_season_n()`, `simulate_ipl_playoffs()`

### Visualization
- `plot_win_probability()`, `plot_score_progression()`, `plot_skill_progression()`, `plot_player_comparison()`, `plot_elo_history()`, `plot_team_strength()`, `theme_bouncer()`

See the **[full function reference](https://peteowen1.github.io/bouncer/reference/)** for all exported functions.

---

## Documentation & Related Repositories

- **Live Website:** [inthegame.blog/cricket](https://inthegame.blog/cricket/)
- **Data Repository & Parquet Releases:** [peteowen1/bouncerdata](https://github.com/peteowen1/bouncerdata)
- **Trained Models:** [peteowen1/bouncermodels](https://github.com/peteowen1/bouncermodels)
- **Vignettes:** [Getting Started](https://peteowen1.github.io/bouncer/articles/getting-started.html) · [Player Analysis](https://peteowen1.github.io/bouncer/articles/player-analysis.html) · [Match Analysis](https://peteowen1.github.io/bouncer/articles/match-analysis.html) · [Predictions](https://peteowen1.github.io/bouncer/articles/predictions.html) · [Simulation](https://peteowen1.github.io/bouncer/articles/simulation.html) · [Database Schema](https://peteowen1.github.io/bouncer/articles/database-schema.html)

## Acknowledgments

- Ball-by-ball data: [Cricsheet](https://cricsheet.org) (ODC-BY) and ESPNcricinfo play-by-ball archives
- Built with: DuckDB, XGBoost, data.table, dplyr, ggplot2

## License

MIT

## Citation

If you use `bouncer` or its open Parquet datasets in research or publications, please cite:

```bibtex
@software{bouncer2026,
  title = {bouncer: Open-Source Cricket Analytics, Ball-by-Ball Data, and Player Ratings},
  author = {Pete Owen},
  year = {2026},
  url = {https://github.com/peteowen1/bouncer}
}
```
