# BOUNCER Cricket T20 Props / Derivatives Autoresearch Protocol

Autonomous model-improvement protocol for `bouncer` Cricket T20 derivative markets:
1. **Total Match Sixes** (`total_sixes`): Negative Binomial NLL, Poisson NLL, MAE
2. **Powerplay Overs 1-6 Runs** (`pp1_runs`): Gaussian CRPS, RMSE, MAE
3. **First-Innings Total Runs** (`inn1_runs`): Gaussian CRPS, RMSE, MAE

## 1. Locked Evaluation Contract

- **Branch**: `dev` ONLY (never commit to `main`).
- **Editable file**: `scripts/autoresearch_props/candidate.R` ONLY (`fit_candidate(train_df)` and `predict_candidate(model, test_x)`).
- **Locked harness**: `scripts/autoresearch_props/eval_oos.R` (DO NOT EDIT during search).
- **Training / Tuning Split**: Clean non-DLS T20 matches strictly `<= 2024` (`match_year <= 2024`).
- **Locked Holdout**: Clean non-DLS `2025-2026` T20 matches (`match_year %in% 2025:2026`).
- **Strictly Frozen Future**: `2027+` season (never loaded).
- **Primary Objective (Strictly Proper Composite Loss)**:
  `composite_loss = nb_nll(total_sixes) + crps_norm(pp1_runs) / 10 + crps_norm(inn1_runs) / 25`
- **Cluster Bootstrap Unit**: `event_month` (`B = 4,000`, seed `20261215`).
- **Strict Acceptance Gate**: `decision == "KEEP"` ONLY IF:
  1. All 5 leakage checks pass (`temporal`, `no_targets`, `no_odds`, `slice_inv`, `valid_out`).
  2. `delta_vs_baseline < -1e-6` AND `cluster_bootstrap_p_value < 0.05`.
  3. `composite_loss < best_kept_loss - 1e-6` (strictly beats running champion).
  4. Zero market/odds/line columns are ever used (Market-free Principle 0).
  5. All hyperparameter, shrinkage, and dispersion tuning happens strictly inside `fit_candidate(train_df)` on `<= 2024` CV.

## 2. Exact Run Commands

Quick evaluation without logging:
```powershell
Rscript C:/dev/bouncerverse/bouncer/scripts/autoresearch_props/eval_oos.R
```

Log a trial to `scripts/autoresearch_props/experiments.tsv`:
```powershell
Rscript C:/dev/bouncerverse/bouncer/scripts/autoresearch_props/eval_oos.R --tag <exp_tag> --log "<concise hypothesis>"
```

Rebuild the immutable local feature cache from `bouncer.duckdb`:
```powershell
Rscript C:/dev/bouncerverse/bouncer/scripts/autoresearch_props/eval_oos.R --rebuild-cache
```

## 3. High-ROI Derivative Hypotheses Queue

1. **Venue Altitude / Air Density, Boundary Profile & Dew Physics (`h1_venue_altitude_boundary_dew`)**:
   High-altitude venues (e.g., Wanderers, Centurion, Chinnaswamy) reduce air density and carry sixes farther, while humid night dew softens batting/bowling grips and alters scoring rates. Combine `elevation_km`, `air_density_idx`, `v_six_rate`, `v_four_rate`, `v_rpo`, `v_wkt_rate`, `dew_index`, `temp_mean`, `wind_max_kmh`, and `elo_match_qual` / `elo_bat1_diff` with MLE Negative Binomial dispersion per segment (`is_female x is_club`).
2. **Rolling-XI Six-Rate, Team Scoring Profiles & Regularized GBDT + GLM Stack (`h2_xi_six_rate_gbdt_stack`)**:
   Combine strictly-causal Rolling-XI batter six-rate (`bat1_xi_six_r`, `bat2_xi_six_r`, `bat1_xi_pp_sr`), bowler six-conceded & economy (`bwl1_xi_six_c`, `bwl2_xi_six_c`, `bwl1_xi_pp_rpb`, `bwl1_xi_wkt_r`), team scoring/conceding rates, and venue physics inside recency-weighted XGBoost (`count:poisson` for sixes + `reg:squarederror` for PP1/Inn1) blended with regularized GLMs via `<= 2024` expanding-year OOF CV, plus heteroscedastic dispersion/SD calibration!
3. **Mismatch Blowout / Chase Truncation Adjustment for Total Sixes**:
   Large `elo_abs_gap` matches end earlier in Innings 2 (short chases or low first-innings collapses), cutting total match sixes non-linearly even when the favourite is a heavy hitter. Model `elo_abs_gap` x `elo_match_qual` explicitly in both `mu` and NB `size`.
4. **ERA / Scoring Inflation Recency Drift**:
   T20 scoring and six-hitting accelerated sharply across 2022-2026 (Impact Player rule in IPL, aggressive powerplay templates). Compare exponential recency half-lives (`2.0y` vs `4.0y`) via expanding `2021-2024` CV.
