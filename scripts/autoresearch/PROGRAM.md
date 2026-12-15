# BOUNCER (Cricket T20) Autoresearch Protocol

Autonomous overnight model-improvement protocol for `bouncer` (Cricket T20), modeled on Karpathy's `autoresearch` loop.

## 1. Locked Evaluation Contract

- **Branch**: `dev` ONLY (never commit to `main`).
- **Editable file**: `scripts/autoresearch/candidate.R` ONLY (`fit_candidate(train_df)` and `predict_candidate(model, test_x)`).
- **Locked harness**: `scripts/autoresearch/eval_oos.R` (DO NOT EDIT during search).
- **Training / Tuning Split**: All T20 matches strictly `<= 2024` (`match_year <= 2024`).
- **Locked Holdout**: `2025-2026` T20 matches (`match_year %in% 2025:2026`).
- **Strictly Frozen Future**: `2027+` cricket season (never loaded).
- **Primary Metric**: Holdout binary win-probability `log_loss`, paired against frozen champion v11/v12 Split Intl/Club Hybrid baseline (`baseline_v0`).
- **Secondary Metrics**: `brier`, unified `margin_mae`, `rmse`, and `delta_ll_vs_market` vs Betfair Exchange Cricket 2-way MATCH_ODDS Closing.
- **Timing Discipline**: Named-XI and post-toss features (`chasing_side`, `toss_field_side`, `is_night * humidity_mean * chasing_side`) are valid ONLY against Closing prices (never pre-toss Opening). Label every post-toss experiment clearly in `--log`.
- **Cluster Bootstrap Unit**: `event_month` (tournament/series x year-month; 4,000 deterministic cluster resamples, seed `20261215`).
- **Strict Acceptance Gate**: `gate_pass == true` ONLY IF:
  1. All 5 leakage checks pass (`temporal`, `no_targets`, `no_odds`, `slice_inv`, `valid_out`).
  2. `delta_ll_vs_baseline < 0` (strictly lower holdout log loss than `baseline_v0`).
  3. `cluster_bootstrap_p_value < 0.05`.
  4. Market-free Principle 0 holds: ZERO market odds inputs are ever used in training or prediction.
  5. All hyperparameter / shrinkage tuning occurs strictly inside `fit_candidate(train_df)` via year-blocked CV (`<= 2024`), with zero peeking at `2025-2026`.

## 2. Exact Run Commands

Run a quick check without logging:
```powershell
Rscript C:/dev/bouncerverse/bouncer/scripts/autoresearch/eval_oos.R
```

Run and log a candidate experiment to `scripts/autoresearch/experiments.tsv`:
```powershell
Rscript C:/dev/bouncerverse/bouncer/scripts/autoresearch/eval_oos.R --tag <exp_tag> --log "<concise hypothesis>"
```

Rebuild the immutable local feature cache from `bouncer.duckdb` (only if underlying DB updates):
```powershell
Rscript C:/dev/bouncerverse/bouncer/scripts/autoresearch/eval_oos.R --rebuild-cache
```

## 3. Keep / Revert Loop

For each hypothesis in the queue:
1. Formulate a crisp, market-free hypothesis targeting a known weakness in `model-card.json` (franchise auction churn, walk-forward post-toss dew/night calibration, phase-XI balance, intl vs club temperature).
2. Edit `scripts/autoresearch/candidate.R` (keep all CV / regularization selection strictly inside `fit_candidate(train_df)`).
3. Run `Rscript scripts/autoresearch/eval_oos.R --tag <exp_tag> --log "<hypothesis>"`.
4. Parse the `AUTORESEARCH_RESULT: {...}` JSON line:
   - If `gate_pass == true` AND `delta_ll_vs_market` improves (or stays strictly non-regressive):
     - Stage explicitly: `git add scripts/autoresearch/candidate.R scripts/autoresearch/experiments.tsv`
     - Commit on `dev` with the exact `delta_ll_vs_baseline`, `delta_ll_vs_market`, and `cluster_bootstrap_p_value`.
   - Else (`gate_pass == false`):
     - Revert immediately: `git checkout -- scripts/autoresearch/candidate.R`
     - Keep the logged `DISCARD` row in `scripts/autoresearch/experiments.tsv`.
5. Never modify production `.ubj`/`.rds` models or `eval_oos.R`.

## 4. High-ROI Cricket T20 Research Hypotheses Queue

1. **Walk-Forward Post-Toss Dew x Day/Night Chasing Offset**: `model-card.json` notes `dew_beta_t20` is currently hand-set (`0.10`). Fit an exact antisymmetric L2-regularized offset on `chasing_side`, `chasing_side * is_night_clean`, `chasing_side * is_night_clean * z(humidity_mean)`, and `toss_field_side * is_night_clean` strictly on `<= 2024` CV.
2. **Franchise Auction Churn Down-Weighting (IPL / BPL / MLC)**: `model-card.json` flags high-churn franchise leagues (`IPL +0.0369`, `BPL +0.0524`, `MLC +0.0413`). For `is_club == 1`, down-weight stale team-level `elo_diff_result` / `rt_eta` and up-weight Named-XI `pr2_bat6_diff` + `pr2_bwl5_diff` + Phase-XI RAA (`pp/mid/dth`), conditioned on `pr2_cov_diff` and club recency.
3. **4-Segment Logit Temperature & Blend Weight Calibration (`intl/club x male/female`)**: Tune separate `(w_lin, temperature)` per `(is_club, is_female)` cell via strictly expanding `2021-2024` CV instead of hardcoded `0.70 / 0.50`.
4. **Death-Over Specialist Asymmetry (`dth_bat_diff` x `dth_bwl_diff`)**: In T20, death-over bowling (`overs 16-20`) and powerplay hitting (`overs 1-6`) have disproportionate leverage in close games. Test nonlinear interaction terms between `pp_bat_diff`, `dth_bwl_diff`, and `venue_run_rate_skill`.
5. **Toss-Chase x Venue Historical Chase Bias (`venue_chase_success_rate`)**: Shrink `venue_chase_success_rate` toward 0.50 using `venue_matches` (Empirical Bayes `n / (n + 25)`), then interact with `chasing_side` as a strictly causal post-toss offset.
6. **Non-Linear Time-Decay Kernel Optimization (`halflife_years`)**: Compare exponential half-life (`3.5y / 5.0y`) vs dual-kernel mixture (`fast 1.2y + slow 6.0y`) sample weights in both Linear-Physics and Mirrored XGBoost strictly on `<= 2024` CV.
7. **Roster Coverage Uncertainty Shrinkage (`pr2_cov`)**: When Named-XI player rating coverage is low (debutants, associate nations, new franchise signings), shrink logit magnitude proportionally to `1 / sqrt(1 + c * missing_cov)` so under-observed matches are not overconfident.
8. **Mirrored XGBoost Regularization & Depth Sweep (`max_depth=2` vs `3`, stronger L2/L1)**: Test shallow interaction trees (`max_depth=2`, `min_child_weight=40`, `lambda=15`, `alpha=2`) with symmetric feature pruning to cut franchise overfitting.
9. **Home-Ground x Day/Night Interaction (`home_side * is_night_clean`)**: Pre-toss dew/lights familiarity favors home sides under floodlights; test as a strictly pre-toss penalized term inside both intl and club linear physics heads.
