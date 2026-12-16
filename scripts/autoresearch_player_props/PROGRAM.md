# BOUNCER Cricket T20 Team Totals & Player Props Autoresearch Protocol

Autonomous locked-OOS model-improvement protocol for `bouncer` Cricket T20 props:
1. **First-Innings Team Total Runs O/U** (`inn1_runs`): Gaussian CRPS, RMSE, O/U Brier vs causal venue par line
2. **Top Team Batter** (`top_batter`): Within-XI multi-class dead-heat Log-Loss, Brier, Top-1 accuracy (100% causal pre-match lineup projection!)
3. **Top Team Bowler** (`top_bowler`): Within-XI multi-class dead-heat Log-Loss, Brier, Top-1 accuracy (100% causal pre-match overs & phase exposure!)
4. **Batter Runs O/U** (`player_runs`, top-7 projected batters): Negative Binomial NLL, P(20+ runs) Brier, P(30+ runs) Brier, MAE

## 1. Locked Evaluation Contract

- **Branch**: `dev` ONLY (never commit to `main`).
- **Editable file**: `scripts/autoresearch_player_props/candidate.py` ONLY (`fit_candidate(train_data)` and `predict_candidate(model, test_data)`).
- **Locked harness**: `scripts/autoresearch_player_props/eval_oos.py` (DO NOT EDIT during search).
- **Training / CV Split**: Full 20-over non-DLS Men's T20 matches with exact 11-player squads strictly `<= 2024` (`2018-2024`, warm-up from `2016-2017`).
- **Locked Holdout**: `2025-2026` Men's T20 matches (`match_year in {2025, 2026}`).
- **Strictly Frozen Future**: `2027+` season (never loaded).
- **Primary Strictly-Proper Composite Objective (per match)**:
  `composite_loss = inn1_crps / 25.0 + top_bat_ll + top_bwl_ll + runs_nb_nll / 2.0`
- **Statistical Significance Gate**:
  1. All 5 leakage checks pass (`temporal`, `no_targets`, `no_odds`, `slice_inv`, `valid_out`).
  2. `delta_vs_baseline < -1e-6` AND `delta_vs_champion < -1e-6`.
  3. `cluster_bootstrap_p_value < 0.05` (`B = 4,000` resamples clustered by `event_month`, seed `20261216`) AND paired Diebold-Mariano `dm_p_value < 0.05`.
  4. Market-free Principle 0: ZERO market odds/lines columns ever used in training or prediction.
  5. All hyperparameter, shrinkage, and calibration tuning occurs strictly inside `fit_candidate(train_data)` on `<= 2024` CV.

## 2. Run Commands

```powershell
python C:\dev\bouncerverse\bouncer\scripts\autoresearch_player_props\eval_oos.py
python C:\dev\bouncerverse\bouncer\scripts\autoresearch_player_props\eval_oos.py --tag <tag> --log "<hypothesis>"
```
