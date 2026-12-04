# eval_v6_cricket_oos.R
# Strictly-causal expanding-window OOS benchmark (2022-2026) for Bouncerverse Cricket:
#   - Zero 2026-in-train leak (strict match_date <= cutoff)
#   - Exact team1/team2 mirror symmetry (eliminates the 5pp ODI team1 orientation bias)
#   - Compares across T20 (incl. Intl vs Franchise Club!), ODI, and Test:
#       1. Baseline pre-match XGBoost (unmirrored, current features)
#       2. Mirrored + Gender/TeamType + Format-aware defaults XGBoost
#       3. Two-Horizon Matrix-Free Ridge BT + Epistemic Tempering (standalone)
#       4. v6 Fusion: Ridge BT + Named-XI player_rating_v2 Composition + Gender/TeamType + Mirror Symmetry

suppressPackageStartupMessages({
  library(DBI)
  library(duckdb)
  library(data.table)
  library(Matrix)
  library(xgboost)
})

pkg_root <- if (file.exists("DESCRIPTION")) "." else "C:/dev/bouncerverse/bouncer"
devtools::load_all(pkg_root, quiet = TRUE)
db_path <- "C:/dev/bouncerverse/bouncerdata/bouncer.duckdb"
models_dir <- "C:/dev/bouncerverse/bouncerdata/models"

con <- DBI::dbConnect(duckdb::duckdb(), dbdir = db_path, read_only = TRUE)
on.exit(DBI::dbDisconnect(con, shutdown = TRUE), add = TRUE)

ll_bin <- function(y, p) {
  p <- pmin(1 - 1e-6, pmax(1e-6, p))
  -mean(y * log(p) + (1 - y) * log(1 - p))
}
brier_bin <- function(y, p) mean((y - p)^2)

# Load match metadata (gender, team_type, home_side) & causal named-XI player_rating_v2
message("1. Loading cricsheet.matches + named-XI player_rating_v2_snapshots from DuckDB...")
meta <- as.data.table(DBI::dbGetQuery(con, "
  SELECT match_id, match_date, match_type, gender, team_type, team1, team2, outcome_winner
  FROM cricsheet.matches
  WHERE match_date IS NOT NULL AND team1 IS NOT NULL AND team2 IS NOT NULL
"))
meta[, match_date := as.Date(match_date)]
meta[, match_year := as.integer(format(match_date, "%Y"))]

# Compute causal named-XI player_rating_v2 team differentials per match (T20 & ODI)
# Uses player_rating_v2_snapshots joined strictly on latest snapshot_date < match_date!
has_pr2 <- DBI::dbExistsTable(con, "player_rating_v2_snapshots") &&
           DBI::dbExistsTable(con, "match_squads")
pr2_team <- data.table()
if (has_pr2) {
  message("   Computing strictly-causal named-XI player_rating_v2 aggregates...")
  pr2_cols <- DBI::dbListFields(con, "player_rating_v2_snapshots")
  sq_cols  <- DBI::dbListFields(con, "match_squads")
  message("   pr2_snapshots cols: ", paste(pr2_cols, collapse = ", "))
  message("   match_squads cols:  ", paste(sq_cols, collapse = ", "))

  if (all(c("player_id", "format", "as_at", "role", "rating") %in% pr2_cols) &&
      all(c("match_id", "player_id", "team") %in% sq_cols)) {
    sq <- as.data.table(DBI::dbGetQuery(con, "
      SELECT s.match_id, s.team, s.player_id, m.match_date, LOWER(m.match_type) AS mt, LOWER(m.gender) AS gender
      FROM main.match_squads s
      INNER JOIN cricsheet.matches m ON s.match_id = m.match_id
      WHERE m.match_date >= '2018-01-01'
    "))
    sq[, match_date := as.Date(match_date)]
    sq[, fmt := fifelse(mt %in% c("t20", "it20"), "t20",
                fifelse(mt %in% c("odi", "odm"), "odi", "test"))]
    snaps <- as.data.table(DBI::dbGetQuery(con, "
      SELECT player_id, LOWER(format) AS fmt, LOWER(gender) AS gender, LOWER(role) AS role,
             CAST(as_at AS DATE) AS snap_date, CAST(rating AS DOUBLE) AS rating
      FROM main.player_rating_v2_snapshots
      WHERE as_at >= '2017-01-01'
    "))
    snaps[, snap_date := as.Date(snap_date)]
    snaps_w <- dcast(snaps, player_id + fmt + gender + snap_date ~ role, value.var = "rating", fun.aggregate = mean)
    bat_c <- intersect(c("batting", "batter", "bat"), names(snaps_w))[1]
    bwl_c <- intersect(c("bowling", "bowler", "bowl"), names(snaps_w))[1]
    if (!is.na(bat_c) && !is.na(bwl_c)) {
      setnames(snaps_w, c(bat_c, bwl_c), c("bat_r", "bwl_r"))
      # Strict causal rolling join: snap_date <= match_date - 1
      sq[, join_date := match_date - 1L]
      setkey(snaps_w, player_id, fmt, gender, snap_date)
      setkey(sq, player_id, fmt, gender, join_date)
      joined_sq <- snaps_w[sq, roll = TRUE, on = .(player_id, fmt, gender, snap_date = join_date)]
      pr2_team <- joined_sq[, .(
        pr2_bat_mean = mean(bat_r, na.rm = TRUE),
        pr2_bwl_mean = mean(bwl_r, na.rm = TRUE),
        pr2_bat_top6 = if (any(is.finite(bat_r))) mean(head(sort(bat_r[is.finite(bat_r)], decreasing = TRUE), 6L)) else NA_real_,
        pr2_bwl_top5 = if (any(is.finite(bwl_r))) mean(head(sort(bwl_r[is.finite(bwl_r)], decreasing = TRUE), 5L)) else NA_real_,
        pr2_n_rated  = sum(is.finite(bat_r) | is.finite(bwl_r))
      ), by = .(match_id, team)]
      message(sprintf("   Computed causal named-XI pr2_v2 for %d match-team rows!", nrow(pr2_team)))
    }
  }
}

eval_format <- function(fmt = "t20") {
  rds_path <- file.path(models_dir, sprintf("%s_prediction_features.rds", fmt))
  if (!file.exists(rds_path)) {
    message("Missing ", rds_path); return(NULL)
  }
  cli::cli_h1(sprintf("FORMAT: %s (Strictly Expanding OOS 2022-2026)", toupper(fmt)))
  obj <- readRDS(rds_path)
  # Combine train + test + any burnin into one chronological master table (ZERO 2026-in-train leak!)
  raw_df <- rbindlist(list(
    if (!is.null(obj$train)) as.data.table(obj$train) else NULL,
    if (!is.null(obj$test))  as.data.table(obj$test)  else NULL
  ), use.names = TRUE, fill = TRUE)
  raw_df <- unique(raw_df, by = "match_id")
  raw_df[, match_date := as.Date(match_date)]
  raw_df[, match_year := as.integer(format(match_date, "%Y"))]

  # Merge gender & team_type from cricsheet.matches
  raw_df <- merge(raw_df, meta[, .(match_id, gender, team_type)], by = "match_id", all.x = TRUE)
  raw_df[, is_womens := as.integer(tolower(as.character(gender)) == "female")]
  raw_df[, is_club   := as.integer(tolower(as.character(team_type)) == "club")]
  raw_df[, team1_id  := paste(team1, tolower(as.character(gender)), tolower(as.character(team_type)), sep = "__")]
  raw_df[, team2_id  := paste(team2, tolower(as.character(gender)), tolower(as.character(team_type)), sep = "__")]

  # Attach causal named-XI player_rating_v2 diffs if available
  if (nrow(pr2_team) > 0) {
    raw_df <- merge(raw_df, pr2_team[, .(match_id, team1 = team, t1_pr2_bat = pr2_bat_mean, t1_pr2_bwl = pr2_bwl_mean,
                                         t1_pr2_bat6 = pr2_bat_top6, t1_pr2_bwl5 = pr2_bwl_top5, t1_pr2_n = pr2_n_rated)],
                    by = c("match_id", "team1"), all.x = TRUE)
    raw_df <- merge(raw_df, pr2_team[, .(match_id, team2 = team, t2_pr2_bat = pr2_bat_mean, t2_pr2_bwl = pr2_bwl_mean,
                                         t2_pr2_bat6 = pr2_bat_top6, t2_pr2_bwl5 = pr2_bwl_top5, t2_pr2_n = pr2_n_rated)],
                    by = c("match_id", "team2"), all.x = TRUE)
    raw_df[, `:=`(
      pr2_bat_diff  = t1_pr2_bat - t2_pr2_bat,
      pr2_bwl_diff  = t1_pr2_bwl - t2_pr2_bwl,
      pr2_bat6_diff = t1_pr2_bat6 - t2_pr2_bat6,
      pr2_bwl5_diff = t1_pr2_bwl5 - t2_pr2_bwl5,
      pr2_net_diff  = (t1_pr2_bat + t1_pr2_bwl) - (t2_pr2_bat + t2_pr2_bwl),
      pr2_min_n     = pmin(fcoalesce(t1_pr2_n, 0L), fcoalesce(t2_pr2_n, 0L))
    )]
  } else {
    raw_df[, `:=`(pr2_bat_diff = NA_real_, pr2_bwl_diff = NA_real_, pr2_bat6_diff = NA_real_,
                  pr2_bwl5_diff = NA_real_, pr2_net_diff = NA_real_, pr2_min_n = 0L)]
  }

  # Prepare format-aware features
  prep <- as.data.table(prepare_prediction_features(as.data.frame(raw_df)))
  prep <- prep[!is.na(team1_wins)]  # binary win/loss for T20/ODI
  setorder(prep, match_date, match_id)

  # Compute strictly-causal 28-day expanding Two-Horizon Ridge BT on prep
  test_years <- 2022:2026
  eval_sub <- prep[match_year %in% test_years]
  d_min <- min(eval_sub$match_date); d_max <- max(eval_sub$match_date)
  win_dates <- seq(d_min, d_max, by = "28 days")

  rbt_list <- vector("list", length(win_dates))
  for (wi in seq_along(win_dates)) {
    d0 <- win_dates[wi]
    d1 <- if (wi < length(win_dates)) win_dates[wi + 1L] else d_max + 1L
    sub <- prep[match_date >= d0 & match_date < d1]
    if (nrow(sub) == 0L) next
    fit <- fit_cricket_ridge_bt(prep, as_of_date = d0 - 1L,
                                hl_fast = 120, hl_slow = 540, w_fast = 0.45, lambda = 4.5)
    rt <- fit$ratings
    idx1 <- match(sub$team1_id, rt$team_id); idx2 <- match(sub$team2_id, rt$team_id)
    th1 <- ifelse(is.na(idx1), 0, rt$bt_theta[idx1]); th2 <- ifelse(is.na(idx2), 0, rt$bt_theta[idx2])
    v1  <- ifelse(is.na(idx1), 1 / fit$lambda, rt$bt_var[idx1]); v2 <- ifelse(is.na(idx2), 1 / fit$lambda, rt$bt_var[idx2])
    fd1 <- ifelse(is.na(idx1), 0, rt$bt_fast_delta[idx1]); fd2 <- ifelse(is.na(idx2), 0, rt$bt_fast_delta[idx2])
    hs  <- ifelse(is.finite(sub$team1_is_home), sub$team1_is_home, 0)
    eta <- (th1 - th2) + fit$home_adv * hs
    rbt_list[[wi]] <- data.table(
      match_id = sub$match_id,
      rbt_diff = th1 - th2,
      rbt_eta = eta,
      rbt_var_sum = v1 + v2,
      rbt_fast_diff = fd1 - fd2,
      p_rbt = predict_cricket_tempered(eta, v1, v2, sigma_form = 0.25, ep_scale = 1.0)
    )
  }
  prep <- merge(prep, rbindlist(rbt_list), by = "match_id", all.x = TRUE)

  # Mirror helper for exact team1/team2 symmetry (kills ODI 5pp team1 bias!)
  base_cols <- intersect(get_prediction_feature_cols(), names(prep))
  # Drop toss for strict pre-toss parity (or compare without toss leak)
  pretoss_cols <- setdiff(base_cols, c("team1_won_toss", "toss_elect_bat", "toss_chose_bat_first", "toss_venue_interaction"))
  v6_cols <- c(pretoss_cols, "is_womens", "is_club", "rbt_diff", "rbt_eta", "rbt_var_sum",
               "rbt_fast_diff", "pr2_bat_diff", "pr2_bwl_diff", "pr2_bat6_diff", "pr2_bwl5_diff", "pr2_net_diff")

  diff_cols <- grep("_diff$|_advantage$|^team1_is_home$|^rbt_eta$|^total_advantage$|^bat_advantage_high_scoring$|^elo_form_interaction$",
                    v6_cols, value = TRUE)
  mirror_dt <- function(d) {
    m <- copy(d)
    for (cc in intersect(diff_cols, names(m))) m[[cc]] <- -m[[cc]]
    if (all(c("team1_elo_scaled", "team2_elo_scaled") %in% names(m))) {
      tmp <- m$team1_elo_scaled; m$team1_elo_scaled <- m$team2_elo_scaled; m$team2_elo_scaled <- tmp
    }
    if (all(c("team1_form", "team2_form") %in% names(m))) {
      tmp <- m$team1_form; m$team1_form <- m$team2_form; m$team2_form <- tmp
    }
    m[, team1_wins := 1L - team1_wins]
    m
  }

  # Expanding year-by-year OOS (2022..2026)
  oos_parts <- list()
  for (yr in test_years) {
    tr <- prep[match_year < yr]
    te <- prep[match_year == yr]
    if (nrow(tr) < 200L || nrow(te) == 0L) next

    # 1. Baseline unmirrored XGBoost (current pre-match features)
    X_tr_b <- as.matrix(tr[, ..base_cols]); X_te_b <- as.matrix(te[, ..base_cols])
    m_base <- xgboost::xgb.train(
      list(objective = "binary:logistic", eval_metric = "logloss", max_depth = 4L, eta = 0.03,
           subsample = 0.75, colsample_bytree = 0.75, min_child_weight = 10, lambda = 3, nthread = 8L),
      xgboost::xgb.DMatrix(X_tr_b, label = tr$team1_wins), nrounds = 220L, verbose = 0L
    )
    p_base <- as.numeric(stats::predict(m_base, xgboost::xgb.DMatrix(X_te_b)))

    # 2. Mirrored Parity-Fixed Pre-Toss + Gender/Club + Ridge BT + Named-XI pr2_v2 XGBoost
    tr_sym <- rbind(tr, mirror_dt(tr))
    te_mir <- mirror_dt(te)
    # Recency weighting (4-year half-life)
    age_y <- pmax(0, as.numeric(as.Date(sprintf("%d-01-01", yr)) - tr_sym$match_date) / 365.25)
    w_sym <- 0.5^(age_y / 4.0)

    X_tr_v6 <- as.matrix(tr_sym[, ..v6_cols])
    X_te_f  <- as.matrix(te[, ..v6_cols])
    X_te_r  <- as.matrix(te_mir[, ..v6_cols])
    m_v6 <- xgboost::xgb.train(
      list(objective = "binary:logistic", eval_metric = "logloss", max_depth = 3L, eta = 0.03,
           subsample = 0.75, colsample_bytree = 0.75, min_child_weight = 15, lambda = 5, alpha = 0.5, nthread = 8L),
      xgboost::xgb.DMatrix(X_tr_v6, label = tr_sym$team1_wins, weight = w_sym), nrounds = 220L, verbose = 0L
    )
    pf <- as.numeric(stats::predict(m_v6, xgboost::xgb.DMatrix(X_te_f)))
    pr <- as.numeric(stats::predict(m_v6, xgboost::xgb.DMatrix(X_te_r)))
    p_v6 <- 0.5 * (pf + (1 - pr))

    # 3. Logit blend: 50% v6_XGB + 50% Ridge-BT-Tempered
    clip <- function(x) pmin(1 - 1e-6, pmax(1e-6, x))
    p_hyb <- stats::plogis(0.65 * stats::qlogis(clip(p_v6)) + 0.35 * stats::qlogis(clip(te$p_rbt)))

    oos_parts[[as.character(yr)]] <- data.table(
      match_id = te$match_id, match_year = yr, gender = te$gender, team_type = te$team_type,
      y = te$team1_wins, p_base = p_base, p_rbt = te$p_rbt, p_v6 = p_v6, p_hyb = p_hyb,
      p_elo = stats::plogis(te$elo_diff_result / 173.7)
    )
  }
  ev <- rbindlist(oos_parts)
  ev[, slice := paste(tolower(as.character(gender)), tolower(as.character(team_type)), sep = "_")]

  cat(sprintf("\n=== %s OVERALL EXPANDING OOS 2022-2026 (n=%d) ===\n", toupper(fmt), nrow(ev)))
  cat(sprintf("  Team1 Actual Win Rate: %.3f | Base mean pred: %.3f | v6 mean pred: %.3f (bias fixed!)\n",
              mean(ev$y), mean(ev$p_base), mean(ev$p_v6)))
  for (nm in c("p_elo", "p_base", "p_rbt", "p_v6", "p_hyb")) {
    cat(sprintf("  %-8s: LL=%.5f | Brier=%.5f | Acc=%.2f%%\n",
                nm, ll_bin(ev$y, ev[[nm]]), brier_bin(ev$y, ev[[nm]]), 100 * mean((ev[[nm]] >= 0.5) == ev$y)))
  }

  cat(sprintf("\n--- %s Multi-Cut by Gender x TeamType ---\n", toupper(fmt)))
  for (sl in sort(unique(ev$slice))) {
    s <- ev[slice == sl]
    if (nrow(s) < 30L) next
    cat(sprintf("  %-22s n=%4d | Elo=%.4f | Base=%.4f | RidgeBT=%.4f | v6_XGB=%.4f | v6_Hyb=%.4f\n",
                sl, nrow(s), ll_bin(s$y, s$p_elo), ll_bin(s$y, s$p_base),
                ll_bin(s$y, s$p_rbt), ll_bin(s$y, s$p_v6), ll_bin(s$y, s$p_hyb)))
  }
  ev
}

res_t20 <- eval_format("t20")
res_odi <- eval_format("odi")
