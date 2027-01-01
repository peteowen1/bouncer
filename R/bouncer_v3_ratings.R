# Layer 3: Unified Predictive Player Rating Engine (bouncer v3)
#
# One coherent per-match-played rating system replacing the split
# `calculate_player_rating_v2()` / `calculate_player_value_v2()` pair:
#   - Every player who batted, bowled, or fielded in a match = 1 appearance
#     (0 in any discipline they did not participate in that match).
#   - Situational wicket valuation lambda(state) via fit_situational_lambda()
#     and zero-sum fielding/keeper attribution via compute_ball_values_v3().
#   - Opponent- and competition-adjusted separately on the "runs" basis
#     (bat_run, bowl_econ) and "survival" basis (bat_wkt, bowl_wkt weighted by
#     situational lambda(state)).
#   - Component-specific Empirical-Bayes shrinkage priors k_c derived separately
#     for all 5 components (bat_run, bat_wkt, bowl_econ, bowl_wkt, field) via
#     derive_shrinkage_prior(), clamped to [10, 120] matches.
#   - Bat and bowl components shrink toward debut-player mean; field is centered
#     across the shared 11-player pool and shrinks toward 0.
#   - Unified exponential time decay (decay_days) and two-part ageing curve
#     applied cleanly across batting and bowling.
#   - Exact additive identities across all tabs (Overall, Batters, Bowlers):
#       bat_rating     = bat_run_rating + bat_wkt_rating
#       bowl_rating    = bowl_econ_rating + bowl_wkt_rating
#       bouncer_rating = bat_rating + bowl_rating + field_rating


# Fast exact sparse pair-aggregated implementation of fit_two_way_effects() (matches to < 1e-14)
.fit_two_way_matrix_v3 <- function(batter_id, bowler_id, Y_mat,
                                   prior_balls = 60, iterations = 20L) {
  u_bat <- unique(batter_id)
  u_bwl <- unique(bowler_id)
  n_bat <- length(u_bat)
  n_bwl <- length(u_bwl)
  k <- ncol(Y_mat)

  if (n_bat == 0L || n_bwl == 0L || nrow(Y_mat) == 0L) {
    ae <- matrix(0.0, nrow = n_bat, ncol = k, dimnames = list(u_bat, colnames(Y_mat)))
    be <- matrix(0.0, nrow = n_bwl, ncol = k, dimnames = list(u_bwl, colnames(Y_mat)))
    return(list(batter = ae, bowler = be))
  }

  bi <- if (is.character(batter_id)) data.table::chmatch(batter_id, u_bat) else match(batter_id, u_bat)
  wi <- if (is.character(bowler_id)) data.table::chmatch(bowler_id, u_bwl) else match(bowler_id, u_bwl)
  nb <- tabulate(bi, n_bat)
  nw <- tabulate(wi, n_bwl)
  ae <- matrix(0.0, nrow = n_bat, ncol = k)
  be <- matrix(0.0, nrow = n_bwl, ncol = k)
  inv_nb <- 1.0 / (nb + prior_balls)
  inv_nw <- 1.0 / (nw + prior_balls)

  # Exact algebraic collapse: sum_{t: b_t = i} (Y_t - beta_{w_t}) = S_bat[i,] - (C %*% beta)[i,]
  # Pre-aggregating (bi, wi) pairs reduces millions of balls to ~300k sparse non-zeros.
  S_bat <- rowsum(Y_mat, bi, reorder = TRUE)
  S_bwl <- rowsum(Y_mat, wi, reorder = TRUE)
  pairs <- data.table::setDT(list(bi = bi, wi = wi))[, .N, by = .(bi, wi)]
  C_bw <- Matrix::sparseMatrix(
    i = pairs$bi,
    j = pairs$wi,
    x = as.numeric(pairs$N),
    dims = c(n_bat, n_bwl)
  )

  for (it in seq_len(iterations)) {
    ae <- (S_bat - as.matrix(C_bw %*% be)) * inv_nb
    be <- (S_bwl - as.matrix(Matrix::crossprod(C_bw, ae))) * inv_nw
  }
  rownames(ae) <- u_bat
  rownames(be) <- u_bwl
  colnames(ae) <- colnames(Y_mat)
  colnames(be) <- colnames(Y_mat)
  list(batter = ae, bowler = be)
}


# Internal helper: derive clamped component shrinkage prior + variance diagnostics
.derive_component_prior_v3 <- function(pm_dt, col, active_pids = NULL,
                                       clamp = c(10, 120), fallback_k = 60) {
  sub <- pm_dt[, .(player_id, match_id, v = get(col))]
  if (!is.null(active_pids) && length(active_pids) > 0L) {
    sub_act <- sub[player_id %in% active_pids]
    if (nrow(sub_act) >= 100L) sub <- sub_act
  }
  sub <- sub[is.finite(v)]
  v_var <- if (nrow(sub) > 1L) stats::var(sub$v) else 1.0
  if (!is.finite(v_var) || v_var <= 0) v_var <- 1e-6

  est <- tryCatch(
    suppressMessages(suppressWarnings(derive_shrinkage_prior(sub))),
    error = function(e) {
      list(k = clamp[2], s2_within = v_var, s2_between = 0,
           players = data.table::uniqueN(sub$player_id), share = 0,
           method = "fallback_unidentified")
    }
  )

  k_raw <- if (is.list(est) && is.finite(est$k)) as.numeric(est$k) else fallback_k
  s2_w <- if (is.list(est) && is.finite(est$s2_within) && est$s2_within > 0) {
    as.numeric(est$s2_within)
  } else {
    v_var
  }
  s2_b <- if (is.list(est) && is.finite(est$s2_between)) as.numeric(est$s2_between) else NA_real_
  method <- if (is.list(est) && !is.null(est$method)) as.character(est$method) else "fallback"

  k_clamped <- min(max(k_raw, clamp[1]), clamp[2])
  list(
    k = k_clamped,
    k_raw = k_raw,
    s2_within = s2_w,
    s2_between = s2_b,
    method = method
  )
}


# Internal helper: compute pre-ball match lead for Test deliveries
.compute_test_lead_pre <- function(b) {
  inn_tot <- b[, .(
    inn_runs = max(total_runs, na.rm = TRUE)
  ), by = .(match_id, innings_number, batting_team)]
  data.table::setorder(inn_tot, match_id, innings_number)
  inn_tot[, cum_all_prev := cumsum(inn_runs) - inn_runs, by = match_id]
  inn_tot[, prev_bat := cumsum(inn_runs) - inn_runs, by = .(match_id, batting_team)]
  inn_tot[, prev_bowl := cum_all_prev - prev_bat]
  b[inn_tot, on = .(match_id, innings_number, batting_team),
    `:=`(.prev_bat = i.prev_bat, .prev_bowl = i.prev_bowl)]
  b[, lead_pre := data.table::fifelse(
    is.na(.prev_bat) | is.na(.prev_bowl),
    0,
    .prev_bat + runs_pre - .prev_bowl
  )]
  b[, c(".prev_bat", ".prev_bowl") := NULL]
  b
}


#' Calculate Unified Bouncer v3 Player Ratings
#'
#' Computes strictly causal, opponent- and competition-adjusted, component-shrunk
#' predictive player ratings on a single unified per-match-played scale across
#' batting, bowling, and fielding/wicketkeeping.
#'
#' @details
#' Every player who batted, bowled, or fielded in a match receives one row in the
#' unified player-match appearance table (with `0` in any discipline they did not
#' participate in). Exact additive composition holds on every player row:
#' \itemize{
#'   \item `bat_rating = bat_run_rating + bat_wkt_rating`
#'   \item `bowl_rating = bowl_econ_rating + bowl_wkt_rating`
#'   \item `bouncer_rating = bat_rating + bowl_rating + field_rating`
#' }
#'
#' Five separate Empirical-Bayes shrinkage priors `k_c` (clamped to `[10, 120]`
#' matches) are derived causally via [derive_shrinkage_prior()] for `bat_run`,
#' `bat_wkt`, `bowl_econ`, `bowl_wkt`, and `field`, allowing repeatable
#' components (`bowl_econ`, `bat_run`) to retain sharper signal while noisier
#' components (`bowl_wkt`, `field`) shrink more strongly. Batting and bowling
#' components shrink toward their debut-player mean (first 10 matches up to
#' `as_at`), while fielding is centered across the shared 11-player pool and
#' shrinks toward `0`.
#'
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param gender Character. `"male"` or `"female"`.
#' @param conn DBI connection. Opened `read_only = TRUE` and closed on exit when
#'   `NULL`.
#' @param as_at Date or character (`YYYY-MM-DD`), or `NULL`. Strictly filters
#'   all balls, resource surfaces, opponent effects, competition adjustments,
#'   debut priors, shrinkage estimates, and ageing curves to `match_date <= as_at`.
#' @param match_type_filter Optional character vector of lowercase `match_type`
#'   values (e.g. `"test"` for Test internationals only).
#' @param id_map Optional output of [build_player_id_map()]. Built when `NULL`.
#' @param decay_days Numeric or `NULL`. Unified exponential time-decay constant
#'   in days across all components. When `NULL` (default), uses format-aware
#'   cadence (`1095` T20, `1460` ODI, `1825` Test).
#' @param use_situational_lambda Logical. If `TRUE` (default), prices wickets
#'   with causal state-dependent [fit_situational_lambda()]; if `FALSE`, uses
#'   flat [get_raa_lambda()].
#' @param ageing Character. `"two_part"` (default) or `"none"`.
#' @param min_balls Integer. Minimum combined career balls (`bat_balls + bowl_balls`)
#'   to include a player in the returned table. Default `1L`.
#' @param use_squads Logical. If `TRUE` (default) and `main.match_squads` exists
#'   in `conn`, includes full 22-player playing-XI appearances from
#'   `main.match_squads` (unioned with delivery appearances so matches absent
#'   from `match_squads` or impact subs are preserved). Falls back gracefully
#'   to delivery appearances when `main.match_squads` is not present.
#' @param use_xcatch_fielding Logical. If `TRUE` (default) and calibrated
#'   per-match `xCatch` + Exact Ground Runs fielding RAA
#'   (`cricinfo_fielding_match_raa.parquet`) is available, replaces legacy
#'   dismissal-only `v_field_raw` on rich-commentary matches while preserving
#'   legacy fielding RAA on non-commentary matches and exact additive
#'   `bouncer_rating = bat_rating + bowl_rating + field_rating`.
#' @param xcatch_fielding_path Optional character path to
#'   `cricinfo_fielding_match_raa.parquet`. When `NULL` (default), searches
#'   `find_bouncerdata_dir()` under `espn_playbyplay/`.
#'
#' @return A `data.table` ordered by `-bouncer_rating` with columns `rank`,
#'   `player_id`, `player_name`, `bouncer_rating`, `bat_rating`, `bowl_rating`,
#'   `field_rating`, `bat_run_rating`, `bat_wkt_rating`, `bowl_econ_rating`,
#'   `bowl_wkt_rating`, `rating_se`, `effective_matches`, `matches`,
#'   `bat_innings`, `bowl_innings`, `bat_balls`, `bowl_balls`, `is_wk`,
#'   `provisional`, `form_last10`, `bat_form_last10`, `bowl_form_last10`,
#'   `form_delta`, `bat_form_delta`, `bowl_form_delta`, `bat_avg`, `bat_sr`,
#'   `bat_per_inn`, `bat_per_100b`, `bowl_avg`, `bowl_econ_raw`,
#'   `bowl_per_24b`, `bowl_per_std_overs`, `main_comp`, `last_match`, `as_at`,
#'   `age`, `dob_source`. Component shrinkage prior diagnostics are attached as
#'   `attr(res, "component_priors")`.
#'
#' @export
calculate_bouncer_v3_ratings <- function(format = c("t20", "odi", "test"),
                                         gender = c("male", "female"),
                                         conn = NULL,
                                         as_at = NULL,
                                         match_type_filter = NULL,
                                         id_map = NULL,
                                         decay_days = NULL,
                                         use_situational_lambda = TRUE,
                                         ageing = c("two_part", "none"),
                                         min_balls = 1L,
                                         use_squads = TRUE,
                                         use_xcatch_fielding = TRUE,
                                         xcatch_fielding_path = NULL) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  ageing <- match.arg(ageing)
  if (is.null(decay_days)) {
    decay_days <- switch(format, t20 = 1095, odi = 1460, test = 1825)
  }
  stopifnot(is.numeric(decay_days), length(decay_days) == 1L,
            is.finite(decay_days), decay_days > 0)
  as_at_date <- if (is.null(as_at)) NULL else as.Date(as_at)

  own <- is.null(conn)
  if (own) {
    conn <- get_db_connection(read_only = TRUE)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }

  if (is.null(id_map)) id_map <- build_player_id_map(conn)

  # -------------------------------------------------------------------------
  # 1. Load deliveries joined with cricsheet_ball_raa strictly <= as_at
  # -------------------------------------------------------------------------
  mt_filter <- .match_type_filter_sql(match_type_filter)
  date_filter <- if (is.null(as_at_date)) "" else {
    sprintf(" AND r.match_date <= DATE '%s'", format(as_at_date))
  }
  comp_sql <- .competition_sql(format)

  # Trim unused columns (delivery_id, bowling_team, legbyes), fetch Test-only
  # columns for Test and LO-only columns (including exp_runs/exp_wicket for the
  # limited-overs Bellman cap) for T20/ODI, and normalize wicket_kind in SQL
  # strictly on wicket rows (~4%).
  fmt_cols <- if (format == "test") {
    "      d.batting_team,
      COALESCE(d.total_runs, 0) AS total_runs,
      GREATEST(0, COALESCE(d.total_runs, 0) - COALESCE(d.runs_total, 0)) AS runs_pre,"
  } else {
    "      r.over_number,
      r.ball_number,
      r.exp_runs,
      r.exp_wicket,"
  }

  del_cols <- tryCatch(
    names(DBI::dbGetQuery(conn, "SELECT * FROM cricsheet.deliveries LIMIT 0")),
    error = function(e) character()
  )
  fh_sel <- if ("is_free_hit" %in% del_cols) {
    ",\n      COALESCE(d.is_free_hit, FALSE) AS is_free_hit"
  } else {
    ""
  }

  q <- sprintf("
    SELECT
      r.match_id,
      CAST(r.match_date AS DATE) AS match_date,
      r.innings_number,
%s
      r.batter_id,
      r.bowler_id,
      r.actual_runs,
      r.is_wicket,
      r.raa_run,
      r.waa,
      %s AS comp,
      GREATEST(0, COALESCE(d.wickets_fallen, 0) - CAST(r.is_wicket AS INT)) AS wickets_pre,
      CASE WHEN CAST(r.is_wicket AS INT) = 1 THEN LOWER(TRIM(d.wicket_kind)) END AS wicket_kind,
      CASE WHEN CAST(r.is_wicket AS INT) = 1 THEN d.player_out_id END AS player_out_id,
      CASE WHEN CAST(r.is_wicket AS INT) = 1 THEN d.fielder1_id END AS fielder1_id,
      CASE WHEN CAST(r.is_wicket AS INT) = 1 THEN d.fielder2_id END AS fielder2_id,
      COALESCE(d.fielder1_is_sub, FALSE) AS fielder1_is_sub,
      COALESCE(d.fielder2_is_sub, FALSE) AS fielder2_is_sub,
      COALESCE(d.byes, 0)    AS byes,
      COALESCE(d.wides, 0)   AS wides,
      COALESCE(d.noballs, 0) AS noballs%s
    FROM main.cricsheet_ball_raa r
    JOIN cricsheet.matches m ON m.match_id = r.match_id
    JOIN cricsheet.deliveries d ON d.delivery_id = r.delivery_id
    WHERE r.format = '%s' AND r.gender = '%s'%s%s
  ", fmt_cols, comp_sql, fh_sel, toupper(format), gender, mt_filter, date_filter)

  b <- data.table::as.data.table(DBI::dbGetQuery(conn, q))
  if (!nrow(b)) {
    cli::cli_abort("No rows in {.field main.cricsheet_ball_raa} for {format}/{gender}.")
  }

  canonicalise_player_ids(
    b, id_map,
    cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id")
  )
  if (!inherits(b$match_date, "Date")) {
    b[, match_date := as.Date(match_date)]
  }

  if (format == "test") {
    b <- .compute_test_lead_pre(b)
  } else {
    b[, lead_pre := 0]
  }

  # -------------------------------------------------------------------------
  # 2. Layer 0 & Layer 1: Situational lambda + zero-sum ball values
  # -------------------------------------------------------------------------
  lambda_obj <- if (isTRUE(use_situational_lambda)) {
    fit_situational_lambda(format = format, gender = gender, conn = conn, as_at = as_at_date)
  } else {
    NULL
  }

  bv <- compute_ball_values_v3(
    deliveries = b,
    format = format,
    lambda_obj = lambda_obj,
    verify_conservation = TRUE
  )

  # -------------------------------------------------------------------------
  # 3. Opponent & Competition Adjustment (runs basis + survival basis)
  # -------------------------------------------------------------------------
  ref_comps <- default_competition_reference(format, gender)

  # Single DuckDB aggregation shared across runs and survival competition factors
  d_cf <- tryCatch(
    suppressMessages(.query_competition_factor_agg(
      conn, format, gender, id_map = id_map, as_at = as_at_date
    )),
    error = function(e) NULL
  )
  fac_runs <- if (!is.null(d_cf)) {
    tryCatch(
      suppressMessages(.fit_competition_factors_from_agg(d_cf, ref_comps, basis = "runs")),
      error = function(e) data.table::data.table(comp = ref_comps, factor = 1.0)
    )
  } else {
    data.table::data.table(comp = ref_comps, factor = 1.0)
  }
  fac_surv <- if (!is.null(d_cf)) {
    tryCatch(
      suppressMessages(.fit_competition_factors_from_agg(d_cf, ref_comps, basis = "survival")),
      error = function(e) data.table::data.table(comp = ref_comps, factor = 1.0)
    )
  } else {
    data.table::data.table(comp = ref_comps, factor = 1.0)
  }

  # Pre-index competition string -> small integer code once (avoids 10x multi-million
  # named-character lookups across factor and offset application)
  u_comp <- unique(bv$comp)
  comp_idx <- data.table::chmatch(bv$comp, u_comp)

  cf_runs_u <- fac_runs$factor[data.table::chmatch(u_comp, fac_runs$comp)]
  cf_runs_u[is.na(cf_runs_u) | !is.finite(cf_runs_u) | cf_runs_u <= 0] <- 1.0
  cf_runs <- cf_runs_u[comp_idx]

  cf_surv_u <- fac_surv$factor[data.table::chmatch(u_comp, fac_surv$comp)]
  cf_surv_u[is.na(cf_surv_u) | !is.finite(cf_surv_u) | cf_surv_u <= 0] <- 1.0
  cf_surv <- cf_surv_u[comp_idx]

  # Two-way opponent effects on unpriced runs (raa_run) and unpriced survival (waa)
  Y_tw <- cbind(
    run = bv$raa_run,
    waa = bv$waa
  )
  eff <- .fit_two_way_matrix_v3(bv$batter_id, bv$bowler_id, Y_tw,
                                prior_balls = 60, iterations = 20L)

  bwl_idx <- data.table::chmatch(bv$bowler_id, rownames(eff$bowler))
  bat_idx <- data.table::chmatch(bv$batter_id, rownames(eff$batter))

  oe_bwl_run <- eff$bowler[bwl_idx, "run"]; if (anyNA(oe_bwl_run)) oe_bwl_run[is.na(oe_bwl_run)] <- 0
  oe_bat_run <- eff$batter[bat_idx, "run"]; if (anyNA(oe_bat_run)) oe_bat_run[is.na(oe_bat_run)] <- 0
  oe_bwl_waa <- eff$bowler[bwl_idx, "waa"]; if (anyNA(oe_bwl_waa)) oe_bwl_waa[is.na(oe_bwl_waa)] <- 0
  oe_bat_waa <- eff$batter[bat_idx, "waa"]; if (anyNA(oe_bat_waa)) oe_bat_waa[is.na(oe_bat_waa)] <- 0

  # Helper to fit & apply competition offsets safely
  adj_channel <- function(raw_bat_sign, id_vec, id_name, cfac, sgn) {
    tmp_dt <- data.table::setDT(list(comp = bv$comp, pid = id_vec, v0 = raw_bat_sign))
    data.table::setnames(tmp_dt, "pid", id_name)
    offs <- tryCatch(
      suppressMessages(fit_competition_offsets(tmp_dt, id_name, "v0", ref_comps)),
      error = function(e) data.table::data.table(comp = ref_comps, m_here = 0, m_ref = 0)
    )
    om <- data.table::chmatch(u_comp, offs$comp)
    mh_u <- offs$m_here[om]; mh_u[is.na(mh_u)] <- 0
    mr_u <- offs$m_ref[om];  mr_u[is.na(mr_u)] <- 0
    sgn * .competition_adjust(raw_bat_sign, mh_u[comp_idx], mr_u[comp_idx], cfac)
  }

  # Runs channel: bat_run and bowl_econ (runs basis)
  v0_bat_run  <- bv$bat_run - oe_bwl_run
  v0_bowl_run <- (-bv$bowl_econ) - oe_bat_run

  bv[, adj_bat_run   := adj_channel(v0_bat_run,  bv$batter_id, "batter_id", cf_runs,  1.0)]
  bv[, adj_bowl_econ := adj_channel(v0_bowl_run, bv$bowler_id, "bowler_id", cf_runs, -1.0)]

  # Survival channel: bat_wkt and bowl_wkt (survival basis, priced by situational lambda)
  # Center bowl_waa_eff to match the ball-level mean of bat_waa_eff so the
  # expected fielding share of exp_wicket (~18% catches / 30% stumpings / 100%
  # run-outs, centered separately in v_field) does not create a systematic
  # negative volume debit on bowlers.
  lam <- bv$lambda_used
  lam_pos <- lam > 0
  bat_waa_eff  <- data.table::fifelse(lam_pos, bv$bat_wkt / lam, 0)
  bowl_waa_eff <- data.table::fifelse(lam_pos, (-bv$bowl_wkt) / lam, 0)
  bowl_waa_eff <- bowl_waa_eff + mean(bat_waa_eff - bowl_waa_eff)

  v0_bat_waa  <- bat_waa_eff  - oe_bwl_waa
  v0_bowl_waa <- bowl_waa_eff - oe_bat_waa

  adj_bat_waa  <- adj_channel(v0_bat_waa,  bv$batter_credit_id, "batter_id", cf_surv,  1.0)
  adj_bowl_waa <- adj_channel(v0_bowl_waa, bv$bowler_id,        "bowler_id", cf_surv, -1.0)

  bv[, adj_bat_wkt  := lam * adj_bat_waa]
  bv[, adj_bowl_wkt := lam * adj_bowl_waa]

  # -------------------------------------------------------------------------
  # 4. Unified Player x Match Appearance Table
  # -------------------------------------------------------------------------
  # Match metadata (date & normalised comp) via C radix duplicated() (no group eval)
  m_meta <- bv[!duplicated(bv$match_id), .(match_id, match_date, comp)]

  # Batting aggregation: two-step pure-GForce rollup (avoids 150k+ R uniqueN calls)
  bat_r_inn <- bv[, .(
    v_bat_run = sum(adj_bat_run),
    raw_bat_run = sum(bat_run),
    bat_balls = .N,
    bat_runs_scored = sum(actual_runs)
  ), by = .(player_id = batter_id, match_id, innings_number)]
  bat_r <- bat_r_inn[, .(
    v_bat_run = sum(v_bat_run),
    raw_bat_run = sum(raw_bat_run),
    bat_balls = sum(bat_balls),
    bat_runs_scored = sum(bat_runs_scored),
    bat_innings = .N
  ), by = .(player_id, match_id)]

  if (!is.integer(bv$is_wicket)) {
    bv[, .is_wkt_i := as.integer(is_wicket)]
  } else {
    bv[, .is_wkt_i := is_wicket]
  }
  bat_w <- bv[, .(
    v_bat_wkt = sum(adj_bat_wkt),
    raw_bat_wkt = sum(bat_wkt),
    bat_outs = sum(.is_wkt_i)
  ), by = .(player_id = batter_credit_id, match_id)]

  # Bowling aggregation: normalize wicket_kind ONLY on wicket rows (~4%), pure GForce rollup
  n_bv <- nrow(bv)
  bwl_wkt_flag <- integer(n_bv)
  w_idx_bv <- which(!is.na(bv$is_wicket) & as.logical(bv$is_wicket))
  wk_w_bv <- character()
  if (length(w_idx_bv)) {
    wk_w_bv <- tolower(trimws(as.character(bv$wicket_kind[w_idx_bv])))
    if (anyNA(wk_w_bv)) wk_w_bv[is.na(wk_w_bv)] <- ""
    bwl_wkt_flag[w_idx_bv] <- as.integer(
      wk_w_bv %in% c("bowled", "lbw", "caught", "caught and bowled", "stumped", "hit wicket")
    )
  }
  bv[, .bwl_wkt := bwl_wkt_flag]
  bv[, .bwl_runs := as.numeric(actual_runs) + as.numeric(wides) + as.numeric(noballs)]

  bowl_inn <- bv[, .(
    v_bowl_econ = sum(adj_bowl_econ),
    v_bowl_wkt = sum(adj_bowl_wkt),
    raw_bowl_econ = sum(bowl_econ),
    raw_bowl_wkt = sum(bowl_wkt),
    bowl_balls = .N,
    bowl_runs = sum(.bwl_runs),
    bowl_wkts = sum(.bwl_wkt)
  ), by = .(player_id = bowler_id, match_id, innings_number)]
  bowl_agg <- bowl_inn[, .(
    v_bowl_econ = sum(v_bowl_econ),
    v_bowl_wkt = sum(v_bowl_wkt),
    raw_bowl_econ = sum(raw_bowl_econ),
    raw_bowl_wkt = sum(raw_bowl_wkt),
    bowl_balls = sum(bowl_balls),
    bowl_runs = sum(bowl_runs),
    bowl_wkts = sum(bowl_wkts),
    bowl_innings = .N
  ), by = .(player_id, match_id)]

  # Fielding aggregation (fielder1_credit_id + fielder2_credit_id)
  f1_idx <- which(!is.na(bv$fielder1_credit_id) & nzchar(bv$fielder1_credit_id))
  f1_agg <- if (length(f1_idx)) {
    data.table::setDT(list(
      player_id = bv$fielder1_credit_id[f1_idx],
      match_id = bv$match_id[f1_idx],
      v_field = bv$field1_net[f1_idx]
    ))[, .(v_field = sum(v_field)), by = .(player_id, match_id)]
  } else {
    data.table::data.table(player_id = character(), match_id = character(), v_field = numeric())
  }

  f2_idx <- which(!is.na(bv$fielder2_credit_id) & nzchar(bv$fielder2_credit_id))
  f2_agg <- if (length(f2_idx)) {
    data.table::setDT(list(
      player_id = bv$fielder2_credit_id[f2_idx],
      match_id = bv$match_id[f2_idx],
      v_field = bv$field2_net[f2_idx]
    ))[, .(v_field = sum(v_field)), by = .(player_id, match_id)]
  } else {
    data.table::data.table(player_id = character(), match_id = character(), v_field = numeric())
  }

  fld_agg <- data.table::rbindlist(list(f1_agg, f2_agg))[, .(
    v_field_raw = sum(v_field)
  ), by = .(player_id, match_id)]

  # Keeper indicators per player (stumpings from wicket subset; innings from innings_keepers attr)
  st_pos_bv <- if (length(w_idx_bv)) which(wk_w_bv == "stumped") else integer()
  stump_by_p <- if (length(st_pos_bv)) {
    st_f1 <- bv$fielder1_credit_id[w_idx_bv[st_pos_bv]]
    st_f1 <- st_f1[!is.na(st_f1) & nzchar(st_f1)]
    if (length(st_f1)) {
      data.table::setDT(list(player_id = st_f1))[, .(stumpings = .N), by = player_id]
    } else {
      data.table::data.table(player_id = character(), stumpings = integer())
    }
  } else {
    data.table::data.table(player_id = character(), stumpings = integer())
  }

  ik <- attr(bv, "innings_keepers")
  if (!is.null(ik) && nrow(ik) > 0L) {
    ik_ok <- ik[!is.na(keeper_id) & nzchar(keeper_id)]
    k_inns_by_p <- ik_ok[, .(
      keeper_innings = .N,
      keeper_matches = data.table::uniqueN(match_id)
    ), by = .(player_id = keeper_id)]
    k_match_app <- unique(ik_ok[, .(player_id = keeper_id, match_id)])
  } else {
    k_inns_tmp <- unique(bv[!is.na(keeper_id) & nzchar(keeper_id),
                            .(player_id = keeper_id, match_id, innings_number)])
    k_inns_by_p <- k_inns_tmp[, .(
      keeper_innings = .N,
      keeper_matches = data.table::uniqueN(match_id)
    ), by = player_id]
    k_match_app <- unique(k_inns_tmp[, .(player_id, match_id)])
  }

  # Optional full 22-player XI appearances from main.match_squads when available
  sq_app <- NULL
  if (isTRUE(use_squads)) {
    has_squads <- tryCatch({
      chk <- DBI::dbGetQuery(conn, "
        SELECT 1 AS ok FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = 'match_squads'
        LIMIT 1
      ")
      nrow(chk) > 0L
    }, error = function(e) FALSE)

    if (has_squads) {
      sq_types <- .rating_match_types(format)
      sq_date <- if (is.null(as_at_date)) "" else {
        sprintf(" AND CAST(m.match_date AS DATE) <= DATE '%s'", format(as_at_date))
      }
      sq_q <- sprintf("
        SELECT DISTINCT s.player_id, s.match_id
        FROM main.match_squads s
        JOIN cricsheet.matches m ON m.match_id = s.match_id
        WHERE LOWER(m.match_type) IN (%s)
          AND LOWER(m.gender) = '%s'%s%s
          AND s.player_id IS NOT NULL
          AND s.player_id <> ''
      ", sq_types, gender, mt_filter, sq_date)
      sq <- tryCatch(
        data.table::as.data.table(DBI::dbGetQuery(conn, sq_q)),
        error = function(e) NULL
      )
      if (!is.null(sq) && nrow(sq) > 0L) {
        sq <- sq[!is.na(data.table::chmatch(match_id, m_meta$match_id))]
        if (nrow(sq) > 0L) {
          sq_aligned <- align_player_id_schemes(
            sq$player_id, bv$batter_id,
            conn = conn, context = "bouncer_v3 match_squads vs cricsheet_ball_raa"
          )
          if (isTRUE(attr(sq_aligned, "bridged"))) {
            sq[, player_id := as.character(sq_aligned)]
          }
          canonicalise_player_ids(sq, id_map, cols = "player_id")
          sq_app <- sq[, .(player_id, match_id)]
        }
      }
    }
  }

  # All players who appeared in each match (squad XI unioned with bat/bowl/field/keeper)
  app_parts <- list(
    bat_r[, .(player_id, match_id)],
    bat_w[, .(player_id, match_id)],
    bowl_agg[, .(player_id, match_id)],
    fld_agg[, .(player_id, match_id)],
    k_match_app
  )
  if (!is.null(sq_app)) app_parts[[length(app_parts) + 1L]] <- sq_app

  pm <- unique(data.table::rbindlist(app_parts))
  pm <- pm[!is.na(player_id) & nzchar(player_id)]

  # Fast in-place data.table reference joins (replaces 6 sequential merge() copies)
  pm[m_meta, on = "match_id", `:=`(match_date = i.match_date, comp = i.comp)]
  pm[, `:=`(
    v_bat_run = 0, raw_bat_run = 0, bat_balls = 0L, bat_runs_scored = 0, bat_innings = 0L,
    v_bat_wkt = 0, raw_bat_wkt = 0, bat_outs = 0L,
    v_bowl_econ = 0, v_bowl_wkt = 0, raw_bowl_econ = 0, raw_bowl_wkt = 0,
    bowl_balls = 0L, bowl_runs = 0, bowl_wkts = 0L, bowl_innings = 0L,
    v_field_raw = 0
  )]
  data.table::setkey(pm, player_id, match_id)
  pm[bat_r, on = .(player_id, match_id), `:=`(
    v_bat_run = i.v_bat_run,
    raw_bat_run = i.raw_bat_run,
    bat_balls = i.bat_balls,
    bat_runs_scored = i.bat_runs_scored,
    bat_innings = i.bat_innings
  )]
  pm[bat_w, on = .(player_id, match_id), `:=`(
    v_bat_wkt = i.v_bat_wkt,
    raw_bat_wkt = i.raw_bat_wkt,
    bat_outs = i.bat_outs
  )]
  pm[bowl_agg, on = .(player_id, match_id), `:=`(
    v_bowl_econ = i.v_bowl_econ,
    v_bowl_wkt = i.v_bowl_wkt,
    raw_bowl_econ = i.raw_bowl_econ,
    raw_bowl_wkt = i.raw_bowl_wkt,
    bowl_balls = i.bowl_balls,
    bowl_runs = i.bowl_runs,
    bowl_wkts = i.bowl_wkts,
    bowl_innings = i.bowl_innings
  )]
  pm[fld_agg, on = .(player_id, match_id), v_field_raw := i.v_field_raw]

  # Optional calibrated xCatch + Exact Ground Runs per-match fielding RAA
  # (replaces dismissal-only v_field_raw on rich-commentary matches only,
  # strictly restricted to match_ids already filtered <= as_at in pm)
  if (isTRUE(use_xcatch_fielding) && requireNamespace("arrow", quietly = TRUE)) {
    xc_path <- xcatch_fielding_path
    if (is.null(xc_path) || !nzchar(xc_path)) {
      bd <- tryCatch(find_bouncerdata_dir(), error = function(e) NULL)
      if (!is.null(bd)) {
        cands <- c(
          file.path(bd, "espn_playbyplay", "cricinfo_fielding_match_raa.parquet"),
          file.path(bd, "espn_playbyplay", "combined", "cricinfo_fielding_match_raa.parquet")
        )
        hit <- cands[file.exists(cands)]
        if (length(hit)) xc_path <- hit[1L]
      }
    }
    if (!is.null(xc_path) && nzchar(xc_path) && file.exists(xc_path)) {
      xc <- tryCatch(
        data.table::as.data.table(arrow::read_parquet(xc_path)),
        error = function(e) NULL
      )
      if (!is.null(xc) && nrow(xc) > 0L &&
          all(c("match_id", "player_id", "format", "gender", "field_raa_xcatch") %in% names(xc))) {
        target_fmt <- format
        target_gnd <- gender
        xc <- xc[tolower(as.character(format)) == target_fmt &
                   tolower(as.character(gender)) == target_gnd]
        if (nrow(xc) > 0L) {
          xc[, `:=`(
            match_id = as.character(match_id),
            player_id = as.character(player_id),
            field_raa_xcatch = as.numeric(field_raa_xcatch)
          )]
          xc <- xc[!is.na(data.table::chmatch(match_id, m_meta$match_id)) &
                     is.finite(field_raa_xcatch)]
          if (nrow(xc) > 0L) {
            xc_aligned <- align_player_id_schemes(
              xc$player_id, pm$player_id,
              conn = conn, context = "bouncer_v3 xcatch_fielding vs pm"
            )
            if (isTRUE(attr(xc_aligned, "bridged"))) {
              xc[, player_id := as.character(xc_aligned)]
            }
            canonicalise_player_ids(xc, id_map, cols = "player_id")
            xc_agg <- xc[, .(v_xc = sum(field_raa_xcatch)), by = .(player_id, match_id)]
            xc_mids <- unique(xc_agg$match_id)
            in_xc <- !is.na(data.table::chmatch(pm$match_id, xc_mids))
            pm[in_xc, v_field_raw := 0.0]
            pm[xc_agg, on = .(player_id, match_id), v_field_raw := i.v_xc]
            # Role-center non-rich legacy matches (keeper vs outfield) to match xCatch's
            # zero-mean role baselines so non-commentary keepers do not receive an uncentered
            # positional bonus over rich-commentary keepers.
            if (any(!in_xc)) {
              pm[, .is_wk_m := FALSE]
              if (nrow(k_match_app) > 0L) {
                pm[k_match_app, on = .(player_id, match_id), .is_wk_m := TRUE]
              }
              nr_wk  <- !in_xc & pm$.is_wk_m
              nr_out <- !in_xc & !pm$.is_wk_m
              if (any(nr_wk))  pm[nr_wk,  v_field_raw := v_field_raw - mean(v_field_raw)]
              if (any(nr_out)) pm[nr_out, v_field_raw := v_field_raw - mean(v_field_raw)]
              pm[, .is_wk_m := NULL]
            }
          }
        }
      }
    }
  }

  # Center fielding across the shared pool of all player-match appearances so
  # average fielding = 0 and shrinking toward 0 is exact Empirical Bayes.
  field_pool_mean <- pm[, mean(v_field_raw)]
  pm[, v_field := v_field_raw - field_pool_mean]

  # Raw situational RAA per match for form_last10
  pm[, raw_bat_raa   := raw_bat_run + raw_bat_wkt]
  pm[, raw_bowl_raa  := raw_bowl_econ + raw_bowl_wkt]
  pm[, raw_total_raa := raw_bat_raa + raw_bowl_raa + v_field]

  ref_date <- if (is.null(as_at_date)) max(pm$match_date) else as_at_date
  pm <- pm[match_date <= ref_date]

  # -------------------------------------------------------------------------
  # 5. Component-Specific Empirical-Bayes Shrinkage Priors & Debut Targets
  # -------------------------------------------------------------------------
  data.table::setorder(pm, player_id, match_date, match_id)
  p_counts <- pm[, .N, by = player_id]$N
  p_starts <- cumsum(c(1L, p_counts[-length(p_counts)]))
  debut_idx <- sequence(pmin(p_counts, 10L), from = p_starts)
  pm_debut <- pm[debut_idx]

  # Debut targets computed on discipline-active appearances so scaling by each
  # player's weighted participation rate (p_bat, p_bowl) gives exact 0.00 to
  # non-participants (e.g., specialist batters who never bowl) while shrinking
  # active batters/bowlers cleanly toward debut performance.
  pm_debut_bat  <- pm_debut[bat_balls > 0L]
  pm_debut_bowl <- pm_debut[bowl_balls > 0L]
  tgt_bat_run   <- if (nrow(pm_debut_bat)  > 0L) pm_debut_bat[,  mean(v_bat_run)]   else pm_debut[, mean(v_bat_run)]
  tgt_bat_wkt   <- if (nrow(pm_debut_bat)  > 0L) pm_debut_bat[,  mean(v_bat_wkt)]   else pm_debut[, mean(v_bat_wkt)]
  tgt_bowl_econ <- if (nrow(pm_debut_bowl) > 0L) pm_debut_bowl[, mean(v_bowl_econ)] else pm_debut[, mean(v_bowl_econ)]
  tgt_bowl_wkt  <- if (nrow(pm_debut_bowl) > 0L) pm_debut_bowl[, mean(v_bowl_wkt)]  else pm_debut[, mean(v_bowl_wkt)]
  tgt_field     <- 0.0

  # Discipline-active player pools for unbiased component prior estimation
  bat_active  <- pm[, .(bb = sum(bat_balls)),  by = player_id][bb > 0, player_id]
  bowl_active <- pm[, .(wb = sum(bowl_balls)), by = player_id][wb > 0, player_id]

  pr_bat_run   <- .derive_component_prior_v3(pm, "v_bat_run",   active_pids = bat_active)
  pr_bat_wkt   <- .derive_component_prior_v3(pm, "v_bat_wkt",   active_pids = bat_active)
  pr_bowl_econ <- .derive_component_prior_v3(pm, "v_bowl_econ", active_pids = bowl_active)
  pr_bowl_wkt  <- .derive_component_prior_v3(pm, "v_bowl_wkt",  active_pids = bowl_active)
  pr_field     <- .derive_component_prior_v3(pm, "v_field",     active_pids = NULL)

  pr_bat_run$target   <- tgt_bat_run
  pr_bat_wkt$target   <- tgt_bat_wkt
  pr_bowl_econ$target <- tgt_bowl_econ
  pr_bowl_wkt$target  <- tgt_bowl_wkt
  pr_field$target     <- tgt_field

  component_priors <- list(
    bat_run   = pr_bat_run,
    bat_wkt   = pr_bat_wkt,
    bowl_econ = pr_bowl_econ,
    bowl_wkt  = pr_bowl_wkt,
    field     = pr_field
  )

  # -------------------------------------------------------------------------
  # 6. Unified Decay & Two-Part Ageing Curve (Bat + Bowl)
  # -------------------------------------------------------------------------
  pm[, w := exp(-as.numeric(ref_date - match_date) / decay_days)]
  pm[, `:=`(
    shift_bat_run = 0, shift_bat_wkt = 0,
    shift_bowl_econ = 0, shift_bowl_wkt = 0,
    age = NA_real_
  )]

  ages <- data.table::data.table(
    player_id = unique(pm$player_id),
    dob = as.Date(NA),
    dob_source = "none"
  )
  cv_bat <- NULL
  cv_bowl <- NULL
  w_bat_run_share <- pr_bat_run$s2_within / pmax(pr_bat_run$s2_within + pr_bat_wkt$s2_within, 1e-9)
  w_bowl_econ_share <- pr_bowl_econ$s2_within / pmax(pr_bowl_econ$s2_within + pr_bowl_wkt$s2_within, 1e-9)

  if (ageing == "two_part") {
    if (!DBI::dbExistsTable(conn, DBI::Id(schema = "main", table = "player_dob"))) {
      cli::cli_abort(c(
        "main.player_dob does not exist, so ages are unknown.",
        "i" = "Run {.fn sync_people_register} then {.fn build_player_dob}, or pass {.code ageing = \"none\"}."
      ))
    }
    known <- data.table::as.data.table(DBI::dbGetQuery(
      conn, "SELECT player_id, dob, dob_source FROM main.player_dob"
    ))
    if (nrow(known) > 0L) {
      dob_aligned <- align_player_id_schemes(
        known$player_id, ages$player_id,
        conn = conn, context = "bouncer_v3 player_dob vs pm"
      )
      if (isTRUE(attr(dob_aligned, "bridged"))) {
        known[, player_id := as.character(dob_aligned)]
        src_rank <- match(known$dob_source, c("cricinfo", "wikidata", "details"))
        src_rank[is.na(src_rank)] <- 99L
        known[, .sr := src_rank]
        data.table::setorderv(known, c("player_id", ".sr"))
        known <- unique(known, by = "player_id")
        known[, .sr := NULL]
      }
    }
    ages[known, on = "player_id", `:=`(dob = as.Date(i.dob), dob_source = i.dob_source)]
    span <- pm[, .(first = min(match_date), last = max(match_date)), by = player_id]
    ages[span, on = "player_id", `:=`(first = i.first, last = i.last)]
    typo <- ages[!is.na(dob) & (as.numeric(first - dob) / 365.25 < 10 |
                                as.numeric(last - dob) / 365.25 > 60), player_id]
    wd_bad <- ages[dob_source == "wikidata" & (as.numeric(first - dob) / 365.25 < 14 |
                                               as.numeric(first - dob) / 365.25 > 42), player_id]
    typo <- union(typo, wd_bad)
    ages[player_id %in% typo, `:=`(dob = as.Date(NA), dob_source = "none")]
    pm[ages, on = "player_id", `:=`(dob = i.dob, dob_source = i.dob_source)]
    pm[, age := as.numeric(match_date - dob) / 365.25]
    pm[, age_last := age[which.max(match_date)], by = player_id]

    pm_dated <- pm[dob_source != "none"]
    pm_bat_age <- pm_dated[player_id %in% bat_active,
                           .(player_id, v = v_bat_run + v_bat_wkt, age)]
    pm_bowl_age <- pm_dated[player_id %in% bowl_active,
                            .(player_id, v = v_bowl_econ + v_bowl_wkt, age)]

    cv_bat  <- fit_ageing_curve(pm_bat_age)
    cv_bowl <- fit_ageing_curve(pm_bowl_age)

    if (!is.null(cv_bat)) {
      sh_b <- .ageing_young(cv_bat, pm$age_last) - .ageing_young(cv_bat, pm$age)
      sh_b[is.na(pm$age) | is.na(pm$age_last) | !(pm$player_id %in% bat_active)] <- 0
      pm[, shift_bat_run := sh_b * w_bat_run_share]
      pm[, shift_bat_wkt := sh_b * (1 - w_bat_run_share)]
    }
    if (!is.null(cv_bowl)) {
      sh_w <- .ageing_young(cv_bowl, pm$age_last) - .ageing_young(cv_bowl, pm$age)
      sh_w[is.na(pm$age) | is.na(pm$age_last) | !(pm$player_id %in% bowl_active)] <- 0
      pm[, shift_bowl_econ := sh_w * w_bowl_econ_share]
      pm[, shift_bowl_wkt  := sh_w * (1 - w_bowl_econ_share)]
    }
  }

  # -------------------------------------------------------------------------
  # 7. Aggregate Component Ratings, Form, SE, and Career Context
  # -------------------------------------------------------------------------
  k_br <- pr_bat_run$k;   k_bw <- pr_bat_wkt$k
  k_we <- pr_bowl_econ$k; k_ww <- pr_bowl_wkt$k
  k_fl <- pr_field$k

  # Pure-GForce weighted sums (avoids per-player R block eval over 10k+ players)
  pm[, `:=`(
    .w_bat_run   = (v_bat_run   + shift_bat_run)   * w,
    .w_bat_wkt   = (v_bat_wkt   + shift_bat_wkt)   * w,
    .w_bowl_econ = (v_bowl_econ + shift_bowl_econ) * w,
    .w_bowl_wkt  = (v_bowl_wkt  + shift_bowl_wkt)  * w,
    .w_field     = v_field * w,
    .w_bat_part  = data.table::fifelse(bat_balls  > 0L, w, 0),
    .w_bowl_part = data.table::fifelse(bowl_balls > 0L, w, 0)
  )]

  r <- pm[, .(
    effective_matches = sum(w),
    .sw_bat           = sum(.w_bat_part),
    .sw_bowl          = sum(.w_bowl_part),
    .s_bat_run        = sum(.w_bat_run),
    .s_bat_wkt        = sum(.w_bat_wkt),
    .s_bowl_econ      = sum(.w_bowl_econ),
    .s_bowl_wkt       = sum(.w_bowl_wkt),
    .s_field          = sum(.w_field),
    matches           = .N,
    bat_innings       = sum(bat_innings),
    bowl_innings      = sum(bowl_innings),
    bat_balls         = sum(bat_balls),
    bowl_balls        = sum(bowl_balls),
    bat_runs_scored   = sum(bat_runs_scored),
    bat_outs          = sum(bat_outs),
    bowl_runs         = sum(bowl_runs),
    bowl_wkts         = sum(bowl_wkts)
  ), by = player_id]

  # pm is already ordered by (player_id, match_date, match_id) matching r's player order
  p_ends <- cumsum(r$matches)
  r[, `:=`(
    last_match        = pm$match_date[p_ends],
    age_at_last_match = pm$age[p_ends],
    bat_innings       = as.integer(bat_innings),
    bowl_innings      = as.integer(bowl_innings),
    bat_balls         = as.integer(bat_balls),
    bowl_balls        = as.integer(bowl_balls)
  )]
  r[, `:=`(
    .p_bat  = data.table::fifelse(effective_matches > 0, .sw_bat  / effective_matches, 0),
    .p_bowl = data.table::fifelse(effective_matches > 0, .sw_bowl / effective_matches, 0)
  )]
  r[, `:=`(
    bat_run_rating   = (.s_bat_run   + k_br * .p_bat  * tgt_bat_run)   / (effective_matches + k_br),
    bat_wkt_rating   = (.s_bat_wkt   + k_bw * .p_bat  * tgt_bat_wkt)   / (effective_matches + k_bw),
    bowl_econ_rating = (.s_bowl_econ + k_we * .p_bowl * tgt_bowl_econ) / (effective_matches + k_we),
    bowl_wkt_rating  = (.s_bowl_wkt  + k_ww * .p_bowl * tgt_bowl_wkt)  / (effective_matches + k_ww),
    field_rating     = (.s_field     + k_fl * tgt_field)               / (effective_matches + k_fl)
  )]
  r[, c(".sw_bat", ".sw_bowl", ".s_bat_run", ".s_bat_wkt", ".s_bowl_econ",
        ".s_bowl_wkt", ".s_field", ".p_bat", ".p_bowl") := NULL]

  # Last-10-matches form via direct C slice + pure-GForce mean()
  starts_10 <- pmax(p_ends - r$matches + 1L, p_ends - 9L)
  idx10 <- sequence(p_ends - starts_10 + 1L, from = starts_10)
  f10 <- pm[idx10, .(
    form_last10      = mean(raw_total_raa),
    bat_form_last10  = mean(raw_bat_raa),
    bowl_form_last10 = mean(raw_bowl_raa)
  ), by = player_id]
  r[f10, on = "player_id", `:=`(
    form_last10      = i.form_last10,
    bat_form_last10  = i.bat_form_last10,
    bowl_form_last10 = i.bowl_form_last10
  )]

  # Post-career ageing adjustment (outside shrinkage, preserving exact additivity)
  r[ages, on = "player_id", `:=`(dob = i.dob, dob_source = i.dob_source)]
  r[, age := as.numeric(ref_date - dob) / 365.25]
  r[, `:=`(post_bat = 0, post_bowl = 0)]

  if (!is.null(cv_bat)) {
    ok_b <- !is.na(r$age) & !is.na(r$age_at_last_match) & r$bat_balls > 0L
    if (any(ok_b)) {
      pb <- .ageing_full(cv_bat, r$age[ok_b]) - .ageing_full(cv_bat, r$age_at_last_match[ok_b])
      r[ok_b, post_bat := pb]
      r[ok_b, `:=`(
        bat_run_rating = bat_run_rating + pb * w_bat_run_share,
        bat_wkt_rating = bat_wkt_rating + pb * (1 - w_bat_run_share)
      )]
    }
  }
  if (!is.null(cv_bowl)) {
    ok_w <- !is.na(r$age) & !is.na(r$age_at_last_match) & r$bowl_balls > 0L
    if (any(ok_w)) {
      pw <- .ageing_full(cv_bowl, r$age[ok_w]) - .ageing_full(cv_bowl, r$age_at_last_match[ok_w])
      r[ok_w, post_bowl := pw]
      r[ok_w, `:=`(
        bowl_econ_rating = bowl_econ_rating + pw * w_bowl_econ_share,
        bowl_wkt_rating  = bowl_wkt_rating  + pw * (1 - w_bowl_econ_share)
      )]
    }
  }

  # Exact additive composition across all disciplines
  r[, bat_rating     := bat_run_rating + bat_wkt_rating]
  r[, bowl_rating    := bowl_econ_rating + bowl_wkt_rating]
  r[, bouncer_rating := bat_rating + bowl_rating + field_rating]

  # Posterior SE combining component shrinkage variances
  r[, rating_se := sqrt(
    pr_bat_run$s2_within   / (effective_matches + k_br) +
    pr_bat_wkt$s2_within   / (effective_matches + k_bw) +
    pr_bowl_econ$s2_within / (effective_matches + k_we) +
    pr_bowl_wkt$s2_within  / (effective_matches + k_ww) +
    pr_field$s2_within     / (effective_matches + k_fl)
  )]

  # Provisional flag
  min_eff <- if (format == "test") 10 else 15
  r[, provisional := effective_matches < min_eff]

  # Wicketkeeper flag (is_wk) via in-place reference joins
  r[, `:=`(stumpings = 0L, keeper_innings = 0L, keeper_matches = 0L)]
  if (nrow(stump_by_p)) {
    r[stump_by_p, on = "player_id", stumpings := i.stumpings]
  }
  if (nrow(k_inns_by_p)) {
    r[k_inns_by_p, on = "player_id", `:=`(
      keeper_innings = i.keeper_innings,
      keeper_matches = i.keeper_matches
    )]
  }
  r[, is_wk := (stumpings >= 2L) |
               (keeper_matches >= 5L & keeper_matches / pmax(matches, 1L) >= 0.25) |
               (keeper_matches >= 2L & keeper_matches / pmax(matches, 1L) >= 0.50)]

  # Form deltas
  r[, form_delta      := form_last10      - bouncer_rating]
  r[, bat_form_delta  := bat_form_last10  - bat_rating]
  r[, bowl_form_delta := bowl_form_last10 - bowl_rating]

  # Rate & orientation context
  std_balls <- switch(format, t20 = 24, odi = 60, test = 120)
  r[, bat_avg      := ifelse(bat_outs > 0, bat_runs_scored / bat_outs, NA_real_)]
  r[, bat_sr       := ifelse(bat_balls > 0L, 100 * bat_runs_scored / bat_balls, NA_real_)]
  r[, bat_per_inn  := ifelse(bat_innings > 0L, bat_rating * matches / bat_innings, NA_real_)]
  r[, bat_per_100b := ifelse(bat_balls > 0L, bat_rating * matches / bat_balls * 100, NA_real_)]
  r[, bowl_avg     := ifelse(bowl_wkts > 0, bowl_runs / bowl_wkts, NA_real_)]
  r[, bowl_econ_raw := ifelse(bowl_balls > 0L, 6 * bowl_runs / bowl_balls, NA_real_)]
  r[, bowl_per_24b := ifelse(bowl_balls > 0L, bowl_rating * matches / bowl_balls * 24, NA_real_)]
  r[, bowl_per_std_overs := ifelse(bowl_balls > 0L, bowl_rating * matches / bowl_balls * std_balls, NA_real_)]

  # Main competition per player (by total matches played in bucket)
  mc <- pm[, .(n_c = .N), by = .(player_id, comp)]
  data.table::setorder(mc, player_id, -n_c, comp)
  mc <- mc[!duplicated(mc, by = "player_id"), .(player_id, main_comp = comp)]
  r[mc, on = "player_id", main_comp := i.main_comp]

  # Filter by min_balls
  r <- r[bat_balls + bowl_balls >= as.integer(min_balls)]

  # Join player display names
  nm <- data.table::as.data.table(DBI::dbGetQuery(
    conn,
    "SELECT player_id, ANY_VALUE(player_name) AS player_name
     FROM cricsheet.players GROUP BY player_id"
  ))
  r[nm, on = "player_id", player_name := i.player_name]

  data.table::setorder(r, -bouncer_rating)
  r[, rank := seq_len(.N)]
  r[, as_at := ref_date]
  r[, effective_matches := round(effective_matches, 2)]
  r[, age := round(age, 2)]

  out <- r[, .(
    rank, player_id, player_name,
    bouncer_rating, bat_rating, bowl_rating, field_rating,
    bat_run_rating, bat_wkt_rating, bowl_econ_rating, bowl_wkt_rating,
    rating_se, effective_matches, matches,
    bat_innings, bowl_innings, bat_balls, bowl_balls,
    is_wk, provisional,
    form_last10, bat_form_last10, bowl_form_last10,
    form_delta, bat_form_delta, bowl_form_delta,
    bat_avg, bat_sr, bat_per_inn, bat_per_100b,
    bowl_avg, bowl_econ_raw, bowl_per_24b, bowl_per_std_overs,
    main_comp, last_match, as_at, age, dob_source
  )]

  data.table::setattr(out, "component_priors", component_priors)
  data.table::setattr(out, "lambda_obj", lambda_obj)
  data.table::setattr(out, "ageing_curves", list(bat = cv_bat, bowl = cv_bowl))
  out[]
}
