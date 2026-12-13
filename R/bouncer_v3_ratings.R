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


# Fast exact matrix implementation of fit_two_way_effects() (matches to < 1e-14)
.fit_two_way_matrix_v3 <- function(batter_id, bowler_id, Y_mat,
                                   prior_balls = 60, iterations = 20L) {
  u_bat <- unique(batter_id)
  u_bwl <- unique(bowler_id)
  bi <- match(batter_id, u_bat)
  wi <- match(bowler_id, u_bwl)
  nb <- tabulate(bi, length(u_bat))
  nw <- tabulate(wi, length(u_bwl))
  k <- ncol(Y_mat)
  ae <- matrix(0.0, nrow = length(u_bat), ncol = k)
  be <- matrix(0.0, nrow = length(u_bwl), ncol = k)
  inv_nb <- 1.0 / (nb + prior_balls)
  inv_nw <- 1.0 / (nw + prior_balls)
  for (it in seq_len(iterations)) {
    ae <- rowsum(Y_mat - be[wi, , drop = FALSE], bi, reorder = TRUE) * inv_nb
    be <- rowsum(Y_mat - ae[bi, , drop = FALSE], wi, reorder = TRUE) * inv_nw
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
  inn_tot[, prev_bat := {
    pb <- numeric(.N)
    if (.N > 1L) {
      for (k in 2L:.N) {
        pb[k] <- sum(inn_runs[seq_len(k - 1L)][batting_team[seq_len(k - 1L)] == batting_team[k]])
      }
    }
    pb
  }, by = match_id]
  inn_tot[, prev_bowl := {
    pw <- numeric(.N)
    if (.N > 1L) {
      for (k in 2L:.N) {
        pw[k] <- sum(inn_runs[seq_len(k - 1L)][batting_team[seq_len(k - 1L)] != batting_team[k]])
      }
    }
    pw
  }, by = match_id]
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
                                         min_balls = 1L) {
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

  q <- sprintf("
    SELECT
      r.delivery_id,
      r.match_id,
      r.match_date,
      r.innings_number,
      r.over_number,
      r.ball_number,
      r.batter_id,
      r.bowler_id,
      r.exp_runs,
      r.exp_wicket,
      r.actual_runs,
      r.is_wicket,
      r.raa_run,
      r.waa,
      %s AS comp,
      d.batting_team,
      d.bowling_team,
      COALESCE(d.wickets_fallen, 0) AS wickets_fallen,
      COALESCE(d.total_runs, 0)     AS total_runs,
      COALESCE(d.runs_total, 0)     AS runs_total,
      d.wicket_kind,
      d.player_out_id,
      d.fielder1_id,
      d.fielder2_id,
      COALESCE(d.fielder1_is_sub, FALSE) AS fielder1_is_sub,
      COALESCE(d.fielder2_is_sub, FALSE) AS fielder2_is_sub,
      COALESCE(d.byes, 0)    AS byes,
      COALESCE(d.legbyes, 0) AS legbyes,
      COALESCE(d.wides, 0)   AS wides,
      COALESCE(d.noballs, 0) AS noballs
    FROM main.cricsheet_ball_raa r
    JOIN cricsheet.matches m ON m.match_id = r.match_id
    JOIN cricsheet.deliveries d ON d.delivery_id = r.delivery_id
    WHERE r.format = '%s' AND r.gender = '%s'%s%s
  ", comp_sql, toupper(format), gender, mt_filter, date_filter)

  b <- data.table::as.data.table(DBI::dbGetQuery(conn, q))
  if (!nrow(b)) {
    cli::cli_abort("No rows in {.field main.cricsheet_ball_raa} for {format}/{gender}.")
  }

  canonicalise_player_ids(
    b, id_map,
    cols = c("batter_id", "bowler_id", "player_out_id", "fielder1_id", "fielder2_id")
  )
  b[, match_date := as.Date(match_date)]
  b[, wickets_pre := pmax(0L, as.integer(wickets_fallen) - as.integer(is_wicket))]
  b[, runs_pre := pmax(0, as.numeric(total_runs) - as.numeric(runs_total))]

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

  fac_runs <- tryCatch(
    suppressMessages(fit_competition_factors(
      conn, format, gender, id_map = id_map, as_at = as_at_date, basis = "runs"
    )),
    error = function(e) data.table::data.table(comp = ref_comps, factor = 1.0)
  )
  fac_surv <- tryCatch(
    suppressMessages(fit_competition_factors(
      conn, format, gender, id_map = id_map, as_at = as_at_date, basis = "survival"
    )),
    error = function(e) data.table::data.table(comp = ref_comps, factor = 1.0)
  )

  cf_runs <- stats::setNames(fac_runs$factor, fac_runs$comp)[bv$comp]
  cf_runs[is.na(cf_runs) | !is.finite(cf_runs) | cf_runs <= 0] <- 1.0
  cf_surv <- stats::setNames(fac_surv$factor, fac_surv$comp)[bv$comp]
  cf_surv[is.na(cf_surv) | !is.finite(cf_surv) | cf_surv <= 0] <- 1.0

  # Two-way opponent effects on unpriced runs (raa_run) and unpriced survival (waa)
  Y_tw <- cbind(
    run = bv$raa_run,
    waa = bv$waa
  )
  eff <- .fit_two_way_matrix_v3(bv$batter_id, bv$bowler_id, Y_tw,
                                prior_balls = 60, iterations = 20L)

  bwl_idx <- match(bv$bowler_id, rownames(eff$bowler))
  bat_idx <- match(bv$batter_id, rownames(eff$batter))

  oe_bwl_run <- eff$bowler[bwl_idx, "run"]; oe_bwl_run[is.na(oe_bwl_run)] <- 0
  oe_bat_run <- eff$batter[bat_idx, "run"]; oe_bat_run[is.na(oe_bat_run)] <- 0
  oe_bwl_waa <- eff$bowler[bwl_idx, "waa"]; oe_bwl_waa[is.na(oe_bwl_waa)] <- 0
  oe_bat_waa <- eff$batter[bat_idx, "waa"]; oe_bat_waa[is.na(oe_bat_waa)] <- 0

  # Center ball-level opponent effects to zero mean so selection-driven mean
  # batter/bowler quality (+0.085 / -0.095 per ball) never injects fake
  # per-ball volume inflation into bowlers or batters.
  oe_bwl_run <- oe_bwl_run - mean(oe_bwl_run)
  oe_bat_run <- oe_bat_run - mean(oe_bat_run)
  oe_bwl_waa <- oe_bwl_waa - mean(oe_bwl_waa)
  oe_bat_waa <- oe_bat_waa - mean(oe_bat_waa)

  # Helper to fit & apply competition offsets safely
  adj_channel <- function(raw_bat_sign, id_vec, id_name, cfac, sgn) {
    tmp_dt <- data.table::data.table(comp = bv$comp, pid = id_vec, v0 = raw_bat_sign)
    data.table::setnames(tmp_dt, "pid", id_name)
    offs <- tryCatch(
      suppressMessages(fit_competition_offsets(tmp_dt, id_name, "v0", ref_comps)),
      error = function(e) data.table::data.table(comp = ref_comps, m_here = 0, m_ref = 0)
    )
    mh <- stats::setNames(offs$m_here, offs$comp)[bv$comp]; mh[is.na(mh)] <- 0
    mr <- stats::setNames(offs$m_ref,  offs$comp)[bv$comp]; mr[is.na(mr)] <- 0
    sgn * .competition_adjust(raw_bat_sign, mh, mr, cfac)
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
  bat_waa_eff  <- bv$bat_wkt / lam
  bowl_waa_eff <- (-bv$bowl_wkt) / lam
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
  # Match metadata (date & normalised comp)
  m_meta <- bv[, .(match_date = match_date[1L], comp = comp[1L]), by = match_id]

  # Batting aggregation: bat_run & balls by batter_id; bat_wkt by batter_credit_id
  bat_r <- bv[, .(
    v_bat_run = sum(adj_bat_run),
    raw_bat_run = sum(bat_run),
    bat_balls = .N,
    bat_runs_scored = sum(actual_runs),
    bat_inn_flag = 1L
  ), by = .(player_id = batter_id, match_id)]

  bat_w <- bv[, .(
    v_bat_wkt = sum(adj_bat_wkt),
    raw_bat_wkt = sum(bat_wkt),
    bat_outs = sum(as.integer(is_wicket))
  ), by = .(player_id = batter_credit_id, match_id)]

  # Count distinct batting innings (in Test a player can bat twice in one match)
  bat_inns <- bv[, .(bat_innings = data.table::uniqueN(innings_number)),
                 by = .(player_id = batter_id, match_id)]

  # Bowling aggregation
  wk_lower <- tolower(trimws(as.character(bv$wicket_kind)))
  wk_lower[is.na(wk_lower)] <- ""
  bowler_wkt_flag <- as.integer(
    as.logical(bv$is_wicket) &
      wk_lower %in% c("bowled", "lbw", "caught", "caught and bowled", "stumped", "hit wicket")
  )
  bv[, .bwl_wkt := bowler_wkt_flag]
  bv[, .bwl_runs := as.numeric(actual_runs) + as.numeric(wides) + as.numeric(noballs)]

  bowl_agg <- bv[, .(
    v_bowl_econ = sum(adj_bowl_econ),
    v_bowl_wkt = sum(adj_bowl_wkt),
    raw_bowl_econ = sum(bowl_econ),
    raw_bowl_wkt = sum(bowl_wkt),
    bowl_balls = .N,
    bowl_runs = sum(.bwl_runs),
    bowl_wkts = sum(.bwl_wkt),
    bowl_innings = data.table::uniqueN(innings_number)
  ), by = .(player_id = bowler_id, match_id)]

  # Fielding aggregation (fielder1_credit_id + fielder2_credit_id)
  f1_agg <- bv[!is.na(fielder1_credit_id) & nzchar(fielder1_credit_id), .(
    v_field = sum(field1_net)
  ), by = .(player_id = fielder1_credit_id, match_id)]

  f2_agg <- bv[!is.na(fielder2_credit_id) & nzchar(fielder2_credit_id), .(
    v_field = sum(field2_net)
  ), by = .(player_id = fielder2_credit_id, match_id)]

  fld_agg <- data.table::rbindlist(list(f1_agg, f2_agg))[, .(
    v_field_raw = sum(v_field)
  ), by = .(player_id, match_id)]

  # Keeper indicators per player (stumpings & primary keeper innings)
  stump_by_p <- bv[as.logical(is_wicket) & wk_lower == "stumped" &
                     !is.na(fielder1_credit_id) & nzchar(fielder1_credit_id),
                   .(stumpings = .N), by = .(player_id = fielder1_credit_id)]
  k_inns_by_p <- unique(bv[!is.na(keeper_id) & nzchar(keeper_id),
                           .(player_id = keeper_id, match_id, innings_number)])[
    , .(keeper_innings = .N, keeper_matches = data.table::uniqueN(match_id)),
    by = player_id
  ]

  # All players who batted, bowled, or fielded in each match = 1 appearance
  app <- unique(data.table::rbindlist(list(
    bat_r[, .(player_id, match_id)],
    bat_w[, .(player_id, match_id)],
    bowl_agg[, .(player_id, match_id)],
    fld_agg[, .(player_id, match_id)],
    bv[!is.na(keeper_id) & nzchar(keeper_id), .(player_id = keeper_id, match_id)]
  )))
  app <- app[!is.na(player_id) & nzchar(player_id)]

  pm <- merge(app, m_meta, by = "match_id", all.x = TRUE)
  pm <- merge(pm, bat_r[, .(player_id, match_id, v_bat_run, raw_bat_run, bat_balls, bat_runs_scored)],
              by = c("player_id", "match_id"), all.x = TRUE)
  pm <- merge(pm, bat_w, by = c("player_id", "match_id"), all.x = TRUE)
  pm <- merge(pm, bat_inns, by = c("player_id", "match_id"), all.x = TRUE)
  pm <- merge(pm, bowl_agg, by = c("player_id", "match_id"), all.x = TRUE)
  pm <- merge(pm, fld_agg, by = c("player_id", "match_id"), all.x = TRUE)

  zero_cols <- c(
    "v_bat_run", "raw_bat_run", "bat_balls", "bat_runs_scored",
    "v_bat_wkt", "raw_bat_wkt", "bat_outs", "bat_innings",
    "v_bowl_econ", "v_bowl_wkt", "raw_bowl_econ", "raw_bowl_wkt",
    "bowl_balls", "bowl_runs", "bowl_wkts", "bowl_innings",
    "v_field_raw"
  )
  for (cc in zero_cols) {
    idx_na <- which(is.na(pm[[cc]]))
    if (length(idx_na)) data.table::set(pm, idx_na, cc, 0)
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
  debut_idx <- pm[, .I[seq_len(min(.N, 10L))], by = player_id]$V1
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

  r <- pm[, {
    sw <- sum(w)
    n_m <- .N
    i10 <- seq.int(max(1L, n_m - 9L), n_m)
    p_bat  <- if (sw > 0) sum(w[bat_balls > 0L])  / sw else 0
    p_bowl <- if (sw > 0) sum(w[bowl_balls > 0L]) / sw else 0
    .(
      bat_run_rating   = (sum((v_bat_run   + shift_bat_run)   * w) + k_br * p_bat  * tgt_bat_run)   / (sw + k_br),
      bat_wkt_rating   = (sum((v_bat_wkt   + shift_bat_wkt)   * w) + k_bw * p_bat  * tgt_bat_wkt)   / (sw + k_bw),
      bowl_econ_rating = (sum((v_bowl_econ + shift_bowl_econ) * w) + k_we * p_bowl * tgt_bowl_econ) / (sw + k_we),
      bowl_wkt_rating  = (sum((v_bowl_wkt  + shift_bowl_wkt)  * w) + k_ww * p_bowl * tgt_bowl_wkt)  / (sw + k_ww),
      field_rating     = (sum(v_field * w)                         + k_fl * tgt_field)              / (sw + k_fl),
      effective_matches = sw,
      matches          = n_m,
      bat_innings      = as.integer(sum(bat_innings)),
      bowl_innings     = as.integer(sum(bowl_innings)),
      bat_balls        = as.integer(sum(bat_balls)),
      bowl_balls       = as.integer(sum(bowl_balls)),
      bat_runs_scored  = sum(bat_runs_scored),
      bat_outs         = sum(bat_outs),
      bowl_runs        = sum(bowl_runs),
      bowl_wkts        = sum(bowl_wkts),
      form_last10      = mean(raw_total_raa[i10]),
      bat_form_last10  = mean(raw_bat_raa[i10]),
      bowl_form_last10 = mean(raw_bowl_raa[i10]),
      last_match       = max(match_date),
      age_at_last_match = age[which.max(match_date)]
    )
  }, by = player_id]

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

  # Wicketkeeper flag (is_wk)
  r <- merge(r, stump_by_p, by = "player_id", all.x = TRUE)
  r <- merge(r, k_inns_by_p, by = "player_id", all.x = TRUE)
  r[is.na(stumpings), stumpings := 0L]
  r[is.na(keeper_innings), keeper_innings := 0L]
  r[is.na(keeper_matches), keeper_matches := 0L]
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
  mc <- mc[, .(main_comp = comp[1L]), by = player_id]
  r <- merge(r, mc, by = "player_id", all.x = TRUE)

  # Filter by min_balls
  r <- r[bat_balls + bowl_balls >= as.integer(min_balls)]

  # Join player display names
  nm <- data.table::as.data.table(DBI::dbGetQuery(
    conn,
    "SELECT player_id, ANY_VALUE(player_name) AS player_name
     FROM cricsheet.players GROUP BY player_id"
  ))
  r <- merge(r, nm, by = "player_id", all.x = TRUE)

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
