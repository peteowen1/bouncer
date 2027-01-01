# Layer 0 & Layer 1: Situational Wicket Valuation, Zero-Sum Ball Values & WPA (v3)
#
# Clean-sheet v3 ball-level accounting:
#   1. fit_situational_lambda() / lookup_situational_lambda():
#      Strictly causal state-dependent marginal wicket value lambda(state).
#      - T20 / ODI: smooth monotone DLS resource surface R(u, w) fitted on
#        first-innings deliveries <= as_at, giving exact marginal wicket cost
#        lambda(u, w) = pmax(0.5, R(u - 1, w) - R(u - 1, w - 1)), capped at
#        [0.5, 22] (T20) or [0.5, 45] (ODI). Falls back to pooled-gender surface
#        scaled by the gender/pooled first-innings total ratio when a thin
#        women's slice cannot stably fit all 10 wicket levels.
#      - Test / MDM: smooth monotone empirical remaining-runs curve
#        R(w) = c * w^gamma modulated by causal (innings, lead_bucket)
#        multipliers plus continuous tapering when lead_pre > 250 or late in a
#        4th-innings chase.
#   2. compute_ball_values_v3():
#      Decomposes every delivery into bat_run, bat_wkt, bowl_econ, bowl_wkt,
#      field1_net, field2_net, and team_extra_net via assign_fielding_credit()
#      using situational lambda_b, with exact zero-sum conservation (< 1e-12).
#   3. fix_wp_batting_perspective() / compute_ball_wpa_v3():
#      Fixes the perspective sign bug in main.bouncer_wp_from_cricsheet (which
#      stores delta_wp from Team 1's perspective in BOTH innings) and splits
#      batting-perspective WPA across batter, bowler, and fielders using the
#      exact same zero-sum dismissal weights (caught 82/18, stumped 70/30,
#      run-out 0/100 or 50/50 relay).


# Internal helper: fit DLS resource surface from pre-aggregated (balls_remaining, wickets_in_hand) cells
.fit_dls_surface_from_cells <- function(cells, max_balls, n_matches, n_deliveries,
                                        mean_inn1_total, min_cell = 50L) {
  cells <- cells[n >= min_cell]
  if (nrow(cells) < 50L) return(NULL)
  data.table::setorder(cells, balls_remaining, wickets_in_hand)

  params <- data.table::rbindlist(lapply(1:10, function(w) {
    s <- cells[wickets_in_hand == w]
    if (nrow(s) < 5L) return(NULL)
    z0 <- max(s$exp_runs, 1) * 1.1
    fit <- tryCatch(
      stats::nls(exp_runs ~ Z * (1 - exp(-b * balls_remaining)), data = s,
                 weights = s$n, start = list(Z = z0, b = 0.01),
                 control = stats::nls.control(warnOnly = TRUE, maxiter = 200)),
      error = function(e) NULL
    )
    if (is.null(fit)) return(NULL)
    cf <- stats::coef(fit)
    if (!all(is.finite(cf)) || cf[["Z"]] <= 0 || cf[["b"]] <= 0) return(NULL)
    data.table::data.table(
      wickets_in_hand = as.integer(w),
      Z = unname(cf[["Z"]]),
      b = unname(cf[["b"]]),
      cells = nrow(s),
      n = sum(s$n)
    )
  }))

  if (nrow(params) < 10L) return(NULL)
  data.table::setorder(params, wickets_in_hand)
  params[, Z := cummax(Z)]

  grid <- data.table::CJ(balls_remaining = 0L:max_balls, wickets_in_hand = 0L:10L)
  grid <- merge(grid, params[, .(wickets_in_hand, Z, b)],
                by = "wickets_in_hand", all.x = TRUE)
  grid[, exp_runs := data.table::fifelse(
    wickets_in_hand == 0L | balls_remaining == 0L,
    0,
    Z * (1 - exp(-b * balls_remaining))
  )]
  # Enforce monotonicity in wickets (by balls_remaining) and in balls (by wickets)
  data.table::setorder(grid, balls_remaining, wickets_in_hand)
  grid[, exp_runs := cummax(exp_runs), by = balls_remaining]
  data.table::setorder(grid, wickets_in_hand, balls_remaining)
  grid[, exp_runs := cummax(exp_runs), by = wickets_in_hand]
  grid[, c("Z", "b") := NULL]

  list(
    grid = grid[order(balls_remaining, wickets_in_hand)],
    params = params,
    n_matches = as.integer(n_matches),
    n_deliveries = as.integer(n_deliveries),
    mean_inn1_total = as.numeric(mean_inn1_total)
  )
}


# Internal helper: fit DLS resource surface from a first-innings data.table
.fit_dls_surface_dt <- function(d, max_balls, min_cell = 50L, copy_input = TRUE) {
  if (!nrow(d)) return(NULL)
  if (isTRUE(copy_input)) d <- data.table::copy(d)
  if (!"wickets_pre" %in% names(d)) {
    d[, wickets_pre := pmax(0L, as.integer(wickets_fallen) - as.integer(is_wicket))]
  }
  d <- d[!is.na(wickets_pre) & wickets_pre >= 0L & wickets_pre <= 9L]
  if (!nrow(d)) return(NULL)

  if (!"runs_pre" %in% names(d)) {
    rt <- if ("runs_total" %in% names(d)) as.numeric(d$runs_total) else 0
    d[, runs_pre := pmax(0, as.numeric(cum_runs) - rt)]
  }
  ov_col <- if ("over" %in% names(d)) "over" else "over_number"
  bl_col <- if ("ball" %in% names(d)) "ball" else "ball_number"
  d[, balls_bowled_pre := as.integer(get(ov_col)) * 6L + pmin(as.integer(get(bl_col)), 6L) - 1L]
  d[, balls_remaining := pmax(1L, pmin(max_balls, max_balls - balls_bowled_pre))]
  d[, final := max(cum_runs, na.rm = TRUE), by = match_id]
  d[, remaining := pmax(final - runs_pre, 0)]
  d[, wickets_in_hand := 10L - as.integer(wickets_pre)]

  cells <- d[, .(exp_runs = mean(remaining), n = .N),
             by = .(balls_remaining, wickets_in_hand)]
  .fit_dls_surface_from_cells(
    cells = cells,
    max_balls = max_balls,
    n_matches = data.table::uniqueN(d$match_id),
    n_deliveries = nrow(d),
    mean_inn1_total = d[, .(fin = max(cum_runs, na.rm = TRUE)), by = match_id][, mean(fin)],
    min_cell = min_cell
  )
}


# Internal helper: query pre-aggregated limited-overs DLS cells directly from DuckDB
.query_lo_dls_cells <- function(conn, format, gen_filter, as_at_date, max_balls) {
  types <- .rating_match_types(format)
  date_sql <- if (is.null(as_at_date)) "" else {
    sprintf(" AND d.match_date <= DATE '%s'", format(as_at_date))
  }
  gen_sql <- if (is.null(gen_filter)) "" else {
    sprintf(" AND LOWER(m.gender) = '%s'", gen_filter)
  }
  cte <- sprintf("
    WITH base AS (
      SELECT d.match_id,
             CAST(d.over AS INTEGER) AS ov,
             CAST(d.ball AS INTEGER) AS bl,
             CAST(d.total_runs AS DOUBLE) AS cum_runs,
             GREATEST(0.0, CAST(d.total_runs AS DOUBLE) - CAST(COALESCE(d.runs_total, 0) AS DOUBLE)) AS runs_pre,
             GREATEST(0, CAST(d.wickets_fallen AS INTEGER) - CAST(d.is_wicket AS INTEGER)) AS wickets_pre
      FROM cricsheet.deliveries d
      JOIN cricsheet.matches m ON m.match_id = d.match_id
      WHERE LOWER(m.match_type) IN (%s)
        AND COALESCE(m.balls_per_over, 6) = 6
        AND d.innings = 1
        %s%s
    ),
    filt AS (
      SELECT *, MAX(cum_runs) OVER (PARTITION BY match_id) AS final_runs
      FROM base
      WHERE wickets_pre IS NOT NULL AND wickets_pre BETWEEN 0 AND 9
    )", types, gen_sql, date_sql)

  cells <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    %s
    SELECT
      CAST(GREATEST(1, LEAST(%d, %d - (ov * 6 + LEAST(bl, 6) - 1))) AS INTEGER) AS balls_remaining,
      CAST(10 - wickets_pre AS INTEGER) AS wickets_in_hand,
      AVG(GREATEST(final_runs - runs_pre, 0.0)) AS exp_runs,
      CAST(COUNT(*) AS INTEGER) AS n
    FROM filt
    GROUP BY 1, 2
  ", cte, as.integer(max_balls), as.integer(max_balls))))

  meta <- DBI::dbGetQuery(conn, sprintf("
    %s,
    m_fin AS (
      SELECT match_id, MAX(cum_runs) AS fin, COUNT(*) AS n_del
      FROM filt
      GROUP BY match_id
    )
    SELECT CAST(COUNT(*) AS INTEGER) AS n_matches,
           CAST(COALESCE(SUM(n_del), 0) AS INTEGER) AS n_deliveries,
           AVG(fin) AS mean_inn1_total
    FROM m_fin
  ", cte))

  list(
    cells = cells,
    n_matches = as.integer(meta$n_matches[1L]),
    n_deliveries = as.integer(meta$n_deliveries[1L]),
    mean_inn1_total = as.numeric(meta$mean_inn1_total[1L])
  )
}


# Internal helper: build marginal lambda grid from R(u, w)
.build_lo_lambda_grid <- function(r_grid, max_balls, cap_lo, cap_hi) {
  g <- data.table::CJ(balls_remaining = seq_len(max_balls), wickets_in_hand = 1L:10L)
  g[, `:=`(u_prev = balls_remaining - 1L, w_prev = wickets_in_hand - 1L)]
  g[r_grid, on = .(u_prev = balls_remaining, wickets_in_hand = wickets_in_hand),
    r_stay := i.exp_runs]
  g[r_grid, on = .(u_prev = balls_remaining, w_prev = wickets_in_hand),
    r_out := i.exp_runs]
  g[r_grid, on = .(balls_remaining = balls_remaining, wickets_in_hand = wickets_in_hand),
    exp_runs := i.exp_runs]
  g[, lambda := pmin(cap_hi, pmax(cap_lo, r_stay - r_out))]
  g[, c("u_prev", "w_prev", "r_stay", "r_out") := NULL]
  data.table::setorder(g, balls_remaining, wickets_in_hand)
  g[]
}


# Internal helper: classify Test lead into buckets
.test_lead_bucket <- function(lead_pre) {
  lp <- as.numeric(lead_pre)
  lp[is.na(lp)] <- 0
  data.table::fifelse(
    lp > 250, "lead_big",
    data.table::fifelse(
      lp > 150, "lead_mod",
      data.table::fifelse(lp >= -100, "close", "trail_big")
    )
  )
}


# Internal helper: fit smooth Test situational lambda model from deliveries
.fit_test_lambda_dt <- function(d, flat_lam = 33.0, cap_lo = 5.0, cap_hi = 48.0, copy_input = TRUE) {
  if (!nrow(d)) {
    return(list(
      base_table = data.table::data.table(
        wickets_in_hand = 1L:10L,
        exp_runs = flat_lam * seq_len(10L),
        lam_base = rep(flat_lam, 10L)
      ),
      cell_mult = data.table::CJ(
        inn_grp = c("inn12", "inn3", "inn4"),
        lead_bucket = c("trail_big", "close", "lead_mod", "lead_big")
      )[, `:=`(mult = 1.0, n = 0L)],
      params = list(c = flat_lam, gamma = 1.0),
      n_matches = 0L,
      n_deliveries = 0L
    ))
  }

  if (isTRUE(copy_input)) d <- data.table::copy(d)
  inn_col <- if ("innings" %in% names(d)) "innings" else "innings_number"
  d[, .inn := as.integer(get(inn_col))]
  d <- d[.inn >= 1L & .inn <= 4L]

  if (!"wickets_pre" %in% names(d)) {
    d[, wickets_pre := pmax(0L, as.integer(wickets_fallen) - as.integer(is_wicket))]
  }
  d <- d[!is.na(wickets_pre) & wickets_pre >= 0L & wickets_pre <= 9L]

  if (!"runs_pre" %in% names(d)) {
    rt <- if ("runs_total" %in% names(d)) as.numeric(d$runs_total) else 0
    d[, runs_pre := pmax(0, as.numeric(cum_runs) - rt)]
  }

  # Compute innings totals & pre-ball match lead if not already present
  inn_tot <- d[, .(
    inn_runs = max(cum_runs, na.rm = TRUE),
    inn_wkts = max(wickets_fallen, na.rm = TRUE)
  ), by = .(match_id, .inn, batting_team)]

  if (!"lead_pre" %in% names(d)) {
    data.table::setorder(inn_tot, match_id, .inn)
    inn_tot[, cum_all_prev := cumsum(inn_runs) - inn_runs, by = match_id]
    inn_tot[, prev_bat := cumsum(inn_runs) - inn_runs, by = .(match_id, batting_team)]
    inn_tot[, prev_bowl := cum_all_prev - prev_bat]
    d[inn_tot, on = .(match_id, .inn, batting_team),
      `:=`(inn_runs = i.inn_runs, inn_wkts = i.inn_wkts,
           prev_bat = i.prev_bat, prev_bowl = i.prev_bowl)]
    d[, lead_pre := prev_bat + runs_pre - prev_bowl]
  } else {
    d[inn_tot, on = .(match_id, .inn, batting_team),
      `:=`(inn_runs = i.inn_runs, inn_wkts = i.inn_wkts)]
  }

  d[, remaining := pmax(0, inn_runs - runs_pre)]
  d[, wickets_in_hand := 10L - as.integer(wickets_pre)]
  d[, inn_grp := data.table::fifelse(.inn <= 2L, "inn12",
                 data.table::fifelse(.inn == 3L, "inn3", "inn4"))]
  d[, lead_bucket := .test_lead_bucket(lead_pre)]

  # Fit smooth monotone base curve R_base(w) = c * w^gamma on completed Inn 1-2
  # innings (all-out, close/normal lead) so top-order wickets (~32-40 runs)
  # exceed tail wickets (~10-15 runs) smoothly and monotonically.
  base_d <- d[inn_grp == "inn12" & inn_wkts >= 10L & lead_bucket %in% c("close", "trail_big")]
  if (nrow(base_d) < 500L) base_d <- d[inn_grp == "inn12"]
  if (nrow(base_d) < 100L) base_d <- d

  w_cells <- base_d[, .(exp_runs = mean(remaining), n = .N), by = wickets_in_hand][order(wickets_in_hand)]

  c_hat <- 13.5
  gamma_hat <- 1.35
  if (nrow(w_cells) >= 4L) {
    fit <- tryCatch(
      stats::nls(
        exp_runs ~ c_par * (wickets_in_hand ^ g_par),
        data = w_cells,
        weights = w_cells$n,
        start = list(c_par = min(max(w_cells$exp_runs[1L], 6.0), 35.0), g_par = 1.35),
        algorithm = "port",
        lower = c(c_par = 5.0, g_par = 1.05),
        upper = c(c_par = 40.0, g_par = 1.75),
        control = stats::nls.control(warnOnly = TRUE, maxiter = 200)
      ),
      error = function(e) NULL
    )
    if (!is.null(fit)) {
      cf <- stats::coef(fit)
      if (all(is.finite(cf)) && cf[["c_par"]] > 0 && cf[["g_par"]] >= 1.05) {
        c_hat <- unname(cf[["c_par"]])
        gamma_hat <- unname(cf[["g_par"]])
      }
    } else {
      pos <- w_cells[exp_runs > 0]
      if (nrow(pos) >= 3L) {
        lmf <- stats::lm(log(exp_runs) ~ log(wickets_in_hand), data = pos, weights = pos$n)
        cf <- stats::coef(lmf)
        if (all(is.finite(cf))) {
          c_hat <- min(max(exp(unname(cf[1L])), 5.0), 40.0)
          gamma_hat <- min(max(unname(cf[2L]), 1.05), 1.75)
        }
      }
    }
  }

  r_vals <- c(0, c_hat * (seq_len(10L) ^ gamma_hat))
  lam_base <- diff(r_vals)
  base_table <- data.table::data.table(
    wickets_in_hand = 1L:10L,
    exp_runs = r_vals[-1L],
    lam_base = lam_base
  )

  # Empirical (inn_grp, lead_bucket) multipliers from ALL completed innings
  # (including declarations, which naturally pull remaining runs down when
  # lead > 250). Shrink toward structural prior when cell n is thin.
  d[base_table, on = "wickets_in_hand", r_base := i.exp_runs]
  emp <- d[, .(
    n = .N,
    emp_ratio = sum(remaining) / pmax(sum(r_base), 1)
  ), by = .(inn_grp, lead_bucket)]

  prior_grid <- data.table::CJ(
    inn_grp = c("inn12", "inn3", "inn4"),
    lead_bucket = c("trail_big", "close", "lead_mod", "lead_big")
  )
  prior_grid[, prior_mult := data.table::fcase(
    inn_grp == "inn12" & lead_bucket == "lead_big", 0.72,
    inn_grp == "inn12" & lead_bucket == "lead_mod", 0.90,
    inn_grp == "inn12",                             1.00,
    inn_grp == "inn3"  & lead_bucket == "lead_big", 0.65,
    inn_grp == "inn3"  & lead_bucket == "lead_mod", 0.82,
    inn_grp == "inn3",                              0.90,
    inn_grp == "inn4"  & lead_bucket == "trail_big", 0.85,
    inn_grp == "inn4",                              0.65,
    default = 0.90
  )]

  cell_mult <- merge(prior_grid, emp, by = c("inn_grp", "lead_bucket"), all.x = TRUE)
  cell_mult[is.na(n), `:=`(n = 0L, emp_ratio = prior_mult)]
  shrink_n <- 5000
  cell_mult[, mult := (n * emp_ratio + shrink_n * prior_mult) / (n + shrink_n)]
  cell_mult[, mult := pmin(1.10, pmax(0.35, mult))]

  # Ensure lead_big never exceeds close within the same innings group
  close_m <- cell_mult[lead_bucket == "close", .(inn_grp, close_mult = mult)]
  cell_mult[close_m, on = "inn_grp", close_mult := i.close_mult]
  cell_mult[lead_bucket == "lead_mod", mult := pmin(mult, close_mult * 0.96)]
  cell_mult[lead_bucket == "lead_big", mult := pmin(mult, close_mult * 0.80)]
  cell_mult[, close_mult := NULL]

  list(
    base_table = base_table[],
    cell_mult = cell_mult[, .(inn_grp, lead_bucket, mult, n)][],
    params = list(c = c_hat, gamma = gamma_hat),
    cap_lo = cap_lo,
    cap_hi = cap_hi,
    n_matches = data.table::uniqueN(d$match_id),
    n_deliveries = nrow(d)
  )
}


#' Fit Causal Situational Wicket Value Surface
#'
#' Estimates state-dependent marginal wicket run value \eqn{\lambda(s)} strictly
#' causally using deliveries on or before `as_at`.
#'
#' @details
#' \itemize{
#'   \item **T20 / ODI:** Fits a smooth monotone DLS-form batting resource
#'     surface \eqn{R(u, w) = Z_w (1 - e^{-b_w u})} from completed first innings
#'     for `(format, gender)` up to `as_at`. Returns exact marginal wicket run
#'     cost \eqn{\lambda(u, w) = \max(0.5, R(u - 1, w) - R(u - 1, w - 1))},
#'     clamped to `[0.5, 22]` for T20 and `[0.5, 45]` for ODI. If a sparse
#'     gender slice (e.g. early women's ODI) has fewer than 1,000 first-innings
#'     matches or fails `nls()` convergence on any wicket level, falls back to
#'     the pooled-gender causal surface scaled by the gender-to-pooled mean
#'     first-innings total ratio.
#'   \item **Test / MDM:** Fits a smooth monotone power curve
#'     \eqn{R_{\text{base}}(w) = c w^\gamma} on completed Innings 1–2 Test/MDM
#'     innings (so top-order wickets are valued ~32–40 runs and tail wickets
#'     ~10–15 runs) modulated by causal empirical `(innings, lead_bucket)`
#'     multipliers plus continuous tapering when `lead_pre > 250` or late in a
#'     4th-innings chase.
#' }
#'
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param gender Character. `"male"` or `"female"`.
#' @param conn DBI connection. Opened `read_only = TRUE` and closed on exit
#'   when `NULL` and `deliveries` is `NULL`.
#' @param as_at Date or character (`YYYY-MM-DD`), or `NULL`. Strictly filters
#'   all fitting deliveries to `match_date <= as_at`.
#' @param min_cell Integer. Minimum cell count for DLS `nls()` fit. Default 50.
#' @param deliveries Optional pre-loaded `data.table` of deliveries (for unit
#'   tests or fast rolling-origin evaluation without repeated DB queries).
#'
#' @return An object of class `bouncer_situational_lambda` to be passed to
#'   [lookup_situational_lambda()] and [compute_ball_values_v3()].
#'
#' @export
fit_situational_lambda <- function(format = c("t20", "odi", "test"),
                                   gender = c("male", "female"),
                                   conn = NULL,
                                   as_at = NULL,
                                   min_cell = 50L,
                                   deliveries = NULL) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  as_at_date <- if (is.null(as_at)) NULL else as.Date(as_at)
  flat_lam <- get_raa_lambda(format)

  if (format %in% c("t20", "odi")) {
    max_balls <- get_max_balls(format)
    cap_lo <- 0.5
    cap_hi <- if (format == "t20") 22.0 else 45.0

    load_lo <- function(gen_filter) {
      if (!is.null(deliveries)) {
        dt <- data.table::as.data.table(deliveries)
        inn_col <- if ("innings" %in% names(dt)) "innings" else "innings_number"
        dt <- dt[as.integer(get(inn_col)) == 1L]
        if (!is.null(as_at_date) && "match_date" %in% names(dt)) {
          dt <- dt[as.Date(match_date) <= as_at_date]
        }
        if (!is.null(gen_filter) && "gender" %in% names(dt)) {
          dt <- dt[tolower(gender) == gen_filter]
        }
        if (!"cum_runs" %in% names(dt) && "total_runs" %in% names(dt)) {
          dt <- data.table::copy(dt)
          dt[, cum_runs := total_runs]
        }
        return(dt)
      }

      types <- .rating_match_types(format)
      date_sql <- if (is.null(as_at_date)) "" else {
        sprintf(" AND d.match_date <= DATE '%s'", format(as_at_date))
      }
      gen_sql <- if (is.null(gen_filter)) "" else {
        sprintf(" AND LOWER(m.gender) = '%s'", gen_filter)
      }
      data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
        SELECT d.match_id, d.over, d.ball, d.total_runs AS cum_runs,
               COALESCE(d.runs_total, 0) AS runs_total,
               d.wickets_fallen, CAST(d.is_wicket AS INT) AS is_wicket
        FROM cricsheet.deliveries d
        JOIN cricsheet.matches m ON m.match_id = d.match_id
        WHERE LOWER(m.match_type) IN (%s)
          AND COALESCE(m.balls_per_over, 6) = 6
          AND d.innings = 1
          %s%s
      ", types, gen_sql, date_sql)))
    }

    own <- is.null(conn) && is.null(deliveries)
    if (own) {
      conn <- get_db_connection(read_only = TRUE)
      on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
    }

    fallback_used <- FALSE
    scale_ratio <- 1.0

    if (is.null(deliveries)) {
      # Fast SQL pushdown: transfers <= 3,000 aggregated cells instead of 1.2M+ deliveries
      q_gen <- .query_lo_dls_cells(conn, format, gender, as_at_date, max_balls)
      n_gen_matches <- q_gen$n_matches
      n_gen_deliveries <- q_gen$n_deliveries
      surf <- if (n_gen_matches >= 1000L) {
        .fit_dls_surface_from_cells(
          q_gen$cells, max_balls = max_balls,
          n_matches = q_gen$n_matches, n_deliveries = q_gen$n_deliveries,
          mean_inn1_total = q_gen$mean_inn1_total, min_cell = min_cell
        )
      } else {
        NULL
      }

      if (is.null(surf)) {
        q_pool <- .query_lo_dls_cells(conn, format, NULL, as_at_date, max_balls)
        surf_pool <- .fit_dls_surface_from_cells(
          q_pool$cells, max_balls = max_balls,
          n_matches = q_pool$n_matches, n_deliveries = q_pool$n_deliveries,
          mean_inn1_total = q_pool$mean_inn1_total, min_cell = min_cell
        )
        if (!is.null(surf_pool)) {
          gen_mean <- if (q_gen$n_matches > 0L && is.finite(q_gen$mean_inn1_total)) {
            q_gen$mean_inn1_total
          } else {
            surf_pool$mean_inn1_total
          }
          if (is.finite(gen_mean) && is.finite(surf_pool$mean_inn1_total) &&
              surf_pool$mean_inn1_total > 0) {
            scale_ratio <- min(max(gen_mean / surf_pool$mean_inn1_total, 0.5), 1.25)
          }
          surf_pool$grid[, exp_runs := exp_runs * scale_ratio]
          surf <- surf_pool
          fallback_used <- TRUE
        }
      }
    } else {
      d_gen <- load_lo(gender)
      n_gen_matches <- if (nrow(d_gen)) data.table::uniqueN(d_gen$match_id) else 0L
      n_gen_deliveries <- nrow(d_gen)
      surf <- if (n_gen_matches >= 1L) {
        .fit_dls_surface_dt(d_gen, max_balls = max_balls, min_cell = min_cell,
                            copy_input = TRUE)
      } else {
        NULL
      }

      if (is.null(surf)) {
        d_pool <- load_lo(NULL)
        surf_pool <- .fit_dls_surface_dt(d_pool, max_balls = max_balls, min_cell = min_cell,
                                         copy_input = TRUE)
        if (!is.null(surf_pool)) {
          gen_mean <- if (nrow(d_gen)) {
            d_gen[, .(fin = max(cum_runs, na.rm = TRUE)), by = match_id][, mean(fin)]
          } else {
            surf_pool$mean_inn1_total
          }
          if (is.finite(gen_mean) && is.finite(surf_pool$mean_inn1_total) &&
              surf_pool$mean_inn1_total > 0) {
            scale_ratio <- min(max(gen_mean / surf_pool$mean_inn1_total, 0.5), 1.25)
          }
          surf_pool$grid[, exp_runs := exp_runs * scale_ratio]
          surf <- surf_pool
          fallback_used <- TRUE
        }
      }
    }

    if (is.null(surf)) {
      # Extreme thin-data fallback (e.g., tiny synthetic test frame)
      grid <- data.table::CJ(balls_remaining = seq_len(max_balls), wickets_in_hand = 1L:10L)
      grid[, exp_runs := flat_lam * wickets_in_hand * (balls_remaining / max_balls)]
      grid[, lambda := pmin(cap_hi, pmax(cap_lo, flat_lam * ((balls_remaining - 1) / max_balls)))]
      return(structure(list(
        format = format,
        gender = gender,
        as_at = as_at_date,
        type = "limited_overs",
        max_balls = max_balls,
        cap_lo = cap_lo,
        cap_hi = cap_hi,
        grid = grid[],
        params = NULL,
        fallback_used = TRUE,
        scale_ratio = 1.0,
        flat_lambda = flat_lam,
        n_matches = n_gen_matches,
        n_deliveries = n_gen_deliveries
      ), class = c("bouncer_situational_lambda", "list")))
    }

    lam_grid <- .build_lo_lambda_grid(surf$grid, max_balls = max_balls,
                                      cap_lo = cap_lo, cap_hi = cap_hi)

    return(structure(list(
      format = format,
      gender = gender,
      as_at = as_at_date,
      type = "limited_overs",
      max_balls = max_balls,
      cap_lo = cap_lo,
      cap_hi = cap_hi,
      grid = lam_grid,
      params = surf$params,
      fallback_used = fallback_used,
      scale_ratio = scale_ratio,
      flat_lambda = flat_lam,
      n_matches = surf$n_matches,
      n_deliveries = surf$n_deliveries
    ), class = c("bouncer_situational_lambda", "list")))
  }

  # Test / MDM branch
  own <- is.null(conn) && is.null(deliveries)
  if (own) {
    conn <- get_db_connection(read_only = TRUE)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }

  if (!is.null(deliveries)) {
    d_test <- data.table::as.data.table(deliveries)
    if (!is.null(as_at_date) && "match_date" %in% names(d_test)) {
      d_test <- d_test[as.Date(match_date) <= as_at_date]
    }
    if ("gender" %in% names(d_test)) {
      g_target <- gender
      d_sub <- d_test[tolower(gender) == g_target]
      if (nrow(d_sub) >= 500L) d_test <- d_sub
    }
    if (!"cum_runs" %in% names(d_test) && "total_runs" %in% names(d_test)) {
      d_test <- data.table::copy(d_test)
      d_test[, cum_runs := total_runs]
    }
  } else {
    date_sql <- if (is.null(as_at_date)) "" else {
      sprintf(" AND d.match_date <= DATE '%s'", format(as_at_date))
    }
    d_test <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT d.match_id, d.innings, d.batting_team,
             d.total_runs AS cum_runs,
             COALESCE(d.runs_total, 0) AS runs_total,
             d.wickets_fallen, CAST(d.is_wicket AS INT) AS is_wicket
      FROM cricsheet.deliveries d
      JOIN cricsheet.matches m ON m.match_id = d.match_id
      WHERE LOWER(m.match_type) IN ('test','mdm')
        AND LOWER(m.gender) = '%s'
        AND d.innings BETWEEN 1 AND 4
        %s
    ", gender, date_sql)))
    # Women's Test has only ~24 matches; fall back to pooled Test if thin
    if (nrow(d_test) < 50000L && gender == "female") {
      d_test <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
        SELECT d.match_id, d.innings, d.batting_team,
               d.total_runs AS cum_runs,
               COALESCE(d.runs_total, 0) AS runs_total,
               d.wickets_fallen, CAST(d.is_wicket AS INT) AS is_wicket
        FROM cricsheet.deliveries d
        JOIN cricsheet.matches m ON m.match_id = d.match_id
        WHERE LOWER(m.match_type) IN ('test','mdm')
          AND d.innings BETWEEN 1 AND 4
          %s
      ", date_sql)))
    }
  }

  tf <- .fit_test_lambda_dt(d_test, flat_lam = flat_lam, cap_lo = 5.0, cap_hi = 48.0,
                            copy_input = !is.null(deliveries))

  structure(list(
    format = "test",
    gender = gender,
    as_at = as_at_date,
    type = "test",
    base_table = tf$base_table,
    cell_mult = tf$cell_mult,
    params = tf$params,
    cap_lo = tf$cap_lo,
    cap_hi = tf$cap_hi,
    flat_lambda = flat_lam,
    n_matches = tf$n_matches,
    n_deliveries = tf$n_deliveries
  ), class = c("bouncer_situational_lambda", "list"))
}


#' Lookup Situational Wicket Value for Deliveries
#'
#' Vectorized O(N) lookup of state-dependent marginal wicket value
#' \eqn{\lambda(s_b)} from a [fit_situational_lambda()] object.
#'
#' @param dt `data.frame` or `data.table` of deliveries. Accepts flexible state
#'   column names: `wickets_in_hand` or `wickets_pre` or (`wickets_fallen` and
#'   `is_wicket`); for T20/ODI `balls_remaining` or (`over`/`over_number` and
#'   `ball`/`ball_number`); for Test `innings`/`innings_number` and `lead_pre`.
#' @param lambda_obj A `bouncer_situational_lambda` object from
#'   [fit_situational_lambda()].
#'
#' @return Numeric vector of length `nrow(dt)` giving marginal wicket run value
#'   on each delivery.
#'
#' @export
lookup_situational_lambda <- function(dt, lambda_obj) {
  if (!inherits(lambda_obj, "bouncer_situational_lambda")) {
    cli::cli_abort("{.arg lambda_obj} must be a {.cls bouncer_situational_lambda} object.")
  }
  n <- nrow(dt)
  if (n == 0L) return(numeric(0L))
  nms <- names(dt)

  # Resolve wickets_in_hand in 1..10
  wih <- if ("wickets_in_hand" %in% nms) {
    v <- dt$wickets_in_hand
    if (is.integer(v)) v else as.integer(v)
  } else if ("wickets_pre" %in% nms) {
    v <- dt$wickets_pre
    10L - (if (is.integer(v)) v else as.integer(v))
  } else if ("wickets_fallen" %in% nms) {
    iw <- if ("is_wicket" %in% nms) as.integer(as.logical(dt$is_wicket)) else 0L
    if (anyNA(iw)) iw[is.na(iw)] <- 0L
    10L - pmax(0L, as.integer(dt$wickets_fallen) - iw)
  } else {
    rep(10L, n)
  }
  if (anyNA(wih)) wih[is.na(wih)] <- 10L
  wih <- pmin(10L, pmax(1L, wih))

  if (identical(lambda_obj$type, "limited_overs")) {
    max_b <- as.integer(lambda_obj$max_balls)
    br <- if ("balls_remaining" %in% nms) {
      as.integer(round(as.numeric(dt$balls_remaining)))
    } else {
      ov <- if ("over" %in% nms) dt$over else if ("over_number" %in% nms) dt$over_number else rep(0L, n)
      bl <- if ("ball" %in% nms) dt$ball else if ("ball_number" %in% nms) dt$ball_number else rep(1L, n)
      if (!is.integer(ov)) ov <- as.integer(ov)
      if (!is.integer(bl)) bl <- as.integer(bl)
      if (anyNA(ov)) ov[is.na(ov)] <- 0L
      if (anyNA(bl)) bl[is.na(bl)] <- 1L
      max_b - (ov * 6L + pmin(pmax(bl, 1L), 6L) - 1L)
    }
    if (anyNA(br)) br[is.na(br)] <- 1L
    br <- pmin(max_b, pmax(1L, br))

    # Direct O(1) dense array lookup instead of hash match() on millions of rows
    g <- lambda_obj$grid
    lut <- rep(lambda_obj$flat_lambda, max_b * 10L)
    g_br <- as.integer(g$balls_remaining)
    g_w <- as.integer(g$wickets_in_hand)
    ok_g <- !is.na(g_br) & g_br >= 1L & g_br <= max_b &
      !is.na(g_w) & g_w >= 1L & g_w <= 10L & is.finite(g$lambda)
    lut[(g_br[ok_g] - 1L) * 10L + g_w[ok_g]] <- g$lambda[ok_g]
    return(lut[(br - 1L) * 10L + wih])
  }

  # Test lookup: base(wih) * mult(inn_grp, lead_bucket) * smooth lead/chase tapers
  inn <- if ("innings" %in% nms) {
    v <- dt$innings
    if (is.integer(v)) v else as.integer(v)
  } else if ("innings_number" %in% nms) {
    v <- dt$innings_number
    if (is.integer(v)) v else as.integer(v)
  } else {
    rep(1L, n)
  }
  if (anyNA(inn)) inn[is.na(inn)] <- 1L

  lead_pre <- if ("lead_pre" %in% nms) {
    v <- dt$lead_pre
    if (!is.double(v)) v <- as.numeric(v)
    if (anyNA(v)) v[is.na(v)] <- 0
    v
  } else {
    numeric(n)
  }

  # O(1) integer lookup tables avoid allocating millions of paste0() strings
  bt <- lambda_obj$base_table
  base_lut <- rep(lambda_obj$flat_lambda, 10L)
  bt_w <- as.integer(bt$wickets_in_hand)
  ok_bt <- !is.na(bt_w) & bt_w >= 1L & bt_w <= 10L & is.finite(bt$lam_base)
  base_lut[bt_w[ok_bt]] <- bt$lam_base[ok_bt]
  lam_base <- base_lut[wih]

  cm <- lambda_obj$cell_mult
  mult_lut <- rep(1.0, 12L)
  cm_ig <- match(cm$inn_grp, c("inn12", "inn3", "inn4"))
  cm_lb <- match(cm$lead_bucket, c("trail_big", "close", "lead_mod", "lead_big"))
  ok_cm <- !is.na(cm_ig) & !is.na(cm_lb) & is.finite(cm$mult)
  mult_lut[(cm_ig[ok_cm] - 1L) * 4L + cm_lb[ok_cm]] <- cm$mult[ok_cm]

  ig_i <- 1L + (inn >= 3L) + (inn >= 4L)
  lb_i <- 1L + (lead_pre >= -100) + (lead_pre > 150) + (lead_pre > 250)
  mult <- mult_lut[(ig_i - 1L) * 4L + lb_i]

  # Continuous smooth taper when lead_pre > 250 (prevents flat ~33 runs/wkt
  # during massive leads / declaration-setting knocks)
  lead_taper <- 1 / (1 + pmax(0, lead_pre - 250) / 300)

  # Smooth taper in 4th-innings chase when target is nearly reached (lead_pre > -60)
  chase_taper <- data.table::fifelse(
    inn == 4L & lead_pre > -60,
    pmax(0.40, pmin(1.0, pmax(0, -lead_pre) / 60)),
    1.0
  )

  out <- lam_base * mult * lead_taper * chase_taper
  pmin(lambda_obj$cap_hi, pmax(lambda_obj$cap_lo, out))
}


#' Compute Zero-Sum Situational Ball Values (v3)
#'
#' Combines per-ball run expectation (`raa_run`), survival expectation (`waa`),
#' situational wicket valuation (`lambda_obj`), and zero-sum fielding / keeper
#' credit via [assign_fielding_credit()] into exact per-ball component columns:
#' `bat_run`, `bat_wkt`, `bowl_econ`, `bowl_wkt`, `field1_net`, `field2_net`,
#' `team_extra_net`, and `lambda_used`.
#'
#' @details
#' Exact zero-sum conservation holds on every delivery to `< 1e-12`:
#' \deqn{(\text{bat\_run} + \text{bat\_wkt}) + (\text{bowl\_econ} + \text{bowl\_wkt}) +
#'   (\text{field1\_net} + \text{field2\_net}) + \text{team\_extra\_net} = 0}
#' On legal non-sub deliveries without keeper-bye residual (`team_extra_net == 0`),
#' `(bat_run + bat_wkt) + (bowl_econ + bowl_wkt) + (field1_net + field2_net) == 0`
#' identically. On wides (`wides > 0`), `bat_run = 0` (never penalizing batters
#' for wides) and `bowl_econ = -wide_runs`.
#'
#' @param deliveries `data.frame` or `data.table` of deliveries joined with
#'   `cricsheet_ball_raa` columns (`raa_run`, `waa`, `is_wicket`, `wicket_kind`,
#'   `fielder1_id`, `fielder2_id`, `fielder1_is_sub`, `fielder2_is_sub`, `byes`,
#'   `wides`, `innings`, `over`, `ball`, `wickets_pre`, `lead_pre`, etc.).
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param lambda_obj Optional `bouncer_situational_lambda` object from
#'   [fit_situational_lambda()]. When `NULL`, falls back to flat
#'   [get_raa_lambda()].
#' @param known_keepers Optional character vector of known wicketkeeper
#'   `player_id`s forwarded to [assign_fielding_credit()].
#' @param exp_byes_per_ball Numeric or `NULL`. Forwarded to
#'   [assign_fielding_credit()].
#' @param credit_sub_fielders Logical. Forwarded to [assign_fielding_credit()].
#' @param verify_conservation Logical. If `TRUE` (default), asserts exact
#'   zero-sum conservation (`< 1e-12`) on every delivery.
#' @param bellman_cap Logical. If `TRUE` (default for `"t20"` and `"odi"`,
#'   `FALSE` for `"test"`) and `deliveries` includes both an expected-runs
#'   column (`exp_runs` or `exp_runs_agnostic`) and an expected-wicket column
#'   (`exp_wicket`, `exp_wicket_agnostic`, or `exp_wkt_agnostic`), caps
#'   `lambda_used` at `exp_runs / exp_wicket` on rows with finite
#'   `exp_runs >= 0` and `exp_wicket > 1e-6`. Enforces the limited-overs
#'   Bellman ceiling so non-wicket dot balls never earn positive RAA
#'   (`bat_run + bat_wkt <= 0`) and legal sixes never exceed `+6`
#'   (`bat_run + bat_wkt <= 6`) on extreme collapse states, while preserving
#'   exact zero-sum conservation (`< 1e-12`). Set `FALSE` to preserve legacy
#'   uncapped behavior.
#'
#' @param charge_free_hit_ev Logical. If `TRUE` (default for `"t20"` and `"odi"`,
#'   `FALSE` for `"test"`), charges the bowler on eligible white-ball no-balls
#'   (`noballs > 0`, `match_date >= 2007-10-01`) for the causal Free-Hit EV jump
#'   `-(xruns_fh - xruns_normal + lambda_used * (xwkt_normal - xwkt_fh))` in
#'   addition to `-noballs`, with an exact offsetting credit in `team_extra_net`
#'   so zero-sum conservation (`< 1e-12`) holds. The free-hit delivery itself
#'   stays scored against free-hit expectations so batters receive zero unearned
#'   free-hit RAA.
#'
#' @return A `data.table` with all columns of `deliveries` plus `lambda_used`,
#'   `free_hit_ev`, `bat_run`, `bat_wkt`, `bowl_econ`, `bowl_wkt`,
#'   `field1_net`, `field2_net`, `team_extra_net`, `batter_credit_id`,
#'   `fielder1_credit_id`, `fielder2_credit_id`, and `keeper_id`.
#'
#' @export
compute_ball_values_v3 <- function(deliveries,
                                   format = c("t20", "odi", "test"),
                                   lambda_obj = NULL,
                                   known_keepers = NULL,
                                   exp_byes_per_ball = NULL,
                                   credit_sub_fielders = FALSE,
                                   verify_conservation = TRUE,
                                   bellman_cap = (format %in% c("t20", "odi")),
                                   charge_free_hit_ev = (format %in% c("t20", "odi"))) {
  format <- match.arg(format)
  stopifnot(is.data.frame(deliveries))
  stopifnot(is.logical(bellman_cap), length(bellman_cap) == 1L, !is.na(bellman_cap))
  stopifnot(is.logical(charge_free_hit_ev), length(charge_free_hit_ev) == 1L, !is.na(charge_free_hit_ev))

  n <- nrow(deliveries)
  if (n == 0L) {
    dt <- data.table::copy(data.table::as.data.table(deliveries))
    dt[, `:=`(
      lambda_used = numeric(),
      free_hit_ev = numeric(),
      bat_run = numeric(),
      bat_wkt = numeric(),
      bowl_econ = numeric(),
      bowl_wkt = numeric(),
      field1_net = numeric(),
      field2_net = numeric(),
      team_extra_net = numeric(),
      batter_credit_id = character(),
      fielder1_credit_id = character(),
      fielder2_credit_id = character(),
      keeper_id = character()
    )]
    return(dt[])
  }

  if (is.null(exp_byes_per_ball)) {
    exp_byes_per_ball <- default_expected_byes(format)
  }
  stopifnot(is.numeric(exp_byes_per_ball), length(exp_byes_per_ball) == 1L,
            is.finite(exp_byes_per_ball), exp_byes_per_ball >= 0)

  nms <- names(deliveries)
  lambda_used <- if (is.null(lambda_obj)) {
    rep(get_raa_lambda(format), n)
  } else {
    lookup_situational_lambda(deliveries, lambda_obj)
  }

  # Limited-overs Bellman cap: lambda_used <= exp_runs / exp_wicket ensures
  # non-wicket deliveries never earn positive RAA on a dot ball or >6 on a six.
  if (isTRUE(bellman_cap)) {
    er_col <- if ("exp_runs" %in% nms) {
      "exp_runs"
    } else if ("exp_runs_agnostic" %in% nms) {
      "exp_runs_agnostic"
    } else {
      NULL
    }
    ew_col <- if ("exp_wicket" %in% nms) {
      "exp_wicket"
    } else if ("exp_wicket_agnostic" %in% nms) {
      "exp_wicket_agnostic"
    } else if ("exp_wkt_agnostic" %in% nms) {
      "exp_wkt_agnostic"
    } else {
      NULL
    }
    if (!is.null(er_col) && !is.null(ew_col)) {
      exp_r <- deliveries[[er_col]]
      if (!is.double(exp_r)) exp_r <- as.numeric(exp_r)
      exp_w <- deliveries[[ew_col]]
      if (!is.double(exp_w)) exp_w <- as.numeric(exp_w)
      ok_cap <- is.finite(exp_r) & is.finite(exp_w) & exp_r >= 0 & exp_w > 1e-6
      if (any(ok_cap)) {
        er_ok <- exp_r[ok_cap]
        ew_ok <- exp_w[ok_cap]
        cap_bellman <- pmax(0, er_ok / ew_ok)
        over_ulp <- (cap_bellman * ew_ok) > er_ok
        if (any(over_ulp)) {
          cap_bellman[over_ulp] <- cap_bellman[over_ulp] * (1 - 2 * .Machine$double.eps)
        }
        lambda_used[ok_cap] <- pmin(lambda_used[ok_cap], cap_bellman)
      }
    }
  }

  waa_vec <- if ("waa" %in% nms) {
    v <- deliveries$waa
    if (!is.double(v)) v <- as.numeric(v)
    if (anyNA(v)) v[is.na(v)] <- 0
    v
  } else {
    numeric(n)
  }
  raa_run_vec <- if ("raa_run" %in% nms) {
    v <- deliveries$raa_run
    if (!is.double(v)) v <- as.numeric(v)
    if (anyNA(v)) v[is.na(v)] <- 0
    v
  } else {
    numeric(n)
  }
  raa_wicket_vec <- lambda_used * waa_vec

  fh_ev_vec <- if (isTRUE(charge_free_hit_ev)) {
    .compute_noball_free_hit_ev(
      dt = deliveries,
      format = format,
      lambda_vec = lambda_used
    )
  } else {
    numeric(n)
  }

  # Compute all zero-sum components directly on lean vectors without copying deliveries
  core <- .compute_fielding_credit_core(
    dt = deliveries,
    exp_byes_per_ball = exp_byes_per_ball,
    known_keepers = known_keepers,
    credit_sub_fielders = credit_sub_fielders,
    verify_conservation = verify_conservation,
    raa_run_override = raa_run_vec,
    raa_wicket_override = raa_wicket_vec,
    free_hit_ev_override = fh_ev_vec
  )

  # Shallow column-reference assembly avoids duplicating 25+ input columns while
  # never mutating the caller's deliveries object.
  out <- data.table::setDT(as.list(deliveries))
  out[, `:=`(
    raa_wicket = raa_wicket_vec,
    raa_run = raa_run_vec,
    free_hit_ev = fh_ev_vec,
    batter_credit_id = core$batter_credit_id,
    fielder1_credit_id = core$fielder1_credit_id,
    fielder2_credit_id = core$fielder2_credit_id,
    keeper_id = core$keeper_id,
    batter_net = core$batter_net,
    bowler_net = core$bowler_net,
    fielder1_net = core$fielder1_net,
    fielder2_net = core$fielder2_net,
    lambda_used = lambda_used,
    bat_run = core$bat_run,
    bat_wkt = core$bat_wkt,
    bowl_econ = core$bowl_econ,
    bowl_wkt = core$bowl_wkt,
    field1_net = core$fielder1_net,
    field2_net = core$fielder2_net,
    team_extra_net = core$team_extra_net
  )]

  data.table::setattr(out, "innings_keepers", core$innings_keepers)
  out[]
}


#' Convert Win Probability Deltas to Batting-Team Perspective
#'
#' Fixes the perspective sign bug in `main.bouncer_wp_from_cricsheet`, which
#' stores `delta_wp` from **Team 1's (Innings-1 batting team's) perspective** in
#' BOTH innings. In Innings 2, Team 1 is fielding, so raw `delta_wp` is positive
#' on wickets and negative on boundaries.
#'
#' Computes `delta_wp_bat = ifelse(innings_number == 1L, delta_wp, -delta_wp)`
#' so `+` is ALWAYS good for the batting team and `-` is ALWAYS good for the
#' bowling team in both Innings 1 and Innings 2. When `win_prob_before` and
#' `win_prob_after` are present, also computes `wp_bat_before` and
#' `wp_bat_after`.
#'
#' @param wp_dt `data.frame` or `data.table` containing `delta_wp` and
#'   `innings_number` (or `innings`).
#'
#' @return A `data.table` copy with `delta_wp_bat` (and `wp_bat_before` /
#'   `wp_bat_after` if source probability columns exist).
#'
#' @export
fix_wp_batting_perspective <- function(wp_dt) {
  stopifnot(is.data.frame(wp_dt))
  dt <- data.table::copy(data.table::as.data.table(wp_dt))
  nms <- names(dt)

  if (!"delta_wp" %in% nms) {
    cli::cli_abort("{.arg wp_dt} must contain column {.field delta_wp}.")
  }
  inn_col <- if ("innings_number" %in% nms) {
    "innings_number"
  } else if ("innings" %in% nms) {
    "innings"
  } else {
    cli::cli_abort("{.arg wp_dt} must contain {.field innings_number} or {.field innings}.")
  }

  inn <- as.integer(dt[[inn_col]])
  dwp <- as.numeric(dt$delta_wp)
  dt[, delta_wp_bat := data.table::fifelse(inn == 1L, dwp, -dwp)]

  if ("win_prob_before" %in% nms) {
    wpb <- as.numeric(dt$win_prob_before)
    dt[, wp_bat_before := data.table::fifelse(inn == 1L, wpb, 1 - wpb)]
  }
  if ("win_prob_after" %in% nms) {
    wpa <- as.numeric(dt$win_prob_after)
    dt[, wp_bat_after := data.table::fifelse(inn == 1L, wpa, 1 - wpa)]
  }

  dt[]
}


#' Compute Zero-Sum Ball-Level Win Probability Added (v3)
#'
#' Converts win-probability deltas to batting-team perspective via
#' [fix_wp_batting_perspective()] and partitions `delta_wp_bat` across batter,
#' bowler, and up to two fielders using the exact same zero-sum dismissal
#' weights as [assign_fielding_credit()]:
#' \itemize{
#'   \item `bowled`, `lbw`, `hit wicket`, `caught and bowled`: 100% bowler
#'   \item `caught` (distinct fielder): `1 - catch_share` (82%) bowler /
#'     `catch_share` (18%) catcher
#'   \item `stumped`: `1 - stumping_share` (70%) bowler /
#'     `stumping_share` (30%) keeper
#'   \item `run out`: 0% bowler / 100% fielding (50/50 on relay, 100% direct)
#' }
#'
#' @param wp_dt `data.frame` or `data.table` with `delta_wp` (or `delta_wp_bat`),
#'   `innings_number` (or `innings`), `batter_id`, `bowler_id`, and optionally
#'   `delivery_id` and dismissal metadata.
#' @param deliveries Optional `data.frame` or `data.table` supplying dismissal
#'   and fielder metadata (`is_wicket`, `wicket_kind`, `fielder1_id`,
#'   `fielder2_id`, `fielder1_is_sub`, `fielder2_is_sub`, `player_out_id`,
#'   `wides`) to join onto `wp_dt` by `delivery_id` (or
#'   `(match_id, innings_number, over_number, ball_number)`).
#' @param catch_share Numeric in `[0, 1]`. Default `0.18`.
#' @param stumping_share Numeric in `[0, 1]`. Default `0.30`.
#' @param credit_sub_fielders Logical. Default `FALSE`.
#' @param verify_conservation Logical. If `TRUE` (default), asserts exact
#'   zero-sum conservation (`< 1e-12`) on every finite-WP delivery.
#'
#' @return A `data.table` with `delta_wp_bat`, `wpa_bat`, `wpa_bowl`,
#'   `wpa_field1`, `wpa_field2`, `wpa_field` (`= wpa_field1 + wpa_field2`),
#'   `wpa_team_extra`, `batter_credit_id`, `fielder1_credit_id`, and
#'   `fielder2_credit_id`.
#'
#' @export
compute_ball_wpa_v3 <- function(wp_dt,
                                deliveries = NULL,
                                catch_share = 0.18,
                                stumping_share = 0.30,
                                credit_sub_fielders = FALSE,
                                verify_conservation = TRUE) {
  stopifnot(
    is.data.frame(wp_dt),
    is.numeric(catch_share), length(catch_share) == 1L,
    is.finite(catch_share), catch_share >= 0, catch_share <= 1,
    is.numeric(stumping_share), length(stumping_share) == 1L,
    is.finite(stumping_share), stumping_share >= 0, stumping_share <= 1
  )

  dt <- if (!"delta_wp_bat" %in% names(wp_dt)) {
    fix_wp_batting_perspective(wp_dt)
  } else {
    data.table::copy(data.table::as.data.table(wp_dt))
  }

  n <- nrow(dt)
  if (n == 0L) {
    dt[, `:=`(
      wpa_bat = numeric(),
      wpa_bowl = numeric(),
      wpa_field1 = numeric(),
      wpa_field2 = numeric(),
      wpa_field = numeric(),
      wpa_team_extra = numeric(),
      batter_credit_id = character(),
      fielder1_credit_id = character(),
      fielder2_credit_id = character()
    )]
    return(dt[])
  }

  # Optional join of dismissal/fielder metadata from deliveries
  if (!is.null(deliveries)) {
    del <- data.table::as.data.table(deliveries)
    meta_cols <- intersect(
      c("is_wicket", "wicket_kind", "fielder1_id", "fielder2_id",
        "fielder1_is_sub", "fielder2_is_sub", "player_out_id", "wides"),
      names(del)
    )
    if (length(meta_cols)) {
      if ("delivery_id" %in% names(dt) && "delivery_id" %in% names(del)) {
        keep <- c("delivery_id", meta_cols)
        del_sub <- unique(del[, ..keep], by = "delivery_id")
        # Remove overlapping meta columns from dt before join to avoid .x/.y
        drop_old <- intersect(meta_cols, names(dt))
        if (length(drop_old)) dt[, (drop_old) := NULL]
        dt <- merge(dt, del_sub, by = "delivery_id", all.x = TRUE, sort = FALSE)
      } else {
        # Fallback composite key
        del_k <- data.table::copy(del)
        if (!"innings_number" %in% names(del_k) && "innings" %in% names(del_k)) {
          del_k[, innings_number := innings]
        }
        if (!"over_number" %in% names(del_k) && "over" %in% names(del_k)) {
          del_k[, over_number := over]
        }
        if (!"ball_number" %in% names(del_k) && "ball" %in% names(del_k)) {
          del_k[, ball_number := ball]
        }
        if (!"innings_number" %in% names(dt) && "innings" %in% names(dt)) {
          dt[, innings_number := innings]
        }
        if (!"over_number" %in% names(dt) && "over" %in% names(dt)) {
          dt[, over_number := over]
        }
        if (!"ball_number" %in% names(dt) && "ball" %in% names(dt)) {
          dt[, ball_number := ball]
        }
        keys <- c("match_id", "innings_number", "over_number", "ball_number")
        if (all(keys %in% names(dt)) && all(keys %in% names(del_k))) {
          keep <- c(keys, meta_cols)
          del_sub <- unique(del_k[, ..keep], by = keys)
          drop_old <- intersect(meta_cols, names(dt))
          if (length(drop_old)) dt[, (drop_old) := NULL]
          dt <- merge(dt, del_sub, by = keys, all.x = TRUE, sort = FALSE)
        }
      }
    }
  }

  n <- nrow(dt)
  get_chr <- function(col) {
    if (col %in% names(dt)) as.character(dt[[col]]) else rep(NA_character_, n)
  }
  get_num <- function(col) {
    if (col %in% names(dt)) {
      v <- as.numeric(dt[[col]])
      v[is.na(v)] <- 0
      v
    } else rep(0, n)
  }
  get_lgl <- function(col) {
    if (col %in% names(dt)) {
      v <- as.logical(dt[[col]])
      v[is.na(v)] <- FALSE
      v
    } else rep(FALSE, n)
  }

  dwp <- as.numeric(dt$delta_wp_bat)
  fin <- is.finite(dwp)

  batter_id <- get_chr("batter_id")
  bowler_id <- get_chr("bowler_id")
  if ("is_wicket" %in% names(dt)) {
    is_wicket <- get_lgl("is_wicket")
    w_all_idx <- which(is_wicket)
    wk_all_w <- if (length(w_all_idx) && "wicket_kind" %in% names(dt)) {
      v <- tolower(trimws(as.character(dt$wicket_kind[w_all_idx])))
      if (anyNA(v)) v[is.na(v)] <- ""
      v
    } else {
      rep("", length(w_all_idx))
    }
  } else {
    raw_wk <- get_chr("wicket_kind")
    cand <- which(!is.na(raw_wk) & nzchar(raw_wk))
    if (length(cand)) {
      wk_c <- tolower(trimws(raw_wk[cand]))
      ok_c <- nzchar(wk_c)
      w_all_idx <- cand[ok_c]
      wk_all_w <- wk_c[ok_c]
    } else {
      w_all_idx <- integer()
      wk_all_w <- character()
    }
    is_wicket <- logical(n)
    if (length(w_all_idx)) is_wicket[w_all_idx] <- TRUE
  }

  wides <- get_num("wides")

  wpa_bat <- rep(NA_real_, n)
  wpa_bowl <- rep(NA_real_, n)
  wpa_field1 <- rep(NA_real_, n)
  wpa_field2 <- rep(NA_real_, n)
  wpa_team_extra <- rep(NA_real_, n)

  wpa_bat[fin] <- 0
  wpa_bowl[fin] <- 0
  wpa_field1[fin] <- 0
  wpa_field2[fin] <- 0
  wpa_team_extra[fin] <- 0

  batter_credit_id <- batter_id
  if (length(w_all_idx) && "player_out_id" %in% names(dt)) {
    ro_pos <- which(wk_all_w == "run out")
    if (length(ro_pos)) {
      ro_rows <- w_all_idx[ro_pos]
      pout_ro <- as.character(dt$player_out_id[ro_rows])
      ok_pout <- !is.na(pout_ro) & nzchar(pout_ro)
      if (any(ok_pout)) batter_credit_id[ro_rows[ok_pout]] <- pout_ro[ok_pout]
    }
  }
  f1_credit_id <- rep(NA_character_, n)
  f2_credit_id <- rep(NA_character_, n)

  # Non-wicket deliveries
  nw_wide <- fin & !is_wicket & (wides > 0)
  if (any(nw_wide)) {
    wpa_bat[nw_wide] <- 0
    wpa_bowl[nw_wide] <- -dwp[nw_wide]
    wpa_team_extra[nw_wide] <- dwp[nw_wide]
  }
  nw_norm <- fin & !is_wicket & (wides <= 0)
  if (any(nw_norm)) {
    wpa_bat[nw_norm] <- dwp[nw_norm]
    wpa_bowl[nw_norm] <- -dwp[nw_norm]
  }

  # Wicket deliveries: batter gets +dwp, bowling/fielding side splits g = -dwp
  w_fin_pos <- which(fin[w_all_idx])
  w_idx <- w_all_idx[w_fin_pos]
  if (length(w_idx)) {
    d_w <- dwp[w_idx]
    g_w <- -d_w
    wk <- wk_all_w[w_fin_pos]
    wpa_bat[w_idx] <- d_w

    f1_w <- if ("fielder1_id" %in% names(dt)) as.character(dt$fielder1_id[w_idx]) else rep(NA_character_, length(w_idx))
    f2_w <- if ("fielder2_id" %in% names(dt)) as.character(dt$fielder2_id[w_idx]) else rep(NA_character_, length(w_idx))
    f1_w[!is.na(f1_w) & !nzchar(f1_w)] <- NA_character_
    f2_w[!is.na(f2_w) & !nzchar(f2_w)] <- NA_character_
    bwl_w <- bowler_id[w_idx]
    has_f1 <- !is.na(f1_w)
    has_f2 <- !is.na(f2_w) & (is.na(f1_w) | f2_w != f1_w)
    sf1 <- if ("fielder1_is_sub" %in% names(dt)) {
      v <- as.logical(dt$fielder1_is_sub[w_idx]); v[is.na(v)] <- FALSE; v & !credit_sub_fielders
    } else logical(length(w_idx))
    sf2 <- if ("fielder2_is_sub" %in% names(dt)) {
      v <- as.logical(dt$fielder2_is_sub[w_idx]); v[is.na(v)] <- FALSE; v & !credit_sub_fielders
    } else logical(length(w_idx))

    pure_bwl <- wk %in% c("bowled", "lbw", "hit wicket", "caught and bowled", "")
    caught_self <- (wk == "caught") & has_f1 & !is.na(bwl_w) & (f1_w == bwl_w)
    full_bwl <- pure_bwl | caught_self
    if (any(full_bwl)) {
      wpa_bowl[w_idx[full_bwl]] <- g_w[full_bwl]
    }

    is_caught <- (wk == "caught") & !caught_self
    if (any(is_caught)) {
      ii <- w_idx[is_caught]
      gg <- g_w[is_caught]
      wpa_bowl[ii] <- (1 - catch_share) * gg
      cred_f1 <- has_f1[is_caught] & !sf1[is_caught]
      if (any(cred_f1)) {
        wpa_field1[ii[cred_f1]] <- catch_share * gg[cred_f1]
        f1_credit_id[ii[cred_f1]] <- f1_w[is_caught][cred_f1]
      }
      if (any(!cred_f1)) {
        wpa_team_extra[ii[!cred_f1]] <- catch_share * gg[!cred_f1]
      }
    }

    is_stumped <- (wk == "stumped")
    if (any(is_stumped)) {
      ii <- w_idx[is_stumped]
      gg <- g_w[is_stumped]
      wpa_bowl[ii] <- (1 - stumping_share) * gg
      cred_f1 <- has_f1[is_stumped] & !sf1[is_stumped]
      if (any(cred_f1)) {
        wpa_field1[ii[cred_f1]] <- stumping_share * gg[cred_f1]
        f1_credit_id[ii[cred_f1]] <- f1_w[is_stumped][cred_f1]
      }
      if (any(!cred_f1)) {
        wpa_team_extra[ii[!cred_f1]] <- stumping_share * gg[!cred_f1]
      }
    }

    is_ro <- (wk == "run out")
    if (any(is_ro)) {
      ii <- w_idx[is_ro]
      gg <- g_w[is_ro]
      hf1 <- has_f1[is_ro]; hf2 <- has_f2[is_ro]
      s1 <- sf1[is_ro]; s2 <- sf2[is_ro]
      f1_ro <- f1_w[is_ro]; f2_ro <- f2_w[is_ro]

      relay <- hf1 & hf2
      if (any(relay)) {
        ir <- ii[relay]; ggr <- 0.5 * gg[relay]
        c1 <- !s1[relay]; c2 <- !s2[relay]
        if (any(c1)) {
          wpa_field1[ir[c1]] <- ggr[c1]
          f1_credit_id[ir[c1]] <- f1_ro[relay][c1]
        }
        if (any(!c1)) wpa_team_extra[ir[!c1]] <- wpa_team_extra[ir[!c1]] + ggr[!c1]
        if (any(c2)) {
          wpa_field2[ir[c2]] <- ggr[c2]
          f2_credit_id[ir[c2]] <- f2_ro[relay][c2]
        }
        if (any(!c2)) wpa_team_extra[ir[!c2]] <- wpa_team_extra[ir[!c2]] + ggr[!c2]
      }

      only1 <- hf1 & !hf2
      if (any(only1)) {
        i1 <- ii[only1]; gg1 <- gg[only1]; c1 <- !s1[only1]
        if (any(c1)) {
          wpa_field1[i1[c1]] <- gg1[c1]
          f1_credit_id[i1[c1]] <- f1_ro[only1][c1]
        }
        if (any(!c1)) wpa_team_extra[i1[!c1]] <- gg1[!c1]
      }

      only2 <- !hf1 & hf2
      if (any(only2)) {
        i2 <- ii[only2]; gg2 <- gg[only2]; c2 <- !s2[only2]
        if (any(c2)) {
          wpa_field2[i2[c2]] <- gg2[c2]
          f2_credit_id[i2[c2]] <- f2_ro[only2][c2]
        }
        if (any(!c2)) wpa_team_extra[i2[!c2]] <- gg2[!c2]
      }

      none_f <- !hf1 & !hf2
      if (any(none_f)) {
        wpa_team_extra[ii[none_f]] <- gg[none_f]
      }
    }

    other_w <- !(full_bwl | is_caught | is_stumped | is_ro)
    if (any(other_w)) {
      wpa_team_extra[w_idx[other_w]] <- g_w[other_w]
    }
  }

  wpa_field <- wpa_field1 + wpa_field2

  if (isTRUE(verify_conservation) && any(fin)) {
    resid <- abs(wpa_bat[fin] + wpa_bowl[fin] + wpa_field[fin] + wpa_team_extra[fin])
    max_err <- max(resid)
    if (!is.finite(max_err) || max_err >= 1e-12) {
      cli::cli_abort(
        "Zero-sum conservation violated in compute_ball_wpa_v3(): max residual = {max_err}."
      )
    }
  }

  dt[, `:=`(
    wpa_bat = wpa_bat,
    wpa_bowl = wpa_bowl,
    wpa_field1 = wpa_field1,
    wpa_field2 = wpa_field2,
    wpa_field = wpa_field,
    wpa_team_extra = wpa_team_extra,
    batter_credit_id = batter_credit_id,
    fielder1_credit_id = f1_credit_id,
    fielder2_credit_id = f2_credit_id
  )]

  dt[]
}
