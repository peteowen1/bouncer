#' Strictly-Causal Phase-Specific Named-XI RAA & Data-Driven Pace/Spin Classification
#'
#' Production feature builders for Bouncerverse Cricket v7:
#' \enumerate{
#'   \item [compute_phase_xi_raa()]: aggregates strictly-causal (`< match_date`)
#'     Bayesian-shrunk player RAA per ball in each T20 match phase (Powerplay
#'     overs 0-5, Middle 6-14, Death 15-19) across each team's named XI from
#'     `main.match_squads`, plus phase-specific bat-vs-bowl matchup differentials.
#'   \item [infer_bowler_spin_prob()]: infers a continuous probability `spin_prob`
#'     in `[0, 1]` for every bowler directly from delivery-level physics
#'     (stumping rate, opening-over share, middle-over share, no-ball/wide rate,
#'     and optional Hawkeye `SWEEP`/`SHORT`/`YORKER` signals) — recovering
#'     pace-vs-spin classifications even when `cricsheet.players.bowling_style`
#'     is `NULL`.
#' }
#'
#' @name phase-xi-features
NULL

#' Compute strictly-causal T20 Phase-Specific Named-XI RAA features
#'
#' @param ball_raa Data frame / `data.table` from `main.cricsheet_ball_raa` with
#'   `match_date`, `over_number`, `batter_id`, `bowler_id`, and `raa`.
#' @param squads Data frame / `data.table` from `main.match_squads` joined with
#'   `match_date`, containing `match_id`, `team`, `player_id`, `match_date`.
#' @param pseudo_balls Empirical-Bayes shrinkage pseudo-count in balls (default
#'   `80.0`).
#' @return A `data.table` keyed by `(match_id, team)` with top-5 and XI-mean
#'   batting and bowling RAA/ball across Powerplay (`pp`), Middle (`mid`), and
#'   Death (`dth`) phases.
#' @export
compute_phase_xi_raa <- function(ball_raa, squads, pseudo_balls = 80.0) {
  br <- data.table::as.data.table(ball_raa)
  sq <- data.table::as.data.table(squads)
  if (nrow(br) == 0L || nrow(sq) == 0L) return(data.table::data.table())

  br[, `:=`(
    match_date = as.Date(match_date),
    phase = data.table::fifelse(over_number <= 5L, "pp",
            data.table::fifelse(over_number <= 14L, "mid", "dth"))
  )]
  sq[, `:=`(match_date = as.Date(match_date), join_date = as.Date(match_date) - 1L)]

  bat_p <- br[!is.na(batter_id) & is.finite(raa),
              .(balls = .N, sum_raa = sum(raa)),
              by = .(player_id = as.character(batter_id), phase, match_date)]
  bwl_p <- br[!is.na(bowler_id) & is.finite(raa),
              .(balls = .N, sum_raa = sum(-raa)),
              by = .(player_id = as.character(bowler_id), phase, match_date)]

  shrink_cum <- function(dt) {
    data.table::setorderv(dt, c("player_id", "phase", "match_date"))
    dt[, `:=`(
      cum_balls = cumsum(as.numeric(balls)),
      cum_raa   = cumsum(as.numeric(sum_raa))
    ), by = .(player_id, phase)]
    dt[, rate := cum_raa / (cum_balls + pseudo_balls)]
    dt[, .(player_id, phase, match_date, rate)]
  }

  bat_c <- shrink_cum(bat_p)
  bwl_c <- shrink_cum(bwl_p)

  sq_use <- sq[, .(match_id, team, player_id = as.character(player_id), join_date)]

  agg_side <- function(cum_dt, prefix) {
    parts <- lapply(c("pp", "mid", "dth"), function(ph) {
      c_sub <- cum_dt[phase == ph, .(player_id, match_date, rate)]
      data.table::setkeyv(c_sub, c("player_id", "match_date"))
      j <- c_sub[sq_use, roll = TRUE, on = .(player_id, match_date = join_date)]
      j[is.na(rate), rate := 0.0]
      agg <- j[, .(
        top5 = mean(utils::head(sort(rate, decreasing = TRUE), 5L)),
        xi   = mean(rate)
      ), by = .(match_id, team)]
      data.table::setnames(agg, c("top5", "xi"),
                           c(paste0(prefix, "_", ph, "_top5"), paste0(prefix, "_", ph, "_xi")))
      agg
    })
    Reduce(function(a, b) merge(a, b, by = c("match_id", "team"), all = TRUE), parts)
  }

  merge(agg_side(bat_c, "ph_bat"), agg_side(bwl_c, "ph_bwl"),
        by = c("match_id", "team"), all = TRUE)
}

#' Infer bowler Pace-vs-Spin probability from delivery-level physics
#'
#' Computes a continuous `spin_prob` in `(0, 1)` and binary `is_spin` label
#' directly from Cricsheet delivery signatures (stumping rate, opening-over
#' share, middle-over share, no-ball rate, wide rate) and optional Hawkeye
#' (`cricinfo.balls`) sweep / short-ball / yorker signatures.
#'
#' @param bowler_stats Data frame / `data.table` aggregated per bowler with
#'   `bowler_id`, `balls`, `wickets`, `stumpings`, `open_over_balls`,
#'   `mid_over_balls`, `noballs`, `wides`, and optional `sweep_balls`,
#'   `short_balls`, `hawkeye_balls`.
#' @param min_balls Minimum deliveries for confident classification (smaller
#'   samples shrink gently toward `0.38` prior spin share).
#' @return A `data.table` with `bowler_id`, `balls`, `spin_logit`, `spin_prob`,
#'   and `inferred_style` (`"spin"` / `"pace"`).
#' @export
infer_bowler_spin_prob <- function(bowler_stats, min_balls = 30L) {
  dt <- data.table::copy(data.table::as.data.table(bowler_stats))
  if (nrow(dt) == 0L) return(dt)

  n_b <- pmax(1.0, as.numeric(dt$balls))
  n_w <- pmax(1.0, as.numeric(dt$wickets))

  stump_rate <- as.numeric(dt$stumpings) / n_w
  open_share <- as.numeric(dt$open_over_balls) / n_b
  mid_share  <- as.numeric(dt$mid_over_balls) / n_b
  nb_rate    <- as.numeric(dt$noballs) / n_b
  wd_rate    <- as.numeric(dt$wides) / n_b

  # Physically calibrated log-odds score:
  # - Stumpings are ~99.5% spin (+25 per unit stumping share, capped)
  # - Opening overs (0-1 T20 / 0-5 ODI / 0-15 Test) are strongly pace (-6.5)
  # - Middle overs lean spin (+2.2)
  # - High no-ball & wide rates are strongly pace (-220 * nb_rate, -25 * wd_rate)
  logit_s <- -0.35 +
    pmin(4.5, 22.0 * stump_rate) -
    6.5 * (open_share - 0.16) +
    2.2 * (mid_share - 0.50) -
    180.0 * (nb_rate - 0.004) -
    22.0 * (wd_rate - 0.025)

  # Optional Hawkeye boost (sweep shots = near-certain spin; short/yorker = pace!)
  if (all(c("sweep_balls", "short_balls", "hawkeye_balls") %in% names(dt))) {
    hb <- as.numeric(dt$hawkeye_balls)
    has_hk <- is.finite(hb) & hb >= 20
    if (any(has_hk)) {
      sw_r <- as.numeric(dt$sweep_balls[has_hk]) / hb[has_hk]
      sh_r <- as.numeric(dt$short_balls[has_hk]) / hb[has_hk]
      hk_w <- pmin(1.0, hb[has_hk] / 60.0)
      logit_s[has_hk] <- logit_s[has_hk] + hk_w * (45.0 * (sw_r - 0.025) - 10.0 * (sh_r - 0.25))
    }
  }

  # Shrink very thin bowlers toward prior spin logit (-0.50 => ~0.38)
  shrink <- n_b / (n_b + as.numeric(min_balls))
  logit_shrunk <- shrink * logit_s + (1 - shrink) * (-0.50)
  prob <- stats::plogis(pmin(10, pmax(-10, logit_shrunk)))

  dt[, `:=`(
    spin_logit = logit_shrunk,
    spin_prob = prob,
    inferred_style = data.table::fifelse(prob >= 0.5, "spin", "pace")
  )]
  dt[, .(bowler_id, balls, spin_logit, spin_prob, inferred_style)]
}
