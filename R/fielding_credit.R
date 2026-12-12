# Zero-Sum Fielding & Wicketkeeper Credit Attribution
#
# Cricket analogue of torp / panna zero-sum Net Points: every delivery's
# above-average run value (`raa_run`), wicket value (`raa_wicket`), and
# extras/byes value is partitioned across batter, bowler, up to two fielders
# (or wicketkeeper), and a team-extra residual such that:
#
#   batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net == 0
#
# on EVERY delivery to machine precision.

#' Default Expected Byes Per Delivery by Format
#'
#' Empirical mean byes per delivery measured across Cricsheet matches
#' (T20 ~0.0069, ODI ~0.0036, Test ~0.0080; overall fallback 0.0060).
#'
#' @param format Character or NULL. Optional format (`"t20"`, `"odi"`, `"test"`).
#' @return Numeric scalar expected byes per ball.
#' @keywords internal
default_expected_byes <- function(format = NULL) {
  if (is.null(format) || !nzchar(as.character(format[1]))) return(0.006)
  switch(tolower(as.character(format[1])),
    t20  = 0.0069,
    it20 = 0.0069,
    odi  = 0.0036,
    odm  = 0.0036,
    test = 0.0080,
    mdm  = 0.0080,
    0.0060
  )
}

#' Infer Wicketkeeper Per Innings From Dismissal Records
#'
#' Identifies the fielding side's wicketkeeper for each `(match_id, innings)`
#' using three deterministic tiers:
#' 1. A non-sub fielder credited with a `stumped` dismissal in that innings
#'    (unambiguous under the Laws of Cricket).
#' 2. A known keeper (provided via `known_keepers`, or any player with a
#'    stumping elsewhere in `deliveries`) who appears as a non-sub fielder on
#'    the bowling side in that innings and did not bowl in that innings.
#' 3. A non-sub fielder with at least two `caught` dismissals in that innings
#'    who did not bowl in that innings (unique maximum catches).
#'
#' @param dt `data.table` of deliveries with `match_id`, `innings`, `bowler_id`,
#'   `is_wicket`, `wicket_kind`, `fielder1_id`, `fielder1_is_sub`.
#' @param known_keepers Optional character vector of known wicketkeeper
#'   `player_id`s.
#' @return `data.table` keyed on `(match_id, innings)` with `keeper_id`.
#' @keywords internal
infer_innings_keepers <- function(dt, known_keepers = NULL) {
  keys <- unique(dt[, .(match_id, innings)])
  if (!nrow(keys)) {
    return(data.table::data.table(
      match_id = character(), innings = integer(), keeper_id = character()
    ))
  }

  wk_lower <- tolower(trimws(as.character(dt$wicket_kind)))
  is_wkt <- !is.na(dt$is_wicket) & as.logical(dt$is_wicket)
  f1 <- as.character(dt$fielder1_id)
  f1_valid <- !is.na(f1) & nzchar(f1)
  f1_sub <- !is.na(dt$fielder1_is_sub) & as.logical(dt$fielder1_is_sub)

  # Tier 1: stumped in this innings (non-sub)
  st_idx <- which(is_wkt & wk_lower == "stumped" & f1_valid & !f1_sub)
  st_tbl <- if (length(st_idx)) {
    tmp <- data.table::data.table(
      match_id = dt$match_id[st_idx],
      innings = dt$innings[st_idx],
      keeper_id = f1[st_idx]
    )
    tmp[, .N, by = .(match_id, innings, keeper_id)][
      order(match_id, innings, -N)
    ][, .SD[1L], by = .(match_id, innings)][, .(match_id, innings, keeper_id)]
  } else {
    data.table::data.table(
      match_id = dt$match_id[0], innings = dt$innings[0], keeper_id = character()
    )
  }

  out <- merge(keys, st_tbl, by = c("match_id", "innings"), all.x = TRUE)
  if (!anyNA(out$keeper_id)) return(out[])

  # Bowlers per innings (keepers never bowl in the innings they keep)
  bowlers_inn <- unique(dt[!is.na(bowler_id) & nzchar(as.character(bowler_id)),
                           .(match_id, innings, player_id = as.character(bowler_id))])
  bowlers_inn[, bowled := TRUE]

  # Non-sub catchers in each innings
  c_idx <- which(is_wkt & wk_lower == "caught" & f1_valid & !f1_sub)
  if (!length(c_idx)) return(out[])

  catch_inn <- data.table::data.table(
    match_id = dt$match_id[c_idx],
    innings = dt$innings[c_idx],
    player_id = f1[c_idx]
  )[, .(catches = .N), by = .(match_id, innings, player_id)]
  catch_inn <- merge(catch_inn, bowlers_inn,
                     by = c("match_id", "innings", "player_id"), all.x = TRUE)
  catch_inn <- catch_inn[is.na(bowled)]
  if (!nrow(catch_inn)) return(out[])

  # Tier 2: known keeper (from stumping corpus or supplied list) with a catch
  # in an innings where they didn't bowl
  all_keepers <- unique(c(as.character(known_keepers), st_tbl$keeper_id))
  all_keepers <- all_keepers[!is.na(all_keepers) & nzchar(all_keepers)]

  missing_keys <- out[is.na(keeper_id), .(match_id, innings)]
  if (length(all_keepers) && nrow(missing_keys)) {
    t2 <- merge(catch_inn[player_id %in% all_keepers], missing_keys,
                by = c("match_id", "innings"))
    if (nrow(t2)) {
      data.table::setorder(t2, match_id, innings, -catches, player_id)
      t2 <- t2[, .SD[1L], by = .(match_id, innings)][
        , .(match_id, innings, k2 = player_id)]
      out <- merge(out, t2, by = c("match_id", "innings"), all.x = TRUE)
      out[is.na(keeper_id) & !is.na(k2), keeper_id := k2]
      out[, k2 := NULL]
    }
  }

  # Tier 3: non-bowler with >= 2 catches (strictly unique top catcher) in innings
  missing_keys <- out[is.na(keeper_id), .(match_id, innings)]
  if (nrow(missing_keys)) {
    t3 <- merge(catch_inn[catches >= 2L], missing_keys,
                by = c("match_id", "innings"))
    if (nrow(t3)) {
      data.table::setorder(t3, match_id, innings, -catches, player_id)
      t3 <- t3[, .(
        top_id = player_id[1L],
        is_unique = (.N == 1L) || (catches[1L] > catches[2L])
      ), by = .(match_id, innings)][is_unique == TRUE, .(match_id, innings, k3 = top_id)]
      if (nrow(t3)) {
        out <- merge(out, t3, by = c("match_id", "innings"), all.x = TRUE)
        out[is.na(keeper_id) & !is.na(k3), keeper_id := k3]
        out[, k3 := NULL]
      }
    }
  }

  out[]
}

#' Zero-Sum Fielding and Wicketkeeper Credit Attribution
#'
#' Partitions each delivery's above-average run value (`raa_run`), wicket value
#' (`raa_wicket`), and extras/byes cost across batter, bowler, up to two
#' fielders / wicketkeeper, and a team-extra residual with exact zero-sum
#' conservation on every delivery:
#'
#' \deqn{\text{batter\_net} + \text{bowler\_net} + \text{fielder1\_net} +
#'   \text{fielder2\_net} + \text{team\_extra\_net} = 0}
#'
#' @details
#' Dismissal credit shares (applied to the positive wicket value
#' `-raa_wicket` on wicket deliveries, with batter blame `raa_wicket`):
#' \itemize{
#'   \item `bowled`, `lbw`, `hit wicket`, `caught and bowled`: 100% bowler,
#'     0% fielder.
#'   \item `caught` (distinct fielder): `1 - catch_share` (default 82%) bowler,
#'     `catch_share` (default 18%) catcher (`fielder1_id`). If `fielder1_id`
#'     equals `bowler_id`, 100% goes to the bowler.
#'   \item `stumped`: `1 - stumping_share` (default 70%) bowler,
#'     `stumping_share` (default 30%) wicketkeeper (`fielder1_id`).
#'   \item `run out`: 0% bowler, 100% fielding credit split evenly across
#'     `fielder1_id` and `fielder2_id` (if a relay), or 100% to `fielder1_id`
#'     for a direct hit. Batter blame (`-100%`) is attributed to
#'     `player_out_id` when available, otherwise `batter_id` (recorded in
#'     `batter_credit_id`).
#'   \item Non-bowler rare dismissals (`retired hurt`, `retired out`,
#'     `retired not out`, `obstructing the field`, `handled the ball`,
#'     `hit the ball twice`): 0% bowler, fielding/team side absorbed in
#'     `team_extra_net`.
#' }
#'
#' Extras and substitute fielders:
#' \itemize{
#'   \item Substitute fielders (`fielder1_is_sub == TRUE` or
#'     `fielder2_is_sub == TRUE`): when `credit_sub_fielders = FALSE` (default),
#'     their fielding share is routed to `team_extra_net` rather than an
#'     individual player outside the playing XI.
#'   \item `byes`: compared against `exp_byes_per_ball`. When a wicketkeeper is
#'     identifiable for the innings (from stumpings, `known_keepers`, or 2+
#'     catches by a non-bowler), the keeper receives `-(byes - exp_byes_per_ball)`
#'     and `team_extra_net` receives `+(byes - exp_byes_per_ball)`. When no
#'     keeper is identifiable, team fielding absorbs the bye cost against the
#'     batting team's gain (netting to 0 in `team_extra_net`).
#'   \item `wides`: batter gets 0; bowler bears the wide cost (`-raa_run` if
#'     non-zero, else `-wides`) and `team_extra_net` receives the offsetting
#'     batting-team credit.
#'   \item `noballs`: batter and bowler split `raa_run` as normal; bowler also
#'     bears the no-ball penalty (`-noballs`) with `+noballs` to
#'     `team_extra_net`.
#'   \item `legbyes`: neutral extra (no extra debit to bowler or keeper).
#' }
#'
#' @param deliveries `data.frame` or `data.table` of ball-by-ball deliveries.
#'   Optional missing columns (e.g., `fielder2_id`, `fielder1_is_sub`,
#'   `fielder2_is_sub`, `byes`, `legbyes`, `wides`, `noballs`, `player_out_id`,
#'   `match_id`, `innings`) are safely filled with sensible defaults.
#' @param catch_share Numeric in `[0, 1]`. Fraction of wicket value credited to
#'   the catcher on a `caught` dismissal. Default `0.18` (82% bowler / 18%
#'   catcher).
#' @param stumping_share Numeric in `[0, 1]`. Fraction of wicket value credited
#'   to the wicketkeeper on a `stumped` dismissal. Default `0.30` (70% bowler /
#'   30% keeper).
#' @param exp_byes_per_ball Numeric or `NULL`. Expected byes per delivery used
#'   to benchmark wicketkeeper bye blame. When `NULL`, uses
#'   [default_expected_byes()] for `format` (or `0.006`).
#' @param format Optional character format (`"t20"`, `"odi"`, `"test"`) used
#'   only when `exp_byes_per_ball = NULL`.
#' @param known_keepers Optional character vector of known wicketkeeper
#'   `player_id`s to assist innings keeper identification.
#' @param credit_sub_fielders Logical. If `FALSE` (default), fielding credit for
#'   substitute fielders (`fielder*_is_sub == TRUE`) is routed to
#'   `team_extra_net`. If `TRUE`, credited to `fielder*_id` when non-NA.
#' @param verify_conservation Logical. If `TRUE` (default), asserts that
#'   `|batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net| < 1e-12`
#'   on every delivery.
#'
#' @return A `data.table` containing all columns of `deliveries` plus:
#'   `batter_credit_id`, `fielder1_credit_id`, `fielder2_credit_id`,
#'   `keeper_id`, `batter_net`, `bowler_net`, `fielder1_net`, `fielder2_net`,
#'   and `team_extra_net`.
#'
#' @examples
#' d <- data.frame(
#'   match_id = "m1", innings = 1L,
#'   batter_id = "bat1", bowler_id = "bowl1", player_out_id = "bat1",
#'   is_wicket = TRUE, wicket_kind = "caught",
#'   fielder1_id = "fld1", fielder2_id = NA_character_,
#'   fielder1_is_sub = FALSE,
#'   byes = 0L, legbyes = 0L, wides = 0L, noballs = 0L,
#'   raa_run = -1.2, raa_wicket = -8.6,
#'   stringsAsFactors = FALSE
#' )
#' res <- assign_fielding_credit(d)
#' res[, .(batter_net, bowler_net, fielder1_net, fielder2_net, team_extra_net)]
#'
#' @export
assign_fielding_credit <- function(deliveries,
                                   catch_share = 0.18,
                                   stumping_share = 0.30,
                                   exp_byes_per_ball = NULL,
                                   format = NULL,
                                   known_keepers = NULL,
                                   credit_sub_fielders = FALSE,
                                   verify_conservation = TRUE) {
  stopifnot(
    is.data.frame(deliveries),
    is.numeric(catch_share), length(catch_share) == 1L,
    is.finite(catch_share), catch_share >= 0, catch_share <= 1,
    is.numeric(stumping_share), length(stumping_share) == 1L,
    is.finite(stumping_share), stumping_share >= 0, stumping_share <= 1
  )

  if (is.null(exp_byes_per_ball)) {
    exp_byes_per_ball <- default_expected_byes(format)
  }
  stopifnot(is.numeric(exp_byes_per_ball), length(exp_byes_per_ball) == 1L,
            is.finite(exp_byes_per_ball), exp_byes_per_ball >= 0)

  dt <- data.table::copy(data.table::as.data.table(deliveries))
  n <- nrow(dt)

  if (n == 0L) {
    dt[, `:=`(
      batter_credit_id = character(),
      fielder1_credit_id = character(),
      fielder2_credit_id = character(),
      keeper_id = character(),
      batter_net = numeric(),
      bowler_net = numeric(),
      fielder1_net = numeric(),
      fielder2_net = numeric(),
      team_extra_net = numeric()
    )]
    return(dt[])
  }

  # Safe column extractors
  get_chr <- function(col) {
    if (col %in% names(dt)) as.character(dt[[col]]) else rep(NA_character_, n)
  }
  get_num <- function(col) {
    if (col %in% names(dt)) {
      v <- as.numeric(dt[[col]])
      v[is.na(v)] <- 0
      v
    } else {
      rep(0, n)
    }
  }
  get_lgl <- function(col) {
    if (col %in% names(dt)) {
      v <- as.logical(dt[[col]])
      v[is.na(v)] <- FALSE
      v
    } else {
      rep(FALSE, n)
    }
  }

  match_id <- if ("match_id" %in% names(dt)) as.character(dt$match_id) else rep("m1", n)
  innings <- if ("innings" %in% names(dt)) {
    as.integer(dt$innings)
  } else if ("innings_number" %in% names(dt)) {
    as.integer(dt$innings_number)
  } else {
    rep(1L, n)
  }

  batter_id <- get_chr("batter_id")
  bowler_id <- get_chr("bowler_id")
  player_out_id <- get_chr("player_out_id")
  wicket_kind <- tolower(trimws(get_chr("wicket_kind")))
  wicket_kind[is.na(wicket_kind)] <- ""

  is_wicket <- if ("is_wicket" %in% names(dt)) {
    v <- as.logical(dt$is_wicket)
    v[is.na(v)] <- FALSE
    v
  } else {
    nzchar(wicket_kind)
  }

  f1_id <- get_chr("fielder1_id")
  f2_id <- get_chr("fielder2_id")
  f1_id[!nzchar(f1_id)] <- NA_character_
  f2_id[!nzchar(f2_id)] <- NA_character_

  f1_sub <- get_lgl("fielder1_is_sub")
  f2_sub <- get_lgl("fielder2_is_sub")

  wides <- get_num("wides")
  noballs <- get_num("noballs")
  byes <- get_num("byes")
  # legbyes read for validation / completeness; neutral extra
  legbyes <- get_num("legbyes")
  invisible(legbyes)

  raa_run <- get_num("raa_run")
  raa_wicket <- get_num("raa_wicket")

  # Infer innings wicketkeeper
  k_input <- data.table::data.table(
    match_id = match_id,
    innings = innings,
    bowler_id = bowler_id,
    is_wicket = is_wicket,
    wicket_kind = wicket_kind,
    fielder1_id = f1_id,
    fielder1_is_sub = f1_sub
  )
  keepers <- infer_innings_keepers(k_input, known_keepers = known_keepers)
  k_lookup <- data.table::data.table(match_id = match_id, innings = innings, .row_i = seq_len(n))
  k_lookup <- merge(k_lookup, keepers, by = c("match_id", "innings"), all.x = TRUE, sort = FALSE)
  data.table::setorder(k_lookup, .row_i)
  keeper_id <- k_lookup$keeper_id

  # Initialise zero-sum accumulators
  batter_net <- numeric(n)
  bowler_net <- numeric(n)
  fielder1_net <- numeric(n)
  fielder2_net <- numeric(n)
  team_extra_net <- numeric(n)

  # Credit IDs
  is_runout <- is_wicket & wicket_kind == "run out"
  batter_credit_id <- batter_id
  ro_out_ok <- is_runout & !is.na(player_out_id) & nzchar(player_out_id)
  batter_credit_id[ro_out_ok] <- player_out_id[ro_out_ok]

  f1_credit_id <- rep(NA_character_, n)
  f2_credit_id <- rep(NA_character_, n)

  # -------------------------------------------------------------------------
  # Layer 1: Run value (raa_run) + wide / no-ball extras
  # -------------------------------------------------------------------------
  is_wide <- wides > 0
  is_noball <- noballs > 0

  # Normal balls (and no-balls, where batter faces the delivery):
  # batter gets +raa_run, bowler gets -raa_run
  non_wide <- !is_wide
  batter_net[non_wide] <- batter_net[non_wide] + raa_run[non_wide]
  bowler_net[non_wide] <- bowler_net[non_wide] - raa_run[non_wide]

  # Wides: batter gets 0; bowler bears wide cost, batting team receives credit
  if (any(is_wide)) {
    wide_val <- ifelse(raa_run[is_wide] != 0, raa_run[is_wide], wides[is_wide])
    bowler_net[is_wide] <- bowler_net[is_wide] - wide_val
    team_extra_net[is_wide] <- team_extra_net[is_wide] + wide_val
  }

  # No-ball extra penalty run(s): bowler fault, credited to batting team
  if (any(is_noball)) {
    nb_pen <- noballs[is_noball]
    bowler_net[is_noball] <- bowler_net[is_noball] - nb_pen
    team_extra_net[is_noball] <- team_extra_net[is_noball] + nb_pen
  }

  # -------------------------------------------------------------------------
  # Layer 2: Wicket value (raa_wicket)
  # -------------------------------------------------------------------------
  # Non-wicket deliveries: batter survival vs bowler
  no_wkt <- !is_wicket
  batter_net[no_wkt] <- batter_net[no_wkt] + raa_wicket[no_wkt]
  bowler_net[no_wkt] <- bowler_net[no_wkt] - raa_wicket[no_wkt]

  # Wicket deliveries: batter gets raa_wicket (typically negative),
  # fielding/bowling side splits w_gain = -raa_wicket
  if (any(is_wicket)) {
    w_idx <- which(is_wicket)
    w_val <- raa_wicket[w_idx]
    w_gain <- -w_val
    wk <- wicket_kind[w_idx]

    batter_net[w_idx] <- batter_net[w_idx] + w_val

    f1_w <- f1_id[w_idx]
    f2_w <- f2_id[w_idx]
    bwl_w <- bowler_id[w_idx]
    f1_is_sub_w <- f1_sub[w_idx] & !credit_sub_fielders
    f2_is_sub_w <- f2_sub[w_idx] & !credit_sub_fielders

    has_f1 <- !is.na(f1_w)
    has_f2 <- !is.na(f2_w) & (is.na(f1_w) | f2_w != f1_w)

    # 100% bowler kinds
    pure_bowler <- wk %in% c("bowled", "lbw", "hit wicket", "caught and bowled")
    # Caught where fielder1 == bowler_id is effectively caught and bowled
    caught_self <- (wk == "caught") & has_f1 & !is.na(bwl_w) & (f1_w == bwl_w)
    full_bwl <- pure_bowler | caught_self
    if (any(full_bwl)) {
      ii <- w_idx[full_bwl]
      bowler_net[ii] <- bowler_net[ii] + w_gain[full_bwl]
    }

    # Caught (distinct fielder): (1 - catch_share) bowler / catch_share catcher
    is_caught <- (wk == "caught") & !caught_self
    if (any(is_caught)) {
      ii <- w_idx[is_caught]
      wg <- w_gain[is_caught]
      bowler_net[ii] <- bowler_net[ii] + (1 - catch_share) * wg

      cred_f1 <- has_f1[is_caught] & !f1_is_sub_w[is_caught]
      if (any(cred_f1)) {
        ii_f <- ii[cred_f1]
        fielder1_net[ii_f] <- fielder1_net[ii_f] + catch_share * wg[cred_f1]
        f1_credit_id[ii_f] <- f1_id[ii_f]
      }
      if (any(!cred_f1)) {
        ii_t <- ii[!cred_f1]
        team_extra_net[ii_t] <- team_extra_net[ii_t] + catch_share * wg[!cred_f1]
      }
    }

    # Stumped: (1 - stumping_share) bowler / stumping_share wicketkeeper
    is_stumped <- (wk == "stumped")
    if (any(is_stumped)) {
      ii <- w_idx[is_stumped]
      wg <- w_gain[is_stumped]
      bowler_net[ii] <- bowler_net[ii] + (1 - stumping_share) * wg

      cred_f1 <- has_f1[is_stumped] & !f1_is_sub_w[is_stumped]
      if (any(cred_f1)) {
        ii_f <- ii[cred_f1]
        fielder1_net[ii_f] <- fielder1_net[ii_f] + stumping_share * wg[cred_f1]
        f1_credit_id[ii_f] <- f1_id[ii_f]
      }
      if (any(!cred_f1)) {
        ii_t <- ii[!cred_f1]
        team_extra_net[ii_t] <- team_extra_net[ii_t] + stumping_share * wg[!cred_f1]
      }
    }

    # Run out: 0% bowler, 100% fielding (split 50/50 on relay, 100% direct)
    is_ro <- (wk == "run out")
    if (any(is_ro)) {
      ii <- w_idx[is_ro]
      wg <- w_gain[is_ro]
      hf1 <- has_f1[is_ro]
      hf2 <- has_f2[is_ro]
      sf1 <- f1_is_sub_w[is_ro]
      sf2 <- f2_is_sub_w[is_ro]

      # Relay (two distinct fielders)
      relay <- hf1 & hf2
      if (any(relay)) {
        ir <- ii[relay]
        wgr <- 0.5 * wg[relay]
        c1 <- !sf1[relay]
        c2 <- !sf2[relay]

        if (any(c1)) {
          fielder1_net[ir[c1]] <- fielder1_net[ir[c1]] + wgr[c1]
          f1_credit_id[ir[c1]] <- f1_id[ir[c1]]
        }
        if (any(!c1)) {
          team_extra_net[ir[!c1]] <- team_extra_net[ir[!c1]] + wgr[!c1]
        }
        if (any(c2)) {
          fielder2_net[ir[c2]] <- fielder2_net[ir[c2]] + wgr[c2]
          f2_credit_id[ir[c2]] <- f2_id[ir[c2]]
        }
        if (any(!c2)) {
          team_extra_net[ir[!c2]] <- team_extra_net[ir[!c2]] + wgr[!c2]
        }
      }

      # Single fielder1 (direct hit)
      only1 <- hf1 & !hf2
      if (any(only1)) {
        i1 <- ii[only1]
        wg1 <- wg[only1]
        c1 <- !sf1[only1]
        if (any(c1)) {
          fielder1_net[i1[c1]] <- fielder1_net[i1[c1]] + wg1[c1]
          f1_credit_id[i1[c1]] <- f1_id[i1[c1]]
        }
        if (any(!c1)) {
          team_extra_net[i1[!c1]] <- team_extra_net[i1[!c1]] + wg1[!c1]
        }
      }

      # Rare: only fielder2 populated
      only2 <- !hf1 & hf2
      if (any(only2)) {
        i2 <- ii[only2]
        wg2 <- wg[only2]
        c2 <- !sf2[only2]
        if (any(c2)) {
          fielder2_net[i2[c2]] <- fielder2_net[i2[c2]] + wg2[c2]
          f2_credit_id[i2[c2]] <- f2_id[i2[c2]]
        }
        if (any(!c2)) {
          team_extra_net[i2[!c2]] <- team_extra_net[i2[!c2]] + wg2[!c2]
        }
      }

      # Neither fielder recorded -> team fielding
      none_f <- !hf1 & !hf2
      if (any(none_f)) {
        team_extra_net[ii[none_f]] <- team_extra_net[ii[none_f]] + wg[none_f]
      }
    }

    # Other rare dismissals (retired hurt/out/not out, obstructing, etc.):
    # 0% bowler, absorbed by team_extra_net
    other_wkt <- !(full_bwl | is_caught | is_stumped | is_ro)
    if (any(other_wkt)) {
      team_extra_net[w_idx[other_wkt]] <- team_extra_net[w_idx[other_wkt]] + w_gain[other_wkt]
    }
  }

  # -------------------------------------------------------------------------
  # Layer 3: Byes vs expected byes per ball (wicketkeeper blame)
  # -------------------------------------------------------------------------
  has_keeper <- !is.na(keeper_id)
  if (any(has_keeper)) {
    ki <- which(has_keeper)
    bye_diff <- byes[ki] - exp_byes_per_ball
    k_cred <- -bye_diff
    kid <- keeper_id[ki]

    # Batting team gains +bye_diff via team_extra_net; keeper gets -bye_diff
    f1_cur <- f1_credit_id[ki]
    f2_cur <- f2_credit_id[ki]

    slot_f1_free <- is.na(f1_cur)
    slot_f1_same <- !slot_f1_free & (f1_cur == kid)
    use_f1 <- slot_f1_free | slot_f1_same

    rem <- !use_f1
    slot_f2_free <- rem & is.na(f2_cur)
    slot_f2_same <- rem & !is.na(f2_cur) & (f2_cur == kid)
    use_f2 <- slot_f2_free | slot_f2_same

    if (any(use_f1)) {
      idx1 <- ki[use_f1]
      f1_credit_id[idx1] <- kid[use_f1]
      fielder1_net[idx1] <- fielder1_net[idx1] + k_cred[use_f1]
      team_extra_net[idx1] <- team_extra_net[idx1] + bye_diff[use_f1]
    }
    if (any(use_f2)) {
      idx2 <- ki[use_f2]
      f2_credit_id[idx2] <- kid[use_f2]
      fielder2_net[idx2] <- fielder2_net[idx2] + k_cred[use_f2]
      team_extra_net[idx2] <- team_extra_net[idx2] + bye_diff[use_f2]
    }
    # If both fielder1 and fielder2 are occupied by two distinct non-keepers
    # (relay run-out), +bye_diff and -bye_diff cancel in team_extra_net.
  }

  # -------------------------------------------------------------------------
  # Verify exact zero-sum conservation
  # -------------------------------------------------------------------------
  if (isTRUE(verify_conservation)) {
    max_err <- max(abs(batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net))
    if (!is.finite(max_err) || max_err >= 1e-12) {
      cli::cli_abort(
        "Zero-sum conservation violated in assign_fielding_credit(): max residual = {max_err}."
      )
    }
  }

  dt[, `:=`(
    batter_credit_id = batter_credit_id,
    fielder1_credit_id = f1_credit_id,
    fielder2_credit_id = f2_credit_id,
    keeper_id = keeper_id,
    batter_net = batter_net,
    bowler_net = bowler_net,
    fielder1_net = fielder1_net,
    fielder2_net = fielder2_net,
    team_extra_net = team_extra_net
  )]

  dt[]
}
