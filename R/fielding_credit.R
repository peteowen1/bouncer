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

# Internal fast vector helper: infer innings wicketkeeper using only wicket rows
.infer_innings_keepers_vecs <- function(match_id, innings, bowler_id,
                                        w_idx, wk_w, f1_w, f1_sub_w,
                                        known_keepers = NULL) {
  empty_res <- data.table::data.table(
    match_id = character(), innings = integer(), keeper_id = character()
  )
  if (!length(w_idx)) return(empty_res)

  f1_valid_w <- !is.na(f1_w) & nzchar(f1_w) & !f1_sub_w

  # Tier 1: stumped in this innings (non-sub)
  st_pos <- which(wk_w == "stumped" & f1_valid_w)
  st_tbl <- if (length(st_pos)) {
    si <- w_idx[st_pos]
    tmp <- data.table::setDT(list(
      match_id = match_id[si],
      innings = innings[si],
      keeper_id = f1_w[st_pos]
    ))
    tmp <- tmp[, .N, by = .(match_id, innings, keeper_id)]
    data.table::setorder(tmp, match_id, innings, -N, keeper_id)
    tmp[!duplicated(tmp, by = c("match_id", "innings")), .(match_id, innings, keeper_id)]
  } else {
    empty_res
  }

  # Non-sub catchers in each innings
  c_pos <- which(wk_w == "caught" & f1_valid_w)
  if (!length(c_pos)) return(st_tbl[])

  ci <- w_idx[c_pos]
  catch_inn <- data.table::setDT(list(
    match_id = match_id[ci],
    innings = innings[ci],
    player_id = f1_w[c_pos]
  ))[, .(catches = .N), by = .(match_id, innings, player_id)]

  # Drop innings already resolved by Tier 1 before scanning bowlers
  if (nrow(st_tbl)) {
    catch_inn <- catch_inn[!st_tbl, on = .(match_id, innings)]
    if (!nrow(catch_inn)) return(st_tbl[])
  }

  # Bowlers per innings (keepers never bowl in the innings they keep)
  bwl_dt <- data.table::setDT(list(
    match_id = match_id,
    innings = innings,
    player_id = bowler_id
  ))
  bowlers_inn <- unique(bwl_dt)[!is.na(player_id) & nzchar(player_id)]
  catch_inn <- catch_inn[!bowlers_inn, on = .(match_id, innings, player_id)]
  if (!nrow(catch_inn)) return(st_tbl[])

  res_list <- list(st_tbl)

  # Tier 2: known keeper (from stumping corpus or supplied list) with a catch
  # in an innings where they didn't bowl
  all_keepers <- unique(c(as.character(known_keepers), st_tbl$keeper_id))
  all_keepers <- all_keepers[!is.na(all_keepers) & nzchar(all_keepers)]

  if (length(all_keepers)) {
    t2 <- catch_inn[!is.na(data.table::chmatch(player_id, all_keepers))]
    if (nrow(t2)) {
      data.table::setorder(t2, match_id, innings, -catches, player_id)
      t2 <- t2[!duplicated(t2, by = c("match_id", "innings")),
               .(match_id, innings, keeper_id = player_id)]
      res_list[[length(res_list) + 1L]] <- t2
      catch_inn <- catch_inn[!t2, on = .(match_id, innings)]
    }
  }

  # Tier 3: non-bowler with >= 2 catches (strictly unique top catcher) in innings
  if (nrow(catch_inn)) {
    t3 <- catch_inn[catches >= 2L]
    if (nrow(t3)) {
      data.table::setorder(t3, match_id, innings, -catches, player_id)
      t3 <- t3[, .(
        top_id = player_id[1L],
        is_unique = (.N == 1L) || (catches[1L] > catches[2L])
      ), by = .(match_id, innings)][is_unique == TRUE, .(match_id, innings, keeper_id = top_id)]
      if (nrow(t3)) {
        res_list[[length(res_list) + 1L]] <- t3
      }
    }
  }

  data.table::rbindlist(res_list, use.names = TRUE)[]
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

  is_wkt <- !is.na(dt$is_wicket) & as.logical(dt$is_wicket)
  w_idx <- which(is_wkt)
  wk_w <- if (length(w_idx)) {
    v <- tolower(trimws(as.character(dt$wicket_kind[w_idx])))
    if (anyNA(v)) v[is.na(v)] <- ""
    v
  } else {
    character()
  }
  f1_w <- if (length(w_idx)) {
    v <- as.character(dt$fielder1_id[w_idx])
    v[!is.na(v) & !nzchar(v)] <- NA_character_
    v
  } else {
    character()
  }
  f1_sub_w <- if (length(w_idx)) {
    v <- as.logical(dt$fielder1_is_sub[w_idx])
    if (anyNA(v)) v[is.na(v)] <- FALSE
    v
  } else {
    logical()
  }

  bwl_vec <- if (is.character(dt$bowler_id)) dt$bowler_id else as.character(dt$bowler_id)
  resolved <- .infer_innings_keepers_vecs(
    match_id = dt$match_id,
    innings = dt$innings,
    bowler_id = bwl_vec,
    w_idx = w_idx,
    wk_w = wk_w,
    f1_w = f1_w,
    f1_sub_w = f1_sub_w,
    known_keepers = known_keepers
  )

  keys[, keeper_id := NA_character_]
  if (nrow(resolved)) {
    keys[resolved, on = .(match_id, innings), keeper_id := i.keeper_id]
  }
  keys[]
}

# Strictly OOS-calibrated (2024-2026, Hessian-scaled xwkt) fallback white-ball
# Free-Hit EV shifts per format, used only on eligible dated white-ball no-balls
# when neither explicit counterfactual columns nor a paired next-ball free hit
# with distinct FH expectations is available.
.FREE_HIT_DEFAULT_DELTA <- list(
  t20  = c(delta_xruns = 0.499, delta_xwkt = 0.04543),
  it20 = c(delta_xruns = 0.499, delta_xwkt = 0.04543),
  odi  = c(delta_xruns = 0.974, delta_xwkt = 0.02617),
  odm  = c(delta_xruns = 0.974, delta_xwkt = 0.02617)
)

#' Compute Causal Free-Hit Expected-Value Penalty on White-Ball No-Balls
#'
#' Resolves the causal Free-Hit EV jump
#' \deqn{\text{FH\_EV} = (\text{xruns\_fh} - \text{xruns\_normal}) +
#'   \lambda \cdot (\text{xwkt\_normal} - \text{xwkt\_fh})}
#' incurred by the bowler on eligible white-ball no-ball deliveries
#' (`noballs > 0`, white-ball format `T20`/`IT20`/`ODI`/`ODM`, and
#' `match_date >= 2007-10-01` when `match_date` is present).
#'
#' Priority order on eligible no-ball rows:
#' \enumerate{
#'   \item Explicit `free_hit_ev` column if present and finite.
#'   \item Exact counterfactual columns (`xruns_fh`/`xruns_normal` +
#'     `xwkt_fh`/`xwkt_normal`, or `exp_runs_*` + `exp_wkt_*`/`exp_wicket_*`).
#'   \item Causal pairing with the triggered legal free-hit delivery in the same
#'     `(match_id, innings)` (skipping intervening wides) when model
#'     expectations (`xruns_geo`/`xwkt_geo` or `exp_runs`/`exp_wicket`) and
#'     `is_free_hit` are present alongside `match_date` and white-ball format.
#'   \item OOS-calibrated format fallback (`delta_xruns + lambda * delta_xwkt`)
#'     for remaining dated white-ball no-balls (e.g. last ball of innings,
#'     chained `NB -> NB`, or callers without counterfactual/FH columns).
#' }
#'
#' @param dt `data.frame` or `data.table` of deliveries (read-only).
#' @param format Optional character format (`"t20"`, `"odi"`, `"test"`).
#' @param lambda_vec Optional numeric vector (length 1 or `nrow(dt)`) of
#'   per-ball wicket run values `lambda`.
#' @param law_start_date Earliest date on which ICC white-ball free-hit rules
#'   apply (default `"2007-10-01"`).
#' @return Numeric vector of length `nrow(dt)` (`>= 0`, `0` on non-no-balls,
#'   Test/MDM, and pre-law deliveries).
#' @keywords internal
.compute_noball_free_hit_ev <- function(dt,
                                        format = NULL,
                                        lambda_vec = NULL,
                                        law_start_date = .FREE_HIT_LAW_START_DATE) {
  n <- nrow(dt)
  out <- numeric(n)
  if (n == 0L) return(out)
  nms <- names(dt)
  if (!("noballs" %in% nms)) return(out)

  nb <- as.numeric(dt$noballs)
  nb[!is.finite(nb)] <- 0.0
  w_nb <- which(nb > 0.0)
  if (!length(w_nb)) return(out)

  fmt_low <- NULL
  if (!is.null(format) && nzchar(as.character(format[1L]))) {
    fmt_low <- tolower(trimws(as.character(format[1L])))
    if (!(fmt_low %in% .FREE_HIT_WHITE_BALL_TYPES)) return(out)
  }

  has_mt <- "match_type" %in% nms
  if (has_mt) {
    mt_nb <- tolower(trimws(as.character(dt$match_type[w_nb])))
    fmt_ok <- !is.na(mt_nb) & (mt_nb %in% .FREE_HIT_WHITE_BALL_TYPES)
  } else {
    fmt_ok <- rep(TRUE, length(w_nb))
  }

  has_date <- "match_date" %in% nms
  if (has_date && !is.null(law_start_date)) {
    md_nb <- as.Date(dt$match_date[w_nb])
    date_ok <- !is.na(md_nb) & (md_nb >= as.Date(law_start_date))
  } else {
    date_ok <- rep(TRUE, length(w_nb))
  }

  elig <- w_nb[fmt_ok & date_ok]
  if (!length(elig)) return(out)

  if (!is.null(lambda_vec)) {
    lam <- as.numeric(lambda_vec)
    if (length(lam) == 1L) lam <- rep(lam, n)
    lam[!is.finite(lam) | lam < 0.0] <- 0.0
  } else if (!is.null(fmt_low)) {
    lam <- rep(if (fmt_low %in% c("t20", "it20")) 10.5 else 18.0, n)
  } else if (has_mt) {
    mt_all <- tolower(trimws(as.character(dt$match_type)))
    lam <- ifelse(mt_all %in% c("t20", "it20"), 10.5,
                  ifelse(mt_all %in% c("odi", "odm"), 18.0, 0.0))
  } else {
    lam <- numeric(n)
  }

  filled <- rep(FALSE, length(elig))

  # Priority 1: explicit precomputed free_hit_ev column
  if ("free_hit_ev" %in% nms) {
    v <- as.numeric(dt$free_hit_ev[elig])
    ok <- is.finite(v)
    if (any(ok)) {
      out[elig[ok]] <- pmax(0.0, v[ok])
      filled[ok] <- TRUE
    }
  }

  # Priority 2: explicit counterfactual expectations on the no-ball row
  if (!all(filled)) {
    xr_fh_col <- if ("xruns_fh" %in% nms) "xruns_fh" else if ("exp_runs_fh" %in% nms) "exp_runs_fh" else NULL
    xr_nm_col <- if ("xruns_normal" %in% nms) "xruns_normal" else if ("exp_runs_normal" %in% nms) "exp_runs_normal" else NULL
    xw_fh_col <- if ("xwkt_fh" %in% nms) "xwkt_fh" else if ("exp_wkt_fh" %in% nms) "exp_wkt_fh" else if ("exp_wicket_fh" %in% nms) "exp_wicket_fh" else NULL
    xw_nm_col <- if ("xwkt_normal" %in% nms) "xwkt_normal" else if ("exp_wkt_normal" %in% nms) "exp_wkt_normal" else if ("exp_wicket_normal" %in% nms) "exp_wicket_normal" else NULL

    if (!is.null(xr_fh_col) && !is.null(xr_nm_col) && !is.null(xw_fh_col) && !is.null(xw_nm_col)) {
      rem_pos <- which(!filled)
      idx <- elig[rem_pos]
      ev <- (as.numeric(dt[[xr_fh_col]][idx]) - as.numeric(dt[[xr_nm_col]][idx])) +
        lam[idx] * (as.numeric(dt[[xw_nm_col]][idx]) - as.numeric(dt[[xw_fh_col]][idx]))
      ok <- is.finite(ev)
      if (any(ok)) {
        out[idx[ok]] <- pmax(0.0, ev[ok])
        filled[rem_pos[ok]] <- TRUE
      }
    }
  }

  if (all(filled)) return(out)

  # Priorities 3 & 4 require known white-ball format AND match_date so legacy
  # undated/format-less frames keep exact backwards-compatible 0 FH EV.
  if (!((!is.null(fmt_low) || has_mt) && has_date)) {
    return(out)
  }

  # Priority 3: causal next-ball free-hit pairing within (match_id, innings)
  xr_col <- if ("xruns_geo" %in% nms) "xruns_geo" else if ("exp_runs" %in% nms) "exp_runs" else if ("exp_runs_agnostic" %in% nms) "exp_runs_agnostic" else NULL
  xw_col <- if ("xwkt_geo" %in% nms) "xwkt_geo" else if ("exp_wicket" %in% nms) "exp_wicket" else if ("exp_wkt_agnostic" %in% nms) "exp_wkt_agnostic" else if ("exp_wicket_agnostic" %in% nms) "exp_wicket_agnostic" else NULL
  fh_col <- if ("is_free_hit" %in% nms) "is_free_hit" else if ("is_free_hit_int" %in% nms) "is_free_hit_int" else NULL
  inn_col <- if ("innings" %in% nms) "innings" else if ("innings_number" %in% nms) "innings_number" else NULL
  ov_col <- if ("over" %in% nms) "over" else if ("over_number" %in% nms) "over_number" else NULL
  bl_col <- if ("ball" %in% nms) "ball" else if ("ball_number" %in% nms) "ball_number" else NULL

  if (!is.null(xr_col) && !is.null(xw_col) && !is.null(fh_col) &&
      ("match_id" %in% nms) && !is.null(inn_col) && !is.null(ov_col) && !is.null(bl_col)) {
    fh_vec <- as.logical(dt[[fh_col]])
    fh_vec[is.na(fh_vec)] <- FALSE
    if (any(fh_vec)) {
      mid_v <- as.character(dt$match_id)
      inn_v <- as.integer(dt[[inn_col]])
      ov_v  <- as.integer(dt[[ov_col]])
      bl_v  <- as.integer(dt[[bl_col]])
      tie_v <- if ("delivery_id" %in% nms) as.character(dt$delivery_id) else seq_len(n)
      ord <- order(mid_v, inn_v, ov_v, bl_v, tie_v, seq_len(n))

      mid_o <- mid_v[ord]
      inn_o <- inn_v[ord]
      fh_o  <- fh_vec[ord]
      xr_o  <- as.numeric(dt[[xr_col]][ord])
      xw_o  <- as.numeric(dt[[xw_col]][ord])
      wd_o  <- if ("wides" %in% nms) {
        wv <- as.numeric(dt$wides[ord]); wv[!is.finite(wv)] <- 0.0; wv
      } else {
        numeric(n)
      }
      wkt_o <- if ("is_wicket" %in% nms) {
        kv <- as.logical(dt$is_wicket[ord]); kv[is.na(kv)] <- FALSE; kv
      } else {
        logical(n)
      }

      inv_ord <- integer(n)
      inv_ord[ord] <- seq_len(n)

      rem_pos <- which(!filled)
      for (k in rem_pos) {
        i <- elig[k]
        pos <- inv_ord[i]
        if (fh_o[pos] || wkt_o[pos]) next
        nxt <- pos + 1L
        while (nxt <= n && mid_o[nxt] == mid_o[pos] && inn_o[nxt] == inn_o[pos] && wd_o[nxt] > 0.0) {
          nxt <- nxt + 1L
        }
        if (nxt <= n && mid_o[nxt] == mid_o[pos] && inn_o[nxt] == inn_o[pos] &&
            fh_o[nxt] && wd_o[nxt] == 0.0) {
          ev <- (xr_o[nxt] - xr_o[pos]) + lam[i] * (xw_o[pos] - xw_o[nxt])
          if (is.finite(ev) && ev > 1e-6) {
            out[i] <- ev
            filled[k] <- TRUE
          }
        }
      }
    }
  }

  # Priority 4: OOS-calibrated format fallback for remaining eligible dated no-balls
  if (!all(filled)) {
    rem_pos <- which(!filled)
    idx <- elig[rem_pos]
    fmt_each <- if (!is.null(fmt_low)) {
      rep(fmt_low, length(idx))
    } else {
      tolower(trimws(as.character(dt$match_type[idx])))
    }
    for (f_key in intersect(unique(fmt_each), names(.FREE_HIT_DEFAULT_DELTA))) {
      sub_k <- which(fmt_each == f_key)
      ii <- idx[sub_k]
      defs <- .FREE_HIT_DEFAULT_DELTA[[f_key]]
      out[ii] <- pmax(0.0, defs[["delta_xruns"]] + lam[ii] * defs[["delta_xwkt"]])
    }
  }

  out
}

# Internal lean core: computes zero-sum component vectors without copying input tables
# and runs string normalization / dismissal splits ONLY on wicket rows (~4%).
.compute_fielding_credit_core <- function(dt,
                                          catch_share = 0.18,
                                          stumping_share = 0.30,
                                          exp_byes_per_ball = 0.006,
                                          known_keepers = NULL,
                                          credit_sub_fielders = FALSE,
                                          verify_conservation = TRUE,
                                          raa_run_override = NULL,
                                          raa_wicket_override = NULL,
                                          free_hit_ev_override = NULL) {
  n <- nrow(dt)
  nms <- names(dt)

  get_chr <- function(col) {
    if (col %in% nms) {
      v <- dt[[col]]
      if (is.character(v)) v else as.character(v)
    } else {
      rep(NA_character_, n)
    }
  }
  get_num <- function(col) {
    if (col %in% nms) {
      v <- dt[[col]]
      if (!is.double(v)) v <- as.numeric(v)
      if (anyNA(v)) v[is.na(v)] <- 0
      v
    } else {
      numeric(n)
    }
  }

  match_id <- if ("match_id" %in% nms) {
    v <- dt$match_id
    if (is.character(v)) v else as.character(v)
  } else {
    rep("m1", n)
  }
  innings <- if ("innings" %in% nms) {
    v <- dt$innings
    if (is.integer(v)) v else as.integer(v)
  } else if ("innings_number" %in% nms) {
    v <- dt$innings_number
    if (is.integer(v)) v else as.integer(v)
  } else {
    rep(1L, n)
  }

  batter_id <- get_chr("batter_id")
  bowler_id <- get_chr("bowler_id")

  # Identify wicket rows FIRST so tolower(trimws(wicket_kind)) & fielder slicing
  # run ONLY on the ~4% wicket subset instead of 100% of deliveries.
  if ("is_wicket" %in% nms) {
    iw <- dt$is_wicket
    is_wicket <- if (is.logical(iw)) iw else as.logical(iw)
    if (anyNA(is_wicket)) is_wicket[is.na(is_wicket)] <- FALSE
    w_idx <- which(is_wicket)
    wk_w <- if (length(w_idx) && "wicket_kind" %in% nms) {
      v <- tolower(trimws(as.character(dt$wicket_kind[w_idx])))
      if (anyNA(v)) v[is.na(v)] <- ""
      v
    } else {
      rep("", length(w_idx))
    }
  } else {
    raw_wk <- if ("wicket_kind" %in% nms) as.character(dt$wicket_kind) else rep(NA_character_, n)
    cand <- which(!is.na(raw_wk) & nzchar(raw_wk))
    if (length(cand)) {
      wk_c <- tolower(trimws(raw_wk[cand]))
      ok_c <- nzchar(wk_c)
      w_idx <- cand[ok_c]
      wk_w <- wk_c[ok_c]
    } else {
      w_idx <- integer()
      wk_w <- character()
    }
  }

  # Extract fielder / player_out / sub columns ONLY on wicket rows (~4%)
  n_w <- length(w_idx)
  if (n_w) {
    f1_w <- if ("fielder1_id" %in% nms) as.character(dt$fielder1_id[w_idx]) else rep(NA_character_, n_w)
    f2_w <- if ("fielder2_id" %in% nms) as.character(dt$fielder2_id[w_idx]) else rep(NA_character_, n_w)
    f1_w[!is.na(f1_w) & !nzchar(f1_w)] <- NA_character_
    f2_w[!is.na(f2_w) & !nzchar(f2_w)] <- NA_character_

    f1_sub_w <- if ("fielder1_is_sub" %in% nms) {
      v <- as.logical(dt$fielder1_is_sub[w_idx])
      if (anyNA(v)) v[is.na(v)] <- FALSE
      v
    } else {
      logical(n_w)
    }
    f2_sub_w <- if ("fielder2_is_sub" %in% nms) {
      v <- as.logical(dt$fielder2_is_sub[w_idx])
      if (anyNA(v)) v[is.na(v)] <- FALSE
      v
    } else {
      logical(n_w)
    }
    pout_w <- if ("player_out_id" %in% nms) as.character(dt$player_out_id[w_idx]) else rep(NA_character_, n_w)
  } else {
    f1_w <- character()
    f2_w <- character()
    f1_sub_w <- logical()
    f2_sub_w <- logical()
    pout_w <- character()
  }

  wides <- get_num("wides")
  noballs <- get_num("noballs")
  byes <- get_num("byes")

  raa_run <- if (!is.null(raa_run_override)) raa_run_override else get_num("raa_run")
  raa_wicket <- if (!is.null(raa_wicket_override)) raa_wicket_override else get_num("raa_wicket")

  # Infer innings wicketkeeper on wicket rows only and map directly without sorting
  keepers <- .infer_innings_keepers_vecs(
    match_id = match_id,
    innings = innings,
    bowler_id = bowler_id,
    w_idx = w_idx,
    wk_w = wk_w,
    f1_w = f1_w,
    f1_sub_w = f1_sub_w,
    known_keepers = known_keepers
  )
  keeper_id <- if (nrow(keepers)) {
    q_k <- data.table::setDT(list(match_id = match_id, innings = innings))
    keepers[q_k, on = c("match_id", "innings"), keeper_id]
  } else {
    rep(NA_character_, n)
  }

  # -------------------------------------------------------------------------
  # Layer 1: Run value (raa_run) + wide / no-ball extras
  # -------------------------------------------------------------------------
  bat_run <- raa_run
  bowl_econ <- -raa_run
  team_extra_net <- numeric(n)

  w_wide <- which(wides > 0)
  if (length(w_wide)) {
    rw <- raa_run[w_wide]
    wide_val <- ifelse(rw != 0, rw, wides[w_wide])
    bat_run[w_wide] <- 0
    bowl_econ[w_wide] <- -wide_val
    team_extra_net[w_wide] <- wide_val
  }

  w_nb <- which(noballs > 0)
  if (length(w_nb)) {
    nb_pen <- noballs[w_nb]
    fh_pen <- if (!is.null(free_hit_ev_override)) {
      v <- as.numeric(free_hit_ev_override[w_nb])
      v[!is.finite(v) | v < 0] <- 0.0
      v
    } else {
      numeric(length(w_nb))
    }
    tot_nb_pen <- nb_pen + fh_pen
    bowl_econ[w_nb] <- bowl_econ[w_nb] - tot_nb_pen
    team_extra_net[w_nb] <- team_extra_net[w_nb] + tot_nb_pen
  }

  # -------------------------------------------------------------------------
  # Layer 2: Wicket value (raa_wicket)
  # -------------------------------------------------------------------------
  # Non-wicket deliveries: bat_wkt = +raa_wicket, bowl_wkt = -raa_wicket
  bat_wkt <- raa_wicket
  bowl_wkt <- -raa_wicket
  fielder1_net <- numeric(n)
  fielder2_net <- numeric(n)

  batter_credit_id <- batter_id
  f1_credit_id <- rep(NA_character_, n)
  f2_credit_id <- rep(NA_character_, n)

  # Wicket deliveries (~4%): batter keeps bat_wkt = raa_wicket,
  # bowling/fielding side splits w_gain = -raa_wicket
  if (n_w) {
    bowl_wkt[w_idx] <- 0
    w_gain <- -raa_wicket[w_idx]
    bwl_w <- bowler_id[w_idx]
    f1_is_sub_w <- f1_sub_w & !credit_sub_fielders
    f2_is_sub_w <- f2_sub_w & !credit_sub_fielders

    has_f1 <- !is.na(f1_w)
    has_f2 <- !is.na(f2_w) & (is.na(f1_w) | f2_w != f1_w)

    # 100% bowler kinds
    pure_bowler <- wk_w %in% c("bowled", "lbw", "hit wicket", "caught and bowled")
    caught_self <- (wk_w == "caught") & has_f1 & !is.na(bwl_w) & (f1_w == bwl_w)
    full_bwl <- pure_bowler | caught_self
    if (any(full_bwl)) {
      bowl_wkt[w_idx[full_bwl]] <- w_gain[full_bwl]
    }

    # Caught (distinct fielder): (1 - catch_share) bowler / catch_share catcher
    is_caught <- (wk_w == "caught") & !caught_self
    if (any(is_caught)) {
      ii <- w_idx[is_caught]
      wg <- w_gain[is_caught]
      bowl_wkt[ii] <- (1 - catch_share) * wg

      cred_f1 <- has_f1[is_caught] & !f1_is_sub_w[is_caught]
      if (any(cred_f1)) {
        ii_f <- ii[cred_f1]
        fielder1_net[ii_f] <- fielder1_net[ii_f] + catch_share * wg[cred_f1]
        f1_credit_id[ii_f] <- f1_w[is_caught][cred_f1]
      }
      if (any(!cred_f1)) {
        ii_t <- ii[!cred_f1]
        team_extra_net[ii_t] <- team_extra_net[ii_t] + catch_share * wg[!cred_f1]
      }
    }

    # Stumped: (1 - stumping_share) bowler / stumping_share wicketkeeper
    is_stumped <- (wk_w == "stumped")
    if (any(is_stumped)) {
      ii <- w_idx[is_stumped]
      wg <- w_gain[is_stumped]
      bowl_wkt[ii] <- (1 - stumping_share) * wg

      cred_f1 <- has_f1[is_stumped] & !f1_is_sub_w[is_stumped]
      if (any(cred_f1)) {
        ii_f <- ii[cred_f1]
        fielder1_net[ii_f] <- fielder1_net[ii_f] + stumping_share * wg[cred_f1]
        f1_credit_id[ii_f] <- f1_w[is_stumped][cred_f1]
      }
      if (any(!cred_f1)) {
        ii_t <- ii[!cred_f1]
        team_extra_net[ii_t] <- team_extra_net[ii_t] + stumping_share * wg[!cred_f1]
      }
    }

    # Run out: 0% bowler, 100% fielding (split 50/50 on relay, 100% direct)
    is_ro <- (wk_w == "run out")
    if (any(is_ro)) {
      ii <- w_idx[is_ro]
      ro_pout <- pout_w[is_ro]
      ro_ok <- !is.na(ro_pout) & nzchar(ro_pout)
      if (any(ro_ok)) {
        batter_credit_id[ii[ro_ok]] <- ro_pout[ro_ok]
      }

      wg <- w_gain[is_ro]
      hf1 <- has_f1[is_ro]
      hf2 <- has_f2[is_ro]
      sf1 <- f1_is_sub_w[is_ro]
      sf2 <- f2_is_sub_w[is_ro]
      f1_ro <- f1_w[is_ro]
      f2_ro <- f2_w[is_ro]

      # Relay (two distinct fielders)
      relay <- hf1 & hf2
      if (any(relay)) {
        ir <- ii[relay]
        wgr <- 0.5 * wg[relay]
        c1 <- !sf1[relay]
        c2 <- !sf2[relay]

        if (any(c1)) {
          fielder1_net[ir[c1]] <- fielder1_net[ir[c1]] + wgr[c1]
          f1_credit_id[ir[c1]] <- f1_ro[relay][c1]
        }
        if (any(!c1)) {
          team_extra_net[ir[!c1]] <- team_extra_net[ir[!c1]] + wgr[!c1]
        }
        if (any(c2)) {
          fielder2_net[ir[c2]] <- fielder2_net[ir[c2]] + wgr[c2]
          f2_credit_id[ir[c2]] <- f2_ro[relay][c2]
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
          f1_credit_id[i1[c1]] <- f1_ro[only1][c1]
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
          f2_credit_id[i2[c2]] <- f2_ro[only2][c2]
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
  ki <- which(!is.na(keeper_id))
  if (length(ki)) {
    bye_diff <- byes[ki] - exp_byes_per_ball
    kid <- keeper_id[ki]
    f1_cur <- f1_credit_id[ki]
    use_f1 <- is.na(f1_cur) | (f1_cur == kid)

    rem_pos <- which(!use_f1)
    if (!length(rem_pos)) {
      f1_credit_id[ki] <- kid
      fielder1_net[ki] <- fielder1_net[ki] - bye_diff
      team_extra_net[ki] <- team_extra_net[ki] + bye_diff
    } else {
      u1_pos <- which(use_f1)
      if (length(u1_pos)) {
        idx1 <- ki[u1_pos]
        f1_credit_id[idx1] <- kid[u1_pos]
        fielder1_net[idx1] <- fielder1_net[idx1] - bye_diff[u1_pos]
        team_extra_net[idx1] <- team_extra_net[idx1] + bye_diff[u1_pos]
      }
      idx_rem <- ki[rem_pos]
      f2_cur <- f2_credit_id[idx_rem]
      kid_rem <- kid[rem_pos]
      u2_rel <- which(is.na(f2_cur) | (f2_cur == kid_rem))
      if (length(u2_rel)) {
        idx2 <- idx_rem[u2_rel]
        bd2 <- bye_diff[rem_pos[u2_rel]]
        f2_credit_id[idx2] <- kid_rem[u2_rel]
        fielder2_net[idx2] <- fielder2_net[idx2] - bd2
        team_extra_net[idx2] <- team_extra_net[idx2] + bd2
      }
      # If both fielder1 and fielder2 are occupied by two distinct non-keepers
      # (relay run-out), +bye_diff and -bye_diff cancel in team_extra_net.
    }
  }

  batter_net <- bat_run + bat_wkt
  bowler_net <- bowl_econ + bowl_wkt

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

  list(
    batter_credit_id = batter_credit_id,
    fielder1_credit_id = f1_credit_id,
    fielder2_credit_id = f2_credit_id,
    keeper_id = keeper_id,
    bat_run = bat_run,
    bat_wkt = bat_wkt,
    bowl_econ = bowl_econ,
    bowl_wkt = bowl_wkt,
    batter_net = batter_net,
    bowler_net = bowler_net,
    fielder1_net = fielder1_net,
    fielder2_net = fielder2_net,
    team_extra_net = team_extra_net,
    innings_keepers = keepers
  )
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
#'     bears the no-ball penalty (`-noballs`) plus any causal white-ball
#'     Free-Hit EV jump (`-(xruns_fh - xruns_normal + lambda * (xwkt_normal - xwkt_fh))`,
#'     when `free_hit_ev` or counterfactual columns or dated white-ball
#'     `format` are supplied), with the exact offsetting `+noballs + fh_ev`
#'     credited to `team_extra_net` so zero-sum conservation (`< 1e-12`) holds.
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
#'   when `exp_byes_per_ball = NULL` and for white-ball free-hit EV gating.
#' @param known_keepers Optional character vector of known wicketkeeper
#'   `player_id`s to assist innings keeper identification.
#' @param credit_sub_fielders Logical. If `FALSE` (default), fielding credit for
#'   substitute fielders (`fielder*_is_sub == TRUE`) is routed to
#'   `team_extra_net`. If `TRUE`, credited to `fielder*_id` when non-NA.
#' @param verify_conservation Logical. If `TRUE` (default), asserts that
#'   `|batter_net + bowler_net + fielder1_net + fielder2_net + team_extra_net| < 1e-12`
#'   on every delivery.
#' @param free_hit_ev Optional numeric vector (length `nrow(deliveries)`) of
#'   precomputed causal Free-Hit EV penalties to charge to bowlers on eligible
#'   no-ball rows (with offsetting credit in `team_extra_net`). When `NULL`,
#'   resolved automatically if `deliveries` supplies `free_hit_ev`,
#'   counterfactual `xruns_fh`/`xruns_normal`/`xwkt_fh`/`xwkt_normal` columns,
#'   or dated white-ball `format` + `match_date >= 2007-10-01`.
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
                                   verify_conservation = TRUE,
                                   free_hit_ev = NULL) {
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

  n <- nrow(deliveries)
  if (n == 0L) {
    dt <- data.table::copy(data.table::as.data.table(deliveries))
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

  fh_ev_vec <- if (!is.null(free_hit_ev)) {
    as.numeric(free_hit_ev)
  } else {
    .compute_noball_free_hit_ev(deliveries, format = format)
  }

  core <- .compute_fielding_credit_core(
    dt = deliveries,
    catch_share = catch_share,
    stumping_share = stumping_share,
    exp_byes_per_ball = exp_byes_per_ball,
    known_keepers = known_keepers,
    credit_sub_fielders = credit_sub_fielders,
    verify_conservation = verify_conservation,
    free_hit_ev_override = fh_ev_vec
  )

  # Shallow column-reference assembly avoids copying 25+ input columns while
  # never mutating the caller's deliveries object.
  out <- data.table::setDT(as.list(deliveries))
  out[, `:=`(
    batter_credit_id = core$batter_credit_id,
    fielder1_credit_id = core$fielder1_credit_id,
    fielder2_credit_id = core$fielder2_credit_id,
    keeper_id = core$keeper_id,
    batter_net = core$batter_net,
    bowler_net = core$bowler_net,
    fielder1_net = core$fielder1_net,
    fielder2_net = core$fielder2_net,
    team_extra_net = core$team_extra_net
  )]

  out[]
}
