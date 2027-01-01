# Pre-Match Model Inputs: One Loader for Training and Live Predictions
#
# The pre-match models are trained on features from calc_match_features()
# (data-raw/models/pre-match/02_calculate_pre_match_features.R). Live fixtures
# used to go through a separate single-match builder,
# calculate_pre_match_features(), which drifted: on 2026-10-13 every live
# fixture had team Elo 1500, skills 0, form NA and h2h 0, and the published
# predictions were near-constant. These two functions let the live job build
# fixture features with the training builder itself.

utils::globalVariables(c(
  "..keep", "team_id", "team_type", "skill_date", "player_id",
  "match_id", "match_date", "team1", "team2", "gender",
  "elo_result", "elo_roster_combined", "outcome_winner",
  "resolved_fmt", "title", "series_name", "status_text", "raw_winner",
  "t1_clean", "t2_clean", "gender_clean", "winner_clean", "t1_id", "t2_id",
  "h1", "h2", "miss_id", "miss_name", "opp_id", "miss_won", "miss_slug",
  "opp_elo", "N", "first_e"
))


#' Resolve Canonical Fixture Format from Cricinfo Metadata
#'
#' Cricinfo's `fixtures.parquet` occasionally mislabels a fixture's `format`
#' column (for example, tagging multi-format tour ODIs/T20Is, WPL/BPL T20s, or
#' T10/Sixes competitions as `"test"` or `"odi"`). This helper cross-checks
#' `title` and `series_name` against `format` and returns one of `"t20"`,
#' `"odi"`, `"test"`, or `"unsupported"` (for non-modelled formats such as T10
#' and International Sixes).
#'
#' @param format Character vector of raw format values from fixtures.
#' @param title Character vector of match titles (e.g. `"2nd ODI"`, `"1st T20I"`).
#' @param series_name Character vector of series/tournament names.
#'
#' @return Character vector of resolved formats (`"t20"`, `"odi"`, `"test"`,
#'   or `"unsupported"`).
#' @keywords internal
resolve_fixture_format <- function(format, title = NA_character_, series_name = NA_character_) {
  n <- max(length(format), length(title), length(series_name))
  if (n == 0L) return(character(0))
  fmt_v <- trimws(ifelse(is.na(format), "", as.character(rep_len(format, n))))
  ttl_v <- trimws(ifelse(is.na(title), "", as.character(rep_len(title, n))))
  ser_v <- trimws(ifelse(is.na(series_name), "", as.character(rep_len(series_name, n))))

  out <- rep(NA_character_, n)

  # 1. Unsupported short formats (T10, International Sixes, Street Premier League)
  # Guard against tournament stage names like "Super Sixes".
  is_unsup <- grepl("\\bT10\\b|International Sixes|Street Premier League", ser_v, ignore.case = TRUE) |
    grepl("\\bT10\\b", ttl_v, ignore.case = TRUE) |
    (grepl("\\bSixes\\b", ttl_v, ignore.case = TRUE) & !grepl("Super Sixes", ttl_v, ignore.case = TRUE))
  out[is_unsup] <- "unsupported"

  # 2. Explicit match-title format markers (strongest signal on multi-format tours)
  rem <- is.na(out)
  if (any(rem)) {
    m_t20 <- rem & grepl("\\b(T20I|IT20|WT20I?|Twenty20|T20)\\b", ttl_v, ignore.case = TRUE)
    out[m_t20] <- "t20"
  }
  rem <- is.na(out)
  if (any(rem)) {
    m_odi <- rem & grepl("\\b(ODI|WODI|One[- ]Day|List A)\\b", ttl_v, ignore.case = TRUE)
    out[m_odi] <- "odi"
  }
  rem <- is.na(out)
  if (any(rem)) {
    m_test <- rem & grepl("\\b(Only Test|[0-9]+(st|nd|rd|th)\\s+Test|4-Day|3-Day)\\b", ttl_v, ignore.case = TRUE)
    out[m_test] <- "test"
  }

  # 3. Unambiguous series-level format markers when title is generic ("1st Match", etc.)
  rem <- is.na(out)
  if (any(rem)) {
    t20_series_re <- paste0(
      "\\b(T20|T20I|Twenty20|Big Bash|Women's Premier League|Bangladesh Premier League|",
      "Indian Premier League|Pakistan Super League|Caribbean Premier League|",
      "Nepal Premier League|International League T20|Lanka Premier League|",
      "SA20|ILT20|PSL|CPL|BPL|LPL|WPL|IPL|NPL|Super Smash|Vitality Blast|",
      "Hundred|Spring Challenge|Mushtaq Ali|CSA T20)\\b"
    )
    m_s_t20 <- rem & grepl(t20_series_re, ser_v, ignore.case = TRUE) &
      !grepl("(One[- ]Day|50 Overs|4-Day|3-Day|Major League Tournament)", ser_v, ignore.case = TRUE)
    out[m_s_t20] <- "t20"
  }
  rem <- is.na(out)
  if (any(rem)) {
    odi_series_re <- paste0(
      "(One[- ]Day|50 Overs|Vijay Hazare|Ford Trophy|Pro50|",
      "Women's National Cricket League|World Cup League 2|CWC Challenge|",
      "World Cup Qualifier|Champions Trophy|Cricket World Cup)"
    )
    m_s_odi <- rem & grepl(odi_series_re, ser_v, ignore.case = TRUE) &
      !grepl("\\bT20\\b", ser_v, ignore.case = TRUE)
    out[m_s_odi] <- "odi"
  }
  rem <- is.na(out)
  if (any(rem)) {
    fc_series_re <- paste0(
      "(Sheffield Shield|Plunket Shield|Ranji Trophy|Quaid-e-Azam|",
      "CSA 4-Day|CSA 3-Day|County Championship)"
    )
    m_s_fc <- rem & grepl(fc_series_re, ser_v, ignore.case = TRUE)
    out[m_s_fc] <- "test"
  }

  # 4. Fallback to raw format column (only run normalize_format on unique values)
  rem <- is.na(out)
  if (any(rem)) {
    u_raw <- unique(fmt_v[rem])
    u_map <- vapply(u_raw, function(f) {
      if (!nzchar(f)) return("t20")
      tryCatch(normalize_format(f), error = function(e) tolower(f))
    }, character(1))
    out[rem] <- unname(u_map[match(fmt_v[rem], u_raw)])
  }
  out
}


#' Normalize Fixture Team Names and Gender for Rating Lookups
#'
#' Aligns Cricinfo fixture team names and gender with Cricsheet / `team_elo`
#' naming conventions:
#' 1. Infers `gender = "female"` when either team name carries a trailing
#'    `" Women"` or `"(Women)"` marker (fixes mislabelled women's series such as
#'    the T20 Spring Challenge).
#' 2. Strips trailing competition/gender parentheticals (`(NPL)`, `(Men)`,
#'    `(Women)`) while preserving geographic disambiguators such as
#'    `"Hyderabad (India)"`.
#' 3. Drops trailing `" Women"` for female fixtures.
#' 4. Maps known Cricinfo-to-Cricsheet spelling aliases (e.g. `"Keralam"` to
#'    `"Kerala"`, `"USA"` / `"U.S.A."` to `"United States of America"`).
#'
#' @param team1 Character vector of team 1 names.
#' @param team2 Character vector of team 2 names.
#' @param gender Character vector of fixture genders (`"male"` / `"female"`).
#'
#' @return Named list with normalized `team1`, `team2`, and `gender`.
#' @keywords internal
normalize_fixture_teams <- function(team1, team2, gender) {
  t1 <- trimws(as.character(team1))
  t2 <- trimws(as.character(team2))
  g <- tolower(trimws(as.character(gender)))

  # Infer female gender when either side explicitly carries a Women suffix
  women_re <- "(\\s+Women|\\(Women\\))$"
  is_women_name <- (!is.na(t1) & grepl(women_re, t1, ignore.case = TRUE)) |
    (!is.na(t2) & grepl(women_re, t2, ignore.case = TRUE))
  g[!is.na(g) & is_women_name] <- "female"

  clean_one <- function(nm, gg) {
    out <- nm
    # Strip trailing competition/gender qualifiers while keeping e.g. "(India)"
    out <- trimws(sub("\\s*\\((NPL|Men|Women)\\)\\s*$", "", out, ignore.case = TRUE))
    # Expand ESPN country abbreviations ("AUS Women" -> "Australia Women", "SA Women", "NL Women", etc.)
    out <- normalize_cricket_team_alias(out)
    fem <- !is.na(gg) & gg == "female"
    out[fem] <- trimws(sub("\\s+Women$", "", out[fem], ignore.case = TRUE))
    alias_map <- c(
      "Keralam" = "Kerala",
      "USA" = "United States of America",
      "U.S.A." = "United States of America",
      "UAE" = "United Arab Emirates",
      "U.A.E." = "United Arab Emirates",
      "PNG" = "Papua New Guinea",
      "P.N.G." = "Papua New Guinea"
    )
    hit <- match(out, names(alias_map))
    out[!is.na(hit)] <- unname(alias_map[hit[!is.na(hit)]])
    out
  }

  list(
    team1 = clean_one(t1, g),
    team2 = clean_one(t2, g),
    gender = g
  )
}


#' Parse Decisive Winner from Cricinfo Fixture Status Text
#'
#' Extracts the winning team name from Cricinfo `status_text` strings such as
#' `"Afghanistan won by 19 runs"` or `"Match tied (India won Super Over)"`,
#' matching strictly against `team1` or `team2`. Draws, ties without a
#' tie-breaker winner, abandoned matches, and no-results return `NA_character_`.
#'
#' @param status_text Character vector of Cricinfo match status strings.
#' @param team1 Character vector of raw team 1 names.
#' @param team2 Character vector of raw team 2 names.
#'
#' @return Character vector containing the winning raw team name or `NA_character_`.
#' @keywords internal
parse_cricinfo_winner <- function(status_text, team1, team2) {
  n <- length(status_text)
  if (n == 0L) return(character(0))
  s <- trimws(as.character(status_text))
  t1 <- trimws(as.character(team1))
  t2 <- trimws(as.character(team2))
  out <- rep(NA_character_, n)

  valid <- !is.na(s) & nzchar(s) & !is.na(t1) & !is.na(t2)
  if (!any(valid)) return(out)

  # Super Over / bowl-out tiebreaker: "Match tied (Team X won ...)"
  is_tie_win <- valid & grepl("Match tied\\s*\\(.+?\\s+won\\b", s, ignore.case = TRUE)
  if (any(is_tie_win)) {
    w_tie <- trimws(sub("^.*Match tied\\s*\\((.+?)\\s+won\\b.*$", "\\1", s[is_tie_win], ignore.case = TRUE))
    idx <- which(is_tie_win)
    m1 <- tolower(w_tie) == tolower(t1[idx])
    m2 <- !m1 & (tolower(w_tie) == tolower(t2[idx]))
    out[idx[m1]] <- t1[idx[m1]]
    out[idx[m2]] <- t2[idx[m2]]
  }

  # Regular decisive wins: "<Team> won by ..."
  rem <- valid & !is_tie_win & !grepl("\\b(drawn|abandoned|no result|tied|cancelled)\\b", s, ignore.case = TRUE)
  is_reg_win <- rem & grepl("^.+?\\s+won\\b", s, ignore.case = TRUE)
  if (any(is_reg_win)) {
    w_reg <- trimws(sub("^(.+?)\\s+won\\b.*$", "\\1", s[is_reg_win], ignore.case = TRUE))
    idx <- which(is_reg_win)
    m1 <- tolower(w_reg) == tolower(t1[idx])
    m2 <- !m1 & (tolower(w_reg) == tolower(t2[idx]))
    out[idx[m1]] <- t1[idx[m1]]
    out[idx[m2]] <- t2[idx[m2]]
  }
  out
}


#' Augment Pre-Match Inputs with Causal Cricinfo Elo for Missing International Teams
#'
#' Some active international sides (most notably Afghanistan, which has zero
#' matches in Cricsheet) have extensive completed international results in
#' `cricinfo.fixtures`. For any international team completely absent from
#' `inputs$team_elo_dt` that has at least `min_matches` completed decisive
#' matches against already-rated international opponents in `cricinfo.fixtures`,
#' this helper computes a strictly chronological Elo trajectory anchored to its
#' opponents' historical `team_elo_dt` ratings and appends both the Elo history
#' and match rows to `inputs`.
#'
#' Existing Cricsheet teams and ratings are never modified. Domestic/club teams
#' (any team already present as a club in `team_elo_dt` or with a youth/A/XI
#' designation) are excluded so tour games cannot leak into international Elo.
#'
#' @param inputs List returned by [load_pre_match_inputs()].
#' @param conn DBI connection containing `cricinfo.fixtures` (if absent, returns
#'   `inputs` unchanged).
#' @param format Character. `"t20"`, `"odi"`, or `"test"`.
#' @param min_matches Integer. Minimum decisive matches vs rated international
#'   opponents required to backfill a missing team. Default `5L`.
#'
#' @return Updated `inputs` list (with `cricinfo_backfilled_teams` attribute).
#' @keywords internal
augment_inputs_with_cricinfo_elo <- function(inputs, conn, format, min_matches = 5L) {
  target_fmt <- tolower(as.character(format)[1L])
  has_fx <- tryCatch({
    res <- DBI::dbGetQuery(conn, "
      SELECT COUNT(*) AS n
      FROM information_schema.tables
      WHERE table_schema = 'cricinfo' AND table_name = 'fixtures'
    ")
    nrow(res) > 0L && as.integer(res$n[1L]) > 0L
  }, error = function(e) FALSE)
  if (!has_fx || nrow(inputs$team_elo_dt) == 0L) return(inputs)

  raw_fx <- tryCatch(
    data.table::as.data.table(DBI::dbGetQuery(conn, "
      SELECT match_id, format, gender, start_date, series_name, title,
             team1, team2, venue, status_text
      FROM cricinfo.fixtures
      WHERE status = 'POST'
        AND team1 IS NOT NULL AND team2 IS NOT NULL
        AND start_date IS NOT NULL AND status_text IS NOT NULL
    ")),
    error = function(e) data.table::data.table()
  )
  if (nrow(raw_fx) == 0L) return(inputs)

  raw_fx[, resolved_fmt := resolve_fixture_format(format, title, series_name)]
  raw_fx <- raw_fx[resolved_fmt == target_fmt]
  if (nrow(raw_fx) == 0L) return(inputs)

  # Strict Test guard: completed Test rows must explicitly say Test in title
  # and never carry limited-overs "balls remaining" status text.
  if (identical(target_fmt, "test")) {
    raw_fx <- raw_fx[
      !is.na(title) & grepl("\\bTest\\b", title, ignore.case = TRUE) &
      !grepl("balls remaining", status_text, ignore.case = TRUE)
    ]
    if (nrow(raw_fx) == 0L) return(inputs)
  }

  # Exclude youth, development, warm-up, and tour XI sides
  dev_re <- "\\b(Warm-up|Under-19s?|U19|XI|Emerging|Shaheens|Lions|Academy|High Performance|2nd XI|A)\\b"
  raw_fx <- raw_fx[
    !grepl(dev_re, team1, ignore.case = TRUE) &
    !grepl(dev_re, team2, ignore.case = TRUE) &
    !grepl("Warm-up|Under-19|U19", paste(title, series_name), ignore.case = TRUE)
  ]
  if (nrow(raw_fx) == 0L) return(inputs)

  raw_fx[, match_date := as.Date(substr(as.character(start_date), 1, 10))]
  raw_fx <- raw_fx[!is.na(match_date)]
  if (nrow(raw_fx) == 0L) return(inputs)

  raw_fx[, raw_winner := parse_cricinfo_winner(status_text, team1, team2)]
  raw_fx <- raw_fx[!is.na(raw_winner)]
  if (nrow(raw_fx) == 0L) return(inputs)

  norm <- normalize_fixture_teams(raw_fx$team1, raw_fx$team2, raw_fx$gender)
  raw_fx[, `:=`(
    t1_clean = norm$team1,
    t2_clean = norm$team2,
    gender_clean = ifelse(is.na(norm$gender) | !nzchar(norm$gender), "male", norm$gender)
  )]
  raw_fx[, winner_clean := ifelse(
    tolower(trimws(raw_winner)) == tolower(trimws(team1)), t1_clean, t2_clean
  )]
  raw_fx[, `:=`(
    t1_id = paste(to_snake_case(t1_clean), gender_clean, target_fmt, "international", sep = "_"),
    t2_id = paste(to_snake_case(t2_clean), gender_clean, target_fmt, "international", sep = "_")
  )]

  elo_ref <- data.table::copy(inputs$team_elo_dt)
  data.table::setkey(elo_ref, team_id, match_date)
  known_intl <- unique(elo_ref$team_id[grepl("_international$", elo_ref$team_id)])

  # Identify clubs known anywhere in team_elo so domestic state/club tour games
  # against visiting nations (e.g. Karnataka vs Namibia) never enter intl Elo.
  all_club_slugs <- tryCatch({
    cids <- DBI::dbGetQuery(conn, "
      SELECT DISTINCT team_id FROM team_elo WHERE team_id LIKE '%_club'
    ")$team_id
    sub("_(male|female)_(t20|odi|test)_club$", "", cids)
  }, error = function(e) character(0))

  raw_fx[, `:=`(h1 = t1_id %in% known_intl, h2 = t2_id %in% known_intl)]
  # Only matches where exactly one side is missing from Cricsheet intl Elo
  cand <- raw_fx[h1 != h2]
  if (nrow(cand) == 0L) return(inputs)

  cand[, `:=`(
    miss_id = ifelse(h1, t2_id, t1_id),
    miss_name = ifelse(h1, t2_clean, t1_clean),
    opp_id = ifelse(h1, t1_id, t2_id),
    miss_won = as.numeric(ifelse(h1, winner_clean == t2_clean, winner_clean == t1_clean))
  )]
  cand[, miss_slug := to_snake_case(miss_name)]
  if (length(all_club_slugs) > 0L) {
    cand <- cand[!(miss_slug %in% all_club_slugs)]
  }
  if (nrow(cand) == 0L) return(inputs)

  # Rolling lookup of each opponent's historical Elo as of match_date
  # mult = "last" guarantees 1-to-1 rows even when team_elo_dt has multiple
  # rows for the same (team_id, match_date) (e.g. double-headers).
  opp_q <- data.table::data.table(team_id = cand$opp_id, match_date = cand$match_date)
  opp_e <- elo_ref[opp_q, roll = TRUE, mult = "last", on = .(team_id, match_date)]$elo_result
  # Fallback for early matches predating opponent's first Elo row: earliest row
  if (anyNA(opp_e)) {
    first_elo <- elo_ref[, .(first_e = elo_result[1L]), by = team_id]
    na_idx <- which(is.na(opp_e))
    opp_e[na_idx] <- first_elo$first_e[match(cand$opp_id[na_idx], first_elo$team_id)]
  }
  cand[, opp_elo := opp_e]
  cand <- cand[is.finite(opp_elo)]
  if (nrow(cand) == 0L) return(inputs)

  data.table::setorderv(cand, c("miss_id", "match_date", "match_id"))
  counts <- cand[, .N, by = miss_id]
  qual_ids <- counts[N >= as.integer(min_matches)]$miss_id
  if (length(qual_ids) == 0L) return(inputs)

  new_elo_rows <- vector("list", length(qual_ids))
  new_match_rows <- vector("list", length(qual_ids))
  mt_label <- switch(target_fmt, t20 = "IT20", odi = "ODI", test = "Test", toupper(target_fmt))

  for (idx in seq_along(qual_ids)) {
    tid <- qual_ids[idx]
    sub_dt <- cand[miss_id == tid]
    n_m <- nrow(sub_dt)
    # Anchor initial rating to early opponent tier (slightly below mean so new
    # sides must earn their way up, matching 01_calculate_team_elos.R).
    k_init <- min(5L, n_m)
    cur_elo <- mean(sub_dt$opp_elo[seq_len(k_init)]) - 100.0
    elo_after_vec <- numeric(n_m)

    for (j in seq_len(n_m)) {
      k_j <- 24.0 + 36.0 * (0.5 ^ ((j - 1L) / 15.0))
      exp_j <- 1.0 / (1.0 + 10.0 ^ ((sub_dt$opp_elo[j] - cur_elo) / 400.0))
      cur_elo <- cur_elo + k_j * (sub_dt$miss_won[j] - exp_j)
      elo_after_vec[j] <- cur_elo
    }

    new_elo_rows[[idx]] <- data.table::data.table(
      team_id = tid,
      match_id = paste0("cricinfo_", as.character(sub_dt$match_id)),
      match_date = sub_dt$match_date,
      elo_result = elo_after_vec,
      elo_roster_combined = elo_after_vec
    )
    new_match_rows[[idx]] <- data.table::data.table(
      match_id = paste0("cricinfo_", as.character(sub_dt$match_id)),
      match_date = sub_dt$match_date,
      match_type = mt_label,
      gender = sub_dt$gender_clean,
      team_type = "international",
      event_name = as.character(sub_dt$series_name),
      venue = as.character(sub_dt$venue),
      team1 = sub_dt$t1_clean,
      team2 = sub_dt$t2_clean,
      outcome_winner = sub_dt$winner_clean,
      toss_winner = NA_character_,
      toss_decision = NA_character_,
      event_match_number = NA_integer_,
      event_group = NA_character_,
      season = NA_character_,
      format = target_fmt,
      team1_id = sub_dt$t1_id,
      team2_id = sub_dt$t2_id,
      outcome_winner_id = paste(to_snake_case(sub_dt$winner_clean), sub_dt$gender_clean, target_fmt, "international", sep = "_")
    )
  }

  add_elo <- data.table::rbindlist(new_elo_rows, use.names = TRUE)
  add_matches <- data.table::rbindlist(new_match_rows, use.names = TRUE)

  # Deduplicate match_ids in case two missing teams ever met (cannot happen here
  # because h1 != h2, but keep defensive uniqueness)
  add_matches <- unique(add_matches, by = "match_id")

  inputs$team_elo_dt <- data.table::rbindlist(list(inputs$team_elo_dt, add_elo), use.names = TRUE)
  data.table::setkey(inputs$team_elo_dt, team_id, match_date)

  inputs$matches_dt <- data.table::rbindlist(list(inputs$matches_dt, add_matches), use.names = TRUE, fill = TRUE)
  data.table::setorderv(inputs$matches_dt, c("match_date", "match_id"))

  cli::cli_alert_info(paste0(
    "{toupper(target_fmt)} Cricinfo Elo fallback rated {length(qual_ids)} missing international team{?s} ",
    "({paste(qual_ids, collapse = ', ')}) from {nrow(add_matches)} completed matches"
  ))
  attr(inputs, "cricinfo_backfilled_teams") <- qual_ids
  inputs
}


#' Load Pre-Match Model Inputs for One Format
#'
#' Loads every table [calc_match_features()] reads, for one format, from a
#' DuckDB connection. Works on the full database and on the GHA temp database
#' built from the prediction caches. Tables that are missing are reported by
#' message and returned empty, so the affected features fall back to the same
#' neutral defaults as training uses for teams with no history.
#'
#' @param conn DBI connection.
#' @param format Character. "t20", "odi" or "test".
#' @param strict Logical. TRUE aborts when any input is missing or empty
#'   instead of falling back to defaults. The live prediction job uses TRUE:
#'   defaults hidden behind a green run are how its features went flat.
#'
#' @return List with `matches_dt` (format matches with composite team ids),
#'   `team_elo_dt`, `participation_dt`, `venue_stats_dt`, `team_skill_dt`,
#'   `venue_skill_dt`, `batter_skills`, `bowler_skills`, and `missing`
#'   (character vector of inputs that were not available).
#' @keywords internal
load_pre_match_inputs <- function(conn, format, strict = FALSE) {
  format_types <- switch(format,
    t20 = c("T20", "IT20"), odi = c("ODI", "ODM"), test = c("Test", "MDM"),
    cli::cli_abort("Unknown format {.val {format}}"))
  types_sql <- paste(sprintf("'%s'", tolower(format_types)), collapse = ", ")
  tables <- DBI::dbListTables(conn)
  missing <- character(0)

  # Matches (training: 02 script section 4/5)
  matches_dt <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT match_id, match_date, match_type, gender, team_type, event_name, venue,
           team1, team2, outcome_winner, toss_winner, toss_decision,
           event_match_number, event_group
    FROM cricsheet.matches
    WHERE LOWER(match_type) IN (%s) AND gender IS NOT NULL
    ORDER BY match_date, match_id", types_sql)))
  matches_dt[, match_date := as.Date(match_date)]
  n_dup <- sum(duplicated(matches_dt$match_id))
  if (n_dup > 0) {
    # Repeated rows inflate form, h2h and venue stats (the cricsheet release
    # held matches repeated up to 86 times, 2026-10-13)
    if (strict) cli::cli_abort("{n_dup} duplicated match rows in cricsheet.matches ({format})")
    cli::cli_alert_warning("Dropping {n_dup} duplicated match rows in cricsheet.matches ({format})")
    matches_dt <- unique(matches_dt, by = "match_id")
  }
  # Canonicalize ESPN/Cricsheet team name aliases (e.g. "AUS Women" / "Australia Women" -> "Australia")
  # so historical matches_dt and live fixtures share one team_id per team.
  if (nrow(matches_dt) > 0L) {
    norm_m <- normalize_fixture_teams(matches_dt$team1, matches_dt$team2, matches_dt$gender)
    matches_dt[, `:=`(team1 = norm_m$team1, team2 = norm_m$team2)]
    has_w <- !is.na(matches_dt$outcome_winner) & nzchar(matches_dt$outcome_winner)
    if (any(has_w)) {
      matches_dt[has_w, outcome_winner := normalize_fixture_teams(
        outcome_winner, rep("", sum(has_w)), gender
      )$team1]
    }
  }
  # season is not read by calc_match_features(); the prediction cache's
  # fallback matches file does not have it.
  matches_dt[, season := NA_character_]
  matches_dt[, `:=`(
    format = format,
    team1_id = make_team_id_vec(team1, gender, format, team_type),
    team2_id = make_team_id_vec(team2, gender, format, team_type),
    outcome_winner_id = ifelse(is.na(outcome_winner) | outcome_winner == "", NA_character_,
                               make_team_id_vec(outcome_winner, gender, format, team_type))
  )]

  # Team Elo: the database stores elo_after; the prediction cache renames it elo_result
  elo_col <- if ("elo_after" %in% DBI::dbListFields(conn, "team_elo")) "elo_after" else "elo_result"
  team_elo_dt <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT team_id, match_id, match_date, %s AS elo_result, %s AS elo_roster_combined
    FROM team_elo", elo_col, elo_col)))
  team_elo_dt[, match_date := as.Date(match_date)]
  team_elo_dt <- team_elo_dt[filter_team_ids_by_format(team_id, format)]
  data.table::setkey(team_elo_dt, team_id, match_date)

  # Player participation (roster inference). The GHA deliveries table is built
  # from recent_lineups and may lack match_type; then it is not filtered.
  # Gender comes with it: men's and women's sides share names ("Australia").
  del_cols <- DBI::dbListFields(conn, DBI::Id(schema = "cricsheet", table = "deliveries"))
  participation_dt <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT DISTINCT d.match_id, d.match_date, d.batting_team, d.bowling_team, d.batter_id, d.bowler_id,
           %s AS gender
    FROM cricsheet.deliveries d %s %s",
    if ("gender" %in% del_cols) "d.gender" else "m.gender",
    if ("gender" %in% del_cols) "" else "LEFT JOIN cricsheet.matches m ON m.match_id = d.match_id",
    if ("match_type" %in% del_cols) sprintf("WHERE LOWER(d.match_type) IN (%s)", types_sql) else "")))
  participation_dt[, match_date := as.Date(match_date)]
  if (!"match_type" %in% del_cols) missing <- c(missing, "deliveries.match_type (rosters not format-filtered)")
  # Per-team row index: get_team_skills_fast() would otherwise scan every row
  # for every match (79% of feature-building time, measured 2026-10-13)
  n_part <- nrow(participation_dt)
  team_rows <- split(c(seq_len(n_part), seq_len(n_part)),
                     c(participation_dt$batting_team, participation_dt$bowling_team))
  data.table::setattr(participation_dt, "team_rows", lapply(team_rows, unique))

  # Venue stats
  venue_stats_dt <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT m.venue, m.match_date, m.outcome_winner, mi.innings, mi.total_runs, mi.batting_team
    FROM (SELECT DISTINCT ON (match_id) * FROM cricsheet.matches ORDER BY match_id) m
    JOIN cricsheet.match_innings mi ON m.match_id = mi.match_id
    WHERE m.outcome_winner IS NOT NULL AND m.outcome_winner != ''
      AND LOWER(m.match_type) IN (%s)", types_sql)))
  venue_stats_dt[, match_date := as.Date(match_date)]

  # Team and venue per-delivery skills: one row per team / venue per match
  # date, so calc_match_features() takes them AS OF each match. (Until
  # 2026-10-13 only the latest row was kept: past matches mostly got defaults
  # while live fixtures got real values.) The prediction cache holds only the
  # latest row, which is the same thing for an upcoming fixture.
  team_skill_table <- paste0(format, "_team_skill")
  has_rows <- function(tbl) tbl %in% tables &&
    DBI::dbGetQuery(conn, sprintf("SELECT COUNT(*) AS n FROM %s", tbl))$n > 0
  if (has_rows(team_skill_table)) {
    team_skill_dt <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      WITH latest AS (
        SELECT batting_team_id, bowling_team_id, match_date,
               batting_team_runs_skill, batting_team_wicket_skill,
               bowling_team_runs_skill, bowling_team_wicket_skill,
               ROW_NUMBER() OVER (PARTITION BY batting_team_id, match_date ORDER BY delivery_id DESC) AS rn
        FROM %s)
      SELECT * FROM latest WHERE rn = 1", team_skill_table)))
    team_skill_dt[, match_date := as.Date(match_date)]
    # Since 2026-10-13 features look teams up by composite id. A table (or
    # prediction cache) still keyed by name would match nothing and give every
    # team a neutral 0 with no error, so refuse it.
    legacy <- !is_composite_team_id(team_skill_dt$batting_team_id)
    if (any(legacy)) {
      cli::cli_abort(c(
        "{team_skill_table} keys {sum(legacy)} row(s) by team name (e.g. {.val {team_skill_dt$batting_team_id[legacy][1]}}), not composite id.",
        "i" = "Rebuild it with FORCE_FULL in 02_calculate_team_skill_indices.R, then refresh the prediction cache."
      ))
    }
    data.table::setkey(team_skill_dt, batting_team_id, match_date)
  } else {
    team_skill_dt <- data.table::data.table(batting_team_id = character())
    missing <- c(missing, team_skill_table)
  }
  venue_skill_table <- paste0(format, "_venue_skill")
  if (has_rows(venue_skill_table)) {
    venue_skill_dt <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      WITH latest AS (
        SELECT venue, match_date, venue_run_rate, venue_wicket_rate, venue_boundary_rate, venue_dot_rate,
               ROW_NUMBER() OVER (PARTITION BY venue, match_date ORDER BY delivery_id DESC) AS rn
        FROM %s)
      SELECT * FROM latest WHERE rn = 1", venue_skill_table)))
    venue_skill_dt[, match_date := as.Date(match_date)]
    data.table::setkey(venue_skill_dt, venue, match_date)
  } else {
    venue_skill_dt <- data.table::data.table(venue = character())
    missing <- c(missing, venue_skill_table)
  }

  # Player skills: one row per player per match date (the skill after their
  # last delivery that day), so get_team_skills_fast() can take each player's
  # skill AS OF a match. The prediction cache holds only the latest row per
  # player, which is the same thing for an upcoming fixture.
  skill_table <- paste0(format, "_player_skill")
  if (has_rows(skill_table)) {
    batter_skills <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      WITH r AS (
        SELECT batter_id, match_date, batter_scoring_index, batter_survival_rate, batter_balls_faced,
               ROW_NUMBER() OVER (PARTITION BY batter_id, match_date ORDER BY delivery_id DESC) AS rn
        FROM %s WHERE batter_id IS NOT NULL)
      SELECT batter_id AS player_id, match_date AS skill_date, batter_scoring_index AS scoring_index,
             batter_survival_rate AS survival_rate, batter_balls_faced AS balls_faced
      FROM r WHERE rn = 1", skill_table)))
    bowler_skills <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      WITH r AS (
        SELECT bowler_id, match_date, bowler_economy_index, bowler_strike_rate, bowler_balls_bowled,
               ROW_NUMBER() OVER (PARTITION BY bowler_id, match_date ORDER BY delivery_id DESC) AS rn
        FROM %s WHERE bowler_id IS NOT NULL)
      SELECT bowler_id AS player_id, match_date AS skill_date, bowler_economy_index AS economy_index,
             bowler_strike_rate AS strike_rate, bowler_balls_bowled AS balls_bowled
      FROM r WHERE rn = 1", skill_table)))
    batter_skills[, skill_date := as.Date(skill_date)]
    bowler_skills[, skill_date := as.Date(skill_date)]
    # Bridge hex8 Cricsheet skill IDs <-> numeric ESPN participation IDs when schemes differ
    if (nrow(participation_dt) > 0L) {
      if (nrow(batter_skills) > 0L) {
        bat_aligned <- align_player_id_schemes(
          batter_skills$player_id, participation_dt$batter_id,
          conn = conn, context = paste0(skill_table, " batter_skills vs participation_dt")
        )
        if (isTRUE(attr(bat_aligned, "bridged"))) {
          batter_skills[, player_id := as.character(bat_aligned)]
          data.table::setorderv(batter_skills, c("player_id", "skill_date", "balls_faced"))
          batter_skills <- unique(batter_skills, by = c("player_id", "skill_date"), fromLast = TRUE)
        }
      }
      if (nrow(bowler_skills) > 0L) {
        bwl_aligned <- align_player_id_schemes(
          bowler_skills$player_id, participation_dt$bowler_id,
          conn = conn, context = paste0(skill_table, " bowler_skills vs participation_dt")
        )
        if (isTRUE(attr(bwl_aligned, "bridged"))) {
          bowler_skills[, player_id := as.character(bwl_aligned)]
          data.table::setorderv(bowler_skills, c("player_id", "skill_date", "balls_bowled"))
          bowler_skills <- unique(bowler_skills, by = c("player_id", "skill_date"), fromLast = TRUE)
        }
      }
    }
    data.table::setkey(batter_skills, player_id, skill_date)
    data.table::setkey(bowler_skills, player_id, skill_date)
  } else {
    batter_skills <- data.table::data.table(player_id = character(), scoring_index = numeric())
    bowler_skills <- data.table::data.table(player_id = character(), economy_index = numeric())
    missing <- c(missing, skill_table)
  }

  for (nm in c("matches_dt", "team_elo_dt", "participation_dt", "venue_stats_dt")) {
    if (nrow(get(nm)) == 0) missing <- c(missing, paste0(nm, " (0 rows)"))
  }
  if (length(missing) > 0 && strict) {
    cli::cli_abort(paste0(
      "{toupper(format)} pre-match inputs missing or empty: {paste(missing, collapse = ', ')}. ",
      "Refusing to predict on default features."))
  }
  if (length(missing) > 0) {
    cli::cli_alert_warning(paste0(
      "{toupper(format)} pre-match inputs not available, features fall back to neutral defaults: ",
      "{paste(missing, collapse = ', ')}"))
  }
  cli::cli_alert_info(paste0(
    "{toupper(format)} inputs: {nrow(matches_dt)} matches, {nrow(team_elo_dt)} team Elo rows, ",
    "{nrow(participation_dt)} roster rows, {nrow(batter_skills)} batters, {nrow(bowler_skills)} bowlers"))

  list(matches_dt = matches_dt, team_elo_dt = team_elo_dt, participation_dt = participation_dt,
       venue_stats_dt = venue_stats_dt, team_skill_dt = team_skill_dt,
       venue_skill_dt = venue_skill_dt, batter_skills = batter_skills,
       bowler_skills = bowler_skills, missing = missing)
}


#' Build Pre-Match Features for Upcoming Fixtures
#'
#' Runs each fixture through [calc_match_features()], the builder the
#' pre-match models were trained on, using inputs from
#' [load_pre_match_inputs()].
#'
#' Fixtures often arrive without a team type (Cricinfo's fixture list has
#' none). A team's composite id depends on it, so it is resolved from the
#' team Elo history: "international" when both teams have an international id
#' with history in this format and gender, otherwise "club" when either has a
#' club id, otherwise the fixture's own value or "international". A trailing
#' " Women" is dropped from women's team names to match Cricsheet's naming.
#'
#' @param fixtures data.frame with `match_id`, `match_date`, `team1`, `team2`,
#'   `gender` and optionally `venue`, `match_type`, `team_type`, `event_name`,
#'   `event_match_number`, `event_group`, `toss_winner`, `toss_decision`.
#' @param inputs List from [load_pre_match_inputs()] for the fixtures' format.
#' @param home_lookups List from [build_home_lookups()], or NULL.
#'
#' @return data.frame, one row per fixture, with the columns
#'   [calc_match_features()] returns plus `team_type_resolved`,
#'   `team1_elo_found` / `team2_elo_found` (the team's id has rating history;
#'   FALSE means its features are defaults) and `team1_in_history` /
#'   `team2_in_history` (the team NAME appears in this format's matches).
#'   In history but no rating found means a lookup is broken.
#' @keywords internal
build_fixture_features <- function(fixtures, inputs, home_lookups = NULL) {
  fx <- data.table::as.data.table(fixtures)
  fmt <- inputs$matches_dt$format[1] %||% NA_character_
  if (is.na(fmt)) cli::cli_abort("inputs$matches_dt is empty; cannot tell the format")
  col_or <- function(x, default) if (x %in% names(fx)) fx[[x]] else rep(default, nrow(fx))

  fx[, `:=`(match_id = as.character(match_id), match_date = as.Date(match_date),
            gender = tolower(col_or("gender", NA_character_)))]
  if (anyNA(fx$gender) || anyNA(fx$match_date)) {
    cli::cli_abort("{sum(is.na(fx$gender) | is.na(fx$match_date))} fixture{?s} with no gender or date; team ids cannot be built")
  }
  # Normalize Cricinfo fixture naming & gender to Cricsheet conventions:
  # infers female gender from " Women"/"(Women)" suffixes, strips trailing
  # (NPL)/(Men)/(Women) tags, strips " Women" for female sides, and maps
  # known spelling aliases (e.g. Keralam -> Kerala).
  norm <- normalize_fixture_teams(fx$team1, fx$team2, fx$gender)
  fx[, `:=`(team1 = norm$team1, team2 = norm$team2, gender = norm$gender)]
  raw_tw <- col_or("toss_winner", NA_character_)
  if (any(!is.na(raw_tw) & nzchar(raw_tw))) {
    tw_norm <- normalize_fixture_teams(raw_tw, rep("", nrow(fx)), fx$gender)$team1
    raw_tw <- ifelse(!is.na(raw_tw) & nzchar(raw_tw), tw_norm, NA_character_)
  }
  known_ids <- unique(inputs$team_elo_dt$team_id)
  known_names <- unique(c(paste(inputs$matches_dt$team1, inputs$matches_dt$gender),
                          paste(inputs$matches_dt$team2, inputs$matches_dt$gender)))
  given_type <- col_or("team_type", NA_character_)
  fx[, team_type := mapply(function(t1, t2, g, given) {
    intl <- make_team_id_vec(c(t1, t2), g, fmt, "international")
    club <- make_team_id_vec(c(t1, t2), g, fmt, "club")
    if (all(intl %in% known_ids)) "international"
    else if (any(club %in% known_ids)) "club"
    else if (!is.na(given)) given
    else "international"
  }, team1, team2, gender, given_type)]
  fx[, `:=`(
    match_type = col_or("match_type", NA_character_), venue = col_or("venue", NA_character_),
    event_name = col_or("event_name", NA_character_),
    event_match_number = col_or("event_match_number", NA_integer_),
    event_group = col_or("event_group", NA_character_),
    toss_winner = raw_tw,
    toss_decision = col_or("toss_decision", NA_character_),
    season = NA_character_, outcome_winner = NA_character_, outcome_winner_id = NA_character_,
    format = fmt,
    team1_id = make_team_id_vec(team1, gender, fmt, team_type),
    team2_id = make_team_id_vec(team2, gender, fmt, team_type))]

  # calc_match_features() looks rows up by index in one table; history rows
  # (training uses matches with a result) plus the fixtures appended at the end.
  # (Test keeps draws, as training does.)
  hist <- if (fmt == "test") inputs$matches_dt[!is.na(match_date)] else
    inputs$matches_dt[!is.na(outcome_winner) & outcome_winner != ""]
  keep <- intersect(names(hist), names(fx))
  all_rows <- data.table::rbindlist(list(hist[, ..keep], fx[, ..keep]), use.names = TRUE)
  offset <- nrow(hist)

  rows <- lapply(seq_len(nrow(fx)), function(k) {
    out <- calc_match_features(offset + k, all_rows, inputs$team_elo_dt, inputs$batter_skills,
                               inputs$bowler_skills, inputs$participation_dt,
                               inputs$venue_stats_dt, inputs$team_skill_dt,
                               inputs$venue_skill_dt, home_lookups = home_lookups)
    out$team_type_resolved <- fx$team_type[k]
    out$team1_elo_found <- fx$team1_id[k] %in% known_ids
    out$team2_elo_found <- fx$team2_id[k] %in% known_ids
    out$team1_in_history <- paste(fx$team1[k], fx$gender[k]) %in% known_names
    out$team2_in_history <- paste(fx$team2[k], fx$gender[k]) %in% known_names
    out
  })
  data.table::rbindlist(rows, fill = TRUE)
}


#' Mirror prepared pre-match feature frame (swap Team 1 <-> Team 2)
#'
#' Ensures orientation-invariant serving for unmirrored XGBoost models and
#' cancels pre-toss `team1_won_toss = 0` encoding bias.
#'
#' @param prepared data.frame output of [prepare_prediction_features()].
#' @param toss_known Logical vector indicating rows where toss is genuinely known.
#' @keywords internal
.mirror_prepared_prematch_features <- function(prepared, toss_known = rep(FALSE, nrow(prepared))) {
  m <- prepared
  swap_pairs <- list(
    c("team1_elo_scaled", "team2_elo_scaled"),
    c("team1_form", "team2_form")
  )
  for (pr in swap_pairs) {
    if (all(pr %in% names(m))) {
      tmp <- m[[pr[1]]]
      m[[pr[1]]] <- m[[pr[2]]]
      m[[pr[2]]] <- tmp
    }
  }
  neg_cols <- c(
    "elo_diff_result", "form_diff", "h2h_advantage",
    "bat_scoring_diff", "bat_scoring_top5_diff", "bat_survival_diff",
    "bowl_economy_diff", "bowl_economy_top5_diff", "bowl_strike_diff",
    "overall_bat_advantage", "overall_bowl_advantage",
    "team_runs_skill_diff", "team_wicket_skill_diff",
    "bat_advantage_high_scoring", "total_advantage",
    "team1_is_home", "predicted_margin"
  )
  for (nc in intersect(neg_cols, names(m))) {
    m[[nc]] <- -as.numeric(m[[nc]])
  }
  # Flip toss ownership only when toss is genuinely known (when unknown, both
  # orientations keep team1_won_toss = 0 so averaging cancels the 0-encoding bias)
  if ("team1_won_toss" %in% names(m) && any(toss_known)) {
    tk <- which(toss_known)
    m$team1_won_toss[tk] <- 1 - as.numeric(m$team1_won_toss[tk])
    if ("toss_chose_bat_first" %in% names(m) && "toss_elect_bat" %in% names(m)) {
      m$toss_chose_bat_first[tk] <- m$team1_won_toss[tk] * as.numeric(m$toss_elect_bat[tk])
    }
    if ("toss_venue_interaction" %in% names(m) && "venue_chase_success_rate" %in% names(m)) {
      m$toss_venue_interaction[tk] <- m$team1_won_toss[tk] * (as.numeric(m$venue_chase_success_rate[tk]) - 0.5)
    }
  }
  m
}

#' Predict Fixture Win Probabilities from Pre-Match Features
#'
#' Applies a two-stage pre-match model to rows from [build_fixture_features()].
#' Binary models (T20, ODI) give P(team1 wins). The Test model is 3-class
#' (team1 win, draw, team2 win); xgboost 3.x returns that as an n x 3 matrix,
#' which is used as is (reshaping it again with `byrow = TRUE` scrambles the
#' classes).
#'
#' @param features data.frame from [build_fixture_features()].
#' @param model xgb.Booster win-probability model.
#' @param margin_model xgb.Booster margin model, or NULL (then the model gets
#'   no `predicted_margin` and a warning is given).
#' @param mirror Logical. If TRUE (default), averages predictions across both
#'   team orientations to cancel unmirrored orientation bias.
#'
#' @return data.frame with `match_id`, `team1_win_prob`, `draw_prob`,
#'   `team2_win_prob` (draw_prob is 0 for binary models).
#' @keywords internal
predict_fixture_probs <- function(features, model, margin_model = NULL, mirror = TRUE) {
  feats_df <- as.data.frame(features)
  prepared <- prepare_prediction_features(feats_df)

  score_one <- function(prep_df) {
    if (!is.null(margin_model)) {
      prep_df$predicted_margin <- get_margin_prediction(prep_df, margin_model)
      cols <- get_prediction_feature_cols_full()
    } else {
      cols <- get_prediction_feature_cols()
    }
    X <- as.matrix(prep_df[, cols, drop = FALSE])
    X[is.na(X)] <- 0
    stats::predict(model, xgboost::xgb.DMatrix(X))
  }

  if (is.null(margin_model)) {
    cli::cli_alert_warning("No margin model: predicting without predicted_margin, which the model was trained with")
  }
  raw <- score_one(prepared)
  is_three_way <- is.matrix(raw) || length(raw) == 3L * nrow(prepared)

  if (isTRUE(mirror)) {
    toss_known <- if ("toss_winner" %in% names(feats_df)) {
      !is.na(feats_df$toss_winner) & nzchar(trimws(as.character(feats_df$toss_winner)))
    } else {
      rep(FALSE, nrow(prepared))
    }
    mirrored <- .mirror_prepared_prematch_features(prepared, toss_known = toss_known)
    raw_rev <- score_one(mirrored)
    if (is_three_way) {
      P1 <- if (is.matrix(raw)) raw else matrix(raw, ncol = 3, byrow = TRUE)
      P2 <- if (is.matrix(raw_rev)) raw_rev else matrix(raw_rev, ncol = 3, byrow = TRUE)
      P <- cbind(
        0.5 * (P1[, 1] + P2[, 3]),
        0.5 * (P1[, 2] + P2[, 2]),
        0.5 * (P1[, 3] + P2[, 1])
      )
      rs <- rowSums(P)
      P <- P / ifelse(rs > 0, rs, 1)
      return(data.frame(match_id = features$match_id, team1_win_prob = P[, 1], draw_prob = P[, 2],
                        team2_win_prob = P[, 3]))
    } else {
      p1 <- 0.5 * (as.numeric(raw) + (1 - as.numeric(raw_rev)))
      return(data.frame(match_id = features$match_id, team1_win_prob = p1, draw_prob = 0,
                        team2_win_prob = 1 - p1))
    }
  }

  if (is_three_way) {
    P <- if (is.matrix(raw)) raw else matrix(raw, ncol = 3, byrow = TRUE)
    data.frame(match_id = features$match_id, team1_win_prob = P[, 1], draw_prob = P[, 2],
               team2_win_prob = P[, 3])
  } else {
    data.frame(match_id = features$match_id, team1_win_prob = raw, draw_prob = 0,
               team2_win_prob = 1 - raw)
  }
}


#' Check Live Fixture Features Before Publishing
#'
#' Reports, per format, how many fixtures have rating history for both teams,
#' and aborts when teams that DO appear in the match history were not found in
#' the ratings. Teams absent from the history entirely (the Ranji Trophy,
#' under-19 sides) legitimately get default features; a known team defaulting
#' means a lookup broke, which is how the live predictions went flat unnoticed
#' until 2026-10-13.
#'
#' @param features data.frame from [build_fixture_features()], with a `format`
#'   column added.
#' @param max_broken_share Numeric. Largest allowed share, per format, of
#'   in-history teams with no rating found.
#'
#' @return Invisibly, a data.frame with one row per format: `fixtures`,
#'   `both_rated`, `teams_in_history`, `in_history_unrated`.
#' @keywords internal
check_fixture_coverage <- function(features, max_broken_share = 0.1) {
  need <- c("format", "team1_elo_found", "team2_elo_found", "team1_in_history", "team2_in_history")
  stopifnot(nrow(features) > 0, all(need %in% names(features)))
  rows <- lapply(split(features, features$format), function(f) {
    in_hist <- c(f$team1_in_history, f$team2_in_history)
    found <- c(f$team1_elo_found, f$team2_elo_found)
    data.frame(format = f$format[1], fixtures = nrow(f),
               both_rated = sum(f$team1_elo_found & f$team2_elo_found),
               teams_in_history = sum(in_hist), in_history_unrated = sum(in_hist & !found))
  })
  cov <- do.call(rbind, rows)
  for (i in seq_len(nrow(cov))) {
    cli::cli_alert_info(paste0(
      "{toupper(cov$format[i])}: {cov$both_rated[i]}/{cov$fixtures[i]} fixtures rated for both teams; ",
      "{cov$in_history_unrated[i]} of {cov$teams_in_history[i]} known teams unrated"))
  }
  bad <- cov[cov$in_history_unrated > max_broken_share * cov$teams_in_history, , drop = FALSE]
  if (nrow(bad) > 0) {
    cli::cli_abort(paste0(
      "Teams in the match history but with no rating found: ",
      paste(sprintf("%s %d of %d", toupper(bad$format), bad$in_history_unrated, bad$teams_in_history), collapse = ", "),
      ". A team lookup is probably broken; not publishing."))
  }
  invisible(cov)
}


#' Drop Fixtures With an Unrated Team Before Publishing
#'
#' A fixture where either team has no rating history is priced off default
#' features, so its "favourite" is an artefact: on 2026-11-06 Zimbabwe v
#' Afghanistan was published as 87.4% Zimbabwe because Afghanistan is missing
#' from the Cricsheet data (#89). [check_fixture_coverage()] only aborts for
#' teams that DO appear in the match history, so teams with no history at all
#' (Afghanistan, under-19 and "A" sides, domestic provinces) passed silently.
#' This removes those fixtures from the published set and warns, naming every
#' team and format, so the gap is visible in the run log instead of on a page.
#'
#' Rows are dropped rather than given NA probabilities because the accuracy
#' tracker sums and logs `predicted_winner`/`team1_win_prob` without NA
#' handling.
#'
#' @param features data.frame with `format`, `team1`, `team2`, `team1_elo_found`,
#'   `team2_elo_found`, `team1_in_history`, `team2_in_history`.
#'
#' A team that IS in the match history but has no rating suggests a broken
#' team lookup. [check_fixture_coverage()] aborts when that passes its
#' per-format share; below it those fixtures are withheld too and named on a
#' separate line. The function aborts when no fixture is left, so an empty file
#' is never published over the last good one.
#'
#' @return The rows of `features` where both teams have a rating.
#' @keywords internal
drop_unrated_fixtures <- function(features) {
  need <- c("format", "team1", "team2", "team1_elo_found", "team2_elo_found",
            "team1_in_history", "team2_in_history")
  stopifnot(all(need %in% names(features)))
  rated <- features$team1_elo_found & features$team2_elo_found
  rated <- !is.na(rated) & rated
  dropped <- features[!rated, , drop = FALSE]
  if (nrow(dropped) > 0) {
    unrated <- rbind(
      data.frame(format = dropped$format, team = dropped$team1, found = dropped$team1_elo_found,
                 in_history = dropped$team1_in_history),
      data.frame(format = dropped$format, team = dropped$team2, found = dropped$team2_elo_found,
                 in_history = dropped$team2_in_history))
    # NA flags count as "not found" / "not in history", never as a dropped row
    # of NAs: `!NA` is NA, and subsetting by it inserts an all-NA row.
    unrated <- unrated[!(unrated$found %in% TRUE), , drop = FALSE]
    unrated$in_history <- unrated$in_history %in% TRUE
    unrated <- unique(unrated[order(unrated$format, unrated$team), , drop = FALSE])
    # A team that IS in the match history but has no rating points at a broken
    # lookup. check_fixture_coverage() (run before this) already aborts when
    # that exceeds its max_broken_share per format; below it, a few such teams
    # are tolerated on purpose so one glitch does not block every prediction.
    # Here they are withheld like the rest, but named on their own line so the
    # possible lookup break is visible.
    broken <- unrated[unrated$in_history, , drop = FALSE]
    if (nrow(broken) > 0) {
      cli::cli_alert_danger(paste0(
        "In the match history but no rating (possible broken team lookup): ",
        paste(sprintf("%s %s", toupper(broken$format), broken$team), collapse = "; ")))
    }
    lines <- sprintf("%s %s (%s)", toupper(unrated$format), unrated$team,
                     ifelse(unrated$in_history, "in match history but no rating", "no match history"))
    cli::cli_alert_warning(paste0(
      "Withholding {nrow(dropped)} of {nrow(features)} fixture{?s}: a team has no rating, ",
      "so the prediction would be priced off default features."))
    cli::cli_alert_warning("Unrated teams: {paste(lines, collapse = '; ')}")
  }
  out <- features[rated, , drop = FALSE]
  if (nrow(out) == 0) {
    cli::cli_abort("All {nrow(features)} fixture{?s} lack a rating for a team; refusing to publish an empty predictions file.")
  }
  out
}
