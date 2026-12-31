# Layer 4: Unified Team BOUNCER Ratings & Format-Specific Causal Venue Profiles (v3)
#
# Clean-sheet v3 team and venue layer:
# - classify_cricket_team_type() / get_cricket_team_tier_priors():
#     Fixes mislabelled domestic/provincial teams (Opus Red-Team Finding #1).
# - calculate_team_ratings_v3():
#     3-pillar unified team rating (Runs / Match):
#       Pillar 1: Two-Horizon Ridge Bradley-Terry (R/ridge_team_strength.R)
#       Pillar 2: Separated Team Batting & Bowling RAA (fixes Opus Red-Team Finding #5)
#       Pillar 3: Bottom-Up Expected XI rating from player_ratings_v3
# - predict_team_matchup_v3():
#     Strictly antisymmetric tempered win probability via predict_cricket_tempered().
# - calculate_venue_profiles_v3() / get_venue_profile_or_default():
#     Format- & gender-specific causal Empirical-Bayes venue profiles with
#     par_score, run_factor, wicket_factor, pace_vs_spin_edge, chase_bias / draw_rate
#     (fixes Opus Red-Team Finding #9 — zero T20 160 defaults in ODI/Test).

# ============================================================================
# INTERNAL CONSTANTS & LOOKUPS
# ============================================================================

.V3_FULL_MEMBERS <- c(
  "Australia", "England", "India", "New Zealand", "Pakistan",
  "South Africa", "Sri Lanka", "West Indies", "Bangladesh",
  "Zimbabwe", "Ireland", "Afghanistan"
)

.V3_INTERNATIONAL_TEAMS <- c(
  .V3_FULL_MEMBERS,
  "Scotland", "Netherlands", "Namibia", "Nepal", "Oman",
  "United Arab Emirates", "United States of America", "Canada",
  "Papua New Guinea", "Hong Kong", "Malaysia", "Uganda", "Kenya",
  "Thailand", "Rwanda", "Singapore", "Bahrain", "Indonesia", "Tanzania",
  "Nigeria", "Kuwait", "Qatar", "Germany", "Botswana", "Japan", "Denmark",
  "Jersey", "Italy", "Vanuatu", "Bermuda", "Cayman Islands", "Guernsey",
  "Austria", "Belgium", "France", "Spain", "Portugal", "Norway", "Sweden",
  "Finland", "Czech Republic", "Romania", "Bulgaria", "Malta", "Gibraltar",
  "Isle of Man", "Luxembourg", "Switzerland", "Estonia", "Hungary", "Greece",
  "Croatia", "Cyprus", "Serbia", "Slovenia", "Turkey", "Israel",
  "Saudi Arabia", "Maldives", "Bhutan", "China", "South Korea", "Myanmar",
  "Cambodia", "Philippines", "Fiji", "Samoa", "Cook Islands", "Argentina",
  "Brazil", "Chile", "Mexico", "Panama", "Belize", "Costa Rica", "Bahamas",
  "Suriname", "Peru", "Turks and Caicos Island", "Sierra Leone", "Ghana",
  "Malawi", "Mozambique", "Cameroon", "Lesotho", "Eswatini", "Swaziland",
  "Gambia", "Ivory Coast", "Mali", "Seychelles", "St Helena", "Zambia",
  "Uzbekistan", "Iran", "Timor-Leste", "Mongolia",
  "ICC World XI", "Asia XI", "Africa XI"
)

.V3_FRANCHISE_EVENT_REGEX <- paste(c(
  "Indian Premier League",
  "Big Bash League",
  "Pakistan Super League",
  "Caribbean Premier League",
  "\\bSA20\\b",
  "Mzansi Super League",
  "International League T20",
  "\\bILT20\\b",
  "Major League Cricket",
  "Lanka Premier League",
  "Bangladesh Premier League",
  "Vitality Blast",
  "NatWest T20 Blast",
  "Friends Life t20",
  "Super Smash",
  "HRV Twenty20",
  "HRV Cup",
  "The Hundred",
  "Women's Premier League",
  "Women's T20 Challenge",
  "Women's Cricket Super League",
  "Charlotte Edwards Cup",
  "CSA T20 Challenge",
  "Ram Slam T20",
  "MiWAY T20",
  "CSA Pro20",
  "Nepal Premier League",
  "FairBreak",
  "European T20 Premier League",
  "Global T20",
  "T20 Blaze",
  "Champions League Twenty20",
  "New Zealand Cricket Women's Twenty20"
), collapse = "|")

.V3_DOMESTIC_EVENT_REGEX <- paste(c(
  "Ranji Trophy",
  "Duleep Trophy",
  "Irani Cup",
  "Vijay Hazare",
  "Deodhar Trophy",
  "Syed Mushtaq Ali",
  "Sheffield Shield",
  "County Championship",
  "Bob Willis Trophy",
  "Plunket Shield",
  "Logan Cup",
  "Pro50",
  "Ford Trophy",
  "One-Day Cup",
  "The Marsh Cup",
  "Marsh Cup",
  "Rachael Heyhoe Flint",
  "Heyhoe Flint",
  "Major Clubs",
  "Major League Tournament",
  "Inter-Provincial",
  "Super50",
  "Regional Four Day",
  "Quaid-e-Azam",
  "CSA 4-Day",
  "CSA Provincial",
  "Momentum One Day",
  "Currie Cup",
  "National Cricket League",
  "Bangladesh Cricket League",
  "Dhaka Premier",
  "Hallyburton Johnstone",
  "Senior Women's",
  "Inter State"
), collapse = "|")

.V3_DOMESTIC_TEAMS <- c(
  # Indian Ranji / domestic sides
  "Tamil Nadu", "Railways", "Mumbai", "Karnataka", "Delhi", "Bengal",
  "Saurashtra", "Vidarbha", "Madhya Pradesh", "Gujarat", "Baroda",
  "Maharashtra", "Punjab", "Haryana", "Rajasthan", "Uttar Pradesh",
  "Hyderabad (India)", "Andhra", "Kerala", "Odisha", "Jharkhand",
  "Assam", "Himachal", "Himachal Pradesh", "Jammu & Kashmir", "Services",
  "Goa", "Tripura", "Bihar", "Chhattisgarh", "Uttarakhand", "Chandigarh",
  "Puducherry", "Manipur", "Meghalaya", "Mizoram", "Nagaland", "Sikkim",
  "Arunachal Pradesh", "Rest of India", "North Zone", "South Zone",
  "East Zone", "West Zone", "Central Zone", "North East Zone",
  # Australian states
  "New South Wales", "Victoria", "Queensland", "South Australia",
  "Western Australia", "Tasmania", "Australian Capital Territory",
  "ACT Meteors", "NSW Breakers",
  # English counties & regional women's sides
  "Yorkshire", "Lancashire", "Surrey", "Kent", "Essex", "Middlesex",
  "Somerset", "Sussex", "Hampshire", "Warwickshire", "Nottinghamshire",
  "Durham", "Gloucestershire", "Glamorgan", "Worcestershire",
  "Derbyshire", "Leicestershire", "Northamptonshire",
  "Marylebone Cricket Club", "Central Sparks", "Northern Diamonds",
  "North West Thunder", "South East Stars", "Southern Vipers",
  "The Blaze", "Western Storm",
  # NZ domestic provinces
  "Auckland", "Canterbury", "Central Districts", "Northern Districts",
  "Otago", "Wellington",
  # Irish inter-provincial
  "Leinster Lightning", "Northern Knights", "North-West Warriors",
  "Munster Reds", "Typhoons", "Dragons",
  # Zimbabwe / SA / WI domestic provinces
  "Mashonaland Eagles", "Matabeleland Tuskers", "Mid West Rhinos",
  "Mountaineers", "Southern Rocks", "Gauteng", "KwaZulu-Natal",
  "Northerns", "Western Province", "Eastern Province", "Free State",
  "North West", "Border", "Easterns", "South Western Districts",
  "Limpopo", "Mpumalanga", "Guyana", "Jamaica", "Trinidad & Tobago",
  "Leeward Islands", "Windward Islands", "Combined Campuses and Colleges"
)

.V3_FRANCHISE_TEAM_REGEX <- paste(c(
  "Super Kings", "Mumbai Indians", "Knight Riders", "Rajasthan Royals",
  "Delhi Capitals", "Delhi Daredevils", "Sunrisers", "Super Giants",
  "Gujarat Titans", "Gujarat Lions", "Royal Challengers", "Punjab Kings",
  "Kings XI Punjab", "Deccan Chargers", "Pune Warriors", "Kochi Tuskers",
  "Rising Pune", "Sixers", "Thunder$", "Scorchers", "Strikers",
  "Melbourne Stars", "Renegades", "Hurricanes", "Brisbane Heat",
  "Zalmi", "Gladiators", "Qalandars", "Sultans", "Islamabad United",
  "Karachi Kings", "Tallawahs", "Tridents", "Zouks", "Amazon Warriors",
  "Patriots", "Barbados Royals", "Saint Lucia Kings", "Falcons$",
  "MI Cape Town", "MI Emirates", "MI New York", "Paarl Royals",
  "Pretoria Capitals", "Desert Vipers", "Gulf Giants", "Dubai Capitals",
  "Sharjah Warriors", "Unicorns", "Orcas", "Washington Freedom",
  "Oval Invincibles", "Trent Rockets", "Southern Brave", "Welsh Fire",
  "Manchester Originals", "Birmingham Phoenix", "London Spirit",
  "Northern Superchargers", "UP Warriorz", "Trailblazers", "Supernovas",
  "Velocity", "Firebirds", "Aces", "Hearts", "Stags", "Hinds",
  "Magicians", "Volts", "Knights$", "Dolphins", "Cobras", "Lions$",
  "Tuskers", "Rocks$", "Titans$", "Warriors$", "Bears", "Sharks",
  "Foxes", "Eagles$", "Rapids", "Steelbacks", "Outlaws", "Pears",
  "Lightning$", "Vipers$", "Diamonds$", "Storm$", "Sparks$",
  "Comilla Victorians", "Dhaka ", "Sylhet ", "Chattogram ", "Rangpur ",
  "Khulna ", "Fortune Barishal", "Durdanto ", "Jaffna ", "Colombo Strikers",
  "Galle ", "Kandy ", "Dambulla "
), collapse = "|")

.V3_FORMAT_DEFAULTS <- list(
  t20 = list(
    male   = list(par_score = 165.0, runs_per_logit = 14.0, home_adv = 0.12,
                  margin_scale = 30.0, wkt_runs = 6.0, min_overs = 15.0,
                  boundary_rate = 0.165, dot_rate = 0.36, draw_rate = NA_real_,
                  prior_balls_style = 60.0),
    female = list(par_score = 130.0, runs_per_logit = 14.0, home_adv = 0.12,
                  margin_scale = 30.0, wkt_runs = 5.0, min_overs = 15.0,
                  boundary_rate = 0.115, dot_rate = 0.43, draw_rate = NA_real_,
                  prior_balls_style = 60.0)
  ),
  odi = list(
    male   = list(par_score = 255.0, runs_per_logit = 28.0, home_adv = 0.22,
                  margin_scale = 65.0, wkt_runs = 12.0, min_overs = 35.0,
                  boundary_rate = 0.095, dot_rate = 0.51, draw_rate = NA_real_,
                  prior_balls_style = 150.0),
    female = list(par_score = 225.0, runs_per_logit = 28.0, home_adv = 0.22,
                  margin_scale = 65.0, wkt_runs = 10.0, min_overs = 35.0,
                  boundary_rate = 0.085, dot_rate = 0.55, draw_rate = NA_real_,
                  prior_balls_style = 150.0)
  ),
  test = list(
    male   = list(par_score = 330.0, runs_per_logit = 65.0, home_adv = 0.45,
                  margin_scale = 150.0, wkt_runs = 25.0, min_overs = 30.0,
                  boundary_rate = 0.068, dot_rate = 0.72, draw_rate = 0.22,
                  prior_balls_style = 300.0),
    female = list(par_score = 285.0, runs_per_logit = 65.0, home_adv = 0.45,
                  margin_scale = 150.0, wkt_runs = 22.0, min_overs = 30.0,
                  boundary_rate = 0.058, dot_rate = 0.76, draw_rate = 0.40,
                  prior_balls_style = 300.0)
  )
)

.v3_format_match_types <- function(format) {
  switch(format,
    t20  = c("t20", "it20"),
    odi  = c("odi", "odm"),
    test = c("test", "mdm")
  )
}

.v3_sql_quote <- function(x) {
  paste0("'", gsub("'", "''", x, fixed = TRUE), "'")
}

.v3_classify_bowling_style <- function(style) {
  s <- tolower(trimws(as.character(style)))
  out <- rep(NA_character_, length(s))
  valid <- !is.na(s) & nzchar(s)
  if (!any(valid)) return(out)

  pace_codes <- c("rf", "rfm", "rmf", "rm", "rsm", "lf", "lfm", "lmf", "lm", "lsm")
  spin_codes <- c("ob", "lb", "lbg", "sla", "lws", "rs", "ls", "obg", "slw")

  sv <- s[valid]
  is_pace <- sv %in% pace_codes | grepl("fast|medium|seam|pace", sv)
  is_spin <- sv %in% spin_codes | grepl("break|spin|orthodox|googly|chinaman|wrist|slow", sv)
  # Ensure "slow-medium" (rsm/lsm) stays pace and not spin
  is_spin <- is_spin & !is_pace

  res <- rep(NA_character_, length(sv))
  res[is_pace] <- "pace"
  res[is_spin] <- "spin"
  out[valid] <- res
  out
}

.v3_load_player_details <- function(player_details = NULL, conn = NULL) {
  if (!is.null(player_details)) {
    dt <- data.table::as.data.table(player_details)
    if (all(c("player_id", "bowling_style") %in% names(dt))) {
      return(unique(dt[!is.na(bowling_style) & nzchar(bowling_style),
                       .(player_id = as.character(player_id),
                         bowling_style = as.character(bowling_style))],
                    by = "player_id"))
    }
    return(data.table::data.table(player_id = character(), bowling_style = character()))
  }

  # Locate bouncer_player_details.parquet:
  # 1) Prefer sibling/directory of the active DuckDB file (works regardless of getwd())
  # 2) Fallback to find_bouncerdata_dir()
  candidate_dirs <- character()
  if (!is.null(conn)) {
    db_files <- tryCatch(DBI::dbGetQuery(conn, "PRAGMA database_list")$file, error = function(e) character())
    db_files <- db_files[!is.na(db_files) & nzchar(db_files) & db_files != ":memory:"]
    if (length(db_files) > 0L) {
      candidate_dirs <- c(candidate_dirs, unique(dirname(db_files)))
    }
  }
  data_dir <- tryCatch(find_bouncerdata_dir(), error = function(e) NULL)
  if (!is.null(data_dir) && nzchar(data_dir)) {
    candidate_dirs <- unique(c(candidate_dirs, data_dir))
  }

  candidates <- character()
  for (d in candidate_dirs) {
    candidates <- c(
      candidates,
      file.path(d, "blog", "bouncer_player_details.parquet"),
      file.path(d, "source", "bouncer_player_details.parquet")
    )
  }
  candidates <- unique(candidates[file.exists(candidates)])
  if (!length(candidates)) {
    return(data.table::data.table(player_id = character(), bowling_style = character()))
  }

  parts <- lapply(candidates, function(p) {
    df <- tryCatch({
      if (requireNamespace("arrow", quietly = TRUE)) {
        arrow::read_parquet(p, col_select = c("player_id", "bowling_style"))
      } else if (!is.null(conn)) {
        DBI::dbGetQuery(conn, sprintf(
          "SELECT player_id, bowling_style FROM read_parquet(%s)",
          .v3_sql_quote(normalizePath(p, winslash = "/"))
        ))
      } else {
        NULL
      }
    }, error = function(e) NULL)
    if (is.null(df)) return(NULL)
    dt <- data.table::as.data.table(df)
    dt[!is.na(bowling_style) & nzchar(bowling_style),
       .(player_id = as.character(player_id),
         bowling_style = as.character(bowling_style))]
  })
  parts <- Filter(Negate(is.null), parts)
  if (!length(parts)) {
    return(data.table::data.table(player_id = character(), bowling_style = character()))
  }
  combined <- data.table::rbindlist(parts, use.names = TRUE)
  unique(combined, by = "player_id")
}

.v3_load_venue_aliases <- function(conn) {
  if (is.null(conn) || !table_exists(conn, "venue_aliases")) {
    return(data.table::data.table(alias = character(), canonical_venue = character(), country = character()))
  }
  va <- tryCatch(
    data.table::as.data.table(DBI::dbGetQuery(conn, "SELECT alias, canonical_venue, country FROM main.venue_aliases")),
    error = function(e) {
      tryCatch(
        data.table::as.data.table(DBI::dbGetQuery(conn, "SELECT alias, canonical_venue FROM main.venue_aliases")),
        error = function(e2) data.table::data.table(alias = character(), canonical_venue = character())
      )
    }
  )
  if (!"country" %in% names(va)) va[, country := NA_character_]
  va
}


# ============================================================================
# 1. TEAM TYPE CLASSIFICATION & TIER PRIORS
# ============================================================================

#' Classify Cricket Team / Fixture Type (International, Franchise, or Domestic)
#'
#' Accurately classifies cricket teams and matches into `"international"`,
#' `"franchise"`, or `"domestic"`, resolving historical misclassifications
#' where domestic first-class sides (e.g. Ranji Trophy Tamil Nadu / Railways,
#' Sheffield Shield, County Championship, provincial women's sides) were
#' labelled `team_type = "international"`.
#'
#' @param team_name Character vector of team names.
#' @param event_name Optional character vector of event/tournament names (length 1 or `length(team_name)`).
#' @param match_type Optional character vector of match types (`"T20"`, `"IT20"`, `"ODI"`, `"ODM"`, `"Test"`, `"MDM"`).
#' @param db_team_type Optional character vector of raw database `team_type` values (`"international"`, `"club"`).
#'
#' @return Character vector of `"international"`, `"franchise"`, or `"domestic"`.
#' @export
classify_cricket_team_type <- function(team_name,
                                       event_name = NULL,
                                       match_type = NULL,
                                       db_team_type = NULL) {
  n <- length(team_name)
  if (n == 0L) return(character(0))

  recycle_chr <- function(x, n) {
    if (is.null(x)) return(rep(NA_character_, n))
    x <- as.character(x)
    if (length(x) == 1L) rep(x, n) else x
  }

  tn <- trimws(as.character(team_name))
  ev <- trimws(recycle_chr(event_name, n))
  mt <- tolower(trimws(recycle_chr(match_type, n)))
  db <- tolower(trimws(recycle_chr(db_team_type, n)))

  ev_safe <- ifelse(is.na(ev), "", ev)
  tn_safe <- ifelse(is.na(tn), "", tn)

  is_fran_ev <- grepl(.V3_FRANCHISE_EVENT_REGEX, ev_safe, ignore.case = TRUE)
  is_dom_ev  <- grepl(.V3_DOMESTIC_EVENT_REGEX, ev_safe, ignore.case = TRUE)
  is_intl_ev <- grepl(
    "ICC |World Cup|World Twenty20|Champions Trophy|Asia Cup|Tour of|in (India|Australia|England|Pakistan|South Africa|New Zealand|Sri Lanka|West Indies|Bangladesh|Zimbabwe|Ireland|Afghanistan|United Arab Emirates)|Tri-Nation|Quadrangular|Bilateral|Ashes|Border-Gavaskar|Trans-Tasman|Chappell-Hadlee|Wisden Trophy|Frank Worrell|Basil D'Oliveira|Warne-Muralitharan|Pataudi Trophy|Kwibuka|Valletta Cup|Continental Cup|Commonwealth Games|ACC |Asian Cricket Council|East Asia Cup|Gulf T20I|West Africa Trophy|CWC Challenge|World Cricket League|Intercontinental Cup|Intercontinental Shield",
    ev_safe, ignore.case = TRUE
  ) & !is_fran_ev & !is_dom_ev

  # Strip trailing " Women" or " Under-19s" when checking national vs domestic identity
  is_dev_team <- grepl(
    "(\\bA$|\\bB$|\\bXI$|Under-19|U19|Board President|Development|Academy|Emerging|Select|Invitation|Chairman|Governor|President's)",
    tn_safe, ignore.case = TRUE
  ) & !(tn_safe %in% c("ICC World XI", "Asia XI", "Africa XI"))

  tn_base <- trimws(sub("\\s+Women$", "", tn_safe, ignore.case = TRUE))
  is_dom_team  <- (tn_safe %in% .V3_DOMESTIC_TEAMS) | (tn_base %in% .V3_DOMESTIC_TEAMS) | is_dev_team
  is_intl_team <- ((tn_safe %in% .V3_INTERNATIONAL_TEAMS) | (tn_base %in% .V3_INTERNATIONAL_TEAMS)) & !is_dev_team
  is_fran_team <- grepl(.V3_FRANCHISE_TEAM_REGEX, tn_safe, ignore.case = TRUE)

  # Barbados is an international side in Commonwealth Games T20I, otherwise domestic/regional
  is_barbados_intl <- tolower(tn_base) == "barbados" &
    (grepl("Commonwealth Games", ev_safe, ignore.case = TRUE) | identical(db, "international"))

  out <- rep("domestic", n)

  # Priority 1: Explicit franchise events (e.g. Vitality Blast, IPL, BBL, Hundred, Super Smash)
  out[is_fran_ev] <- "franchise"

  # Priority 2: Explicit domestic events (Ranji Trophy, Sheffield Shield, County Championship,
  # Plunket Shield, Logan Cup, provincial cups — overrides mislabelled db_team_type="international")
  out[!is_fran_ev & is_dom_ev] <- "domestic"

  # Priority 3: Known domestic teams when event is NOT a franchise league
  # (catches Tamil Nadu / Railways even if event_name is NULL and db_team_type == "international")
  out[!is_fran_ev & !is_dom_ev & is_dom_team] <- "domestic"

  # Priority 4: True national teams in non-franchise, non-domestic fixtures
  is_nat_fixture <- !is_fran_ev & !is_dom_ev & !is_dom_team &
    (is_intl_team | is_barbados_intl) &
    (is_intl_ev | is.na(db) | db == "international" | mt %in% c("test", "odi", "it20"))
  out[is_nat_fixture] <- "international"

  # Priority 5: Franchise team names when event_name is missing/unrecognized
  rem <- !is_fran_ev & !is_dom_ev & !is_dom_team & !is_nat_fixture
  out[rem & is_fran_team] <- "franchise"

  # Priority 6: Unrecognized team in an international event with db_team_type == "international"
  rem2 <- rem & !is_fran_team
  out[rem2 & is_intl_ev & (is.na(db) | db == "international") & !is_dev_team] <- "international"

  # Priority 7: Remaining club T20 teams without domestic event indicators
  rem3 <- rem2 & !(is_intl_ev & (is.na(db) | db == "international") & !is_dev_team)
  out[rem3 & !is.na(db) & db == "international" & mt %in% c("test", "odi", "it20") & !is_dev_team] <- "international"

  out
}


#' Assign Tier Priors for Cricket Ridge Bradley-Terry
#'
#' Maps teams to prior log-odds means (`mu0`) for [fit_cricket_ridge_bt()]:
#' Full Member international (`+0.45`), Associate international (`-0.45`),
#' and Franchise / Domestic (`0.0`).
#'
#' @param team_names Character vector of unique team names.
#' @param team_types Optional character vector of team types from [classify_cricket_team_type()].
#'   Computed automatically if `NULL`.
#' @param event_names,match_types,db_team_types Optional vectors passed to
#'   [classify_cricket_team_type()] when `team_types` is `NULL`.
#'
#' @return Named numeric vector of tier prior log-odds means keyed by `team_names`.
#' @export
get_cricket_team_tier_priors <- function(team_names,
                                         team_types = NULL,
                                         event_names = NULL,
                                         match_types = NULL,
                                         db_team_types = NULL) {
  tn <- as.character(team_names)
  if (length(tn) == 0L) return(stats::setNames(numeric(0), character(0)))

  if (is.null(team_types)) {
    team_types <- classify_cricket_team_type(
      tn,
      event_name = event_names,
      match_type = match_types,
      db_team_type = db_team_types
    )
  }

  tn_base <- trimws(sub("\\s+Women$", "", trimws(tn), ignore.case = TRUE))
  is_full <- tn %in% .V3_FULL_MEMBERS | tn_base %in% .V3_FULL_MEMBERS

  priors <- rep(0.0, length(tn))
  priors[team_types == "international" & is_full]  <-  0.45
  priors[team_types == "international" & !is_full] <- -0.45
  stats::setNames(priors, tn)
}


# ============================================================================
# INTERNAL CAUSAL HOME-SIDE & MARGIN HELPERS
# ============================================================================

.v3_compute_causal_home_side <- function(matches_dt, venue_aliases_dt = NULL) {
  n <- nrow(matches_dt)
  if (n == 0L) return(numeric(0))

  venues <- as.character(matches_dt$venue)
  if (!is.null(venue_aliases_dt) && nrow(venue_aliases_dt) > 0L) {
    m_va <- match(venues, venue_aliases_dt$alias)
    hit <- !is.na(m_va)
    if (any(hit)) venues[hit] <- venue_aliases_dt$canonical_venue[m_va[hit]]
  }

  # International venue -> country map (static package CSV + venue_aliases.country + causal mode)
  vc_map <- tryCatch(get_venue_country_map(), error = function(e) list())
  lower_vc <- if (length(vc_map) > 0L) {
    stats::setNames(as.character(vc_map), tolower(names(vc_map)))
  } else {
    character(0)
  }

  if (!is.null(venue_aliases_dt) && nrow(venue_aliases_dt) > 0L && "country" %in% names(venue_aliases_dt)) {
    va_c <- venue_aliases_dt[!is.na(country) & nzchar(country)]
    if (nrow(va_c) > 0L) {
      extra <- stats::setNames(va_c$country, tolower(va_c$canonical_venue))
      extra <- extra[!names(extra) %in% names(lower_vc)]
      lower_vc <- c(lower_vc, extra)
    }
  }

  # Causal mode fallback ONLY from matches_dt (already <= as_at) for unmapped international venues
  intl_idx <- which(matches_dt$team_type_v3 == "international" & !is.na(venues) & nzchar(venues))
  if (length(intl_idx) > 0L) {
    unmapped <- unique(venues[intl_idx])
    unmapped <- unmapped[is.na(lower_vc[tolower(unmapped)])]
    if (length(unmapped) > 0L) {
      sub_i <- matches_dt[intl_idx]
      sub_v <- venues[intl_idx]
      keep_u <- sub_v %in% unmapped
      if (any(keep_u)) {
        long_i <- data.table::data.table(
          venue = c(sub_v[keep_u], sub_v[keep_u]),
          team  = c(sub_i$team1[keep_u], sub_i$team2[keep_u])
        )
        cnt_i <- long_i[, .N, by = .(venue, team)]
        data.table::setorder(cnt_i, venue, -N)
        top_i <- cnt_i[, .SD[1L], by = venue][N >= 2L]
        if (nrow(top_i) > 0L) {
          lower_vc <- c(lower_vc, stats::setNames(top_i$team, tolower(top_i$venue)))
        }
      }
    }
  }

  # Causal mode home venue for franchise / domestic clubs (using ONLY matches_dt <= as_at)
  club_idx <- which(matches_dt$team_type_v3 != "international" & !is.na(venues) & nzchar(venues))
  club_home <- character(0)
  if (length(club_idx) > 0L) {
    sub_c <- matches_dt[club_idx]
    sub_v <- venues[club_idx]
    long_c <- data.table::data.table(
      team  = c(sub_c$team1, sub_c$team2),
      venue = c(sub_v, sub_v)
    )
    cnt_c <- long_c[, .N, by = .(team, venue)]
    data.table::setorder(cnt_c, team, -N)
    top_c <- cnt_c[, .SD[1L], by = team][N >= 2L]
    if (nrow(top_c) > 0L) {
      club_home <- stats::setNames(top_c$venue, top_c$team)
    }
  }

  hs <- rep(0.0, n)

  # Assign international home_side
  if (length(intl_idx) > 0L) {
    vc <- lower_vc[tolower(venues[intl_idx])]
    t1 <- matches_dt$team1[intl_idx]
    t2 <- matches_dt$team2[intl_idx]
    t1_home <- !is.na(vc) & vc == t1
    t2_home <- !is.na(vc) & vc == t2
    hs[intl_idx[t1_home & !t2_home]] <-  1.0
    hs[intl_idx[t2_home & !t1_home]] <- -1.0
  }

  # Assign club/domestic home_side (neutral if both share the same ground)
  if (length(club_idx) > 0L && length(club_home) > 0L) {
    v_c <- venues[club_idx]
    h1 <- club_home[matches_dt$team1[club_idx]]
    h2 <- club_home[matches_dt$team2[club_idx]]
    t1_home <- !is.na(h1) & v_c == h1
    t2_home <- !is.na(h2) & v_c == h2
    hs[club_idx[t1_home & !t2_home]] <-  1.0
    hs[club_idx[t2_home & !t1_home]] <- -1.0
  }

  hs
}

.v3_build_margin_share <- function(matches_dt, format, gender) {
  defs <- .V3_FORMAT_DEFAULTS[[format]][[gender]]
  n <- nrow(matches_dt)
  if (n == 0L) return(numeric(0))

  tw <- matches_dt$team1_wins
  um <- suppressWarnings(as.numeric(matches_dt$unified_margin))
  by_r <- suppressWarnings(as.numeric(matches_dt$outcome_by_runs))
  by_w <- suppressWarnings(as.numeric(matches_dt$outcome_by_wickets))

  # Positive victory magnitude: prefer abs(unified_margin), fallback to runs / wickets
  # NOTE: unified_margin in cricsheet.matches is signed relative to the batting-first
  # team, NOT team1! We ALWAYS orient sign strictly from team1_wins.
  mag <- ifelse(is.finite(um) & abs(um) > 0, abs(um), NA_real_)
  miss <- is.na(mag)
  if (any(miss)) {
    mag_r <- ifelse(is.finite(by_r) & by_r > 0, by_r, NA_real_)
    mag_w <- ifelse(is.finite(by_w) & by_w > 0, by_w * defs$wkt_runs, NA_real_)
    mag[miss] <- ifelse(!is.na(mag_r[miss]), mag_r[miss], mag_w[miss])
  }

  signed_m <- rep(NA_real_, n)
  is_draw <- is.finite(tw) & abs(tw - 0.5) < 1e-9
  signed_m[is_draw] <- 0.0
  ok_dec <- !is_draw & is.finite(tw) & is.finite(mag)
  signed_m[ok_dec] <- ifelse(tw[ok_dec] > 0.5, mag[ok_dec], -mag[ok_dec])

  ifelse(is.finite(signed_m), stats::plogis(signed_m / defs$margin_scale), NA_real_)
}


# ============================================================================
# 2. UNIFIED TEAM BOUNCER RATINGS (v3)
# ============================================================================

# Internal helper: resolve RAA source SQL (with optional incremental delta parquet)
.v3_raa_source_sql <- function() {
  dp <- Sys.getenv("BOUNCER_RAA_DELTA_PARQUET", "")
  if (nzchar(dp) && file.exists(dp)) {
    dp_sql <- gsub("'", "''", gsub("\\\\", "/", dp))
    sprintf("(
      SELECT delivery_id, match_id, match_date, innings_number, format, gender,
             bowler_id, raa_run, waa, raa_wicket, raa
      FROM (
        SELECT delivery_id, match_id, CAST(match_date AS DATE) AS match_date,
               innings_number, format, gender, bowler_id, raa_run, waa, raa_wicket, raa, 0 AS _src
        FROM main.cricsheet_ball_raa
        UNION ALL
        SELECT delivery_id, match_id, CAST(match_date AS DATE) AS match_date,
               innings_number, format, gender, bowler_id, raa_run, waa, raa_wicket, raa, 1 AS _src
        FROM read_parquet('%s')
      ) u
      QUALIFY ROW_NUMBER() OVER (PARTITION BY delivery_id ORDER BY _src) = 1
    )", dp_sql)
  } else {
    "main.cricsheet_ball_raa"
  }
}

#' Calculate Unified Team BOUNCER Ratings (v3)
#'
#' Computes strictly causal (`match_date <= as_at`) three-pillar team ratings
#' in unified `Runs / Match` units for a single `(format, gender)` slice:
#'
#' - **Pillar 1 (Top-Down Results Strength):** Two-horizon matrix-free Ridge
#'   Bradley-Terry via [fit_cricket_ridge_bt()] with team1-oriented margin
#'   blending, explicit causal home advantage, and Full Member / Associate /
#'   Club tier priors, mapped causally to runs via `runs_per_logit`.
#' - **Pillar 2 (True Team Batting & Bowling Skill):** Separate delivery-level
#'   aggregations of `main.cricsheet_ball_raa` joined to `cricsheet.deliveries`
#'   grouped by `batting_team` (batting RAA) and `bowling_team` (negated bowling
#'   RAA so positive = saves runs), time-decayed (`hl = 365d`) and EB-shrunk to `0`.
#' - **Pillar 3 (Bottom-Up Expected XI Rating):** When `player_ratings_v3` is
#'   supplied, sums the unified `bouncer_rating` (and batting/bowling/fielding
#'   components) of each team's top 11 players by appearances in its most recent
#'   5 matches up to `as_at`.
#'
#' @param format Character. One of `"t20"`, `"odi"`, `"test"`.
#' @param gender Character. One of `"male"`, `"female"`.
#' @param conn Optional DBI connection. If `NULL`, opens a read-only connection
#'   via [get_db_connection()] and closes it on exit.
#' @param as_at Optional cutoff date (`Date` or `YYYY-MM-DD`). Strictly causal:
#'   only matches and deliveries with `match_date <= as_at` are used. Defaults
#'   to the latest match date available for `(format, gender)`.
#' @param player_ratings_v3 Optional data frame of player v3 ratings containing
#'   `player_id` and `bouncer_rating` (plus optional batting/bowling/fielding
#'   rating columns) to compute Pillar 3 Expected XI ratings.
#' @param window_days Lookback window in days for active teams and Ridge BT
#'   (default `1825`, 5 years).
#' @param hl_fast Fast-horizon half-life in days (default `120`).
#' @param hl_slow Slow-horizon half-life in days (default `540`).
#' @param w_bt Blend weight on top-down `bt_runs` when `xi_n_rated >= 7` (default `0.70`).
#' @param w_xi Blend weight on bottom-up `xi_rating` when `xi_n_rated >= 7` (default `0.30`).
#' @param lambda_intl L2 regularization passed to [fit_cricket_ridge_bt()] for
#'   international fixtures, where skill spans ~8–10 logits across 100+ nations
#'   (default `0.20`).
#' @param lambda_club L2 regularization passed to [fit_cricket_ridge_bt()] for
#'   franchise and domestic fixtures with tighter parity (default `3.0`).
#' @param w_fast Fast-kernel weight passed to [fit_cricket_ridge_bt()] (default `0.30`).
#' @param prev_fit Optional previous `bt_fit` attribute to warm-start IRLS-PCG.
#'
#' @return A `data.table` with one row per active team in `(format, gender)`,
#'   sorted by descending `team_bouncer_rating`, containing columns:
#'   `team`, `format`, `gender`, `team_type`, `rank`, `team_bouncer_rating`,
#'   `bt_runs`, `xi_rating`, `xi_n_rated`, `team_bat_raa`, `team_bowl_raa`,
#'   `bt_theta`, `bt_se`, `elo_equiv`, `form_delta`, `matches`, `eff_matches`,
#'   `win_pct_last10`, `last_match`, `as_at` (plus pillar detail columns
#'   `team_bat_run`, `team_bat_wkt`, `team_bowl_econ`, `team_bowl_wkt`,
#'   `xi_bat`, `xi_bowl`, `xi_field`). Carries attributes `bt_fit`, `home_adv`,
#'   `home_adv_by_type`, and `runs_per_logit`.
#' @export
calculate_team_ratings_v3 <- function(format = c("t20", "odi", "test"),
                                      gender = c("male", "female"),
                                      conn = NULL,
                                      as_at = NULL,
                                      player_ratings_v3 = NULL,
                                      window_days = 1825,
                                      hl_fast = 120,
                                      hl_slow = 540,
                                      w_bt = 0.70,
                                      w_xi = 0.30,
                                      lambda_intl = 0.20,
                                      lambda_club = 3.0,
                                      w_fast = 0.30,
                                      prev_fit = NULL) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  defs <- .V3_FORMAT_DEFAULTS[[format]][[gender]]

  own_conn <- is.null(conn)
  if (own_conn) {
    conn <- get_db_connection(read_only = TRUE)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }

  mt_list <- paste(.v3_sql_quote(.v3_format_match_types(format)), collapse = ", ")
  gender_q <- .v3_sql_quote(gender)

  # Resolve as_at strictly from available matches if NULL
  if (is.null(as_at)) {
    max_d <- DBI::dbGetQuery(conn, sprintf("
      SELECT MAX(match_date) AS max_date
      FROM cricsheet.matches
      WHERE LOWER(match_type) IN (%s) AND LOWER(gender) = %s
    ", mt_list, gender_q))$max_date[1]
    if (is.na(max_d)) {
      return(.v3_empty_team_ratings(format, gender, as.Date(NA)))
    }
    as_at <- as.Date(max_d)
  } else {
    as_at <- as.Date(as_at)
  }

  min_date <- as_at - as.integer(window_days)
  as_at_q <- .v3_sql_quote(as.character(as_at))
  min_d_q <- .v3_sql_quote(as.character(min_date))

  # --------------------------------------------------------------------------
  # Load strictly causal match results within [as_at - window_days, as_at]
  # --------------------------------------------------------------------------
  matches_dt <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
    SELECT
      match_id,
      CAST(match_date AS DATE) AS match_date,
      match_type,
      venue,
      gender,
      team_type,
      team1,
      team2,
      event_name,
      outcome_type,
      outcome_winner,
      outcome_by_runs,
      outcome_by_wickets,
      unified_margin
    FROM cricsheet.matches
    WHERE LOWER(match_type) IN (%s)
      AND LOWER(gender) = %s
      AND CAST(match_date AS DATE) <= CAST(%s AS DATE)
      AND CAST(match_date AS DATE) >= CAST(%s AS DATE)
      AND team1 IS NOT NULL AND team2 IS NOT NULL
      AND team1 <> team2
    ORDER BY match_date, match_id
  ", mt_list, gender_q, as_at_q, min_d_q)))

  if (nrow(matches_dt) == 0L) {
    return(.v3_empty_team_ratings(format, gender, as_at))
  }

  matches_dt[, match_date := as.Date(match_date)]
  ot_low <- tolower(trimws(ifelse(is.na(matches_dt$outcome_type), "", matches_dt$outcome_type)))

  matches_dt[, team1_wins := data.table::fcase(
    !is.na(outcome_winner) & outcome_winner == team1, 1.0,
    !is.na(outcome_winner) & outcome_winner == team2, 0.0,
    ot_low %in% c("draw", "tie"),                     0.5,
    default = NA_real_
  )]

  # Drop no-result / abandoned fixtures
  matches_dt <- matches_dt[!is.na(team1_wins)]
  if (nrow(matches_dt) == 0L) {
    return(.v3_empty_team_ratings(format, gender, as_at))
  }

  # Classify team_type cleanly per match side (fixes Opus Red-Team Finding #1)
  matches_dt[, t1_type := classify_cricket_team_type(team1, event_name, match_type, team_type)]
  matches_dt[, t2_type := classify_cricket_team_type(team2, event_name, match_type, team_type)]
  # Fixture-level team_type (international only if both sides are international)
  matches_dt[, team_type_v3 := data.table::fcase(
    t1_type == "international" & t2_type == "international", "international",
    t1_type == "franchise" | t2_type == "franchise",         "franchise",
    default = "domestic"
  )]

  # Primary team_type per team (weighted by recency / count)
  team_appearances <- data.table::rbindlist(list(
    matches_dt[, .(team = team1, team_type = t1_type, match_date, match_id, res = team1_wins)],
    matches_dt[, .(team = team2, team_type = t2_type, match_date, match_id, res = 1.0 - team1_wins)]
  ))

  # Mode team_type per team (ties broken by most recent appearance)
  tt_counts <- team_appearances[, .(n = .N, last_d = max(match_date)), by = .(team, team_type)]
  data.table::setorder(tt_counts, team, -n, -last_d)
  team_type_map <- tt_counts[, .SD[1L], by = team][, .(team, team_type)]

  # Basic team stats: matches, last_match, win_pct_last10
  data.table::setorder(team_appearances, team, -match_date, -match_id)
  team_stats <- team_appearances[, .(
    matches        = .N,
    last_match     = max(match_date),
    win_pct_last10 = mean(res[seq_len(min(.N, 10L))], na.rm = TRUE)
  ), by = team]

  # --------------------------------------------------------------------------
  # PILLAR 1: Two-Horizon Ridge Bradley-Terry
  # Fit international and club/domestic disconnected components separately with
  # physically calibrated priors (lambda_intl vs lambda_club) and separate
  # home_adv estimation.
  # --------------------------------------------------------------------------
  va_dt <- .v3_load_venue_aliases(conn)
  hs_vec <- .v3_compute_causal_home_side(matches_dt, va_dt)
  ms_vec <- .v3_build_margin_share(matches_dt, format, gender)
  matches_dt[, home_side := hs_vec]
  matches_dt[, margin_share := ms_vec]

  tier_priors <- get_cricket_team_tier_priors(
    team_names = team_type_map$team,
    team_types = team_type_map$team_type
  )

  fit_component <- function(sub_dt, lam_val, use_margin, pf_sub) {
    if (nrow(sub_dt) == 0L) return(NULL)
    inp <- if (use_margin) {
      sub_dt[, .(
        match_date   = match_date,
        team1_id     = team1,
        team2_id     = team2,
        team1_wins   = team1_wins,
        home_side    = home_side,
        margin_share = margin_share
      )]
    } else {
      sub_dt[, .(
        match_date = match_date,
        team1_id   = team1,
        team2_id   = team2,
        team1_wins = team1_wins,
        home_side  = home_side
      )]
    }
    fit_cricket_ridge_bt(
      matches     = inp,
      as_of_date  = as_at,
      hl_fast     = hl_fast,
      hl_slow     = hl_slow,
      w_fast      = w_fast,
      lambda      = lam_val,
      window_days = window_days,
      tier_priors = tier_priors,
      prev_fit    = pf_sub
    )
  }

  prev_i <- if (is.list(prev_fit) && "intl" %in% names(prev_fit)) prev_fit$intl else NULL
  prev_c <- if (is.list(prev_fit) && "club" %in% names(prev_fit)) prev_fit$club else NULL

  # International: binary outcomes preserve full dynamic range across 100+ nations;
  # Club/domestic: margin-blended outcomes reduce noise in tight-parity leagues.
  fit_intl <- fit_component(matches_dt[team_type_v3 == "international"], lambda_intl, use_margin = FALSE, pf_sub = prev_i)
  fit_club <- fit_component(matches_dt[team_type_v3 != "international"], lambda_club, use_margin = TRUE,  pf_sub = prev_c)

  rating_parts <- list()
  if (!is.null(fit_intl) && nrow(fit_intl$ratings) > 0L) {
    r_i <- data.table::as.data.table(fit_intl$ratings)
    r_i[, .comp := "international"]
    rating_parts[[length(rating_parts) + 1L]] <- r_i
  }
  if (!is.null(fit_club) && nrow(fit_club$ratings) > 0L) {
    r_c <- data.table::as.data.table(fit_club$ratings)
    r_c[, .comp := "club"]
    rating_parts[[length(rating_parts) + 1L]] <- r_c
  }

  res <- data.table::rbindlist(rating_parts, use.names = TRUE)
  data.table::setnames(res, "team_id", "team")
  # If a rare team appeared in both international and club fixtures in the window,
  # retain the row matching its primary team_type_map classification
  if (anyDuplicated(res$team)) {
    res <- merge(res, team_type_map[, .(team, .prim = ifelse(team_type == "international", "international", "club"))],
                 by = "team", all.x = TRUE)
    data.table::setorder(res, team, -eff_matches)
    res[, .match_prim := (.comp == .prim)]
    data.table::setorder(res, team, -.match_prim, -eff_matches)
    res <- res[, .SD[1L], by = team]
    res[, c(".prim", ".match_prim") := NULL]
  }
  res[, .comp := NULL]
  res[, bt_se := sqrt(pmax(bt_var, 0))]
  res[, elo_equiv := 1500 + bt_theta * (400 / log(10))]

  home_adv_intl <- if (!is.null(fit_intl) && is.finite(fit_intl$home_adv)) fit_intl$home_adv else defs$home_adv
  home_adv_club <- if (!is.null(fit_club) && is.finite(fit_club$home_adv)) fit_club$home_adv else defs$home_adv * 0.6
  home_adv_main <- if (!is.null(fit_intl) && is.finite(fit_intl$home_adv)) home_adv_intl else home_adv_club
  bt_fit <- list(intl = fit_intl, club = fit_club, home_adv = home_adv_main)

  # --------------------------------------------------------------------------
  # PILLAR 2: True Team Batting & Bowling Skill (strictly separated!)
  # --------------------------------------------------------------------------
  k_eb_raa <- 10.0
  hl_raa   <- 365.0
  has_raa  <- table_exists(conn, "main.cricsheet_ball_raa") && table_exists(conn, "cricsheet.deliveries")

  bat_skill  <- data.table::data.table(team = character(), team_bat_raa = numeric(),
                                       team_bat_run = numeric(), team_bat_wkt = numeric())
  bowl_skill <- data.table::data.table(team = character(), team_bowl_raa = numeric(),
                                       team_bowl_econ = numeric(), team_bowl_wkt = numeric())
  match_net_raa <- data.table::data.table(match_id = character(), batting_team = character(),
                                          match_raa = numeric())

  if (has_raa) {
    db_fmt_q <- .v3_sql_quote(toupper(format))
    raa_src  <- .v3_raa_source_sql()
    # Aggregate per (match_id, match_date, batting_team) for true batting skill
    bat_by_m <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT
        r.match_id,
        CAST(r.match_date AS DATE) AS match_date,
        d.batting_team AS team,
        SUM(r.raa)        AS m_bat_raa,
        SUM(r.raa_run)    AS m_bat_run,
        SUM(r.raa_wicket) AS m_bat_wkt
      FROM %s r
      JOIN cricsheet.deliveries d ON r.delivery_id = d.delivery_id
      WHERE UPPER(r.format) = %s
        AND LOWER(r.gender) = %s
        AND CAST(r.match_date AS DATE) <= CAST(%s AS DATE)
        AND CAST(r.match_date AS DATE) >= CAST(%s AS DATE)
        AND CAST(d.match_date AS DATE) <= CAST(%s AS DATE)
        AND CAST(d.match_date AS DATE) >= CAST(%s AS DATE)
        AND d.batting_team IS NOT NULL
      GROUP BY 1, 2, 3
    ", raa_src, db_fmt_q, gender_q, as_at_q, min_d_q, as_at_q, min_d_q)))

    # Aggregate SEPARATELY per (match_id, match_date, bowling_team) for true bowling skill
    # Negated so positive = saves runs / takes wickets above expectation!
    bowl_by_m <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT
        r.match_id,
        CAST(r.match_date AS DATE) AS match_date,
        d.bowling_team AS team,
        -SUM(r.raa)        AS m_bowl_raa,
        -SUM(r.raa_run)    AS m_bowl_econ,
        -SUM(r.raa_wicket) AS m_bowl_wkt
      FROM %s r
      JOIN cricsheet.deliveries d ON r.delivery_id = d.delivery_id
      WHERE UPPER(r.format) = %s
        AND LOWER(r.gender) = %s
        AND CAST(r.match_date AS DATE) <= CAST(%s AS DATE)
        AND CAST(r.match_date AS DATE) >= CAST(%s AS DATE)
        AND CAST(d.match_date AS DATE) <= CAST(%s AS DATE)
        AND CAST(d.match_date AS DATE) >= CAST(%s AS DATE)
        AND d.bowling_team IS NOT NULL
      GROUP BY 1, 2, 3
    ", raa_src, db_fmt_q, gender_q, as_at_q, min_d_q, as_at_q, min_d_q)))

    if (nrow(bat_by_m) > 0L) {
      bat_by_m[, match_date := as.Date(match_date)]
      bat_by_m[, w := 0.5^(pmax(0, as.numeric(as_at - match_date)) / hl_raa)]
      bat_skill <- bat_by_m[, .(
        team_bat_raa = sum(w * m_bat_raa, na.rm = TRUE) / (sum(w, na.rm = TRUE) + k_eb_raa),
        team_bat_run = sum(w * m_bat_run, na.rm = TRUE) / (sum(w, na.rm = TRUE) + k_eb_raa),
        team_bat_wkt = sum(w * m_bat_wkt, na.rm = TRUE) / (sum(w, na.rm = TRUE) + k_eb_raa)
      ), by = team]

      match_net_raa <- bat_by_m[, .(match_id, batting_team = team, match_raa = m_bat_raa)]
    }

    if (nrow(bowl_by_m) > 0L) {
      bowl_by_m[, match_date := as.Date(match_date)]
      bowl_by_m[, w := 0.5^(pmax(0, as.numeric(as_at - match_date)) / hl_raa)]
      bowl_skill <- bowl_by_m[, .(
        team_bowl_raa  = sum(w * m_bowl_raa,  na.rm = TRUE) / (sum(w, na.rm = TRUE) + k_eb_raa),
        team_bowl_econ = sum(w * m_bowl_econ, na.rm = TRUE) / (sum(w, na.rm = TRUE) + k_eb_raa),
        team_bowl_wkt  = sum(w * m_bowl_wkt,  na.rm = TRUE) / (sum(w, na.rm = TRUE) + k_eb_raa)
      ), by = team]
    }
  }

  # --------------------------------------------------------------------------
  # Causal logistic-to-runs calibration (runs_per_logit)
  # Regress match net RAA margin on bt_theta_diff (strictly <= as_at),
  # shrunk toward clean format prior.
  # --------------------------------------------------------------------------
  runs_per_logit <- defs$runs_per_logit
  if (nrow(match_net_raa) > 0L && nrow(res) > 0L) {
    theta_vec <- stats::setNames(res$bt_theta, res$team)
    cal_dt <- matches_dt[, .(match_id, match_date, team1, team2, home_side)]
    cal_dt <- merge(cal_dt, match_net_raa, by.x = c("match_id", "team1"),
                    by.y = c("match_id", "batting_team"), all.x = FALSE)
    data.table::setnames(cal_dt, "match_raa", "t1_raa")
    cal_dt <- merge(cal_dt, match_net_raa, by.x = c("match_id", "team2"),
                    by.y = c("match_id", "batting_team"), all.x = FALSE)
    data.table::setnames(cal_dt, "match_raa", "t2_raa")

    if (nrow(cal_dt) >= 20L) {
      cal_dt[, net_raa := t1_raa - t2_raa]
      cal_dt[, x_diff := theta_vec[team1] - theta_vec[team2] + bt_fit$home_adv * home_side]
      cal_dt[, w_cal := 0.5^(pmax(0, as.numeric(as_at - match_date)) / hl_slow)]
      cal_dt <- cal_dt[is.finite(net_raa) & is.finite(x_diff) & is.finite(w_cal)]
      if (nrow(cal_dt) >= 20L) {
        sxx <- sum(cal_dt$w_cal * cal_dt$x_diff^2)
        sxy <- sum(cal_dt$w_cal * cal_dt$x_diff * cal_dt$net_raa)
        prior_sxx <- 25.0
        est_rpl <- (sxy + prior_sxx * defs$runs_per_logit) / (sxx + prior_sxx)
        if (is.finite(est_rpl) && est_rpl > 0) {
          runs_per_logit <- min(2.0 * defs$runs_per_logit,
                                max(0.5 * defs$runs_per_logit, est_rpl))
        }
      }
    }
  }

  res[, bt_runs    := bt_theta * runs_per_logit]
  res[, form_delta := bt_fast_delta * runs_per_logit]

  # --------------------------------------------------------------------------
  # PILLAR 3: Bottom-Up Expected XI Rating (optional player_ratings_v3)
  # --------------------------------------------------------------------------
  xi_dt <- data.table::data.table(
    team = character(), xi_rating = numeric(), xi_bat = numeric(),
    xi_bowl = numeric(), xi_field = numeric(), xi_n_rated = integer()
  )

  if (!is.null(player_ratings_v3) && is.data.frame(player_ratings_v3) &&
      nrow(player_ratings_v3) > 0L && table_exists(conn, "cricsheet.deliveries")) {
    pr <- data.table::as.data.table(player_ratings_v3)
    if ("player_id" %in% names(pr)) {
      pick_col <- function(dt, candidates) {
        hit <- intersect(candidates, names(dt))
        if (length(hit) > 0L) as.numeric(dt[[hit[1L]]]) else NULL
      }
      tot_v <- pick_col(pr, c("bouncer_rating", "total_rating", "rating"))
      if (!is.null(tot_v)) {
        bat_v <- pick_col(pr, c("batting_rating", "bat_rating", "batting_raa", "batting_impact"))
        bwl_v <- pick_col(pr, c("bowling_rating", "bowl_rating", "bowling_raa", "bowling_impact"))
        fld_v <- pick_col(pr, c("fielding_rating", "field_rating", "fielding_raa", "fielding_impact"))

        pr_clean <- data.table::data.table(
          player_id = as.character(pr$player_id),
          p_tot     = tot_v,
          p_bat     = if (is.null(bat_v)) rep(0.0, nrow(pr)) else ifelse(is.na(bat_v), 0.0, bat_v),
          p_bowl    = if (is.null(bwl_v)) rep(0.0, nrow(pr)) else ifelse(is.na(bwl_v), 0.0, bwl_v),
          p_field   = if (is.null(fld_v)) rep(0.0, nrow(pr)) else ifelse(is.na(fld_v), 0.0, fld_v)
        )
        pr_clean <- unique(pr_clean[!is.na(player_id) & is.finite(p_tot)], by = "player_id")

        if (nrow(pr_clean) > 0L) {
          # Most recent 5 matches per team up to as_at
          recent_team_matches <- team_appearances[, .SD[seq_len(min(.N, 5L))], by = team]
          rec_mids <- unique(recent_team_matches$match_id)

          if (length(rec_mids) > 0L) {
            duckdb::duckdb_register(conn, "v3_rec_tm",
                                    as.data.frame(recent_team_matches[, .(team, match_id, match_date)]))
            on.exit(try(duckdb::duckdb_unregister(conn, "v3_rec_tm"), silent = TRUE), add = TRUE)

            squad_apps <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
              WITH deliv_players AS (
                SELECT d.match_id, d.batting_team AS team, d.batter_id AS player_id
                FROM cricsheet.deliveries d
                JOIN v3_rec_tm rt ON d.match_id = rt.match_id AND d.batting_team = rt.team
                WHERE d.batter_id IS NOT NULL
                UNION
                SELECT d.match_id, d.batting_team AS team, d.non_striker_id AS player_id
                FROM cricsheet.deliveries d
                JOIN v3_rec_tm rt ON d.match_id = rt.match_id AND d.batting_team = rt.team
                WHERE d.non_striker_id IS NOT NULL
                UNION
                SELECT d.match_id, d.bowling_team AS team, d.bowler_id AS player_id
                FROM cricsheet.deliveries d
                JOIN v3_rec_tm rt ON d.match_id = rt.match_id AND d.bowling_team = rt.team
                WHERE d.bowler_id IS NOT NULL
                UNION
                SELECT d.match_id, d.bowling_team AS team, d.fielder1_id AS player_id
                FROM cricsheet.deliveries d
                JOIN v3_rec_tm rt ON d.match_id = rt.match_id AND d.bowling_team = rt.team
                WHERE d.fielder1_id IS NOT NULL AND COALESCE(d.fielder1_is_sub, FALSE) = FALSE
              )
              SELECT
                dp.team,
                dp.player_id,
                COUNT(DISTINCT dp.match_id) AS app_count,
                MAX(rt.match_date) AS last_seen
              FROM deliv_players dp
              JOIN v3_rec_tm rt ON dp.match_id = rt.match_id AND dp.team = rt.team
              GROUP BY 1, 2
            ")))

            if (nrow(squad_apps) > 0L) {
              data.table::setorder(squad_apps, team, -app_count, -last_seen, player_id)
              top_xi <- squad_apps[, .SD[seq_len(min(.N, 11L))], by = team]
              top_xi <- merge(top_xi, pr_clean, by = "player_id", all.x = TRUE)
              xi_dt <- top_xi[, .(
                xi_n_rated = as.integer(sum(!is.na(p_tot))),
                xi_rating  = if (any(!is.na(p_tot))) sum(p_tot,   na.rm = TRUE) else NA_real_,
                xi_bat     = if (any(!is.na(p_tot))) sum(p_bat,   na.rm = TRUE) else NA_real_,
                xi_bowl    = if (any(!is.na(p_tot))) sum(p_bowl,  na.rm = TRUE) else NA_real_,
                xi_field   = if (any(!is.na(p_tot))) sum(p_field, na.rm = TRUE) else NA_real_
              ), by = team]
            }
          }
        }
      }
    }
  }

  # --------------------------------------------------------------------------
  # Combine all 3 pillars & compute official team_bouncer_rating
  # --------------------------------------------------------------------------
  out <- merge(res, team_type_map, by = "team", all.x = TRUE)
  out <- merge(out, team_stats,    by = "team", all.x = TRUE)
  out <- merge(out, bat_skill,     by = "team", all.x = TRUE)
  out <- merge(out, bowl_skill,    by = "team", all.x = TRUE)
  out <- merge(out, xi_dt,         by = "team", all.x = TRUE)

  # Fill missing RAA pillar values cleanly with EB prior 0.0
  for (col in c("team_bat_raa", "team_bat_run", "team_bat_wkt",
                "team_bowl_raa", "team_bowl_econ", "team_bowl_wkt")) {
    out[is.na(get(col)), (col) := 0.0]
  }
  out[is.na(xi_n_rated), xi_n_rated := 0L]

  # Blend bt_runs and xi_rating when xi_n_rated >= 7
  w_sum <- w_bt + w_xi
  wb <- if (w_sum > 0) w_bt / w_sum else 1.0
  wx <- if (w_sum > 0) w_xi / w_sum else 0.0

  out[, team_bouncer_rating := ifelse(
    xi_n_rated >= 7L & is.finite(xi_rating),
    wb * bt_runs + wx * xi_rating,
    bt_runs
  )]

  fmt_val <- format
  gen_val <- gender
  out[, format := fmt_val]
  out[, gender := gen_val]
  out[, as_at  := as_at]

  data.table::setorder(out, -team_bouncer_rating, -bt_theta, team)
  out[, rank := seq_len(.N)]

  col_order <- c(
    "team", "format", "gender", "team_type", "rank",
    "team_bouncer_rating", "bt_runs", "xi_rating", "xi_n_rated",
    "team_bat_raa", "team_bowl_raa",
    "bt_theta", "bt_se", "elo_equiv", "form_delta",
    "matches", "eff_matches", "win_pct_last10", "last_match", "as_at",
    "team_bat_run", "team_bat_wkt", "team_bowl_econ", "team_bowl_wkt",
    "xi_bat", "xi_bowl", "xi_field"
  )
  out <- out[, ..col_order]

  data.table::setattr(out, "bt_fit", bt_fit)
  data.table::setattr(out, "home_adv", home_adv_main)
  data.table::setattr(out, "home_adv_by_type", list(
    international = home_adv_intl,
    franchise     = home_adv_club,
    domestic      = home_adv_club
  ))
  data.table::setattr(out, "runs_per_logit", runs_per_logit)
  out[]
}

.v3_empty_team_ratings <- function(format, gender, as_at) {
  out <- data.table::data.table(
    team = character(), format = character(), gender = character(),
    team_type = character(), rank = integer(),
    team_bouncer_rating = numeric(), bt_runs = numeric(),
    xi_rating = numeric(), xi_n_rated = integer(),
    team_bat_raa = numeric(), team_bowl_raa = numeric(),
    bt_theta = numeric(), bt_se = numeric(), elo_equiv = numeric(),
    form_delta = numeric(), matches = integer(), eff_matches = numeric(),
    win_pct_last10 = numeric(), last_match = as.Date(character()),
    as_at = as.Date(character()),
    team_bat_run = numeric(), team_bat_wkt = numeric(),
    team_bowl_econ = numeric(), team_bowl_wkt = numeric(),
    xi_bat = numeric(), xi_bowl = numeric(), xi_field = numeric()
  )
  data.table::setattr(out, "home_adv", .V3_FORMAT_DEFAULTS[[format]][[gender]]$home_adv)
  data.table::setattr(out, "runs_per_logit", .V3_FORMAT_DEFAULTS[[format]][[gender]]$runs_per_logit)
  out
}


# ============================================================================
# 3. ANTISYMMETRIC TEAM MATCHUP PREDICTOR (v3)
# ============================================================================

#' Predict Antisymmetric Team Matchup Win Probability (v3)
#'
#' Computes tempered win probabilities using [predict_cricket_tempered()] from
#' [calculate_team_ratings_v3()] outputs. Strictly antisymmetric:
#' `P(A, B, home_side = 1) + P(B, A, home_side = -1) == 1.0` and
#' `P(A, B, home_side = 0) + P(B, A, home_side = 0) == 1.0` to machine precision.
#'
#' @param team1 Character vector of Team 1 names.
#' @param team2 Character vector of Team 2 names.
#' @param team_ratings Data frame / `data.table` returned by [calculate_team_ratings_v3()].
#' @param home_side Numeric vector in `{-1, 0, +1}`: `+1` if `team1` is home,
#'   `-1` if `team2` is home, `0` if neutral (default `0`).
#' @param format Character. Format (`"t20"`, `"odi"`, `"test"`), used only for
#'   fallback `home_adv` / `runs_per_logit` if absent from `team_ratings` attributes.
#' @param sigma_form Match-day form SD on the logit scale (default `0.25`).
#' @param home_adv Optional override for log-odds home advantage. Defaults to
#'   `attr(team_ratings, "home_adv")` or format default.
#' @param ep_scale Multiplier on epistemic variance passed to [predict_cricket_tempered()] (default `0.5`).
#'
#' @return A `data.table` with `team1`, `team2`, `home_side`, `p_team1`,
#'   `p_team2`, `eta_diff`, `expected_margin_runs`.
#' @export
predict_team_matchup_v3 <- function(team1,
                                    team2,
                                    team_ratings,
                                    home_side = 0,
                                    format = "t20",
                                    sigma_form = 0.25,
                                    home_adv = NULL,
                                    ep_scale = 0.5) {
  t1 <- as.character(team1)
  t2 <- as.character(team2)
  n <- max(length(t1), length(t2))
  if (length(t1) == 1L && n > 1L) t1 <- rep(t1, n)
  if (length(t2) == 1L && n > 1L) t2 <- rep(t2, n)
  hs <- as.numeric(home_side)
  if (length(hs) == 1L && n > 1L) hs <- rep(hs, n)

  fmt <- tolower(format)
  if (!fmt %in% names(.V3_FORMAT_DEFAULTS)) fmt <- "t20"

  tr <- data.table::as.data.table(team_ratings)
  i1 <- match(t1, tr$team)
  i2 <- match(t2, tr$team)

  if (is.null(home_adv)) {
    ha_by_type <- attr(team_ratings, "home_adv_by_type", exact = TRUE)
    ha_attr    <- attr(team_ratings, "home_adv", exact = TRUE)
    ha_default <- if (!is.null(ha_attr) && is.finite(ha_attr)) {
      as.numeric(ha_attr)
    } else {
      .V3_FORMAT_DEFAULTS[[fmt]]$male$home_adv
    }
    if (is.list(ha_by_type) && "team_type" %in% names(tr)) {
      tt1 <- ifelse(is.na(i1), NA_character_, as.character(tr$team_type[i1]))
      tt2 <- ifelse(is.na(i2), NA_character_, as.character(tr$team_type[i2]))
      # Symmetric fixture-type resolution: depends only on the unordered pair {tt1, tt2}
      is_intl_pair <- (!is.na(tt1) & tt1 == "international") & (!is.na(tt2) & tt2 == "international")
      is_club_pair <- (!is.na(tt1) & tt1 != "international") | (!is.na(tt2) & tt2 != "international")
      ha_vec <- rep(ha_default, n)
      if (is.finite(ha_by_type$international)) ha_vec[is_intl_pair] <- as.numeric(ha_by_type$international)
      if (is.finite(ha_by_type$franchise))     ha_vec[is_club_pair & !is_intl_pair] <- as.numeric(ha_by_type$franchise)
    } else {
      ha_vec <- rep(ha_default, n)
    }
  } else {
    ha_vec <- as.numeric(home_adv)
    if (length(ha_vec) == 1L && n > 1L) ha_vec <- rep(ha_vec, n)
  }

  rpl_attr <- attr(team_ratings, "runs_per_logit", exact = TRUE)
  rpl <- if (!is.null(rpl_attr) && is.finite(rpl_attr)) {
    as.numeric(rpl_attr)
  } else {
    .V3_FORMAT_DEFAULTS[[fmt]]$male$runs_per_logit
  }

  # Unseen teams get their own symmetric tier prior and epistemic variance (0.50),
  # preserving exact antisymmetry P(A, B, h) + P(B, A, -h) === 1.0.
  th1 <- as.numeric(tr$bt_theta[i1])
  th2 <- as.numeric(tr$bt_theta[i2])
  v1  <- as.numeric(tr$bt_se[i1])^2
  v2  <- as.numeric(tr$bt_se[i2])^2
  if (any(is.na(i1))) {
    miss1 <- which(is.na(i1))
    th1[miss1] <- unname(get_cricket_team_tier_priors(t1[miss1]))
    v1[miss1]  <- 0.50
  }
  if (any(is.na(i2))) {
    miss2 <- which(is.na(i2))
    th2[miss2] <- unname(get_cricket_team_tier_priors(t2[miss2]))
    v2[miss2]  <- 0.50
  }

  eta_diff <- (th1 - th2) + ha_vec * hs
  p1 <- predict_cricket_tempered(
    eta_diff   = eta_diff,
    var_1      = v1,
    var_2      = v2,
    sigma_form = sigma_form,
    ep_scale   = ep_scale
  )

  data.table::data.table(
    team1                = t1,
    team2                = t2,
    home_side            = hs,
    p_team1              = p1,
    p_team2              = 1.0 - p1,
    eta_diff             = eta_diff,
    expected_margin_runs = eta_diff * rpl
  )
}


# ============================================================================
# 4. FORMAT-SPECIFIC CAUSAL VENUE PROFILES (v3)
# ============================================================================

#' Calculate Format- & Gender-Specific Causal Venue Profiles (v3)
#'
#' Computes strictly causal (`match_date <= as_at`), canonicalised,
#' Empirical-Bayes venue profiles for a specific `(format, gender)` slice.
#' Eliminates cross-format contamination (no T20 `160` defaults in ODI/Test).
#'
#' @param format Character. One of `"t20"`, `"odi"`, `"test"`.
#' @param gender Character. One of `"male"`, `"female"`.
#' @param conn Optional DBI connection. If `NULL`, opens a read-only connection
#'   via [get_db_connection()] and closes it on exit.
#' @param as_at Optional cutoff date (`Date` or `YYYY-MM-DD`). Strictly causal:
#'   only matches and deliveries with `match_date <= as_at` are used.
#' @param prior_matches Empirical-Bayes shrinkage prior weight in effective
#'   matches (default `15`).
#' @param decay_days Exponential time-decay half-life in days (default `1825`, 5 years).
#' @param player_details Optional data frame with `player_id` and `bowling_style`
#'   for pace-vs-spin decomposition. When `NULL`, automatically loads
#'   `bouncer_player_details.parquet` from `bouncerdata/`.
#'
#' @return A `data.table` with one row per canonical venue in `(format, gender)`:
#'   `venue`, `format`, `gender`, `par_score`, `run_factor`, `wicket_factor`,
#'   `pace_vs_spin_edge`, `chase_bias`, `draw_rate`, `bat_first_win_rate`,
#'   `boundary_rate`, `dot_rate`, `matches`, `balls`, `last_match`, `as_at`,
#'   `format_par_score`.
#' @export
calculate_venue_profiles_v3 <- function(format = c("t20", "odi", "test"),
                                        gender = c("male", "female"),
                                        conn = NULL,
                                        as_at = NULL,
                                        prior_matches = 15,
                                        decay_days = 1825,
                                        player_details = NULL) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  defs <- .V3_FORMAT_DEFAULTS[[format]][[gender]]

  own_conn <- is.null(conn)
  if (own_conn) {
    conn <- get_db_connection(read_only = TRUE)
    on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)
  }

  mt_list <- paste(.v3_sql_quote(.v3_format_match_types(format)), collapse = ", ")
  gender_q <- .v3_sql_quote(gender)

  if (is.null(as_at)) {
    max_d <- DBI::dbGetQuery(conn, sprintf("
      SELECT MAX(match_date) AS max_date
      FROM cricsheet.matches
      WHERE LOWER(match_type) IN (%s) AND LOWER(gender) = %s
        AND COALESCE(balls_per_over, 6) = 6
    ", mt_list, gender_q))$max_date[1]
    if (is.na(max_d)) {
      return(.v3_empty_venue_profiles(format, gender, as.Date(NA), defs$par_score))
    }
    as_at <- as.Date(max_d)
  } else {
    as_at <- as.Date(as_at)
  }
  as_at_q <- .v3_sql_quote(as.character(as_at))

  has_va <- table_exists(conn, "main.venue_aliases")
  venue_join <- if (has_va) "LEFT JOIN main.venue_aliases va ON m.venue = va.alias" else ""
  venue_expr <- if (has_va) "COALESCE(va.canonical_venue, m.venue)" else "m.venue"

  # --------------------------------------------------------------------------
  # 1. Matches & 1st-innings totals (prefer cricsheet.match_innings, fallback deliveries)
  # --------------------------------------------------------------------------
  has_mi <- table_exists(conn, "cricsheet.match_innings")
  inn1_dt <- if (has_mi) {
    data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT
        m.match_id,
        CAST(m.match_date AS DATE) AS match_date,
        %s AS venue,
        m.outcome_type,
        m.outcome_winner,
        mi.batting_team AS inn1_team,
        mi.total_runs AS inn1_runs,
        mi.total_wickets AS inn1_wickets,
        CAST(mi.total_overs AS DOUBLE) AS inn1_overs
      FROM cricsheet.matches m
      %s
      LEFT JOIN cricsheet.match_innings mi
        ON m.match_id = mi.match_id
       AND mi.innings = 1
       AND COALESCE(mi.is_super_over, FALSE) = FALSE
      WHERE LOWER(m.match_type) IN (%s)
        AND LOWER(m.gender) = %s
        AND COALESCE(m.balls_per_over, 6) = 6
        AND CAST(m.match_date AS DATE) <= CAST(%s AS DATE)
        AND m.venue IS NOT NULL AND m.venue <> ''
    ", venue_expr, venue_join, mt_list, gender_q, as_at_q)))
  } else {
    data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      WITH inn1 AS (
        SELECT
          match_id,
          ANY_VALUE(batting_team) AS inn1_team,
          MAX(total_runs) AS inn1_runs,
          MAX(wickets_fallen) AS inn1_wickets,
          COUNT(*) / 6.0 AS inn1_overs
        FROM cricsheet.deliveries
        WHERE innings = 1
          AND LOWER(match_type) IN (%s)
          AND LOWER(gender) = %s
          AND CAST(match_date AS DATE) <= CAST(%s AS DATE)
        GROUP BY 1
      )
      SELECT
        m.match_id,
        CAST(m.match_date AS DATE) AS match_date,
        %s AS venue,
        m.outcome_type,
        m.outcome_winner,
        i1.inn1_team,
        i1.inn1_runs,
        i1.inn1_wickets,
        i1.inn1_overs
      FROM cricsheet.matches m
      %s
      LEFT JOIN inn1 i1 ON m.match_id = i1.match_id
      WHERE LOWER(m.match_type) IN (%s)
        AND LOWER(m.gender) = %s
        AND COALESCE(m.balls_per_over, 6) = 6
        AND CAST(m.match_date AS DATE) <= CAST(%s AS DATE)
        AND m.venue IS NOT NULL AND m.venue <> ''
    ", mt_list, gender_q, as_at_q, venue_expr, venue_join, mt_list, gender_q, as_at_q)))
  }

  if (nrow(inn1_dt) == 0L) {
    return(.v3_empty_venue_profiles(format, gender, as_at, defs$par_score))
  }

  # Canonicalise verified Cricsheet spelling/renaming aliases and unambiguous
  # "<Ground>" -> "<Ground>, <City>" pairs causally from matches <= as_at
  # BEFORE Empirical-Bayes aggregation so aliased grounds pool full sample size.
  inn1_dt[, venue := canonicalise_venue_names(venue)]
  canon_venues <- unique(inn1_dt$venue)

  inn1_dt[, match_date := as.Date(match_date)]
  inn1_dt[, w_m := 0.5^(pmax(0, as.numeric(as_at - match_date)) / decay_days)]

  # Valid 1st innings for par_score: exclude severely rain-truncated incomplete innings
  inn1_valid <- inn1_dt[
    is.finite(inn1_runs) & inn1_runs > 0 &
      (is.na(inn1_overs) | inn1_overs >= defs$min_overs | (!is.na(inn1_wickets) & inn1_wickets >= 10L))
  ]
  # Fallback to all finite 1st innings if strict filter removes everything (e.g. tiny synthetic test)
  if (nrow(inn1_valid) == 0L) {
    inn1_valid <- inn1_dt[is.finite(inn1_runs) & inn1_runs > 0]
  }

  format_par <- if (nrow(inn1_valid) > 0L) {
    sum(inn1_valid$w_m * inn1_valid$inn1_runs) / sum(inn1_valid$w_m)
  } else {
    defs$par_score
  }

  # Venue par_score & match metadata
  venue_meta <- inn1_dt[, .(
    matches    = data.table::uniqueN(match_id),
    last_match = max(match_date)
  ), by = venue]

  par_by_venue <- if (nrow(inn1_valid) > 0L) {
    inn1_valid[, .(
      par_score = (sum(w_m * inn1_runs) + prior_matches * format_par) / (sum(w_m) + prior_matches)
    ), by = venue]
  } else {
    data.table::data.table(venue = character(), par_score = numeric())
  }

  # --------------------------------------------------------------------------
  # 2. Chase bias (T20/ODI) & Draw / Bat-first win rates (Test)
  # --------------------------------------------------------------------------
  ot_low <- tolower(trimws(ifelse(is.na(inn1_dt$outcome_type), "", inn1_dt$outcome_type)))
  inn1_dt[, is_draw := as.numeric(ot_low == "draw")]
  inn1_dt[, is_decided := !is.na(outcome_winner) & !is.na(inn1_team) & nzchar(outcome_winner)]
  inn1_dt[, bat_first_win := ifelse(is_decided, as.numeric(outcome_winner == inn1_team), NA_real_)]

  if (format == "test") {
    # Causal format draw rate & bat-first win rate
    mu_draw <- sum(inn1_dt$w_m * inn1_dt$is_draw) / sum(inn1_dt$w_m)
    dec_dt <- inn1_dt[is_decided == TRUE]
    mu_bfw <- if (nrow(dec_dt) > 0L) {
      sum(dec_dt$w_m * dec_dt$bat_first_win) / sum(dec_dt$w_m)
    } else 0.50

    outcome_by_venue <- inn1_dt[, .(
      chase_bias = NA_real_,
      draw_rate  = (sum(w_m * is_draw) + prior_matches * mu_draw) / (sum(w_m) + prior_matches),
      bat_first_win_rate = (sum(w_m * ifelse(is.na(bat_first_win), 0.0, bat_first_win)) + prior_matches * mu_bfw) /
        (sum(w_m * as.numeric(is_decided)) + prior_matches)
    ), by = venue]
  } else {
    dec_dt <- inn1_dt[is_decided == TRUE]
    mu_chase <- 0.50
    outcome_by_venue <- dec_dt[, .(
      chase_win_rate = (sum(w_m * (1.0 - bat_first_win)) + prior_matches * mu_chase) /
        (sum(w_m) + prior_matches)
    ), by = venue]
    outcome_by_venue[, `:=`(
      chase_bias         = chase_win_rate - 0.50,
      draw_rate          = NA_real_,
      bat_first_win_rate = 1.0 - chase_win_rate
    )]
    outcome_by_venue[, chase_win_rate := NULL]
    mu_draw <- NA_real_
  }

  # --------------------------------------------------------------------------
  # 3. RAA-based run_factor, wicket_factor, and pace_vs_spin_edge
  # --------------------------------------------------------------------------
  raa_by_venue <- data.table::data.table(venue = character(), run_factor = numeric(),
                                         wicket_factor = numeric(), raa_balls = integer())
  ps_by_venue  <- data.table::data.table(venue = character(), pace_vs_spin_edge = numeric())

  has_raa <- table_exists(conn, "main.cricsheet_ball_raa")
  if (has_raa) {
    db_fmt_q <- .v3_sql_quote(toupper(format))
    raa_src  <- .v3_raa_source_sql()
    # Per-innings RAA aggregation (fast — joins cricsheet_ball_raa only to 20k matches table!)
    inn_raa <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT
        r.match_id,
        CAST(r.match_date AS DATE) AS match_date,
        %s AS venue,
        r.innings_number,
        SUM(r.raa_run) AS inn_raa_run,
        SUM(-r.waa)    AS inn_wkt_excess,
        COUNT(*)       AS inn_balls
      FROM %s r
      JOIN cricsheet.matches m ON r.match_id = m.match_id
      %s
      WHERE UPPER(r.format) = %s
        AND LOWER(r.gender) = %s
        AND COALESCE(m.balls_per_over, 6) = 6
        AND CAST(r.match_date AS DATE) <= CAST(%s AS DATE)
        AND m.venue IS NOT NULL AND m.venue <> ''
      GROUP BY 1, 2, 3, 4
    ", venue_expr, raa_src, venue_join, db_fmt_q, gender_q, as_at_q)))

    if (nrow(inn_raa) > 0L) {
      inn_raa[, venue := canonicalise_venue_names(venue, known_venues = canon_venues)]
      inn_raa[, match_date := as.Date(match_date)]
      inn_raa[, w_i := 0.5^(pmax(0, as.numeric(as_at - match_date)) / decay_days)]

      # Center against causal format-gender mean so average venue has 0.0
      mu_run_inn <- sum(inn_raa$w_i * inn_raa$inn_raa_run, na.rm = TRUE) / sum(inn_raa$w_i)
      mu_wkt_inn <- sum(inn_raa$w_i * inn_raa$inn_wkt_excess, na.rm = TRUE) / sum(inn_raa$w_i)

      prior_inn <- prior_matches * (if (format == "test") 3.0 else 2.0)
      raa_by_venue <- inn_raa[, .(
        run_factor    = sum(w_i * (inn_raa_run - mu_run_inn), na.rm = TRUE) / (sum(w_i) + prior_inn),
        wicket_factor = sum(w_i * (inn_wkt_excess - mu_wkt_inn), na.rm = TRUE) / (sum(w_i) + prior_inn),
        raa_balls     = as.integer(sum(inn_balls))
      ), by = venue]
    }

    # Pace vs Spin edge using bowling_style from player_details
    pd_dt <- .v3_load_player_details(player_details = player_details, conn = conn)
    if (nrow(pd_dt) > 0L) {
      pd_dt[, style_group := .v3_classify_bowling_style(bowling_style)]
      pd_dt <- pd_dt[!is.na(style_group), .(player_id, style_group)]
      if (nrow(pd_dt) > 0L) {
        duckdb::duckdb_register(conn, "v3_bowler_styles", as.data.frame(pd_dt))
        on.exit(try(duckdb::duckdb_unregister(conn, "v3_bowler_styles"), silent = TRUE), add = TRUE)

        ps_raw <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
          SELECT
            CAST(r.match_date AS DATE) AS match_date,
            %s AS venue,
            bs.style_group,
            SUM(-r.raa) AS sum_bowl_raa,
            COUNT(*)    AS n_balls
          FROM %s r
          JOIN cricsheet.matches m ON r.match_id = m.match_id
          %s
          JOIN v3_bowler_styles bs ON r.bowler_id = bs.player_id
          WHERE UPPER(r.format) = %s
            AND LOWER(r.gender) = %s
            AND COALESCE(m.balls_per_over, 6) = 6
            AND CAST(r.match_date AS DATE) <= CAST(%s AS DATE)
            AND m.venue IS NOT NULL AND m.venue <> ''
          GROUP BY 1, 2, 3
        ", venue_expr, raa_src, venue_join, db_fmt_q, gender_q, as_at_q)))

        if (nrow(ps_raw) > 0L) {
          ps_raw[, venue := canonicalise_venue_names(venue, known_venues = canon_venues)]
          ps_raw[, match_date := as.Date(match_date)]
          ps_raw[, w_m := 0.5^(pmax(0, as.numeric(as_at - match_date)) / decay_days)]
          ps_raw[, w_balls := w_m * n_balls]
          ps_raw[, w_raa   := w_m * sum_bowl_raa]

          # Causal format-gender per-ball mean bowling RAA by style (pace vs spin)
          style_means <- ps_raw[, .(mu_b = sum(w_raa, na.rm = TRUE) / sum(w_balls, na.rm = TRUE)),
                                by = style_group]
          mu_pace <- if ("pace" %in% style_means$style_group) style_means[style_group == "pace", mu_b] else 0.0
          mu_spin <- if ("spin" %in% style_means$style_group) style_means[style_group == "spin", mu_b] else 0.0

          prior_b <- prior_matches * defs$prior_balls_style

          pace_v <- ps_raw[style_group == "pace", .(
            pace_val = 60.0 * sum(w_raa - w_balls * mu_pace, na.rm = TRUE) / (sum(w_balls) + prior_b)
          ), by = venue]
          spin_v <- ps_raw[style_group == "spin", .(
            spin_val = 60.0 * sum(w_raa - w_balls * mu_spin, na.rm = TRUE) / (sum(w_balls) + prior_b)
          ), by = venue]

          ps_by_venue <- merge(pace_v, spin_v, by = "venue", all = TRUE)
          ps_by_venue[is.na(pace_val), pace_val := 0.0]
          ps_by_venue[is.na(spin_val), spin_val := 0.0]
          ps_by_venue[, pace_vs_spin_edge := pace_val - spin_val]
          ps_by_venue <- ps_by_venue[, .(venue, pace_vs_spin_edge)]
        }
      }
    }
  }

  # --------------------------------------------------------------------------
  # 4. Delivery-level boundary_rate, dot_rate, and total balls
  # --------------------------------------------------------------------------
  bd_by_venue <- data.table::data.table(venue = character(), boundary_rate = numeric(),
                                        dot_rate = numeric(), balls = integer())
  mu_bnd <- defs$boundary_rate
  mu_dot <- defs$dot_rate

  if (table_exists(conn, "cricsheet.deliveries")) {
    bd_raw <- data.table::as.data.table(DBI::dbGetQuery(conn, sprintf("
      SELECT
        CAST(m.match_date AS DATE) AS match_date,
        %s AS venue,
        COUNT(*) AS n_balls,
        SUM(CASE WHEN d.runs_batter IN (4, 6) THEN 1 ELSE 0 END) AS n_bnd,
        SUM(CASE WHEN d.runs_total = 0 THEN 1 ELSE 0 END) AS n_dot
      FROM cricsheet.deliveries d
      JOIN cricsheet.matches m ON d.match_id = m.match_id
      %s
      WHERE LOWER(m.match_type) IN (%s)
        AND LOWER(m.gender) = %s
        AND COALESCE(m.balls_per_over, 6) = 6
        AND COALESCE(d.wides, 0) = 0
        AND CAST(m.match_date AS DATE) <= CAST(%s AS DATE)
        AND m.venue IS NOT NULL AND m.venue <> ''
      GROUP BY 1, 2
    ", venue_expr, venue_join, mt_list, gender_q, as_at_q)))

    if (nrow(bd_raw) > 0L) {
      bd_raw[, venue := canonicalise_venue_names(venue, known_venues = canon_venues)]
      bd_raw[, match_date := as.Date(match_date)]
      bd_raw[, w_m := 0.5^(pmax(0, as.numeric(as_at - match_date)) / decay_days)]
      bd_raw[, w_b := w_m * n_balls]

      mu_bnd <- sum(bd_raw$w_m * bd_raw$n_bnd) / sum(bd_raw$w_b)
      mu_dot <- sum(bd_raw$w_m * bd_raw$n_dot) / sum(bd_raw$w_b)

      prior_b_rate <- prior_matches * (if (format == "t20") 220.0 else if (format == "odi") 520.0 else 1400.0)
      bd_by_venue <- bd_raw[, .(
        boundary_rate = (sum(w_m * n_bnd) + prior_b_rate * mu_bnd) / (sum(w_b) + prior_b_rate),
        dot_rate      = (sum(w_m * n_dot) + prior_b_rate * mu_dot) / (sum(w_b) + prior_b_rate),
        balls         = as.integer(sum(n_balls))
      ), by = venue]
    }
  }

  # --------------------------------------------------------------------------
  # Combine into clean format-specific venue profile table
  # --------------------------------------------------------------------------
  out <- merge(venue_meta, par_by_venue,     by = "venue", all.x = TRUE)
  out <- merge(out,        raa_by_venue,     by = "venue", all.x = TRUE)
  out <- merge(out,        ps_by_venue,      by = "venue", all.x = TRUE)
  out <- merge(out,        outcome_by_venue, by = "venue", all.x = TRUE)
  out <- merge(out,        bd_by_venue,      by = "venue", all.x = TRUE)

  out[is.na(par_score),         par_score         := format_par]
  out[is.na(run_factor),        run_factor        := 0.0]
  out[is.na(wicket_factor),     wicket_factor     := 0.0]
  out[is.na(pace_vs_spin_edge), pace_vs_spin_edge := 0.0]
  if (format != "test") {
    out[is.na(chase_bias), chase_bias := 0.0]
  } else {
    out[is.na(draw_rate), draw_rate := mu_draw]
  }
  out[is.na(bat_first_win_rate), bat_first_win_rate := 0.50]
  out[is.na(boundary_rate),      boundary_rate      := mu_bnd]
  out[is.na(dot_rate),           dot_rate           := mu_dot]
  out[is.na(balls),              balls              := ifelse(is.na(raa_balls), 0L, raa_balls)]

  fmt_val <- format
  gen_val <- gender
  out[, `:=`(
    format           = fmt_val,
    gender           = gen_val,
    as_at            = as_at,
    format_par_score = format_par
  )]

  data.table::setorder(out, -matches, -balls, venue)

  col_order <- c(
    "venue", "format", "gender",
    "par_score", "run_factor", "wicket_factor", "pace_vs_spin_edge",
    "chase_bias", "draw_rate", "bat_first_win_rate",
    "boundary_rate", "dot_rate",
    "matches", "balls", "last_match", "as_at", "format_par_score"
  )
  out <- out[, ..col_order]

  data.table::setattr(out, "format_defaults", list(
    par_score     = format_par,
    boundary_rate = mu_bnd,
    dot_rate      = mu_dot,
    draw_rate     = if (format == "test") mu_draw else NA_real_
  ))
  out[]
}

.v3_empty_venue_profiles <- function(format, gender, as_at, format_par) {
  defs <- .V3_FORMAT_DEFAULTS[[format]][[gender]]
  out <- data.table::data.table(
    venue = character(), format = character(), gender = character(),
    par_score = numeric(), run_factor = numeric(), wicket_factor = numeric(),
    pace_vs_spin_edge = numeric(), chase_bias = numeric(), draw_rate = numeric(),
    bat_first_win_rate = numeric(), boundary_rate = numeric(), dot_rate = numeric(),
    matches = integer(), balls = integer(), last_match = as.Date(character()),
    as_at = as.Date(character()), format_par_score = numeric()
  )
  data.table::setattr(out, "format_defaults", list(
    par_score     = format_par,
    boundary_rate = defs$boundary_rate,
    dot_rate      = defs$dot_rate,
    draw_rate     = defs$draw_rate
  ))
  out
}


#' Look Up Venue Profile or Return Format- & Gender-Specific Par Defaults
#'
#' Returns the matching venue row from `venue_profiles` (canonicalising aliases
#' when `conn` is supplied) or exact format- and gender-specific neutral par
#' defaults for unseen venues — **never** falling back to T20 `160` in ODI or Test.
#'
#' @param venue Character vector of venue names.
#' @param venue_profiles Optional `data.table` / data frame returned by
#'   [calculate_venue_profiles_v3()].
#' @param format Character. One of `"t20"`, `"odi"`, `"test"`.
#' @param gender Character. One of `"male"`, `"female"`.
#' @param conn Optional DBI connection used only to canonicalise `venue` via
#'   `main.venue_aliases` if present.
#'
#' @return A `data.table` with one row per element of `venue`, matching the
#'   schema of [calculate_venue_profiles_v3()] plus `is_default` (`logical`).
#' @export
get_venue_profile_or_default <- function(venue,
                                         venue_profiles = NULL,
                                         format = c("t20", "odi", "test"),
                                         gender = c("male", "female"),
                                         conn = NULL) {
  format <- match.arg(format)
  gender <- match.arg(gender)
  defs <- .V3_FORMAT_DEFAULTS[[format]][[gender]]

  v_in <- as.character(venue)
  n <- length(v_in)
  if (n == 0L) {
    res <- .v3_empty_venue_profiles(format, gender, as.Date(NA), defs$par_score)
    res[, is_default := logical()]
    return(res)
  }

  # Canonicalise input venues if conn has venue_aliases
  v_lookup <- v_in
  if (!is.null(conn)) {
    va <- .v3_load_venue_aliases(conn)
    if (nrow(va) > 0L) {
      m_va <- match(v_lookup, va$alias)
      hit <- !is.na(m_va)
      if (any(hit)) v_lookup[hit] <- va$canonical_venue[m_va[hit]]
    }
  }

  vp <- if (!is.null(venue_profiles) && is.data.frame(venue_profiles) && nrow(venue_profiles) > 0L) {
    data.table::as.data.table(venue_profiles)
  } else {
    NULL
  }

  # Also resolve verified aliases and unambiguous "<Ground>" -> "<Ground>, <City>"
  # extensions against the profile table (works even when conn is NULL)
  v_lookup <- canonicalise_venue_names(
    v_lookup,
    known_venues = if (!is.null(vp) && "venue" %in% names(vp)) vp$venue else NULL
  )

  # Determine format-gender par defaults from venue_profiles when available
  fd_attr <- if (!is.null(vp)) attr(vp, "format_defaults", exact = TRUE) else NULL
  fmt_par <- if (!is.null(fd_attr) && is.finite(fd_attr$par_score)) {
    fd_attr$par_score
  } else if (!is.null(vp) && "format_par_score" %in% names(vp) && any(is.finite(vp$format_par_score))) {
    vp$format_par_score[which(is.finite(vp$format_par_score))[1L]]
  } else {
    defs$par_score
  }
  fmt_bnd <- if (!is.null(fd_attr) && is.finite(fd_attr$boundary_rate)) fd_attr$boundary_rate else defs$boundary_rate
  fmt_dot <- if (!is.null(fd_attr) && is.finite(fd_attr$dot_rate))      fd_attr$dot_rate      else defs$dot_rate
  fmt_drw <- if (format == "test") {
    if (!is.null(fd_attr) && is.finite(fd_attr$draw_rate)) fd_attr$draw_rate else defs$draw_rate
  } else {
    NA_real_
  }
  as_at_val <- if (!is.null(vp) && "as_at" %in% names(vp) && any(!is.na(vp$as_at))) {
    as.Date(vp$as_at[which(!is.na(vp$as_at))[1L]])
  } else {
    as.Date(NA)
  }

  # Match exact first, then case-insensitive trimmed
  idx <- rep(NA_integer_, n)
  if (!is.null(vp) && "venue" %in% names(vp)) {
    idx <- match(v_lookup, vp$venue)
    miss <- is.na(idx) & !is.na(v_lookup)
    if (any(miss)) {
      idx[miss] <- match(tolower(trimws(v_lookup[miss])), tolower(trimws(vp$venue)))
    }
  }

  out <- data.table::data.table(
    venue              = v_lookup,
    format             = rep(format, n),
    gender             = rep(gender, n),
    par_score          = rep(fmt_par, n),
    run_factor         = rep(0.0, n),
    wicket_factor      = rep(0.0, n),
    pace_vs_spin_edge  = rep(0.0, n),
    chase_bias         = rep(if (format == "test") NA_real_ else 0.0, n),
    draw_rate          = rep(fmt_drw, n),
    bat_first_win_rate = rep(0.50, n),
    boundary_rate      = rep(fmt_bnd, n),
    dot_rate           = rep(fmt_dot, n),
    matches            = rep(0L, n),
    balls              = rep(0L, n),
    last_match         = rep(as.Date(NA), n),
    as_at              = rep(as_at_val, n),
    format_par_score   = rep(fmt_par, n),
    is_default         = is.na(idx)
  )

  found <- which(!is.na(idx))
  if (length(found) > 0L) {
    src <- vp[idx[found]]
    copy_cols <- intersect(
      c("venue", "par_score", "run_factor", "wicket_factor", "pace_vs_spin_edge",
        "chase_bias", "draw_rate", "bat_first_win_rate", "boundary_rate", "dot_rate",
        "matches", "balls", "last_match", "as_at", "format_par_score"),
      names(src)
    )
    for (cc in copy_cols) {
      out[found, (cc) := src[[cc]]]
    }
  }

  out[]
}
