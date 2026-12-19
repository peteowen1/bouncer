# The same ground under several names, and the rules for merging them safely.
#
# 74.1% of matches sit on a venue whose coordinates are shared with another
# name, but a coordinate collision means one of three things: the same ground,
# two adjacent grounds (the Colombo cluster), or a name so generic the geocoder
# had to guess. "County Ground" alone spans six cities and 261 matches
# (bouncerverse#73).

vrow <- function(venue, city, matches, lat, lon) {
  data.table::data.table(venue = venue, city = city, matches = matches,
                         latitude = lat, longitude = lon)
}

test_that("normalisation ignores punctuation and case", {
  expect_equal(.venue_norm("Lord's, London"), "lordslondon")
  expect_equal(.venue_norm("LORDS LONDON"), "lordslondon")
  expect_equal(.venue_norm("M.Chinnaswamy"), "mchinnaswamy")
})

test_that("suffix creep merges to the most-used name", {
  # Canonical is the most-used name so the merge disturbs the fewest rows.
  d <- rbind(vrow("Basin Reserve", "Wellington", 20, -41.30, 174.78),
             vrow("Basin Reserve, Wellington", "Wellington", 80, -41.30, 174.78))
  m <- .venue_map_from(d)
  expect_equal(nrow(m), 1L)
  expect_equal(m$venue, "Basin Reserve")
  expect_equal(m$canonical_venue, "Basin Reserve, Wellington")
})

test_that("a three-name family collapses to one", {
  d <- rbind(vrow("Brisbane Cricket Ground", "Brisbane", 30, -27.49, 153.04),
             vrow("Brisbane Cricket Ground, Woolloongabba", "Brisbane", 60, -27.49, 153.04),
             vrow("Brisbane Cricket Ground, Woolloongabba, Brisbane", "Brisbane", 10, -27.49, 153.04))
  m <- .venue_map_from(d)
  expect_equal(nrow(m), 2L)
  expect_equal(unique(m$canonical_venue), "Brisbane Cricket Ground, Woolloongabba")
})

test_that("adjacent but DIFFERENT grounds are not merged", {
  # The Colombo case: same coordinates to 2dp, genuinely separate grounds.
  d <- rbind(vrow("Sinhalese Sports Club Ground", "Colombo", 40, 6.90, 79.87),
             vrow("Nondescripts Cricket Club Ground", "Colombo", 30, 6.90, 79.87))
  m <- .venue_map_from(d)
  expect_equal(nrow(m), 0L)
  expect_match(attr(m, "review")$reason, "prefix family", fixed = FALSE)
})

test_that("a name spanning several cities is held out, not merged", {
  # "County Ground" is six English grounds wearing one label.
  d <- rbind(vrow("County Ground", NA, 261, 51.46, -2.60),
             vrow("County Ground, Bristol", "Bristol", 40, 51.46, -2.60))
  d$n_cities <- c(6L, 1L)
  m <- .venue_map_from(d, has_ncities = TRUE)
  expect_equal(nrow(m), 0L)
  expect_true("County Ground" %in% attr(m, "ambiguous")$venue)
})

test_that("a prefix family split across cities is refused", {
  d <- rbind(vrow("National Stadium", "Karachi", 30, 24.89, 67.06),
             vrow("National Stadium, Karachi", "Lahore", 20, 24.89, 67.06))
  m <- .venue_map_from(d)
  expect_equal(nrow(m), 0L)
})

test_that("a venue is never both an alias and a target", {
  # Applying the map twice must not move rows again -- the invariant
  # build_player_id_map() asserts for players.
  d <- rbind(vrow("Lord's", "London", 20, 51.53, -0.17),
             vrow("Lord's, London", "London", 80, 51.53, -0.17))
  m <- .venue_map_from(d)
  expect_false(any(m$canonical_venue %in% m$venue))
})

test_that("canonicalise_venues modifies a data.table BY REFERENCE", {
  # as.data.table() on an existing data.table deep-copies, so an implementation
  # that assigns through it updates a throwaway and silently changes nothing.
  # That happened, and only the effect measurement caught it.
  dt <- data.table::data.table(venue = c("Lord's", "Lord's, London", "Other"),
                               x = 1:3)
  map <- data.table::data.table(venue = "Lord's", canonical_venue = "Lord's, London")
  canonicalise_venues(dt, map)
  expect_equal(dt$venue, c("Lord's, London", "Lord's, London", "Other"))
})

test_that("an empty map leaves the table alone", {
  dt <- data.table::data.table(venue = c("A", "B"))
  canonicalise_venues(dt, data.table::data.table(venue = character(),
                                                 canonical_venue = character()))
  expect_equal(dt$venue, c("A", "B"))
})

test_that("a table without a venue column is refused", {
  expect_error(canonicalise_venues(data.table::data.table(x = 1),
                                   data.table::data.table(venue = "a", canonical_venue = "b")),
               "venue")
})

# ---- flatten_venue_alias_table(): the chain/cycle bug that bit twice ------
#
# 2026-08-29 (d6c80c1) and again 2026-09-01: a row whose canonical_venue is
# itself an existing alias key breaks any single-hop lookup. Minimal in-
# memory fixtures -- cricsheet.matches for the ground-truth row counts,
# venue_aliases for the table under test.

.venue_fixture_conn <- function(matches, aliases) {
  conn <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  DBI::dbExecute(conn, "CREATE SCHEMA cricsheet")
  DBI::dbWriteTable(conn, DBI::Id(schema = "cricsheet", table = "matches"), matches)
  DBI::dbWriteTable(conn, "venue_aliases", aliases)
  conn
}

test_that("a plain chain (A -> B -> C, no cycle) resolves to the real venue", {
  # B is a phantom (0 rows) sitting between a real alias and a real target --
  # the exact shape that split "Seddon Park, Hamilton" the first time this
  # function was written.
  m <- data.frame(venue = c("C", "C", "C"))
  va <- data.frame(alias = c("A", "B"), canonical_venue = c("B", "C"))
  conn <- .venue_fixture_conn(m, va)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  changed <- flatten_venue_alias_table(conn = conn, dry_run = FALSE)
  expect_equal(changed$final[changed$alias == "A"], "C")

  out <- DBI::dbGetQuery(conn, "SELECT * FROM venue_aliases ORDER BY alias")
  expect_false(any(out$canonical_venue %in% out$alias))
})

test_that("a real 2-cycle (A -> B, B -> A) resolves by which side has real corpus rows", {
  m <- data.frame(venue = c("B", "B"))  # only B has real rows; A has none
  va <- data.frame(alias = c("A", "B"), canonical_venue = c("B", "A"))
  conn <- .venue_fixture_conn(m, va)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  flatten_venue_alias_table(conn = conn, dry_run = FALSE)

  out <- DBI::dbGetQuery(conn, "SELECT * FROM venue_aliases")
  # A must now point at B (the real one); B must not survive as an alias of A.
  expect_equal(out$canonical_venue[out$alias == "A"], "B")
  expect_false("B" %in% out$alias)
})

test_that("store_venue_aliases() auto-flattens after writing -- the actual regression", {
  # This IS the 2026-09-01 bug reproduced directly: an existing row says
  # "OldName -> Canonical"; the new map being stored says
  # "Canonical -> LongerName" (a longer, more-qualified string winning the
  # tie-break) -- store_venue_aliases() must not leave that as a live chain.
  m <- data.frame(venue = c("LongerName", "LongerName", "LongerName"))
  va <- data.frame(alias = "OldName", canonical_venue = "Canonical")
  conn <- .venue_fixture_conn(m, va)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  new_map <- data.table::data.table(venue = "Canonical", canonical_venue = "LongerName")
  suppressWarnings(store_venue_aliases(new_map, conn = conn, dry_run = FALSE))

  out <- DBI::dbGetQuery(conn, "SELECT * FROM venue_aliases")
  expect_false(any(out$canonical_venue %in% out$alias))
  # OldName must end up at the real, populated final target, not stuck at
  # the now-dead intermediate "Canonical".
  expect_equal(out$canonical_venue[out$alias == "OldName"], "LongerName")
})

test_that("a chain with real evidence on BOTH sides leaves the table untouched", {
  # The common case: an alias and its target are both real, populated venue
  # strings and there is no chain at all -- nothing should move.
  m <- data.frame(venue = c("A", "B"))
  va <- data.frame(alias = "A", canonical_venue = "B")
  conn <- .venue_fixture_conn(m, va)
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE))

  changed <- flatten_venue_alias_table(conn = conn, dry_run = FALSE)
  expect_equal(nrow(changed), 0L)
  out <- DBI::dbGetQuery(conn, "SELECT * FROM venue_aliases")
  expect_equal(out$canonical_venue, "B")
})


# ---- canonicalise_venue_names() & deduplicate_venue_profiles() ------------

test_that("canonical_venue_aliases() has no chains or self-loops and exports generic guards", {
  al <- canonical_venue_aliases()
  expect_true(nrow(al) >= 35L)
  expect_false(any(duplicated(al$alias_norm)))
  # No canonical target may itself be an alias key (single-hop invariant)
  target_norm <- .venue_ws_norm(al$canonical_venue)
  expect_false(any(target_norm %in% al$alias_norm))
  # Generic guards cover all core multi-city English/global names
  guards <- attr(al, "generic_bases")
  expect_true(all(c(
    "county ground", "queen's park", "gymkhana club ground",
    "national stadium", "nehru stadium", "recreation ground", "sports ground"
  ) %in% guards))
})

test_that("canonicalise_venue_names merges verified Cricsheet spelling and rename aliases", {
  raw <- c(
    "Zahur Ahmed Chowdhury Stadium, Chittagong",
    "Zahur Ahmed Chowdhury Stadium, Chattogram",
    "Chittagong Divisional Stadium",
    "Bir Sreshtho Flight Lieutenant Matiur Rahman Stadium, Chattogram",
    "Feroz Shah Kotla",
    "Arun Jaitley Stadium, Delhi",
    "M.Chinnaswamy Stadium",
    "M Chinnaswamy Stadium, Bangalore",
    "M Chinnaswamy Stadium, Bengaluru",
    "R.Premadasa Stadium, Khettarama",
    "R Premadasa Stadium, Colombo",
    "Maharaja Yadavindra Singh International Cricket Stadium, Mullanpur",
    "Maharaja Yadavindra Singh International Cricket Stadium, New Chandigarh",
    "Sportpark Westvliet, Voorburg",
    "Sportpark Westvliet, The Hague",
    "Buffalo Park, KuGumpo City",
    "Buffalo Park, East London",
    "Dr. Y.S. Rajasekhara Reddy ACA VDCA Cricket Stadium",
    "Dr. Y.S. Rajasekhara Reddy ACA-VDCA Cricket Stadium, Visakhapatnam",
    "The Wanderers Stadium, Johannesburg",
    "Wanderers Stadium, Johannesburg",
    "Sheikh Zayed Stadium",
    "Zayed Cricket Stadium",
    "Zayed Cricket Stadium, Abu Dhabi",
    "The County Ground, Hove",
    "County Ground, Hove",
    "Boland Bank Park, Paarl",
    "Boland Park, Paarl",
    "Cello Basin Reserve",
    "Basin Reserve, Wellington",
    "Westpac Stadium",
    "Sky Stadium, Wellington"
  )
  got <- canonicalise_venue_names(raw)

  expect_equal(unique(got[1:4]), "Zahur Ahmed Chowdhury Stadium, Chattogram")
  expect_equal(unique(got[5:6]), "Arun Jaitley Stadium, Delhi")
  expect_equal(unique(got[7:9]), "M Chinnaswamy Stadium, Bengaluru")
  expect_equal(unique(got[10:11]), "R Premadasa Stadium, Colombo")
  expect_equal(unique(got[12:13]), "Maharaja Yadavindra Singh International Cricket Stadium, New Chandigarh")
  expect_equal(unique(got[14:15]), "Sportpark Westvliet, The Hague")
  expect_equal(unique(got[16:17]), "Buffalo Park, East London")
  expect_equal(unique(got[18:19]), "Dr. Y.S. Rajasekhara Reddy ACA-VDCA Cricket Stadium, Visakhapatnam")
  expect_equal(unique(got[20:21]), "The Wanderers Stadium, Johannesburg")
  expect_equal(unique(got[22:24]), "Zayed Cricket Stadium, Abu Dhabi")
  expect_equal(unique(got[25:26]), "County Ground, Hove")
  expect_equal(unique(got[27:28]), "Boland Park, Paarl")
  expect_equal(unique(got[29:30]), "Basin Reserve, Wellington")
  expect_equal(unique(got[31:32]), "Sky Stadium, Wellington")

  # Strictly idempotent
  expect_identical(canonicalise_venue_names(got), got)
})

test_that("Motera pre-2015 Sardar Patel variants merge together but stay distinct from Narendra Modi Stadium", {
  # Per fix_motera_split.R, pre-2015 demolished Motera and post-2021 132k Narendra Modi Stadium
  # are distinct grounds with a 5.8-year rebuild gap.
  raw <- c(
    "Sardar Patel Stadium",
    "Sardar Patel Stadium, Motera",
    "Sardar Patel (Gujarat) Stadium, Motera",
    "Narendra Modi Stadium, Ahmedabad"
  )
  got <- canonicalise_venue_names(raw)
  expect_equal(got[1:3], rep("Sardar Patel Stadium, Motera", 3))
  expect_equal(got[4], "Narendra Modi Stadium, Ahmedabad")
})

test_that("unambiguous comma-prefix chains merge while ambiguous multi-city prefixes do not", {
  # 2-level and 3-level unambiguous chains collapse to maximal location-qualified name
  x <- c(
    "Old Trafford",
    "Old Trafford, Manchester",
    "Queen's Park Oval",
    "Queen's Park Oval, Port of Spain",
    "Queen's Park Oval, Port of Spain, Trinidad",
    "Shere Bangla National Stadium",
    "Shere Bangla National Stadium, Mirpur",
    # Ambiguous multi-city prefix (two distinct cities for an unlisted generic name)
    "Central Oval",
    "Central Oval, Sydney",
    "Central Oval, Melbourne"
  )
  got <- canonicalise_venue_names(x)
  expect_equal(got[1:2], rep("Old Trafford, Manchester", 2))
  expect_equal(got[3:5], rep("Queen's Park Oval, Port of Spain, Trinidad", 3))
  expect_equal(got[6:7], rep("Shere Bangla National Stadium, Mirpur", 2))
  # Central Oval has 2 distinct city extensions -> MUST NOT merge
  expect_equal(got[8:10], c("Central Oval", "Central Oval, Sydney", "Central Oval, Melbourne"))
})

test_that("generic multi-city ground names are protected even with a single city variant present", {
  # In a single format slice (e.g. T20), only one city variant of "Queen's Park" or
  # "Gymkhana Club Ground" may appear alongside the bare generic label. It MUST NOT merge.
  x <- c(
    "County Ground", "County Ground, Bristol",
    "The County Ground", "The County Ground, Derby",
    "Queen's Park", "Queen's Park, Chesterfield",
    "Gymkhana Club Ground", "Gymkhana Club Ground, Nairobi",
    "National Stadium", "National Stadium, Karachi",
    "Nehru Stadium", "Nehru Stadium, Fatorda",
    "Recreation Ground", "Recreation Ground, Bath",
    "Sports Ground", "Sports Ground, Taunton"
  )
  got <- canonicalise_venue_names(x)
  expect_equal(got, x)
})

test_that("adjacent sub-grounds (Academy Ground, Nursery, Outer Oval) are never merged into main stadiums", {
  x <- c(
    "Sylhet International Cricket Stadium",
    "Sylhet International Cricket Stadium, Academy Ground",
    "Sheikh Zayed Stadium",
    "Sheikh Zayed Stadium Nursery 1",
    "Sheikh Zayed Stadium Nursery 2",
    "Eden Park",
    "Eden Park Outer Oval, Auckland",
    "The Rose Bowl, Southampton",
    "The Rose Bowl (Nursery)"
  )
  got <- canonicalise_venue_names(x)
  expect_equal(got[1], "Sylhet International Cricket Stadium")
  expect_equal(got[2], "Sylhet International Cricket Stadium, Academy Ground")
  expect_equal(got[3], "Zayed Cricket Stadium, Abu Dhabi")
  expect_equal(got[4], "Sheikh Zayed Stadium Nursery 1")
  expect_equal(got[5], "Sheikh Zayed Stadium Nursery 2")
  expect_equal(got[6], "Eden Park")
  expect_equal(got[7], "Eden Park Outer Oval, Auckland")
  expect_equal(got[8], "The Rose Bowl, Southampton")
  expect_equal(got[9], "The Rose Bowl (Nursery)")
})

test_that("canonicalise_venue_names preserves NA, empty strings, and supports extra_aliases & known_venues", {
  expect_equal(canonicalise_venue_names(character(0)), character(0))
  expect_equal(canonicalise_venue_names(c(NA_character_, "", "   ")), c(NA_character_, "", "   "))

  # Lookup against known_venues resolves short name -> qualified name
  expect_equal(
    canonicalise_venue_names("Old Trafford", known_venues = c("Old Trafford, Manchester", "Lord's, London")),
    "Old Trafford, Manchester"
  )

  # extra_aliases supports both named vector and data.frame
  expect_equal(
    canonicalise_venue_names("Custom Alias", extra_aliases = c("Custom Alias" = "Real Ground, City")),
    "Real Ground, City"
  )
  ea_df <- data.frame(alias = "Custom Alias", canonical_venue = "Real Ground, City", stringsAsFactors = FALSE)
  expect_equal(canonicalise_venue_names("Custom Alias", extra_aliases = ea_df), "Real Ground, City")
})

test_that("deduplicate_venue_profiles computes exact ball-weighted averages and summed totals", {
  vp <- data.table::data.table(
    venue = c(
      "Old Trafford", "Old Trafford, Manchester",
      "Zahur Ahmed Chowdhury Stadium, Chittagong", "Zahur Ahmed Chowdhury Stadium, Chattogram",
      "County Ground", "County Ground, Bristol"
    ),
    gender = rep("male", 6),
    par_score = c(170.0, 150.0, 160.0, 140.0, 165.0, 168.0),
    format_par_score = rep(160.0, 6),
    run_factor = c(6.0, -2.0, 4.0, -4.0, 1.0, 2.0),
    wicket_factor = c(0.10, -0.30, 0.20, 0.00, 0.05, -0.05),
    pace_vs_spin_edge = c(3.0, 1.0, -2.0, -6.0, 1.5, 2.5),
    chase_bias = c(0.08, 0.00, 0.04, 0.12, 0.01, -0.01),
    draw_rate = rep(NA_real_, 6),
    bat_first_win_rate = c(0.42, 0.50, 0.46, 0.38, 0.49, 0.51),
    boundary_rate = c(0.18, 0.14, 0.16, 0.12, 0.17, 0.15),
    dot_rate = c(0.34, 0.42, 0.38, 0.46, 0.35, 0.37),
    matches = c(30L, 10L, 20L, 60L, 50L, 25L),
    balls = c(6000L, 2000L, 4000L, 12000L, 10000L, 5000L),
    last_match = as.Date(c(
      "2022-07-01", "2026-08-15",
      "2017-11-29", "2026-06-21",
      "2021-07-02", "2026-09-15"
    )),
    as_at = as.Date(rep("2026-12-17", 6)),
    run_rate = c(0.05, -0.016667, 0.033333, -0.033333, 0.008333, 0.016667),
    wicket_rate = c(0.000833, -0.0025, 0.001667, 0.0, 0.000417, -0.000417)
  )
  data.table::setattr(vp, "format_defaults", list(par_score = 160.0))

  out <- deduplicate_venue_profiles(vp)

  # 6 rows -> 4 rows (Old Trafford merged, Chattogram merged, County Ground & Bristol kept separate!)
  expect_equal(nrow(out), 4L)
  expect_equal(names(out), names(vp))
  expect_equal(attr(out, "format_defaults"), list(par_score = 160.0))
  expect_true(all(c("County Ground", "County Ground, Bristol") %in% out$venue))
  expect_false("Old Trafford" %in% out$venue)
  expect_false("Zahur Ahmed Chowdhury Stadium, Chittagong" %in% out$venue)

  # Old Trafford: weights 6000 (75%) and 2000 (25%)
  ot <- out[venue == "Old Trafford, Manchester"]
  expect_identical(ot$matches, 40L)
  expect_identical(ot$balls, 8000L)
  expect_equal(ot$par_score, 0.75 * 170.0 + 0.25 * 150.0, tolerance = 1e-12)
  expect_equal(ot$run_factor, 0.75 * 6.0 + 0.25 * (-2.0), tolerance = 1e-12)
  expect_equal(ot$wicket_factor, 0.75 * 0.10 + 0.25 * (-0.30), tolerance = 1e-12)
  expect_equal(ot$pace_vs_spin_edge, 0.75 * 3.0 + 0.25 * 1.0, tolerance = 1e-12)
  expect_equal(ot$chase_bias, 0.75 * 0.08 + 0.25 * 0.00, tolerance = 1e-12)
  expect_equal(ot$boundary_rate, 0.75 * 0.18 + 0.25 * 0.14, tolerance = 1e-12)
  expect_equal(ot$dot_rate, 0.75 * 0.34 + 0.25 * 0.42, tolerance = 1e-12)
  expect_true(is.na(ot$draw_rate))
  expect_equal(ot$last_match, as.Date("2026-08-15"))

  # Chattogram: weights 4000 (25%) and 12000 (75%)
  ch <- out[venue == "Zahur Ahmed Chowdhury Stadium, Chattogram"]
  expect_identical(ch$matches, 80L)
  expect_identical(ch$balls, 16000L)
  expect_equal(ch$par_score, 0.25 * 160.0 + 0.75 * 140.0, tolerance = 1e-12)
  expect_equal(ch$last_match, as.Date("2026-06-21"))

  # Strictly idempotent (clear any secondary index created by data.table subsetting above)
  data.table::setindex(out, NULL)
  expect_equal(deduplicate_venue_profiles(out), out, tolerance = 1e-12)
})

test_that("deduplicate_venue_profiles handles zero-ball fallback and preserves separate genders", {
  vp <- data.table::data.table(
    venue = c("Old Trafford", "Old Trafford, Manchester", "Old Trafford", "Old Trafford, Manchester"),
    gender = c("male", "male", "female", "female"),
    par_score = c(170.0, 150.0, 140.0, 120.0),
    matches = c(3L, 1L, 10L, 10L),
    balls = c(0L, 0L, 1200L, 1200L),
    runs = c(510L, 150L, 1400L, 1200L),
    wickets = c(18L, 6L, 60L, 50L)
  )
  out <- deduplicate_venue_profiles(vp)
  expect_equal(nrow(out), 2L)

  # Male group has 0 balls -> falls back cleanly to match weights (3 vs 1)
  m_row <- out[gender == "male"]
  expect_equal(m_row$venue, "Old Trafford, Manchester")
  expect_equal(m_row$matches, 4L)
  expect_equal(m_row$runs, 660L)
  expect_equal(m_row$wickets, 24L)
  expect_equal(m_row$par_score, 0.75 * 170.0 + 0.25 * 150.0, tolerance = 1e-12)

  # Female group stays separate from male group
  f_row <- out[gender == "female"]
  expect_equal(f_row$matches, 20L)
  expect_equal(f_row$balls, 2400L)
  expect_equal(f_row$par_score, 130.0, tolerance = 1e-12)
})
