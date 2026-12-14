# Regression & equivalence tests for Part B SQL pushdown & vectorisation speedups

test_that("SQL-pushed build_player_id_map handles bare names, co-appearances, and multi-hash exclusions identically", {
  skip_if_not_installed("duckdb")
  conn <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(conn, "CREATE SCHEMA cricsheet")
  DBI::dbExecute(conn, "
    CREATE TABLE cricsheet.players (player_id VARCHAR, player_name VARCHAR);
    INSERT INTO cricsheet.players VALUES
      ('J Smith', 'J Smith'),
      ('hash_js1', 'J Smith'),
      ('E Jones', 'E Jones'),
      ('hash_ej1', 'E Jones'),
      ('A Sharma', 'A Sharma'),
      ('hash_as1', 'A Sharma'),
      ('hash_as2', 'A Sharma'),
      ('Unreg Player', 'Unreg Player');
  ")
  DBI::dbExecute(conn, "
    CREATE TABLE cricsheet.deliveries (match_id VARCHAR, batter_id VARCHAR, bowler_id VARCHAR);
    INSERT INTO cricsheet.deliveries VALUES
      ('m1', 'J Smith', 'hash_ej1'),
      ('m2', 'hash_js1', 'hash_as1'),
      ('m3', 'J Smith', 'hash_as2'),
      ('m4', 'E Jones', 'hash_ej1'),
      ('m5', 'A Sharma', 'Unreg Player');
  ")

  idmap <- suppressMessages(build_player_id_map(conn))
  expect_equal(nrow(idmap), 1L)
  expect_equal(idmap$player_id, "J Smith")
  expect_equal(idmap$canonical_id, "hash_js1")
  expect_equal(idmap$player_name, "J Smith")
  expect_equal(idmap$apps, 2L)

  # Fast chmatch canonicalise_player_ids rewrites in place and is idempotent
  dt <- data.table::data.table(
    batter_id = c("J Smith", "hash_js1", NA_character_),
    bowler_id = c("E Jones", "J Smith", "Unreg Player")
  )
  canonicalise_player_ids(dt, idmap, cols = c("batter_id", "bowler_id"))
  expect_equal(dt$batter_id, c("hash_js1", "hash_js1", NA_character_))
  expect_equal(dt$bowler_id, c("E Jones", "hash_js1", "Unreg Player"))

  # Empty map is a fast no-op
  dt_copy <- data.table::copy(dt)
  canonicalise_player_ids(dt, idmap[0], cols = c("batter_id", "bowler_id"))
  expect_identical(dt, dt_copy)
})

test_that("fit_situational_lambda SQL pushdown matches in-memory deliveries path bit-for-bit", {
  skip_if_not_installed("duckdb")
  conn <- DBI::dbConnect(duckdb::duckdb(), ":memory:")
  on.exit(DBI::dbDisconnect(conn, shutdown = TRUE), add = TRUE)

  DBI::dbExecute(conn, "CREATE SCHEMA cricsheet")
  set.seed(123)
  n_m <- 120L
  m_dt <- data.table::data.table(
    match_id = sprintf("m%03d", seq_len(n_m)),
    match_type = "t20",
    gender = "male",
    balls_per_over = 6L,
    match_date = as.Date("2022-01-01") + seq_len(n_m)
  )
  d_list <- lapply(seq_len(n_m), function(i) {
    ov <- rep(0:19, each = 6L)
    bl <- rep(1:6, times = 20L)
    runs_t <- sample(c(0L, 1L, 1L, 2L, 4L, 6L), 120L, replace = TRUE)
    wkt <- as.integer(runif(120L) < 0.045)
    wf <- pmin(10L, cumsum(wkt))
    keep <- which(wf <= 9L | (wf == 10L & !duplicated(wf == 10L)))
    data.table::data.table(
      match_id = m_dt$match_id[i],
      match_date = m_dt$match_date[i],
      innings = 1L,
      over = ov[keep],
      ball = bl[keep],
      runs_total = runs_t[keep],
      total_runs = cumsum(runs_t)[keep],
      wickets_fallen = wf[keep],
      is_wicket = wkt[keep]
    )
  })
  d_dt <- data.table::rbindlist(d_list)

  DBI::dbWriteTable(conn, DBI::Id(schema = "cricsheet", table = "matches"), m_dt)
  DBI::dbWriteTable(conn, DBI::Id(schema = "cricsheet", table = "deliveries"), d_dt)

  d_mem <- data.table::copy(d_dt)
  d_mem[, `:=`(cum_runs = total_runs, gender = "male")]

  q_sql <- bouncer:::.query_lo_dls_cells(conn, "t20", "male", NULL, 120L)
  s_sql <- bouncer:::.fit_dls_surface_from_cells(
    q_sql$cells, max_balls = 120L,
    n_matches = q_sql$n_matches, n_deliveries = q_sql$n_deliveries,
    mean_inn1_total = q_sql$mean_inn1_total, min_cell = 5L
  )
  s_mem <- bouncer:::.fit_dls_surface_dt(d_mem, max_balls = 120L, min_cell = 5L)

  expect_equal(s_sql$n_matches, s_mem$n_matches)
  expect_equal(s_sql$n_deliveries, s_mem$n_deliveries)
  expect_lt(max(abs(s_sql$grid$exp_runs - s_mem$grid$exp_runs)), 1e-12)
})

test_that("fit_competition_offsets is deterministic across row-order permutations", {
  set.seed(42)
  # Construct players bridging comp_u to two reference comps with exact tied ball counts
  ref_a <- data.table::data.table(comp = "RefA", pid = paste0("p", 1:20), v = rnorm(20, 0.1, 0.05))
  ref_b <- data.table::data.table(comp = "RefB", pid = paste0("p", 1:20), v = rnorm(20, -0.1, 0.05))
  unr   <- data.table::data.table(comp = "CupX", pid = paste0("p", 1:20), v = rnorm(20, 0.3, 0.05))
  b1 <- data.table::rbindlist(rep(list(ref_a, ref_b, unr), 25L))
  b2 <- b1[sample.int(.N)]

  o1 <- suppressMessages(fit_competition_offsets(b1, "pid", "v", c("RefA", "RefB")))
  o2 <- suppressMessages(fit_competition_offsets(b2, "pid", "v", c("RefA", "RefB")))
  expect_identical(o1$comp, o2$comp)
  expect_lt(max(abs(o1$offset - o2$offset)), 1e-12)
})
