test_that("classify_odi_pool strictly fences M_intl_FM from F_intl, M_intl_Assoc, and club", {
  # 1. Men's Full Member vs Full Member ODIs -> M_intl_FM
  expect_identical(
    classify_odi_pool(
      event_name = c("England tour of India", "Pakistan Tri-Nation Series 2025",
                     "ICC Champions Trophy 2025", "Ireland tour of Bangladesh"),
      team1      = c("India", "Pakistan", "Australia", "Bangladesh"),
      team2      = c("England", "New Zealand", "South Africa", "Ireland"),
      team_type  = rep("international", 4L),
      gender     = rep("male", 4L)
    ),
    rep("M_intl_FM", 4L)
  )

  # Date-aware Full Member promotion for Ireland & Afghanistan (2017-06-22)
  expect_identical(
    classify_odi_pool(
      team1      = c("Ireland", "Afghanistan", "Ireland", "Afghanistan"),
      team2      = c("England", "Zimbabwe", "England", "Zimbabwe"),
      team_type  = rep("international", 4L),
      gender     = rep("male", 4L),
      match_date = as.Date(c("2015-05-08", "2017-06-21", "2017-06-22", "2025-03-01"))
    ),
    c("M_intl_Assoc", "M_intl_Assoc", "M_intl_FM", "M_intl_FM")
  )

  # 2. Women's International ODIs (both FM and Associate) -> F_intl
  expect_identical(
    classify_odi_pool(
      event_name = c("ICC Women's Championship 2022", "Women's ODI Series", "ICC Women's World Cup"),
      team1      = c("India Women", "Thailand Women", "Australia"),
      team2      = c("Ireland Women", "Netherlands Women", "England"),
      team_type  = rep("international", 3L),
      gender     = rep("female", 3L)
    ),
    rep("F_intl", 3L)
  )
  # Gender inferred from Women suffix even when gender = NULL
  expect_identical(
    classify_odi_pool(team1 = "New Zealand Women", team2 = "South Africa Women"),
    "F_intl"
  )

  # 3. Men's Associate & FM-vs-Associate ODIs -> M_intl_Assoc (strictly fenced from M_intl_FM!)
  expect_identical(
    classify_odi_pool(
      event_name = c("ICC Men's Cricket World Cup League 2 2024", "Asia Cup 2023",
                     "ICC Cricket World Cup Qualifier", "Bilateral ODI"),
      team1      = c("Oman", "India", "South Africa", "UAE"),
      team2      = c("Namibia", "Nepal", "Netherlands", "USA"),
      team_type  = rep("international", 4L),
      gender     = rep("male", 4L)
    ),
    rep("M_intl_Assoc", 4L)
  )

  # 4. Domestic List A / club (Men's & Women's) & youth/A-teams -> club
  expect_identical(
    classify_odi_pool(
      event_name = c("One-Day Cup (Australia) 2024", "The Ford Trophy",
                     "Rachael Heyhoe Flint Trophy", "Vijay Hazare Trophy",
                     "Metro Bank One-Day Cup", "ICC Under-19 World Cup",
                     "India A tour of Australia"),
      team1      = c("Tasmania", "Canterbury", "Southern Vipers", "Mumbai",
                     "Yorkshire", "India Under-19s", "India A"),
      team2      = c("New South Wales", "Wellington", "Northern Diamonds", "Karnataka",
                     "Lancashire", "Australia Under-19s", "Australia A"),
      gender     = c("male", "male", "female", "male", "male", "male", "male")
    ),
    rep("club", 7L)
  )
  # Explicit team_type = "club" always maps to club (including women's domestic)
  expect_identical(
    classify_odi_pool(team1 = "Victoria Women", team2 = "Queensland Women",
                      team_type = "club", gender = "female"),
    "club"
  )

  # 5. Missing/empty inputs never silently promote to M_intl_FM
  expect_identical(classify_odi_pool(), character(0L))
  expect_identical(classify_odi_pool(event_name = NA_character_), "M_intl_Assoc")
})


test_that("compute_odi_zero_sum_elo enforces zero-sum, non-inflation, causality, pool isolation, and symmetry", {
  # 1. Exact zero-sum invariant (when reg_rate = 0, pool rating sum is strictly conserved!)
  zs_df <- data.frame(
    match_id      = paste0("m", 1:6),
    match_date    = as.Date("2024-01-01") + c(0, 0, 5, 10, 15, 20),
    team1         = c("India", "Australia", "India", "England", "Nepal", "Australia"),
    team2         = c("Australia", "England", "Nepal", "India", "Australia", "India"),
    team_type     = rep("international", 6L),
    gender        = rep("male", 6L),
    home_side     = c(1, 0, 1, 1, 0, 1),
    actual_margin = c(45, -30, 120, 15, -80, 25),
    team1_wins    = c(1, 0, 1, 1, 0, 1),
    stringsAsFactors = FALSE
  )
  res_0 <- compute_odi_zero_sum_elo(zs_df, reg_rate_m_intl = 0.0)
  # 3 Full Members (3 * 1750) + 1 Associate (1 * 1250) = 6500 conserved identically!
  expect_equal(sum(res_0$state$rating), 3 * 1750.0 + 1 * 1250.0, tolerance = 1e-10)
  # Same-day causality: m1 and m2 on 2024-01-01 both see pre-day starting Elo for Australia (1750)
  expect_equal(res_0$e2[1], 1750.0, tolerance = 1e-12)
  expect_equal(res_0$e1[2], 1750.0, tolerance = 1e-12)

  # 2. Non-inflation & non-compression test over 400+ matches across all 4 pools
  set.seed(202701)
  fms    <- c("India", "Australia", "England", "South Africa", "New Zealand", "Pakistan")
  assocs <- c("Nepal", "Oman", "Namibia", "Scotland", "Netherlands", "UAE", "USA", "Canada")
  clubs  <- c("Tasmania", "New South Wales", "Victoria", "Queensland", "Western Australia", "South Australia")

  mk_pool <- function(n_m, teams, start_d, tt, gnd, p_hi = 0.72) {
    t1 <- sample(teams, n_m, replace = TRUE)
    t2 <- sample(teams, n_m, replace = TRUE)
    same <- t1 == t2
    while (any(same)) {
      t2[same] <- sample(teams, sum(same), replace = TRUE)
      same <- t1 == t2
    }
    str_idx <- stats::setNames(seq(1.0, 0.0, length.out = length(teams)), teams)
    p1 <- stats::plogis(1.4 * (unname(str_idx[t1]) - unname(str_idx[t2])))
    y1 <- as.numeric(stats::runif(n_m) < p1)
    data.frame(
      match_id      = paste0(tt, "_", gnd, "_", seq_len(n_m)),
      match_date    = start_d + sort(sample(0:1800, n_m, replace = TRUE)),
      team1         = t1,
      team2         = t2,
      team_type     = rep(tt, n_m),
      gender        = rep(gnd, n_m),
      home_side     = sample(c(-1, 0, 1), n_m, replace = TRUE),
      actual_margin = ifelse(y1 == 1, stats::runif(n_m, 10, 120), -stats::runif(n_m, 10, 120)),
      team1_wins    = y1,
      stringsAsFactors = FALSE
    )
  }

  sim_all <- rbind(
    mk_pool(220L, c(fms, assocs), as.Date("2020-01-01"), "international", "male"),
    mk_pool(120L, paste(c(fms, assocs[1:4]), "Women"), as.Date("2020-01-01"), "international", "female"),
    mk_pool(100L, clubs, as.Date("2020-01-01"), "club", "male"),
    mk_pool(60L, paste(clubs, "Women"), as.Date("2020-01-01"), "club", "female")
  )

  e_all <- compute_odi_zero_sum_elo(sim_all)
  # Non-inflation: stays bounded well below 2200 (never drifts toward legacy 3135!)
  expect_lt(max(c(e_all$e1, e_all$e2, e_all$state$rating)), 2200.0)
  expect_gt(min(c(e_all$e1, e_all$e2, e_all$state$rating)), 800.0)
  # Non-compression in F_intl: K = 60 creates meaningful spread across Women's teams
  f_state <- e_all$state[elo_pool == "F_intl"]
  expect_gt(max(f_state$rating) - min(f_state$rating), 150.0)

  # Strict pool isolation: flipping all F_intl and club winners leaves M_intl bit-for-bit identical
  sim_mut <- sim_all
  non_mi <- !(sim_mut$team_type == "international" & sim_mut$gender == "male")
  sim_mut$team1_wins[non_mi] <- 1.0 - sim_mut$team1_wins[non_mi]
  e_mut <- compute_odi_zero_sum_elo(sim_mut)
  mi_idx <- which(!non_mi)
  expect_equal(e_all$e1[mi_idx], e_mut$e1[mi_idx], tolerance = 1e-12)
  expect_equal(e_all$e2[mi_idx], e_mut$e2[mi_idx], tolerance = 1e-12)

  # Strict causality: flipping the last 20 rows leaves the earliest 50 rows bit-for-bit identical
  sim_fut <- sim_all
  sim_fut <- sim_fut[order(sim_fut$match_date, sim_fut$match_id), ]
  cutoff_d <- sim_fut$match_date[50L]
  late_idx <- which(sim_fut$match_date > cutoff_d)
  sim_fut$team1_wins[late_idx] <- 1.0 - sim_fut$team1_wins[late_idx]
  e_ord1 <- compute_odi_zero_sum_elo(sim_all[order(sim_all$match_date, sim_all$match_id), ])
  e_ord2 <- compute_odi_zero_sum_elo(sim_fut)
  early_idx <- which(sim_fut$match_date <= cutoff_d)
  expect_equal(e_ord1$ed[early_idx], e_ord2$ed[early_idx], tolerance = 1e-12)

  # Exact Team 1 <-> Team 2 swap symmetry
  sim_sw <- sim_all
  sim_sw$team1 <- sim_all$team2
  sim_sw$team2 <- sim_all$team1
  sim_sw$home_side <- -sim_all$home_side
  sim_sw$actual_margin <- -sim_all$actual_margin
  sim_sw$team1_wins <- 1.0 - sim_all$team1_wins
  e_sw <- compute_odi_zero_sum_elo(sim_sw)
  expect_lt(max(abs(e_all$ed + e_sw$ed)), 1e-12)
  expect_lt(max(abs(e_all$ed_shr + e_sw$ed_shr)), 1e-12)
})


test_that("verify_odi_team_orientation detects and repairs swapped team1 <-> team2 rows cleanly", {
  matches_ref <- data.frame(
    match_id       = c("m1", "m2", "m3", "m4"),
    team1          = c("India", "Pakistan", "United Arab Emirates", "Australia Women"),
    team2          = c("England", "New Zealand", "Oman", "India Women"),
    outcome_winner = c("India", "New Zealand", "United Arab Emirates", "India Women"),
    stringsAsFactors = FALSE
  )

  # Rows m2 and m3 are swapped relative to canonical matches_ref (and m3 uses UAE alias!)
  feats <- data.frame(
    match_id          = c("m1", "m2", "m3", "m4"),
    team1             = c("India", "New Zealand", "Oman", "Australia Women"),
    team2             = c("England", "Pakistan", "UAE", "India Women"),
    zs2_e1            = c(1820, 1740, 1280, 1920),
    zs2_e2            = c(1710, 1770, 1310, 1780),
    zs2_ed            = c(110, -30, -30, 140),
    zs2_ed_shr        = c(105, -28, -25, 130),
    dr_t              = c(0.06, 0.01, -0.04, 0.12),
    dw_t              = c(0.30, -0.12, 0.05, 0.20),
    c_pr2_wbat8_diff  = c(2.2, 0.1, -0.5, 1.8),
    team1_is_home     = c(1, -1, 1, 1),
    home_side         = c(1, -1, 1, 1),
    chasing_side      = c(1, -1, -1, 1),
    chase_x_venue_eb  = c(0.22, 0.04, -0.14, -0.02),
    chase_night       = c(1, -1, 0, 0),
    chase_x_dew_belt  = c(1, -1, 0, 0),
    t1_bats_first     = c(FALSE, TRUE, TRUE, FALSE),
    team1_h2h_wins    = c(7, 3, 2, 8),
    team1_h2h_total   = c(10, 10, 6, 10),
    team1_wins        = c(1, 1, 0, 0),
    stringsAsFactors  = FALSE
  )

  fixed <- verify_odi_team_orientation(feats, matches_ref)
  sm <- attr(fixed, "orientation_summary")

  expect_equal(sm$n_total, 4L)
  expect_equal(sm$n_same, 2L)
  expect_equal(sm$n_swapped, 2L)
  expect_equal(sm$n_unmatched, 0L)
  expect_equal(sm$swap_rate, 0.5, tolerance = 1e-12)
  expect_equal(sm$winner_agreement, 1.0, tolerance = 1e-12)

  # Unswapped rows (m1, m4) untouched
  expect_equal(fixed$team1[c(1, 4)], c("India", "Australia Women"))
  expect_equal(fixed$zs2_ed[c(1, 4)], c(110, 140))

  # Swapped rows (m2, m3) repaired across teams, Elo pairs, diffs, physics, post-toss, H2H, and target
  expect_equal(fixed$team1[2:3], c("Pakistan", "UAE"))
  expect_equal(fixed$team2[2:3], c("New Zealand", "Oman"))
  expect_equal(fixed$zs2_e1[2:3], c(1770, 1310))
  expect_equal(fixed$zs2_e2[2:3], c(1740, 1280))
  expect_equal(fixed$zs2_ed[2:3], c(30, 30))
  expect_equal(fixed$zs2_ed_shr[2:3], c(28, 25))
  expect_equal(fixed$dr_t[2:3], c(-0.01, 0.04))
  expect_equal(fixed$dw_t[2:3], c(0.12, -0.05))
  expect_equal(fixed$c_pr2_wbat8_diff[2:3], c(-0.1, 0.5))
  expect_equal(fixed$team1_is_home[2:3], c(1, -1))
  expect_equal(fixed$chasing_side[2:3], c(1, 1))
  expect_equal(fixed$chase_x_venue_eb[2:3], c(-0.04, 0.14))
  expect_equal(fixed$chase_night[2:3], c(1, 0))
  expect_equal(fixed$chase_x_dew_belt[2:3], c(1, 0))
  expect_equal(fixed$t1_bats_first[2:3], c(FALSE, FALSE))
  expect_equal(fixed$team1_h2h_wins[2:3], c(7, 4))
  expect_equal(fixed$team1_wins, c(1, 0, 1, 0))
})


test_that("predict_odi_a1_post_toss matches locked 2025-2026 parquet (< 1e-12) and preserves exact symmetry & zero-toss", {
  # Exact 5 locked 2025-2026 fixture rows from 10_locked_2025_2026_oneshot.R / locked_2025_2026_preds.parquet
  # Covering all 4 ODI pools: F_intl, club, M_intl_FM (x2 night dew-belt), M_intl_Assoc
  fixtures <- data.frame(
    match_id            = c("1459897", "1444484", "1439904", "1442220", "1468880"),
    match_date          = as.Date(c("2025-01-10", "2025-02-05", "2025-02-06", "2025-02-08", "2025-02-10")),
    event_name          = c("ICC Women's Championship 2022", "One-Day Cup (Australia) 2024",
                            "England tour of India", "Pakistan Tri-Nation Series 2025",
                            "ICC Men's Cricket World Cup League 2 2024"),
    team1               = c("India Women", "Tasmania", "India", "Pakistan", "Oman"),
    team2               = c("Ireland Women", "New South Wales", "England", "New Zealand", "Namibia"),
    team_type           = c("international", "club", "international", "international", "international"),
    gender              = c("female", "male", "male", "male", "male"),
    has_toss            = c(TRUE, TRUE, TRUE, TRUE, TRUE),
    chasing_side        = c(1, -1, 1, 1, 1),
    chase_x_venue_eb    = c(-0.019568695071658121, 0, 0.22218801216293355, -0.039312192419756128, 0.14182100111058898),
    chase_night         = c(0, 0, 1, 1, 0),
    chase_x_dew_belt    = c(0, 0, 1, 1, 0),
    zs2_ed              = c(427.18573330648314, -23.04153219391992, 136.38995078593621, 27.587742167580245, 37.596831690393174),
    zs2_ed_shr          = c(361.46485125933191, -15.951829980406098, 132.60134104188242, 26.808794153436803, 30.761044110321688),
    rt_eta              = c(1.3737130906396551, -0.080158503238273338, 0.86146877545955136, 0.64120824803581666, 0.57299059498856497),
    kal_eta             = c(1.9303280470112028, -0.15435001568692003, 1.0157459640759303, 0.60621592983405137, 0.5956795196005914),
    kal_fast_eta        = c(1.8591427038868751, -0.11230989530817738, 0.71641188732555616, 0.63450294193943901, 0.9257204638379446),
    dr_t                = c(0.31486099088577413, -0.033092339987141367, 0.062762689167449787, -0.010088051592438148, -0.050281681521098784),
    dw_t                = c(0.42430000189017392, -0.086615865114392232, 0.30617369850747078, 0.12143841643926191, 0.059040210733986707),
    c_pr2_wbat8_diff    = c(4.3578992259848466, -0.23577307883906329, 2.2729248951892895, -0.072052091224624526, 0.081924872678433402),
    c_pr2_wbwl6_diff    = c(1.0011902644710831, -1.3440793581670878, 3.1440768175829339, 2.7742655061917478, 1.1742136010494262),
    c_pr2_bat11_diff    = c(27.618482493855602, 0.28689078230487297, 3.6908152863069077, 3.3959440050998353, -4.4983706231826091),
    c_pr2_bwl11_diff    = c(4.5370561994187213, -15.290560646588901, 13.950132632371805, 14.830066055983508, 8.5190127188326343),
    c_xi_stars_diff     = c(3, 0, -3, 0, 0),
    c_xi_front_bwl_diff = c(0, -2, 0, 0, 1),
    c_pr2_cov_diff      = c(-0.090909090909090939, -0.090909090909090939, -0.18181818181818177, 0.090909090909090939, -0.18181818181818177),
    xi_turnover_diff    = c(0, 0.27272727272727271, 0, 0.18181818181818188, 0),
    b2b_diff            = c(0, 0, 0, 0, 0),
    form21_diff         = c(0.17204119732510148, -0.0072998117521317907, 0.0078613039833313469, 0.042035796343268372, 0.027506900149012803),
    series14_h2h_diff   = c(0, 0, 0, 0, 0),
    team1_is_home       = c(1, 0, 1, 1, 1),
    stringsAsFactors    = FALSE
  )
  expected_p_a1_pt <- c(
    0.94660596599577629,
    0.39576694064490048,
    0.76802587050777515,
    0.61139052586174569,
    0.67056256745488108
  )
  expected_pt_shift <- c(
    0.16630717161984673,
    -0.16961188088509602,
    -0.13348394681823997,
    -0.1776454070374559,
    0.19356223499204361
  )

  # 1. Exact locked 2025-2026 parity (< 1e-12) in full_model mode
  pr <- predict_odi_a1_post_toss(fixtures, mode = "full_model")
  expect_true(data.table::is.data.table(pr))
  expect_true(all(c(
    "pred_win", "pred_win_pre_toss", "pt_logit_shift", "fair_odds_1", "fair_odds_2",
    "odi_pool", "is_full_member_odi", "odi_model_engine"
  ) %in% names(pr)))
  expect_lt(max(abs(pr$pred_win - expected_p_a1_pt)), 1e-12)
  expect_lt(max(abs(pr$pt_logit_shift - expected_pt_shift)), 1e-12)
  expect_equal(pr$odi_pool, c("F_intl", "club", "M_intl_FM", "M_intl_FM", "M_intl_Assoc"))
  expect_equal(pr$is_full_member_odi, c(FALSE, FALSE, TRUE, TRUE, FALSE))
  expect_equal(pr$odi_model_engine, rep("a1_linphys_zs2_post_toss", 5L))
  expect_equal(pr$fair_odds_1, 1.0 / pr$pred_win, tolerance = 1e-12)
  expect_equal(pr$fair_odds_2, 1.0 / (1.0 - pr$pred_win), tolerance = 1e-12)

  # 2. Exact parity in post_toss_head mode (using pre_toss_p1 from full_model)
  pr_pt <- predict_odi_a1_post_toss(fixtures, pre_toss_p1 = pr$pred_win_pre_toss, mode = "post_toss_head")
  expect_lt(max(abs(pr_pt$pred_win - expected_p_a1_pt)), 1e-12)
  expect_lt(max(abs(pr_pt$pt_logit_shift - expected_pt_shift)), 1e-12)

  # 3. Exact Team 1 <-> Team 2 swap symmetry (< 1e-12) in BOTH full_model and post_toss_head modes
  anti_cols <- c(
    "chasing_side", "chase_x_venue_eb", "chase_night", "chase_x_dew_belt",
    "zs2_ed", "zs2_ed_shr", "rt_eta", "kal_eta", "kal_fast_eta", "dr_t", "dw_t",
    "c_pr2_wbat8_diff", "c_pr2_wbwl6_diff", "c_pr2_bat11_diff", "c_pr2_bwl11_diff",
    "c_xi_stars_diff", "c_xi_front_bwl_diff", "c_pr2_cov_diff",
    "xi_turnover_diff", "b2b_diff", "form21_diff", "series14_h2h_diff", "team1_is_home"
  )
  fx_mir <- fixtures
  fx_mir$team1 <- fixtures$team2
  fx_mir$team2 <- fixtures$team1
  for (cc in anti_cols) fx_mir[[cc]] <- -fixtures[[cc]]

  pr_mir <- predict_odi_a1_post_toss(fx_mir, mode = "full_model")
  expect_lt(max(abs(pr$pred_win + pr_mir$pred_win - 1.0)), 1e-12)
  expect_lt(max(abs(pr$pred_win_pre_toss + pr_mir$pred_win_pre_toss - 1.0)), 1e-12)
  expect_lt(max(abs(pr$pt_logit_shift + pr_mir$pt_logit_shift)), 1e-12)

  pr_pt_mir <- predict_odi_a1_post_toss(fx_mir, pre_toss_p1 = 1.0 - pr$pred_win_pre_toss, mode = "post_toss_head")
  expect_lt(max(abs(pr_pt$pred_win + pr_pt_mir$pred_win - 1.0)), 1e-12)

  # 4. Exact 0.0 post-toss shift when has_toss == FALSE
  fx_nt <- fixtures
  fx_nt$has_toss <- FALSE
  pr_nt <- predict_odi_a1_post_toss(fx_nt, mode = "full_model")
  expect_equal(pr_nt$pt_logit_shift, rep(0.0, 5L), tolerance = 1e-12)
  expect_equal(pr_nt$pred_win, pr_nt$pred_win_pre_toss, tolerance = 1e-12)

  # 5. Stabilization cap |pt_logit_shift| <= 0.45 under extreme venue chase logit
  ext_df <- data.frame(
    match_id = c("ext_pos", "ext_neg"),
    team1 = c("India", "India"), team2 = c("England", "England"),
    has_toss = c(TRUE, TRUE),
    chasing_side = c(1, -1),
    chase_x_venue_eb = c(5.0, -5.0),
    chase_night = c(0, 0),
    chase_x_dew_belt = c(0, 0),
    stringsAsFactors = FALSE
  )
  pr_ext <- predict_odi_a1_post_toss(ext_df, pre_toss_p1 = c(0.5, 0.5), mode = "post_toss_head")
  expect_equal(pr_ext$pt_logit_shift, c(0.45, -0.45), tolerance = 1e-12)
})


test_that("reprice_cricket_post_toss routes ODI metadata to A1_LinPhys_PT while preserving legacy ODI calls", {
  # 1. Legacy ODI call (no metadata / odi_pool) stays bit-for-bit identical
  leg <- reprice_cricket_post_toss(
    p_team1_pre = 0.50, toss_winner = "team1", toss_decision = "field",
    venue_chase_rate = 0.50, venue_matches = 40,
    dew_index = 2.0, swing_index = 0.0, b2b_diff = 1.0, format = "odi"
  )
  expect_equal(leg$toss_logit_shift, 0.0, tolerance = 1e-12)
  expect_equal(leg$context_logit_shift, -0.0292, tolerance = 1e-12)
  expect_equal(leg$odi_model_engine, "odi_post_toss")
  expect_true(is.na(leg$odi_pool))

  # 2. ODI with metadata (locked fixture 1439904: India vs England, D/N in India dew belt, India chases!)
  p_pre_1439904 <- stats::plogis(1.330681510316424)
  rp_odi <- reprice_cricket_post_toss(
    p_team1_pre    = p_pre_1439904,
    toss_winner    = "team2",
    toss_decision  = "bat",
    format         = "odi",
    event_name     = "England tour of India",
    team1          = "India",
    team2          = "England",
    gender         = "male",
    venue_chase_eb = 0.22218801216293355,
    is_night       = 1.0,
    country        = "India"
  )
  expect_equal(rp_odi$odi_pool, "M_intl_FM")
  expect_true(rp_odi$is_full_member_odi)
  expect_equal(rp_odi$odi_model_engine, "a1_linphys_zs2_post_toss")
  expect_equal(rp_odi$p_team1, 0.76802587050777515, tolerance = 1e-12)
  expect_equal(rp_odi$toss_logit_shift, -0.13348394681823997, tolerance = 1e-12)

  # Exact Team 1 <-> Team 2 swap symmetry through reprice_cricket_post_toss()
  rp_odi_sw <- reprice_cricket_post_toss(
    p_team1_pre    = 1.0 - p_pre_1439904,
    toss_winner    = "team1",
    toss_decision  = "bat",
    format         = "odi",
    event_name     = "England tour of India",
    team1          = "England",
    team2          = "India",
    gender         = "male",
    venue_chase_eb = 0.22218801216293355,
    is_night       = 1.0,
    country        = "India"
  )
  expect_lt(abs(rp_odi$p_team1 + rp_odi_sw$p_team1 - 1.0), 1e-12)
  expect_lt(abs(rp_odi$toss_logit_shift + rp_odi_sw$toss_logit_shift), 1e-12)

  # 3. ODI pending toss -> exact 0.0 shift & pending engine tag
  rp_pend <- reprice_cricket_post_toss(
    p_team1_pre = 0.62,
    format      = "odi",
    event_name  = "ICC Men's Cricket World Cup League 2",
    team1       = "Oman",
    team2       = "Namibia"
  )
  expect_equal(rp_pend$odi_pool, "M_intl_Assoc")
  expect_false(rp_pend$is_full_member_odi)
  expect_equal(rp_pend$odi_model_engine, "a1_linphys_zs2_pending_toss")
  expect_equal(rp_pend$p_team1, 0.62, tolerance = 1e-12)
})
