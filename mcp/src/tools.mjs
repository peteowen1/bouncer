import {
  buildPlayerIndex,
  foldText,
  loadFieldingRatings,
  loadHawkeyeSkill,
  loadPlayerHawkeye,
  loadPredictions,
  loadRatings,
  loadT20Props,
  loadTeams,
  loadVenues,
  resolvePlayer,
  toNum,
} from "./data.mjs";

const SITE_PLAYER_URL = (id) => `https://inthegame.blog/cricket/player#id=${encodeURIComponent(id)}`;

const LENGTH_LABELS = {
  SHORT: "Short",
  SHORT_OF_A_GOOD_LENGTH: "Back of Length",
  GOOD_LENGTH: "Good Length",
  FULL: "Full",
  YORKER: "Yorker",
  FULL_TOSS: "Full Toss",
};

const LINE_LABELS = {
  WIDE_OUTSIDE_OFFSTUMP: "Wide Off",
  OUTSIDE_OFFSTUMP: "Outside Off",
  ON_THE_STUMPS: "On Stumps",
  DOWN_LEG: "Down Leg",
  WIDE_DOWN_LEG: "Wide Leg",
};

function round(v, d = 2) {
  const n = toNum(v);
  if (n == null) return null;
  const f = 10 ** d;
  return Math.round(n * f) / f;
}

function safeJson(s, fallback) {
  if (!s) return fallback;
  if (typeof s === "object") return s;
  try {
    return JSON.parse(s);
  } catch {
    return fallback;
  }
}

export async function handleSearchPlayers({ query, country, bucket, limit = 15 }) {
  const ratings = await loadRatings();
  const idx = buildPlayerIndex(ratings);
  const fq = foldText(query || "");
  const fc = foldText(country || "");
  const fb = foldText(bucket || "");

  const hits = [];
  for (const p of idx.values()) {
    if (fc && !foldText(p.country).includes(fc)) continue;
    const fmtRows = fb ? p.formats.filter((r) => foldText(r.bucket) === fb) : p.formats;
    if (fb && !fmtRows.length) continue;

    let matchScore = 1;
    if (fq) {
      const fn = foldText(p.name);
      const sn = foldText(p.short_name);
      const tokens = fq.split(/\s+/).filter(Boolean);
      if (p.player_id === query.trim()) matchScore = 120;
      else if (fn === fq || sn === fq) matchScore = 100;
      else if (fn.startsWith(fq) || sn.startsWith(fq)) matchScore = 80;
      else if (tokens.every((t) => fn.includes(t) || sn.includes(t))) matchScore = 70;
      else if (fn.includes(fq) || sn.includes(fq)) matchScore = 60;
      else continue;
    }

    const topRow = [...fmtRows].sort((a, b) => (toNum(b.bouncer_rating) ?? -99) - (toNum(a.bouncer_rating) ?? -99))[0];
    hits.push({
      matchScore,
      player_id: p.player_id,
      name: p.name,
      country: p.country,
      batting_style: p.batting_style,
      bowling_style: p.bowling_style,
      is_wk: p.is_wk,
      best_bucket: topRow?.bucket || null,
      bouncer_rating: round(topRow?.bouncer_rating, 2),
      rank_overall: toNum(topRow?.rank_overall),
      provisional: Boolean(topRow?.provisional),
      formats: fmtRows.map((r) => r.bucket),
      profile_url: SITE_PLAYER_URL(p.player_id),
    });
  }

  hits.sort(
    (a, b) =>
      b.matchScore - a.matchScore ||
      Number(a.provisional) - Number(b.provisional) ||
      (a.rank_overall ?? 99999) - (b.rank_overall ?? 99999) ||
      (b.bouncer_rating ?? -999) - (a.bouncer_rating ?? -999)
  );

  const clamped = Math.max(1, Math.min(50, Number(limit) || 15));
  return {
    total_matches: hits.length,
    results: hits.slice(0, clamped).map(({ matchScore, ...rest }) => rest),
  };
}

export async function handleGetPlayerProfile({ player }) {
  const resolved = await resolvePlayer(player);
  if (!resolved) {
    return { error: `Player not found for query "${player}". Try search_players first.` };
  }

  const pid = resolved.player_id;
  const [hkAll, fldAll, hkProfile] = await Promise.all([
    loadHawkeyeSkill().catch(() => []),
    loadFieldingRatings().catch(() => []),
    loadPlayerHawkeye(pid).catch(() => null),
  ]);

  const formats = [...resolved.formats]
    .sort((a, b) => (toNum(b.bouncer_rating) ?? -99) - (toNum(a.bouncer_rating) ?? -99))
    .map((r) => ({
      bucket: r.bucket,
      rank_overall: toNum(r.rank_overall),
      rank_bat: toNum(r.rank_bat),
      rank_bowl: toNum(r.rank_bowl),
      provisional: Boolean(r.provisional),
      bouncer_rating: round(r.bouncer_rating, 2),
      bat_rating: round(r.bat_rating, 2),
      bowl_rating: round(r.bowl_rating, 2),
      field_rating: round(r.field_rating, 2),
      form_last10: round(r.form_last10, 2),
      form_delta: round(r.form_delta, 2),
      matches: toNum(r.matches),
      bat_avg: round(r.bat_avg, 1),
      bat_sr: round(r.bat_sr, 1),
      bowl_avg: round(r.bowl_avg, 1),
      bowl_econ: round(r.bowl_econ_raw, 2),
      last_match: r.last_match ? String(r.last_match).slice(0, 10) : null,
    }));

  const hawkeye_skill = hkAll
    .filter((r) => String(r.player_id) === pid)
    .map((r) => ({
      format: r.format,
      role: r.role,
      balls: toNum(r.balls),
      is_qualified: Boolean(r.is_qualified),
      [r.track1_name || "track1_plus"]: round(r.track1_plus, 1),
      [r.track2_name || "track2_plus"]: round(r.track2_plus, 1),
      exec_plus: round(r.exec_plus, 1),
      raw_false_shot_pct: round(r.raw_fs_pct, 1),
      exp_false_shot_pct: round(r.exp_fs_pct, 1),
    }));

  const fielding = fldAll
    .filter((r) => String(r.player_id) === pid)
    .map((r) => ({
      format: r.format,
      role: r.role,
      matches: toNum(r.matches),
      catches: toNum(r.catches),
      drops: toNum(r.drops),
      xcatch_sum: round(r.xcatch_sum, 2),
      catches_above_expected: round(r.c_minus_xc, 2),
      ground_runs_saved: round(r.exact_ground_runs, 1),
      skill_per_match: round(r.skill_per_match, 3),
    }));

  return {
    player_id: pid,
    name: resolved.name,
    country: resolved.country,
    batting_style: resolved.batting_style,
    bowling_style: resolved.bowling_style,
    is_wicketkeeper: resolved.is_wk,
    profile_url: SITE_PLAYER_URL(pid),
    rating_units: "BOUNCER ratings are opponent- and competition-adjusted runs per match above average; Hawkeye '+' metrics are 100 = avg, 10 = 1 SD.",
    formats,
    hawkeye_skill,
    fielding,
    hawkeye_pitchmap_available: Boolean(
      hkProfile && (toNum(hkProfile.bowl_pitch_balls) >= 15 || toNum(hkProfile.bat_pitch_balls) >= 15)
    ),
    hawkeye_balls: hkProfile
      ? {
          batting_balls: toNum(hkProfile.bat_balls),
          batting_pitchmap_balls: toNum(hkProfile.bat_pitch_balls),
          batting_control_pct: round(hkProfile.bat_ctrl_pct, 1),
          bowling_balls: toNum(hkProfile.bowl_balls),
          bowling_pitchmap_balls: toNum(hkProfile.bowl_pitch_balls),
          bowling_false_shot_pct: round(hkProfile.bowl_fs_pct, 1),
        }
      : null,
  };
}

export async function handleGetPlayerPitchmap({ player, role = "auto", format = "ALL" }) {
  const resolved = await resolvePlayer(player);
  if (!resolved) {
    return { error: `Player not found for query "${player}".` };
  }
  const pid = resolved.player_id;
  const hk = await loadPlayerHawkeye(pid);
  if (!hk) {
    return {
      player_id: pid,
      name: resolved.name,
      profile_url: SITE_PLAYER_URL(pid),
      error: "No Hawkeye ball-tracking data available for this player.",
    };
  }

  const bowlMap = safeJson(hk.bowl_pitch_fmt_json, {});
  const batMap = safeJson(hk.bat_pitch_fmt_json, {});
  const bowlTotal = toNum(hk.bowl_pitch_balls) || 0;
  const batTotal = toNum(hk.bat_pitch_balls) || 0;

  let chosenRole = String(role || "auto").toLowerCase();
  if (chosenRole === "auto") {
    chosenRole = bowlTotal >= batTotal ? "bowling" : "batting";
  }
  const roleMap = chosenRole === "bowling" ? bowlMap : batMap;
  const reqFmt = String(format || "ALL").toUpperCase();
  const availFmts = Object.keys(roleMap);
  const chosenFmt = roleMap[reqFmt] ? reqFmt : (roleMap.ALL ? "ALL" : availFmts[0]);

  if (!chosenFmt || !roleMap[chosenFmt]) {
    return {
      player_id: pid,
      name: resolved.name,
      role: chosenRole,
      available_formats: availFmts,
      error: `No ${chosenRole} pitchmap data available for ${resolved.name}.`,
    };
  }

  const cellMap = roleMap[chosenFmt];
  let totB = 0, totR = 0, totW = 0, totF4 = 0, totS6 = 0, totFS = 0, totCN = 0;
  const rawZones = [];
  for (const [key, vals] of Object.entries(cellMap)) {
    const [b, r, w, f4, s6, fs, cn] = [0, 1, 2, 3, 4, 5, 6].map((i) => toNum(vals[i]) || 0);
    if (b <= 0) continue;
    totB += b; totR += r; totW += w; totF4 += f4; totS6 += s6; totFS += fs; totCN += cn;
    const [lenKey, lineKey] = key.split("|");
    rawZones.push({ lenKey, lineKey, b, r, w, f4, s6, fs, cn });
  }

  const zones = rawZones
    .map((z) => ({
      length: LENGTH_LABELS[z.lenKey] || z.lenKey,
      line: LINE_LABELS[z.lineKey] || z.lineKey,
      balls: z.b,
      share_pct: round((100 * z.b) / Math.max(1, totB), 1),
      runs: z.r,
      wickets: z.w,
      [chosenRole === "bowling" ? "economy" : "strike_rate"]: round(
        chosenRole === "bowling" ? (6 * z.r) / z.b : (100 * z.r) / z.b,
        chosenRole === "bowling" ? 2 : 1
      ),
      false_shot_pct: z.cn > 0 ? round((100 * z.fs) / z.cn, 1) : null,
      boundary_pct: round((100 * (z.f4 + z.s6)) / z.b, 1),
      fours: z.f4,
      sixes: z.s6,
    }))
    .sort((a, b) => b.balls - a.balls);

  const shots = safeJson(hk.shots_json, []).slice(0, 6).map((s) => ({
    shot: String(s.s || "").replace(/_SHOT$/i, "").replace(/_/g, " "),
    balls: toNum(s.b),
    runs: toNum(s.r),
    strike_rate: toNum(s.b) > 0 ? round((100 * toNum(s.r)) / toNum(s.b), 1) : null,
    false_shot_pct: toNum(s.cn) > 0 ? round((100 * toNum(s.fs)) / toNum(s.cn), 1) : null,
  }));

  return {
    player_id: pid,
    name: resolved.name,
    country: resolved.country,
    profile_url: `${SITE_PLAYER_URL(pid)}#hawkeye`,
    role: chosenRole,
    format: chosenFmt,
    available_formats: availFmts,
    summary: {
      balls: totB,
      runs: totR,
      wickets: totW,
      [chosenRole === "bowling" ? "economy" : "strike_rate"]: round(
        chosenRole === "bowling" ? (6 * totR) / Math.max(1, totB) : (100 * totR) / Math.max(1, totB),
        chosenRole === "bowling" ? 2 : 1
      ),
      false_shot_pct: totCN > 0 ? round((100 * totFS) / totCN, 1) : null,
      boundary_pct: round((100 * (totF4 + totS6)) / Math.max(1, totB), 1),
    },
    zones,
    top_shots_batting: chosenRole === "batting" ? shots : undefined,
  };
}

export async function handleGetLeaderboard({
  board = "ratings",
  bucket = "t20-male",
  format = "T20",
  gender = "male",
  role = "bowler",
  sort_by = "default",
  country,
  include_provisional = false,
  limit = 15,
}) {
  const n = Math.max(1, Math.min(50, Number(limit) || 15));
  const fc = foldText(country || "");

  if (board === "hawkeye") {
    const rows = await loadHawkeyeSkill();
    const fmt = String(format || "T20").toUpperCase();
    const gnd = String(gender || "male").toLowerCase();
    const rl = String(role || "bowler").toLowerCase();
    const colMap = {
      default: "exec_plus",
      exec_plus: "exec_plus",
      location_plus: "track1_plus",
      control_plus: "track1_plus",
      beat_plus: "track2_plus",
      shot_making_plus: "track2_plus",
      track1_plus: "track1_plus",
      track2_plus: "track2_plus",
    };
    const col = colMap[sort_by] || "exec_plus";
    const filtered = rows.filter(
      (r) =>
        String(r.format).toUpperCase() === fmt &&
        String(r.gender).toLowerCase() === gnd &&
        String(r.role).toLowerCase() === rl &&
        (include_provisional || Boolean(r.is_qualified)) &&
        (!fc || foldText(r.country).includes(fc))
    );
    filtered.sort((a, b) => (toNum(b[col]) ?? -999) - (toNum(a[col]) ?? -999));
    return {
      board: "hawkeye",
      format: fmt,
      gender: gnd,
      role: rl,
      sorted_by: col,
      total_qualified: filtered.length,
      leaders: filtered.slice(0, n).map((r, i) => ({
        rank: i + 1,
        player_id: String(r.player_id),
        name: r.full_name || r.player_name,
        country: r.country,
        bowling_type: r.bowling_type,
        balls: toNum(r.balls),
        [r.track1_name || "track1_plus"]: round(r.track1_plus, 1),
        [r.track2_name || "track2_plus"]: round(r.track2_plus, 1),
        exec_plus: round(r.exec_plus, 1),
        raw_false_shot_pct: round(r.raw_fs_pct, 1),
        profile_url: SITE_PLAYER_URL(r.player_id),
      })),
    };
  }

  if (board === "fielding") {
    const rows = await loadFieldingRatings();
    const fmt = String(format || "T20").toUpperCase();
    const gnd = String(gender || "male").toLowerCase();
    const col = ["skill_per_match", "c_minus_xc", "exact_ground_runs", "total_raa"].includes(sort_by)
      ? sort_by
      : "skill_per_match";
    const filtered = rows.filter(
      (r) =>
        String(r.format).toUpperCase() === fmt &&
        String(r.gender).toLowerCase() === gnd &&
        (!role || role === "all" || String(r.role).toLowerCase() === String(role).toLowerCase() || (role === "bowler" || role === "batter")) &&
        (!fc || foldText(r.country).includes(fc)) &&
        (include_provisional || (toNum(r.matches) ?? 0) >= 15)
    );
    filtered.sort((a, b) => (toNum(b[col]) ?? -999) - (toNum(a[col]) ?? -999));
    return {
      board: "fielding",
      format: fmt,
      gender: gnd,
      sorted_by: col,
      total_qualified: filtered.length,
      leaders: filtered.slice(0, n).map((r, i) => ({
        rank: i + 1,
        player_id: String(r.player_id),
        name: r.full_name || r.player_name,
        country: r.country,
        role: r.role,
        matches: toNum(r.matches),
        catches: toNum(r.catches),
        catches_above_expected: round(r.c_minus_xc, 2),
        ground_runs_saved: round(r.exact_ground_runs, 1),
        skill_per_match: round(r.skill_per_match, 3),
        profile_url: SITE_PLAYER_URL(r.player_id),
      })),
    };
  }

  // Default: BOUNCER v3 overall / bat / bowl / field ratings
  const rows = await loadRatings();
  const bk = String(bucket || "t20-male").toLowerCase();
  const colMap = {
    default: "bouncer_rating",
    overall: "bouncer_rating",
    bouncer_rating: "bouncer_rating",
    bat: "bat_rating",
    bat_rating: "bat_rating",
    bowl: "bowl_rating",
    bowl_rating: "bowl_rating",
    field: "field_rating",
    field_rating: "field_rating",
    form: "form_last10",
  };
  const col = colMap[sort_by] || "bouncer_rating";
  const filtered = rows.filter(
    (r) =>
      String(r.bucket).toLowerCase() === bk &&
      (include_provisional || !r.provisional) &&
      (!fc || foldText(r.country).includes(fc)) &&
      toNum(r[col]) != null
  );
  filtered.sort((a, b) => (toNum(b[col]) ?? -999) - (toNum(a[col]) ?? -999));

  return {
    board: "ratings",
    bucket: bk,
    sorted_by: col,
    total_qualified: filtered.length,
    leaders: filtered.slice(0, n).map((r, i) => ({
      rank: i + 1,
      player_id: String(r.player_id),
      name: r.full_name || r.player,
      country: r.country,
      bouncer_rating: round(r.bouncer_rating, 2),
      bat_rating: round(r.bat_rating, 2),
      bowl_rating: round(r.bowl_rating, 2),
      field_rating: round(r.field_rating, 2),
      form_last10: round(r.form_last10, 2),
      matches: toNum(r.matches),
      profile_url: SITE_PLAYER_URL(r.player_id),
    })),
  };
}

export async function handleComparePlayers({ players, bucket }) {
  const list = Array.isArray(players) ? players.slice(0, 4) : [];
  if (list.length < 2) {
    return { error: "Pass 2 to 4 player names or ESPN IDs in `players`." };
  }
  const profiles = await Promise.all(list.map((p) => handleGetPlayerProfile({ player: p })));
  const fb = bucket ? String(bucket).toLowerCase() : null;
  return {
    bucket_filter: fb,
    comparison: profiles.map((p) => {
      if (p.error) return p;
      return {
        player_id: p.player_id,
        name: p.name,
        country: p.country,
        profile_url: p.profile_url,
        formats: fb ? p.formats.filter((f) => f.bucket === fb) : p.formats,
        hawkeye_skill: p.hawkeye_skill,
        fielding: p.fielding.slice(0, 3),
      };
    }),
  };
}

export async function handleGetMatchPredictions({ format, team, include_t20_props = true }) {
  const [preds, props] = await Promise.all([
    loadPredictions(),
    include_t20_props ? loadT20Props().catch(() => []) : Promise.resolve([]),
  ]);
  const ff = foldText(format || "");
  const ft = foldText(team || "");

  const propsByMatch = new Map();
  for (const pr of props) {
    propsByMatch.set(String(pr.match_id), {
      venue: pr.venue,
      event_name: pr.event_name,
      total_sixes_mu: round(pr.total_sixes_mu, 1),
      pp1_runs_mu: round(pr.pp1_runs_mu, 1),
      inn1_runs_mu: round(pr.inn1_runs_mu, 1),
    });
  }

  const filtered = preds.filter((r) => {
    if (ff && foldText(r.format) !== ff) return false;
    if (ft && !foldText(r.team1).includes(ft) && !foldText(r.team2).includes(ft)) return false;
    return true;
  });

  return {
    source_url: "https://inthegame.blog/cricket/predictions",
    count: filtered.length,
    predictions: filtered.map((r) => ({
      match_id: String(r.match_id),
      format: String(r.format || "").toUpperCase(),
      team_type: r.team_type,
      team1: r.team1,
      team2: r.team2,
      team1_win_prob: round(toNum(r.team1_win_prob) * 100, 1),
      draw_prob: toNum(r.draw_prob) > 0 ? round(toNum(r.draw_prob) * 100, 1) : 0,
      team2_win_prob: round(toNum(r.team2_win_prob) * 100, 1),
      predicted_winner: r.predicted_winner,
      weather_applied: Boolean(r.weather_applied),
      prediction_date: r.prediction_date ? String(r.prediction_date).slice(0, 10) : null,
      t20_props: propsByMatch.get(String(r.match_id)) || undefined,
    })),
  };
}

export async function handleGetTeamRankings({ format = "t20", gender = "male", team_type, query, limit = 20 }) {
  const f = ["t20", "odi", "test"].includes(String(format).toLowerCase()) ? String(format).toLowerCase() : "t20";
  const rows = await loadTeams(f);
  const fg = foldText(gender || "male");
  const ft = foldText(team_type || "");
  const fq = foldText(query || "");

  const filtered = rows.filter((r) => {
    if (fg && foldText(r.gender) !== fg) return false;
    if (ft && foldText(r.team_type) !== ft) return false;
    if (fq && !foldText(r.team).includes(fq)) return false;
    return true;
  });
  filtered.sort((a, b) => (toNum(b.team_bouncer_rating) ?? -999) - (toNum(a.team_bouncer_rating) ?? -999));

  const n = Math.max(1, Math.min(50, Number(limit) || 20));
  return {
    format: f.toUpperCase(),
    gender: fg,
    count: filtered.length,
    teams: filtered.slice(0, n).map((r, i) => ({
      rank: i + 1,
      team: r.team,
      team_type: r.team_type,
      team_bouncer_rating: round(r.team_bouncer_rating, 2),
      bt_runs: round(r.bt_runs, 2),
      xi_rating: round(r.xi_rating, 2),
      xi_bat: round(r.xi_bat, 2),
      xi_bowl: round(r.xi_bowl, 2),
      xi_field: round(r.xi_field, 2),
    })),
  };
}

export async function handleGetVenueProfile({ query, format = "t20", gender = "male", limit = 10 }) {
  const f = ["t20", "odi", "test"].includes(String(format).toLowerCase()) ? String(format).toLowerCase() : "t20";
  const rows = await loadVenues(f);
  const fg = foldText(gender || "male");
  const fq = foldText(query || "");

  const filtered = rows.filter((r) => {
    if (fg && foldText(r.gender) !== fg) return false;
    if (fq && !foldText(r.venue).includes(fq)) return false;
    return true;
  });

  const n = Math.max(1, Math.min(30, Number(limit) || 10));
  return {
    format: f.toUpperCase(),
    gender: fg,
    count: filtered.length,
    venues: filtered.slice(0, n).map((r) => ({
      venue: r.venue,
      par_score: round(r.par_score, 1),
      format_par_score: round(r.format_par_score, 1),
      run_factor: round(r.run_factor, 3),
      wicket_factor: round(r.wicket_factor, 3),
      pace_vs_spin_edge: round(r.pace_vs_spin_edge, 3),
      chase_bias: round(r.chase_bias, 3),
      bat_first_win_rate: round(r.bat_first_win_rate, 3),
      draw_rate: round(r.draw_rate, 3),
      boundary_rate: round(r.boundary_rate, 3),
      dot_rate: round(r.dot_rate, 3),
    })),
  };
}
