import { asyncBufferFromUrl, parquetReadObjects } from "hyparquet";
import { compressors } from "hyparquet-compressors";

export const DEFAULT_DATA_BASE =
  process.env.BOUNCER_DATA_BASE_URL ||
  "https://pub-ee4bf5b599a047f9ac2b9facc1587008.r2.dev/cricket/";

const CACHE_TTL_MS = 5 * 60 * 1000;
const tableCache = new Map();

export function toNum(v) {
  if (v == null) return null;
  if (typeof v === "bigint") return Number(v);
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

export function cleanRow(row) {
  const out = {};
  for (const [k, v] of Object.entries(row)) {
    if (typeof v === "bigint") out[k] = Number(v);
    else if (v instanceof Date) out[k] = v.toISOString();
    else out[k] = v;
  }
  return out;
}

export function foldText(s) {
  return String(s || "")
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "")
    .toLowerCase()
    .trim();
}

export async function readParquetTable(filename, { columns, filter, ttlMs = CACHE_TTL_MS } = {}) {
  const url = DEFAULT_DATA_BASE.replace(/\/?$/, "/") + filename.replace(/^\//, "");
  const cacheKey = JSON.stringify({ url, columns: columns || null, filter: filter || null });
  const hit = tableCache.get(cacheKey);
  if (hit && Date.now() - hit.ts < ttlMs) return hit.rows;

  const file = await asyncBufferFromUrl({ url });
  const opts = { file, compressors };
  if (columns && columns.length) opts.columns = columns;
  if (filter) opts.filter = filter;

  const raw = await parquetReadObjects(opts);
  const rows = raw.map(cleanRow);
  tableCache.set(cacheKey, { ts: Date.now(), rows });
  return rows;
}

export async function loadRatings() {
  return readParquetTable("player-ratings-v3.parquet", {
    columns: [
      "bucket", "rank_overall", "rank_bat", "rank_bowl",
      "player_id", "player", "full_name", "country",
      "age", "batting_style", "bowling_style", "is_wk", "provisional",
      "bouncer_rating", "bat_rating", "bowl_rating", "field_rating",
      "form_last10", "form_delta", "matches", "bat_balls", "bowl_balls",
      "bat_avg", "bat_sr", "bowl_avg", "bowl_econ_raw", "last_match",
    ],
  });
}

export async function loadHawkeyeSkill() {
  return readParquetTable("hawkeye-skill.parquet");
}

export async function loadFieldingRatings() {
  return readParquetTable("fielding-ratings.parquet");
}

export async function loadPlayerHawkeye(playerId) {
  const rows = await readParquetTable("player-hawkeye.parquet", {
    filter: { player_id: String(playerId) },
  });
  return rows.find((r) => String(r.player_id) === String(playerId)) || null;
}

export async function loadPredictions() {
  return readParquetTable("predictions.parquet");
}

export async function loadT20Props() {
  return readParquetTable("t20_props_predictions.parquet");
}

export async function loadTeams(format = "t20") {
  const f = ["t20", "odi", "test"].includes(format) ? format : "t20";
  return readParquetTable(`${f}-teams.parquet`);
}

export async function loadVenues(format = "t20") {
  const f = ["t20", "odi", "test"].includes(format) ? format : "t20";
  return readParquetTable(`${f}-venues.parquet`);
}

export function buildPlayerIndex(ratingsRows) {
  const byId = new Map();
  for (const r of ratingsRows) {
    const pid = String(r.player_id || "");
    if (!pid) continue;
    let entry = byId.get(pid);
    if (!entry) {
      entry = {
        player_id: pid,
        name: r.full_name || r.player || pid,
        short_name: r.player || r.full_name || pid,
        country: r.country || "",
        batting_style: r.batting_style || null,
        bowling_style: r.bowling_style || null,
        is_wk: Boolean(r.is_wk),
        best_rank: 999999,
        best_rating: -999,
        provisional_only: true,
        formats: [],
      };
      byId.set(pid, entry);
    }
    const rk = toNum(r.rank_overall) ?? 999999;
    const rtg = toNum(r.bouncer_rating) ?? -999;
    if (!r.provisional) entry.provisional_only = false;
    if (rk < entry.best_rank) entry.best_rank = rk;
    if (rtg > entry.best_rating) entry.best_rating = rtg;
    entry.formats.push(r);
  }
  return byId;
}

export async function resolvePlayer(query) {
  const qRaw = String(query || "").trim();
  if (!qRaw) return null;
  const ratings = await loadRatings();
  const idx = buildPlayerIndex(ratings);

  if (idx.has(qRaw)) return idx.get(qRaw);

  const fq = foldText(qRaw);
  const scored = [];
  for (const p of idx.values()) {
    const fn = foldText(p.name);
    const sn = foldText(p.short_name);
    let score = 0;
    if (fn === fq || sn === fq) score = 100;
    else if (fn.startsWith(fq) || sn.startsWith(fq)) score = 80;
    else if (fn.includes(fq) || sn.includes(fq)) score = 60;
    else {
      const tokens = fq.split(/\s+/).filter(Boolean);
      if (tokens.length > 1 && tokens.every((t) => fn.includes(t) || sn.includes(t))) {
        score = 70;
      }
    }
    if (score > 0) {
      scored.push({ p, score });
    }
  }
  scored.sort(
    (a, b) =>
      b.score - a.score ||
      Number(a.p.provisional_only) - Number(b.p.provisional_only) ||
      a.p.best_rank - b.p.best_rank ||
      b.p.best_rating - a.p.best_rating
  );
  return scored[0]?.p || null;
}
