import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  handleComparePlayers,
  handleGetLeaderboard,
  handleGetMatchPredictions,
  handleGetPlayerPitchmap,
  handleGetPlayerProfile,
  handleGetTeamRankings,
  handleGetVenueProfile,
  handleSearchPlayers,
} from "../src/tools.mjs";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const BIN = path.resolve(__dirname, "..", "bin", "bouncer-mcp.mjs");

test("search_players finds Jasprit Bumrah by name", async () => {
  const res = await handleSearchPlayers({ query: "Bumrah", limit: 5 });
  assert.ok(res.results.length >= 1);
  assert.equal(res.results[0].player_id, "625383");
  assert.match(res.results[0].profile_url, /inthegame\.blog\/cricket\/player#id=625383/);
});

test("get_player_profile returns BOUNCER ratings, Hawkeye skill, and fielding for Bumrah", async () => {
  const res = await handleGetPlayerProfile({ player: "Jasprit Bumrah" });
  assert.equal(res.player_id, "625383");
  assert.ok(res.formats.length >= 3);
  assert.ok(res.hawkeye_skill.length >= 1);
  assert.equal(res.hawkeye_pitchmap_available, true);
  assert.ok(res.hawkeye_balls.bowling_pitchmap_balls > 1000);
});

test("get_player_pitchmap returns bowling zones for Bumrah and batting zones for Kohli", async () => {
  const bumrah = await handleGetPlayerPitchmap({ player: "625383", role: "bowling", format: "TEST" });
  assert.equal(bumrah.role, "bowling");
  assert.equal(bumrah.format, "TEST");
  assert.ok(bumrah.summary.balls > 500);
  assert.ok(bumrah.zones.length >= 10);
  assert.ok(typeof bumrah.zones[0].economy === "number");

  const kohli = await handleGetPlayerPitchmap({ player: "Virat Kohli", role: "batting", format: "ALL" });
  assert.equal(kohli.role, "batting");
  assert.ok(kohli.summary.balls > 3000);
  assert.ok(typeof kohli.zones[0].strike_rate === "number");
  assert.ok(Array.isArray(kohli.top_shots_batting) && kohli.top_shots_batting.length > 0);
});

test("get_leaderboard works for ratings, hawkeye, and fielding", async () => {
  const r = await handleGetLeaderboard({ board: "ratings", bucket: "test_intl-male", limit: 5 });
  assert.equal(r.leaders.length, 5);
  assert.ok(r.leaders[0].bouncer_rating > 0);

  const hk = await handleGetLeaderboard({ board: "hawkeye", format: "T20", role: "bowler", sort_by: "beat_plus", limit: 5 });
  assert.equal(hk.leaders.length, 5);
  assert.ok(hk.leaders[0]["Beat+"] > 100);

  const fl = await handleGetLeaderboard({ board: "fielding", format: "T20", limit: 5 });
  assert.equal(fl.leaders.length, 5);
});

test("compare_players compares Bumrah and Hazlewood", async () => {
  const cmp = await handleComparePlayers({ players: ["Jasprit Bumrah", "Josh Hazlewood"], bucket: "test_intl-male" });
  assert.equal(cmp.comparison.length, 2);
  assert.equal(cmp.comparison[0].player_id, "625383");
  assert.equal(cmp.comparison[1].player_id, "288284");
});

test("get_match_predictions, get_team_rankings, get_venue_profile return live R2 data", async () => {
  const preds = await handleGetMatchPredictions({});
  assert.ok(Array.isArray(preds.predictions));

  const teams = await handleGetTeamRankings({ format: "test", gender: "male", team_type: "international", limit: 5 });
  assert.equal(teams.teams.length, 5);

  const venues = await handleGetVenueProfile({ query: "Melbourne", format: "test", limit: 5 });
  assert.ok(venues.venues.length >= 1);
  assert.ok(venues.venues[0].par_score > 100);
});

test("stdio MCP server responds to initialize and tools/list", async () => {
  const child = spawn(process.execPath, [BIN], { stdio: ["pipe", "pipe", "pipe"] });
  const lines = [];
  let buf = "";
  child.stdout.on("data", (chunk) => {
    buf += chunk.toString("utf8");
    let idx;
    while ((idx = buf.indexOf("\n")) >= 0) {
      const line = buf.slice(0, idx).trim();
      buf = buf.slice(idx + 1);
      if (line) lines.push(JSON.parse(line));
    }
  });

  const send = (obj) => child.stdin.write(JSON.stringify(obj) + "\n");
  send({
    jsonrpc: "2.0",
    id: 1,
    method: "initialize",
    params: { protocolVersion: "2024-11-05", capabilities: {}, clientInfo: { name: "test", version: "0.1" } },
  });
  send({ jsonrpc: "2.0", method: "notifications/initialized" });
  send({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });

  const deadline = Date.now() + 8000;
  while (lines.length < 2 && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 50));
  }
  child.kill();

  const initResp = lines.find((m) => m.id === 1);
  const listResp = lines.find((m) => m.id === 2);
  assert.ok(initResp?.result?.serverInfo?.name === "bouncer-cricket-mcp");
  assert.equal(listResp?.result?.tools?.length, 8);
});
