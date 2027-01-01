#!/usr/bin/env node
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { z } from "zod";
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

const server = new McpServer({
  name: "bouncer-cricket-mcp",
  version: "0.1.0",
});

function jsonResult(data) {
  return {
    content: [{ type: "text", text: JSON.stringify(data, null, 2) }],
  };
}

server.tool(
  "search_players",
  "Search 10,000+ cricket players in BOUNCER ratings by name, ESPN ID, country, or format bucket.",
  {
    query: z.string().optional().describe("Player name or ESPN ID (e.g. 'Bumrah', 'Virat Kohli', '625383')"),
    country: z.string().optional().describe("Country filter (e.g. 'Australia', 'India', 'England')"),
    bucket: z
      .enum(["t20-male", "odi-male", "test-male", "test_intl-male", "t20-female", "odi-female"])
      .optional()
      .describe("Optional format/gender rating bucket"),
    limit: z.number().int().min(1).max(50).optional().describe("Max rows to return (default 15)"),
  },
  async (args) => jsonResult(await handleSearchPlayers(args))
);

server.tool(
  "get_player_profile",
  "Get a complete cricket player profile: BOUNCER ratings (overall/bat/bowl/field + recent form) across T20/ODI/Test, Hawkeye Stuff+ (Location+/Beat+/Control+/Shot-Making+), and xCatch fielding.",
  {
    player: z.string().describe("Player full/short name or ESPN player_id (e.g. 'Jasprit Bumrah', 'Joe Root', '253802')"),
  },
  async (args) => jsonResult(await handleGetPlayerProfile(args))
);

server.tool(
  "get_player_pitchmap",
  "Get Hawkeye Line x Length pitchmap splits (6 lengths x 5 lines: balls, share%, economy/SR, wickets, false-shot%, boundary%) for a bowler or batter across ALL, TEST, ODI, or T20.",
  {
    player: z.string().describe("Player name or ESPN player_id"),
    role: z.enum(["auto", "bowling", "batting"]).optional().describe("Discipline (default 'auto' picks whichever has more balls)"),
    format: z.enum(["ALL", "TEST", "ODI", "T20"]).optional().describe("Format filter (default 'ALL')"),
  },
  async (args) => jsonResult(await handleGetPlayerPitchmap(args))
);

server.tool(
  "get_leaderboard",
  "Get top-N cricket leaderboards for BOUNCER overall/bat/bowl/field ratings, Hawkeye Stuff+ (Location+/Beat+/Control+/Shot-Making+), or xCatch fielding.",
  {
    board: z.enum(["ratings", "hawkeye", "fielding"]).optional().describe("Leaderboard type (default 'ratings')"),
    bucket: z
      .enum(["t20-male", "odi-male", "test-male", "test_intl-male", "t20-female", "odi-female"])
      .optional()
      .describe("Format bucket for board='ratings' (default 't20-male')"),
    format: z.enum(["T20", "ODI", "TEST"]).optional().describe("Format for board='hawkeye' or 'fielding' (default 'T20')"),
    gender: z.enum(["male", "female"]).optional().describe("Gender for board='hawkeye' or 'fielding' (default 'male')"),
    role: z.enum(["bowler", "batter", "outfield", "keeper", "all"]).optional().describe("Role filter for hawkeye/fielding"),
    sort_by: z
      .string()
      .optional()
      .describe("Sort metric (ratings: overall|bat|bowl|field|form; hawkeye: exec_plus|location_plus|beat_plus|control_plus|shot_making_plus; fielding: skill_per_match|c_minus_xc|exact_ground_runs)"),
    country: z.string().optional().describe("Optional country filter"),
    include_provisional: z.boolean().optional().describe("Include provisional/low-sample players (default false)"),
    limit: z.number().int().min(1).max(50).optional().describe("Max rows (default 15)"),
  },
  async (args) => jsonResult(await handleGetLeaderboard(args))
);

server.tool(
  "compare_players",
  "Compare 2 to 4 cricket players side-by-side across BOUNCER ratings, Hawkeye Stuff+, and xCatch fielding.",
  {
    players: z.array(z.string()).min(2).max(4).describe("2 to 4 player names or ESPN IDs"),
    bucket: z
      .enum(["t20-male", "odi-male", "test-male", "test_intl-male", "t20-female", "odi-female"])
      .optional()
      .describe("Optional bucket filter"),
  },
  async (args) => jsonResult(await handleComparePlayers(args))
);

server.tool(
  "get_match_predictions",
  "Get live upcoming cricket match win probabilities (T20, ODI, Test) and T20 team prop projections (sixes, powerplay runs, 1st innings runs).",
  {
    format: z.enum(["t20", "odi", "test"]).optional().describe("Optional format filter"),
    team: z.string().optional().describe("Optional team substring filter"),
    include_t20_props: z.boolean().optional().describe("Attach T20 match prop projections (default true)"),
  },
  async (args) => jsonResult(await handleGetMatchPredictions(args))
);

server.tool(
  "get_team_rankings",
  "Get cricket team strength rankings (BOUNCER team rating, Bradley-Terry runs, Named-XI bat/bowl/field strength) across T20, ODI, or Test.",
  {
    format: z.enum(["t20", "odi", "test"]).optional().describe("Format (default 't20')"),
    gender: z.enum(["male", "female"]).optional().describe("Gender (default 'male')"),
    team_type: z.enum(["international", "club"]).optional().describe("Optional international vs club filter"),
    query: z.string().optional().describe("Optional team name filter"),
    limit: z.number().int().min(1).max(50).optional().describe("Max teams (default 20)"),
  },
  async (args) => jsonResult(await handleGetTeamRankings(args))
);

server.tool(
  "get_venue_profile",
  "Get cricket ground/venue scoring profiles (par score, run/wicket factors, pace vs spin edge, chase bias, draw rate, boundary & dot rates).",
  {
    query: z.string().optional().describe("Venue substring (e.g. 'Melbourne', 'Lord', 'Wankhede')"),
    format: z.enum(["t20", "odi", "test"]).optional().describe("Format (default 't20')"),
    gender: z.enum(["male", "female"]).optional().describe("Gender (default 'male')"),
    limit: z.number().int().min(1).max(30).optional().describe("Max venues (default 10)"),
  },
  async (args) => jsonResult(await handleGetVenueProfile(args))
);

const transport = new StdioServerTransport();
await server.connect(transport);
