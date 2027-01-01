# Bouncer Cricket MCP Server (`bouncer-cricket-mcp`)

Free, open-source, zero-auth Model Context Protocol (MCP) server for cricket analytics, querying live public Parquet datasets published by [`bouncer`](https://github.com/peteowen1/bouncer) and [`inthegame.blog/cricket/`](https://inthegame.blog/cricket/).

No API keys, no credit limits, no login — your own Claude, Cursor, ChatGPT, or Antigravity client queries public Cloudflare R2 Parquets directly over HTTP via `hyparquet`.

## Tools

| Tool | What it returns |
|---|---|
| `search_players` | Search 10,000+ rated players by name, ESPN ID, country, or format bucket |
| `get_player_profile` | Cross-format BOUNCER ratings (overall / bat / bowl / field + recent form), Hawkeye Stuff+ (`Location+`, `Beat+`, `Control+`, `Shot-Making+`), and `xCatch` fielding |
| `get_player_pitchmap` | Hawkeye **Line x Length** pitchmap (6 lengths x 5 lines: balls, share %, economy/SR, wickets, false-shot %, boundary %) for bowling or batting across `ALL`, `TEST`, `ODI`, `T20` |
| `get_leaderboard` | Top-N leaderboards for BOUNCER ratings, Hawkeye Stuff+, or `xCatch` fielding |
| `compare_players` | Side-by-side comparison of 2–4 players across formats, Stuff+, and fielding |
| `get_match_predictions` | Live upcoming T20, ODI, and Test win probabilities + T20 match prop projections |
| `get_team_rankings` | Team BOUNCER ratings, Bradley-Terry runs, and Named-XI bat/bowl/field strength |
| `get_venue_profile` | Ground par scores, run/wicket factors, pace-vs-spin edge, chase bias, and draw rates |

## Quick Start

Clone `bouncer` (or install dependencies once):

```bash
git clone https://github.com/peteowen1/bouncer.git
cd bouncer/mcp
npm install
```

### Claude Desktop / Cursor / Antigravity MCP config

Add this to your MCP client config (`claude_desktop_config.json`, `.cursor/mcp.json`, or Antigravity `mcp_config.json`):

```json
{
  "mcpServers": {
    "bouncer-cricket": {
      "command": "node",
      "args": ["/path/to/bouncer/mcp/bin/bouncer-mcp.mjs"]
    }
  }
}
```

### Claude Code CLI

```bash
claude mcp add bouncer-cricket -- node /path/to/bouncer/mcp/bin/bouncer-mcp.mjs
```

## Example Prompts

- *"Compare Jasprit Bumrah and Josh Hazlewood in Tests — ratings, Hawkeye Location+/Beat+, and pitchmap zones."*
- *"Where does Virat Kohli struggle most on a line x length pitchmap across Tests vs T20s?"*
- *"Who are the top 10 T20 bowlers by Hawkeye Beat+ right now?"*
- *"Show today's upcoming cricket match predictions and T20 sixes projections."*
- *"What's the par score, pace-vs-spin edge, and chase bias at the MCG in Tests?"*

## Run Tests

```bash
cd bouncer/mcp
npm test
```
