# ravenfall-prometheus-exporter
A Prometheus exporter for Ravenfall.

## Game v0.9.8 (gates and breaks)
Since game v0.9.8, dungeons are **gates** and raids are **breaks** by default
(the streamer can turn them off with the `gateBreaks` setting). The query
server's `dungeon` and `raid` tables keep their columns, but:

- `dungeon.name` is the gate's title (`DungeonManager.PlaceName`), e.g.
  `A C-rank gate to the Crypt`, not a classic dungeon name.
- A gate's guardian is not the classic dungeon boss, so
  `dungeon.boss.health/maxhealth/healthpercent/combatlevel` read **0** for the
  whole gate run, and `dungeon.room` stays 0. The wave/guardian fight is only
  visible through `enemies/enemiesalive/players/playersalive/elapsed`.
- A break's guardian is not the classic raid boss, so `raid.boss.*` read **0**
  while the break stands. `raid.started/players/timeleft/count` are valid.
- No new skills, islands or settings columns were added to the `players`,
  `islands` or `settings` tables in 0.9.8, so those metrics are unaffected.

On 0.9.8 to 0.9.8.2a, boss-health dashboards flatline to 0 during gates and
breaks; that is the game's query server, not this exporter.

## Game v0.9.8.3a (query server update)
- The `dungeon` and `raid` boss columns now hold the gate's or break's
  guardian, so the boss metrics work again. `rf_dungeon_boss_max_health`
  uses the game's `maxhealth` when it is there.
- New columns are exported where the game has them: `rf_dungeon_is_gate`,
  `rf_dungeon_in_boss_fight`, `rf_gate_*`, `rf_raid_info`, `rf_raid_is_break`,
  `rf_break_*`, more `rf_player_info` labels (away, tower, title, clan, pet)
  and `rf_player_damage_per_second` and other per-player combat metrics.
- New tables: `tower` (`rf_tower_*`), `weather` (`rf_weather_*`),
  `ravebridge` (`rf_ravebridge_*`) and `meters` (`rf_meter_*`, the dungeon
  run's and tower boss fight's damage meters). Older games answer these
  tables with an error, and their metrics are left out.
- The game now runs each query on its main thread and gives up after 5 s,
  answering with a JSON string, the error. The exporter treats any string
  reply as no data, and waits up to 6 s for a reply (it was 3 s).
- `rf_dungeon_duration_seconds` now reads `elapsed`; it used to export the
  seconds until the start by mistake.

## Configuration
Create a new file, `servers.json`, and copy the contents of `servers_example.json` into it.
Config is just a JSON array of Ravenfall query servers to fetch from.

## Running
With Python 3.12+ and `uv` installed, run `uv run fastapi run main.py` in a terminal.  
Specify a port using the `--port` option.  
ex. `uv run fastapi run main.py --port=7050`
