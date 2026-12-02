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

Boss-health dashboards will flatline to 0 during gates and breaks; that is the
game's query server, not this exporter.

## Configuration
Create a new file, `servers.json`, and copy the contents of `servers_example.json` into it.
Config is just a JSON array of Ravenfall query servers to fetch from.

## Running
With Python 3.12+ and `uv` installed, run `uv run fastapi run main.py` in a terminal.  
Specify a port using the `--port` option.  
ex. `uv run fastapi run main.py --port=7050`
