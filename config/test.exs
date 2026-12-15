import Config

# No database or external services in tests
config :elixir, :time_zone_database, Tz.TimeZoneDatabase

config :sentry,
  enabled: false,
  json_library: JSON

# Hermetic by default: dead NATS port so tests never reach a live broker
# (CLAUDE.md: runtime tests are hermetic by default). Without this, a running
# dev broker on 4223 makes GoalStore's init sync succeed and the
# "empty cache when no GTD source is reachable" test sees real GTD data.
config :bot_army_library_runtime, :nats, servers: [{"localhost", 1}]
