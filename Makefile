# ZeroGEX Database Query Shortcuts & Service Management
# ======================================================
# Usage: make <target>
#
# Common queries for monitoring and debugging the ZeroGEX platform
#
# ------------------------------------------------------------------------
# Variable naming convention (READ BEFORE ADDING NEW TARGETS / VARIABLES)
# ------------------------------------------------------------------------
# GNU make pre-binds several variables from the environment and from its
# own built-ins. They are ALWAYS set, regardless of whether the caller
# passes them on the command line — so `$(if $(VAR),...)` is always
# truthy and `[ -z "$(VAR)" ]` is never empty if VAR is one of these.
#
# Do NOT reuse these names as project-specific make variables:
#
#   USER         (Unix login name, e.g. "ubuntu")
#   SHELL        (the shell make uses for recipes)
#   MAKE, MAKEFLAGS, MAKEFILES, MAKEFILE_LIST, MAKE_HOST, MFLAGS,
#   MAKECMDGOALS, MAKELEVEL, MAKEOVERRIDES
#   CURDIR, PWD
#   .DEFAULT_GOAL, .RECIPEPREFIX, .SUFFIXES, .VARIABLES
#
# Convention: prefix project-specific make-passable variables to avoid
# collisions, e.g. KEY_USER (the api_keys CLI user_id, see ec6670a),
# WEB_*, ZEROGEX_*, FLOW_SYMBOL, UNDERLYING_LIVE_SYMBOL, etc. If you must
# accept a value via a name that overlaps a built-in, guard with
# `$(filter command line,$(origin VAR))` so only explicit command-line
# assignments are honored.

# Load database connection from .env
-include .env
export

# PostgreSQL connection string (keepalives prevent RDS from dropping idle SSL connections)
PSQL = PGPASSFILE=~/.pgpass psql "sslmode=require host=$(DB_HOST) port=$(DB_PORT) user=$(DB_USER) dbname=$(DB_NAME) keepalives=1 keepalives_idle=30 keepalives_interval=10 keepalives_count=3"

# Service names
INGESTION_SERVICE = zerogex-oa-ingestion
ANALYTICS_SERVICE = zerogex-oa-analytics
API_SERVICE = zerogex-oa-api
SIGNALS_SERVICE = zerogex-oa-signals
# Not in the bulk services-* lists below (those are the four core services and
# their health gates); managed with the wall-alerts-* targets instead.
WALL_ALERTS_SERVICE = zerogex-oa-wall-alerts

# Engine split (docs/runbooks/engine_box_split.md). Two marker files say what
# this box runs, and with neither (one box) every list below is as it was:
#   /etc/zerogex/engines.disabled  the engines run on another box, so the bulk
#                                  targets leave ingestion/analytics/signals out
#   /etc/zerogex/engine-box        this is the engine box, so they leave the API out
# deploy/engine_box.sh sets and clears them (make engine-status shows them).
ENGINES_DISABLED_MARKER = /etc/zerogex/engines.disabled
ENGINE_BOX_MARKER = /etc/zerogex/engine-box
ENGINES_HERE = $(if $(wildcard $(ENGINES_DISABLED_MARKER)),,yes)
API_HERE = $(if $(wildcard $(ENGINE_BOX_MARKER)),,yes)

# Bulk-service ordering. Data flows ingestion → analytics → signals → api,
# so start in that order and stop in reverse (matches db-maintain-managed).
SERVICES_START_ORDER = $(strip $(if $(ENGINES_HERE),$(INGESTION_SERVICE) $(ANALYTICS_SERVICE) $(SIGNALS_SERVICE)) $(if $(API_HERE),$(API_SERVICE)))
SERVICES_STOP_ORDER  = $(strip $(if $(API_HERE),$(API_SERVICE)) $(if $(ENGINES_HERE),$(SIGNALS_SERVICE) $(ANALYTICS_SERVICE) $(INGESTION_SERVICE)))

# Liveness watchdog maintenance mute. The *-stop / *-restart targets (and
# services-stop / services-restart) drop a per-unit mute here via this helper
# so the per-minute watchdog stays quiet during PLANNED downtime. Default
# window is 15 min (the script's default); override per-invocation with
# MUTE=<seconds>, e.g. `make api-stop MUTE=3600`. A unit left down past the
# window still alerts, so a forgotten stop is not masked.
LIVENESS_MUTE_SCRIPT = setup/systemd/zerogex-liveness-mute.sh

# Window + level for `make services-check` (override: SINCE="2 hours ago" LEVEL=errors)
# SINCE accepts any journalctl --since value; LEVEL ∈ {errors, warnings, both}.
SINCE ?= 1 hour ago
LEVEL ?= both

# `make services-restart` restarts one service at a time by default; pass
# STOP_ALL_FIRST=1 to stop all four first and then start all four.
STOP_ALL_FIRST ?=

# Optional filter for db-tail targets (e.g. make db-tail-option-chains UNDERLYING=SPY)
UNDERLYING ?=

# Python virtual environment
VENV_PYTHON = venv/bin/python

# Underlying symbol filter — used by flow, signal, and max-pain queries
# Override with: make flow-by-contract FLOW_SYMBOL=QQQ
FLOW_SYMBOL ?= SPY
UNDERLYING_LIVE_SYMBOL ?= SPY
FLOW_REBUILD_DATE ?= $(shell TZ=America/New_York date +%F)
FLOW_REBUILD_START_ET ?= 09:30
FLOW_REBUILD_END_ET ?= 16:15

# Colors for output
BLUE = \033[0;34m
GREEN = \033[0;32m
YELLOW = \033[1;33m
# 256-color orange (208) — distinct from YELLOW, used for "running but has errors"
ORANGE = \033[38;5;208m
RED = \033[0;31m
NC = \033[0m

# =============================================================================
# Macros — generate repetitive targets for each service / table
# =============================================================================
# SERVICE_TARGETS: systemctl start/stop/restart/status/enable/disable + journalctl logs
# $(1) = target prefix   (e.g. ingestion)
# $(2) = Make variable    (e.g. INGESTION_SERVICE)
# $(3) = human label      (e.g. Ingestion)

define SERVICE_TARGETS

.PHONY: $(1)-start
$(1)-start: ## Start the $(3) service
	@echo "$$(GREEN)Starting $$($(2))...$$(NC)"
	@sudo systemctl start $$($(2))
	@sleep 2
	@sudo systemctl status $$($(2)) --no-pager

.PHONY: $(1)-stop
$(1)-stop: ## Stop the $(3) service (mutes liveness alerts; MUTE=<secs> for the window)
	@echo "$$(YELLOW)Stopping $$($(2))...$$(NC)"
	@$(LIVENESS_MUTE_SCRIPT) $$($(2)) $(MUTE) 2>/dev/null || true
	@sudo systemctl stop $$($(2))
	@sleep 1
	@echo "$$(GREEN)Service stopped$$(NC)"

.PHONY: $(1)-restart
$(1)-restart: ## Restart the $(3) service (mutes liveness alerts across the restart)
	@echo "$$(YELLOW)Restarting $$($(2))...$$(NC)"
	@$(LIVENESS_MUTE_SCRIPT) $$($(2)) $(MUTE) 2>/dev/null || true
	@sudo systemctl restart $$($(2))
	@sleep 2
	@sudo systemctl status $$($(2)) --no-pager

.PHONY: $(1)-unmute
$(1)-unmute: ## Clear any liveness maintenance mute for the $(3) service
	@rm -f "$${HOME}/monitoring/liveness/$$($(2)).mute" 2>/dev/null || true
	@echo "$$(GREEN)Liveness mute cleared for $$($(2)) (watchdog resumes next tick)$$(NC)"

.PHONY: $(1)-status
$(1)-status: ## Show $(3) service status
	@sudo systemctl status $$($(2)) --no-pager -l

.PHONY: $(1)-enable
$(1)-enable: ## Enable $(3) service to start on boot
	@echo "$$(GREEN)Enabling $$($(2)) to start on boot...$$(NC)"
	@sudo systemctl enable $$($(2))
	@echo "$$(GREEN)Service enabled$$(NC)"

.PHONY: $(1)-disable
$(1)-disable: ## Disable $(3) service from starting on boot
	@echo "$$(YELLOW)Disabling $$($(2)) from starting on boot...$$(NC)"
	@sudo systemctl disable $$($(2))
	@echo "$$(YELLOW)Service disabled$$(NC)"

.PHONY: $(1)-logs
$(1)-logs: ## Watch $(3) logs in real-time (Ctrl+C to stop)
	@echo "$$(BLUE)=== Watching $(3) Logs (Ctrl+C to stop) ===$$(NC)"
	@sudo journalctl -u $$($(2)) -f -n 50

.PHONY: $(1)-logs-tail
$(1)-logs-tail: ## Show last 100 $(3) log lines
	@echo "$$(GREEN)Last 100 $(3) log lines:$$(NC)"
	@sudo journalctl -u $$($(2)) -n 100 --no-pager

.PHONY: $(1)-logs-errors
$(1)-logs-errors: ## Show recent $(3) errors
	@echo "$$(BLUE)=== Recent $(3) Errors ===$$(NC)"
	@sudo journalctl -u $$($(2)) -p err -n 50 --no-pager

endef

$(eval $(call SERVICE_TARGETS,ingestion,INGESTION_SERVICE,Ingestion))
$(eval $(call SERVICE_TARGETS,analytics,ANALYTICS_SERVICE,Analytics))
$(eval $(call SERVICE_TARGETS,api,API_SERVICE,API))
$(eval $(call SERVICE_TARGETS,signals,SIGNALS_SERVICE,Signals))
$(eval $(call SERVICE_TARGETS,wall-alerts,WALL_ALERTS_SERVICE,Wall Alerts))

# DB_TAIL: show 20 most recent rows from a table with optional UNDERLYING filter
# $(1) = target suffix   (e.g. option-chains)
# $(2) = table name       (e.g. option_chains)
# $(3) = filter column    (e.g. underlying)
# $(4) = order column     (e.g. timestamp)

define DB_TAIL

.PHONY: db-tail-$(1)
db-tail-$(1): ## Show 20 most recent rows from $(2) (UNDERLYING=X to filter)
	@echo "$$(BLUE)=== $(2) (last 20) ===$$(NC)"
	@$$(PSQL) -c "SELECT * FROM $(2) $$(if $$(UNDERLYING),WHERE $(3)='$$(UNDERLYING)',) ORDER BY $(4) DESC LIMIT 20;"

endef

$(eval $(call DB_TAIL,underlying-quotes,underlying_quotes,symbol,timestamp))
$(eval $(call DB_TAIL,option-chains,option_chains,underlying,timestamp))
$(eval $(call DB_TAIL,gex-summary,gex_summary,underlying,timestamp))
$(eval $(call DB_TAIL,gex-by-strike,gex_by_strike,underlying,timestamp))
$(eval $(call DB_TAIL,flow-by-contract,flow_by_contract,symbol,timestamp))
$(eval $(call DB_TAIL,flow-smart-money,flow_smart_money,symbol,timestamp))
$(eval $(call DB_TAIL,signal-scores,signal_scores,underlying,timestamp))
$(eval $(call DB_TAIL,signal-trades,signal_trades,underlying,opened_at))

# symbols is a small registry (not a time-series table), so it gets its own
# named target rather than a db-tail-* one. Kept behaviorally identical to the
# old db-tail-symbols (UNDERLYING=X filters the symbol column).
.PHONY: symbols-list
symbols-list: ## Show 20 most recent rows from symbols (UNDERLYING=X to filter)
	@echo "$(BLUE)=== symbols (last 20) ===$(NC)"
	@$(PSQL) -c "SELECT * FROM symbols $(if $(UNDERLYING),WHERE symbol='$(UNDERLYING)',) ORDER BY created_at DESC LIMIT 20;"

.PHONY: db-tail-vix-bars
db-tail-vix-bars: ## Show 20 most recent rows from vix_bars
	@echo "$(BLUE)=== vix_bars (last 20) ===$(NC)"
	@$(PSQL) -c "SELECT * FROM vix_bars ORDER BY timestamp DESC LIMIT 20;"

.PHONY: db-tail-vxn-bars
db-tail-vxn-bars: ## Show 20 most recent rows from vxn_bars
	@echo "$(BLUE)=== vxn_bars (last 20) ===$(NC)"
	@$(PSQL) -c "SELECT * FROM vxn_bars ORDER BY timestamp DESC LIMIT 20;"

.PHONY: db-tail-api-calls
db-tail-api-calls: ## Show 50 most recent rows from tradestation_api_calls
	@echo "$(BLUE)=== tradestation_api_calls (last 50) ===$(NC)"
	@$(PSQL) -c "SELECT * FROM tradestation_api_calls ORDER BY window_start DESC LIMIT 50;"

.PHONY: watch-quote-notify
watch-quote-notify: ## Tail the real-time quote NOTIFY bus (zgx_quote_updates) in arrival order. Optional: SYMBOL=SPY RAW=1
	@$(VENV_PYTHON) bin/watch_quote_notify.py $(if $(SYMBOL),--symbol $(SYMBOL),) $(if $(RAW),--raw,)

.PHONY: db-diagnostics
db-diagnostics: ## Run DB diagnostics snapshot (sessions, waits, blockers, slow queries, dead tuples)
	@echo "$(BLUE)=== DB Diagnostics Snapshot ===$(NC)"
	@printf "%s\n" \
		"\\echo [1/5] Session + wait overview" \
		"SELECT now() AS captured_at, count(*) AS total_sessions, count(*) FILTER (WHERE state = 'active') AS active_sessions, count(*) FILTER (WHERE wait_event_type IS NOT NULL) AS waiting_sessions FROM pg_stat_activity WHERE datname = current_database();" \
		"SELECT state, wait_event_type, wait_event, count(*) AS sessions FROM pg_stat_activity WHERE datname = current_database() GROUP BY 1,2,3 ORDER BY sessions DESC, state;" \
		"\\echo [2/5] Blocking chains" \
		"SELECT blocked.pid AS blocked_pid, blocked.usename AS blocked_user, now() - blocked.query_start AS blocked_for, blocker.pid AS blocker_pid, blocker.usename AS blocker_user, now() - blocker.query_start AS blocker_running_for, LEFT(blocked.query, 140) AS blocked_query, LEFT(blocker.query, 140) AS blocker_query FROM pg_stat_activity blocked JOIN pg_stat_activity blocker ON blocker.pid = ANY(pg_blocking_pids(blocked.pid)) WHERE blocked.datname = current_database();" \
		"\\echo [3/5] Long-running active queries" \
		"SELECT pid, usename, application_name, state, now() - query_start AS runtime, wait_event_type, wait_event, LEFT(query, 220) AS query FROM pg_stat_activity WHERE datname = current_database() AND state <> 'idle' ORDER BY runtime DESC LIMIT 30;" \
		"\\echo [4/5] pg_stat_statements (if enabled)" \
		"SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements') AS has_pgss \\gset" \
		"\\if :has_pgss" \
		"SELECT query, calls, mean_exec_time, total_exec_time FROM pg_stat_statements ORDER BY mean_exec_time DESC LIMIT 10;" \
		"\\else" \
		"\\echo pg_stat_statements not available (extension disabled)." \
		"\\endif" \
		"\\echo [5/5] Dead tuple pressure" \
		"SELECT relname, n_dead_tup, n_live_tup, ROUND(n_dead_tup::numeric / NULLIF(n_live_tup, 0) * 100, 1) AS dead_pct FROM pg_stat_user_tables WHERE n_dead_tup > 1000 ORDER BY n_dead_tup DESC LIMIT 25;" \
		| $(PSQL) -v ON_ERROR_STOP=0

.PHONY: analytics-snapshot-diagnose
analytics-snapshot-diagnose: ## Diagnose slow _get_snapshot: runs EXPLAIN ANALYZE + index/hypertable stats (UNDERLYING=SPX)
	@echo "$(BLUE)=== AnalyticsEngine._get_snapshot() Diagnosis ===$(NC)"
	@UNDERLYING=$${UNDERLYING:-SPX}; \
	LOOKBACK=$${LOOKBACK_MINUTES:-5}; \
	echo "$(YELLOW)Underlying=$$UNDERLYING  Lookback=$$LOOKBACK min$(NC)"; \
	printf "%s\n" \
		"\\echo [1/7] Table size + approximate row count" \
		"SELECT pg_size_pretty(pg_total_relation_size('option_chains')) AS total_size, pg_size_pretty(pg_relation_size('option_chains')) AS table_size, pg_size_pretty(pg_total_relation_size('option_chains') - pg_relation_size('option_chains')) AS index_and_toast, (SELECT reltuples::bigint FROM pg_class WHERE relname = 'option_chains') AS approx_rows;" \
		"\\echo [2/7] Dead tuples + last autovacuum (bloat check)" \
		"SELECT relname, n_live_tup, n_dead_tup, ROUND(n_dead_tup::numeric / NULLIF(n_live_tup,0) * 100, 1) AS dead_pct, last_autovacuum, last_autoanalyze FROM pg_stat_user_tables WHERE relname = 'option_chains';" \
		"\\echo [3/7] TimescaleDB chunks in window (if applicable)" \
		"SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'timescaledb') AS has_tsdb \\gset" \
		"\\if :has_tsdb" \
		"SELECT count(*) AS chunks_total, count(*) FILTER (WHERE range_end > NOW() - INTERVAL '1 hour') AS chunks_recent FROM timescaledb_information.chunks WHERE hypertable_name = 'option_chains';" \
		"\\else" \
		"\\echo (timescaledb not installed; skipping chunk inventory)" \
		"\\endif" \
		"\\echo [4/7] Indexes defined on option_chains" \
		"SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'option_chains' ORDER BY indexname;" \
		"\\echo [5/7] Index usage stats (zero reads = unused / planner not picking it)" \
		"SELECT indexrelname, idx_scan, idx_tup_read, pg_size_pretty(pg_relation_size(indexrelid)) AS size FROM pg_stat_user_indexes WHERE relname = 'option_chains' ORDER BY idx_scan DESC;" \
		"\\echo [6/7] EXPLAIN: step 1 of new 3-query path (latest timestamp)" \
		"EXPLAIN (ANALYZE, BUFFERS) SELECT timestamp FROM option_chains WHERE underlying = '$$UNDERLYING' ORDER BY timestamp DESC LIMIT 1;" \
		"\\echo [7/7] EXPLAIN: step 3 of new path (latest-per-contract with literal timestamps)" \
		"SELECT timestamp AS ts FROM option_chains WHERE underlying = '$$UNDERLYING' ORDER BY timestamp DESC LIMIT 1 \\gset" \
		"\\echo Using latest ts = :ts  lookback_minutes = $$LOOKBACK" \
		"EXPLAIN (ANALYZE, BUFFERS) SELECT DISTINCT ON (oc.option_symbol) oc.option_symbol, oc.strike, oc.expiration, oc.timestamp FROM option_chains oc WHERE oc.underlying = '$$UNDERLYING' AND oc.timestamp <= :'ts'::timestamptz AND oc.timestamp >= :'ts'::timestamptz - ($$LOOKBACK * INTERVAL '1 minute') AND oc.gamma IS NOT NULL ORDER BY oc.option_symbol, oc.timestamp DESC LIMIT 2000;" \
		| $(PSQL) -v ON_ERROR_STOP=0

.PHONY: analytics-snapshot-explain
analytics-snapshot-explain: ## EXPLAIN (no ANALYZE) of the _get_snapshot query — returns in ms
	@UNDERLYING=$${UNDERLYING:-SPX}; \
	LOOKBACK=$${LOOKBACK_MINUTES:-5}; \
	echo "$(BLUE)=== EXPLAIN ($$UNDERLYING, $$LOOKBACK min) ===$(NC)"; \
	printf "%s\n" \
		"EXPLAIN (VERBOSE) WITH latest_ts AS (SELECT timestamp AS ts FROM option_chains WHERE underlying = '$$UNDERLYING' ORDER BY timestamp DESC LIMIT 1), latest_per_contract AS (SELECT DISTINCT ON (oc.option_symbol) oc.option_symbol, oc.timestamp FROM option_chains oc, latest_ts lt WHERE oc.underlying = '$$UNDERLYING' AND oc.timestamp <= lt.ts AND oc.timestamp >= (lt.ts - ($$LOOKBACK * INTERVAL '1 minute')) AND oc.gamma IS NOT NULL ORDER BY oc.option_symbol, oc.timestamp DESC) SELECT lt.ts, lpc.option_symbol FROM latest_ts lt LEFT JOIN latest_per_contract lpc ON TRUE;" \
		| $(PSQL) -v ON_ERROR_STOP=0

.PHONY: db-tune-suggest
db-tune-suggest: ## Print PostgreSQL config recommendations (auto-detects Aurora / RDS PG / self-hosted and adjusts guidance)
	@echo "$(BLUE)=== PostgreSQL tuning recommendations ===$(NC)"
	@echo "$(YELLOW)Detects Aurora / RDS PostgreSQL / self-hosted and prints platform-$(NC)"
	@echo "$(YELLOW)appropriate guidance.  Aurora + RDS PG both reject ALTER SYSTEM SET --$(NC)"
	@echo "$(YELLOW)config is managed via parameter groups.  Self-hosted uses ALTER SYSTEM.$(NC)"
	@echo "$(YELLOW)Diagnostic only -- nothing is changed.$(NC)"
	@echo ""
	@echo "$(BLUE)[1/5] Detecting environment$(NC)"
	@IS_AURORA=$$(printf "%s\n" "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE proname = 'aurora_version') AS is_aurora \\gset" "\\echo :is_aurora" | $(PSQL) -tAX 2>/dev/null | tail -1); \
	IS_RDS=$$(printf "%s\n" "SELECT EXISTS(SELECT 1 FROM pg_settings WHERE name LIKE 'rds.%%') AS is_rds \\gset" "\\echo :is_rds" | $(PSQL) -tAX 2>/dev/null | tail -1); \
	if [ "$$IS_AURORA" = "t" ] || [ "$$IS_AURORA" = "true" ]; then \
		echo "  $(GREEN)✓ Aurora PostgreSQL detected$(NC)"; \
		printf "%s\n" \
			"SELECT aurora_version() AS aurora_version, current_setting('server_version') AS pg_version;" \
			| $(PSQL) -v ON_ERROR_STOP=0; \
		echo "$(YELLOW)  Note: /proc/meminfo on this host is NOT the DB instance's RAM --$(NC)"; \
		echo "$(YELLOW)  it's the EC2 host running the python services.  Aurora memory is$(NC)"; \
		echo "$(YELLOW)  determined by the writer-instance class (db.t3.small=2GB,$(NC)"; \
		echo "$(YELLOW)  db.r5.large=16GB, etc.).  See [4/5] for how to size correctly.$(NC)"; \
	elif [ "$$IS_RDS" = "t" ] || [ "$$IS_RDS" = "true" ]; then \
		echo "  $(GREEN)✓ RDS PostgreSQL detected$(NC) (managed Postgres, not Aurora)"; \
		printf "%s\n" \
			"SELECT current_setting('server_version') AS pg_version;" \
			| $(PSQL) -v ON_ERROR_STOP=0; \
		echo "$(YELLOW)  Note: /proc/meminfo on this host is NOT the DB instance's RAM --$(NC)"; \
		echo "$(YELLOW)  it's the EC2 host running the python services.  RDS PG memory is$(NC)"; \
		echo "$(YELLOW)  determined by the instance class (db.t3.small=2GB, db.r5.large=16GB,$(NC)"; \
		echo "$(YELLOW)  etc.).  See [4/5] for how to size correctly.$(NC)"; \
	else \
		echo "  $(GREEN)✓ Self-hosted PostgreSQL$(NC) (ALTER SYSTEM SET available)"; \
		if [ -r /proc/meminfo ]; then \
			MEM_KB=$$(awk '/^MemTotal:/ {print $$2}' /proc/meminfo); \
			MEM_MB=$$((MEM_KB / 1024)); \
			MEM_GB=$$((MEM_MB / 1024)); \
			echo "  Host RAM (this host = DB host assumed): $$MEM_GB GB ($$MEM_MB MB)"; \
		fi; \
	fi
	@echo ""
	@echo "$(BLUE)[2/5] Current PostgreSQL settings$(NC)"
	@printf "%s\n" \
		"SELECT name, setting, unit, source, pending_restart FROM pg_settings WHERE name IN ('shared_buffers', 'effective_cache_size', 'work_mem', 'maintenance_work_mem', 'random_page_cost', 'seq_page_cost', 'effective_io_concurrency', 'max_parallel_workers_per_gather', 'max_connections', 'autovacuum_naptime', 'checkpoint_completion_target') ORDER BY name;" \
		| $(PSQL) -v ON_ERROR_STOP=0
	@echo ""
	@echo "$(BLUE)[3/5] Working-set sizing (largest tables)$(NC)"
	@printf "%s\n" \
		"SELECT relname AS table, pg_size_pretty(pg_total_relation_size(c.oid)) AS total, pg_size_pretty(pg_relation_size(c.oid)) AS heap, pg_size_pretty(pg_total_relation_size(c.oid) - pg_relation_size(c.oid)) AS indexes FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY pg_total_relation_size(c.oid) DESC LIMIT 10;" \
		| $(PSQL) -v ON_ERROR_STOP=0
	@echo ""
	@IS_AURORA=$$(printf "%s\n" "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE proname = 'aurora_version') AS is_aurora \\gset" "\\echo :is_aurora" | $(PSQL) -tAX 2>/dev/null | tail -1); \
	IS_RDS=$$(printf "%s\n" "SELECT EXISTS(SELECT 1 FROM pg_settings WHERE name LIKE 'rds.%%') AS is_rds \\gset" "\\echo :is_rds" | $(PSQL) -tAX 2>/dev/null | tail -1); \
	if [ "$$IS_AURORA" = "t" ] || [ "$$IS_AURORA" = "true" ]; then \
		echo "$(BLUE)[4/5] Aurora-specific: shared_buffers + instance class$(NC)"; \
		echo "$(YELLOW)Aurora manages shared_buffers automatically via the cluster's DB$(NC)"; \
		echo "$(YELLOW)CLUSTER Parameter Group; ALTER SYSTEM SET does NOT work for it.$(NC)"; \
		echo "$(YELLOW)Default formula is ~{DBInstanceClassMemory*3/4}/8KB on r5/r6 classes,$(NC)"; \
		echo "$(YELLOW)reduced on t3/t4g micro classes.  To verify and (if needed) change:$(NC)"; \
		echo ""; \
		echo "  $(GREEN)Console path:$(NC)"; \
		echo "    1. RDS Console → Databases → click cluster → Configuration tab"; \
		echo "       → note 'DB cluster parameter group' name."; \
		echo "    2. If on default.aurora-postgresql<N>, create custom + attach:"; \
		echo "       Parameter groups → Create → Type=DB Cluster Parameter Group →"; \
		echo "       Family=aurora-postgresqlN → name 'zerogex-cluster-pg'."; \
		echo "       Then Databases → Modify cluster → select new group →"; \
		echo "       Apply immediately."; \
		echo "    3. Edit → set shared_buffers value → Save → reboot writer."; \
		echo ""; \
		echo "$(RED)Sizing reality check:$(NC) the option_chains working set above is ~66 GB."; \
		echo "  • $(YELLOW)db.t3.small (2 GB RAM)$(NC)  → shared_buffers max ~500 MB → 0.7 % coverage."; \
		echo "    No amount of config tuning makes a 2 GB instance handle a 66 GB hot table;"; \
		echo "    every analytics cycle is structurally a cold-cache read.  The fix is upsizing."; \
		echo "  • $(YELLOW)db.r5.large (16 GB)$(NC)   → ~12 GB shared_buffers → ~18 % coverage."; \
		echo "    Probably enough for cycle 2+ to stay warm once the analytics interval is tuned."; \
		echo "  • $(YELLOW)db.r5.xlarge (32 GB)$(NC)  → ~24 GB shared_buffers → ~36 % coverage."; \
		echo "    Comfortable headroom + room for ingestion bursts."; \
		echo ""; \
	elif [ "$$IS_RDS" = "t" ] || [ "$$IS_RDS" = "true" ]; then \
		echo "$(BLUE)[4/5] RDS PostgreSQL: shared_buffers + instance class$(NC)"; \
		echo "$(YELLOW)RDS PG manages config via the DB Parameter Group (instance-level --$(NC)"; \
		echo "$(YELLOW)there is NO cluster parameter group on plain RDS PG, unlike Aurora).$(NC)"; \
		echo "$(YELLOW)ALTER SYSTEM SET is rejected ('ALTER SYSTEM command is not supported');$(NC)"; \
		echo "$(YELLOW)you must edit the DB Parameter Group via the Console or AWS CLI.$(NC)"; \
		echo ""; \
		echo "  $(GREEN)Console path (no AWS CLI required):$(NC)"; \
		echo "    1. RDS Console → Databases → click your instance → Configuration tab"; \
		echo "       → note 'DB parameter group' name."; \
		echo "    2. If on default.postgresN (AWS-default, not editable):"; \
		echo "       Parameter groups → Create → Engine type=PostgreSQL →"; \
		echo "       Family=postgresN → name 'zerogex-pg' → Create."; \
		echo "       Then Databases → click instance → Modify → DB parameter group"; \
		echo "       → select 'zerogex-pg' → Continue → Apply immediately → Modify."; \
		echo "    3. Edit parameters → set static values (e.g. shared_buffers) → Save."; \
		echo "    4. If 'Pending reboot' badge appears: Actions → Reboot."; \
		echo "       (no failover reboot needed on single-instance setups; ~60s downtime)"; \
		echo "    5. Verify: $(YELLOW)make psql -c 'SHOW shared_buffers;'$(NC)"; \
		echo ""; \
		echo "$(RED)Sizing reality check:$(NC) the option_chains working set above is ~66 GB."; \
		echo "  • $(YELLOW)db.t3.small (2 GB RAM)$(NC)  → shared_buffers ~500 MB → 0.7 % coverage."; \
		echo "    Cold-pool problem is structural at this instance class.  Code-side fixes"; \
		echo "    (incremental flow_series_snapshot etc.) help more than buffer-pool tuning."; \
		echo "  • $(YELLOW)db.t3.medium (4 GB)$(NC)   → ~1 GB shared_buffers → 1.5 % coverage."; \
		echo "  • $(YELLOW)db.r5.large (16 GB)$(NC)   → ~12 GB shared_buffers → ~18 % coverage."; \
		echo "    Probably enough for cycle 2+ to stay warm at current data volume."; \
		echo ""; \
	else \
		echo "$(BLUE)[4/5] Self-hosted Postgres: shared_buffers sizing$(NC)"; \
		if [ -r /proc/meminfo ]; then \
			MEM_KB=$$(awk '/^MemTotal:/ {print $$2}' /proc/meminfo); \
			MEM_MB=$$((MEM_KB / 1024)); \
			SB_MB=$$((MEM_MB / 4)); \
			MWM_MB=$$((MEM_MB / 16)); \
			[ $$MWM_MB -gt 2048 ] && MWM_MB=2048; \
			echo "  Recommended shared_buffers       = $${SB_MB} MB   (~25% of RAM)"; \
			echo "  Recommended maintenance_work_mem = $${MWM_MB} MB"; \
			echo ""; \
			echo "  Procedure (needs a Postgres restart):"; \
			echo "    1. make psql -c \"ALTER SYSTEM SET shared_buffers = '$${SB_MB}MB';\""; \
			echo "    2. sudo systemctl restart postgresql"; \
			echo "    3. make psql -c 'SHOW shared_buffers;'  # verify"; \
		fi; \
		echo ""; \
	fi
	@IS_AURORA=$$(printf "%s\n" "SELECT EXISTS(SELECT 1 FROM pg_proc WHERE proname = 'aurora_version') AS is_aurora \\gset" "\\echo :is_aurora" | $(PSQL) -tAX 2>/dev/null | tail -1); \
	IS_RDS=$$(printf "%s\n" "SELECT EXISTS(SELECT 1 FROM pg_settings WHERE name LIKE 'rds.%%') AS is_rds \\gset" "\\echo :is_rds" | $(PSQL) -tAX 2>/dev/null | tail -1); \
	if [ "$$IS_AURORA" = "t" ] || [ "$$IS_AURORA" = "true" ]; then \
		echo "$(BLUE)[5/5] Aurora: changing dynamic parameters (random_page_cost etc.)$(NC)"; \
		echo "$(RED)IMPORTANT: Aurora REJECTS ``ALTER SYSTEM SET`` for ALL parameters --$(NC)"; \
		echo "$(RED)including the dynamic ones.  Use the CLUSTER Parameter Group.$(NC)"; \
		echo ""; \
		echo "$(YELLOW)random_page_cost=1.1 is the highest-leverage tweak for this workload:$(NC)"; \
		echo "$(YELLOW)default 4.0 biases the planner toward big sequential scans (assumes$(NC)"; \
		echo "$(YELLOW)spinning disk); on Aurora storage ~1.1 is correct, and the plan often$(NC)"; \
		echo "$(YELLOW)shifts onto smaller selective indexes -- fewer pages touched per cycle.$(NC)"; \
		echo ""; \
		echo "  $(GREEN)Console path:$(NC)"; \
		echo "    RDS Console → Parameter groups → click cluster parameter group →"; \
		echo "    Edit parameters → set random_page_cost=1.1, effective_io_concurrency=200"; \
		echo "    → Save.  Dynamic params apply within ~30s, no reboot needed."; \
		echo ""; \
		echo "  $(GREEN)CLI path (if aws CLI installed):$(NC)"; \
		echo "    aws rds modify-db-cluster-parameter-group \\"; \
		echo "      --db-cluster-parameter-group-name <name> \\"; \
		echo "      --parameters \\"; \
		echo "        'ParameterName=random_page_cost,ParameterValue=1.1,ApplyMethod=immediate' \\"; \
		echo "        'ParameterName=effective_io_concurrency,ParameterValue=200,ApplyMethod=immediate'"; \
		echo ""; \
		echo "  $(GREEN)Verify:$(NC) make psql -c \"SHOW random_page_cost; SHOW effective_io_concurrency;\""; \
	elif [ "$$IS_RDS" = "t" ] || [ "$$IS_RDS" = "true" ]; then \
		echo "$(BLUE)[5/5] RDS PostgreSQL: changing dynamic parameters (random_page_cost etc.)$(NC)"; \
		echo "$(RED)IMPORTANT: RDS PG REJECTS ``ALTER SYSTEM SET`` for ALL parameters too$(NC)"; \
		echo "$(RED)(error: 'ALTER SYSTEM command is not supported').  Use the DB Parameter$(NC)"; \
		echo "$(RED)Group (instance-level -- there are no cluster parameter groups on RDS PG$(NC)"; \
		echo "$(RED)unlike Aurora).$(NC)"; \
		echo ""; \
		echo "$(YELLOW)random_page_cost=1.1 + effective_io_concurrency=200 are the two highest-$(NC)"; \
		echo "$(YELLOW)leverage tweaks for SSD-backed RDS.  Default 4.0 / 1 assume spinning$(NC)"; \
		echo "$(YELLOW)disk; the SSD-correct values let the planner pick smaller selective$(NC)"; \
		echo "$(YELLOW)indexes instead of big sequential scans.$(NC)"; \
		echo ""; \
		echo "  $(GREEN)Console path (no AWS CLI required):$(NC)"; \
		echo "    1. RDS Console → Parameter groups → click your DB parameter group"; \
		echo "       (the custom one attached to the instance -- NOT default.postgresN)."; \
		echo "    2. Edit parameters → use the search box:"; \
		echo "         random_page_cost          → set value to 1.1"; \
		echo "         effective_io_concurrency  → set value to 200"; \
		echo "    3. Click Save changes at the bottom (Enter on a cell only stages --"; \
		echo "       Save is what commits)."; \
		echo "    4. random_page_cost & effective_io_concurrency are DYNAMIC: apply"; \
		echo "       within ~30s, no reboot.  BUT if the param group has any static"; \
		echo "       change pending too (e.g. shared_buffers), the instance shows a"; \
		echo "       'Pending reboot' badge AND dynamic changes can also be held until"; \
		echo "       reboot.  If verification (step 5) shows old values, do a reboot:"; \
		echo "       Databases → click instance → Actions → Reboot (~60s downtime)."; \
		echo "    5. Verify: $(YELLOW)make psql -c 'SHOW random_page_cost; SHOW effective_io_concurrency;'$(NC)"; \
		echo "       Expect 1.1 and 200."; \
		echo ""; \
		echo "  $(GREEN)Confirm plan shifted (only relevant on cold-pool restarts):$(NC)"; \
		echo "    make analytics-snapshot-diagnose UNDERLYING=SPY"; \
		echo "    # [7/7] EXPLAIN may use idx_option_chains_underlying_ts_gamma (partial,"; \
		echo "    # ~1 GB) instead of idx_option_chains_timestamp + Filter.  Note: on a"; \
		echo "    # warm pool the planner can legitimately pick the time-only index --"; \
		echo "    # at ~5ms execution either plan is fine.  random_page_cost mostly helps"; \
		echo "    # the cold-pool case (post-restart, post-autovacuum-eviction)."; \
	else \
		echo "$(BLUE)[5/5] Self-hosted Postgres: dynamic settings via ALTER SYSTEM SET$(NC)"; \
		echo ""; \
		echo "  $(GREEN)# Apply via 'make psql':$(NC)"; \
		echo "     ALTER SYSTEM SET random_page_cost     = '1.1';"; \
		echo "     ALTER SYSTEM SET effective_io_concurrency = '200';"; \
		echo "     ALTER SYSTEM SET effective_cache_size = '<RAM*0.75>';"; \
		echo "     SELECT pg_reload_conf();                  -- no restart needed"; \
	fi

.PHONY: db-index-audit
db-index-audit: ## Print an index audit for a table (default: option_chains), with drop candidates ranked by cost/benefit
	@TABLE=$${TABLE:-option_chains}; \
	echo "$(BLUE)=== Index audit: $$TABLE ===$(NC)"; \
	echo "$(YELLOW)Surfaces low-scan + large-size indexes, redundant key patterns, and the$(NC)"; \
	echo "$(YELLOW)pg_stat_user_indexes baseline so a drop decision can be justified with$(NC)"; \
	echo "$(YELLOW)hard numbers.  Diagnostic only -- nothing is dropped here.$(NC)"; \
	echo ""; \
	echo "$(BLUE)[1/4] Indexes ranked by scan count (low scans + large size = drop candidate)$(NC)"; \
	printf "%s\n" \
		"SELECT indexrelname AS index, idx_scan AS scans, idx_tup_read AS tuples_read, CASE WHEN idx_scan > 0 THEN ROUND(idx_tup_read::numeric / idx_scan, 1) END AS tuples_per_scan, pg_size_pretty(pg_relation_size(indexrelid)) AS size, pg_relation_size(indexrelid) / 1024 / 1024 AS size_mb FROM pg_stat_user_indexes WHERE relname = '$$TABLE' ORDER BY idx_scan ASC, size_mb DESC;" \
		| $(PSQL) -v ON_ERROR_STOP=0; \
	echo ""; \
	echo "$(BLUE)[2/4] Index definitions (look for redundant key prefixes)$(NC)"; \
	printf "%s\n" \
		"SELECT indexname, indexdef FROM pg_indexes WHERE tablename = '$$TABLE' ORDER BY indexname;" \
		| $(PSQL) -v ON_ERROR_STOP=0; \
	echo ""; \
	echo "$(BLUE)[3/4] Bloat estimate (high dead_pct = REINDEX CONCURRENTLY may help)$(NC)"; \
	printf "%s\n" \
		"SELECT relname AS table, n_live_tup, n_dead_tup, ROUND(n_dead_tup::numeric / NULLIF(n_live_tup, 0) * 100, 1) AS dead_pct, last_autovacuum, last_autoanalyze FROM pg_stat_user_tables WHERE relname = '$$TABLE';" \
		| $(PSQL) -v ON_ERROR_STOP=0; \
	echo ""; \
	echo "$(BLUE)[4/4] Total table + index footprint$(NC)"; \
	printf "%s\n" \
		"SELECT pg_size_pretty(pg_total_relation_size('$$TABLE')) AS total, pg_size_pretty(pg_relation_size('$$TABLE')) AS heap, pg_size_pretty(pg_total_relation_size('$$TABLE') - pg_relation_size('$$TABLE')) AS indexes_and_toast;" \
		| $(PSQL) -v ON_ERROR_STOP=0
	@echo ""
	@echo "$(GREEN)How to read [1]:$(NC)"
	@echo "  • $(GREEN)scans=0$(NC)                       → dead index. Drop with DROP INDEX CONCURRENTLY."
	@echo "  • $(YELLOW)scans < 1000 + size > 1 GB$(NC)   → low-ROI index. Investigate WHICH query uses it via"
	@echo "      pg_stat_statements before dropping; you may have a rarely-hit but important path."
	@echo "  • $(YELLOW)tuples_per_scan > 100000$(NC)     → planner is doing big bitmap scans, not selective"
	@echo "      lookups. Often a sign the key columns aren't selective enough."
	@echo "  • In [2], look for one index whose key is a prefix of another's key -- the prefix one"
	@echo "    is usually redundant (the longer index can serve the shorter prefix). Same for"
	@echo "    INCLUDE columns -- a superset can replace a subset."
	@echo "  • Repeat with TABLE=<other> to audit signal_scores, flow_by_contract, etc."

.PHONY: db-drop-candidate-audit
db-drop-candidate-audit: ## Evidence pack for the option_chains drop candidates (suspects 1+2). Vars: UNDERLYING=SPY LOOKBACK_HOURS=2. Read-only.
	@echo "$(BLUE)=== option_chains drop-candidate audit ($(or $(UNDERLYING),SPY), $(or $(LOOKBACK_HOURS),2)h) ===$(NC)"
	@echo "$(YELLOW)Read-only.  Pulls pg_stat_statements top-20, EXPLAINs the query shapes$(NC)"
	@echo "$(YELLOW)where the two suspect indexes could be picked, and shows current$(NC)"
	@echo "$(YELLOW)idx_scan / last_idx_scan deltas.  Nothing is dropped here.$(NC)"
	@echo "$(YELLOW)Override with: make db-drop-candidate-audit UNDERLYING=SPX LOOKBACK_HOURS=96$(NC)"
	@$(PSQL) \
		-v underlying=$(or $(UNDERLYING),SPY) \
		-v lookback_hours=$(or $(LOOKBACK_HOURS),2) \
		-f setup/database/diagnostics/drop_candidate_audit.sql

.PHONY: db-drop-underused-option-chains-idx
db-drop-underused-option-chains-idx: ## DROP CONCURRENTLY idx_option_chains_underlying (35 scans observed; subsumed by every (underlying, ...) composite). Pass CONFIRM=yes.
	@echo "$(BLUE)=== Dropping idx_option_chains_underlying CONCURRENTLY ===$(NC)"
	@echo "$(YELLOW)This index is keyed on (underlying) alone.  Per the May-21-2026 audit:$(NC)"
	@echo "$(YELLOW)  pg_stat_user_indexes idx_scan = 35 (effectively unused)$(NC)"
	@echo "$(YELLOW)  size                          = 359 MB$(NC)"
	@echo "$(YELLOW)Every query that filters by ``underlying`` has at least one composite$(NC)"
	@echo "$(YELLOW)index whose key starts with ``underlying`` (idx_option_chains_underlying_$(NC)"
	@echo "$(YELLOW)timestamp, ..._exp_strike, ..._ts_gamma, ..._option_symbol_timestamp, etc.)$(NC)"
	@echo "$(YELLOW)so the planner has multiple alternative paths and the single-column index$(NC)"
	@echo "$(YELLOW)is pure write amplification.  Sanity check before dropping:$(NC)"
	@echo "$(YELLOW)  make psql$(NC)"
	@echo "$(YELLOW)  SELECT indexrelname, idx_scan, last_idx_scan FROM pg_stat_user_indexes$(NC)"
	@echo "$(YELLOW)    WHERE indexrelname = 'idx_option_chains_underlying';$(NC)"
	@if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to actually drop.$(NC)"; \
	else \
		printf "%s\n" \
			"DROP INDEX CONCURRENTLY IF EXISTS idx_option_chains_underlying;" \
			| $(PSQL) -v ON_ERROR_STOP=1; \
		echo "$(GREEN)✓ Dropped idx_option_chains_underlying. Reclaimed ~359 MB + per-row write overhead.$(NC)"; \
	fi

.PHONY: db-add-confluence-matrix-index
db-add-confluence-matrix-index: ## Build idx_signal_component_scores_underlying_ts_comp_clamped_covering CONCURRENTLY. Pass CONFIRM=yes to execute.
	@echo "$(BLUE)=== Building idx_signal_component_scores_underlying_ts_comp_clamped_covering CONCURRENTLY ===$(NC)"
	@echo "$(YELLOW)Covering index for /api/signals/{basic,advanced}/confluence-matrix.$(NC)"
	@echo "$(YELLOW)Key: (underlying, timestamp DESC, component_name); INCLUDE (clamped_score).$(NC)"
	@echo "$(YELLOW)The endpoint reads N component scores across the recent lookback window,$(NC)"
	@echo "$(YELLOW)and the heap rows carry a JSONB context_values column that makes random$(NC)"
	@echo "$(YELLOW)heap fetches disproportionately expensive.  With every filter column in$(NC)"
	@echo "$(YELLOW)the key and clamped_score in INCLUDE, the planner can satisfy the read$(NC)"
	@echo "$(YELLOW)with an Index Only Scan and zero heap fetches.$(NC)"
	@if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to actually build.$(NC)"; \
	else \
		printf "%s\n" \
			"CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_signal_component_scores_underlying_ts_comp_clamped_covering ON signal_component_scores(underlying, timestamp DESC, component_name) INCLUDE (clamped_score);" \
			| $(PSQL) -v ON_ERROR_STOP=1; \
		echo "$(GREEN)✓ Index built. Verify via 'make db-verify-confluence-matrix-index' and 'make db-explain-confluence-matrix UNDERLYING=SPY'.$(NC)"; \
	fi

.PHONY: db-verify-confluence-matrix-index
db-verify-confluence-matrix-index: ## Confirm the confluence-matrix covering index exists and is VALID.
	@echo "$(BLUE)=== Verifying idx_signal_component_scores_underlying_ts_comp_clamped_covering ===$(NC)"
	@$(PSQL) -c "SELECT indexrelid::regclass AS index, pg_size_pretty(pg_relation_size(indexrelid)) AS size, indisvalid, indisready FROM pg_index WHERE indexrelid = 'idx_signal_component_scores_underlying_ts_comp_clamped_covering'::regclass;"

.PHONY: db-explain-confluence-matrix
db-explain-confluence-matrix: ## EXPLAIN (ANALYZE, BUFFERS) the confluence-matrix inner read (UNDERLYING=SPY LOOKBACK=120). Confirms Index Only Scan + Heap Fetches: 0.
	@echo "$(BLUE)=== EXPLAIN ANALYZE confluence-matrix inner read (UNDERLYING=$(or $(UNDERLYING),SPY), LOOKBACK=$(or $(LOOKBACK),120)) ===$(NC)"
	@echo "$(YELLOW)Look for: 'Index Only Scan using idx_signal_component_scores_underlying_ts_comp_clamped_covering' + 'Heap Fetches: 0'.$(NC)"
	@printf "EXPLAIN (ANALYZE, BUFFERS) WITH recent AS (SELECT timestamp, composite_score FROM signal_scores WHERE underlying = '%s' ORDER BY timestamp DESC LIMIT %s) SELECT scs.timestamp, scs.component_name, scs.clamped_score FROM recent r JOIN signal_component_scores scs ON scs.underlying = '%s' AND scs.timestamp = r.timestamp WHERE scs.component_name = ANY(ARRAY['tape_flow_bias','skew_delta','vanna_charm_flow','dealer_delta_pressure','gex_gradient','positioning_trap']);\n" \
		"$(or $(UNDERLYING),SPY)" "$(or $(LOOKBACK),120)" "$(or $(UNDERLYING),SPY)" \
		| $(PSQL) -v ON_ERROR_STOP=1

.PHONY: db-add-signal-scores-composite-index
db-add-signal-scores-composite-index: ## Build idx_signal_scores_underlying_ts_composite_covering CONCURRENTLY. Pass CONFIRM=yes to execute.
	@echo "$(BLUE)=== Building idx_signal_scores_underlying_ts_composite_covering CONCURRENTLY ===$(NC)"
	@echo "$(YELLOW)Covering index for the OUTER read in /api/signals/{basic,advanced}/confluence-matrix.$(NC)"
	@echo "$(YELLOW)Key: (underlying, timestamp DESC); INCLUDE (composite_score).$(NC)"
	@echo "$(YELLOW)signal_scores rows carry a fat 'components' JSONB column — only ~4 tuples$(NC)"
	@echo "$(YELLOW)per heap page — so LIMIT N scans pay ~N cold heap reads at remote-disk$(NC)"
	@echo "$(YELLOW)latencies (~50 ms/block).  With composite_score in INCLUDE the planner$(NC)"
	@echo "$(YELLOW)can satisfy the read from a tight Index Only Scan and skip the JSONB$(NC)"
	@echo "$(YELLOW)heap entirely.$(NC)"
	@if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to actually build.$(NC)"; \
	else \
		printf "%s\n" \
			"CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_signal_scores_underlying_ts_composite_covering ON signal_scores(underlying, timestamp DESC) INCLUDE (composite_score);" \
			| $(PSQL) -v ON_ERROR_STOP=1; \
		echo "$(GREEN)✓ Index built. Re-run 'make db-explain-confluence-matrix' — the outer Limit should now use the new index.$(NC)"; \
	fi

.PHONY: db-tune-signal-tables-autovacuum
db-tune-signal-tables-autovacuum: ## ALTER TABLE signal_scores + signal_component_scores to trigger autovacuum aggressively (keeps VM current for IOS).
	@echo "$(BLUE)=== Applying aggressive autovacuum settings to signal_scores + signal_component_scores ===$(NC)"
	@echo "$(YELLOW)Both tables are appended every scoring cycle.  Default autovacuum$(NC)"
	@echo "$(YELLOW)(scale_factor=0.2) waits until 20% of the table is dead/dirty before$(NC)"
	@echo "$(YELLOW)running — far too late for the visibility map to stay current on the$(NC)"
	@echo "$(YELLOW)latest tuples, which is exactly what /api/signals/.../confluence-matrix$(NC)"
	@echo "$(YELLOW)reads.  Lower to 2% + a small absolute threshold.$(NC)"
	@$(PSQL) -c "ALTER TABLE signal_scores SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 500, autovacuum_analyze_scale_factor = 0.02, autovacuum_analyze_threshold = 500);"
	@$(PSQL) -c "ALTER TABLE signal_component_scores SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 1000, autovacuum_analyze_scale_factor = 0.02, autovacuum_analyze_threshold = 1000);"
	@$(PSQL) -c "SELECT relname, reloptions FROM pg_class WHERE relname IN ('signal_scores','signal_component_scores');"
	@echo "$(GREEN)✓ Autovacuum tuned. Settings take effect on the next autovacuum cycle.$(NC)"

.PHONY: db-tune-flow-tables-autovacuum
db-tune-flow-tables-autovacuum: ## ALTER TABLE flow_by_contract + flow_contract_facts for aggressive autovacuum (keeps the covering-index visibility map current for /api/flow reads). Best applied alongside the instance resize.
	@echo "$(BLUE)=== Applying aggressive autovacuum settings to flow_by_contract + flow_contract_facts ===$(NC)"
	@echo "$(YELLOW)Both tables are UPSERT-churned every analytics cycle (~60s) plus the$(NC)"
	@echo "$(YELLOW)API-side backstop.  Default autovacuum (scale_factor=0.2) lets ~20% of$(NC)"
	@echo "$(YELLOW)the table go dead before running, leaving the visibility map stale for$(NC)"
	@echo "$(YELLOW)the Index-Only Scans behind /api/flow/series and /api/flow/contracts.$(NC)"
	@echo "$(YELLOW)Lower to 2% + a small absolute threshold.$(NC)"
	@$(PSQL) -c "ALTER TABLE flow_by_contract SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 1000, autovacuum_analyze_scale_factor = 0.02, autovacuum_analyze_threshold = 1000);"
	@$(PSQL) -c "ALTER TABLE flow_contract_facts SET (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 1000, autovacuum_analyze_scale_factor = 0.02, autovacuum_analyze_threshold = 1000);"
	@$(PSQL) -c "SELECT relname, reloptions FROM pg_class WHERE relname IN ('flow_by_contract','flow_contract_facts');"
	@echo "$(GREEN)✓ Autovacuum tuned. Settings take effect on the next autovacuum cycle.$(NC)"

.PHONY: db-vacuum-confluence-matrix-tables
db-vacuum-confluence-matrix-tables: ## VACUUM (ANALYZE) signal_scores + signal_component_scores. Needed for Index Only Scan (refreshes visibility map) and planner stats.
	@echo "$(BLUE)=== VACUUM ANALYZE signal_scores, signal_component_scores ===$(NC)"
	@echo "$(YELLOW)Refreshes the visibility map (so IOS can skip heap fetches) and$(NC)"
	@echo "$(YELLOW)planner statistics.  Non-blocking — concurrent readers/writers proceed.$(NC)"
	@$(PSQL) -c "VACUUM (ANALYZE, VERBOSE) signal_scores;"
	@$(PSQL) -c "VACUUM (ANALYZE, VERBOSE) signal_component_scores;"
	@echo "$(GREEN)✓ Done. Re-run 'make db-explain-confluence-matrix' — Heap Fetches should be 0.$(NC)"

.PHONY: db-vacuum-flow-tables
db-vacuum-flow-tables: ## VACUUM (ANALYZE) flow_by_contract + flow_contract_facts. Refreshes the visibility map so the /api/flow covering-index Index-Only Scans skip heap fetches.
	@echo "$(BLUE)=== VACUUM ANALYZE flow_by_contract, flow_contract_facts ===$(NC)"
	@echo "$(YELLOW)Refreshes the visibility map (so the covering-index IOS can skip heap$(NC)"
	@echo "$(YELLOW)fetches) and planner statistics.  Plain VACUUM — non-blocking, concurrent$(NC)"
	@echo "$(YELLOW)readers/writers proceed (this is NOT vacuum full).$(NC)"
	@$(PSQL) -c "VACUUM (ANALYZE, VERBOSE) flow_by_contract;"
	@$(PSQL) -c "VACUUM (ANALYZE, VERBOSE) flow_contract_facts;"
	@echo "$(GREEN)✓ Done. Re-run 'make flow-explain FLOW_SYMBOL=SPX' — Heap Fetches should drop sharply.$(NC)"

.PHONY: api-time-confluence-matrix
api-time-confluence-matrix: ## Time /api/signals/{basic,advanced}/confluence-matrix end-to-end (uses OPS_API_KEY / API_KEY from .env).
	@echo "$(BLUE)=== Timing /api/signals/{basic,advanced}/confluence-matrix ===$(NC)"
	@BASE_URL="http://localhost:8000"; \
	SYMBOL="$(or $(SYMBOL),SPY)"; \
	KEY=$$(grep -E '^OPS_API_KEY=' .env 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'"); \
	KEY_SRC="OPS_API_KEY"; \
	if [ -z "$$KEY" ]; then \
		KEY=$$(grep -E '^API_KEY=' .env 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'"); \
		KEY_SRC="API_KEY (break-glass)"; \
	fi; \
	if [ -z "$$KEY" ]; then \
		echo "$(RED)✗ No OPS_API_KEY (or API_KEY) in .env — every protected endpoint will 401.$(NC)"; \
		exit 1; \
	fi; \
	echo "$(YELLOW)Auth: sending X-API-Key from $$KEY_SRC (length=$${#KEY})$(NC)"; \
	timed_curl() { \
		url="$$1"; label="$$2"; \
		out=$$(curl -s -o /tmp/cm.json -w "%{http_code} %{time_total}s" \
			-H "X-API-Key: $$KEY" "$$url"); \
		code=$$(echo "$$out" | awk '{print $$1}'); \
		t=$$(echo "$$out" | awk '{print $$2}'); \
		if [ "$$code" = "200" ]; then \
			sample=$$(python3 -c 'import json,sys; d=json.load(open("/tmp/cm.json")); print("sample_count="+str(d.get("sample_count","?")))' 2>/dev/null); \
			echo "$(GREEN)✅ $$label  HTTP $$code  $$t  $$sample$(NC)"; \
		else \
			echo "$(RED)❌ $$label  HTTP $$code  $$t$(NC)"; \
			head -c 200 /tmp/cm.json; echo; \
		fi; \
	}; \
	echo "$(YELLOW)-- cold (first call after restart hits DB)$(NC)"; \
	timed_curl "$$BASE_URL/api/signals/basic/confluence-matrix?symbol=$$SYMBOL&lookback=120"     "basic    lookback=120 "; \
	echo "$(YELLOW)-- warm (should hit the _analytics_cache_ttl_seconds cache)$(NC)"; \
	timed_curl "$$BASE_URL/api/signals/basic/confluence-matrix?symbol=$$SYMBOL&lookback=120"     "basic    lookback=120 "; \
	echo "$(YELLOW)-- stress with max lookback$(NC)"; \
	timed_curl "$$BASE_URL/api/signals/basic/confluence-matrix?symbol=$$SYMBOL&lookback=2000"    "basic    lookback=2000"; \
	echo "$(YELLOW)-- companion advanced endpoint (same code path)$(NC)"; \
	timed_curl "$$BASE_URL/api/signals/advanced/confluence-matrix?symbol=$$SYMBOL&lookback=120"  "advanced lookback=120 "

.PHONY: db-drop-unused-indexes
db-drop-unused-indexes: ## Drop 4 indexes with idx_scan=0 (~2.8 GB reclaimed). Review output first; pass CONFIRM=yes to execute.
	@echo "$(BLUE)=== Dropping unused option_chains indexes ===$(NC)"
	@echo "$(YELLOW)Based on pg_stat_user_indexes idx_scan=0 over the life of these stats.$(NC)"
	@echo "$(YELLOW)  idx_option_chains_gamma_oi             (1560 MB)$(NC)"
	@echo "$(YELLOW)  idx_option_chains_iv_volume            (694 MB)$(NC)"
	@echo "$(YELLOW)  idx_option_chains_expiration_range     (386 MB)$(NC)"
	@echo "$(YELLOW)  idx_option_chains_timestamp_volfilter  (190 MB)$(NC)"
	@if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to actually drop.$(NC)"; \
	else \
		printf "%s\n" \
			"DROP INDEX CONCURRENTLY IF EXISTS idx_option_chains_gamma_oi;" \
			"DROP INDEX CONCURRENTLY IF EXISTS idx_option_chains_iv_volume;" \
			"DROP INDEX CONCURRENTLY IF EXISTS idx_option_chains_expiration_range;" \
			"DROP INDEX CONCURRENTLY IF EXISTS idx_option_chains_timestamp_volfilter;" \
			| $(PSQL) -v ON_ERROR_STOP=1; \
		echo "$(GREEN)✓ Unused indexes dropped. Run 'make analytics-snapshot-diagnose' to re-check.$(NC)"; \
	fi

.PHONY: db-flow-stuck-cleanup
db-flow-stuck-cleanup: ## One-shot cleanup for the cash-open watermark bug: drop today's cash-session option_chains rows that are pinned at the pre-cash residual. Dry-run by default; pass CONFIRM=yes to execute. Optional: SYMBOL='SPY 260529P00744000' targets one contract.
	@echo "$(BLUE)=== Flow Stuck-Watermark Recovery ===$(NC)"
	@echo "$(YELLOW)Identifies contracts where today's cash-session cumulative volume is$(NC)"
	@echo "$(YELLOW)pinned at the pre-cash (00:00-09:30 ET) max -- the signature of the$(NC)"
	@echo "$(YELLOW)writer's missing cash-open reset detection silently swallowing every$(NC)"
	@echo "$(YELLOW)cash-session trade.  Pre-cash rows are kept (quotes/Greeks are still$(NC)"
	@echo "$(YELLOW)useful); only cash-session rows (>= 09:30 ET today) are dropped so the$(NC)"
	@echo "$(YELLOW)writer rebuilds them cleanly after the next ingestion-service restart.$(NC)"
	@echo "$(YELLOW)Workflow: deploy main_engine fix -> run this with CONFIRM=yes ->$(NC)"
	@echo "$(YELLOW)         restart $(INGESTION_SERVICE).$(NC)"
	@SYMBOL_FILTER=""; \
	if [ -n "$${SYMBOL}" ]; then \
		echo "$(YELLOW)Scoping to SYMBOL='$${SYMBOL}'$(NC)"; \
		SYMBOL_FILTER="AND option_symbol = '$${SYMBOL}'"; \
	else \
		echo "$(YELLOW)No SYMBOL set -> scanning ALL contracts.$(NC)"; \
	fi; \
	IDENTIFY_SQL="WITH bounds AS ( \
	    SELECT \
	      (DATE_TRUNC('day', (NOW() AT TIME ZONE 'America/New_York'))) AT TIME ZONE 'America/New_York' AS day_start_utc, \
	      (DATE_TRUNC('day', (NOW() AT TIME ZONE 'America/New_York')) + INTERVAL '9 hours 30 minutes') AT TIME ZONE 'America/New_York' AS cash_open_utc, \
	      (DATE_TRUNC('day', (NOW() AT TIME ZONE 'America/New_York')) + INTERVAL '1 day') AT TIME ZONE 'America/New_York' AS day_end_utc \
	  ), \
	  pre_cash AS ( \
	    SELECT oc.option_symbol, MAX(oc.volume) AS pre_max_vol \
	    FROM option_chains oc CROSS JOIN bounds b \
	    WHERE oc.timestamp >= b.day_start_utc AND oc.timestamp < b.cash_open_utc $${SYMBOL_FILTER} \
	    GROUP BY oc.option_symbol \
	  ), \
	  cash_session AS ( \
	    SELECT oc.option_symbol, MAX(oc.volume) AS cash_max_vol, COUNT(*) AS row_count \
	    FROM option_chains oc CROSS JOIN bounds b \
	    WHERE oc.timestamp >= b.cash_open_utc AND oc.timestamp < b.day_end_utc $${SYMBOL_FILTER} \
	    GROUP BY oc.option_symbol \
	  ) \
	  SELECT cs.option_symbol, pc.pre_max_vol, cs.cash_max_vol, cs.row_count AS cash_rows_to_drop \
	  FROM cash_session cs JOIN pre_cash pc USING (option_symbol) \
	  WHERE pc.pre_max_vol >= cs.cash_max_vol AND pc.pre_max_vol > 0 \
	  ORDER BY pc.pre_max_vol DESC LIMIT 50;"; \
	echo "$(BLUE)--- Top 50 stuck contracts (pre_max_vol >= cash_max_vol) ---$(NC)"; \
	$(PSQL) -c "$$IDENTIFY_SQL"; \
	if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to DELETE the cash-session rows.$(NC)"; \
		echo "$(YELLOW)Tip: scope a single contract with SYMBOL='SPY 260529P00744000'.$(NC)"; \
	else \
		echo "$(BLUE)--- Deleting stuck cash-session rows ---$(NC)"; \
		DELETE_SQL="WITH bounds AS ( \
		    SELECT \
		      (DATE_TRUNC('day', (NOW() AT TIME ZONE 'America/New_York'))) AT TIME ZONE 'America/New_York' AS day_start_utc, \
		      (DATE_TRUNC('day', (NOW() AT TIME ZONE 'America/New_York')) + INTERVAL '9 hours 30 minutes') AT TIME ZONE 'America/New_York' AS cash_open_utc, \
		      (DATE_TRUNC('day', (NOW() AT TIME ZONE 'America/New_York')) + INTERVAL '1 day') AT TIME ZONE 'America/New_York' AS day_end_utc \
		  ), \
		  pre_cash AS ( \
		    SELECT oc.option_symbol, MAX(oc.volume) AS pre_max_vol \
		    FROM option_chains oc CROSS JOIN bounds b \
		    WHERE oc.timestamp >= b.day_start_utc AND oc.timestamp < b.cash_open_utc $${SYMBOL_FILTER} \
		    GROUP BY oc.option_symbol \
		  ), \
		  cash_session AS ( \
		    SELECT oc.option_symbol, MAX(oc.volume) AS cash_max_vol \
		    FROM option_chains oc CROSS JOIN bounds b \
		    WHERE oc.timestamp >= b.cash_open_utc AND oc.timestamp < b.day_end_utc $${SYMBOL_FILTER} \
		    GROUP BY oc.option_symbol \
		  ), \
		  stuck AS ( \
		    SELECT cs.option_symbol \
		    FROM cash_session cs JOIN pre_cash pc USING (option_symbol) \
		    WHERE pc.pre_max_vol >= cs.cash_max_vol AND pc.pre_max_vol > 0 \
		  ) \
		  DELETE FROM option_chains oc \
		  USING bounds b, stuck s \
		  WHERE oc.option_symbol = s.option_symbol \
		    AND oc.timestamp >= b.cash_open_utc \
		    AND oc.timestamp < b.day_end_utc \
		  RETURNING 1;"; \
		ROWS=$$($(PSQL) -t -A -c "$$DELETE_SQL" | wc -l); \
		echo "$(GREEN)✓ Deleted $$ROWS cash-session rows.$(NC)"; \
		echo "$(YELLOW)Next: restart ingestion so accumulators rebuild from scratch:$(NC)"; \
		echo "$(YELLOW)  sudo systemctl restart $(INGESTION_SERVICE)$(NC)"; \
	fi

.PHONY: cash-index-open-repair
cash-index-open-repair: ## One-time cleanup of already-stored cash-index 09:30 ET session-open phantom candles (the live ingester fixes new ones). Dry-run by default; CONFIRM=yes to apply. Optional: SYMBOLS="SPX NDX" START=YYYY-MM-DD END=YYYY-MM-DD
	@echo "$(BLUE)=== Cash-Index Session-Open Repair (one-time history cleanup) ===$(NC)"
	@echo "$(YELLOW)New data is de-phantomed by the ingester at each open; this cleans up$(NC)"
	@echo "$(YELLOW)rows stored before that fix. A cash index's 09:30 open is the stale$(NC)"
	@echo "$(YELLOW)opening-rotation value; when it is an extreme of a gapped bar, open and$(NC)"
	@echo "$(YELLOW)that extreme are rebuilt from the real close (the real extreme is kept).$(NC)"
	@echo "$(YELLOW)Idempotent. Dry-run by default -- pass CONFIRM=yes to apply.$(NC)"
	@$(PY) -m src.tools.cash_index_open_repair \
		$(if $(SYMBOLS),--symbols "$(SYMBOLS)") \
		$(if $(START),--start $(START)) \
		$(if $(END),--end $(END)) \
		$(if $(filter yes,$(CONFIRM)),--execute)

.PHONY: quote-cadence
quote-cadence: ## How often each symbol's live price changes at the source: updates a minute, median and worst gap (read-only LISTEN). Optional: SECONDS=60
	@echo "$(BLUE)=== Live price cadence (what the WebSocket can push) ===$(NC)"
	@echo "$(YELLOW)Healthy in the regular session: about 60 a minute and a median gap near 1 s.$(NC)"
	@$(PY) -m src.tools.quote_cadence --seconds $(or $(SECONDS),60)

.PHONY: capacity-check
capacity-check: ## Will one more symbol fit, and did the last one hurt anything? Read-only, saves each run. Optional: LABEL=baseline BASELINE=~/monitoring/capacity/<file>.json WINDOW=30
	@$(PY) -m src.tools.capacity_check \
		--window-minutes $(or $(WINDOW),30) \
		$(if $(LABEL),--label "$(LABEL)") \
		$(if $(BASELINE),--baseline "$(BASELINE)")

.PHONY: stock-env-add
stock-env-add: ## Add a stock to every .env list it needs, mirroring NVDA's, and show the change. SYMBOL=MSFT [BAND=8] [CONFIRM=yes writes it, after backing .env up to ~]
	@test -n "$(SYMBOL)" || { echo "$(RED)Usage: make stock-env-add SYMBOL=MSFT [BAND=8] [CONFIRM=yes]$(NC)"; exit 2; }
	@$(PY) -m src.tools.stock_env --symbol "$(SYMBOL)" \
		$(if $(BAND),--band "$(BAND)") \
		$(if $(filter yes,$(CONFIRM)),--apply)

.PHONY: flow-explain
flow-explain: ## Diagnose /api/flow/series query planner choice on flow_by_contract (FLOW_SYMBOL=SPY)
	@echo "$(BLUE)=== flow_by_contract Query Planner Diagnosis ===$(NC)"
	@SYMBOL=$${FLOW_SYMBOL:-SPY}; \
	HOURS=$${FLOW_DIAG_HOURS:-24}; \
	STRIKES=$${FLOW_DIAG_STRIKES:-600,605,610}; \
	EXPS_DAYS=$${FLOW_DIAG_EXPIRATION_DAYS:-30,60}; \
	echo "$(YELLOW)Symbol=$$SYMBOL  Window=$$HOURS h  Strikes=[$$STRIKES]  Expirations=CURRENT_DATE+[$$EXPS_DAYS] days$(NC)"; \
	echo "$(YELLOW)Override with: FLOW_SYMBOL FLOW_DIAG_HOURS FLOW_DIAG_STRIKES FLOW_DIAG_EXPIRATION_DAYS$(NC)"; \
	echo "$(YELLOW)Tip: get realistic strikes via 'make psql' →$(NC)"; \
	echo "$(YELLOW)  SELECT strike FROM flow_by_contract WHERE symbol = '$$SYMBOL' GROUP BY strike ORDER BY COUNT(*) DESC LIMIT 5;$(NC)"; \
	printf "%s\n" \
		"\\echo [1/7] Table size + approximate row count" \
		"SELECT pg_size_pretty(pg_total_relation_size('flow_by_contract')) AS total_size, pg_size_pretty(pg_relation_size('flow_by_contract')) AS table_size, pg_size_pretty(pg_total_relation_size('flow_by_contract') - pg_relation_size('flow_by_contract')) AS index_and_toast, (SELECT reltuples::bigint FROM pg_class WHERE relname = 'flow_by_contract') AS approx_rows;" \
		"\\echo [2/7] Dead tuples + last vacuum/analyze (high dead_pct = bloat)" \
		"SELECT relname, n_live_tup, n_dead_tup, ROUND(n_dead_tup::numeric / NULLIF(n_live_tup,0) * 100, 1) AS dead_pct, last_autovacuum, last_autoanalyze FROM pg_stat_user_tables WHERE relname = 'flow_by_contract';" \
		"\\echo [3/7] Indexes defined on flow_by_contract" \
		"SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'flow_by_contract' ORDER BY indexname;" \
		"\\echo [4/7] Index usage stats (low idx_scan + large size = bloat candidate)" \
		"SELECT indexrelname, idx_scan, idx_tup_read, idx_tup_fetch, pg_size_pretty(pg_relation_size(indexrelid)) AS size FROM pg_stat_user_indexes WHERE relname = 'flow_by_contract' ORDER BY idx_scan DESC;" \
		"\\echo [5/7] EXPLAIN ANALYZE: baseline (symbol, timestamp) — the most common shape" \
		"EXPLAIN (ANALYZE, BUFFERS) SELECT timestamp, option_type, strike, expiration, raw_volume, net_volume, net_premium FROM flow_by_contract WHERE symbol = '$$SYMBOL' AND timestamp >= NOW() - ($$HOURS * INTERVAL '1 hour') AND timestamp <= NOW();" \
		"\\echo [6/7] EXPLAIN ANALYZE: + strike filter only" \
		"EXPLAIN (ANALYZE, BUFFERS) SELECT timestamp, option_type, strike, expiration, raw_volume, net_volume, net_premium FROM flow_by_contract WHERE symbol = '$$SYMBOL' AND timestamp >= NOW() - ($$HOURS * INTERVAL '1 hour') AND timestamp <= NOW() AND strike = ANY(ARRAY[$$STRIKES]::numeric[]);" \
		"\\echo [7/7] EXPLAIN ANALYZE: + strike AND expiration filter (the case the 4-col composite would help)" \
		"EXPLAIN (ANALYZE, BUFFERS) SELECT timestamp, option_type, strike, expiration, raw_volume, net_volume, net_premium FROM flow_by_contract WHERE symbol = '$$SYMBOL' AND timestamp >= NOW() - ($$HOURS * INTERVAL '1 hour') AND timestamp <= NOW() AND strike = ANY(ARRAY[$$STRIKES]::numeric[]) AND expiration = ANY(ARRAY(SELECT (CURRENT_DATE + (d || ' days')::interval)::date FROM unnest(string_to_array('$$EXPS_DAYS', ',')::int[]) AS d));" \
		| $(PSQL) -v ON_ERROR_STOP=0
	@echo ""
	@echo "$(GREEN)What to look for:$(NC)"
	@echo "  • $(GREEN)Index Scan on idx_flow_by_contract_*$(NC) → planner picked an existing index. Good."
	@echo "  • $(YELLOW)Bitmap Heap Scan with BitmapAnd$(NC) → planner combined two existing indexes. Usually still fast."
	@echo "  • $(RED)Seq Scan$(NC) on a multi-million-row table → existing indexes can't help; new index may be justified."
	@echo "  • Compare 'actual time' between [5] and [7]. If [7] is >10× slower AND [4] shows the existing"
	@echo "    strike/expiration indexes have low idx_scan counts, a 4-col composite is worth proposing."
	@echo "  • If [5]–[7] are all sub-100ms with Index Scan, the existing index set is fine — don't add more."
	@echo "  • $(RED)Index size >> table size$(NC) in [1] AND $(RED)low idx_scan$(NC) in [4] → consider DROP."
	@echo "  • $(RED)High dead_pct$(NC) in [2] AND large idx size in [4] → REINDEX CONCURRENTLY may shrink the index."

.PHONY: replay-frames-explain
replay-frames-explain: ## Diagnose /api/replay/range frames read: is it fenced to the session or scaling with retention? Vars: SYMBOL=NDX DATE=YYYY-MM-DD [BAND=0.04] [EXPS=all|0dte|dates]. Read-only.
	@if [ -z "$(DATE)" ]; then \
		echo "$(RED)DATE is required — use the session date from the warning, e.g.$(NC)"; \
		echo "$(YELLOW)  make replay-frames-explain SYMBOL=NDX DATE=2026-07-24$(NC)"; \
		exit 2; \
	fi
	@echo "$(BLUE)=== Replay frames read: query planner diagnosis ===$(NC)"
	@echo "$(YELLOW)The failure this checks for is PLAN-dependent, so 'it was fast just now'$(NC)"
	@echo "$(YELLOW)proves nothing. Step [4] forces the fallback plan — that is the real test.$(NC)"
	@$(PY) -m src.tools.replay_frames_explain \
		--symbol "$(or $(SYMBOL),NDX)" \
		--date "$(DATE)" \
		$(if $(BAND),--band $(BAND)) \
		$(if $(EXPS),--expirations "$(EXPS)") \
		| $(PSQL) -v ON_ERROR_STOP=0

.PHONY: pin-strike-explain
pin-strike-explain: ## Explain one historical Pin Strike: the per-candidate table gex_summary does not persist. Vars: SYMBOL=NDX AT="YYYY-MM-DD HH:MM" (ET) [TOP=25] [NEAR=29500]. Read-only.
	@if [ -z "$(AT)" ]; then \
		echo "$(RED)AT is required — the minute to explain, in ET, e.g.$(NC)"; \
		echo "$(YELLOW)  make pin-strike-explain SYMBOL=NDX AT=\"2026-09-03 14:30\"$(NC)"; \
		exit 2; \
	fi
	@echo "$(BLUE)=== Pin Strike: per-candidate breakdown ===$(NC)"
	@echo "$(YELLOW)Confidence is a SHARE of the candidate field, not a measure of size —$(NC)"
	@echo "$(YELLOW)the share column is what explains a 'Weak' label on a heavy strike.$(NC)"
	@echo "$(YELLOW)Needs open interest, so only sessions inside DATA_RETENTION_DAYS (~90d)$(NC)"
	@echo "$(YELLOW)can be explained; the archive keeps no OI. A DRIFT warning means the$(NC)"
	@echo "$(YELLOW)recompute no longer reproduces what shipped — do not quote it.$(NC)"
	@$(PY) -m src.tools.pin_strike_explain \
		--underlying "$(or $(SYMBOL),NDX)" \
		--at "$(AT)" \
		$(if $(TOP),--top $(TOP)) \
		$(if $(NEAR),--near $(NEAR))

.PHONY: flow-index-prune
flow-index-prune: ## Drop idx_flow_by_contract_symbol_ts_strike (~55 MB; planner doesn't use it). Pass CONFIRM=yes to execute.
	@echo "$(BLUE)=== Pruning idx_flow_by_contract_symbol_ts_strike ===$(NC)"
	@echo "$(YELLOW)Production EXPLAIN ANALYZE confirmed the planner picks$(NC)"
	@echo "$(YELLOW)idx_flow_by_contract_symbol_ts_type for strike-only filters$(NC)"
	@echo "$(YELLOW)and idx_flow_by_contract_symbol_ts_exp for strike+expiration.$(NC)"
	@echo "$(YELLOW)idx_flow_by_contract_symbol_ts_strike: 55 MB, ~0.001% of total scans.$(NC)"
	@echo "$(YELLOW)Re-run 'make flow-explain' afterwards to confirm fallback latency stays acceptable.$(NC)"
	@if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to actually drop.$(NC)"; \
	else \
		printf "%s\n" \
			"DROP INDEX CONCURRENTLY IF EXISTS idx_flow_by_contract_symbol_ts_strike;" \
			| $(PSQL) -v ON_ERROR_STOP=1; \
		echo "$(GREEN)✓ Index dropped. Run 'make flow-explain' to confirm planner fallback.$(NC)"; \
	fi

.PHONY: flow-series-drop-covering-index
flow-series-drop-covering-index: ## DISABLED — idx_flow_by_contract_symbol_ts_series_covering is still required for filtered /api/flow/series reads
	@echo "$(RED)=== flow-series-drop-covering-index is permanently disabled ===$(NC)"
	@echo "$(YELLOW)idx_flow_by_contract_symbol_ts_series_covering is NOT dead weight.$(NC)"
	@echo "$(YELLOW)flow_series_5min superseded only the UNFILTERED /api/flow/series$(NC)"
	@echo "$(YELLOW)read. Strike/expiration-filtered reads still run the CTE and the$(NC)"
	@echo "$(YELLOW)planner's best plan is this index-only scan. A 2026-05-16$(NC)"
	@echo "$(YELLOW)EXPLAIN (ANALYZE) of the without-index fallbacks measured ~6x$(NC)"
	@echo "$(YELLOW)slower strike-filtered and ~26x slower expiration-filtered reads$(NC)"
	@echo "$(YELLOW)(27 ms -> ~700 ms). The idx_scan-flat gate was also$(NC)"
	@echo "$(YELLOW)unsatisfiable: filtered reads keep the index warm by design.$(NC)"
	@echo "$(YELLOW)schema.sql (re)creates the index. Do NOT drop it.$(NC)"
	@exit 1

.PHONY: help
help: ## Show this help message
	@echo "=========================================="
	@echo "$(BLUE)ZeroGEX Management & Database Shortcuts$(NC)"
	@echo "=========================================="
	@echo ""
	@echo "$(GREEN)Platform Deployment:$(NC)"
	@echo "  make deploy             - Deploy Options Analytics platform"
	@echo "  make deploy-from        - Deploy Options Analytics platform (start-from)"
	@echo "  make deploy-validate    - Validate Options Analytics platform deployment"
	@echo "  make staging-smoke      - Run post-deploy staging smoke checklist"
	@echo ""
	@echo "$(GREEN)Ingestion Service Management:$(NC)"
	@echo "  make ingestion-start    - Start the ingestion service"
	@echo "  make ingestion-stop     - Stop the ingestion service"
	@echo "  make ingestion-restart  - Restart the ingestion service"
	@echo "  make ingestion-status   - Show ingestion service status"
	@echo "  make ingestion-enable   - Enable ingestion service to start on boot"
	@echo "  make ingestion-disable  - Disable ingestion service from starting on boot"
	@echo "  make ingestion-health   - Show ingestion service health and recent errors"
	@echo ""
	@echo "$(GREEN)Market Data Provider Migration:$(NC)"
	@echo "  make feed-probe         - Size ONE fetch before a real run (PROVIDER=<name>)"
	@echo "                            index symbols: UNDERLYING='\$$SPXW.X' make feed-probe ..."
	@echo "  make feed-compare       - Diff a candidate feed vs the incumbent (CANDIDATE=<name>)"
	@echo "  make feed-compare-schema - Create the shadow tables the harness writes to"
	@echo ""
	@echo "$(GREEN)Analytics Service Management:$(NC)"
	@echo "  make analytics-start    - Start the analytics service"
	@echo "  make analytics-stop     - Stop the analytics service"
	@echo "  make analytics-restart  - Restart the analytics service"
	@echo "  make analytics-status   - Show analytics service status"
	@echo "  make analytics-enable   - Enable analytics service to start on boot"
	@echo "  make analytics-disable  - Disable analytics service from starting on boot"
	@echo "  make analytics-health   - Show analytics service health and recent errors"
	@echo ""
	@echo "$(GREEN)Signals Service Management:$(NC)"
	@echo "  make signals-start      - Start the signals service"
	@echo "  make signals-stop       - Stop the signals service"
	@echo "  make signals-restart    - Restart the signals service"
	@echo "  make signals-status     - Show signals service status"
	@echo "  make signals-enable     - Enable signals service to start on boot"
	@echo "  make signals-disable    - Disable signals service from starting on boot"
	@echo "  make signals-health     - Show signals service health and recent errors"
	@echo ""
	@echo "$(GREEN)All Services (bulk — all 4 at once):$(NC)"
	@echo "  make services-start     - Start all (ingestion → analytics → signals → api)"
	@echo "  make services-stop      - Stop all (api → signals → analytics → ingestion)"
	@echo "  make services-restart   - Restart one at a time, health-checking each (halts if one fails)"
	@echo "  make services-restart STOP_ALL_FIRST=1"
	@echo "                            - Stop all, then start all, then services-health"
	@echo "  make services-status    - One-line active/inactive status for all 4"
	@echo "  make services-health    - Full health check for all 4 + color-coded summary"
	@echo "  make services-check [SINCE=\"1 hour ago\"] [LEVEL=errors|warnings|both]"
	@echo "                            - Scan all 4 logs since a past time (exit 1 if errors)"
	@echo ""
	@echo "$(GREEN)API Server:$(NC)"
	@echo "  make api-dev             - Run API in development mode (hot reload)"
	@echo "  make api-prod            - Run API in production mode (4 workers)"
	@echo "  make api-start           - Start API systemd service"
	@echo "  make api-stop            - Stop API systemd service"
	@echo "  make api-restart         - Restart API systemd service"
	@echo "  make api-status          - Check API service status"
	@echo "  make api-enable          - Enable API service to start on boot"
	@echo "  make api-disable         - Disable API service from starting on boot"
	@echo "  make api-health          - Show API service health and recent errors"
	@echo "  make api-test            - Test API endpoints (V=2 for the /api/v2 surface)"
	@echo "  make calendar-check      - Verify the NYSE calendar has runway (MONTHS=N)"
	@echo "  make api-install-service - Install API as systemd service"
	@echo "  make api-keys-create USER=<id> NAME=<label> - Issue a per-user API key"
	@echo "  make api-keys-list [USER=<id>] [ACTIVE=yes] - List per-user API keys"
	@echo "  make api-keys-revoke ID=<n>    - Revoke a per-user API key"
	@echo "  make api-caller-report [IP=<ip>] [USER=<id>] - Which key is a caller using?"
	@echo "  make db-maintain-install - Install daily DB maintenance timer (prune + vacuum)"
	@echo "  make normalizer-cache-install - Install nightly normalizer-refresh timer (04:30 ET)"
	@echo "  make normalizer-cache-status  - Show normalizer-refresh timer status + recent log"
	@echo "  make normalizer-cache-healthcheck - Flag stale cache rows (exit 1 = stale, for monitoring)"
	@echo "  make max-pain-refresh-install - Install daily max-pain snapshot refresh timer (05:00 ET)"
	@echo "  make max-pain-refresh-status  - Show max-pain refresh timer status + recent log"
	@echo "  make daily-atm-iv-backfill-install - Install pre-open daily_atm_iv backfill timer (06:00 ET)"
	@echo "  make daily-spread-stats-backfill   - Seed the Spread Monitor's daily quoted-width history from option_chains (SPREAD_STATS_SYMBOLS=, SPREAD_STATS_DAYS=)"
	@echo "  make spread-surface-backfill       - Seed the Spread Surface's time-of-day/strike history from option_chains (SURFACE_SYMBOLS=, SURFACE_DAYS=)"
	@echo "  make daily-atm-iv-backfill-status  - Show daily_atm_iv backfill timer status + recent log"
	@echo "  make system-monitor-install   - Install per-minute system-monitor timer (CPU/mem/disk/errs/cycle)"
	@echo "  make system-monitor-show      - Print latest hourly + daily aggregates"
	@echo "  make system-monitor-status    - Show system-monitor timer status + recent log"
	@echo "  make gamma-flip-carry-install - Install gamma-flip carry timer (hourly in-session + post-close)"
	@echo "  make gamma-flip-carry-status  - Show gamma-flip carry timer status + recent log"
	@echo "  make gamma-flip-carry-healthcheck - Flag sessions whose gamma flip was carried over missing rows"
	@echo "  make gamma-flip-resolution-healthcheck - Report how long the gamma flip was left unpublished"
	@echo "  make gamma-flip-blackout-forensics - Say WHY the gamma flip was left unpublished (retention-exempt rows)"
	@echo "  make gamma-flip-gate-replay - Replay a blank flip cycle and name the gate that rejected it"
	@echo "  make wall-stability-report - Replay recent sessions' Call/Put Walls: old argmax vs live vs new rule"
	@echo "  make gamma-flip-resolution-install - Install gamma-flip resolution timer (hourly in-session + post-close)"
	@echo "  make gamma-flip-resolution-status - Show gamma-flip resolution timer status + recent log"
	@echo "  make gamma-flip-dark-digest - Which symbols are dark right now and since when"
	@echo "  make gamma-flip-digest-install - Install the weekly dark-flip digest timer"
	@echo "  make alert-template-install   - Install zerogex-alert@.service + sample env (slack/sns/pagerduty/webhook)"
	@echo "  make alert-template-test      - Fire a synthetic alert through the template"
	@echo ""
	@echo "$(GREEN)Logs (all services):$(NC)"
	@echo "  make {service}-logs             - Show live logs (Ctrl+C to exit)"
	@echo "  make {service}-logs-tail        - Show last 100 log lines"
	@echo "  make {service}-logs-errors      - Show recent errors"
	@echo "  (service = ingestion | analytics | signals | api)"
	@echo "  make logs-grep PATTERN=\"text\" - Search all service logs for pattern"
	@echo "  make logs-clear                 - Clear journals + system/nginx/etc. logs (rotated + gzipped)"
	@echo "  make disk-clean                 - Reclaim disk: apt/snap caches + .mypy_cache/htmlcov (runs nightly w/ logs-clear)"
	@echo ""
	@echo "$(GREEN)Run Components:$(NC)"
	@echo "  make run-auth           - Test TradeStation authentication"
	@echo "  make run-client         - Test TradeStation API client"
	@echo "    TEST=<all|quote|bars|stream-bars|options|search|market-hours|depth>"
	@echo "    SYMBOL=<sym>  BARS_BACK=<n>  INTERVAL=<n>  UNIT=<Minute|Daily|Weekly|Monthly>"
	@echo "    QUERY=<str>   DEBUG=1        TEST_HISTORICAL=1"
	@echo "  make alias-check        - Resolve aliases to TradeStation symbols"
	@echo "    ALIAS=<name> ALIASES=\"A=$$A.B,C=$$C.D\" INPUT=\"SPY,<alias>\""
	@echo "  make run-ingest-alias   - Run ingestion with alias-aware underlyings"
	@echo "    INPUT=\"SPY,SPX\" ALIASES=\"SPX=$$$$SPX.X\" (or ALIAS+TICKER)"
	@echo "  make run-stream         - Test real-time streaming"
	@echo "  make run-ingest         - Run main ingestion engine"
	@echo "  make run-analytics      - Run analytics engine"
	@echo "  make run-analytics-once - Run analytics once (testing)"
	@echo "  make run-greeks         - Test Greeks calculator"
	@echo "  make run-iv             - Test IV calculator"
	@echo "  make run-config         - Show current configuration"
	@echo "  make validate-ingest-universe SYMBOL=SPX [EXPECT_MONTHLY=1] [MAX_STALE_SECONDS=600] [JSON=1]"
	@echo "                          - Per-expiration ingestion health (root prefix split)"
	@echo ""
	@echo "$(GREEN)Quick Stats:$(NC)"
	@echo "  make stats              - Show overall data statistics"
	@echo "  make latest             - Show latest data from all tables"
	@echo "  make today              - Show today's data summary"
	@echo ""
	@echo "$(GREEN)Underlying Quotes:$(NC)"
	@echo "  make underlying         - Last 10 underlying bars"
	@echo "  make underlying-live    - Live latest underlying row (1s refresh, overwrite)"
	@echo "  make underlying-live-raw - Live latest underlying row (raw values, 1s refresh)"
	@echo "  make underlying-today   - Today's underlying bars"
	@echo "  make underlying-volume  - Volume analysis for today"
	@echo ""
	@echo "$(GREEN)Option Chains:$(NC)"
	@echo "  make options            - Last 10 option quotes"
	@echo "  make options-latest     - Latest option quotes"
	@echo "  make options-today      - Today's option activity"
	@echo "  make options-strikes    - Active strikes summary"
	@echo "  make options-raw        - Raw option data"
	@echo "  make options-fields     - Check field population"
	@echo ""
	@echo "$(GREEN)Greeks & Analytics:$(NC)"
	@echo "  make greeks             - Latest Greeks by strike"
	@echo "  make greeks-summary     - Greeks summary statistics"
	@echo "  make gex-summary        - Latest GEX summary"
	@echo "  make gex-strikes        - GEX by strike (top 20)"
	@echo "  make gex-preview        - Preview GEX calculation data"
	@echo ""
	@echo "$(GREEN)Real-Time Flow Analysis:$(NC)"
	@echo "  make flow-by-contract     - Unified 5-min flow by (type, strike, expiration)"
	@echo "    (override underlying: FLOW_SYMBOL=QQQ)"
	@echo "  make flow-smart-money     - Unusual activity detection"
	@echo "  make flow-buying-pressure - Underlying buying/selling pressure"
	@echo "  make flow-live            - Combined real-time flow dashboard"
	@echo "  make flow-reset-session-facts - Delete one ET session from flow_contract_facts"
	@echo "  make flow-rebuild-session - Reset one ET session, restart API, trigger flow refresh"
	@echo "    (override: FLOW_SYMBOL=SPX FLOW_REBUILD_DATE=2026-04-10 FLOW_REBUILD_START_ET=09:30 FLOW_REBUILD_END_ET=16:15)"
	@echo "  make flow-rebuild-session-full - Wipe whole ET date + restart + trigger + wait 60s"
	@echo "    (use when flow-rebuild-session leaves a morning gap — e.g. when a 90-min backstop poll between reset and restart pins last_fact_ts to a recent row)"
	@echo ""
	@echo "$(GREEN)Technicals Support:$(NC)"
	@echo "  make vwap               - VWAP deviation tracker"
	@echo "  make orb                - Opening range breakout status"
	@echo "  make hedge-pressure     - Dealer hedging pressure"
	@echo "  make volume-spikes      - Unusual volume detection"
	@echo "  make divergence         - Momentum divergence signals"
	@echo "  make technicals         - Combined technicals dashboard"
	@echo ""
	@echo "$(GREEN)Max Pain:$(NC)"
	@echo "  make max-pain-current      - Max-pain snapshot"
	@echo "  make max-pain-expirations  - All expirations from latest snapshot"
	@echo "  make max-pain-strikes      - Detailed strike breakdown for nearest expiration"
	@echo ""
	@echo "$(GREEN)Signals:$(NC)"
	@echo "  make signals                  - Latest consolidated signal snapshot"
	@echo "  make signals-detail           - Full consolidated signal detail"
	@echo "  make signals-raw              - Raw latest rows from consolidated_trade_signals"
	@echo "  make signals-components       - Consolidated component-group breakdown"
	@echo "  make signals-exhaustion       - Latest ZeroGEX Exhaustion from consolidated payload"
	@echo "  make signals-history          - Managed trade history with outcomes + P&L"
	@echo "  make signals-wipe-open        - Delete all OPEN signal trades (with confirmation)"
	@echo "  make signals-wipe-all         - Delete ALL signal trades (with confirmation)"
	@echo "  make signals-fresh-start      - Clear historical signal-trade state for a fresh run"
	@echo "  make signals-trades           - Latest managed trades from signal_engine_trade_ideas"
	@echo "  make signals-trades-raw       - Raw managed-trade rows from signal_engine_trade_ideas"
	@echo "  make signals-all-symbols      - Latest consolidated signal for every tracked symbol"
	@echo "  make signals-accuracy         - Consolidated win rate by timeframe + strength (last 30 days)"
	@echo "  make signals-accuracy-daily   - Daily consolidated accuracy (last 14 days)"
	@echo "  make signals-accuracy-all     - Full consolidated accuracy table"
	@echo "  make vol-signals              - Latest volatility-expansion signal"
	@echo "  make vol-signals-components   - Vol-expansion component breakdown"
	@echo "  make api-test-vol-signals     - Test /api/signals/advanced/vol-expansion endpoint"
	@echo "  make signals-logs             - Watch Signals service logs live"
	@echo "  make signals-logs-tail        - Last 100 Signals log lines"
	@echo "  make signals-logs-errors      - Show recent Signals service errors"
	@echo "  make signals-logs-cycles      - Show each completed signal engine cycle"
	@echo "  make api-test-signals         - Test trade/history/position endpoints"
	@echo "  make api-test-signals-summary - One-liner trade status + history summary"
	@echo ""
	@echo "$(GREEN)Data Quality:$(NC)"
	@echo "  make gaps               - Check for data gaps"
	@echo "  make gaps-today         - Today's data gaps"
	@echo "  make quality            - Data quality report"
	@echo ""
	@echo "$(GREEN)Data Management:$(NC)"
	@echo "  make clear-data         - Clear all data (with confirmation)"
	@echo "  make clear-options      - Clear only option chains"
	@echo "  make clear-underlying   - Clear only underlying quotes"
	@echo ""
	@echo "$(GREEN)Database Schema:$(NC)"
	@echo "  make symbol-add        - Upsert one row into required symbols table"
	@echo "    SYMBOL=<sym> NAME=<name> ASSET_TYPE=<EQUITY|INDEX|ETF> IS_ACTIVE=<true|false>"
	@echo "  make pull               - git pull --ff-only + schema-apply (use after updating)"
	@echo "  make schema-apply       - Apply/update setup/database/schema.sql (lock waits capped: SCHEMA_LOCK_TIMEOUT=5s)"
	@echo "  make schema-verify      - Verify schema components exist"
	@echo "  make schema-backup      - Backup current schema to file"
	@echo ""
	@echo "$(GREEN)Cutover Rehearsal (shadow database):$(NC)"
	@echo "  make shadow-pgpass      - One-time: copy the ~/.pgpass line onto $(SHADOW_DB)"
	@echo "  make shadow-create      - Create $(SHADOW_DB) and apply the schema to it"
	@echo "  make shadow-run         - Run ingestion into it on SHADOW_PROVIDER (Ctrl-C to stop)"
	@echo "  make shadow-status      - Is it running? log size, initialized count, errors"
	@echo "  make shadow-log         - Follow today's rehearsal log"
	@echo "  make shadow-compare     - Production vs rehearsal coverage for today's ET session"
	@echo "  make shadow-psql        - Interactive psql against the rehearsal database"
	@echo "  make shadow-drop        - Drop it (dry run; pass CONFIRM=yes)"
	@echo ""
	@echo "$(GREEN)DB Table Tail:$(NC)"
	@echo "  make symbols-list                 - Last 20 rows from symbols"
	@echo "  make db-tail-underlying-quotes    - Last 20 rows from underlying_quotes"
	@echo "  make db-tail-option-chains        - Last 20 rows from option_chains"
	@echo "  make db-tail-gex-summary          - Last 20 rows from gex_summary"
	@echo "  make db-tail-gex-by-strike        - Last 20 rows from gex_by_strike"
	@echo "  make db-tail-flow-by-contract     - Last 20 rows from flow_by_contract"
	@echo "  make db-tail-flow-smart-money     - Last 20 rows from flow_smart_money"
	@echo "  make db-tail-trade-signals        - Last 20 rows from trade_signals"
	@echo "  make db-tail-signals-accuracy      - Last 20 rows from signal_accuracy"
	@echo "  make db-tail-position-optimizer-signals - Last 20 rows from position_optimizer_signals"
	@echo "  make db-tail-position-optimizer-accuracy - Last 20 rows from position_optimizer_accuracy"
	@echo "  make db-tail-vix-bars             - Last 20 rows from vix_bars"
	@echo "  make db-tail-api-calls            - Last 50 rows from tradestation_api_calls"
	@echo "  make db-diagnostics               - DB diagnostics (sessions, locks, waits, slow queries)"
	@echo "  make flow-explain                 - EXPLAIN ANALYZE flow_by_contract queries (FLOW_SYMBOL=SPY)"
	@echo "  make replay-frames-explain        - EXPLAIN ANALYZE the /api/replay/range frames read (SYMBOL=NDX DATE=YYYY-MM-DD)"
	@echo "  make pin-strike-explain           - Why a Pin Strike scored as it did: full candidate table (SYMBOL=NDX AT=\"YYYY-MM-DD HH:MM\")"
	@echo "  make flow-index-prune             - Drop idx_flow_by_contract_symbol_ts_strike (CONFIRM=yes)"
	@echo "  make flow-series-drop-covering-index - DISABLED (index retained; see target)"
	@echo ""
	@echo "$(GREEN)Maintenance:$(NC)"
	@echo "  make vacuum             - Vacuum analyze all tables"
	@echo "  make db-maintain        - Full maintenance: prune old data, vacuum full, reindex"
	@echo "  make db-prune           - Delete data older than DATA_RETENTION_DAYS (default 90)"
	@echo "  make db-size            - Show table sizes"
	@echo "  make refresh-views      - Refresh materialized views"
	@echo "  make db-prune-legacy    - Drop obsolete legacy refresh/materialized-view artifacts"
	@echo "  make db-symbols-audit   - Read-only audit of malformed symbols rows (cascade preview)"
	@echo "  make db-symbols-cleanup - Delete malformed symbols rows (CONFIRM=yes; INCLUDE_DATA=yes to cascade)"
	@echo ""
	@echo "$(GREEN)Feed Diagnostics:$(NC)"
	@echo "  make futures-forensics  - Was the ES/NQ chart actually late? (SYMBOL=NDX DATE=... OPEN=08:00)"
	@echo "  make futures-feed-logs  - Futures ingester journal around that window (same args)"
	@echo "  make futures-roll-check - Which contract month the feed is on; finds roll splices"
	@echo "  make futures-carry-check- Is the ES/NQ carry fallback configured right?"
	@echo ""
	@echo "$(GREEN)Liquidity / Spreads:$(NC)"
	@echo "  make spread-report      - Have index put spreads widened lately? (SYMBOLS=SPX,NDX DAYS=60 SKIP_TODAY=yes)"
	@echo "  make spread-snapshot-audit - Is the daily spread rollup a measurement or a coin flip? (SYMBOLS=SPX,NDX CUT=2026-09-10)"
	@echo "  make daily-zero-bid-repair - Rewrite stored no-bid shares as session means (CONFIRM=yes to apply)"
	@echo ""
	@echo "$(GREEN)Interactive:$(NC)"
	@echo "  make psql             - Open PostgreSQL shell"
	@echo "  make query SQL=\"...\"  - Run custom query"
	@echo ""
	@echo "$(GREEN)Quality / CI:$(NC)"
	@echo "  make test               - Run pytest with coverage"
	@echo "  make test-fast          - Run pytest without coverage (faster)"
	@echo "  make lint               - Run flake8 on src + tests"
	@echo "  make fmt                - Run black on src + tests (writes changes)"
	@echo "  make fmt-check          - Run black --check (no writes; CI-style)"
	@echo "  make type-check         - Run mypy on src"
	@echo "  make ci                 - fmt-check + lint + type-check + test"
	@echo "  make install-dev        - Install package + dev extras into active env"


# =============================================================================
# Quality / CI
# =============================================================================
# Use the venv Python if it exists; otherwise fall back to the active interpreter.
PY ?= $(shell test -x venv/bin/python && echo venv/bin/python || command -v python3 || echo python)

.PHONY: install-dev
install-dev: ## Install package + dev/metrics/greeks/api extras into the active env
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e ".[dev,metrics,greeks,api]"

.PHONY: test
test: ## Run pytest with coverage (per pyproject addopts); integration excluded (see flow-series-parity)
	$(PY) -m pytest -m "not integration"

.PHONY: test-fast
test-fast: ## Run pytest without coverage (faster local iteration); integration excluded
	$(PY) -m pytest --no-cov -q -m "not integration"

.PHONY: lint
lint: ## Run flake8 on src + tests
	$(PY) -m flake8 src tests

.PHONY: fmt
fmt: ## Run black on src + tests (writes changes)
	$(PY) -m black src tests

.PHONY: fmt-check
fmt-check: ## Run black --check on src + tests (CI-style; no writes)
	$(PY) -m black --check src tests

.PHONY: type-check
type-check: ## Run mypy on src
	$(PY) -m mypy src

# =============================================================================
# =============================================================================
# Trade Bias / MSI calibration sweeps (read-only; run against the live DB)
# Horizons use assigned vars so commas survive $(or): TB_HORIZONS / TB_MSI_HORIZONS
# =============================================================================
TB_HORIZONS ?= 15,30,60
TB_MSI_HORIZONS ?= 30,60

.PHONY: trade-bias-direction
trade-bias-direction: ## Trade Bias signed-direction hit-rate by confidence bucket. Vars: SYMBOL=SPY TENOR=swing DAYS=30 TB_HORIZONS=15,30,60
	$(PY) -m src.backtesting.trade_bias_direction_sweep --symbol $(or $(SYMBOL),SPY) --tenor $(or $(TENOR),swing) --days $(or $(DAYS),30) --horizons $(TB_HORIZONS)

.PHONY: trade-bias-override
trade-bias-override: ## Trade Bias override-threshold sweep. Vars: SYMBOL=SPY TENOR=swing DAYS=30 TB_HORIZONS=15,30,60
	$(PY) -m src.backtesting.trade_bias_override_sweep --symbol $(or $(SYMBOL),SPY) --tenor $(or $(TENOR),swing) --days $(or $(DAYS),30) --horizons $(TB_HORIZONS)

.PHONY: msi-regime
msi-regime: ## MSI regime-validity sweep (continuation vs reversal by MSI band). Vars: SYMBOL=SPY DAYS=30 TB_MSI_HORIZONS=30,60
	$(PY) -m src.backtesting.msi_regime_sweep --symbol $(or $(SYMBOL),SPY) --tenor $(or $(TENOR),swing) --days $(or $(DAYS),30) --horizons $(TB_MSI_HORIZONS)

.PHONY: trade-bias-report
trade-bias-report: ## All Trade Bias + MSI sweeps across SPY/SPX/QQQ over a longer window. Vars: SYMBOLS="SPY SPX QQQ" DAYS=90
	@for sym in $(or $(SYMBOLS),SPY SPX QQQ); do echo ""; echo "===== $$sym (last $(or $(DAYS),90)d) ====="; $(PY) -m src.backtesting.trade_bias_direction_sweep --symbol $$sym --tenor swing --days $(or $(DAYS),90) --horizons $(TB_HORIZONS); $(PY) -m src.backtesting.trade_bias_direction_sweep --symbol $$sym --tenor intraday --days $(or $(DAYS),90) --horizons $(TB_HORIZONS); $(PY) -m src.backtesting.trade_bias_override_sweep --symbol $$sym --tenor swing --days $(or $(DAYS),90) --horizons $(TB_HORIZONS); $(PY) -m src.backtesting.msi_regime_sweep --symbol $$sym --days $(or $(DAYS),90) --horizons $(TB_MSI_HORIZONS); done

# TradeWorkz thesis backtests (run against the live/analytics DB)
# =============================================================================
.PHONY: tw-magnet-backtest
tw-magnet-backtest: ## Backtest the PutWallMagnetReversal thesis. Vars: SYMBOLS="SPY QQQ" DAYS=60 MINPCTILE=90
	$(PY) -m src.tools.put_wall_magnet_backtest \
		--symbols $(or $(SYMBOLS),SPY QQQ IWM) \
		--days $(or $(DAYS),60) \
		--min-pctile $(or $(MINPCTILE),90)

# =============================================================================
# Market-Maker Attributed GEX — RESEARCH ONLY (research/mm_attributed_gex/).
# Reads the production DB read-only; writes nothing to any production table and
# changes no production metric.  See docs/design/market-maker-attributed-gex.md.
# Requires Cboe C1 Open-Close files; MMGEX_FILES points at them.
# =============================================================================
MMGEX_PROFILE ?= research_output/cboe_profile.json
MMGEX_OUT     ?= research_output

# =============================================================================
# Opening-range extension x gamma confluence (research/or_gamma_confluence)
# =============================================================================
# Research only: read-only against production, outputs to files, changes no
# production behaviour. Methodology in
# docs/design/or-extension-gamma-confluence.md.
#
# Run orgc-coverage FIRST. gex_summary and underlying_quotes are
# retention-exempt but gex_by_strike (the only source of ranked GEX levels) is
# pruned, so the two arms of the study have different windows -- and coverage
# also checks whether created_at is a usable publish clock or has been made
# fiction by backfilling.
ORGC_OUT     ?= research_output
ORGC_SYMBOLS ?= SPY QQQ SPX NDX ES NQ
ORGC_EVENTS  ?= $(ORGC_OUT)/orgc_events.jsonl

.PHONY: orgc-selftest
orgc-selftest: ## OR-gamma: synthetic end-to-end plumbing check (NOT a research result)
	$(PY) -m research.or_gamma_confluence.cli selftest

.PHONY: orgc-coverage
orgc-coverage: ## OR-gamma: how much history exists per symbol/table + is created_at a usable publish clock. Read-only. Vars: ORGC_SYMBOLS
	$(PY) -m research.or_gamma_confluence.cli coverage $(ORGC_SYMBOLS) \
		--out $(ORGC_OUT)/orgc_coverage.json

.PHONY: orgc-dataset
orgc-dataset: ## OR-gamma: label OR-extension touch events (read-only). Vars: START=ISO END=ISO ORGC_SYMBOLS [OR_MINUTES=5 GAMMA_LEAD=120 CLOCK=visible]
	$(PY) -m research.or_gamma_confluence.cli build-dataset $(ORGC_SYMBOLS) \
		--start $(START) --end $(END) \
		--out $(ORGC_EVENTS) \
		$(if $(OR_MINUTES),--or-minutes $(OR_MINUTES)) \
		$(if $(GAMMA_LEAD),--gamma-lead $(GAMMA_LEAD)) \
		$(if $(CLOCK),--clock $(CLOCK)) \
		$(if $(EXTENSION_STEP),--extension-step $(EXTENSION_STEP)) \
		$(if $(filter yes,$(NO_GEX_RANKS)),--no-gex-ranks)

.PHONY: orgc-analyze
orgc-analyze: ## OR-gamma: cohorts, sensitivity grids, chronological out-of-sample. Vars: ORGC_EVENTS [CONFLUENCE_DISTANCE=10 TREND_FILTER=ema_slope]
	$(PY) -m research.or_gamma_confluence.cli analyze $(ORGC_EVENTS) \
		--out $(ORGC_OUT)/orgc_report.md \
		--json-out $(ORGC_OUT)/orgc_summary.json \
		--csv-out $(ORGC_OUT)/orgc_events.csv \
		$(if $(CONFLUENCE_DISTANCE),--confluence-distance $(CONFLUENCE_DISTANCE)) \
		$(if $(TREND_FILTER),--trend-filter $(TREND_FILTER))

.PHONY: orgc-sweep
orgc-sweep: ## OR-gamma: ladder-geometry sweep, 9 cells (OR 5/15/30 x step .25/.5/1). One REBUILD per cell. Vars: START=ISO END=ISO [FAST=yes skips gex_by_strike]
	$(PY) -m research.or_gamma_confluence.cli sweep $(ORGC_SYMBOLS) \
		--start $(START) --end $(END) \
		--outdir $(ORGC_OUT)/orgc_sweep \
		$(if $(filter yes,$(FAST)),--no-gex-ranks)

.PHONY: orgc-sweep-lead
orgc-sweep-lead: ## OR-gamma: gamma lead-time sweep, 5 cells (0/30/60/120/180s). Also a rebuild per cell -- the lead selects a different snapshot per touch. Vars: START=ISO END=ISO
	$(PY) -m research.or_gamma_confluence.cli sweep $(ORGC_SYMBOLS) \
		--start $(START) --end $(END) \
		--outdir $(ORGC_OUT)/orgc_sweep_lead \
		--or-minutes-grid 5 --step-grid 0.5 \
		--lead-grid 0 30 60 120 180

# The 60-minute follow-up (docs/design/or-extension-gamma-confluence-60min-findings.md).
# Window defaults are the ones that doc describes; override to extend them.
# FRESH_FROM is the first session after the September study's window, so H2 is
# also tested on data it was not named on.
ORGC_OR60_OUT ?= $(ORGC_OUT)/orgc_or60

.PHONY: orgc-or60
orgc-or60: ## OR-gamma: 60-min follow-up. Coverage, then OR 5/30/60 at 0.5R on ONE window in one DB pass, then comparison.md with the pre-registered verdicts. Read-only, ~20 min. Vars: [START=2026-06-29 END=2026-10-16 FRESH_FROM=2026-09-08 FAST=yes]
	$(PY) -m research.or_gamma_confluence.cli coverage $(ORGC_SYMBOLS) --or-minutes 60 \
		--fresh-from $(or $(FRESH_FROM),2026-09-08) \
		--out $(ORGC_OR60_OUT)/coverage.json
	$(PY) -m research.or_gamma_confluence.cli compare-or $(ORGC_SYMBOLS) \
		--start $(or $(START),2026-06-29) --end $(or $(END),2026-10-16) \
		--or-minutes-grid 5 30 60 \
		--outdir $(ORGC_OR60_OUT) \
		--fresh-from $(or $(FRESH_FROM),2026-09-08) \
		--coverage $(ORGC_OR60_OUT)/coverage.json \
		$(if $(filter yes,$(FAST)),--no-gex-ranks)

.PHONY: orgc-test
orgc-test: ## OR-gamma: run just this study's test suite
	$(PY) -m pytest tests/test_or_gamma_confluence.py tests/test_or_gamma_confluence_or_guards.py \
		tests/test_or_gamma_confluence_60min.py -q -o "addopts="

.PHONY: mmgex-pipeline-check
mmgex-pipeline-check: ## MM-GEX: synthetic end-to-end plumbing check (NOT a research result)
	$(PY) -m research.mm_attributed_gex.cli pipeline-check

.PHONY: mmgex-sample
mmgex-sample: ## MM-GEX: write SYNTHETIC Open-Close files to rehearse the workflow (not data)
	$(PY) -m research.mm_attributed_gex.cli make-sample --out $(MMGEX_OUT)/sample

.PHONY: mmgex-sample-anchored
mmgex-sample-anchored: ## MM-GEX: SYNTHETIC flow over REAL contracts, so dataset+backtest can be rehearsed too
	$(PY) -m research.mm_attributed_gex.cli make-sample --out $(MMGEX_OUT)/sample --anchor-to-db --symbol $(or $(SYMBOL),SPX)

.PHONY: mmgex-inspect
mmgex-inspect: ## MM-GEX: propose a column mapping from a real Cboe file. Vars: MMGEX_FILE=path
	$(PY) -m research.mm_attributed_gex.cli inspect-cboe $(MMGEX_FILE) --save $(MMGEX_PROFILE)

.PHONY: mmgex-confirm
mmgex-confirm: ## MM-GEX: show a proposed column mapping; add REVIEWED=yes to confirm it
	$(PY) -m research.mm_attributed_gex.cli confirm-profile $(MMGEX_PROFILE) $(if $(filter yes,$(REVIEWED)),--reviewed,)

.PHONY: mmgex-check-load
mmgex-check-load: ## MM-GEX: parse files and report what came through. Vars: MMGEX_FILES=path MMGEX_PROFILE=path
	$(PY) -m research.mm_attributed_gex.cli check-load $(MMGEX_FILES) --profile $(MMGEX_PROFILE)

.PHONY: mmgex-reconstruct
mmgex-reconstruct: ## MM-GEX: build MM inventory + reconciliation report. Vars: MMGEX_FILES=path
	$(PY) -m research.mm_attributed_gex.cli reconstruct $(MMGEX_FILES) --profile $(MMGEX_PROFILE) --out $(MMGEX_OUT)/mm_inventory.json

.PHONY: mmgex-dataset
mmgex-dataset: ## MM-GEX: build the side-by-side dataset. Vars: MMGEX_FILES=path START=ISO END=ISO
	$(PY) -m research.mm_attributed_gex.cli build-dataset $(MMGEX_FILES) \
		--profile $(MMGEX_PROFILE) \
		--start $(START) --end $(END) \
		--out $(MMGEX_OUT)/mm_dataset.jsonl

.PHONY: mmgex-dataset-ab
mmgex-dataset-ab: ## MM-GEX: A-vs-B dataset from ZeroGEX's own tape, no Cboe files needed. Vars: START=ISO END=ISO [MMGEX_AGGRESSOR=path]
	$(PY) -m research.mm_attributed_gex.cli build-dataset \
		--start $(START) --end $(END) \
		$(if $(MMGEX_AGGRESSOR),--aggressor $(MMGEX_AGGRESSOR),--aggressor-source option_chains) \
		--out $(MMGEX_OUT)/mm_dataset.jsonl

.PHONY: mmgex-dataset-abc
mmgex-dataset-abc: ## MM-GEX: A / B / C dataset. Vars: MMGEX_FILES=path START=ISO END=ISO [MMGEX_AGGRESSOR=path]
	$(PY) -m research.mm_attributed_gex.cli build-dataset $(MMGEX_FILES) \
		--profile $(MMGEX_PROFILE) \
		--start $(START) --end $(END) \
		$(if $(MMGEX_AGGRESSOR),--aggressor $(MMGEX_AGGRESSOR),--aggressor-source option_chains) \
		--out $(MMGEX_OUT)/mm_dataset.jsonl

.PHONY: mmgex-aggressor
mmgex-aggressor: ## MM-GEX: extract ZeroGEX's aggressor-classified tape (Model B). Vars: START=ISO END=ISO [AGGRESSOR_SOURCE=option_chains|flow_contract_facts]
	$(PY) -m research.mm_attributed_gex.cli build-aggressor \
		--start $(START) --end $(END) \
		--source $(or $(AGGRESSOR_SOURCE),option_chains) \
		--symbol $(or $(SYMBOL),SPX) \
		--out $(MMGEX_OUT)/aggressor_buckets.jsonl

.PHONY: mmgex-attribution
mmgex-attribution: ## MM-GEX: B-vs-C attribution test (aggressor assumption vs exchange-classified MM). Vars: MMGEX_FILES=path [MMGEX_AGGRESSOR=path]
	$(PY) -m research.mm_attributed_gex.cli compare-attribution $(MMGEX_FILES) \
		--profile $(MMGEX_PROFILE) \
		--aggressor $(or $(MMGEX_AGGRESSOR),$(MMGEX_OUT)/aggressor_buckets.jsonl) \
		--out $(MMGEX_OUT)/attribution_report.md

.PHONY: mmgex-backtest
mmgex-backtest: ## MM-GEX: run the experiment battery (two-arm and three-arm) and render the report
	$(PY) -m research.mm_attributed_gex.cli backtest $(MMGEX_OUT)/mm_dataset.jsonl \
		--out $(MMGEX_OUT)/mm_report.md

.PHONY: mmgex-test
mmgex-test: ## MM-GEX: run just the experiment's test suite
	$(PY) -m pytest tests/ -k mm_attributed --no-cov -q

# `ci` mirrors .github/workflows/ci.yml's bar: black --check and pytest are
# BLOCKING; flake8 and mypy are ADVISORY (the workflow marks them
# continue-on-error). The `-` prefix tells make to ignore their exit status so
# a lint/type finding does not fail the suite. Run `make lint` / `make type-check`
# directly for a blocking check of those tools.
.PHONY: ci
ci: fmt-check ## Run the local CI suite — mirrors ci.yml (black + pytest blocking; flake8 + mypy advisory)
	@echo "$(YELLOW)flake8 (advisory — matches ci.yml continue-on-error)$(NC)"
	-$(PY) -m flake8 src tests
	@echo "$(YELLOW)mypy (advisory — matches ci.yml continue-on-error)$(NC)"
	-$(PY) -m mypy src
	$(PY) -m pytest -m "not integration"
	@echo "$(GREEN)✓ CI passed (black + pytest); flake8 + mypy advisory$(NC)"


# =============================================================================
# Platform Deployment
# =============================================================================

.PHONY: deploy
deploy: ## Deploy Options Analytics platform
	@echo "$(GREEN)Deploying ZeroGEX Options Analytics Platform to ~/zerogex-oa...$(NC)"
	@./deploy/deploy.sh

.PHONY: deploy-from
deploy-from: ## Deploy Options Analytics platform from step (use: make deploy-from STEP="<step>")
	@echo "$(GREEN)Deploying ZeroGEX Options Analytics Platform to ~/zerogex-oa starting from step $(STEP)...$(NC)"
	@./deploy/deploy.sh --start-from "$(STEP)"

.PHONY: deploy-validate
deploy-validate: ## Validate Options Analytics platform deployment
	@echo "$(GREEN)Validating Options Analytics platform deployment...$(NC)"
	@./deploy/deploy.sh --start-from "validation"

# =============================================================================
# Service Health Checks (kept inline — shell variable escaping is clearer here)
# =============================================================================

.PHONY: ingestion-health
ingestion-health: ## Check ingestion service health and recent errors
	@echo "$(GREEN)Ingestion Service Health Check$(NC)"
	@echo "===================="
	@echo ""
	@if systemctl is-active --quiet $(INGESTION_SERVICE); then \
		echo "Status: $(GREEN)ACTIVE$(NC)"; \
	else \
		echo "Status: $(RED)INACTIVE$(NC)"; \
	fi
	@echo ""
	@UPTIME=$$(systemctl show $(INGESTION_SERVICE) --property=ActiveEnterTimestamp --value); \
	if [ -n "$$UPTIME" ]; then \
		echo "Started: $$UPTIME"; \
	fi
	@echo ""
	@MEMORY=$$(systemctl show $(INGESTION_SERVICE) --property=MemoryCurrent --value); \
	if [ "$$MEMORY" != "[not set]" ] && [ -n "$$MEMORY" ]; then \
		MEMORY_MB=$$(($$MEMORY / 1024 / 1024)); \
		echo "Memory: $${MEMORY_MB} MB"; \
	fi
	@echo ""
	@echo "Recent Errors (last 10):"
	@echo "------------------------"
	@sudo journalctl -u $(INGESTION_SERVICE) -n 500 --no-pager | grep " - ERROR - " | tail -10 || echo "No recent errors"
	@echo ""
	@echo "Recent Warnings (last 5):"
	@echo "-------------------------"
	@sudo journalctl -u $(INGESTION_SERVICE) -n 500 --no-pager | grep " - WARNING - " | tail -5 || echo "No recent warnings"

.PHONY: analytics-health
analytics-health: ## Check analytics service health and recent errors
	@echo "$(GREEN)Analytics Service Health Check$(NC)"
	@echo "===================="
	@echo ""
	@if systemctl is-active --quiet $(ANALYTICS_SERVICE); then \
		echo "Status: $(GREEN)ACTIVE$(NC)"; \
	else \
		echo "Status: $(RED)INACTIVE$(NC)"; \
	fi
	@echo ""
	@UPTIME=$$(systemctl show $(ANALYTICS_SERVICE) --property=ActiveEnterTimestamp --value); \
	if [ -n "$$UPTIME" ]; then \
		echo "Started: $$UPTIME"; \
	fi
	@echo ""
	@MEMORY=$$(systemctl show $(ANALYTICS_SERVICE) --property=MemoryCurrent --value); \
	if [ "$$MEMORY" != "[not set]" ] && [ -n "$$MEMORY" ]; then \
		MEMORY_MB=$$(($$MEMORY / 1024 / 1024)); \
		echo "Memory: $${MEMORY_MB} MB"; \
	fi
	@echo ""
	@echo "Recent Errors (last 10):"
	@echo "------------------------"
	@sudo journalctl -u $(ANALYTICS_SERVICE) -n 500 --no-pager | grep " - ERROR - " | tail -10 || echo "No recent errors"
	@echo ""
	@echo "Recent Warnings (last 5):"
	@echo "-------------------------"
	@sudo journalctl -u $(ANALYTICS_SERVICE) -n 500 --no-pager | grep " - WARNING - " | tail -5 || echo "No recent warnings"


.PHONY: signals-health
signals-health: ## Check signals service health and recent errors
	@echo "$(GREEN)Signals Service Health Check$(NC)"
	@echo "===================="
	@echo ""
	@if systemctl is-active --quiet $(SIGNALS_SERVICE); then 		echo "Status: $(GREEN)ACTIVE$(NC)"; 	else 		echo "Status: $(RED)INACTIVE$(NC)"; 	fi
	@echo ""
	@UPTIME=$$(systemctl show $(SIGNALS_SERVICE) --property=ActiveEnterTimestamp --value); 	if [ -n "$$UPTIME" ]; then 		echo "Started: $$UPTIME"; 	fi
	@echo ""
	@MEMORY=$$(systemctl show $(SIGNALS_SERVICE) --property=MemoryCurrent --value); 	if [ "$$MEMORY" != "[not set]" ] && [ -n "$$MEMORY" ]; then 		MEMORY_MB=$$(($$MEMORY / 1024 / 1024)); 		echo "Memory: $${MEMORY_MB} MB"; 	fi
	@echo ""
	@echo "Recent Errors (last 10):"
	@echo "------------------------"
	@sudo journalctl -u $(SIGNALS_SERVICE) -n 500 --no-pager | grep " - ERROR - " | tail -10 || echo "No recent errors"
	@echo ""
	@echo "Recent Warnings (last 5):"
	@echo "-------------------------"
	@sudo journalctl -u $(SIGNALS_SERVICE) -n 500 --no-pager | grep " - WARNING - " | tail -5 || echo "No recent warnings"

.PHONY: api-health
api-health: ## Check API service health and recent errors
	@echo "$(GREEN)API Service Health Check$(NC)"
	@echo "===================="
	@echo ""
	@if systemctl is-active --quiet $(API_SERVICE); then \
		echo "Status: $(GREEN)ACTIVE$(NC)"; \
	else \
		echo "Status: $(RED)INACTIVE$(NC)"; \
	fi
	@echo ""
	@UPTIME=$$(systemctl show $(API_SERVICE) --property=ActiveEnterTimestamp --value); \
	if [ -n "$$UPTIME" ]; then \
		echo "Started: $$UPTIME"; \
	fi
	@echo ""
	@MEMORY=$$(systemctl show $(API_SERVICE) --property=MemoryCurrent --value); \
	if [ "$$MEMORY" != "[not set]" ] && [ -n "$$MEMORY" ]; then \
		MEMORY_MB=$$(($$MEMORY / 1024 / 1024)); \
		echo "Memory: $${MEMORY_MB} MB"; \
	fi
	@echo ""
	@echo "Recent Errors (last 10):"
	@echo "------------------------"
	@sudo journalctl -u $(API_SERVICE) -n 500 --no-pager | grep " - ERROR - " | tail -10 || echo "No recent errors"
	@echo ""
	@echo "Recent Warnings (last 5):"
	@echo "-------------------------"
	@sudo journalctl -u $(API_SERVICE) -n 500 --no-pager | grep " - WARNING - " | tail -5 || echo "No recent warnings"

# =============================================================================
# All-Service (bulk) Management — operate on all 4 services at once
# =============================================================================
# Order matters: data flows ingestion → analytics → signals → api, so start
# in that order and stop in reverse (same ordering as db-maintain-managed).

.PHONY: services-start
services-start: ## Start all 4 services (ingestion → analytics → signals → api)
	@echo "$(GREEN)=== Starting all services ===$(NC)"
	@for svc in $(SERVICES_START_ORDER); do \
		echo "$(GREEN)→ Starting $$svc...$(NC)"; \
		sudo systemctl start $$svc; \
	done
	@sleep 2
	@$(MAKE) --no-print-directory services-status

.PHONY: services-stop
services-stop: ## Stop all 4 services (api → signals → analytics → ingestion)
	@echo "$(YELLOW)=== Stopping all services ===$(NC)"
	@for svc in $(SERVICES_STOP_ORDER); do \
		echo "$(YELLOW)→ Stopping $$svc...$(NC)"; \
		$(LIVENESS_MUTE_SCRIPT) $$svc $(MUTE) 2>/dev/null || true; \
		sudo systemctl stop $$svc; \
	done
	@echo "$(GREEN)All services stopped$(NC)"

# services-restart has two modes:
#   default           one at a time — each service is stopped, started and
#                     health-checked before the next is touched, so only one
#                     is ever down and a bad deploy halts at the first service
#                     that fails to come back (the rest keep running).
#   STOP_ALL_FIRST=1  stop all four, then start all four (the original
#                     behavior), then one services-health at the end.
# Both end on api-health-assert, the deploy gate.
.PHONY: services-restart
services-restart: ## Restart all 4 services one at a time, health-checking each (STOP_ALL_FIRST=1: stop all, then start all)
	@case "$(STOP_ALL_FIRST)" in \
		""|0|no|false) $(MAKE) --no-print-directory services-restart-one-by-one;; \
		1|yes|true)    $(MAKE) --no-print-directory services-restart-stop-all-first;; \
		*) echo "$(RED)Invalid STOP_ALL_FIRST='$(STOP_ALL_FIRST)' — use STOP_ALL_FIRST=1, or leave it off for one at a time$(NC)"; exit 2;; \
	esac

.PHONY: services-restart-one-by-one
services-restart-one-by-one: ## Restart each service in turn (ingestion → analytics → signals → api) and health-check it before the next
	@echo "$(YELLOW)=== Restarting services one at a time ===$(NC)"
	@# The 5s settle gives a service that dies on startup (bad import, missing
	@# column) time to fall over before is-active is trusted. The health target
	@# is <prefix>-health, where the unit is zerogex-oa-<prefix>.
	@for svc in $(SERVICES_START_ORDER); do \
		echo ""; \
		echo "$(YELLOW)→ Stopping $$svc...$(NC)"; \
		$(LIVENESS_MUTE_SCRIPT) $$svc $(MUTE) 2>/dev/null || true; \
		sudo systemctl stop $$svc; \
		echo "$(GREEN)→ Starting $$svc...$(NC)"; \
		sudo systemctl start $$svc; \
		sleep 5; \
		echo ""; \
		$(MAKE) --no-print-directory $${svc#zerogex-oa-}-health; \
		if ! systemctl is-active --quiet $$svc; then \
			echo ""; \
			echo "$(RED)✖ $$svc did not come back up — stopping here. Services after it were NOT restarted.$(NC)"; \
			echo "  Inspect: sudo journalctl -u $$svc -n 50 --no-pager"; \
			exit 1; \
		fi; \
	done
	@echo ""
	@$(MAKE) --no-print-directory services-status
	@$(MAKE) --no-print-directory api-health-assert

.PHONY: services-restart-ingest-analytics
services-restart-ingest-analytics: ## Restart only ingestion then analytics, health-checking each: all a new symbol in INGEST_/ANALYTICS_UNDERLYINGS needs. The API and signals keep serving.
	@if [ -e "$(ENGINES_DISABLED_MARKER)" ]; then \
		echo "$(RED)✖ The engines run on the engine box, not here ($(ENGINES_DISABLED_MARKER)). Run this there.$(NC)"; \
		exit 1; \
	fi
	@$(MAKE) --no-print-directory services-restart-one-by-one \
		SERVICES_START_ORDER="$(INGESTION_SERVICE) $(ANALYTICS_SERVICE)"

.PHONY: service-limits-install
service-limits-install: ## Install one service's unit file from setup/systemd and apply its CPU/memory limits now, no restart. UNIT=ingestion [CONFIRM=yes]
	@test -n "$(UNIT)" || { echo "$(RED)Usage: make service-limits-install UNIT=ingestion [CONFIRM=yes]$(NC)"; exit 2; }
	@$(PY) -m src.tools.unit_limits --unit "$(UNIT)" $(if $(filter yes,$(CONFIRM)),--apply)

.PHONY: services-restart-stop-all-first
services-restart-stop-all-first: ## Stop all 4 services (api → … → ingestion), then start all (ingestion → … → api)
	@echo "$(YELLOW)=== Restarting all services (stop all, then start all) ===$(NC)"
	@for svc in $(SERVICES_STOP_ORDER); do \
		echo "$(YELLOW)→ Stopping $$svc...$(NC)"; \
		$(LIVENESS_MUTE_SCRIPT) $$svc $(MUTE) 2>/dev/null || true; \
		sudo systemctl stop $$svc; \
	done
	@sleep 1
	@for svc in $(SERVICES_START_ORDER); do \
		echo "$(GREEN)→ Starting $$svc...$(NC)"; \
		sudo systemctl start $$svc; \
	done
	@sleep 2
	@$(MAKE) --no-print-directory services-health
	@# Deploy/restart gate: fail loudly if the API did not actually come back
	@# serving. A stop-all→start-all that leaves the API down (the incident
	@# shape) otherwise exits 0 with only a printed "INACTIVE".
	@$(MAKE) --no-print-directory api-health-assert

.PHONY: services-status
services-status: ## One-line active/inactive status for all 4 services
	@echo "$(BLUE)=== Service Status ===$(NC)"
	@for svc in $(SERVICES_START_ORDER); do \
		if systemctl is-active --quiet $$svc; then \
			echo "  $$svc: $(GREEN)ACTIVE$(NC)"; \
		else \
			echo "  $$svc: $(RED)INACTIVE$(NC)"; \
		fi; \
	done

.PHONY: services-health
services-health: ## Full health check (status, uptime, memory, errors, warnings) for all 4 services
	@for svc in $(SERVICES_START_ORDER); do \
		$(MAKE) --no-print-directory $${svc#zerogex-oa-}-health; \
		echo ""; \
	done
	@echo "$(BLUE)=== Health Summary ===$(NC)"
	@echo "  $(GREEN)✔ green$(NC)=healthy  $(YELLOW)✔ yellow$(NC)=warnings  $(ORANGE)✔ orange$(NC)=errors  $(RED)✖ red$(NC)=down"
	@echo "  ------------------------------------------------------------"
	@for svc in $(SERVICES_START_ORDER); do \
		if ! systemctl is-active --quiet $$svc; then \
			printf "  $(RED)✖ %-26s down$(NC)\n" "$$svc"; \
			continue; \
		fi; \
		LOG="$$(sudo journalctl -u $$svc -n 500 --no-pager 2>/dev/null)"; \
		if printf '%s\n' "$$LOG" | grep -q ' - ERROR - '; then \
			printf "  $(ORANGE)✔ %-26s running (has errors)$(NC)\n" "$$svc"; \
		elif printf '%s\n' "$$LOG" | grep -q ' - WARNING - '; then \
			printf "  $(YELLOW)✔ %-26s running (has warnings)$(NC)\n" "$$svc"; \
		else \
			printf "  $(GREEN)✔ %-26s healthy$(NC)\n" "$$svc"; \
		fi; \
	done

.PHONY: services-check
services-check: ## Scan all 4 services for warnings/errors since a time. SINCE="1 hour ago" LEVEL=errors|warnings|both
	@case "$(LEVEL)" in \
		err|error|errors)        want_err=1; want_warn=0; lbl="errors";; \
		warn|warning|warnings)   want_err=0; want_warn=1; lbl="warnings";; \
		both|all)                want_err=1; want_warn=1; lbl="errors + warnings";; \
		*) echo "$(RED)Invalid LEVEL='$(LEVEL)' — use errors | warnings | both$(NC)"; exit 2;; \
	esac; \
	echo "$(BLUE)=== Scanning all services for $$lbl since '$(SINCE)' ===$(NC)"; \
	echo ""; \
	rc=0; \
	for svc in $(SERVICES_START_ORDER); do \
		echo "$(BLUE)--- $$svc ---$(NC)"; \
		LOG="$$(sudo journalctl -u $$svc --since "$(SINCE)" --no-pager 2>/dev/null)"; \
		if [ "$$want_err" -eq 1 ]; then \
			ERR="$$(printf '%s\n' "$$LOG" | grep ' - ERROR - ' || true)"; \
			if [ -n "$$ERR" ]; then \
				EC="$$(printf '%s\n' "$$ERR" | grep -c . || true)"; \
				echo "$(RED)Errors ($$EC):$(NC)"; echo "$$ERR"; rc=1; \
			else \
				echo "$(GREEN)No errors$(NC)"; \
			fi; \
		fi; \
		if [ "$$want_warn" -eq 1 ]; then \
			WARN="$$(printf '%s\n' "$$LOG" | grep ' - WARNING - ' || true)"; \
			if [ -n "$$WARN" ]; then \
				WC="$$(printf '%s\n' "$$WARN" | grep -c . || true)"; \
				echo "$(YELLOW)Warnings ($$WC):$(NC)"; echo "$$WARN"; \
			else \
				echo "$(GREEN)No warnings$(NC)"; \
			fi; \
		fi; \
		echo ""; \
	done; \
	if [ "$$want_err" -eq 1 ]; then \
		if [ $$rc -ne 0 ]; then \
			echo "$(RED)❌ Errors found since '$(SINCE)'$(NC)"; \
		else \
			echo "$(GREEN)✅ No errors since '$(SINCE)'$(NC)"; \
		fi; \
	else \
		echo "$(BLUE)ℹ️  Warning-only scan complete (since '$(SINCE)')$(NC)"; \
	fi; \
	exit $$rc

# =============================================================================
# Cross-Service Log Utilities
# =============================================================================

.PHONY: logs-grep
logs-grep: ## Grep logs for specific pattern (use: make logs-grep PATTERN="Greeks")
	@echo "$(BLUE)=== Searching Ingestion Logs ===$(NC)"
	@sudo journalctl -u $(INGESTION_SERVICE) -n 1000 --no-pager | grep "$(PATTERN)" || echo "No matches in ingestion logs"
	@echo ""
	@echo "$(BLUE)=== Searching Analytics Logs ===$(NC)"
	@sudo journalctl -u $(ANALYTICS_SERVICE) -n 1000 --no-pager | grep "$(PATTERN)" || echo "No matches in analytics logs"

.PHONY: theta-entitlements
theta-entitlements: ## The terminal's data subscription tier and its whole current startup block (LINES=n). NOT the OPRA classification
	@echo "$(BLUE)=== Theta Terminal entitlement flags ===$(NC)"
	@echo "$(YELLOW)This shows your DATA SUBSCRIPTION TIER. It does NOT show the$(NC)"
	@echo "$(YELLOW)OPRA professional/non-professional classification: ThetaData$(NC)"
	@echo "$(YELLOW)confirmed 2026-10-07 that the classification is an account$(NC)"
	@echo "$(YELLOW)attribute held on THEIR side, absent from every data response.$(NC)"
	@echo "$(YELLOW)A PROFESSIONAL on the Subscriptions line is the Pro tier and is$(NC)"
	@echo "$(YELLOW)expected. Nothing here, or anywhere on this box, answers the fee$(NC)"
	@echo "$(YELLOW)question -- see F9.$(NC)"
	@echo ""
	@sudo journalctl -u zerogex-oa-thetaterminal --no-pager \
		| grep -iE "professional|retail|entitle|subscription" \
		|| echo "No entitlement line in the retained journal."
	@echo ""
	@echo "$(BLUE)=== Everything this terminal said on its CURRENT start ===$(NC)"
	@echo "$(YELLOW)Printed whole, not grepped. 2026-10-07: a grep for$(NC)"
	@echo "$(YELLOW)'professional' matched a 'Subscriptions:' line that may be a$(NC)"
	@echo "$(YELLOW)plan tier rather than the user classification, and the$(NC)"
	@echo "$(YELLOW)isProfessional/isRetail pair was never located at all. A$(NC)"
	@echo "$(YELLOW)pattern can only find what you already guessed.$(NC)"
	@echo ""
	@INV=$$(systemctl show -p InvocationID --value zerogex-oa-thetaterminal 2>/dev/null); \
		if [ -n "$$INV" ]; then \
			sudo journalctl _SYSTEMD_INVOCATION_ID=$$INV --no-pager -n $${LINES:-60}; \
		else \
			echo "Unit has no current invocation -- is the terminal running?"; \
		fi
	@echo ""
	@echo "$(YELLOW)This is what the terminal said WHEN IT LAST STARTED. A line dated$(NC)"
	@echo "$(YELLOW)before 2026-10-07 predates ThetaData's claimed correction and says$(NC)"
	@echo "$(YELLOW)nothing about it. To re-read, restart the unit -- which KILLS the$(NC)"
	@echo "$(YELLOW)account's one MDDS session, so never during a comparison run:$(NC)"
	@echo "$(YELLOW)  sudo systemctl restart zerogex-oa-thetaterminal$(NC)"

.PHONY: journal-volume
journal-volume: ## Why journal retention is short: what caps it, and which unit burns it
	@echo "$(BLUE)=== Journal retention ===$(NC)"
	@echo "$(YELLOW)Journal filesystem:$(NC)"; df -h $$([ -d /var/log/journal ] && echo /var/log/journal || echo /var/log) | tail -1
	@echo "$(YELLOW)Configured cap:$(NC)  SystemMaxUse=$(JOURNAL_MAX_USE)  (from $(JOURNAL_DROPIN))"
# journald honours the TIGHTER of SystemMaxUse and SystemKeepFree, and KeepFree
# defaults to 15% of the filesystem. On a volume already fuller than that,
# journald trims no matter what the cap says and raising SystemMaxUse buys
# nothing -- so establish which of the two actually binds before changing either.
#
# WHICH filesystem is the whole question, and this target got it wrong until
# 2026-09-03: it measured `du /var/log/journal` (right) but sized headroom
# against `/` (wrong). /var/log is its own volume -- deploy/steps/015.data_volume
# -- so the numbers reported were the ROOT volume's, on which the journal does
# not sit. That made a 10G volume at 39% read as a 6.8G volume at 86%, and made
# KeepFree look like it was about to bind when it had ~4G of slack. Everything
# below now resolves the journal's own mount first.
	@jdir=$$([ -d /var/log/journal ] && echo /var/log/journal || echo /var/log); \
	avail=$$(df --output=avail -k "$$jdir" | tail -1); \
	size=$$(df --output=size -k "$$jdir" | tail -1); \
	mnt=$$(df --output=target "$$jdir" | tail -1); \
	keep=$$((size * 15 / 100)); \
	used=$$(du -sk /var/log/journal 2>/dev/null | cut -f1); used=$${used:-0}; \
	raw="$(JOURNAL_MAX_USE)"; \
	case "$$raw" in \
	  *G|*g) cap=$$(( $${raw%[Gg]} * 1024 * 1024 )) ;; \
	  *M|*m) cap=$$(( $${raw%[Mm]} * 1024 )) ;; \
	  *K|*k) cap=$$(( $${raw%[Kk]} )) ;; \
	  *)     cap=$$(( raw / 1024 )) ;; \
	esac; \
	echo "$(YELLOW)Journal usage:$(NC)   $$((used / 1024))M of the $$((cap / 1024))M cap"; \
	echo "$(YELLOW)KeepFree floor:$(NC)  ~$$((keep / 1024))M (15% of $$mnt), free now $$((avail / 1024))M"; \
	if [ "$$used" -ge $$((cap * 9 / 10)) ]; then \
	  echo "  $(GREEN)-> SystemMaxUse BINDS: the journal is sitting at its cap.$(NC)"; \
	  echo "  $(GREEN)   Raising it buys proportional history, if the disk has room.$(NC)"; \
	elif [ "$$avail" -lt "$$keep" ]; then \
	  echo "  $(RED)-> KeepFree BINDS: the journal is well under its cap while free space$(NC)"; \
	  echo "  $(RED)   is below the 15% floor, so journald keeps trimming itself.$(NC)"; \
	  echo "  $(RED)   Raising SystemMaxUse does NOTHING here. Free disk, set an explicit$(NC)"; \
	  echo "  $(RED)   SystemKeepFree under 15%, or cut the burn rate shown below.$(NC)"; \
	else \
	  echo "  $(GREEN)-> Neither binds: retention is bounded by the burn rate below and the$(NC)"; \
	  echo "  $(GREEN)   nightly vacuum, not by configuration.$(NC)"; \
	fi
	@echo "$(YELLOW)Oldest entry:$(NC)    $$(journalctl --no-pager -o short-iso 2>/dev/null | head -1 | cut -d' ' -f1-2)"
	@echo ""
	@echo "$(YELLOW)Burn rate over the last hour:$(NC)"
# Bytes AND lines. The two together say which fix applies: many small lines
# is a cadence problem (demote a per-cycle log), while few large ones is a
# message problem (one fat payload logged per request). Bytes alone cannot
# tell them apart, and journald's own per-entry metadata -- ~200-400 bytes
# of fields per record -- means line COUNT drives disk more than text size.
	@for u in $(API_SERVICE) $(SIGNALS_SERVICE) $(ANALYTICS_SERVICE) $(INGESTION_SERVICE); do \
	  out=$$(journalctl -u $$u --since "-1h" -o cat --no-pager 2>/dev/null | wc -lc); \
	  set -- $$out; echo "$$2 $$1 $$u"; \
	done | sort -rn \
	  | awk '{ printf "  %8.1f MB/h  %8d lines/h  %6d B/line  %s\n", \
	            $$1/1048576, $$2, ($$2 ? $$1/$$2 : 0), $$3 }'
	@echo ""
	@echo "$(YELLOW)How much of that is HTTP access logging:$(NC)"
# Called out on its own because a top-N of repeated shapes structurally
# CANNOT find it: every distinct URL is its own shape, so 240k access lines
# hid behind a top row of 2,288. nginx already records the same requests to
# /var/log/nginx/access.log, so in the journal they are pure duplication.
#
# TWO shapes count, and missing the second is how this stayed hidden after
# --no-access-log silenced the first. uvicorn writes `"GET /path HTTP/1.1"`;
# AuditLogMiddleware writes `api_request method=GET path=... status=...`, with
# no quotes. Matching only the quoted form reported 0% while 420k audit lines
# an hour -- 99% of the unit's volume -- went uncounted.
	@for u in $(API_SERVICE); do \
	  all=$$(journalctl -u $$u --since "-1h" -o cat --no-pager 2>/dev/null | wc -l); \
	  acc=$$(journalctl -u $$u --since "-1h" -o cat --no-pager 2>/dev/null \
	        | grep -cE '"(GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS) |api_request method=' || true); \
	  if [ "$$all" -gt 0 ]; then \
	    awk -v a="$$acc" -v t="$$all" -v u="$$u" \
	      'BEGIN { printf "  %8d of %8d lines/h (%.0f%%) are access logs  %s\n", a, t, 100*a/t, u }'; \
	  fi; \
	done
	@echo ""
	@echo "$(YELLOW)Noisiest repeated lines, PER UNIT (shape, not text):$(NC)"
# Per unit, not global: one chatty service otherwise owns every row of a
# global top-N and hides the unit actually burning the most. The 2026-09-01
# run showed five signals lines while the API, at 4x the volume, never
# appeared -- its bytes are spread across many distinct shapes.
	@for u in $(API_SERVICE) $(SIGNALS_SERVICE) $(ANALYTICS_SERVICE) $(INGESTION_SERVICE); do \
	  echo "  $(BLUE)$$u$(NC)"; \
	  journalctl -u $$u --since "-1h" -o cat --no-pager 2>/dev/null \
	    | sed -E 's/\?[^ "]*/?_/; s/[0-9]+/N/g' \
	    | sort | uniq -c | sort -rn | head -3 \
	    | awk '{ n=$$1; $$1=""; printf "    %7d x %.86s\n", n, substr($$0,2) }'; \
	done
.PHONY: logs-clear
logs-clear: ## Interactive log cleanup (prompts; calls logs-clear-noconfirm)
	@echo "$(RED)⚠️  WARNING: This permanently deletes service journals AND system logs.$(NC)"
	@echo "$(YELLOW)Targets:$(NC)"
	@echo "  • journalctl: $(INGESTION_SERVICE), $(ANALYTICS_SERVICE), $(API_SERVICE), $(SIGNALS_SERVICE)"
	@echo "  • journalctl: keep last 7d, then cap total to 100M"
	@echo "  • /var/log/syslog, auth.log, kern.log, dpkg.log, ufw.log, fail2ban.log (active + rotated)"
	@echo "  • /var/log/nginx/{access,error}.log (active + rotated, reload nginx)"
	@echo "  • /var/log/letsencrypt/, /var/log/zerogex/ (active + rotated)"
	@echo "  • /var/log/apt/, /var/log/unattended-upgrades/ (active + rotated)"
	@read -p "Type 'yes' to confirm: " confirm; \
	if [ "$$confirm" != "yes" ]; then \
		echo "$(RED)❌ Aborted$(NC)"; exit 0; \
	fi; \
	$(MAKE) logs-clear-noconfirm

# Journal size cap. SINGLE SOURCE OF TRUTH: read SystemMaxUse out of the
# installed journald drop-in so this nightly vacuum can never shrink the
# journal below what journald itself is configured to retain. These two were
# separate hardcoded 100M literals, which meant raising the drop-in for more
# retention silently did nothing -- the next nightly run vacuumed it straight
# back down. Falls back to 100M when the drop-in is absent (fresh box, or a
# `make logs-clear` run from a dev checkout).
JOURNAL_DROPIN ?= /etc/systemd/journald.conf.d/10-zerogex-oa.conf
JOURNAL_MAX_USE ?= $(shell sed -n 's/^[[:space:]]*SystemMaxUse=//p' $(JOURNAL_DROPIN) 2>/dev/null | tail -1)
ifeq ($(strip $(JOURNAL_MAX_USE)),)
JOURNAL_MAX_USE := 100M
endif

.PHONY: logs-clear-noconfirm
logs-clear-noconfirm: ## Non-interactive log cleanup (driven by zerogex-oa-logs-clear.timer)
	@echo "$(BLUE)Disk usage BEFORE:$(NC)"; df -h / | tail -1; echo ""
	@echo "$(YELLOW)→ journalctl: rotate + vacuum journals older than 7d + cap total to $(JOURNAL_MAX_USE)...$(NC)"
	@sudo journalctl --rotate
# Retain 7d, not 1s: the flow-series covering-index decommission gate verifies "no shortfall warnings / steady stage timings" from zerogex-oa-{api,analytics} across >=2-3 sessions; disk stays bounded by the --vacuum-size cap below.
	@sudo journalctl --vacuum-time=7d \
		-u $(INGESTION_SERVICE) -u $(ANALYTICS_SERVICE) \
		-u $(API_SERVICE) -u $(SIGNALS_SERVICE)
	@sudo journalctl --vacuum-size=$(JOURNAL_MAX_USE)
	@echo "$(YELLOW)→ Truncating active syslog-group files...$(NC)"
	@for f in /var/log/syslog /var/log/auth.log /var/log/kern.log \
	         /var/log/dpkg.log /var/log/ufw.log /var/log/fail2ban.log \
	         /var/log/letsencrypt/letsencrypt.log \
	         /var/log/apt/term.log /var/log/apt/history.log; do \
		[ -f "$$f" ] && sudo truncate -s 0 "$$f" && echo "    cleared $$f"; \
	done; true
	@echo "$(YELLOW)→ Truncating /var/log/zerogex/*.log...$(NC)"
	@sudo find /var/log/zerogex -maxdepth 2 -type f -name '*.log' \
		-exec truncate -s 0 {} \; 2>/dev/null || true
	@echo "$(YELLOW)→ Truncating /var/log/unattended-upgrades/*.log...$(NC)"
	@sudo find /var/log/unattended-upgrades -maxdepth 2 -type f -name '*.log' \
		-exec truncate -s 0 {} \; 2>/dev/null || true
	@echo "$(YELLOW)→ Truncating nginx access/error logs...$(NC)"
	@for f in /var/log/nginx/access.log /var/log/nginx/error.log; do \
		[ -f "$$f" ] && sudo truncate -s 0 "$$f" && echo "    cleared $$f"; \
	done; true
	@echo "$(YELLOW)→ Removing rotated + gzipped log files under /var/log/...$(NC)"
	@sudo find /var/log -maxdepth 3 -type f \( \
		-name '*.gz' -o \
		-name '*.xz' -o \
		-name '*.old' -o \
		-regex '.*\.[0-9]+\(\.log\)?$$' -o \
		-regex '.*\.log\.[0-9]+$$' \
	\) -delete -print 2>/dev/null | sed 's/^/    deleted /' || true
	@echo "$(YELLOW)→ Reopening file handles (rsyslog HUP, nginx reload)...$(NC)"
	@sudo systemctl kill -s HUP rsyslog 2>/dev/null || true
	@sudo systemctl reload nginx 2>/dev/null || true
	@echo ""
	@echo "$(BLUE)Disk usage AFTER:$(NC)"; df -h / | tail -1
	@echo "$(GREEN)✅ Logs cleared$(NC)"

# =============================================================================
# Disk / package-cache cleanup (companion to logs-clear, same nightly unit)
# =============================================================================
# Reclaims disk from host OS package caches (apt, snap) and this repo's own
# regenerable build/tooling caches (.mypy_cache, htmlcov).  Driven nightly by
# the SAME zerogex-oa-logs-clear.service that runs logs-clear-noconfirm (wired
# there as an extra ExecStart) so "the nightly cleanup" stays one unit.
#
# Scope: this target deliberately stays inside zerogex-oa + host-level OS
# caches.  Frontend caches (npm, zerogex-web/.next) belong to the zerogex-web
# repo's OWN cleanup job — don't reach across repos from here.  (zerogex-oa has
# no package.json of its own; the box's npm cache is populated by the frontend.)
#
# Everything here is regenerable: apt lists come back on `apt update`, caches
# rebuild on next use.  Each external tool is guarded with `command -v` and
# `|| true`, so a host without apt/snap still runs the rest.

.PHONY: disk-clean
disk-clean: ## Interactive disk/cache cleanup (prompts; calls disk-clean-noconfirm)
	@echo "$(RED)⚠️  Reclaims disk by clearing host OS package caches + this repo's build caches.$(NC)"
	@echo "$(YELLOW)Targets:$(NC)"
	@echo "  • apt: lists, pkgcache.bin, srcpkgcache.bin, archives (clean), autoremove --purge -y"
	@echo "  • snap: superseded (disabled) revisions + /var/lib/snapd/cache"
	@echo "  • build caches: .mypy_cache + htmlcov (this repo)"
	@read -p "Type 'yes' to confirm: " confirm; \
	if [ "$$confirm" != "yes" ]; then \
		echo "$(RED)❌ Aborted$(NC)"; exit 0; \
	fi; \
	$(MAKE) disk-clean-noconfirm

.PHONY: disk-clean-noconfirm
disk-clean-noconfirm: ## Non-interactive disk/cache cleanup (driven by zerogex-oa-logs-clear.service)
	@echo "$(BLUE)Disk usage BEFORE:$(NC)"; df -h / | tail -1; echo ""
	@echo "$(YELLOW)→ APT: clearing lists + metadata caches + archives...$(NC)"
	@if command -v apt-get >/dev/null 2>&1; then \
		sudo rm -rf /var/lib/apt/lists/* || true; \
		sudo rm -f /var/cache/apt/pkgcache.bin /var/cache/apt/srcpkgcache.bin || true; \
		sudo apt-get clean || true; \
		echo "$(YELLOW)→ APT: autoremove --purge (unused deps + old kernels)...$(NC)"; \
		sudo DEBIAN_FRONTEND=noninteractive apt-get autoremove --purge -y || true; \
	else echo "    apt-get not present — skipping"; fi
	@echo "$(YELLOW)→ snap: removing superseded (disabled) revisions + cache...$(NC)"
	@if command -v snap >/dev/null 2>&1; then \
		snap list --all 2>/dev/null | awk '/disabled/{print $$1, $$3}' | \
		while read -r _name _rev; do \
			[ -n "$$_name" ] && [ -n "$$_rev" ] || continue; \
			echo "    removing $$_name (rev $$_rev)"; \
			sudo snap remove "$$_name" --revision="$$_rev" || true; \
		done; \
		sudo rm -f /var/lib/snapd/cache/* || true; \
	else echo "    snap not present — skipping"; fi
	@echo "$(YELLOW)→ Build/tooling caches: .mypy_cache, htmlcov...$(NC)"
	@rm -rf .mypy_cache htmlcov 2>/dev/null && echo "    cleared .mypy_cache + htmlcov (zerogex-oa)" || true
	@echo ""
	@echo "$(BLUE)Disk usage AFTER:$(NC)"; df -h / | tail -1
	@echo "$(GREEN)✅ Disk/cache cleanup complete$(NC)"

# =============================================================================
# Run Components (from run.py)
# =============================================================================

.PHONY: run-auth
run-auth: ## Test TradeStation authentication
	@echo "$(BLUE)=== Testing TradeStation Authentication ===$(NC)"
	@$(VENV_PYTHON) -m src.ingestion.tradestation_auth

# UNDERLYING is read by the SHELL ("$${UNDERLYING:-SPY}"), not expanded by
# make, because index symbols start with "$" and make eats it. Passed as
# $(or $(UNDERLYING),SPY), '$SPXW.X' silently becomes 'PXW.X' -- make reads
# $S as an (empty) variable -- and the probe then queries a symbol that does
# not exist. Both of these work; the first is the one to prefer:
#
#   UNDERLYING='$$SPXW.X' make feed-probe PROVIDER=thetadata
#   make feed-probe PROVIDER=thetadata UNDERLYING='$$$$SPXW.X'
#
# (In a shell, that second one is typed UNDERLYING='$$SPXW.X'.)
.PHONY: feed-compare
feed-compare: ## Diff a candidate feed against the incumbent (UNDERLYING, CANDIDATE, MINUTES, SELF_CONTROL, PERSIST, JSON)
	@echo "$(BLUE)=== Feed comparison (runbook step 14) ===$(NC)"
	@$(VENV_PYTHON) -m src.tools.feed_compare \
		--underlying "$${UNDERLYING:-SPY}" \
		$(if $(INCUMBENT),--incumbent '$(INCUMBENT)') \
		$(if $(CANDIDATE),--candidate '$(CANDIDATE)') \
		$(if $(MINUTES),--duration-minutes '$(MINUTES)') \
		$(if $(INTERVAL_SECONDS),--interval-seconds '$(INTERVAL_SECONDS)') \
		$(if $(SELF_CONTROL),--self-control) \
		$(if $(PERSIST),--persist) \
		$(if $(SOLVE_IV_BOTH),--solve-iv-both) \
		$(if $(JSON),--json) \
		$(if $(DEBUG),--debug)

.PHONY: feed-probe
feed-probe: ## Measure ONE fetch from a provider before a real run (PROVIDER, UNDERLYING)
	@echo "$(BLUE)=== Feed probe (sizing, no DB writes) ===$(NC)"
	@$(VENV_PYTHON) -m src.tools.feed_compare --probe \
		--underlying "$${UNDERLYING:-SPY}" \
		--incumbent '$(or $(PROVIDER),$(INCUMBENT),tradestation)' \
		$(if $(EXPIRATIONS),--expirations '$(EXPIRATIONS)') \
		$(if $(STRIKE_COUNT_MAX),--strike-count-max '$(STRIKE_COUNT_MAX)') \
		$(if $(STRIKE_PCT_RANGE),--strike-pct-range '$(STRIKE_PCT_RANGE)') \
		$(if $(JSON),--json)

.PHONY: crossed-capture
crossed-capture: ## Capture crossed Market Value option quotes to CSV for the vendor bug report (UNDERLYING, MINUTES, OUT)
	@echo "$(BLUE)=== Crossed Market Value quotes (read-only; no DB writes) ===$(NC)"
	@echo "$(YELLOW)Samples option_snapshot_market_value only. Does NOT read the$(NC)"
	@echo "$(YELLOW)realtime quote endpoint -- whether we may read raw NBBO is an$(NC)"
	@echo "$(YELLOW)open licensing question and a diagnostic must not prejudge it.$(NC)"
	@$(VENV_PYTHON) -m src.tools.crossed_quote_capture \
		--underlying "$${UNDERLYING:-SPY}" \
		$(if $(PROVIDER),--provider '$(PROVIDER)') \
		$(if $(MINUTES),--duration-minutes '$(MINUTES)') \
		$(if $(INTERVAL_SECONDS),--interval-seconds '$(INTERVAL_SECONDS)') \
		$(if $(OUT),--out '$(OUT)')

.PHONY: chain-depth-sweep
chain-depth-sweep: ## Does the gamma flip converge as the chain deepens? (UNDERLYING, PROVIDER, DEPTHS, ROUNDS)
	@echo "$(BLUE)=== Chain depth sweep (read-only; no DB writes) ===$(NC)"
	@$(VENV_PYTHON) -m src.tools.chain_depth_sweep \
		--underlying "$${UNDERLYING:-SPY}" \
		$(if $(PROVIDER),--provider '$(PROVIDER)') \
		$(if $(DEPTHS),--depths '$(DEPTHS)') \
		$(if $(ROUNDS),--rounds '$(ROUNDS)') \
		$(if $(INTERVAL_SECONDS),--interval-seconds '$(INTERVAL_SECONDS)')

.PHONY: feed-compare-schema
feed-compare-schema: ## Create the shadow tables the comparison harness writes to
	@echo "$(BLUE)=== Applying shadow tables ===$(NC)"
	@$(PSQL) -f setup/database/shadow_tables.sql

.PHONY: run-client
run-client: ## Test TradeStation API client (TEST, SYMBOL, BARS_BACK, INTERVAL, UNIT, QUERY, DEBUG, TEST_HISTORICAL)
	@echo "$(BLUE)=== Testing TradeStation Client ===$(NC)"
	@$(VENV_PYTHON) -m src.ingestion.tradestation_client \
		$(if $(TEST),--test '$(TEST)') \
		$(if $(SYMBOL),--symbol '$(SYMBOL)') \
		$(if $(BARS_BACK),--bars-back '$(BARS_BACK)') \
		$(if $(INTERVAL),--interval '$(INTERVAL)') \
		$(if $(UNIT),--unit '$(UNIT)') \
		$(if $(QUERY),--query '$(QUERY)') \
		$(if $(DEBUG),--debug) \
		$(if $(TEST_HISTORICAL),--test-historical)

.PHONY: alias-check
alias-check: ## Resolve alias mapping (optional: ALIASES, ALIAS, INPUT)
	@echo "$(BLUE)=== Symbol Alias Resolution Check ===$(NC)"
	@ALIASES_ENV='$(ALIASES)'; \
	if [ -z "$$ALIASES_ENV" ] && [ -n "$(ALIAS)" ] && [ -n "$(TICKER)" ]; then \
		ALIASES_ENV='$(ALIAS)=$(TICKER)'; \
	fi; \
	INPUT_VALUE='$(or $(INPUT),SPY)'; \
	if [ -z "$$ALIASES_ENV" ]; then \
		echo "$(YELLOW)No ALIASES/ALIAS provided; using current SYMBOL_ALIASES from environment/.env$(NC)"; \
		$(VENV_PYTHON) -c "from src.symbols import parse_underlyings, get_symbol_aliases; print('SYMBOL_ALIASES=', get_symbol_aliases()); print('INPUT=', '$$INPUT_VALUE'); print('RESOLVED=', parse_underlyings('$$INPUT_VALUE'))"; \
	else \
		$(VENV_PYTHON) -c "import os,sys; from src.symbols import parse_underlyings, get_symbol_aliases; os.environ['SYMBOL_ALIASES']=sys.argv[1]; input_value=sys.argv[2]; print('SYMBOL_ALIASES=', get_symbol_aliases()); print('INPUT=', input_value); print('RESOLVED=', parse_underlyings(input_value))" "$$ALIASES_ENV" "$$INPUT_VALUE"; \
	fi

.PHONY: run-stream
run-stream: ## Test real-time streaming
	@echo ""
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "$(BLUE)TESTING STREAM MANAGER$(NC)"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "Note: This is a standalone test of the streaming component."
	@echo "      For production streaming, use 'make run-ingest' or 'make ingestion-start'"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo ""
	@$(VENV_PYTHON) -m src.ingestion.stream_manager

.PHONY: run-ingest
run-ingest: ## Run main ingestion engine (forward-only)
	@echo ""
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "$(BLUE)RUNNING MAIN INGESTION ENGINE (FORWARD-ONLY)$(NC)"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "Note: Main engine only streams forward-looking data."
	@echo "$(BLUE)================================================================================$(NC)"
	@echo ""
	@$(VENV_PYTHON) -m src.ingestion.main_engine

.PHONY: run-ingest-alias
run-ingest-alias: ## Run ingestion engine with alias-aware INPUT (INPUT, ALIASES or ALIAS+TICKER)
	@echo ""
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "$(BLUE)RUNNING INGESTION WITH ALIAS RESOLUTION$(NC)"
	@echo "$(BLUE)================================================================================$(NC)"
	@ALIASES_ENV='$(ALIASES)'; \
	if [ -z "$$ALIASES_ENV" ] && [ -n "$(ALIAS)" ] && [ -n "$(TICKER)" ]; then \
		ALIASES_ENV='$(ALIAS)=$(TICKER)'; \
	fi; \
	INPUT_VALUE='$(or $(INPUT),SPY)'; \
	if [ -z "$$ALIASES_ENV" ]; then \
		RESOLVED="$$( $(VENV_PYTHON) -c "from src.symbols import parse_underlyings; print(','.join(parse_underlyings('$$INPUT_VALUE')))")"; \
		echo "Using environment/.env SYMBOL_ALIASES"; \
	else \
		RESOLVED="$$( $(VENV_PYTHON) -c "import os,sys; from src.symbols import parse_underlyings; os.environ['SYMBOL_ALIASES']=sys.argv[1]; print(','.join(parse_underlyings(sys.argv[2])))" "$$ALIASES_ENV" "$$INPUT_VALUE")"; \
		echo "Using override SYMBOL_ALIASES=$$ALIASES_ENV"; \
	fi; \
	echo "INPUT=$$INPUT_VALUE"; \
	echo "RESOLVED_UNDERLYINGS=$$RESOLVED"; \
	if [ -z "$$RESOLVED" ]; then \
		echo "$(RED)No resolved underlyings; aborting$(NC)"; \
		exit 1; \
	fi; \
	$(VENV_PYTHON) -m src.ingestion.main_engine --underlyings "$$RESOLVED" \
		$(if $(EXPIRATIONS),--expirations '$(EXPIRATIONS)') \
		$(if $(STRIKE_PCT),--strike-pct '$(STRIKE_PCT)') \
		$(if $(DEBUG),--debug)

.PHONY: run-analytics
run-analytics: ## Run analytics engine
	@echo ""
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "$(BLUE)RUNNING ANALYTICS ENGINE$(NC)"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "Note: Analytics engine calculates GEX and Max Pain from database data."
	@echo "      Runs independently of ingestion on configured interval."
	@echo "$(BLUE)================================================================================$(NC)"
	@echo ""
	@$(VENV_PYTHON) -m src.analytics.main_engine

.PHONY: run-analytics-once
run-analytics-once: ## Run analytics once (testing)
	@echo "$(BLUE)=== Running Analytics Once (Testing) ===$(NC)"
	@$(VENV_PYTHON) -m src.analytics.main_engine --once

.PHONY: run-greeks
run-greeks: ## Test Greeks calculator
	@echo "$(BLUE)=== Testing Greeks Calculator ===$(NC)"
	@$(VENV_PYTHON) -m src.ingestion.greeks_calculator

.PHONY: run-iv
run-iv: ## Test IV calculator
	@echo "$(BLUE)=== Testing IV Calculator ===$(NC)"
	@$(VENV_PYTHON) -m src.ingestion.iv_calculator

.PHONY: run-config
run-config: ## Show current configuration
	@echo "$(BLUE)=== ZeroGEX Configuration ===$(NC)"
	@$(VENV_PYTHON) -c "from src.config import print_config; print_config()"

# =============================================================================
# Quick Stats
# =============================================================================

.PHONY: stats
stats: ## Show overall data statistics
	@echo "$(BLUE)=== ZeroGEX Data Statistics ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			'Underlying Bars' as table_name, \
			COUNT(*) as total_rows, \
			MIN(timestamp AT TIME ZONE 'America/New_York') as earliest, \
			MAX(timestamp AT TIME ZONE 'America/New_York') as latest \
		FROM underlying_quotes \
		UNION ALL \
		SELECT \
			'Option Quotes', \
			COUNT(*), \
			MIN(timestamp AT TIME ZONE 'America/New_York'), \
			MAX(timestamp AT TIME ZONE 'America/New_York') \
		FROM option_chains \
		UNION ALL \
		SELECT \
			'GEX Summary', \
			COUNT(*), \
			MIN(timestamp AT TIME ZONE 'America/New_York'), \
			MAX(timestamp AT TIME ZONE 'America/New_York') \
		FROM gex_summary \
		UNION ALL \
		SELECT \
			'GEX by Strike', \
			COUNT(*), \
			MIN(timestamp AT TIME ZONE 'America/New_York'), \
			MAX(timestamp AT TIME ZONE 'America/New_York') \
		FROM gex_by_strike;"

.PHONY: latest
latest: ## Show latest data from all tables
	@echo "$(BLUE)=== Latest Underlying Bar ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			symbol, \
			timestamp AT TIME ZONE 'America/New_York' as time_et, \
			open, high, low, close, \
			up_volume, down_volume, \
			CASE \
				WHEN (up_volume + down_volume) > 0 \
				THEN ROUND((up_volume::numeric / (up_volume + down_volume) * 100), 1) \
				ELSE 0 \
			END as up_pct \
		FROM underlying_quotes \
		ORDER BY timestamp DESC \
		LIMIT 1;"
	@echo ""
	@echo "$(BLUE)=== Latest Option Quotes (Top 5 by Volume) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			option_symbol, \
			timestamp AT TIME ZONE 'America/New_York' as time_et, \
			strike, \
			expiration, \
			option_type, \
			last, \
			volume, \
			open_interest, \
			delta, \
			gamma \
		FROM option_chains \
		WHERE timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		ORDER BY volume DESC \
		LIMIT 5;"
	@echo ""
	@echo "$(BLUE)=== Latest GEX Summary ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			underlying, \
			timestamp AT TIME ZONE 'America/New_York' as time_et, \
			max_gamma_strike, \
			max_gamma_value, \
			gamma_flip_point, \
			max_pain, \
			put_call_ratio, \
			total_net_gex \
		FROM gex_summary \
		ORDER BY timestamp DESC \
		LIMIT 1;"

.PHONY: today
today: ## Show today's data summary
	@echo "$(BLUE)=== Today's Data Summary ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			COUNT(*) as bars_today, \
			MIN(timestamp AT TIME ZONE 'America/New_York') as first_bar, \
			MAX(timestamp AT TIME ZONE 'America/New_York') as last_bar, \
			SUM(up_volume + down_volume) as total_volume, \
			ROUND(AVG(close), 2) as avg_price \
		FROM underlying_quotes \
		WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE;"
	@echo ""
	@$(PSQL) -c "\
		SELECT \
			COUNT(DISTINCT option_symbol) as unique_contracts, \
			COUNT(*) as total_quotes, \
			SUM(volume) as total_volume, \
			COUNT(DISTINCT strike) as unique_strikes \
		FROM option_chains \
		WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE;"
	@echo ""
	@$(PSQL) -c "\
		SELECT \
			COUNT(*) as gex_calculations, \
			MIN(timestamp AT TIME ZONE 'America/New_York') as first_calc, \
			MAX(timestamp AT TIME ZONE 'America/New_York') as last_calc \
		FROM gex_summary \
		WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE;"

# =============================================================================
# Underlying Quotes
# =============================================================================

.PHONY: underlying
underlying: ## Last 10 underlying bars
	@echo "$(BLUE)=== Last 10 Underlying Bars ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			symbol, \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'YYYY-MM-DD HH24:MI') as time_et, \
			open, high, low, close, \
			up_volume, down_volume, \
			CASE \
				WHEN (up_volume + down_volume) > 0 \
				THEN ROUND((up_volume::numeric / (up_volume + down_volume) * 100), 1) \
				ELSE 0 \
			END as up_pct \
		FROM underlying_quotes \
		ORDER BY timestamp DESC \
		LIMIT 10;"

.PHONY: underlying-live
underlying-live: ## Live latest underlying row (default SPY) refreshed every second in-place
	@clear
	@echo "$(BLUE)=== Live Underlying ($(UNDERLYING_LIVE_SYMBOL)) — Ctrl+C to stop ===$(NC)"
	@while true; do \
		output="$$( $(PSQL) -c "\
				SELECT \
					symbol, \
					timestamp, \
					open, \
					high, \
					low, \
					close, \
					ROUND(((close - open) / NULLIF(open, 0) * 100), 2) AS pct_change, \
					up_volume, \
					down_volume, \
					created_at, \
					updated_at \
				FROM underlying_quotes \
			WHERE symbol = '$(UNDERLYING_LIVE_SYMBOL)' \
			ORDER BY timestamp DESC \
			LIMIT 1;" )"; \
		printf "\033[H"; \
		echo "$$output"; \
		sleep 1; \
	done

.PHONY: underlying-live-raw
underlying-live-raw: ## Live latest underlying row (raw values, default SPY) refreshed every second in-place
	@echo "$(BLUE)=== Live Underlying Raw ($(UNDERLYING_LIVE_SYMBOL)) — Ctrl+C to stop ===$(NC)"
	@while true; do \
		clear; \
		echo "$(BLUE)=== Live Underlying Raw ($(UNDERLYING_LIVE_SYMBOL)) — Ctrl+C to stop ===$(NC)"; \
		$(PSQL) -c "\
			SELECT \
				symbol, \
				timestamp, \
				open, \
				high, \
				low, \
				close, \
				up_volume, \
				down_volume, \
				created_at, \
				updated_at \
			FROM underlying_quotes \
			WHERE symbol = '$(UNDERLYING_LIVE_SYMBOL)' \
			ORDER BY timestamp DESC \
			LIMIT 1;"; \
		sleep 1; \
	done

.PHONY: underlying-today
underlying-today: ## Today's underlying bars
	@echo "$(BLUE)=== Today's Underlying Bars ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') as time_et, \
			open, high, low, close, \
			up_volume + down_volume as total_volume, \
			ROUND((up_volume::numeric / NULLIF(up_volume + down_volume, 0) * 100), 1) as up_pct \
		FROM underlying_quotes \
		WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE \
		ORDER BY timestamp DESC;"

.PHONY: underlying-volume
underlying-volume: ## Volume analysis for today
	@echo "$(BLUE)=== Today's Volume Analysis ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			COUNT(*) as bars, \
			SUM(up_volume) as total_up_volume, \
			SUM(down_volume) as total_down_volume, \
			SUM(up_volume + down_volume) as total_volume, \
			ROUND(AVG(up_volume::numeric / NULLIF(up_volume + down_volume, 0) * 100), 1) as avg_buying_pressure_pct, \
			ROUND(MIN(close), 2) as low_price, \
			ROUND(MAX(close), 2) as high_price \
		FROM underlying_quotes \
		WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE;"

# =============================================================================
# Option Chains
# =============================================================================

.PHONY: options-raw
options-raw: ## Show raw option data (what's actually stored)
	@echo "$(BLUE)=== Raw Option Data (Last 5 Records) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			option_symbol, \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'MM-DD HH24:MI') as time_et, \
			strike, \
			option_type, \
			last, \
			bid, \
			ask, \
			volume, \
			open_interest, \
			implied_volatility, \
			delta, \
			gamma, \
			theta, \
			vega, \
			updated_at AT TIME ZONE 'America/New_York' as updated_et \
		FROM option_chains \
		ORDER BY timestamp DESC \
		LIMIT 5;"

.PHONY: options-fields
options-fields: ## Check which fields are populated
	@echo "$(BLUE)=== Option Fields Population Check ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			COUNT(*) as total_records, \
			COUNT(last) FILTER (WHERE last > 0) as has_last, \
			COUNT(bid) FILTER (WHERE bid > 0) as has_bid, \
			COUNT(ask) FILTER (WHERE ask > 0) as has_ask, \
			COUNT(volume) FILTER (WHERE volume > 0) as has_volume, \
			COUNT(open_interest) FILTER (WHERE open_interest > 0) as has_open_interest, \
			COUNT(implied_volatility) FILTER (WHERE implied_volatility IS NOT NULL) as has_iv, \
			COUNT(delta) FILTER (WHERE delta IS NOT NULL) as has_delta, \
			COUNT(gamma) FILTER (WHERE gamma IS NOT NULL) as has_gamma, \
			COUNT(theta) FILTER (WHERE theta IS NOT NULL) as has_theta, \
			COUNT(vega) FILTER (WHERE vega IS NOT NULL) as has_vega \
		FROM option_chains \
		WHERE timestamp > NOW() - INTERVAL '1 hour';"
	@echo ""
	@echo "$(YELLOW)Note: OpenInterest is typically 0 in real-time data.$(NC)"
	@echo "      OI is updated once daily after market settlement."

.PHONY: options
options: ## Last 10 option quotes
	@echo "$(BLUE)=== Last 10 Option Quotes ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			option_symbol, \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'MM-DD HH24:MI') as time_et, \
			strike, \
			expiration, \
			option_type, \
			last, \
			volume, \
			open_interest \
		FROM option_chains \
		ORDER BY timestamp DESC, volume DESC \
		LIMIT 10;"

.PHONY: options-latest
options-latest: ## Latest option quotes (top 10 by volume)
	@echo "$(BLUE)=== Latest Option Quotes (Top 10 by Volume) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			option_symbol, \
			strike, \
			expiration, \
			option_type, \
			last, \
			volume, \
			open_interest, \
			delta, \
			gamma \
		FROM option_chains \
		WHERE timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		ORDER BY volume DESC \
		LIMIT 10;"

.PHONY: options-today
options-today: ## Today's option activity summary
	@echo "$(BLUE)=== Today's Option Activity ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			expiration, \
			option_type, \
			COUNT(DISTINCT option_symbol) as contracts, \
			SUM(volume) as total_volume, \
			SUM(open_interest) as total_oi, \
			ROUND(AVG(last), 2) as avg_price \
		FROM option_chains \
		WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE \
		GROUP BY expiration, option_type \
		ORDER BY expiration, option_type;"

.PHONY: options-strikes
options-strikes: ## Active strikes summary
	@echo "$(BLUE)=== Active Strikes (Latest Timestamp) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			strike, \
			expiration, \
			COUNT(*) FILTER (WHERE option_type = 'C') as calls, \
			COUNT(*) FILTER (WHERE option_type = 'P') as puts, \
			SUM(volume) FILTER (WHERE option_type = 'C') as call_volume, \
			SUM(volume) FILTER (WHERE option_type = 'P') as put_volume \
		FROM option_chains \
		WHERE timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		GROUP BY strike, expiration \
		ORDER BY expiration, strike;"

# =============================================================================
# Greeks & Analytics
# =============================================================================

.PHONY: greeks
greeks: ## Latest Greeks by strike
	@echo "$(BLUE)=== Latest Greeks by Strike ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			strike, \
			expiration, \
			option_type, \
			last, \
			delta, \
			gamma, \
			theta, \
			vega, \
			volume, \
			open_interest \
		FROM option_chains \
		WHERE timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		AND (delta IS NOT NULL OR gamma IS NOT NULL) \
		ORDER BY expiration, strike, option_type;"

.PHONY: greeks-summary
greeks-summary: ## Greeks summary statistics
	@echo "$(BLUE)=== Greeks Summary (Latest Data) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			option_type, \
			COUNT(*) as contracts, \
			ROUND(AVG(delta), 4) as avg_delta, \
			ROUND(AVG(gamma), 6) as avg_gamma, \
			ROUND(AVG(theta), 4) as avg_theta, \
			ROUND(AVG(vega), 4) as avg_vega \
		FROM option_chains \
		WHERE timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		AND delta IS NOT NULL \
		GROUP BY option_type;"

.PHONY: gex-summary
gex-summary: ## Latest GEX summary via canonical query layer (default: SPY, override: make gex-summary FLOW_SYMBOL=QQQ). For raw table tail use: make db-tail-gex-summary
	@echo "$(BLUE)=== Latest GEX Summary ($(FLOW_SYMBOL)) ===$(NC)"
	@$(VENV_PYTHON) -m src.tools.db_query_cli gex-summary $(FLOW_SYMBOL)

.PHONY: gex-strikes
gex-strikes: ## Show GEX by strike (top 20)
	@echo "$(BLUE)=== GEX by Strike (Top 20) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			strike, \
			expiration, \
			TO_CHAR(net_gex, 'FM999,999,999') as net_gex, \
			TO_CHAR(call_oi, 'FM999,999') as call_oi, \
			TO_CHAR(put_oi, 'FM999,999') as put_oi, \
			TO_CHAR(vanna_exposure, 'FM999,999') as vanna, \
			TO_CHAR(charm_exposure, 'FM999,999') as charm \
		FROM gex_by_strike \
		WHERE timestamp = (SELECT MAX(timestamp) FROM gex_by_strike) \
		ORDER BY ABS(net_gex) DESC \
		LIMIT 20;"

.PHONY: gex-preview
gex-preview: ## Preview GEX calculation data
	@echo "$(BLUE)=== GEX Preview (Gamma by Strike) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			strike, \
			expiration, \
			SUM(gamma) FILTER (WHERE option_type = 'C') as call_gamma, \
			SUM(gamma) FILTER (WHERE option_type = 'P') as put_gamma, \
			SUM(gamma * open_interest) FILTER (WHERE option_type = 'C') as call_gex, \
			SUM(gamma * open_interest) FILTER (WHERE option_type = 'P') as put_gex, \
			SUM(volume) FILTER (WHERE option_type = 'C') as call_vol, \
			SUM(volume) FILTER (WHERE option_type = 'P') as put_vol \
		FROM option_chains \
		WHERE timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		AND gamma IS NOT NULL \
		GROUP BY strike, expiration \
		ORDER BY expiration, strike;"

# =============================================================================
# Real-Time Flow Analysis
# =============================================================================

.PHONY: flow-by-contract
flow-by-contract: ## Unified 5-min flow by (type, strike, expiration) (default: SPY, override: make flow-by-contract FLOW_SYMBOL=QQQ)
	@echo "$(BLUE)=== Option Flow by Contract ($(FLOW_SYMBOL), Most Recent 20 Rows) ===$(NC)"
	@echo "$(BLUE)Values are session day-to-date cumulative per contract (reset at 09:30 ET).$(NC)"
	@$(PSQL) -c "\
		SET statement_timeout = '10s'; \
		SELECT \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') as time, \
			symbol, \
			option_type AS typ, \
			strike, \
			expiration, \
			(expiration - CURRENT_DATE) as dte, \
			raw_volume, \
			TO_CHAR(raw_premium, 'FM999,999,999') as raw_premium, \
			net_volume, \
			TO_CHAR(net_premium, 'FM999,999,999') as net_premium, \
			TO_CHAR(underlying_price, 'FM999,990.99') as underlying_price \
		FROM flow_by_contract \
		WHERE symbol = '$(FLOW_SYMBOL)' \
		ORDER BY timestamp DESC, option_type, strike, expiration \
		LIMIT 20;"

.PHONY: flow-smart-money
flow-smart-money: ## Unusual activity detection
	@echo "$(BLUE)=== Smart Money Flow / Unusual Activity (SPY Current Session Top 20 by Notional) ===$(NC)"
	@$(VENV_PYTHON) -m src.tools.flow_smart_money_cli

.PHONY: flow-buying-pressure
flow-buying-pressure: ## Underlying buying/selling pressure via canonical query layer (default: SPY, override: make flow-buying-pressure FLOW_SYMBOL=QQQ)
	@echo "$(BLUE)=== Underlying Buying Pressure ($(FLOW_SYMBOL), Most Recent 20 Rows) ===$(NC)"
	@$(VENV_PYTHON) -m src.tools.db_query_cli flow-buying-pressure $(FLOW_SYMBOL) 20

.PHONY: flow-live
flow-live: ## Combined real-time flow dashboard
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "$(BLUE)REAL-TIME FLOW DASHBOARD$(NC)"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo ""
	@echo "$(GREEN)1. UNDERLYING BUYING PRESSURE (Last 10 Bars)$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		WITH quote_deltas AS ( \
			SELECT \
				timestamp, symbol, close, up_volume, down_volume, \
				COALESCE( \
					GREATEST( \
						up_volume - LAG(up_volume) OVER ( \
							PARTITION BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York') \
							ORDER BY timestamp \
						), \
						0 \
					), \
					0 \
				) AS up_volume_delta, \
				COALESCE( \
					GREATEST( \
						down_volume - LAG(down_volume) OVER ( \
							PARTITION BY symbol, DATE(timestamp AT TIME ZONE 'America/New_York') \
							ORDER BY timestamp \
						), \
						0 \
					), \
					0 \
				) AS down_volume_delta \
			FROM underlying_quotes \
			WHERE symbol = '$(FLOW_SYMBOL)' \
		) \
		SELECT \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') as time, \
			ROUND(close, 2) as price, \
			(up_volume_delta + down_volume_delta) as vol, \
			ROUND(CASE WHEN (up_volume_delta + down_volume_delta) > 0 THEN up_volume_delta::numeric / (up_volume_delta + down_volume_delta) * 100 ELSE 50 END, 2) as buy_pct, \
			CASE \
				WHEN (up_volume_delta + down_volume_delta) = 0 THEN '⚪ Neutral' \
				WHEN up_volume_delta::numeric / (up_volume_delta + down_volume_delta) > 0.7 THEN '🟢 Strong Buying' \
				WHEN up_volume_delta::numeric / (up_volume_delta + down_volume_delta) > 0.55 THEN '✅ Buying' \
				WHEN up_volume_delta::numeric / (up_volume_delta + down_volume_delta) >= 0.45 THEN '⚪ Neutral' \
				WHEN up_volume_delta::numeric / (up_volume_delta + down_volume_delta) >= 0.3 THEN '❌ Selling' \
				ELSE '🔴 Strong Selling' \
			END as momentum \
		FROM quote_deltas \
		ORDER BY timestamp DESC \
		LIMIT 10;"
	@echo ""
	@echo "$(GREEN)2. PUTS VS CALLS FLOW (Last 30 Minutes, per 5-min bucket)$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		SET statement_timeout = '10s'; \
		SELECT \
			TO_CHAR(bucket_ts AT TIME ZONE 'America/New_York', 'HH24:MI') as time, \
			SUM(CASE WHEN option_type = 'C' THEN volume_delta ELSE 0 END)::bigint as calls, \
			SUM(CASE WHEN option_type = 'P' THEN volume_delta ELSE 0 END)::bigint as puts, \
			SUM(CASE WHEN option_type = 'C' THEN volume_delta ELSE -volume_delta END)::bigint as net, \
			ROUND( \
				SUM(CASE WHEN option_type = 'P' THEN volume_delta ELSE 0 END)::numeric \
				/ NULLIF(SUM(CASE WHEN option_type = 'C' THEN volume_delta ELSE 0 END), 0), 2 \
			) as pc_ratio \
		FROM ( \
			SELECT \
				to_timestamp(floor(extract(epoch FROM timestamp) / 300) * 300) AS bucket_ts, \
				option_type, \
				volume_delta \
			FROM flow_contract_facts \
			WHERE symbol = '$(FLOW_SYMBOL)' \
			  AND timestamp > NOW() - INTERVAL '30 minutes' \
		) b \
		GROUP BY bucket_ts \
		ORDER BY bucket_ts DESC \
		LIMIT 10;"
	@echo ""
	@echo "$(GREEN)3. SMART MONEY / UNUSUAL ACTIVITY (Top 10)$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		WITH option_chain_deltas AS ( \
			SELECT \
				timestamp, option_symbol, underlying, option_type, last, implied_volatility, delta, expiration, \
				COALESCE( \
					GREATEST( \
						volume - LAG(volume) OVER ( \
							PARTITION BY option_symbol, DATE(timestamp AT TIME ZONE 'America/New_York') \
							ORDER BY timestamp \
						), \
						0 \
					), \
					0 \
				) AS volume_delta \
			FROM option_chains \
			WHERE underlying = '$(FLOW_SYMBOL)' \
		), scored AS ( \
			SELECT \
				timestamp AT TIME ZONE 'America/New_York' as time_et, \
				option_symbol, option_type, volume_delta as flow, \
				CASE \
					WHEN volume_delta >= 500 THEN '🔥 Massive Block' \
					WHEN volume_delta >= 200 THEN '📦 Large Block' \
					WHEN volume_delta >= 100 THEN '📊 Medium Block' \
					ELSE '💼 Standard' \
				END as size_class, \
				LEAST(10, GREATEST(0, \
					CASE WHEN volume_delta >= 500 THEN 3 WHEN volume_delta >= 200 THEN 2 WHEN volume_delta >= 100 THEN 1 ELSE 0 END + \
					CASE WHEN volume_delta * last * 100 >= 500000 THEN 3 WHEN volume_delta * last * 100 >= 250000 THEN 2 WHEN volume_delta * last * 100 >= 100000 THEN 1 ELSE 0 END + \
					CASE WHEN implied_volatility > 1.0 THEN 2 WHEN implied_volatility > 0.6 THEN 1 ELSE 0 END + \
					CASE WHEN ABS(delta) < 0.15 THEN 1 ELSE 0 END + \
					CASE WHEN (expiration - CURRENT_DATE) <= 2 THEN 1 ELSE 0 END \
				)) as unusual_score \
			FROM option_chain_deltas \
			WHERE volume_delta > 0 \
		) \
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			SUBSTRING(option_symbol, 1, 15) as contract, \
			option_type as type, \
			flow, \
			unusual_score as score, \
			size_class \
		FROM scored \
		ORDER BY unusual_score DESC, flow DESC \
		LIMIT 10;"
	@echo ""
	@echo "$(GREEN)4. TOP STRIKES BY FLOW (Top 10)$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		SET statement_timeout = '10s'; \
		WITH strike_window AS ( \
			SELECT \
				strike, \
				SUM(volume_delta)::bigint AS total_flow, \
				SUM(CASE WHEN option_type = 'C' \
				         THEN volume_delta \
				         ELSE -volume_delta END)::bigint AS net_flow \
			FROM flow_contract_facts \
			WHERE symbol = '$(FLOW_SYMBOL)' \
				AND timestamp > NOW() - INTERVAL '30 minutes' \
			GROUP BY strike \
		) \
		SELECT \
			strike, \
			total_flow as total, \
			net_flow, \
			CASE \
				WHEN net_flow > 100 THEN '🟢 Calls' \
				WHEN net_flow < -100 THEN '🔴 Puts' \
				ELSE '⚪ Mixed' \
			END as bias \
		FROM strike_window \
		ORDER BY total_flow DESC \
		LIMIT 10;"
	@echo ""
	@echo "$(BLUE)================================================================================$(NC)"

# =============================================================================
# Technicals Decision Support
# =============================================================================

.PHONY: flow-reset-session-facts
flow-reset-session-facts: ## Delete one ET session from flow_contract_facts (defaults to today ET)
	@echo "$(YELLOW)Deleting flow_contract_facts for $(FLOW_SYMBOL) on $(FLOW_REBUILD_DATE) ET ($(FLOW_REBUILD_START_ET)-$(FLOW_REBUILD_END_ET))...$(NC)"
	@$(PSQL) -c " \
		WITH deleted AS ( \
			DELETE FROM flow_contract_facts \
			WHERE symbol = '$(FLOW_SYMBOL)' \
			  AND (timestamp AT TIME ZONE 'America/New_York')::date = DATE '$(FLOW_REBUILD_DATE)' \
			  AND (timestamp AT TIME ZONE 'America/New_York')::time >= TIME '$(FLOW_REBUILD_START_ET)' \
			  AND (timestamp AT TIME ZONE 'America/New_York')::time <= TIME '$(FLOW_REBUILD_END_ET)' \
			RETURNING 1 \
		) \
		SELECT COUNT(*) AS deleted_rows FROM deleted;"

.PHONY: flow-rebuild-session
flow-rebuild-session: flow-reset-session-facts ## Reset one ET session, restart API, and trigger flow refresh
	@echo "$(YELLOW)Restarting API service to pick up env (e.g. FLOW_CANONICAL_BACKFILL_MINUTES)...$(NC)"
	@$(MAKE) api-restart
	@echo "$(YELLOW)Waiting for API readiness (/api/health)...$(NC)"
	@for i in $$(seq 1 30); do \
		if curl -fsS "http://localhost:8000/api/health" > /dev/null; then \
			echo "$(GREEN)API is ready.$(NC)"; \
			break; \
		fi; \
		if [ $$i -eq 30 ]; then \
			echo "$(RED)API did not become ready within 30s.$(NC)"; \
			exit 1; \
		fi; \
		sleep 1; \
	done
	@echo "$(YELLOW)Triggering /api/flow/by-contract refresh for $(FLOW_SYMBOL)...$(NC)"
	@curl -fsS "http://localhost:8000/api/flow/by-contract?symbol=$(FLOW_SYMBOL)&session=current" > /dev/null
	@echo "$(GREEN)Rebuild trigger sent. Validate with: make flow-by-contract FLOW_SYMBOL=$(FLOW_SYMBOL)$(NC)"

.PHONY: flow-rebuild-session-full
flow-rebuild-session-full: ## Full-day rebuild: wipes the WHOLE ET date (not just 09:30-16:15) so the refresh's last_fact_ts can't be pinned to a recent row by a stray 90-min backstop poll, then restarts + triggers + waits long enough for the cold-start to commit. Use after a long outage or when flow-rebuild-session leaves a morning gap.
	@$(MAKE) flow-rebuild-session FLOW_SYMBOL=$(FLOW_SYMBOL) FLOW_REBUILD_DATE=$(FLOW_REBUILD_DATE) FLOW_REBUILD_START_ET=00:00 FLOW_REBUILD_END_ET=23:59
	@echo "$(YELLOW)Cold-start upsert can take 60-120s for a full session; waiting...$(NC)"
	@sleep 60
	@echo "$(GREEN)Done. Spot-check a known minute with: make psql -c \"SELECT COUNT(*) FROM flow_contract_facts WHERE symbol='$(FLOW_SYMBOL)' AND (timestamp AT TIME ZONE 'America/New_York')::date = DATE '$(FLOW_REBUILD_DATE)';\"$(NC)"

.PHONY: vwap
vwap: ## VWAP deviation tracker
	@echo "$(BLUE)=== VWAP Deviation (Last 30 mins) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			symbol, \
			ROUND(price, 2) as price, \
			ROUND(vwap, 2) as vwap, \
			vwap_deviation_pct as vwap_dev, \
			vwap_position \
		FROM underlying_vwap_deviation \
		WHERE timestamp > NOW() - INTERVAL '30 minutes' \
		ORDER BY timestamp DESC \
		LIMIT 30;"

.PHONY: orb
orb: ## Opening range breakout status
	@echo "$(BLUE)=== Opening Range Breakout ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			symbol, \
			ROUND(current_price, 2) as price, \
			ROUND(orb_high, 2) as orb_high, \
			ROUND(orb_low, 2) as orb_low, \
			ROUND(orb_range, 2) as range, \
			orb_status \
		FROM opening_range_breakout \
		ORDER BY timestamp DESC \
		LIMIT 10;"

.PHONY: hedge-pressure
hedge-pressure: ## Dealer hedging pressure
	@echo "$(BLUE)=== Dealer Hedging Pressure (Last 30 mins) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			symbol, \
			ROUND(current_price, 2) as price, \
			ROUND(price_change, 2) as chg, \
			TO_CHAR(expected_hedge_shares, 'FM999,999') as hedge_shares, \
			hedge_pressure \
		FROM dealer_hedging_pressure \
		ORDER BY timestamp DESC \
		LIMIT 20;"

.PHONY: volume-spikes
volume-spikes: ## Unusual volume detection
	@echo "$(BLUE)=== Unusual Volume Spikes ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			symbol, \
			ROUND(price, 2) as price, \
			TO_CHAR(current_volume, 'FM999,999') as volume, \
			volume_ratio as vol_ratio, \
			volume_sigma as sigma, \
			buying_pressure_pct as buy_pct, \
			volume_class \
		FROM unusual_volume_spikes \
		ORDER BY volume_sigma DESC \
		LIMIT 20;"

.PHONY: divergence
divergence: ## Momentum divergence signals
	@echo "$(BLUE)=== Momentum Divergence Signals (Most Recent 20 Rows) ===$(NC)"
	@$(PSQL) -c "\
		SET statement_timeout = '10s'; \
		WITH option_flow AS ( \
			SELECT \
				to_timestamp(floor(extract(epoch FROM timestamp) / 300) * 300) AS timestamp, \
				symbol, \
				SUM(CASE WHEN option_type = 'C' THEN premium_delta ELSE -premium_delta END)::numeric AS net_option_flow \
			FROM flow_contract_facts \
			WHERE symbol = '$(FLOW_SYMBOL)' \
			GROUP BY 1, 2 \
		), base AS ( \
			SELECT \
				u.timestamp, \
				u.symbol, \
				u.close as price, \
				u.close - LAG(u.close, 5) OVER (PARTITION BY u.symbol ORDER BY u.timestamp) AS price_change_5min, \
				(u.up_volume - u.down_volume)::bigint AS net_volume, \
				of.net_option_flow \
			FROM underlying_quotes u \
			LEFT JOIN option_flow of ON of.timestamp = u.timestamp AND of.symbol = u.symbol \
			WHERE u.symbol = '$(FLOW_SYMBOL)' \
		) \
		SELECT \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') as time, \
			symbol, \
			ROUND(price, 2) as price, \
			ROUND(price_change_5min, 2) as chg_5m, \
			TO_CHAR(net_option_flow, 'FM999,999') as opt_flow, \
			CASE \
				WHEN price_change_5min > 0 AND net_option_flow < -50000 THEN '🚨 Bearish Divergence (Price Up, Puts Buying)' \
				WHEN price_change_5min < 0 AND net_option_flow > 50000 THEN '🚨 Bullish Divergence (Price Down, Calls Buying)' \
				WHEN price_change_5min > 0 AND net_option_flow > 50000 THEN '🟢 Bullish Confirmation' \
				WHEN price_change_5min < 0 AND net_option_flow < -50000 THEN '🔴 Bearish Confirmation' \
				WHEN price_change_5min > 0 AND net_volume < 0 THEN '⚠️ Weak Rally (Selling Volume)' \
				WHEN price_change_5min < 0 AND net_volume > 0 THEN '⚠️ Weak Selloff (Buying Volume)' \
				ELSE '⚪ Neutral' \
			END AS divergence_signal \
		FROM base \
		WHERE price_change_5min IS NOT NULL \
		ORDER BY timestamp DESC \
		LIMIT 20;"

.PHONY: technicals
technicals: ## Combined technicals dashboard
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "$(BLUE)TECHNICALS DASHBOARD$(NC)"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo ""
	@echo "$(GREEN)1. VWAP DEVIATION$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			ROUND(price, 2) as price, \
			ROUND(vwap, 2) as vwap, \
			vwap_deviation_pct as dev, \
			vwap_position \
		FROM underlying_vwap_deviation \
		WHERE timestamp > NOW() - INTERVAL '30 minutes' \
		ORDER BY timestamp DESC \
		LIMIT 10;"
	@echo ""
	@echo "$(GREEN)2. OPENING RANGE BREAKOUT$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			ROUND(current_price, 2) as price, \
			ROUND(orb_high, 2) as high, \
			ROUND(orb_low, 2) as low, \
			orb_status \
		FROM opening_range_breakout \
		ORDER BY timestamp DESC \
		LIMIT 5;"
	@echo ""
	@echo "$(GREEN)4. VOLUME SPIKES (Top 10)$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(time_et, 'HH24:MI') as time, \
			ROUND(price, 2) as price, \
			volume_sigma as sigma, \
			buying_pressure_pct as buy_pct, \
			volume_class \
		FROM unusual_volume_spikes \
		ORDER BY volume_sigma DESC \
		LIMIT 10;"
	@echo ""
	@echo "$(GREEN)5. DIVERGENCE SIGNALS$(NC)"
	@echo "--------------------------------------------------------------------------------"
	@$(PSQL) -c "\
		SET statement_timeout = '10s'; \
		WITH option_flow AS ( \
			SELECT \
				to_timestamp(floor(extract(epoch FROM timestamp) / 300) * 300) AS timestamp, \
				symbol, \
				SUM(CASE WHEN option_type = 'C' THEN premium_delta ELSE -premium_delta END)::numeric AS net_option_flow \
			FROM flow_contract_facts \
			WHERE symbol = '$(FLOW_SYMBOL)' \
				AND timestamp > NOW() - INTERVAL '70 minutes' \
			GROUP BY 1, 2 \
		), base AS ( \
			SELECT \
				u.timestamp, \
				u.close as price, \
				u.close - LAG(u.close, 5) OVER (PARTITION BY u.symbol ORDER BY u.timestamp) AS price_change_5min, \
				(u.up_volume - u.down_volume)::bigint AS net_volume, \
				of.net_option_flow \
			FROM underlying_quotes u \
			LEFT JOIN option_flow of ON of.timestamp = u.timestamp AND of.symbol = u.symbol \
			WHERE u.symbol = '$(FLOW_SYMBOL)' \
				AND u.timestamp > NOW() - INTERVAL '70 minutes' \
		) \
		SELECT \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') as time, \
			ROUND(price, 2) as price, \
			ROUND(price_change_5min, 2) as chg_5m, \
			CASE \
				WHEN price_change_5min > 0 AND net_option_flow < -50000 THEN '🚨 Bearish Divergence (Price Up, Puts Buying)' \
				WHEN price_change_5min < 0 AND net_option_flow > 50000 THEN '🚨 Bullish Divergence (Price Down, Calls Buying)' \
				WHEN price_change_5min > 0 AND net_option_flow > 50000 THEN '🟢 Bullish Confirmation' \
				WHEN price_change_5min < 0 AND net_option_flow < -50000 THEN '🔴 Bearish Confirmation' \
				WHEN price_change_5min > 0 AND net_volume < 0 THEN '⚠️ Weak Rally (Selling Volume)' \
				WHEN price_change_5min < 0 AND net_volume > 0 THEN '⚠️ Weak Selloff (Buying Volume)' \
				ELSE '⚪ Neutral' \
			END AS divergence_signal \
		FROM base \
		WHERE price_change_5min IS NOT NULL \
			AND ( \
				(price_change_5min > 0 AND net_option_flow < -50000) OR \
				(price_change_5min < 0 AND net_option_flow > 50000) OR \
				(price_change_5min > 0 AND net_option_flow > 50000) OR \
				(price_change_5min < 0 AND net_option_flow < -50000) OR \
				(price_change_5min > 0 AND net_volume < 0) OR \
				(price_change_5min < 0 AND net_volume > 0) \
			) \
		ORDER BY timestamp DESC \
		LIMIT 10;"
	@echo ""
	@echo "$(BLUE)================================================================================$(NC)"

# =============================================================================
# Max Pain
# =============================================================================

# max-pain-* route through DatabaseManager.get_max_pain_current so the
# snapshot-selection + per-expiration breakdown logic lives in one place
# (was hand-rolled SQL here that reproduced the query-layer read).
.PHONY: max-pain-current
max-pain-current: ## Latest max pain snapshot via canonical query layer (default: SPY, override: make max-pain-current FLOW_SYMBOL=QQQ)
	@echo "=== Max Pain Current ($(FLOW_SYMBOL), Latest OI Snapshot) ==="
	@$(VENV_PYTHON) -m src.tools.db_query_cli max-pain-current $(FLOW_SYMBOL)

.PHONY: max-pain-expirations
max-pain-expirations: ## Max pain by expiration via canonical query layer (default: SPY, override: make max-pain-expirations FLOW_SYMBOL=QQQ)
	@echo "=== Max Pain by Expiration ($(FLOW_SYMBOL), Latest Snapshot) ==="
	@$(VENV_PYTHON) -m src.tools.db_query_cli max-pain-expirations $(FLOW_SYMBOL)

.PHONY: max-pain-strikes
max-pain-strikes: ## Max pain strikes for nearest expiration via canonical query layer (default: SPY, override: make max-pain-strikes FLOW_SYMBOL=QQQ)
	@echo "=== Max Pain Strikes for Nearest Expiration ($(FLOW_SYMBOL)) ==="
	@$(VENV_PYTHON) -m src.tools.db_query_cli max-pain-strikes $(FLOW_SYMBOL) 20

# =============================================================================
# Signal Engine — DB Queries
# =============================================================================

.PHONY: signals
signals: ## Alias for latest score snapshot
	@$(MAKE) signals-score FLOW_SYMBOL=$(FLOW_SYMBOL)

.PHONY: signals-detail
signals-detail: ## Alias for latest score snapshot with components
	@$(MAKE) signals-score FLOW_SYMBOL=$(FLOW_SYMBOL)

.PHONY: signals-raw
signals-raw: ## Raw latest rows from signal_scores
	@$(eval LIMIT ?= 10)
	@$(PSQL) -c "SELECT * FROM signal_scores WHERE underlying='$(FLOW_SYMBOL)' ORDER BY timestamp DESC LIMIT $(LIMIT);"

.PHONY: signals-components
signals-components: ## Show latest component payload keys
	@$(PSQL) -c "WITH latest AS (SELECT components FROM signal_scores WHERE underlying='$(FLOW_SYMBOL)' ORDER BY timestamp DESC LIMIT 1) SELECT key AS component, value FROM latest, jsonb_each(components) ORDER BY key;"

.PHONY: signals-live
signals-live: ## Open/live signal trades from DB
	@echo "$(BLUE)=== Live Signal Trades ===$(NC)"
	@$(PSQL) -c "SELECT underlying, opened_at AT TIME ZONE 'America/New_York' AS opened_et, direction, option_symbol, entry_price, current_price, quantity_open, total_pnl, pnl_percent FROM signal_trades WHERE status='open' ORDER BY opened_at DESC;"

.PHONY: signals-wipe-open
signals-wipe-open: ## Delete all OPEN signal trades (with confirmation)
	@echo "$(RED)⚠️  WARNING: This will permanently delete ALL open signal trades!$(NC)"
	@read -p "Are you sure? Type 'yes' to confirm: " confirm; \
	if [ "$$confirm" = "yes" ]; then \
		echo "$(YELLOW)Deleting open signal trades...$(NC)"; \
		$(PSQL) -c "DELETE FROM signal_trades WHERE status = 'open';"; \
		echo "$(GREEN)✅ All open signal trades deleted$(NC)"; \
	else \
		echo "$(RED)❌ Aborted$(NC)"; \
	fi

.PHONY: signals-wipe-all
signals-wipe-all: ## Delete ALL signal trades (open + closed) (with confirmation)
	@echo "$(RED)⚠️  WARNING: This will permanently delete ALL signal trades (open AND closed)!$(NC)"
	@read -p "Are you sure? Type 'yes' to confirm: " confirm; \
	if [ "$$confirm" = "yes" ]; then \
		echo "$(YELLOW)Deleting all signal trades...$(NC)"; \
		$(PSQL) -c "DELETE FROM signal_trades;"; \
		echo "$(GREEN)✅ All signal trades deleted$(NC)"; \
	else \
		echo "$(RED)❌ Aborted$(NC)"; \
	fi

.PHONY: signals-fresh-start
signals-fresh-start: ## Clear historic signal-trade state (signal_trades + portfolio_snapshots + signal_engine_trade_ideas)
	@echo "$(RED)⚠️  WARNING: This will delete historical signal-trade records for a fresh start.$(NC)"
	@read -p "Are you sure? Type 'yes' to confirm: " confirm; \
	if [ "$$confirm" = "yes" ]; then \
		echo "$(YELLOW)Deleting signal trade history tables...$(NC)"; \
		set -e; \
		$(PSQL) -v ON_ERROR_STOP=1 -c "DELETE FROM signal_trades;"; \
		$(PSQL) -v ON_ERROR_STOP=1 -c "DELETE FROM portfolio_snapshots;"; \
		if $(PSQL) -Atqc "SELECT to_regclass('public.signal_engine_trade_ideas') IS NOT NULL;" | grep -q '^t$$'; then \
			$(PSQL) -v ON_ERROR_STOP=1 -c "DELETE FROM signal_engine_trade_ideas;"; \
		fi; \
		echo "$(GREEN)✅ Signal trade history cleared (fresh start).$(NC)"; \
	else \
		echo "$(RED)❌ Aborted$(NC)"; \
	fi

.PHONY: signals-history
signals-history: ## Closed trade history with outcomes and PnL
	@$(eval LIMIT ?= 100)
	@echo "$(BLUE)=== Closed Signal Trades ($(FLOW_SYMBOL), limit=$(LIMIT)) ===$(NC)"
	@$(PSQL) -c "SELECT underlying, signal_timestamp AT TIME ZONE 'America/New_York' AS signal_time_et, opened_at AT TIME ZONE 'America/New_York' AS opened_et, closed_at AT TIME ZONE 'America/New_York' AS closed_et, direction, option_symbol, entry_price, current_price, quantity_initial, realized_pnl, unrealized_pnl, total_pnl, pnl_percent, CASE WHEN total_pnl > 0 THEN 'win' WHEN total_pnl < 0 THEN 'loss' ELSE 'flat' END AS outcome FROM signal_trades WHERE status='closed' ORDER BY closed_at DESC LIMIT $(LIMIT);"

.PHONY: signals-score
signals-score: ## Latest score snapshot from DB
	@echo "$(BLUE)=== Latest Signal Score ($(FLOW_SYMBOL)) ===$(NC)"
	@$(PSQL) -c "SELECT underlying, timestamp AT TIME ZONE 'America/New_York' AS time_et, direction, composite_score, normalized_score, components FROM signal_scores WHERE underlying='$(FLOW_SYMBOL)' ORDER BY timestamp DESC LIMIT 1;"

.PHONY: signals-score-history
signals-score-history: ## Score history from DB
	@$(eval LIMIT ?= 100)
	@echo "$(BLUE)=== Signal Score History ($(FLOW_SYMBOL), limit=$(LIMIT)) ===$(NC)"
	@$(PSQL) -c "SELECT underlying, timestamp AT TIME ZONE 'America/New_York' AS time_et, direction, composite_score, normalized_score FROM signal_scores WHERE ORDER BY timestamp DESC LIMIT $(LIMIT);"

.PHONY: signals-vol-expansion
signals-vol-expansion: ## Latest volatility-expansion score (0-100) from signal_component_scores
	@echo "$(BLUE)=== Volatility Expansion Signal ($(FLOW_SYMBOL)) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			underlying, \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') AS time, \
			ROUND(clamped_score::numeric * 100, 1) AS score, \
			CASE WHEN clamped_score > 0 THEN 'bullish' WHEN clamped_score < 0 THEN 'bearish' ELSE 'neutral' END AS direction, \
			ROUND(clamped_score::numeric, 4) AS clamped_score, \
			context_values \
		FROM signal_component_scores \
		WHERE underlying = '$(FLOW_SYMBOL)' \
		  AND component_name = 'vol_expansion' \
		ORDER BY timestamp DESC \
		LIMIT 1;"

# =============================================================================
# Signal Engine — Logs
# =============================================================================

.PHONY: signals-logs-cycles
signals-logs-cycles: ## Show completed Signal Engine cycles
	@echo "$(BLUE)=== Signal Engine Cycle History ===$(NC)"
	@sudo journalctl -u $(SIGNALS_SERVICE) -n 2000 --no-pager | grep -i "SignalEngineService cycle" | tail -50

# =============================================================================
# API Signals — Endpoint Tests
# =============================================================================

.PHONY: api-test-signals
api-test-signals: ## Test active /api/signals endpoints
	@echo "$(BLUE)=== Testing /api/signals Endpoints ===$(NC)"
	@echo ""
	@echo "$(GREEN)Live Signals/Trades:$(NC)"
	@curl -s "http://localhost:8000/api/signals/trades-live" | python3 -m json.tool
	@echo ""
	@echo "$(GREEN)History:$(NC)"
	@curl -s "http://localhost:8000/api/signals/trades-history?limit=20" | python3 -m json.tool
	@echo ""
	@echo "$(GREEN)Latest Score:$(NC)"
	@curl -s "http://localhost:8000/api/signals/score?underlying=SPY" | python3 -m json.tool

.PHONY: api-test-vol-signals
api-test-vol-signals: ## Test /api/signals/advanced/vol-expansion endpoint
	@echo "$(BLUE)=== Testing /api/signals/advanced/vol-expansion ===$(NC)"
	@curl -s "http://localhost:8000/api/signals/advanced/vol-expansion?symbol=SPY" | python3 -m json.tool

.PHONY: api-test-signals-summary
api-test-signals-summary: ## Quick one-liner status for trade + history summary
	@echo "$(BLUE)=== Signals Summary ===$(NC)"
	@curl -s "http://localhost:8000/api/signals/trades-live" 2>/dev/null 		| python3 -c 'import sys,json; d=json.load(sys.stdin); print(f"open_trades={d.get('count')}")' 		|| echo "(no live data yet)"
	@curl -s "http://localhost:8000/api/signals/trades-history?limit=50" 2>/dev/null 		| python3 -c 'import sys,json; d=json.load(sys.stdin); s=d.get("summary",{}); print(f"trades={s.get('total_trades')} wins={s.get('wins')} losses={s.get('losses')} total_pnl={s.get('total_pnl')}")' 		|| echo "(no history data yet)"

# =============================================================================
# Data Quality
# =============================================================================

.PHONY: gaps
gaps: ## Check for data gaps in underlying quotes
	@echo "$(BLUE)=== Data Gaps (>5 minutes) ===$(NC)"
	@$(PSQL) -c "\
		WITH time_gaps AS ( \
			SELECT \
				timestamp AT TIME ZONE 'America/New_York' as current_time, \
				LAG(timestamp AT TIME ZONE 'America/New_York') OVER (ORDER BY timestamp) as prev_time, \
				EXTRACT(EPOCH FROM (timestamp - LAG(timestamp) OVER (ORDER BY timestamp)))/60 as gap_minutes \
			FROM underlying_quotes \
			WHERE timestamp > NOW() - INTERVAL '7 days' \
		) \
		SELECT \
			prev_time, \
			current_time, \
			ROUND(gap_minutes::numeric, 1) as gap_minutes \
		FROM time_gaps \
		WHERE gap_minutes > 5 \
		ORDER BY current_time DESC \
		LIMIT 20;"

.PHONY: gaps-today
gaps-today: ## Today's data gaps
	@echo "$(BLUE)=== Today's Data Gaps ===$(NC)"
	@$(PSQL) -c "\
		WITH time_gaps AS ( \
			SELECT \
				timestamp AT TIME ZONE 'America/New_York' as curr_time, \
				LAG(timestamp AT TIME ZONE 'America/New_York') OVER (ORDER BY timestamp) as prev_time, \
				EXTRACT(EPOCH FROM (timestamp - LAG(timestamp) OVER (ORDER BY timestamp)))/60 as gap_minutes \
			FROM underlying_quotes \
			WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE \
		) \
		SELECT \
			TO_CHAR(prev_time, 'HH24:MI') as from_time, \
			TO_CHAR(curr_time, 'HH24:MI') as to_time, \
			ROUND(gap_minutes::numeric, 1) as gap_minutes \
		FROM time_gaps \
		WHERE gap_minutes > 2 \
		ORDER BY curr_time;"

.PHONY: quality
quality: ## Data quality report
	@echo "$(BLUE)=== Data Quality Report ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			'Underlying' as data_type, \
			COUNT(*) as total_records, \
			COUNT(*) FILTER (WHERE up_volume = 0 AND down_volume = 0) as zero_volume_records, \
			COUNT(*) FILTER (WHERE close = 0) as zero_price_records, \
			ROUND(AVG(EXTRACT(EPOCH FROM (updated_at - timestamp))), 2) as avg_lag_seconds \
		FROM underlying_quotes \
		WHERE timestamp > NOW() - INTERVAL '24 hours' \
		UNION ALL \
		SELECT \
			'Options', \
			COUNT(*), \
			COUNT(*) FILTER (WHERE volume = 0), \
			COUNT(*) FILTER (WHERE last = 0), \
			ROUND(AVG(EXTRACT(EPOCH FROM (updated_at - timestamp))), 2) \
		FROM option_chains \
		WHERE timestamp > NOW() - INTERVAL '24 hours';"

# =============================================================================
# Data Management
# =============================================================================

.PHONY: clear-data
clear-data: ## Clear all data from tables (keeps schema)
	@echo "$(RED)⚠️  WARNING: This will delete ALL data from tables!$(NC)"
	@read -p "Are you sure? Type 'yes' to confirm: " confirm; \
	if [ "$$confirm" = "yes" ]; then \
		echo "$(YELLOW)Clearing all data...$(NC)"; \
		$(PSQL) -c "TRUNCATE TABLE underlying_quotes, option_chains, gex_summary, gex_by_strike, flow_contract_facts, flow_by_contract, flow_smart_money, max_pain_oi_snapshot, max_pain_oi_snapshot_expiration RESTART IDENTITY CASCADE;"; \
		echo "$(GREEN)✅ All data cleared$(NC)"; \
	else \
		echo "$(RED)❌ Aborted$(NC)"; \
	fi

.PHONY: clear-options
clear-options: ## Clear only option chains data
	@echo "$(YELLOW)Clearing option chains...$(NC)"
	@$(PSQL) -c "TRUNCATE TABLE option_chains RESTART IDENTITY CASCADE;"
	@echo "$(GREEN)✅ Option chains cleared$(NC)"

.PHONY: clear-underlying
clear-underlying: ## Clear only underlying quotes
	@echo "$(YELLOW)Clearing underlying quotes...$(NC)"
	@$(PSQL) -c "TRUNCATE TABLE underlying_quotes RESTART IDENTITY CASCADE;"
	@echo "$(GREEN)✅ Underlying quotes cleared$(NC)"

# =============================================================================
# Database Schema Management
# =============================================================================

.PHONY: symbol-add
symbol-add: ## Upsert into symbols table (required: SYMBOL; optional: NAME, ASSET_TYPE, IS_ACTIVE)
	@echo "$(BLUE)=== Upserting symbol into symbols table ===$(NC)"
	@if [ -z "$(SYMBOL)" ]; then \
		echo "$(RED)❌ SYMBOL is required$(NC)"; \
		echo "Usage: make symbol-add SYMBOL=SPY NAME='SPDR S&P 500 ETF' ASSET_TYPE=ETF IS_ACTIVE=true"; \
		exit 1; \
	fi
	@SYMBOL_UPPER="$$(echo '$(SYMBOL)' | tr '[:lower:]' '[:upper:]')"; \
	ASSET_UPPER="$$(echo '$(or $(ASSET_TYPE),EQUITY)' | tr '[:lower:]' '[:upper:]')"; \
	ACTIVE_VAL='$(or $(IS_ACTIVE),true)'; \
	if [ "$$ASSET_UPPER" != "EQUITY" ] && [ "$$ASSET_UPPER" != "INDEX" ] && [ "$$ASSET_UPPER" != "ETF" ]; then \
		echo "$(RED)❌ ASSET_TYPE must be one of: EQUITY, INDEX, ETF$(NC)"; \
		exit 1; \
	fi; \
	if [ "$$ACTIVE_VAL" != "true" ] && [ "$$ACTIVE_VAL" != "false" ]; then \
		echo "$(RED)❌ IS_ACTIVE must be true or false$(NC)"; \
		exit 1; \
	fi; \
	$(PSQL) -c "\
		INSERT INTO symbols (symbol, name, asset_type, is_active) \
		VALUES ('$$SYMBOL_UPPER', NULLIF('$(NAME)', ''), '$$ASSET_UPPER', $$ACTIVE_VAL) \
		ON CONFLICT (symbol) DO UPDATE SET \
			name = EXCLUDED.name, \
			asset_type = EXCLUDED.asset_type, \
			is_active = EXCLUDED.is_active, \
			updated_at = NOW();"; \
	echo "$(GREEN)✅ Upserted symbol $$SYMBOL_UPPER$(NC)"

# schema.sql is full of `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` on hot
# tables (underlying_quotes, option_chains, gex_summary, ...).  The IF NOT
# EXISTS does not spare the lock: every one of them takes ACCESS EXCLUSIVE
# even when the column is already there.  If any open transaction has read
# the table, the ALTER waits -- and every query that arrives after it queues
# behind the waiting ALTER, readers and the ingestion INSERTs alike.  On
# 14 Oct a tradeworkz transaction 80 minutes old held underlying_quotes, and
# the apply froze ingestion and the API for nine minutes until cancelled.
#
# Two guards:
#   * lock_timeout bounds each statement's lock wait, so the worst a busy
#     table costs production is SCHEMA_LOCK_TIMEOUT of queueing, after which
#     the apply aborts and names the holders.  Statements before the failing
#     one are committed (psql runs autocommit) and schema.sql is idempotent,
#     so rerunning is safe.  SCHEMA_LOCK_TIMEOUT=0 disables the bound.
#   * the pre-flight also refuses on any transaction open longer than
#     SCHEMA_XACT_MAX_AGE, active or idle in transaction -- the holder that
#     the old "query running >5s" test could not see, because each of its
#     statements is short.  Aborted transactions hold no locks and have a
#     NULL xact_start, so they do not trip it.
SCHEMA_LOCK_TIMEOUT ?= 5s
SCHEMA_XACT_MAX_AGE ?= 30 seconds
SCHEMA_BUSY_WHERE = datname = current_database() AND pid <> pg_backend_pid() \
	AND ((state = 'active' AND now() - query_start > interval '5 seconds') \
	  OR (wait_event_type = 'Lock' AND now() - query_start > interval '1 second') \
	  OR (now() - xact_start > interval '$(SCHEMA_XACT_MAX_AGE)'))
SCHEMA_SESSIONS = SELECT pid, state, wait_event_type, now() - xact_start AS xact_age, \
	now() - query_start AS query_age, application_name, client_addr, backend_start, \
	substr(regexp_replace(query, '\s+', ' ', 'g'), 1, 100) AS query FROM pg_stat_activity
SCHEMA_BUSY_LIST = $(SCHEMA_SESSIONS) WHERE $(SCHEMA_BUSY_WHERE) ORDER BY xact_start NULLS LAST
# After a lock timeout the holder can be any open transaction, however young.
SCHEMA_OPEN_XACTS = $(SCHEMA_SESSIONS) WHERE datname = current_database() \
	AND pid <> pg_backend_pid() AND xact_start IS NOT NULL ORDER BY xact_start

.PHONY: schema-apply
schema-apply: ## Apply schema (idempotent; aborts on DB contention, lock waits capped at SCHEMA_LOCK_TIMEOUT — FORCE=yes skips the pre-flight only)
	@echo "$(BLUE)=== Applying Database Schema ===$(NC)"
	@echo "$(YELLOW)Pre-flight: checking for long-running queries, old transactions, lock waits...$(NC)"
	@BUSY_COUNT=$$($(PSQL) -tA -c "SELECT COUNT(*) FROM pg_stat_activity WHERE $(SCHEMA_BUSY_WHERE)" | tr -d '[:space:]'); \
	if [ -z "$$BUSY_COUNT" ]; then \
		echo "$(RED)❌ Pre-flight check could not query pg_stat_activity (DB unreachable?). Aborting.$(NC)"; \
		exit 1; \
	fi; \
	if [ "$$BUSY_COUNT" -gt 0 ]; then \
		echo "$(RED)❌ $$BUSY_COUNT session(s) active >5s, waiting on locks >1s, or in a transaction older than $(SCHEMA_XACT_MAX_AGE):$(NC)"; \
		$(PSQL) -P pager=off -c "$(SCHEMA_BUSY_LIST);"; \
		if [ "$$FORCE" = "yes" ]; then \
			echo "$(YELLOW)⚠️  Proceeding anyway because FORCE=yes was passed (lock waits still capped at $(SCHEMA_LOCK_TIMEOUT)).$(NC)"; \
		else \
			echo "$(YELLOW)Wait for the sessions above to finish, or rerun with: make schema-apply FORCE=yes$(NC)"; \
			exit 1; \
		fi; \
	else \
		echo "$(GREEN)✓ No long-running queries, old transactions or lock waits — proceeding.$(NC)"; \
	fi
	@echo "$(YELLOW)Running schema.sql on $(DB_HOST) (lock_timeout=$(SCHEMA_LOCK_TIMEOUT))...$(NC)"
	@if PGOPTIONS='-c lock_timeout=$(SCHEMA_LOCK_TIMEOUT)' PGPASSFILE=~/.pgpass psql -h $(DB_HOST) -p $(DB_PORT) -U $(DB_USER) -d $(DB_NAME) -v ON_ERROR_STOP=1 -f setup/database/schema.sql; then \
		:; \
	else \
		echo ""; \
		echo "$(RED)❌ schema.sql stopped at the error above.$(NC)"; \
		echo "$(YELLOW)If it says 'canceling statement due to lock timeout', another session holds that table.$(NC)"; \
		echo "$(YELLOW)Open transactions, oldest first (the holder is usually the top row):$(NC)"; \
		$(PSQL) -P pager=off -c "$(SCHEMA_OPEN_XACTS);"; \
		echo "$(YELLOW)Everything before the failing statement is committed and schema.sql is idempotent:$(NC)"; \
		echo "$(YELLOW)rerun make schema-apply once the holder finishes (or restart the service that owns it).$(NC)"; \
		exit 1; \
	fi
	@echo ""
	@echo "$(GREEN)✅ Schema applied successfully$(NC)"
	@echo ""
	@echo "$(BLUE)Verifying tables and views...$(NC)"
	@$(PSQL) -c "\
		SELECT 'Tables:' as type, COUNT(*) as count FROM pg_tables WHERE schemaname = 'public' \
		UNION ALL \
		SELECT 'Views:', COUNT(*) FROM pg_views WHERE schemaname = 'public' \
		UNION ALL \
		SELECT 'Indexes:', COUNT(*) FROM pg_indexes WHERE schemaname = 'public';"

# `make pull` exists because a bare `git pull` skips the database side of
# the deploy — schema.sql lives in version control but no git hook re-runs
# it on update.  That's how a stale `unusual_volume_spikes` view shipped
# without `up_volume`/`down_volume` (commit 2a69be1) silently broke
# /api/technicals/volume-spikes for canonical symbols until someone re-ran
# `make schema-apply` by hand.  This target wraps pull + schema-apply so
# the schema can't drift again, and reminds the operator to restart
# services when Python code changes too.
.PHONY: pull
pull: ## git pull --ff-only + make schema-apply (use after pulling new commits)
	@echo "$(BLUE)=== Pulling latest from origin ===$(NC)"
	@git pull --ff-only
	@echo ""
	@if [ -e "$(ENGINE_BOX_MARKER)" ]; then \
		echo "$(YELLOW)Engine box: the schema is applied from the web box (make pull there first), so not here.$(NC)"; \
	else \
		$(MAKE) --no-print-directory schema-apply; \
	fi
	@echo ""
	@echo "$(YELLOW)Note: if files under src/ changed in this pull, restart the affected services on this box:$(NC)"
	@echo "  sudo systemctl restart $(SERVICES_STOP_ORDER)"
	@$(if $(ENGINES_HERE),true,echo "  (the engines run on the engine box: make pull there too, then make services-restart there)")

.PHONY: schema-verify
schema-verify: ## Verify schema components exist
	@echo "$(BLUE)=== Schema Verification ===$(NC)"
	@echo ""
	@echo "$(GREEN)Tables:$(NC)"
	@$(PSQL) -c "\
		SELECT tablename FROM pg_tables \
		WHERE schemaname = 'public' \
		ORDER BY tablename;"
	@echo ""
	@echo "$(GREEN)Views:$(NC)"
	@$(PSQL) -c "\
		SELECT viewname FROM pg_views \
		WHERE schemaname = 'public' \
		ORDER BY viewname;"
	@echo ""
	@echo "$(GREEN)Functions:$(NC)"
	@$(PSQL) -c "\
		SELECT routine_name FROM information_schema.routines \
		WHERE routine_schema = 'public' \
		ORDER BY routine_name;"

.PHONY: schema-backup
schema-backup: ## Backup current schema to file
	@echo "$(BLUE)=== Backing Up Schema ===$(NC)"
	@BACKUP_FILE="setup/database/schema_backup_$$(date +%Y%m%d_%H%M%S).sql"; \
	echo "$(YELLOW)Creating backup: $$BACKUP_FILE$(NC)"; \
	PGPASSFILE=~/.pgpass pg_dump -h $(DB_HOST) -p $(DB_PORT) -U $(DB_USER) -d $(DB_NAME) --schema-only -f $$BACKUP_FILE; \
	echo "$(GREEN)✅ Schema backed up to $$BACKUP_FILE$(NC)"


# =============================================================================
# Cutover rehearsal database
# =============================================================================
# A throwaway database on the SAME instance as production, so a candidate
# market-data feed can be run through the REAL ingestion path for a full
# session without writing a single row into the live tables.
# See docs/compliance/cutover-checklist-2026-09.md (gate G2).
#
# These targets exist to remove two footguns that both bit during the
# ThetaData rehearsal:
#
#   1. ~/.pgpass matches PER LINE on host:port:database:user. A rehearsal
#      database is a second database on the same instance with the same host,
#      port and user, so the production line does not cover it -- only the
#      database field differs, and that is enough to miss. psql then falls
#      back to an interactive prompt, which hangs a scripted target. Hence -w
#      on SHADOW_PSQL, a connection check in shadow-create, and shadow-pgpass
#      to copy the line across. (Connection details still come from .env like
#      every other target here, so the port is always present.)
#
#   2. DB_NAME must be passed as a MAKE ARGUMENT, never as an environment
#      variable. This Makefile does `-include .env`, and a variable set in an
#      included makefile beats one inherited from the environment -- so
#      `DB_NAME=zerogex_shadow make schema-apply` silently applies to
#      PRODUCTION, while `make schema-apply DB_NAME=zerogex_shadow` is right.
#      The Python side is the opposite: src/config.py calls load_dotenv()
#      without override=True, so there the environment wins, which is why
#      shadow-run exports DB_NAME instead of passing it to make.
SHADOW_DB ?= zerogex_shadow
SHADOW_PROVIDER ?= thetadata_mv

# Same string as PSQL above, pointed at the rehearsal database.
#
# -w is deliberate. ~/.pgpass matches per line on host:port:database:user, so
# the production line does NOT cover a second database on the same instance --
# only the database field differs, and that is enough to miss. Without -w psql
# silently falls back to an interactive prompt, which hangs a scripted target
# and reads as "the credentials are broken" rather than "add one .pgpass line".
# With -w it fails at once and shadow-create says to run shadow-pgpass.
SHADOW_PSQL = PGPASSFILE=~/.pgpass psql -w "sslmode=require host=$(DB_HOST) port=$(DB_PORT) user=$(DB_USER) dbname=$(SHADOW_DB) keepalives=1 keepalives_idle=30 keepalives_interval=10 keepalives_count=3"

# DB_HOST inside a regex: dots are metacharacters, so escape them before the
# grep/sed below match a ~/.pgpass line against it.
SHADOW_HOST_RE = $(subst .,\.,$(DB_HOST))

# Midnight of today's ET session expressed in UTC (same convention as the
# flow-coverage queries above).
SHADOW_DAY_START = (DATE_TRUNC('day', (NOW() AT TIME ZONE 'America/New_York'))) AT TIME ZONE 'America/New_York'

# Every shadow-* target runs this first. A typo that left SHADOW_DB empty or
# equal to DB_NAME would point a rehearsal at production.
.PHONY: shadow-guard
shadow-guard:
	@if [ -z "$(SHADOW_DB)" ] || [ "$(SHADOW_DB)" = "$(DB_NAME)" ]; then \
		echo "$(RED)❌ SHADOW_DB is empty or equals the production database ($(DB_NAME)). Refusing.$(NC)"; \
		exit 1; \
	fi

.PHONY: shadow-pgpass
shadow-pgpass: shadow-guard ## Copy the production ~/.pgpass line onto the rehearsal database name (password is never printed)
	@test -f ~/.pgpass || { \
		echo "$(RED)❌ ~/.pgpass does not exist.$(NC)"; exit 1; }
	@if grep -qs "^$(SHADOW_HOST_RE):$(DB_PORT):$(SHADOW_DB):$(DB_USER):" ~/.pgpass; then \
		echo "$(GREEN)✓ ~/.pgpass already has a line for $(SHADOW_DB)$(NC)"; \
		exit 0; \
	fi; \
	if ! grep -qs "^$(SHADOW_HOST_RE):$(DB_PORT):$(DB_NAME):$(DB_USER):" ~/.pgpass; then \
		echo "$(RED)❌ No ~/.pgpass line matches $(DB_HOST):$(DB_PORT):$(DB_NAME):$(DB_USER)$(NC)"; \
		echo "$(YELLOW)Nothing to copy from. Add a line by hand -- the format is$(NC)"; \
		echo "$(YELLOW)  host:port:database:user:password$(NC)"; \
		echo "$(YELLOW)  $(DB_HOST):$(DB_PORT):$(SHADOW_DB):$(DB_USER):<password>$(NC)"; \
		exit 1; \
	fi; \
	TMP=$$(mktemp ~/.pgpass.shadowXXXXXX) || exit 1; \
	sed -n "s|^$(SHADOW_HOST_RE):$(DB_PORT):$(DB_NAME):$(DB_USER):|$(DB_HOST):$(DB_PORT):$(SHADOW_DB):$(DB_USER):|p" \
		~/.pgpass > "$$TMP" && cat "$$TMP" >> ~/.pgpass; \
	RC=$$?; rm -f "$$TMP"; \
	[ $$RC -eq 0 ] || exit $$RC; \
	chmod 600 ~/.pgpass; \
	echo "$(GREEN)✅ Added a ~/.pgpass line for $(SHADOW_DB) (password copied, never printed)$(NC)"

.PHONY: shadow-create
shadow-create: shadow-guard ## Create the cutover-rehearsal database and apply schema.sql to it
	@echo "$(BLUE)=== Rehearsal database $(SHADOW_DB) on $(DB_HOST) ===$(NC)"
	@EXISTS=$$($(PSQL) -tA -c "SELECT 1 FROM pg_database WHERE datname = '$(SHADOW_DB)'" | tr -d '[:space:]'); \
	if [ "$$EXISTS" = "1" ]; then \
		echo "$(YELLOW)✓ $(SHADOW_DB) already exists — keeping it$(NC)"; \
	else \
		$(PSQL) -c "CREATE DATABASE $(SHADOW_DB)" || exit 1; \
		echo "$(GREEN)✅ Created $(SHADOW_DB)$(NC)"; \
	fi
	@$(SHADOW_PSQL) -tAc "SELECT 1" >/dev/null 2>&1 || { \
		echo "$(RED)❌ $(SHADOW_DB) exists but there is no password for it.$(NC)"; \
		echo "$(YELLOW)~/.pgpass matches per line on host:port:database:user. The line for$(NC)"; \
		echo "$(YELLOW)$(DB_NAME) does not cover $(SHADOW_DB) -- only the database field differs,$(NC)"; \
		echo "$(YELLOW)and that is enough to miss. Copy it across, then rerun:$(NC)"; \
		echo "$(YELLOW)    make shadow-pgpass && make shadow-create$(NC)"; \
		exit 1; \
	}
	@$(MAKE) --no-print-directory schema-apply DB_NAME=$(SHADOW_DB)

# Re-reads the WHOLE of .env in the shell, literally, and exports it over
# whatever make inherited.
#
# `-include .env` parses that file AS A MAKEFILE, so every `$$` in it is a
# variable reference: `SYMBOL_ALIASES=SPX=$$SPXW.X,NDX=$$NDXP.X` becomes
# `SPX=PXW.X,NDX=DXP.X`, because `$$S` and `$$N` are (empty) make variables.
# Then `export` pushes those mangled values into every child.
#
# Fixing one variable is not enough -- the first attempt read INGEST_UNDERLYINGS
# as text and the run still came up with PXW.X, because on this deployment the
# `$$` symbols live in SYMBOL_ALIASES, one resolution step later. Anything in
# .env carrying a `$$` is affected, so this loads all of it rather than naming
# variables one at a time.
#
# Deliberately a shell loop and not `load_dotenv()`: systemd's EnvironmentFile
# sets these literally, python-dotenv interpolates `$${VAR}`, and the rehearsal
# has to behave like production rather than like a second loader. Production
# never saw any of this, because systemd does no expansion.
#
# The loader `export`s unconditionally, so it OVERWRITES anything already in
# the environment: `INGEST_UNDERLYINGS=SPY make shadow-run` is silently
# ignored and you get .env's full symbol list while believing you narrowed it.
# SHADOW_UNDERLYINGS exists because of that -- it is applied AFTER the loader,
# which is the only place it can win, and the banner says so when it is set.
#
# Narrowing matters for more than convenience. TradeStation caps concurrent
# streams per account at nominally 10 and production alone approaches it
# (docs/design/api-gateway-architecture.md), so a second TradeStation engine
# on all four symbols doubles the load on a cap whose exhaustion is not
# header-observable and whose symptom is a stream that dies inside 30s --
# the 2026-06 incident. A one-symbol arm costs 2-3 streams instead of ~10.
.PHONY: shadow-run
shadow-run: shadow-guard ## Run ingestion into the rehearsal DB on the candidate feed. Vars: SHADOW_PROVIDER, FLOW_CLASSIFIER=tick, SHADOW_UNDERLYINGS=SPY, SHADOW_LOG, DEBUG=1
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "$(BLUE)CUTOVER REHEARSAL — feed=$(SHADOW_PROVIDER)  db=$(SHADOW_DB)  classifier=$(or $(FLOW_CLASSIFIER),quote [default])$(NC)"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo "Production ingestion keeps running untouched; this writes only to $(SHADOW_DB)."
	@echo "$(YELLOW)Note: VIX and VXN follow this run's feed (they resolve through$(NC)"
	@echo "$(YELLOW)VOLATILITY_INDEX_PROVIDER, which falls back to the deployment$(NC)"
	@echo "$(YELLOW)feed when unset). The ES/NQ futures ingester is TradeStation-only$(NC)"
	@echo "$(YELLOW)with no provider seam, so this run consumes TradeStation quota$(NC)"
	@echo "$(YELLOW)for futures whatever the candidate feed is.$(NC)"
	@echo "Leave it running for a full session, then run: make shadow-compare"
	@echo "$(BLUE)================================================================================$(NC)"
	@echo ""
	@test -f .env || { echo "$(RED)❌ .env not found$(NC)"; exit 1; }
	@set -e; \
	while IFS= read -r line || [ -n "$$line" ]; do \
		case "$$line" in ""|"#"*) continue ;; esac; \
		line=$${line#export }; \
		case "$$line" in *=*) ;; *) continue ;; esac; \
		key=$${line%%=*}; \
		val=$$(printf '%s' "$${line#*=}" | sed -e 's/^"\(.*\)"$$/\1/' -e "s/^'\(.*\)'$$/\1/"); \
		export "$$key=$$val"; \
	done < .env; \
	$(if $(SHADOW_UNDERLYINGS),export INGEST_UNDERLYINGS='$(SHADOW_UNDERLYINGS)'; ) \
	if [ -z "$$INGEST_UNDERLYINGS" ]; then \
		echo "$(RED)❌ INGEST_UNDERLYINGS is not set in .env$(NC)"; exit 1; \
	fi; \
	LOG=$${SHADOW_LOG:-$$HOME/shadow-run-$$(date +%F).log}; \
	echo "Underlyings:    $$INGEST_UNDERLYINGS$(if $(SHADOW_UNDERLYINGS), $(YELLOW)<- NARROWED by SHADOW_UNDERLYINGS; .env has more$(NC))"; \
	echo "Symbol aliases: $$SYMBOL_ALIASES"; \
	echo "$(YELLOW)Both lines must show the \$$ on index symbols. Missing means mangled.$(NC)"; \
	echo "Logging to:     $$LOG"; \
	echo ""; \
	{ \
		echo "=== shadow-run $$(date -Is) feed=$(SHADOW_PROVIDER) db=$(SHADOW_DB) ==="; \
		echo "Underlyings:    $$INGEST_UNDERLYINGS"; \
		echo "Symbol aliases: $$SYMBOL_ALIASES"; \
	} >> "$$LOG"; \
	DB_NAME=$(SHADOW_DB) MARKET_DATA_PROVIDER=$(SHADOW_PROVIDER) \
		$(if $(FLOW_CLASSIFIER),FLOW_CLASSIFIER=$(FLOW_CLASSIFIER)) \
		$(VENV_PYTHON) -m src.ingestion.main_engine $(if $(DEBUG),--debug) \
		2>&1 | tee -a "$$LOG"

.PHONY: shadow-log
shadow-log: shadow-guard ## Follow today's rehearsal log (Ctrl-C stops following, not the run)
	@LOG=$${SHADOW_LOG:-$$HOME/shadow-run-$$(date +%F).log}; \
	if [ ! -f "$$LOG" ]; then \
		echo "$(YELLOW)No log yet at $$LOG$(NC)"; exit 1; \
	fi; \
	echo "$(BLUE)=== $$LOG ($$(wc -l < "$$LOG") lines) -- Ctrl-C stops FOLLOWING, not the run ===$(NC)"; \
	tail -f "$$LOG"

# The counterpart to shadow-run's Ctrl-C, which has now twice failed to stop a
# rehearsal. The supervisor's handler terminates its children and then joins
# them with NO timeout, so one worker stuck in a retry backoff (NDX on
# 2026-10-12, up to the 120s restart cap) holds the whole shutdown open and the
# terminal just looks hung. Hand-rolling the kill loop under that pressure is
# exactly when someone reaches for `pkill -f main_engine`.
#
# So: NEVER pattern-match the module name to kill. Production runs the same
# module, as the same user, on the same box. The ONLY thing separating a
# rehearsal process from the live service is DB_NAME in its environment, so
# that is what this matches on -- whole-line, fixed-string, against
# /proc/<pid>/environ. Workers are forked (not spawned), so they inherit the
# parent's DB_NAME and match alongside it.
#
# Signals go to the supervisor AND every worker directly, so a stuck child dies
# whether or not its parent's join ever returns. SIGTERM first: the worker's
# handler drops out of its poll and the `finally` path flushes the last minute
# of volume and closes the pool, so an impatient SIGKILL costs real rows.
# Anything still alive after the grace window is killed -- a worker wedged in a
# backoff sleep has nothing buffered to lose.
SHADOW_STOP_GRACE ?= 30

.PHONY: shadow-stop
shadow-stop: shadow-guard ## Stop the rehearsal run and ONLY the rehearsal (production is untouched). Vars: SHADOW_STOP_GRACE=30, DRY_RUN=1
	@PIDS=""; \
	for p in $$(pgrep -f 'src\.ingestion\.main_engine' 2>/dev/null); do \
		[ "$$p" = "$$$$" ] && continue; \
		if tr '\0' '\n' < /proc/$$p/environ 2>/dev/null | grep -qxF 'DB_NAME=$(SHADOW_DB)'; then \
			PIDS="$$PIDS $$p"; \
		fi; \
	done; \
	PIDS=$$(echo $$PIDS); \
	if [ -z "$$PIDS" ]; then \
		echo "$(YELLOW)No rehearsal processes running (nothing has DB_NAME=$(SHADOW_DB)). Nothing to stop.$(NC)"; \
		exit 0; \
	fi; \
	echo "$(BLUE)=== rehearsal processes — DB_NAME=$(SHADOW_DB) ===$(NC)"; \
	ps -o pid,ppid,etime,rss,args -p "$$(echo $$PIDS | tr ' ' ',')" 2>/dev/null | cut -c1-120 || true; \
	echo ""; \
	if [ -n "$(DRY_RUN)" ]; then \
		echo "$(YELLOW)DRY_RUN set — would SIGTERM:$$PIDS$(NC)"; \
		echo "$(YELLOW)Rerun without DRY_RUN to stop them.$(NC)"; \
		exit 0; \
	fi; \
	echo "$(BLUE)SIGTERM ->$$PIDS   (up to $(SHADOW_STOP_GRACE)s to flush)$(NC)"; \
	for p in $$PIDS; do kill -TERM "$$p" 2>/dev/null || true; done; \
	W=0; \
	while [ "$$W" -lt "$(SHADOW_STOP_GRACE)" ]; do \
		ALIVE=""; \
		for p in $$PIDS; do \
			case "$$(ps -o stat= -p "$$p" 2>/dev/null | tr -d ' \n')" in \
				""|Z*) ;; \
				*) ALIVE="$$ALIVE $$p" ;; \
			esac; \
		done; \
		[ -z "$$ALIVE" ] && break; \
		sleep 1; W=$$((W+1)); \
	done; \
	if [ -n "$$ALIVE" ]; then \
		echo "$(YELLOW)Still alive after $(SHADOW_STOP_GRACE)s:$$ALIVE — SIGKILL$(NC)"; \
		for p in $$ALIVE; do kill -KILL "$$p" 2>/dev/null || true; done; \
		sleep 2; \
	fi; \
	LEFT=""; \
	for p in $$PIDS; do \
		case "$$(ps -o stat= -p "$$p" 2>/dev/null | tr -d ' \n')" in \
			""|Z*) ;; \
			*) LEFT="$$LEFT $$p" ;; \
		esac; \
	done; \
	if [ -n "$$LEFT" ]; then \
		echo "$(RED)❌ Would not die:$$LEFT. Check them by hand, matching on DB_NAME — never on the module name.$(NC)"; \
		exit 1; \
	fi; \
	echo "$(GREEN)✅ Rehearsal stopped. Production ingestion was never signalled.$(NC)"; \
	echo "The tmux window and $${SHADOW_LOG:-$$HOME/shadow-run-$$(date +%F).log} are untouched."; \
	echo "$(BLUE)Next: make shadow-compare  &&  make shadow-compare-flow$(NC)"

.PHONY: shadow-status
shadow-status: shadow-guard ## One-screen answer to "is the rehearsal healthy right now?"
	@LOG=$${SHADOW_LOG:-$$HOME/shadow-run-$$(date +%F).log}; \
	echo "$(BLUE)=== rehearsal status ===$(NC)"; \
	if tmux has-session -t shadow 2>/dev/null; then \
		echo "$(GREEN)✓ tmux session 'shadow' exists$(NC)"; \
	else \
		echo "$(YELLOW)• no tmux session named 'shadow'$(NC)"; \
	fi; \
	N=0; \
	for p in $$(pgrep -f 'src\.ingestion\.main_engine' 2>/dev/null); do \
		if tr '\0' '\n' < /proc/$$p/environ 2>/dev/null | grep -qx 'DB_NAME=$(SHADOW_DB)'; then \
			N=$$((N+1)); \
		fi; \
	done; \
	echo "  rehearsal processes: $$N"; \
	if [ -f "$$LOG" ]; then \
		echo "  log: $$LOG ($$(du -h "$$LOG" | cut -f1), $$(wc -l < "$$LOG") lines)"; \
		RUNS=$$(grep -c '^=== shadow-run ' "$$LOG" 2>/dev/null); \
		START=$$(grep -n '^=== shadow-run ' "$$LOG" 2>/dev/null | tail -1 | cut -d: -f1); \
		if [ -n "$$START" ]; then \
			echo "  counting the LAST start only (run $$RUNS of $$RUNS in this file)"; \
		else \
			START=1; \
			echo "$(YELLOW)  no run header found; counting the whole file$(NC)"; \
		fi; \
		echo "  initialized: $$(tail -n +$$START "$$LOG" | grep -c 'Streaming initialized')"; \
		ERRS=$$(tail -n +$$START "$$LOG" | grep -c ' - ERROR - '); \
		echo "  errors:      $$ERRS"; \
		if [ "$$ERRS" -gt 0 ]; then \
			echo "$(BLUE)--- distinct errors in this run ---$(NC)"; \
			tail -n +$$START "$$LOG" | grep ' - ERROR - ' \
				| sed 's/.*ERROR - //' | cut -c1-110 \
				| sort | uniq -c | sort -rn | head -5; \
		fi; \
		echo "$(BLUE)--- last 3 lines ---$(NC)"; \
		tail -3 "$$LOG"; \
	else \
		echo "$(YELLOW)  no log at $$LOG$(NC)"; \
	fi

.PHONY: shadow-compare
shadow-compare: shadow-guard ## Side-by-side coverage for today's ET session: production vs rehearsal DB (gate G2 evidence)
	@echo "$(BLUE)=== option_chains — today's ET session ===$(NC)"
	@echo "$(GREEN)PRODUCTION ($(DB_NAME)):$(NC)"
	@$(PSQL) -c "\
		SELECT underlying, COUNT(*) AS row_count, \
		       COUNT(DISTINCT option_symbol) AS contracts, \
		       COUNT(DISTINCT expiration) AS expirations, \
		       ROUND(100.0 * COUNT(*) FILTER (WHERE open_interest > 0) \
		             / NULLIF(COUNT(*), 0), 1) AS oi_pct, \
		       MIN(timestamp AT TIME ZONE 'America/New_York') AS first_et, \
		       MAX(timestamp AT TIME ZONE 'America/New_York') AS last_et \
		FROM option_chains WHERE timestamp >= $(SHADOW_DAY_START) \
		GROUP BY underlying ORDER BY underlying;"
	@echo "$(GREEN)REHEARSAL ($(SHADOW_DB)):$(NC)"
	@$(SHADOW_PSQL) -c "\
		SELECT underlying, COUNT(*) AS row_count, \
		       COUNT(DISTINCT option_symbol) AS contracts, \
		       COUNT(DISTINCT expiration) AS expirations, \
		       ROUND(100.0 * COUNT(*) FILTER (WHERE open_interest > 0) \
		             / NULLIF(COUNT(*), 0), 1) AS oi_pct, \
		       MIN(timestamp AT TIME ZONE 'America/New_York') AS first_et, \
		       MAX(timestamp AT TIME ZONE 'America/New_York') AS last_et \
		FROM option_chains WHERE timestamp >= $(SHADOW_DAY_START) \
		GROUP BY underlying ORDER BY underlying;"
	@echo ""
	@echo "$(BLUE)=== option VOLUME — today's ET session ===$(NC)"
	@echo "$(YELLOW)traded_pct counts CONTRACTS that traded; option_volume is the$(NC)"
	@echo "$(YELLOW)contracts weighted by size. A shortfall in the first that does$(NC)"
	@echo "$(YELLOW)not show in the second is thin strikes, and does not move flow.$(NC)"
	@echo "$(GREEN)PRODUCTION ($(DB_NAME)):$(NC)"
	@$(PSQL) -c "\
		WITH latest AS ( \
		  SELECT DISTINCT ON (option_symbol) underlying, option_symbol, volume \
		  FROM option_chains WHERE timestamp >= $(SHADOW_DAY_START) \
		  ORDER BY option_symbol, timestamp DESC \
		) \
		SELECT underlying, COUNT(*) AS contracts, \
		       COUNT(*) FILTER (WHERE volume > 0) AS traded, \
		       ROUND(100.0 * COUNT(*) FILTER (WHERE volume > 0) \
		             / NULLIF(COUNT(*), 0), 1) AS traded_pct, \
		       SUM(volume) AS option_volume \
		FROM latest GROUP BY underlying ORDER BY underlying;"
	@echo "$(GREEN)REHEARSAL ($(SHADOW_DB)):$(NC)"
	@$(SHADOW_PSQL) -c "\
		WITH latest AS ( \
		  SELECT DISTINCT ON (option_symbol) underlying, option_symbol, volume \
		  FROM option_chains WHERE timestamp >= $(SHADOW_DAY_START) \
		  ORDER BY option_symbol, timestamp DESC \
		) \
		SELECT underlying, COUNT(*) AS contracts, \
		       COUNT(*) FILTER (WHERE volume > 0) AS traded, \
		       ROUND(100.0 * COUNT(*) FILTER (WHERE volume > 0) \
		             / NULLIF(COUNT(*), 0), 1) AS traded_pct, \
		       SUM(volume) AS option_volume \
		FROM latest GROUP BY underlying ORDER BY underlying;"
	@echo ""
	@echo "$(BLUE)=== underlying_quotes — today's ET session ===$(NC)"
	@echo "$(GREEN)PRODUCTION ($(DB_NAME)):$(NC)"
	@$(PSQL) -c "\
		SELECT symbol, COUNT(*) AS bars, \
		       COUNT(DISTINCT DATE_TRUNC('minute', timestamp)) \
		         FILTER (WHERE (timestamp AT TIME ZONE 'America/New_York')::time \
		                       >= TIME '09:30' \
		                   AND (timestamp AT TIME ZONE 'America/New_York')::time \
		                       <  TIME '16:00') AS rth_minutes, \
		       SUM(COALESCE(volume, up_volume + down_volume)) AS total_volume, \
		       COUNT(*) FILTER (WHERE up_volume IS NULL OR down_volume IS NULL) AS no_updown, \
		       MIN(timestamp AT TIME ZONE 'America/New_York') AS first_et, \
		       MAX(timestamp AT TIME ZONE 'America/New_York') AS last_et \
		FROM underlying_quotes WHERE timestamp >= $(SHADOW_DAY_START) \
		GROUP BY symbol ORDER BY symbol;"
	@echo "$(GREEN)REHEARSAL ($(SHADOW_DB)):$(NC)"
	@$(SHADOW_PSQL) -c "\
		SELECT symbol, COUNT(*) AS bars, \
		       COUNT(DISTINCT DATE_TRUNC('minute', timestamp)) \
		         FILTER (WHERE (timestamp AT TIME ZONE 'America/New_York')::time \
		                       >= TIME '09:30' \
		                   AND (timestamp AT TIME ZONE 'America/New_York')::time \
		                       <  TIME '16:00') AS rth_minutes, \
		       SUM(COALESCE(volume, up_volume + down_volume)) AS total_volume, \
		       COUNT(*) FILTER (WHERE up_volume IS NULL OR down_volume IS NULL) AS no_updown, \
		       MIN(timestamp AT TIME ZONE 'America/New_York') AS first_et, \
		       MAX(timestamp AT TIME ZONE 'America/New_York') AS last_et \
		FROM underlying_quotes WHERE timestamp >= $(SHADOW_DAY_START) \
		GROUP BY symbol ORDER BY symbol;"
	@echo ""
	@echo "$(BLUE)=== vix_bars / vxn_bars -- today's ET session ===$(NC)"
	@echo "$(YELLOW)off_grid is the number that matters. Under TradeStation these are$(NC)"
	@echo "$(YELLOW)finished 5-minute bars; the provider sends a mark every few seconds$(NC)"
	@echo "$(YELLOW)and the ingester folds each one into its bucket. Any off_grid row$(NC)"
	@echo "$(YELLOW)means that folding did not happen, and the table is filling up with$(NC)"
	@echo "$(YELLOW)one row per poll. flat counts candles with no body or wicks: a few$(NC)"
	@echo "$(YELLOW)are normal (the first and last bucket of a run are partial), most$(NC)"
	@echo "$(YELLOW)of them are not. Expect ~78 rth_bars on a full session.$(NC)"
	@echo "$(GREEN)PRODUCTION ($(DB_NAME)):$(NC)"
	@$(PSQL) -c "\
		SELECT 'VIX' AS idx, COUNT(*) AS bars, \
		       COUNT(*) FILTER (WHERE (timestamp AT TIME ZONE 'America/New_York')::time \
		                              >= TIME '09:30' \
		                          AND (timestamp AT TIME ZONE 'America/New_York')::time \
		                              <  TIME '16:00') AS rth_bars, \
		       COUNT(*) FILTER (WHERE EXTRACT(EPOCH FROM timestamp)::bigint % 300 <> 0) \
		         AS off_grid, \
		       COUNT(*) FILTER (WHERE open = high AND high = low AND low = close) AS flat, \
		       ROUND(MIN(close), 2) AS low_close, ROUND(MAX(close), 2) AS high_close, \
		       MIN(timestamp AT TIME ZONE 'America/New_York') AS first_et, \
		       MAX(timestamp AT TIME ZONE 'America/New_York') AS last_et \
		FROM vix_bars WHERE timestamp >= $(SHADOW_DAY_START) \
		UNION ALL \
		SELECT 'VXN', COUNT(*), \
		       COUNT(*) FILTER (WHERE (timestamp AT TIME ZONE 'America/New_York')::time \
		                              >= TIME '09:30' \
		                          AND (timestamp AT TIME ZONE 'America/New_York')::time \
		                              <  TIME '16:00'), \
		       COUNT(*) FILTER (WHERE EXTRACT(EPOCH FROM timestamp)::bigint % 300 <> 0), \
		       COUNT(*) FILTER (WHERE open = high AND high = low AND low = close), \
		       ROUND(MIN(close), 2), ROUND(MAX(close), 2), \
		       MIN(timestamp AT TIME ZONE 'America/New_York'), \
		       MAX(timestamp AT TIME ZONE 'America/New_York') \
		FROM vxn_bars WHERE timestamp >= $(SHADOW_DAY_START) ORDER BY 1;"
	@echo "$(GREEN)REHEARSAL ($(SHADOW_DB)):$(NC)"
	@$(SHADOW_PSQL) -c "\
		SELECT 'VIX' AS idx, COUNT(*) AS bars, \
		       COUNT(*) FILTER (WHERE (timestamp AT TIME ZONE 'America/New_York')::time \
		                              >= TIME '09:30' \
		                          AND (timestamp AT TIME ZONE 'America/New_York')::time \
		                              <  TIME '16:00') AS rth_bars, \
		       COUNT(*) FILTER (WHERE EXTRACT(EPOCH FROM timestamp)::bigint % 300 <> 0) \
		         AS off_grid, \
		       COUNT(*) FILTER (WHERE open = high AND high = low AND low = close) AS flat, \
		       ROUND(MIN(close), 2) AS low_close, ROUND(MAX(close), 2) AS high_close, \
		       MIN(timestamp AT TIME ZONE 'America/New_York') AS first_et, \
		       MAX(timestamp AT TIME ZONE 'America/New_York') AS last_et \
		FROM vix_bars WHERE timestamp >= $(SHADOW_DAY_START) \
		UNION ALL \
		SELECT 'VXN', COUNT(*), \
		       COUNT(*) FILTER (WHERE (timestamp AT TIME ZONE 'America/New_York')::time \
		                              >= TIME '09:30' \
		                          AND (timestamp AT TIME ZONE 'America/New_York')::time \
		                              <  TIME '16:00'), \
		       COUNT(*) FILTER (WHERE EXTRACT(EPOCH FROM timestamp)::bigint % 300 <> 0), \
		       COUNT(*) FILTER (WHERE open = high AND high = low AND low = close), \
		       ROUND(MIN(close), 2), ROUND(MAX(close), 2), \
		       MIN(timestamp AT TIME ZONE 'America/New_York'), \
		       MAX(timestamp AT TIME ZONE 'America/New_York') \
		FROM vxn_bars WHERE timestamp >= $(SHADOW_DAY_START) ORDER BY 1;"

.PHONY: shadow-compare-flow
shadow-compare-flow: shadow-guard ## Diff the PUBLISHED flow figure per minute: production vs rehearsal (DAY=YYYY-MM-DD, UNDERLYING, VERBOSE=1)
	@echo "$(BLUE)=== Published flow, per one-minute bucket ===$(NC)"
	@echo "$(YELLOW)Production runs the quote test; the rehearsal runs whatever$(NC)"
	@echo "$(YELLOW)FLOW_CLASSIFIER its shadow-run was started with. Same feed on$(NC)"
	@echo "$(YELLOW)both means the only variable is the METHOD.$(NC)"
	@echo "$(YELLOW)Compares the INPUT to order_flow_imbalance / tape_flow_bias,$(NC)"
	@echo "$(YELLOW)not the rendered signal -- shadow-run runs ingestion only.$(NC)"
	@echo ""
	@D=$${DAY:-$$(TZ=America/New_York date +%F)}; \
		START=$$(date -d "TZ=\"America/New_York\" $$D 09:30" -u +%Y-%m-%dT%H:%M:%SZ); \
		END=$$(date -d "TZ=\"America/New_York\" $$D 16:00" -u +%Y-%m-%dT%H:%M:%SZ); \
		BACK=$$(TZ=America/New_York date -d "$$START" +"%Y-%m-%d %H:%M"); \
		if [ "$$BACK" != "$$D 09:30" ]; then \
			echo "$(RED)❌ Session bounds did not convert: $$START reads back as $$BACK ET, not $$D 09:30.$(NC)"; \
			echo "$(YELLOW)Refusing to compare a window that is not the ET cash session.$(NC)"; \
			exit 1; \
		fi; \
		echo "ET session $$D 09:30-16:00  ->  $$START .. $$END"; \
		$(VENV_PYTHON) -m src.tools.shadow_flow_compare \
			$(if $(DB_NAME),--production-db '$(DB_NAME)') --shadow-db "$(SHADOW_DB)" \
			--session-start "$$START" --session-end "$$END" \
			$(if $(UNDERLYING),--underlying '$(UNDERLYING)') \
			$(if $(VERBOSE),--verbose)

.PHONY: shadow-psql
shadow-psql: shadow-guard ## Open an interactive psql session against the rehearsal database
	@$(SHADOW_PSQL)

.PHONY: shadow-drop
shadow-drop: shadow-guard ## Drop the rehearsal database. Pass CONFIRM=yes.
	@if [ "$(CONFIRM)" != "yes" ]; then \
		echo "$(YELLOW)Dry run. This would: DROP DATABASE $(SHADOW_DB) on $(DB_HOST)$(NC)"; \
		echo "$(YELLOW)Rerun with: make shadow-drop CONFIRM=yes$(NC)"; \
		exit 0; \
	fi; \
	$(PSQL) -c "\
		SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
		WHERE datname = '$(SHADOW_DB)' AND pid <> pg_backend_pid();" >/dev/null; \
	$(PSQL) -c "DROP DATABASE IF EXISTS $(SHADOW_DB)" || exit 1; \
	echo "$(GREEN)✅ Dropped $(SHADOW_DB)$(NC)"
# Refresh per-symbol normalizer rows so signal saturation tracks real
# magnitude distributions instead of falling back to env-var defaults.
# Override SYMBOLS / WINDOW_DAYS to scope the refresh.
NORMALIZER_SYMBOLS ?=
NORMALIZER_WINDOW_DAYS ?= 20

.PHONY: normalizer-cache-refresh
normalizer-cache-refresh: ## Recompute component_normalizer_cache p05/p50/p95/std (run nightly)
	@echo "$(BLUE)=== Refreshing component_normalizer_cache ===$(NC)"
	@$(PY) -m src.tools.normalizer_cache_refresh \
		$(if $(NORMALIZER_SYMBOLS),--symbols $(NORMALIZER_SYMBOLS)) \
		--window-days $(NORMALIZER_WINDOW_DAYS)

.PHONY: normalizer-cache-dry-run
normalizer-cache-dry-run: ## Compute distributions without writing (preview only)
	@echo "$(BLUE)=== Normalizer Cache (dry-run) ===$(NC)"
	@$(PY) -m src.tools.normalizer_cache_refresh \
		$(if $(NORMALIZER_SYMBOLS),--symbols $(NORMALIZER_SYMBOLS)) \
		--window-days $(NORMALIZER_WINDOW_DAYS) --dry-run

.PHONY: gex-historical-stats-refresh
gex-historical-stats-refresh: ## Recompute gex_historical_stats percentile bands (run nightly)
	@echo "$(BLUE)=== Refreshing gex_historical_stats ===$(NC)"
	@$(PY) -m src.tools.gex_historical_stats_refresh \
		$(if $(GEX_HIST_SYMBOLS),--symbols $(GEX_HIST_SYMBOLS))

.PHONY: gex-historical-stats-dry-run
gex-historical-stats-dry-run: ## Compute gex_historical_stats distributions without writing
	@echo "$(BLUE)=== gex_historical_stats (dry-run) ===$(NC)"
	@$(PY) -m src.tools.gex_historical_stats_refresh \
		$(if $(GEX_HIST_SYMBOLS),--symbols $(GEX_HIST_SYMBOLS)) --dry-run

# Measured odds a gamma wall gives way once price reaches it, per symbol.
# Nightly, after gex-historical-stats-refresh. The levels surfaces read this
# so a call wall can carry its own hit rate instead of implying one -- S&P
# walls and Nasdaq walls are not the same object and the product should not
# present them as if they were. See docs/design/wall-break-odds.md.
.PHONY: wall-break-stats-refresh
wall-break-stats-refresh: ## Recompute wall_break_stats break curves (run nightly)
	@echo "$(BLUE)=== Refreshing wall_break_stats ===$(NC)"
	@$(PY) -m src.tools.wall_break_stats_refresh \
		$(if $(WALL_BREAK_SYMBOLS),--symbols $(WALL_BREAK_SYMBOLS)) \
		$(if $(WALL_BREAK_WINDOW),--window $(WALL_BREAK_WINDOW))

.PHONY: wall-break-stats-dry-run
wall-break-stats-dry-run: ## Measure wall break curves without writing
	@echo "$(BLUE)=== wall_break_stats (dry-run) ===$(NC)"
	@$(PY) -m src.tools.wall_break_stats_refresh \
		$(if $(WALL_BREAK_SYMBOLS),--symbols $(WALL_BREAK_SYMBOLS)) \
		$(if $(WALL_BREAK_WINDOW),--window $(WALL_BREAK_WINDOW)) --dry-run

# Read-only re-validation of the relative gamma-flip thresholds after the
# 7106711 flip redefinition. Splits persisted gex_summary.flip_distance at
# the deploy boundary (NORMALIZER_DEPLOY_CUTOFF) and reports the gate
# firing-rate shift. Writes nothing; safe any time. Override scope with
# GAMMA_FLIP_SYMBOL / GAMMA_FLIP_WINDOW_DAYS.
GAMMA_FLIP_SYMBOL ?= SPY
GAMMA_FLIP_WINDOW_DAYS ?= 30
# Optional: restrict the POST era to one settled flip definition (e.g.
# the 62c70df prod-deploy instant) so a still-moving flip calc can't mix
# definitions in the comparison. Blank = single split at the deploy cutoff.
GAMMA_FLIP_STABLE_SINCE ?=

.PHONY: gamma-flip-revalidate
gamma-flip-revalidate: ## Re-validate relative gamma-flip thresholds vs post-deploy data (read-only)
	@echo "$(BLUE)=== Gamma-flip threshold re-validation ($(GAMMA_FLIP_SYMBOL)) ===$(NC)"
	@$(PY) -m src.tools.gamma_flip_revalidation \
		--underlying $(GAMMA_FLIP_SYMBOL) \
		--window-days $(GAMMA_FLIP_WINDOW_DAYS) \
		$(if $(GAMMA_FLIP_STABLE_SINCE),--stable-since $(GAMMA_FLIP_STABLE_SINCE))

.PHONY: vol-scale-regrade-report
vol-scale-regrade-report: ## Backtest the corrected vol-grade range/σ scale vs stored history (read-only). Vars: VOL_SYMBOL (optional), VOL_JSON (optional out path)
	@echo "$(BLUE)=== Vol-scale regrade backtest (read-only) ===$(NC)"
	@$(PY) -m src.tools.vol_scale_regrade_report \
		$(if $(VOL_SYMBOL),--symbol $(VOL_SYMBOL)) \
		$(if $(VOL_JSON),--json $(VOL_JSON))

.PHONY: regime-regrade-report
regime-regrade-report: ## Backtest the corrected dealer-gamma regime vs stored history (read-only). Vars: REGIME_SYMBOL (optional), REGIME_JSON (optional out path)
	@echo "$(BLUE)=== Regime regrade backtest (read-only) ===$(NC)"
	@$(PY) -m src.tools.regime_regrade_report \
		$(if $(REGIME_SYMBOL),--symbol $(REGIME_SYMBOL)) \
		$(if $(REGIME_JSON),--json $(REGIME_JSON))

.PHONY: weather-base-rates
weather-base-rates: ## Base-rate report for Gamma Weather states -- lift, not hit rate (read-only). Vars: WEATHER_SYMBOL, WEATHER_SESSIONS, WEATHER_HORIZON, WEATHER_CONFIRM, WEATHER_SINCE, WEATHER_EXTENSION, WEATHER_JSON (all optional)
	@echo "$(BLUE)=== Gamma Weather base rates (read-only) ===$(NC)"
	@$(PY) -m src.tools.gamma_weather_base_rates \
		$(if $(WEATHER_SYMBOL),--symbol $(WEATHER_SYMBOL)) \
		$(if $(WEATHER_SESSIONS),--sessions $(WEATHER_SESSIONS)) \
		$(if $(WEATHER_HORIZON),--horizon-minutes $(WEATHER_HORIZON)) \
		$(if $(WEATHER_CONFIRM),--confirm-bars $(WEATHER_CONFIRM)) \
		$(if $(WEATHER_SINCE),--since $(WEATHER_SINCE)) \
		$(if $(WEATHER_EXTENSION),--extension $(WEATHER_EXTENSION)) \
		$(if $(WEATHER_JSON),--json $(WEATHER_JSON))

# Override SYMBOLS to scope; the snapshot covers current + prior session
# (everything /api/flow/series can request).
FLOW_SERIES_SYMBOLS ?= SPY

.PHONY: futures-backfill
futures-backfill: ## Backfill historical 1-min ES/NQ bars into futures_quotes. SYMBOLS=SPX,NDX START=YYYY-MM-DD END=YYYY-MM-DD [DRY_RUN=yes]
	@echo "$(BLUE)=== Futures Backfill (futures_quotes) ===$(NC)"
	@echo "$(YELLOW)SYMBOLS takes the CASH INDEX (SPX,NDX); the mapped future is$(NC)"
	@echo "$(YELLOW)resolved via INDEX_FUTURES_MAP and rows land under the index key.$(NC)"
	@echo "$(YELLOW)RAISE FUTURES_BARS_RETENTION_DAYS FIRST -- the ingester prunes past$(NC)"
	@echo "$(YELLOW)it and cannot tell a backfilled bar from a streamed one.$(NC)"
	@$(PY) -m src.tools.futures_backfill \
		--symbols "$(or $(SYMBOLS),SPX,NDX)" \
		--start $(START) \
		--end $(END) \
		$(if $(filter yes,$(DRY_RUN)),--dry-run)

.PHONY: probe-option-batches
probe-option-batches: ## Find the option-quote batch size TradeStation still answers. UNDERLYING=SPY SIZES=1,10,50,100 REPEAT=1
	@echo "$(BLUE)=== Option quote batch probe ===$(NC)"
	@$(PY) -m src.tools.probe_option_quote_batches \
		--underlying $(or $(UNDERLYING),SPY) \
		$(if $(SIZES),--sizes $(SIZES),) \
		$(if $(REPEAT),--repeat $(REPEAT),) \
		$(if $(CREDENTIAL),--credential $(CREDENTIAL),)

.PHONY: ts-whoami
ts-whoami: ## Which TradeStation USERNAME is TRADESTATION_REFRESH_TOKEN for? (market-data entitlements attach to the user, not the app)
	@echo "$(BLUE)=== TradeStation identity ===$(NC)"
	@$(PY) -m src.tools.tradestation_whoami

.PHONY: flow-series-backfill
flow-series-backfill: ## Backfill flow_series_5min (current + prior session) before flipping FLOW_SERIES_USE_SNAPSHOT
	@echo "$(BLUE)=== Backfilling flow_series_5min ===$(NC)"
	@$(PY) -m src.tools.flow_series_5min_backfill --symbols $(FLOW_SERIES_SYMBOLS)

# Run this ONCE, SOON, after `make schema-apply` creates hedging_flow_5min.
# Every session older than the engine's first write exists only in
# flow_contract_facts, which db-prune deletes at DATA_RETENTION_DAYS — so the
# reachable history shrinks by a day per day until this has run. Afterwards it
# is only a repair tool: the engine keeps the table current by itself.
# Idempotent; DAYS=<n> to narrow, DRY_RUN=1 to list the sessions first.
.PHONY: hedging-flow-backfill
hedging-flow-backfill: ## Seed hedging_flow_5min history from retained flow facts (run once, soon — the source is on a DATA_RETENTION_DAYS clock)
	@echo "$(BLUE)=== Backfilling hedging_flow_5min ===$(NC)"
	@$(PY) -m src.tools.hedging_flow_5min_backfill --symbols $(FLOW_SERIES_SYMBOLS) \
		$(if $(DAYS),--days $(DAYS),) $(if $(DRY_RUN),--dry-run,)

# Same mandate as the target above and the same clock, on the other half of
# the Gamma Weather header. gamma_regime_5min is built from gex_by_strike,
# which db-prune deletes at DATA_RETENTION_DAYS; the retention-exempt archive
# carries no open interest, so a session that ages out cannot be rebuilt from
# anything. Heavy on the database (~82 chain reads per symbol-session), so
# prefer outside market hours; --sleep spaces the sessions out.
.PHONY: gamma-regime-backfill
gamma-regime-backfill: ## Seed gamma_regime_5min history from retained per-strike chains (run once, soon — same DATA_RETENTION_DAYS clock)
	@echo "$(BLUE)=== Backfilling gamma_regime_5min ===$(NC)"
	@$(PY) -m src.tools.gamma_regime_5min_backfill --symbols $(FLOW_SERIES_SYMBOLS) \
		$(if $(DAYS),--days $(DAYS),) $(if $(START),--start $(START),) \
		$(if $(END),--end $(END),) $(if $(SLEEP),--sleep $(SLEEP),) \
		$(if $(DRY_RUN),--dry-run,)

# The engine stamps typical_move_30m once per refresh call, with until =
# session_end. Live that is the newest bar, so it is causal. The backfill
# writes a whole past session in one call, so every bar on a backfilled day
# carries a median that includes that day's afternoon. This recomputes it per
# bar, which is the correct value for a live-written bar too, so the default
# range is the whole table and a second run changes nothing.
.PHONY: gamma-regime-fix-typical-move
gamma-regime-fix-typical-move: ## Recompute gamma_regime_5min.typical_move_30m causally, one bar at a time
	@echo "$(BLUE)=== Recomputing typical_move_30m causally ===$(NC)"
	@$(PY) -m src.tools.gamma_regime_typical_move_repair \
		$(if $(SYMBOLS),--symbols $(SYMBOLS),) $(if $(START),--start $(START),) \
		$(if $(END),--end $(END),) $(if $(DRY_RUN),--dry-run,)

# Verification gate for phase-1 -> phase-2: diff the snapshot against the
# live CTE row-for-row. DSN is auto-derived from the same DB_* vars
# schema-apply uses (.env), authenticating via ~/.pgpass exactly like the
# PSQL target. Override with FLOW_SERIES_PARITY_DSN=... for an ad-hoc DB.
FLOW_SERIES_PARITY_DSN ?=
FLOW_SERIES_PARITY_SYMBOL ?= SPY
FLOW_SERIES_PARITY_SESSION ?= prior

.PHONY: flow-series-parity
flow-series-parity: ## Diff flow_series_5min vs the live CTE (auto-uses DB_* from .env; override FLOW_SERIES_PARITY_DSN=...)
	@echo "$(BLUE)=== flow_series_5min parity vs live CTE ===$(NC)"
	@DSN="$(FLOW_SERIES_PARITY_DSN)"; \
	if [ -z "$$DSN" ]; then \
		DSN="postgresql://$(DB_USER)@$(DB_HOST):$(DB_PORT)/$(DB_NAME)?sslmode=require"; \
		echo "$(YELLOW)Auto-derived DSN from .env DB_*: $$DSN$(NC)"; \
	fi; \
	PGPASSFILE="$${PGPASSFILE:-$$HOME/.pgpass}" \
		FLOW_SERIES_PARITY_DSN="$$DSN" \
		FLOW_SERIES_PARITY_SYMBOL="$(FLOW_SERIES_PARITY_SYMBOL)" \
		FLOW_SERIES_PARITY_SESSION="$(FLOW_SERIES_PARITY_SESSION)" \
		$(PY) -m pytest tests/test_flow_series_parity.py -m integration --no-cov -q

# The hedging twin. Unlike flow-series-parity this one SEEDS its own synthetic
# session under a sentinel symbol — which is what lets it run against a scratch
# database with no market data, and also why it does NOT auto-derive the DSN
# from .env the way its sibling does.
#
# That difference is the whole point of the guard below. flow-series-parity
# only reads, so defaulting to the configured database is harmless
# convenience. This one writes, and the first time it was run it inherited the
# sibling's auto-derive, pointed at production, and left a sentinel row in
# `symbols` behind (the fixture cleans up fully now, but the target should not
# have aimed there in the first place). Name the database you mean.
HEDGING_FLOW_PARITY_SYMBOL ?= ZZTEST

.PHONY: hedging-flow-parity
hedging-flow-parity: ## Diff hedging_flow_5min vs the live CTE, + the convergence and 0DTE guarantees. SEEDS DATA — requires an explicit HEDGING_FLOW_PARITY_DSN=... (use a scratch DB)
	@echo "$(BLUE)=== hedging_flow_5min parity vs live CTE ===$(NC)"
	@if [ -z "$(HEDGING_FLOW_PARITY_DSN)" ]; then \
		echo "$(RED)Refusing to run: HEDGING_FLOW_PARITY_DSN is not set.$(NC)"; \
		echo "$(YELLOW)This harness SEEDS a synthetic session, so it must never"; \
		echo "silently inherit the .env database the way flow-series-parity does."; \
		echo ""; \
		echo "Point it at a scratch database with schema.sql applied:"; \
		echo "  make hedging-flow-parity HEDGING_FLOW_PARITY_DSN=postgresql://user@host:5432/scratch$(NC)"; \
		exit 1; \
	fi
	@PGPASSFILE="$${PGPASSFILE:-$$HOME/.pgpass}" \
		HEDGING_FLOW_PARITY_DSN="$(HEDGING_FLOW_PARITY_DSN)" \
		HEDGING_FLOW_PARITY_SYMBOL="$(HEDGING_FLOW_PARITY_SYMBOL)" \
		$(PY) -m pytest tests/test_hedging_flow_snapshot_sql.py -m integration --no-cov -q

# The carry harness. Same posture as hedging-flow-parity and for the same
# reason: it SEEDS a synthetic session (under its own sentinel symbol, which it
# also removes), so it must never silently inherit the .env database.
GAMMA_FLIP_CARRY_SYMBOL ?= ZZFLIP

.PHONY: gamma-flip-carry-sql
gamma-flip-carry-sql: ## Run the gamma-flip observation query against real rows (missing window vs measured NULL). SEEDS DATA — requires an explicit GAMMA_FLIP_CARRY_DSN=... (use a scratch DB)
	@echo "$(BLUE)=== gamma_flip observation query vs real rows ===$(NC)"
	@if [ -z "$(GAMMA_FLIP_CARRY_DSN)" ]; then \
		echo "$(RED)Refusing to run: GAMMA_FLIP_CARRY_DSN is not set.$(NC)"; \
		echo "$(YELLOW)This harness SEEDS gex_summary rows, so it must name the"; \
		echo "database it means rather than inheriting the .env one."; \
		echo ""; \
		echo "Point it at a scratch database with schema.sql applied:"; \
		echo "  make gamma-flip-carry-sql GAMMA_FLIP_CARRY_DSN=postgresql://user@host:5432/scratch$(NC)"; \
		exit 1; \
	fi
	@PGPASSFILE="$${PGPASSFILE:-$$HOME/.pgpass}" \
		GAMMA_FLIP_CARRY_DSN="$(GAMMA_FLIP_CARRY_DSN)" \
		GAMMA_FLIP_CARRY_SYMBOL="$(GAMMA_FLIP_CARRY_SYMBOL)" \
		$(PY) -m pytest tests/test_gamma_flip_carry_sql.py -m integration --no-cov -q

.PHONY: ci-parity
ci-parity: ## End-to-end flow-series parity: apply schema, seed deterministic fixture via incremental writer, run parity test against canonical CTE oracle. Defaults to localhost test DB; override CI_PARITY_DSN=postgres://...
	@DSN="$${CI_PARITY_DSN:-postgresql://zerogex_test:test@localhost:5432/zerogex_test}"; \
	echo "$(BLUE)=== Flow Series Parity (CI-style end-to-end) ===$(NC)"; \
	echo "$(YELLOW)DSN: $$DSN$(NC)"; \
	echo "$(YELLOW)Step 1/3: apply schema$(NC)"; \
	psql "$$DSN" -v ON_ERROR_STOP=1 -q -f setup/database/schema.sql > /tmp/ci_parity_schema.log 2>&1 || \
		{ echo "$(RED)schema apply FAILED -- last 30 lines:$(NC)"; tail -30 /tmp/ci_parity_schema.log; exit 1; }; \
	echo "$(GREEN)  schema applied (notices in /tmp/ci_parity_schema.log)$(NC)"; \
	echo "$(YELLOW)Step 2/3: seed fixture (incremental writer drives flow_series_5min)$(NC)"; \
	FLOW_SERIES_PARITY_DSN="$$DSN" $(PY) -m tests.fixtures.seed_flow_series_parity || exit 1; \
	echo "$(YELLOW)Step 3/3: run parity test (canonical CTE oracle)$(NC)"; \
	FLOW_SERIES_PARITY_DSN="$$DSN" \
		FLOW_SERIES_PARITY_SYMBOL=SPY \
		FLOW_SERIES_PARITY_SESSION=prior \
		$(PY) -m pytest tests/test_flow_series_parity.py -m integration --no-cov -q -o "addopts=" || exit 1; \
	echo "$(GREEN)✅ ci-parity passed$(NC)"

# =============================================================================
# Maintenance
# =============================================================================

.PHONY: vacuum
vacuum: ## Vacuum analyze all tables
	@echo "$(YELLOW)Running VACUUM ANALYZE on all tables...$(NC)"
	@for tbl in $(DB_MAINTAIN_TABLES) $(DB_EXPIRY_PRUNE_TABLES); do \
		echo "  VACUUM ANALYZE $$tbl ..."; \
		$(PSQL) -c "VACUUM ANALYZE $$tbl;" || echo "$(RED)  ⚠️  Failed for $$tbl, continuing...$(NC)"; \
	done
	@echo "$(GREEN)✅ Done$(NC)"

DATA_RETENTION_DAYS ?= 90

# Helper: all tables that hold timestamped data and need regular maintenance.
# Tables subject to DATA_RETENTION_DAYS pruning + VACUUM FULL.
# NOTE: option_chains_archive is INTENTIONALLY EXCLUDED — it is the durable,
# retention-exempt copy that backs the backtesting platform (see
# src/tools/backtest_archive.py and docs/design/backtesting-platform.md). Do
# NOT add it here; doing so would delete exactly the history backtests rely on.
# NOTE: underlying_quotes and gex_summary are ALSO retention-exempt (removed
# 2026-08-25). They are the two snapshot sources the TradeWorkz screen rebuilds
# history from, and pruning them capped every screen at a rolling ~90 days —
# candidate bots were losing validated trades off the back of the window as
# fast as new sessions accrued, so low-frequency strategies could never reach
# a verdict. Both tables are tiny (~1 row/min/symbol ≈ a few hundred K rows a
# year); the bulky per-contract/per-strike tables below stay pruned.
DB_MAINTAIN_TABLES = option_chains gex_by_strike \
	flow_contract_facts flow_by_contract \
	flow_smart_money trade_signals \
	position_optimizer_signals

# Helper: tables pruned by CONTRACT EXPIRATION rather than by row age.
# option_chains_latest holds one row per contract, not a time series -- its
# timestamp means "when this contract last ticked", so the
# DATA_RETENTION_DAYS rule above is the wrong tool twice over: it would
# delete a still-live but quietly-quoted contract, and it lets an expired
# contract linger for 90 days after its last tick. Prune on expiration
# instead; an expired contract's "latest quote" is meaningless and nothing
# reads it. Left OUT of DB_MAINTAIN_TABLES deliberately so it never picks up
# the timestamp DELETE.
DB_EXPIRY_PRUNE_TABLES = option_chains_latest

# Tables that need the VACUUM FULL / REINDEX half of maintenance but NOT the
# DATA_RETENTION_DAYS prune, because something else already owns their
# retention. futures_quotes is pruned by the ingester itself (see
# _futures_retention_days) so that a long ES/NQ backfill can outlive
# DATA_RETENTION_DAYS when an operator asks for it — but it takes constant
# upsert churn and would otherwise never be vacuumed.
#
# hedging_flow_5min is here for a different reason: nothing else owns its
# retention because it is meant to be kept FOREVER. It is the stored form of
# the Hedging Flow page's dated permalinks, and its own source table
# (flow_contract_facts) is pruned above — so putting it in DB_MAINTAIN_TABLES
# would delete exactly the history that exists BECAUSE the source is deleted.
# It still takes upsert churn on every analytics cycle and so still needs the
# vacuum half. Same standing as gex_summary and underlying_quotes, which came
# off the prune list on 2026-08-25.
#
# Distinct from DB_EXPIRY_PRUNE_TABLES above: these are vacuumed only, while
# those are ALSO pruned by db-prune on their expiration column.
DB_VACUUM_EXTRA_TABLES = futures_quotes hedging_flow_5min

.PHONY: db-prune
db-prune: ## Delete data older than DATA_RETENTION_DAYS (default 90)
	@echo "$(YELLOW)Pruning data older than $(DATA_RETENTION_DAYS) days...$(NC)"
	@for tbl in $(DB_MAINTAIN_TABLES); do \
		echo "  Pruning $$tbl ..."; \
		if $(PSQL) -tAc "SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename='$$tbl'" | grep -q 1; then \
			$(PSQL) -c "DELETE FROM $$tbl WHERE timestamp < NOW() - INTERVAL '$(DATA_RETENTION_DAYS) days';"; \
		else \
			echo "    ⚠️  Table $$tbl does not exist, skipping"; \
		fi; \
	done
	@for tbl in $(DB_EXPIRY_PRUNE_TABLES); do \
		echo "  Pruning expired contracts from $$tbl ..."; \
		if $(PSQL) -tAc "SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename='$$tbl'" | grep -q 1; then \
			$(PSQL) -c "DELETE FROM $$tbl WHERE expiration < CURRENT_DATE;"; \
		else \
			echo "    ⚠️  Table $$tbl does not exist, skipping"; \
		fi; \
	done
	@echo "$(GREEN)✅ Prune complete$(NC)"

.PHONY: db-maintain
db-maintain: ## Full maintenance: prune old data, vacuum full, reindex (run with services stopped)
	@echo "$(BLUE)=== Full Database Maintenance ===$(NC)"
	@echo "$(RED)⚠️  This can take several minutes on large databases. Services should be stopped.$(NC)"
	@echo ""
	@echo "$(YELLOW)Step 1/3: Pruning data older than $(DATA_RETENTION_DAYS) days...$(NC)"
	@$(MAKE) db-prune
	@echo ""
	@echo "$(YELLOW)Step 2/3: Running VACUUM FULL + REINDEX per table (reclaims disk space)...$(NC)"
	@for tbl in $(DB_MAINTAIN_TABLES) $(DB_EXPIRY_PRUNE_TABLES) $(DB_VACUUM_EXTRA_TABLES); do \
		if $(PSQL) -tAc "SELECT 1 FROM pg_tables WHERE schemaname='public' AND tablename='$$tbl'" | grep -q 1; then \
			echo "  VACUUM FULL $$tbl ..."; \
			$(PSQL) -c "VACUUM FULL ANALYZE $$tbl;" || echo "$(RED)  ⚠️  VACUUM FULL failed for $$tbl, continuing...$(NC)"; \
			echo "  REINDEX $$tbl ..."; \
			$(PSQL) -c "REINDEX TABLE $$tbl;" || echo "$(RED)  ⚠️  REINDEX failed for $$tbl, continuing...$(NC)"; \
		else \
			echo "  ⚠️  Table $$tbl does not exist, skipping"; \
		fi; \
	done
	@echo ""
	@echo "$(YELLOW)Step 3/3: Updating planner statistics...$(NC)"
	@$(PSQL) -c "ANALYZE;"
	@echo ""
	@echo "$(GREEN)✅ Full maintenance complete$(NC)"
	@$(MAKE) db-size

# After the engine split the timer runs on the web box, so this stops and
# restarts only the API there (SERVICES_*_ORDER leave the engines out). The
# engines stay up on the engine box: at 02:30 ET on a Sunday every one of them
# is idle (their run window is weekdays, and futures reopen at 18:00).
.PHONY: db-maintain-managed
db-maintain-managed: ## Stop services → run db-maintain → restart services (used by zerogex-oa-db-vacuum-full.timer)
	@echo "$(BLUE)=== Managed Full DB Maintenance ===$(NC)"
	@trap 'echo "$(YELLOW)→ Restarting services...$(NC)"; sudo systemctl start $(SERVICES_START_ORDER)' EXIT; \
	echo "$(YELLOW)→ Stopping services for VACUUM FULL...$(NC)"; \
	sudo systemctl stop $(SERVICES_STOP_ORDER); \
	$(MAKE) db-maintain
	@echo "$(GREEN)✅ Managed maintenance complete$(NC)"

.PHONY: db-size
db-size: ## Show sizes for all tables in the database
	@echo "$(BLUE)=== Table Sizes ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			tablename, \
			pg_size_pretty(pg_total_relation_size('public.'||tablename)) AS total_size, \
			pg_size_pretty(pg_relation_size('public.'||tablename)) AS table_size, \
			pg_size_pretty(pg_total_relation_size('public.'||tablename) - pg_relation_size('public.'||tablename)) AS index_size \
		FROM pg_tables \
		WHERE schemaname = 'public' \
		ORDER BY pg_total_relation_size('public.'||tablename) DESC;"

.PHONY: db-prune-legacy
db-prune-legacy: ## Drop obsolete legacy refresh/materialized-view artifacts
	@echo "$(BLUE)=== Pruning legacy materialized-view refresh artifacts ===$(NC)"
	@printf "%s\n" \
		"DROP FUNCTION IF EXISTS refresh_all_materialized_views();" \
		"DROP FUNCTION IF EXISTS refresh_delta_views();" \
		"SELECT 'DROP MATERIALIZED VIEW underlying_quotes_with_deltas CASCADE' WHERE EXISTS (SELECT 1 FROM pg_class WHERE relname = 'underlying_quotes_with_deltas' AND relkind = 'm')" \
		"UNION ALL SELECT 'DROP VIEW underlying_quotes_with_deltas CASCADE' WHERE EXISTS (SELECT 1 FROM pg_class WHERE relname = 'underlying_quotes_with_deltas' AND relkind = 'v')" \
		"UNION ALL SELECT 'DROP MATERIALIZED VIEW option_chains_with_deltas CASCADE' WHERE EXISTS (SELECT 1 FROM pg_class WHERE relname = 'option_chains_with_deltas' AND relkind = 'm')" \
		"UNION ALL SELECT 'DROP VIEW option_chains_with_deltas CASCADE' WHERE EXISTS (SELECT 1 FROM pg_class WHERE relname = 'option_chains_with_deltas' AND relkind = 'v');" \
		"\\gexec" \
		"SELECT 'legacy artifacts pruned' AS status;" \
	| $(PSQL)

.PHONY: db-pin-vs-king-export
db-pin-vs-king-export: ## Export the Pin-vs-GEX-King study CSVs (SPX+QQQ, 90d). Read-only. Writes 3 CSVs into the current directory.
	@echo "$(BLUE)=== Pin Strike vs GEX King study export (read-only) ===$(NC)"
	@echo "$(YELLOW)Writes zerogex_sessions.csv, zerogex_levels.csv and zerogex_bars.csv$(NC)"
	@echo "$(YELLOW)into $$(pwd) via client-side \\copy. Check rows_with_king in the$(NC)"
	@echo "$(YELLOW)sessions file before using the export: max_gamma_strike is nullable$(NC)"
	@echo "$(YELLOW)and never backfilled, so old sessions may not carry the King.$(NC)"
	@$(PSQL) -f setup/database/diagnostics/pin_vs_king_export.sql

.PHONY: db-symbols-audit
db-symbols-audit: ## Read-only audit of malformed symbols rows + the FK-cascade blast radius of deleting them. Nothing is deleted.
	@echo "$(BLUE)=== symbols cleanup audit (read-only) ===$(NC)"
	@echo "$(YELLOW)Flags malformed symbols (not 1-6 uppercase letters) and counts$(NC)"
	@echo "$(YELLOW)the dependent rows a CASCADE delete would remove. Nothing is deleted.$(NC)"
	@$(PSQL) -f setup/database/diagnostics/symbols_cleanup_audit.sql

.PHONY: db-symbols-cleanup
db-symbols-cleanup: ## Delete malformed symbols rows. Dry-run unless CONFIRM=yes; INCLUDE_DATA=yes also CASCADE-deletes rows still holding data.
	@echo "$(BLUE)=== symbols cleanup ===$(NC)"
	@echo "$(YELLOW)Malformed = symbol not matching 1-6 uppercase letters.$(NC)"
	@echo "$(YELLOW)Run 'make db-symbols-audit' first to see dependent-row counts.$(NC)"
	@if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)-- DRY RUN -- malformed rows that are cleanup candidates:$(NC)"; \
		$(PSQL) -c "SELECT symbol, name, asset_type, is_active FROM symbols WHERE symbol !~ '^[A-Z]{1,6}$$' ORDER BY symbol;"; \
		echo "$(YELLOW)Nothing deleted. Re-run with CONFIRM=yes to delete zero-dependent rows;$(NC)"; \
		echo "$(YELLOW)add INCLUDE_DATA=yes to also cascade rows that still hold data.$(NC)"; \
	else \
		if [ "$${INCLUDE_DATA}" = "yes" ]; then INC=true; else INC=false; fi; \
		echo "$(YELLOW)Deleting malformed rows (include_data=$${INC})...$(NC)"; \
		$(PSQL) -v ON_ERROR_STOP=1 -v confirm=yes -v include_data=$${INC} \
			-f setup/database/diagnostics/symbols_cleanup.sql; \
		echo "$(GREEN)✓ symbols cleanup complete$(NC)"; \
	fi

# =============================================================================
# Interactive
# =============================================================================

.PHONY: psql
psql: ## Open PostgreSQL shell
	@$(PSQL)

# =============================================================================
# Futures feed forensics — answering "the NQ/ES chart was delayed" after the fact
# =============================================================================

.PHONY: futures-forensics
futures-forensics: ## Was the ES/NQ chart actually late? Read-only DB forensics. SYMBOL=NDX DATE=2026-09-14 OPEN=08:00 TZ_LOCAL=Europe/London PRE=45 POST=120 LAG_WARN=90 DAYS=7
	@echo "$(BLUE)=== Futures feed forensics ===$(NC)"
	@echo "$(YELLOW)Reads futures_quotes.updated_at, which records when each bar$(NC)"
	@echo "$(YELLOW)LANDED. A reconnect replays barsback and heals its own gap, so$(NC)"
	@echo "$(YELLOW)the series looks whole afterwards — this is what still shows the$(NC)"
	@echo "$(YELLOW)delay. Read-only.$(NC)"
	@echo ""
	@$(PSQL) \
		-v index_symbol=$(or $(SYMBOL),NDX) \
		-v peer_symbol=$(or $(PEER),SPX) \
		-v incident_date=$(or $(DATE),today) \
		-v open_local=$(or $(OPEN),08:00) \
		-v local_tz=$(or $(TZ_LOCAL),Europe/London) \
		-v pre_min=$(or $(PRE),45) \
		-v post_min=$(or $(POST),120) \
		-v lag_warn_sec=$(or $(LAG_WARN),90) \
		-v history_days=$(or $(DAYS),7) \
		-f setup/database/diagnostics/futures_feed_forensics.sql

.PHONY: futures-carry-check
futures-carry-check: ## Is the ES/NQ carry fallback configured right? Compares RISK_FREE_RATE/DIVIDEND_YIELD_BY_SYMBOL against the basis measured from the tape
	@echo "$(BLUE)=== Futures carry configuration check ===$(NC)"
	@echo "$(YELLOW)theoretical_ratio is the basis used whenever no concurrent$(NC)"
	@echo "$(YELLOW)index/futures pair exists — most of the overnight session.$(NC)"
	@echo "$(YELLOW)This prints what the config implies beside what the tape says.$(NC)"
	@echo ""
	@$(VENV_PYTHON) -m src.tools.futures_carry_check

.PHONY: futures-roll-check
futures-roll-check: ## Which contract month is the ES/NQ feed on, and did it splice at a roll? SYMBOL=NDX DAYS=75 JUMP_BPS=25
	@echo "$(BLUE)=== Futures contract / roll check ===$(NC)"
	@echo "$(YELLOW)Answers \"why is our quote different from another platform\":$(NC)"
	@echo "$(YELLOW)a continuous contract rolls to the next quarter and jumps by$(NC)"
	@echo "$(YELLOW)one quarter of carry. Uses the cash index as the control.$(NC)"
	@echo "$(YELLOW)Read-only.$(NC)"
	@echo ""
	@$(PSQL) \
		-v index_symbol=$(or $(SYMBOL),NDX) \
		-v history_days=$(or $(DAYS),75) \
		-v local_tz=$(or $(TZ_LOCAL),America/New_York) \
		-v jump_bps=$(or $(JUMP_BPS),25) \
		-f setup/database/diagnostics/futures_contract_roll.sql

.PHONY: futures-feed-logs
futures-feed-logs: ## Futures ingester journal around a reported delay (reconnects, auth, respawns). SYMBOL=NDX DATE=2026-09-14 OPEN=08:00 TZ_LOCAL=Europe/London PRE=45 POST=120
	@echo "$(BLUE)=== Futures ingester logs ===$(NC)"
	@echo "$(YELLOW)Run futures-forensics FIRST: the journal is capped and often holds$(NC)"
	@echo "$(YELLOW)only hours, while futures_quotes keeps days. See journal-volume.$(NC)"
	@echo ""
	@bin/futures-feed-logs.sh \
		--symbol $(or $(SYMBOL),all) \
		--date $(or $(DATE),today) \
		--open $(or $(OPEN),08:00) \
		--tz $(or $(TZ_LOCAL),Europe/London) \
		--pre $(or $(PRE),45) \
		--post $(or $(POST),120)

# Default symbol set for spread-report. A literal `SPX,NDX,SPY,QQQ` inside
# `$(or ...)` would be read as four arguments and collapse to `SPX`.
SPREAD_REPORT_SYMBOLS := SPX,NDX,SPY,QQQ

# The snapshot audit prints 13 half-hour rows per (symbol, side); four
# symbols would be 104 rows of §2. Keep it to the two index products.
SPREAD_AUDIT_SYMBOLS := SPX,NDX

.PHONY: spread-report
spread-report: ## Have index put spreads actually widened lately? Read-only rollup report. SYMBOLS=SPX,NDX DAYS=60 RECENT=10 BAND=5 DTE=7 SIDE=P SKIP_TODAY=yes
	@echo "$(BLUE)=== Spread regime report ===$(NC)"
	@echo "$(YELLOW)Reads daily_spread_stats and spread_surface_stats — the same$(NC)"
	@echo "$(YELLOW)rollups the Spread Monitor reads, so the figures match the page.$(NC)"
	@echo "$(YELLOW)0DTE is ranked from the surface table, against 0DTE at the same$(NC)"
	@echo "$(YELLOW)time of day: the daily rollup stores ONE scope and cannot answer$(NC)"
	@echo "$(YELLOW)it. Quoted NBBO widths, no sizes. Read-only.$(NC)"
	@echo "$(YELLOW)SKIP_TODAY=yes drops the still-unfrozen session, which is the$(NC)"
	@echo "$(YELLOW)honest setting for 'has this changed lately' — today's row is$(NC)"
	@echo "$(YELLOW)taken at whatever time you run this, the rest froze at 16:00.$(NC)"
	@echo ""
	@$(PSQL) \
		-v symbols=$(or $(SYMBOLS),$(SPREAD_REPORT_SYMBOLS)) \
		-v dte_max=$(or $(DTE),7) \
		-v band=$(or $(BAND),5) \
		-v days=$(or $(DAYS),60) \
		-v recent=$(or $(RECENT),10) \
		-v min_contracts=$(or $(MIN_CONTRACTS),100) \
		-v min_sessions=$(or $(MIN_SESSIONS),8) \
		-v option_type=$(or $(SIDE),P) \
		-v skip_today=$(or $(SKIP_TODAY),no) \
		-f setup/database/diagnostics/spread_regime_report.sql

.PHONY: spread-snapshot-audit
spread-snapshot-audit: ## Is the daily spread rollup representative of its session, or a single noisy draw? SYMBOLS=SPX,NDX DAYS=60 CUT=2026-09-10 DTE=7 BAND=5
	@echo "$(BLUE)=== Spread snapshot audit ===$(NC)"
	@echo "$(YELLOW)daily_spread_stats stores ONE analytics cycle per session --$(NC)"
	@echo "$(YELLOW)the last one before the 16:00 ET close. Every percentile on$(NC)"
	@echo "$(YELLOW)the Spread Monitor's header cards ranks that single draw.$(NC)"
	@echo "$(YELLOW)This checks the draw against the whole session, using the$(NC)"
	@echo "$(YELLOW)intraday surface table as ground truth. Read-only.$(NC)"
	@echo ""
	@$(PSQL) \
		-v symbols=$(or $(SYMBOLS),$(SPREAD_AUDIT_SYMBOLS)) \
		-v dte_max=$(or $(DTE),7) \
		-v band=$(or $(BAND),5) \
		-v days=$(or $(DAYS),60) \
		-v cut=$(or $(CUT),2026-09-10) \
		-v min_contracts=$(or $(MIN_CONTRACTS),100) \
		-f setup/database/diagnostics/spread_snapshot_audit.sql

.PHONY: daily-zero-bid-repair
daily-zero-bid-repair: ## Rewrite daily_spread_stats.zero_bid_pct as a session mean. Dry-run by default; CONFIRM=yes to apply. SYMBOLS=SPX,NDX START= END= DROP_UNCOVERED=yes
	@echo "$(BLUE)=== Daily no-bid repair ===$(NC)"
	@echo "$(YELLOW)The no-bid share climbs through every afternoon, so the one$(NC)"
	@echo "$(YELLOW)sample the daily writer used to take near 16:00 recorded the$(NC)"
	@echo "$(YELLOW)time of day as much as the session. This replaces it with a$(NC)"
	@echo "$(YELLOW)mean over the session's surface buckets -- the same statistic$(NC)"
	@echo "$(YELLOW)the writer now stores, so the percentile window stops mixing$(NC)"
	@echo "$(YELLOW)two definitions. RUN THIS WITH THE DEPLOY, not after it.$(NC)"
	@echo ""
	@$(PY) -m src.tools.daily_zero_bid_repair \
		$(if $(SYMBOLS),--symbols "$(SYMBOLS)",) \
		$(if $(START),--start $(START),) \
		$(if $(END),--end $(END),) \
		$(if $(filter yes,$(DROP_UNCOVERED)),--drop-uncovered,) \
		$(if $(filter yes,$(CONFIRM)),--execute,)

.PHONY: tradeworkz-check
tradeworkz-check: ## Run TradeWorkz accounting invariants (on-demand DB audit)
	@echo "$(BLUE)=== TradeWorkz invariants ===$(NC)"
	@echo "Each check should return 0 rows on a healthy engine."
	@echo "Any rows below are drift — investigate."
	@echo ""
	@$(PSQL) -f setup/database/diagnostics/tradeworkz_invariants.sql

.PHONY: tradeworkz-review
tradeworkz-review: ## Show scale-out ladder activity for the latest session (arming, scaled trades, P&L benefit)
	@echo "$(BLUE)=== TradeWorkz scale-out review ===$(NC)"
	@$(PSQL) -f setup/database/diagnostics/tradeworkz_scale_review.sql

.PHONY: tradeworkz-v6-prescreen
tradeworkz-v6-prescreen: ## v6 pre-screen over an anchored window (START=YYYY-MM-DD END=YYYY-MM-DD, END exclusive; defaults in the SQL): forecast skill, gamma base rates, last-hour momentum, realized range, straddle charged vs paid (read-only SQL)
	@echo "$(BLUE)=== TradeWorkz v6 pre-screen (read-only) ===$(NC)"
	@$(PSQL) $(if $(START),-v start_ts=$(START)) $(if $(END),-v end_ts=$(END)) -f setup/database/diagnostics/tradeworkz_v6_prescreen.sql

.PHONY: tradeworkz-backtest
tradeworkz-backtest: ## Replay bots over history to screen for entry edge (args: ARGS="--days 5 --interval-min 5 --bots id1,id2 --json")
	@echo "$(BLUE)=== TradeWorkz backtest (research screen: 1 contract, scaling OFF, ML neutral) ===$(NC)"
	@$(VENV_PYTHON) -m src.tradeworkz.backtest $(ARGS)

.PHONY: tradeworkz-sweep
tradeworkz-sweep: ## Replay one or more bots across a grid of executions, scored on train/test halves (args: ARGS="--bot id1,id2 --grid debit_exits --days 30")
	@echo "$(BLUE)=== TradeWorkz execution sweep (research: 1 contract, scaling OFF, ML neutral) ===$(NC)"
	@$(VENV_PYTHON) -m src.tools.tw_execution_sweep $(ARGS)

.PHONY: tradeworkz-forward-test
tradeworkz-forward-test: ## Score the forward-test bots' live paper trades against the promotion bar, split by symbol / structure / tuning (args: ARGS="--since 2026-11-13 --bots id1,id2 --json")
	@echo "$(BLUE)=== TradeWorkz forward tests (live paper trades, read-only) ===$(NC)"
	@$(VENV_PYTHON) -m src.tradeworkz.forward_test $(ARGS)

.PHONY: strategy-catalog-audit
strategy-catalog-audit: ## Audit the strategy catalog: bindings, stages, evidence depth, retirement eligibility (args: ARGS="--json --family wall")
	@echo "$(BLUE)=== Strategy catalog audit (source of truth for all three surfaces) ===$(NC)"
	@$(VENV_PYTHON) -m src.strategies.audit $(ARGS)

.PHONY: strategy-catalog-check
strategy-catalog-check: ## Fail if the catalog has integrity problems (for CI / pre-deploy)
	@$(VENV_PYTHON) -m src.strategies.audit --strict >/dev/null && 		echo "$(GREEN)strategy catalog OK$(NC)" || 		{ $(VENV_PYTHON) -m src.strategies.audit | tail -20; exit 1; }

.PHONY: query
query: ## Run custom query (use: make query SQL="SELECT * FROM ...")
	@$(PSQL) -c "$(SQL)"

# =============================================================================
# DB Table Tail — targets generated by DB_TAIL macro (see top of file)
# =============================================================================

# =============================================================================
# Advanced Queries
# =============================================================================

.PHONY: check-streaming
check-streaming: ## Check if data is actively streaming
	@echo "$(BLUE)=== Streaming Health Check ===$(NC)"
	@echo "Latest underlying bar:"
	@$(PSQL) -t -c "\
		SELECT \
			timestamp AT TIME ZONE 'America/New_York' as time_et, \
			AGE(NOW(), timestamp) as age \
		FROM underlying_quotes \
		ORDER BY timestamp DESC \
		LIMIT 1;"
	@echo ""
	@echo "Latest option quote:"
	@$(PSQL) -t -c "\
		SELECT \
			timestamp AT TIME ZONE 'America/New_York' as time_et, \
			AGE(NOW(), timestamp) as age \
		FROM option_chains \
		ORDER BY timestamp DESC \
		LIMIT 1;"
	@echo ""
	@echo "Latest GEX calculation:"
	@$(PSQL) -t -c "\
		SELECT \
			timestamp AT TIME ZONE 'America/New_York' as time_et, \
			AGE(NOW(), timestamp) as age \
		FROM gex_summary \
		ORDER BY timestamp DESC \
		LIMIT 1;"
	@echo ""
	@echo "$(YELLOW)If age is > 5 minutes during market hours, services may be stuck.$(NC)"

.PHONY: volume-profile
volume-profile: ## Volume profile for today
	@echo "$(BLUE)=== Today's Volume Profile (by minute) ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') as time_et, \
			close as price, \
			up_volume + down_volume as volume, \
			LPAD('█', (up_volume + down_volume)::int / 10000, '█') as volume_bar \
		FROM underlying_quotes \
		WHERE DATE(timestamp AT TIME ZONE 'America/New_York') = CURRENT_DATE \
		ORDER BY timestamp;"

.PHONY: flow
flow: ## Directional flow analysis (last 20 bars)
	@echo "$(BLUE)=== Directional Flow Analysis ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			TO_CHAR(timestamp AT TIME ZONE 'America/New_York', 'HH24:MI') as time_et, \
			close, \
			up_volume, \
			down_volume, \
			ROUND((up_volume::numeric / NULLIF(up_volume + down_volume, 0) * 100), 1) as buying_pct, \
			CASE \
				WHEN up_volume > down_volume * 1.2 THEN '🟢 Strong Buy' \
				WHEN up_volume > down_volume THEN '✅ Buy' \
				WHEN down_volume > up_volume * 1.2 THEN '🔴 Strong Sell' \
				WHEN down_volume > up_volume THEN '❌ Sell' \
				ELSE '⚪ Neutral' \
			END as flow \
		FROM underlying_quotes \
		ORDER BY timestamp DESC \
		LIMIT 20;"

.PHONY: expiration-summary
expiration-summary: ## Summary by expiration
	@echo "$(BLUE)=== Option Activity by Expiration ===$(NC)"
	@$(PSQL) -c "\
		SELECT \
			expiration, \
			option_type, \
			COUNT(DISTINCT option_symbol) as contracts, \
			SUM(volume) as total_volume, \
			SUM(open_interest) as total_oi, \
			ROUND(AVG(last), 2) as avg_price \
		FROM option_chains \
		WHERE timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		GROUP BY expiration, option_type \
		ORDER BY expiration, option_type;"

.PHONY: atm-options
atm-options: ## At-the-money options analysis
	@echo "$(BLUE)=== At-The-Money Options ===$(NC)"
	@$(PSQL) -c "\
		WITH current_price AS ( \
			SELECT close FROM underlying_quotes ORDER BY timestamp DESC LIMIT 1 \
		) \
		SELECT \
			o.strike, \
			o.expiration, \
			o.option_type, \
			o.last, \
			o.volume, \
			o.open_interest, \
			o.delta, \
			o.gamma, \
			ABS(o.strike - cp.close) as distance_from_price \
		FROM option_chains o, current_price cp \
		WHERE o.timestamp = (SELECT MAX(timestamp) FROM option_chains) \
		AND ABS(o.strike - cp.close) < 5.0 \
		ORDER BY o.expiration, o.strike, o.option_type;"

# =============================================================================
# API Server Commands
# =============================================================================

.PHONY: api-dev
api-dev: ## Run API server in development mode
	@echo "$(BLUE)=== Starting API Server (Development) ===$(NC)"
	@echo "$(YELLOW)API will be available at http://localhost:8000$(NC)"
	@echo "$(YELLOW)API docs at http://localhost:8000/docs$(NC)"
	@echo ""
	uvicorn src.api.main:app --reload --host 0.0.0.0 --port 8000

.PHONY: api-prod
api-prod: ## Run API server in production mode
	@echo "$(BLUE)=== Starting API Server (Production) ===$(NC)"
	uvicorn src.api.main:app --host 0.0.0.0 --port 8000 --workers 4

# api-start/stop/restart/status/enable/disable/logs/logs-tail/logs-errors
# and api-health are generated by SERVICE_TARGETS macro and health section above.

.PHONY: api-test
api-test: ## Test ALL API endpoints (V=2 tests the /api/v2 envelope surface)
	@BASE_URL="http://localhost:8000"; \
	SYMBOL="SPY"; \
	VER="$(V)"; \
	TIMEFRAMES="1min 5min 15min 1hr 1day"; \
	KEY=$$(grep -E '^OPS_API_KEY=' .env 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'"); \
	KEY_SRC="OPS_API_KEY"; \
	if [ -z "$$KEY" ]; then \
		KEY=$$(grep -E '^API_KEY=' .env 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'"); \
		KEY_SRC="API_KEY (break-glass)"; \
	fi; \
	if [ -z "$$VER" ] || [ "$$VER" = "1" ]; then \
		echo "$(BLUE)=== Testing All API Endpoints (v1) ===$(NC)"; \
	else \
		echo "$(BLUE)=== Testing All API Endpoints (v$$VER) ===$(NC)"; \
		echo "$(YELLOW)Paths are rewritten to /api/v$$VER/*; bodies are the {data,freshness} envelope.$(NC)"; \
	fi; \
	if [ -n "$$KEY" ]; then \
		echo "$(YELLOW)Auth: sending X-API-Key from $$KEY_SRC (length=$${#KEY})$(NC)"; \
	else \
		echo "$(RED)✗ No OPS_API_KEY (or API_KEY) in .env — every protected endpoint will 401.$(NC)"; \
		echo "$(YELLOW)  Mint one with:  make api-keys-create USER=ops NAME=ops-make-tests$(NC)"; \
		echo "$(YELLOW)  then paste it as OPS_API_KEY=... in .env and re-run.$(NC)"; \
	fi; \
	LOG="/tmp/api-timings.tsv"; \
	: > "$$LOG"; \
	echo ""; \
	printf "%-4s  %9s  %12s  %s\n" "HTTP" "TIME(s)" "SIZE(B)" "ENDPOINT"; \
	printf "%-4s  %9s  %12s  %s\n" "----" "---------" "------------" "--------------------------------------------------"; \
	hit() { \
		p="$$1"; \
		if [ -n "$$VER" ] && [ "$$VER" != "1" ]; then \
			p=$$(printf '%s' "$$p" | sed -E "s|^/api/v1/|/api/v$$VER/|; t; s|^/api/|/api/v$$VER/|"); \
		fi; \
		if [ -n "$$KEY" ]; then \
			out=$$(curl -s -o /dev/null -w "%{http_code}\t%{time_total}\t%{size_download}" -H "X-API-Key: $$KEY" "$$BASE_URL$$p"); \
		else \
			out=$$(curl -s -o /dev/null -w "%{http_code}\t%{time_total}\t%{size_download}" "$$BASE_URL$$p"); \
		fi; \
		code=$$(printf '%s' "$$out" | cut -f1); \
		ttot=$$(printf '%s' "$$out" | cut -f2); \
		size=$$(printf '%s' "$$out" | cut -f3); \
		ttot_fmt=$$(awk -v t="$$ttot" 'BEGIN{printf "%.3f", (t==""?0:t)}'); \
		printf "%s\t%s\t%s\t%s\n" "$$code" "$$ttot_fmt" "$$size" "$$p" >> "$$LOG"; \
		case "$$code" in \
			2*) printf "$(GREEN)%-4s$(NC)  %9s  %12s  %s\n" "$$code" "$$ttot_fmt" "$$size" "$$p" ;; \
			*)  printf "$(RED)%-4s$(NC)  %9s  %12s  %s\n" "$$code" "$$ttot_fmt" "$$size" "$$p" ;; \
		esac; \
	}; \
	hit "/api/health"; \
	hit "/api/gex/summary?symbol=$$SYMBOL"; \
	hit "/api/gex/by-strike?symbol=$$SYMBOL&limit=10&sort_by=distance"; \
	hit "/api/gex/by-strike?symbol=$$SYMBOL&limit=10&sort_by=impact"; \
	hit "/api/gex/vol_surface?symbol=$$SYMBOL"; \
	hit "/api/v1/levels/$$SYMBOL"; \
	hit "/api/market/quote?symbol=$$SYMBOL"; \
	hit "/api/market/session-closes?symbol=$$SYMBOL"; \
	hit "/api/market/volatility?ticker=VIX"; \
	hit "/api/market/volatility?ticker=VXN"; \
	hit "/api/market/open-interest?underlying=$$SYMBOL"; \
	hit "/api/option/quote?underlying=$$SYMBOL&type=C"; \
	hit "/api/max-pain/current?symbol=$$SYMBOL&strike_limit=100"; \
	hit "/api/technicals?symbol=$$SYMBOL"; \
	hit "/api/technicals/dealer-hedging?symbol=$$SYMBOL&limit=10"; \
	hit "/api/technicals/volume-spikes?symbol=$$SYMBOL&limit=10"; \
	hit "/api/flow/by-contract?symbol=$$SYMBOL"; \
	hit "/api/flow/by-contract?symbol=$$SYMBOL&intervals=12"; \
	hit "/api/flow/series?symbol=$$SYMBOL"; \
	hit "/api/flow/contracts?symbol=$$SYMBOL"; \
	hit "/api/flow/smart-money?symbol=$$SYMBOL&window_minutes=60&limit=10"; \
	hit "/api/flow/buying-pressure?symbol=$$SYMBOL"; \
	hit "/api/signals/trades-live"; \
	hit "/api/signals/trades-history?limit=20"; \
	hit "/api/signals/score?underlying=$$SYMBOL"; \
	hit "/api/signals/score-history?underlying=$$SYMBOL&limit=20"; \
	hit "/api/signals/action?underlying=$$SYMBOL"; \
	hit "/api/signals/basic?symbol=$$SYMBOL"; \
	hit "/api/signals/basic/tape-flow-bias?symbol=$$SYMBOL"; \
	hit "/api/signals/basic/skew-delta?symbol=$$SYMBOL"; \
	hit "/api/signals/basic/vanna-charm-flow?symbol=$$SYMBOL"; \
	hit "/api/signals/basic/dealer-delta-pressure?symbol=$$SYMBOL"; \
	hit "/api/signals/basic/gex-gradient?symbol=$$SYMBOL"; \
	hit "/api/signals/basic/positioning-trap?symbol=$$SYMBOL"; \
	hit "/api/signals/basic/confluence-matrix?symbol=$$SYMBOL&lookback=120"; \
	hit "/api/signals/advanced/vol-expansion?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/eod-pressure?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/squeeze-setup?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/trap-detection?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/0dte-position-imbalance?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/gamma-vwap-confluence?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/range-break-imminence?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/market-pressure?symbol=$$SYMBOL"; \
	hit "/api/signals/advanced/confluence-matrix?symbol=$$SYMBOL&lookback=120"; \
	hit "/api/signals/vol_expansion/events?symbol=$$SYMBOL"; \
	hit "/api/signals/eod_pressure/events?symbol=$$SYMBOL"; \
	for TF in $$TIMEFRAMES; do \
		hit "/api/gex/historical?symbol=$$SYMBOL&window_units=10&timeframe=$$TF"; \
		hit "/api/gex/heatmap?symbol=$$SYMBOL&window_units=10&timeframe=$$TF"; \
		hit "/api/max-pain/timeseries?symbol=$$SYMBOL&window_units=10&timeframe=$$TF"; \
		hit "/api/market/historical?symbol=$$SYMBOL&window_units=10&timeframe=$$TF"; \
		hit "/api/technicals/vwap-deviation?symbol=$$SYMBOL&window_units=10&timeframe=$$TF"; \
		hit "/api/technicals/opening-range?symbol=$$SYMBOL&window_units=10&timeframe=$$TF"; \
		hit "/api/technicals/momentum-divergence?symbol=$$SYMBOL&window_units=10&timeframe=$$TF"; \
	done; \
	hit "/docs"; \
	hit "/redoc"; \
	hit "/openapi.json"; \
	echo ""; \
	echo "$(BLUE)=== Summary (sorted slowest first) ===$(NC)"; \
	sort -t"$$(printf '\t')" -k2 -rn "$$LOG" | head -10 | \
		awk -F'\t' '{ printf "  %9ss  %12s B  %s  %s\n", $$2, $$3, $$1, $$4 }'; \
	awk -F'\t' '{ \
		n++; tot+=$$2; \
		if ($$2+0 > smax+0) { smax=$$2+0; sp=$$4 } \
		if ($$1 ~ /^2/) ok++; else fail++; \
	} END { \
		printf "\nEndpoints tested : %d\n", n; \
		printf "Total time       : %.3fs\n", tot; \
		if (n>0) printf "Average time     : %.3fs\n", tot/n; \
		printf "Slowest          : %.3fs  %s\n", smax, sp; \
		printf "2xx OK           : %d\n", ok+0; \
		printf "Non-2xx          : %d\n", fail+0; \
	}' "$$LOG"; \
	echo ""; \
	echo "$(YELLOW)Full TSV log: $$LOG$(NC)"; \
	FAILED=$$(awk -F'\t' '$$1 !~ /^2/ {c++} END{print c+0}' "$$LOG"); \
	if [ "$$FAILED" -gt 0 ]; then \
		echo "$(RED)✗ $$FAILED endpoint(s) returned non-2xx — see table above.$(NC)"; \
		exit 1; \
	fi; \
	echo "$(GREEN)✅ All endpoints returned 2xx$(NC)"; \
	if [ -n "$$VER" ] && [ "$$VER" != "1" ]; then \
		echo ""; \
		echo "$(BLUE)=== v$$VER envelope check ===$(NC)"; \
		echo "$(YELLOW)A 2xx with the wrong body shape is the failure the table above cannot see.$(NC)"; \
		OPS_API_KEY="$$KEY" $(PY) -m src.tools.v2_envelope_check \
			--base-url "$$BASE_URL" --version "$$VER" --symbol "$$SYMBOL" \
			&& echo "$(GREEN)✅ Envelope present and complete on every sampled endpoint$(NC)" \
			|| { echo "$(RED)✗ v$$VER responses are not well-formed envelopes — see above.$(NC)"; exit 1; }; \
	fi

.PHONY: calendar-check
calendar-check: ## Verify the NYSE calendar has runway and its half days are real
	@echo "$(BLUE)=== NYSE calendar healthcheck ===$(NC)"
	@$(PY) -m src.tools.nyse_calendar_healthcheck $(if $(MONTHS),--months $(MONTHS),) \
		&& echo "$(GREEN)✅ Calendar OK$(NC)" \
		|| (echo "$(RED)✗ Calendar needs attention — see above.$(NC)"; \
		    echo "$(YELLOW)  NYSE_HOLIDAYS / NYSE_HALF_DAYS live in .env; .env.example carries a current list.$(NC)"; \
		    exit 1)

.PHONY: staging-smoke
staging-smoke: ## Run post-deploy staging smoke checklist
	@echo "$(BLUE)=== Staging Smoke Checklist ===$(NC)"
	@echo "$(YELLOW)Checking systemd services...$(NC)"
	@systemctl is-active --quiet $(INGESTION_SERVICE) && echo "$(GREEN)✅ Ingestion service active$(NC)" || (echo "$(RED)❌ Ingestion service inactive$(NC)" && exit 1)
	@systemctl is-active --quiet $(ANALYTICS_SERVICE) && echo "$(GREEN)✅ Analytics service active$(NC)" || (echo "$(RED)❌ Analytics service inactive$(NC)" && exit 1)
	@systemctl is-active --quiet $(API_SERVICE) && echo "$(GREEN)✅ API service active$(NC)" || (echo "$(RED)❌ API service inactive$(NC)" && exit 1)
	@echo ""
	@echo "$(YELLOW)Checking core API endpoints...$(NC)"
	@KEY=$$(grep -E '^OPS_API_KEY=' .env 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'"); \
	if [ -z "$$KEY" ]; then \
		KEY=$$(grep -E '^API_KEY=' .env 2>/dev/null | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'"); \
	fi; \
	AUTH=""; \
	if [ -n "$$KEY" ]; then AUTH="-H X-API-Key:$$KEY"; fi; \
	curl -fsS $$AUTH "http://localhost:8000/api/health" > /dev/null && echo "$(GREEN)✅ /api/health$(NC)" || (echo "$(RED)❌ /api/health$(NC)" && exit 1); \
	curl -fsS $$AUTH "http://localhost:8000/api/gex/summary?symbol=SPY" > /dev/null && echo "$(GREEN)✅ /api/gex/summary$(NC)" || (echo "$(RED)❌ /api/gex/summary$(NC)" && exit 1); \
	curl -fsS $$AUTH "http://localhost:8000/api/market/quote?symbol=SPY" > /dev/null && echo "$(GREEN)✅ /api/market/quote$(NC)" || (echo "$(RED)❌ /api/market/quote$(NC)" && exit 1); \
	curl -fsS $$AUTH "http://localhost:8000/api/flow/by-contract?symbol=SPY" > /dev/null && echo "$(GREEN)✅ /api/flow/by-contract$(NC)" || (echo "$(RED)❌ /api/flow/by-contract$(NC)" && exit 1)
	@echo ""
	@echo "$(GREEN)✅ Staging smoke checklist passed$(NC)"

.PHONY: api-install-service
api-install-service: ## Install API as systemd service
	@echo "$(BLUE)=== Installing API Systemd Service ===$(NC)"
	@sudo cp setup/systemd/$(API_SERVICE).service /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable $(API_SERVICE)
	@echo "$(GREEN)✅ API service installed$(NC)"
	@echo "$(YELLOW)Start with: make api-start$(NC)"

.PHONY: api-rotate-key
# `api-rotate-key` predates the per-user-key system. Since 5c7b6df,
# deploy/steps/125.api_auth removes the legacy nginx X-API-Key injection
# rather than refreshing it — so this target's only effect is to mint a
# new static API_KEY in .env and restart the API. After Phase 7 (API_KEY
# commented out), the target is meaningless and should not be run.
#
# Surviving use case: regenerate the break-glass static credential
# in a hypothetical emergency (e.g. you must temporarily disable
# per-user auth and force every caller onto a single shared secret).
# That should be rare enough to gate on CONFIRM=yes.
api-rotate-key: ## Regenerate break-glass static API_KEY in .env (CONFIRM=yes required). Rare; per-user keys are primary.
	@if [ "$(CONFIRM)" != "yes" ]; then \
		echo "$(RED)✗ Refusing to rotate the static API_KEY without CONFIRM=yes.$(NC)"; \
		echo "  This is the break-glass shared secret, not a per-user key."; \
		echo "  For per-user keys, use:  make api-keys-create USER=<id> NAME=<label>"; \
		echo "  If you really mean to rotate the static credential, re-run with:"; \
		echo "      make api-rotate-key CONFIRM=yes"; \
		exit 1; \
	fi
	@echo "$(BLUE)=== Rotating break-glass API_KEY ===$(NC)"
	@test -f .env || (echo "$(RED)✗ .env not found$(NC)" && exit 1)
	@NEW_KEY=$$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))'); \
	if grep -qE '^API_KEY=' .env; then \
		sed -i "s|^API_KEY=.*|API_KEY=$$NEW_KEY|" .env; \
	else \
		printf 'API_KEY=%s\n' "$$NEW_KEY" >> .env; \
	fi; \
	chmod 600 .env; \
	echo "$(GREEN)✓ New static key written to .env$(NC)"
	@echo "$(YELLOW)→ Re-running deploy/steps/125.api_auth (removes legacy nginx include if still present, then restarts the API)...$(NC)"
	@bash deploy/steps/125.api_auth
	@echo "$(GREEN)✅ Rotation complete. Note: the new static key is NOT distributed to any caller — only api_key_auth's static-match path will accept it.$(NC)"

.PHONY: api-show-key
# Recipe uses bash ${var:offset:len} substring syntax — Ubuntu's /bin/sh
# (dash) doesn't support it.
api-show-key: SHELL := /bin/bash
api-show-key: ## Print a fingerprint of the static API_KEY from .env (length + first 8 / last 4 chars)
	@test -f .env || (echo "$(RED)✗ .env not found$(NC)" && exit 1)
	@KEY=$$(grep -E '^API_KEY=' .env | head -1 | cut -d= -f2- | tr -d '"' | tr -d "'"); \
	if [ -z "$$KEY" ]; then \
		echo "$(YELLOW)⚠ API_KEY is empty — static-key auth is disabled (per-user keys still work).$(NC)"; \
	else \
		echo "API_KEY length: $${#KEY}"; \
		echo "First 8 chars:  $${KEY:0:8}..."; \
		echo "Last 4 chars:   ...$${KEY: -4}"; \
	fi

# -----------------------------------------------------------------------------
# Per-user API keys (api_keys table — see src/api/admin_keys.py)
# -----------------------------------------------------------------------------
# $(USER) is a built-in make variable that defaults to $LOGNAME (e.g.
# "ubuntu"), so `$(if $(USER),...)` is always truthy and `[ -z "$(USER)" ]`
# is never empty. Only treat USER as the API key's user_id when it was
# explicitly set on the make command line — otherwise these targets would
# silently filter `api-keys-list` by user_id="ubuntu" (returning "(no keys)")
# and let `api-keys-create NAME=foo` mint a key for user_id="ubuntu".
KEY_USER := $(if $(filter command line,$(origin USER)),$(USER),)

.PHONY: api-keys-create
api-keys-create: ## Create a per-user API key (USER=<id> NAME=<label> [SCOPE=<s>])
	@if [ -z "$(KEY_USER)" ] || [ -z "$(NAME)" ]; then \
		echo "$(RED)✗ Usage: make api-keys-create USER=<user_id> NAME=<label> [SCOPE=<scope>]$(NC)"; \
		echo "  Example: make api-keys-create USER=alice@example.com NAME=alice-laptop"; \
		exit 1; \
	fi
	@$(VENV_PYTHON) -m src.api.admin_keys create "$(KEY_USER)" --name "$(NAME)" \
		$(if $(SCOPE),--scope "$(SCOPE)",)

.PHONY: api-keys-list
api-keys-list: ## List per-user API keys (USER=<id> filters by user; ACTIVE=yes hides revoked)
	@$(VENV_PYTHON) -m src.api.admin_keys list \
		$(if $(KEY_USER),--user-id "$(KEY_USER)",) \
		$(if $(ACTIVE),--active,)

.PHONY: api-keys-revoke
api-keys-revoke: ## Revoke a per-user API key (ID=<numeric id from api-keys-list>)
	@if [ -z "$(ID)" ]; then \
		echo "$(RED)✗ Usage: make api-keys-revoke ID=<numeric id>$(NC)"; \
		echo "  Find the id with: make api-keys-list"; \
		exit 1; \
	fi
	@$(VENV_PYTHON) -m src.api.admin_keys revoke "$(ID)"

# -----------------------------------------------------------------------------
# Who is calling the API? (src/tools/api_caller_report.py)
# -----------------------------------------------------------------------------
# Neither log answers this alone: nginx's access.log has the client IP and
# User-Agent but no credential (the zerogex_scrubbed format in
# deploy/steps/120.nginx_api logs no key and rewrites ?api_key= to REDACTED),
# while the API's audit line has the key identity. The report reads both.
#
# Runs under sudo because reading another unit's journal and
# /var/log/nginx/access.log both need it. --preserve-env=HOME keeps ~/.pgpass
# pointing at the invoking user's home so the api_keys enrichment can still
# resolve DB credentials (resolve_db_credentials reads the .pgpass line
# matching the DB_* target); without it sudo would look in root's home and the
# report would silently degrade to "api_keys lookup unavailable".
#
# `subst` cannot take a literal comma inside a function call's argument list,
# so IP=a,b and ID=1,2 need this to expand into repeated flags.
COMMA := ,

.PHONY: api-caller-report
# ENDPOINT= (not PATH=) on purpose: PATH is the shell's own variable and
# setting it on the make command line would replace the PATH this recipe
# needs to find sudo and the venv python.
api-caller-report: ## Which API key is a caller using? Vars: IP=<ip[,ip]> USER=<owner> ID=<key id> UA=<substring> STATUS=<code[,code]> ENDPOINT=<path prefix[,prefix]> HOURS=2 JSON=<path> NO_DB=yes
	@echo "$(BLUE)=== API caller attribution ===$(NC)"
	@sudo --preserve-env=HOME $(VENV_PYTHON) -m src.tools.api_caller_report \
		--hours $(or $(HOURS),2) \
		$(foreach s,$(subst $(COMMA), ,$(STATUS)),--status "$(s)") \
		$(foreach e,$(subst $(COMMA), ,$(ENDPOINT)),--path "$(e)") \
		$(foreach i,$(subst $(COMMA), ,$(IP)),--ip "$(i)") \
		$(if $(KEY_USER),--user "$(KEY_USER)") \
		$(foreach k,$(subst $(COMMA), ,$(ID)),--key-id "$(k)") \
		$(if $(UA),--ua-contains "$(UA)") \
		$(if $(UNIT),--unit "$(UNIT)") \
		$(if $(ACCESS_LOG),--access-log "$(ACCESS_LOG)") \
		$(if $(NO_DB),--no-db) \
		$(if $(JSON),--json "$(JSON)")

.PHONY: db-maintain-install
db-maintain-install: ## Install daily DB maintenance timer (prune old data + vacuum)
	@echo "$(BLUE)=== Installing DB Maintenance Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-db-maintain.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-db-maintain.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-db-maintain.timer
	@echo "$(GREEN)✅ DB maintenance timer installed and started$(NC)"
	@echo "$(YELLOW)Runs daily at 2:00 AM. Check status: systemctl status zerogex-oa-db-maintain.timer$(NC)"
	@echo "$(YELLOW)View logs: journalctl -u zerogex-oa-db-maintain$(NC)"

.PHONY: normalizer-cache-install
normalizer-cache-install: ## Install nightly refresh + drift-detect healthcheck timers
	@echo "$(BLUE)=== Installing Normalizer Cache Refresh + Healthcheck Timers ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-normalizer-refresh.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-normalizer-refresh.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-normalizer-healthcheck.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-normalizer-healthcheck.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-normalizer-refresh.timer
	@sudo systemctl enable --now zerogex-oa-normalizer-healthcheck.timer
	@echo "$(GREEN)✅ Normalizer-refresh timer (04:30 ET) installed and started$(NC)"
	@echo "$(GREEN)✅ Normalizer-healthcheck timer (12:00 ET drift-detect) installed and started$(NC)"
	@echo "$(YELLOW)Refresh status:     systemctl status zerogex-oa-normalizer-refresh.timer$(NC)"
	@echo "$(YELLOW)Healthcheck status: systemctl status zerogex-oa-normalizer-healthcheck.timer$(NC)"
	@echo "$(YELLOW)Logs:               journalctl -u zerogex-oa-normalizer-refresh -u zerogex-oa-normalizer-healthcheck$(NC)"
	@echo "$(YELLOW)Trigger now:        sudo systemctl start zerogex-oa-normalizer-refresh.service$(NC)"

.PHONY: normalizer-cache-status
normalizer-cache-status: ## Show refresh + healthcheck timer status + last/next fire + recent log
	@echo "$(BLUE)=== Normalizer Cache Timers ===$(NC)"
	@systemctl list-timers --all --no-pager \
		'zerogex-oa-normalizer-refresh.timer' \
		'zerogex-oa-normalizer-healthcheck.timer' || true
	@echo ""
	@echo "$(BLUE)Refresh service — last run:$(NC)"
	@systemctl status zerogex-oa-normalizer-refresh.service --no-pager -l || true
	@echo ""
	@echo "$(BLUE)Healthcheck service — last run:$(NC)"
	@systemctl status zerogex-oa-normalizer-healthcheck.service --no-pager -l || true
	@echo ""
	@echo "$(BLUE)Recent log lines (both units):$(NC)"
	@sudo journalctl \
		-u zerogex-oa-normalizer-refresh \
		-u zerogex-oa-normalizer-healthcheck \
		-n 30 --no-pager || true

# Default freshness threshold for the healthcheck.  The timer fires at
# 04:30 ET nightly with up to 5 min jitter; 36 h leaves room for a
# single missed cycle (e.g. a planned reboot) without alerting.
NORMALIZER_MAX_AGE_HOURS ?= 36

.PHONY: validate-ingest-universe
validate-ingest-universe: ## Show per-expiration ingestion status for SYMBOL=...; pass EXPECT_MONTHLY=1 to require AM-settled monthlies
	@$(PY) -m src.tools.ingestion_universe_validate \
		$(or $(SYMBOL),SPX) \
		$(if $(MAX_STALE_SECONDS),--max-stale-seconds $(MAX_STALE_SECONDS)) \
		$(if $(EXPECT_MONTHLY),--expect-monthly) \
		$(if $(JSON),--json)

.PHONY: normalizer-cache-healthcheck
normalizer-cache-healthcheck: ## Verify cache rows are fresh (exit 0=ok, 1=stale, 2=db error)
	@$(PY) -m src.tools.normalizer_cache_healthcheck \
		--max-age-hours $(NORMALIZER_MAX_AGE_HOURS)

.PHONY: normalizer-cache-healthcheck-strict
normalizer-cache-healthcheck-strict: ## Healthcheck that also fails on missing rows
	@$(PY) -m src.tools.normalizer_cache_healthcheck \
		--max-age-hours $(NORMALIZER_MAX_AGE_HOURS) --strict

# Staleness threshold for the per-symbol ingestion freshness check, in
# minutes. Above the 1-minute bar cadence and the sparse pre-market tape,
# far below the hours an unnoticed dead worker costs.
INGEST_FRESHNESS_MAX_STALE_MINUTES ?= 15

.PHONY: ingestion-freshness-healthcheck
ingestion-freshness-healthcheck: ## Alert if ANY TradeStation stream stopped writing (bars, chains, VIX/VXN, ES/NQ). 0=ok 1=stale 2=db error
	@$(PY) -m src.tools.ingestion_freshness_healthcheck \
		--max-stale-minutes $(INGEST_FRESHNESS_MAX_STALE_MINUTES) \
		$(if $(JSON),--json)

# How deep a gamma-flip carry has to go before the check fails, in 5-minute
# bars. The newest bar is legitimately one carry deep on the cycle after it
# opens; three bars is fifteen minutes with no gex_summary row at all, which is
# a stall rather than a late write.
GAMMA_FLIP_MAX_CARRY_BARS ?= 3

.PHONY: gamma-flip-carry-healthcheck
gamma-flip-carry-healthcheck: ## Alert if gamma_regime_5min.gamma_flip was carried over missing gex_summary rows. 0=ok 1=carried 2=db error
	@$(PY) -m src.tools.gamma_flip_carry_healthcheck \
		--max-carry-bars $(GAMMA_FLIP_MAX_CARRY_BARS) \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(SESSIONS),--sessions $(SESSIONS)) \
		$(if $(JSON),--json)

GAMMA_FLIP_MAX_BLANK_MINUTES ?= 30

.PHONY: gamma-flip-resolution-healthcheck
gamma-flip-resolution-healthcheck: ## Report how long the gamma flip was left UNPUBLISHED (row present, value NULL). FLIP_SINCE=YYYY-MM-DD BY_DATE=1 IGNORE_REASONS="CODE ..." IGNORE_RAW_BEYOND=8 EDGES=1. 0=ok 1=blank too long 2=db error
	@$(PY) -m src.tools.gamma_flip_resolution_healthcheck \
		--max-blank-minutes $(GAMMA_FLIP_MAX_BLANK_MINUTES) \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(SESSIONS),--sessions $(SESSIONS)) \
		$(if $(FLIP_SINCE),--since $(FLIP_SINCE)) \
		$(if $(BY_DATE),--by-date) \
		$(if $(IGNORE_REASONS),--ignore-reasons $(IGNORE_REASONS)) \
		$(if $(IGNORE_RAW_BEYOND),--ignore-raw-beyond $(IGNORE_RAW_BEYOND)) \
		$(if $(EDGES),--edges) \
		$(if $(DIGEST),--digest) \
		$(if $(JSON),--json)

.PHONY: gamma-flip-blackout-forensics
gamma-flip-blackout-forensics: ## Say WHY the gamma flip was left unpublished, from retention-exempt rows. FLIP_SINCE=YYYY-MM-DD BLANK_ONLY=1
	@$(PY) -m src.tools.gamma_flip_blackout_forensics \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(SESSIONS),--sessions $(SESSIONS)) \
		$(if $(FLIP_SINCE),--since $(FLIP_SINCE)) \
		$(if $(BLANK_ONLY),--blank-only) \
		$(if $(JSON),--json)

.PHONY: wall-stability-report
wall-stability-report: ## Replay recent sessions' Call/Put Walls: old argmax vs live vs new rule (flips, moves). Read-only; run after the close. SYMBOLS="SPX SPY" SESSIONS=5 WALL_SINCE=YYYY-MM-DD [TIE_PCT= BREAK_MIN_PCT= BREAK_MOVE_FRACTION= REFRESH_MINUTES= KEEP_PCT=]
	@$(PY) -m src.tools.wall_stability_report \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(SESSIONS),--sessions $(SESSIONS)) \
		$(if $(WALL_SINCE),--since $(WALL_SINCE)) \
		$(if $(TIE_PCT),--tie-pct $(TIE_PCT)) \
		$(if $(BREAK_MIN_PCT),--break-min-pct $(BREAK_MIN_PCT)) \
		$(if $(BREAK_MOVE_FRACTION),--break-move-fraction $(BREAK_MOVE_FRACTION)) \
		$(if $(REFRESH_MINUTES),--refresh-minutes $(REFRESH_MINUTES)) \
		$(if $(KEEP_PCT),--keep-pct $(KEEP_PCT)) \
		$(if $(JSON),--json)

.PHONY: gamma-flip-gate-replay
gamma-flip-gate-replay: ## Replay a blank flip cycle and name the gate that rejected it. SYMBOL=NDX SESSION=YYYY-MM-DD [AT="..."] [SAMPLES=n] [DTE_REFS=0.5,1,2,3,5]
	@$(PY) -m src.tools.gamma_flip_gate_replay \
		--symbol $(or $(SYMBOL),SPX) \
		$(if $(SESSION),--session $(SESSION)) \
		$(if $(AT),--at "$(AT)") \
		$(if $(SAMPLES),--samples $(SAMPLES)) \
		$(if $(DTE_REFS),--dte-ref-days $(DTE_REFS)) \
		$(if $(JSON),--json)

.PHONY: gamma-flip-dark-digest
gamma-flip-dark-digest: ## Which symbols are dark RIGHT NOW and since when. Backstop for the edge alert. 0=all clear 1=something dark 2=db error
	@$(PY) -m src.tools.gamma_flip_resolution_healthcheck \
		--digest \
		--max-blank-minutes $(GAMMA_FLIP_MAX_BLANK_MINUTES) \
		--sessions $(or $(SESSIONS),10) \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(JSON),--json)

.PHONY: gamma-flip-digest-install
gamma-flip-digest-install: ## Install the weekly dark-flip digest timer (Mon 08:00 ET)
	@echo "$(BLUE)=== Installing Gamma-Flip Dark Digest Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-gamma-flip-digest.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-gamma-flip-digest.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-gamma-flip-digest.timer
	@echo "$(GREEN)✅ Weekly dark-flip digest installed$(NC)"
	@echo "$(YELLOW)Run it now:  make gamma-flip-dark-digest$(NC)"
	@echo "$(YELLOW)Timer:       systemctl list-timers 'zerogex-oa-gamma-flip-digest.timer'$(NC)"

.PHONY: gamma-flip-resolution-install
gamma-flip-resolution-install: ## Install the gamma-flip resolution timer (hourly 10:30-15:30 ET + 16:05 ET post-close)
	@echo "$(BLUE)=== Installing Gamma-Flip Resolution Check Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-gamma-flip-resolution.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-gamma-flip-resolution.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-gamma-flip-resolution.timer
	@echo "$(GREEN)✅ Gamma-flip resolution timer installed and started$(NC)"
	@if [ ! -f /etc/systemd/system/zerogex-alert@.service ]; then \
		echo "$(YELLOW)⚠  zerogex-alert@.service is NOT installed, so a blackout will be"; \
		echo "   logged but will not leave the box. Install it with:"; \
		echo "     make alert-template-install$(NC)"; \
	elif ! sudo grep -qs '^ALERT_BACKEND=resend' /etc/zerogex/alert.env; then \
		echo "$(YELLOW)⚠  /etc/zerogex/alert.env is not set to the email backend, so a"; \
		echo "   blackout alerts to the journal only. For email, set in that file:"; \
		echo "     ALERT_BACKEND=resend"; \
		echo "     ALERT_EMAIL_TO=you@example.com"; \
		echo "   then: make alert-template-test$(NC)"; \
	else \
		echo "$(GREEN)✅ Email alerting is configured (ALERT_BACKEND=resend)$(NC)"; \
	fi
	@echo "$(YELLOW)Status:      make gamma-flip-resolution-status$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-gamma-flip-resolution$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-gamma-flip-resolution.service$(NC)"

.PHONY: gamma-flip-resolution-status
gamma-flip-resolution-status: ## Show the gamma-flip resolution timer status + last/next fire + recent log
	@echo "$(BLUE)=== Gamma-Flip Resolution Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-gamma-flip-resolution.timer' || true
	@echo ""
	@echo "$(BLUE)Service — last run:$(NC)"
	@systemctl status zerogex-oa-gamma-flip-resolution.service --no-pager -l || true
	@echo ""
	@echo "$(BLUE)Recent log lines:$(NC)"
	@sudo journalctl -u zerogex-oa-gamma-flip-resolution -n 30 --no-pager || true

.PHONY: gamma-flip-carry-install
gamma-flip-carry-install: ## Install the gamma-flip carry timer (hourly 10:30-15:30 ET + 16:30 ET post-close)
	@echo "$(BLUE)=== Installing Gamma-Flip Carry Check Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-gamma-flip-carry.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-gamma-flip-carry.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-gamma-flip-carry.timer
	@echo "$(GREEN)✅ Gamma-flip carry timer installed and started$(NC)"
	@if [ ! -f /etc/systemd/system/zerogex-alert@.service ]; then \
		echo "$(YELLOW)⚠  zerogex-alert@.service is NOT installed, so a failure will be"; \
		echo "   logged but will not leave the box. Install it with:"; \
		echo "     make alert-template-install$(NC)"; \
	elif ! sudo grep -qs '^ALERT_BACKEND=resend' /etc/zerogex/alert.env; then \
		echo "$(YELLOW)⚠  /etc/zerogex/alert.env is not set to the email backend, so a"; \
		echo "   failure alerts to the journal only. For email, set in that file:"; \
		echo "     ALERT_BACKEND=resend"; \
		echo "     ALERT_EMAIL_TO=you@example.com"; \
		echo "   then: make alert-template-test$(NC)"; \
	else \
		echo "$(GREEN)✅ Email alerting is configured (ALERT_BACKEND=resend)$(NC)"; \
	fi
	@echo "$(YELLOW)Status:      make gamma-flip-carry-status$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-gamma-flip-carry$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-gamma-flip-carry.service$(NC)"

.PHONY: gamma-flip-carry-status
gamma-flip-carry-status: ## Show the gamma-flip carry timer status + last/next fire + recent log
	@echo "$(BLUE)=== Gamma-Flip Carry Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-gamma-flip-carry.timer' || true
	@echo ""
	@echo "$(BLUE)Service — last run:$(NC)"
	@systemctl status zerogex-oa-gamma-flip-carry.service --no-pager -l || true
	@echo ""
	@echo "$(BLUE)Recent log lines:$(NC)"
	@sudo journalctl -u zerogex-oa-gamma-flip-carry -n 30 --no-pager || true

.PHONY: freshness-replay
freshness-replay: ## Replay the freshness check over a session from the DB (DATE=YYYY-MM-DD)
	@$(PY) -m src.tools.freshness_replay \
		$(if $(DATE),--date $(DATE)) \
		$(if $(LEGACY),--legacy-chain-window) \
		$(if $(JSON),--json)

.PHONY: normalizer-cache-healthcheck-json
normalizer-cache-healthcheck-json: ## Healthcheck output as JSON (for monitoring scrapers)
	@$(PY) -m src.tools.normalizer_cache_healthcheck \
		--max-age-hours $(NORMALIZER_MAX_AGE_HOURS) --json

# Max pain is a daily figure (OI changes only at settlement).  This job
# replaces the old 5-min in-process loop / inline recompute that scanned
# option_chains during the cash session and starved the Analytics engine.
# Override the symbol set with: make max-pain-refresh MAX_PAIN_SYMBOLS="SPY QQQ"
.PHONY: max-pain-refresh
max-pain-refresh: ## Recompute the daily max-pain OI snapshot (run nightly, off-process)
	@echo "$(BLUE)=== Refreshing max-pain OI snapshot ===$(NC)"
	@$(PY) -m src.tools.max_pain_refresh \
		$(if $(MAX_PAIN_SYMBOLS),--symbols $(MAX_PAIN_SYMBOLS))

.PHONY: max-pain-refresh-healthcheck
max-pain-refresh-healthcheck: ## Verify the snapshot caught up to chain data (0=ok,1=behind,2=db err)
	@$(PY) -m src.tools.max_pain_healthcheck \
		$(if $(MAX_PAIN_SYMBOLS),--symbols $(MAX_PAIN_SYMBOLS))

.PHONY: max-pain-refresh-install
max-pain-refresh-install: ## Install the daily max-pain refresh timer (05:00 ET)
	@echo "$(BLUE)=== Installing Max-Pain Refresh Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-max-pain-refresh.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-max-pain-refresh.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-max-pain-refresh.timer
	@echo "$(GREEN)✅ Max-pain-refresh timer (05:00 ET) installed and started$(NC)"
	@echo "$(YELLOW)Status:      systemctl status zerogex-oa-max-pain-refresh.timer$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-max-pain-refresh$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-max-pain-refresh.service$(NC)"

.PHONY: max-pain-refresh-status
max-pain-refresh-status: ## Show max-pain refresh timer status + last/next fire + recent log
	@echo "$(BLUE)=== Max-Pain Refresh Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-max-pain-refresh.timer' || true
	@echo ""
	@systemctl status zerogex-oa-max-pain-refresh.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-max-pain-refresh -n 30 --no-pager || true

# =============================================================================
# Market Tide snapshots (every 5 min cash session + historical backfill)
# =============================================================================
# /api/flow/market-tide is a pure cache read over market_tide_snapshots. The
# refresh timer writes the live reading every 5 min through the session and
# freezes it at the 16:00 ET close; the backfill seeds prior sessions from
# retained history so the metric is populated immediately after a deploy.
# Override the window set with: make market-tide-refresh MARKET_TIDE_WINDOWS="5 15"
.PHONY: market-tide-refresh
market-tide-refresh: ## Write the current Market Tide snapshot (every 5 min via timer; RTH-gated)
	@echo "$(BLUE)=== Refreshing Market Tide snapshot ===$(NC)"
	@$(PY) -m src.tools.market_tide_refresh \
		$(if $(MARKET_TIDE_WINDOWS),--windows $(MARKET_TIDE_WINDOWS))

# Seed / repair the snapshot history. Override range + granularity with
# MARKET_TIDE_DAYS / MARKET_TIDE_START / MARKET_TIDE_END / MARKET_TIDE_CADENCE.
.PHONY: market-tide-backfill
market-tide-backfill: ## Seed market_tide_snapshots from history (default: last 90 days, closes)
	@echo "$(BLUE)=== Backfilling Market Tide snapshots ===$(NC)"
	@$(PY) -m src.tools.market_tide_backfill \
		$(if $(MARKET_TIDE_DAYS),--days $(MARKET_TIDE_DAYS)) \
		$(if $(MARKET_TIDE_START),--start $(MARKET_TIDE_START)) \
		$(if $(MARKET_TIDE_END),--end $(MARKET_TIDE_END)) \
		$(if $(MARKET_TIDE_CADENCE),--cadence-minutes $(MARKET_TIDE_CADENCE)) \
		$(if $(MARKET_TIDE_WINDOWS),--windows $(MARKET_TIDE_WINDOWS))

.PHONY: market-tide-snapshot-healthcheck
market-tide-snapshot-healthcheck: ## Verify each window has a Market Tide snapshot (0=ok,1=missing,2=db err)
	@$(PY) -m src.tools.market_tide_snapshot_healthcheck \
		$(if $(MARKET_TIDE_WINDOWS),--windows $(MARKET_TIDE_WINDOWS))

.PHONY: market-tide-refresh-install
market-tide-refresh-install: ## Install the 5-min Market Tide refresh timer (cash session)
	@echo "$(BLUE)=== Installing Market Tide Refresh Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-market-tide-refresh.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-market-tide-refresh.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-market-tide-refresh.timer
	@echo "$(GREEN)✅ Market-tide-refresh timer (every 5 min, cash session) installed and started$(NC)"
	@echo "$(YELLOW)Status:      systemctl status zerogex-oa-market-tide-refresh.timer$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-market-tide-refresh$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-market-tide-refresh.service$(NC)"
	@echo "$(YELLOW)Backfill:    make market-tide-backfill$(NC)"

.PHONY: market-tide-refresh-status
market-tide-refresh-status: ## Show Market Tide refresh timer status + last/next fire + recent log
	@echo "$(BLUE)=== Market Tide Refresh Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-market-tide-refresh.timer' || true
	@echo ""
	@systemctl status zerogex-oa-market-tide-refresh.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-market-tide-refresh -n 30 --no-pager || true

# =============================================================================
# Gamma Regime per-session reads (Gamma Shift page)
# =============================================================================
# One row per trading day in gex_regime_session.  Two surfaces need them and
# nothing else produces them:
#
#   * the Session History strip on /gamma-shift renders one bar per stored
#     session — with no rows it renders "No stored sessions yet", forever;
#   * the same rows are the trailing z-score denominator that lets the live
#     Gamma Regime Shift card say "dramatically" and mean it.  Under
#     MIN_SESSIONS_FOR_SIGMA (10) rows the card bootstraps off the chain and
#     labels its magnitude provisional.
#
# So a fresh deploy wants BOTH: `regime-session-backfill` once to seed the
# window, then the 15-min timer to keep today's row current.  Override the
# symbol set with SYMBOLS or the $BULLETIN_TWEET_SYMBOLS env var.
.PHONY: regime-session-refresh
regime-session-refresh: ## Recompute today's Gamma Regime session read (every 15 min via timer; RTH-gated)
	@echo "$(BLUE)=== Refreshing Gamma Regime session read ===$(NC)"
	@$(PY) -m src.tools.regime_session_refresh \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(REGIME_SESSION_FORCE),--force)

# Seed / repair the stored window.  60 weekdays takes a symbol straight from
# the provisional bootstrap magnitude to the strong trailing claim.
.PHONY: regime-session-backfill
regime-session-backfill: ## Seed gex_regime_session from history (default: last 60 weekdays)
	@echo "$(BLUE)=== Backfilling Gamma Regime session reads ===$(NC)"
	@$(PY) -m src.tools.regime_session_refresh \
		--backfill $(or $(REGIME_SESSION_DAYS),60) \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(REGIME_SESSION_AS_OF),--as-of $(REGIME_SESSION_AS_OF)) \
		$(if $(DRY_RUN),--dry-run)

.PHONY: regime-session-refresh-install
regime-session-refresh-install: ## Install the 15-min Gamma Regime session refresh timer (cash session)
	@echo "$(BLUE)=== Installing Gamma Regime Session Refresh Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-regime-session-refresh.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-regime-session-refresh.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-regime-session-refresh.timer
	@echo "$(GREEN)✅ Regime-session-refresh timer (every 15 min, cash session) installed and started$(NC)"
	@echo "$(YELLOW)Status:      systemctl status zerogex-oa-regime-session-refresh.timer$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-regime-session-refresh$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-regime-session-refresh.service$(NC)"
	@echo "$(YELLOW)Backfill:    make regime-session-backfill$(NC)"

# Which z-score denominator the QUIET cut should use, measured rather than
# argued.  Read-only: it reports the shape of each symbol's stored shift
# distribution and the QUIET rate each candidate scale would have produced.
# `quiet%` should land near 25%; SPY against SPX is the cross-check that
# settles a disagreement, since they track the same index.
.PHONY: regime-scale-report
regime-scale-report: ## Compare candidate z-score denominators against the stored regime history (read-only)
	@$(PY) -m src.tools.regime_scale_report \
		$(if $(SYMBOLS),--symbols $(SYMBOLS)) \
		$(if $(REGIME_SCALE_JSON),--json $(REGIME_SCALE_JSON))

.PHONY: regime-session-refresh-status
regime-session-refresh-status: ## Show Gamma Regime session refresh timer status + last/next fire + recent log
	@echo "$(BLUE)=== Gamma Regime Session Refresh Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-regime-session-refresh.timer' || true
	@echo ""
	@systemctl status zerogex-oa-regime-session-refresh.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-regime-session-refresh -n 30 --no-pager || true

# =============================================================================
# Yesterday's Scorecard auto-tweet (16:15 ET weekdays)
# =============================================================================
# Daily one-line recap of Action Cards emitted + per-signal flip P&L, posted to
# the brand X account via the 4:15 PM ET timer.  Until X_BOT_BEARER_TOKEN is
# configured in .env, every run dry-logs the tweet copy.  Override the symbol
# with SCORECARD_SYMBOL=SPY (default), or the date with SCORECARD_DATE=YYYY-MM-DD.
.PHONY: scorecard-tweet-dry-run
scorecard-tweet-dry-run: ## Dry-run today's scorecard tweet (always logs copy, never posts)
	@echo "$(BLUE)=== Dry-run Yesterday's Scorecard tweet ===$(NC)"
	@$(PY) -m src.jobs.scorecard_tweet \
		$(if $(SCORECARD_DATE),--date $(SCORECARD_DATE)) \
		$(if $(SCORECARD_SYMBOL),--symbol $(SCORECARD_SYMBOL))

.PHONY: scorecard-tweet-post
scorecard-tweet-post: ## Actually post today's scorecard tweet (needs X_BOT_BEARER_TOKEN)
	@echo "$(BLUE)=== Posting Yesterday's Scorecard tweet ===$(NC)"
	@$(PY) -m src.jobs.scorecard_tweet --post \
		$(if $(SCORECARD_DATE),--date $(SCORECARD_DATE)) \
		$(if $(SCORECARD_SYMBOL),--symbol $(SCORECARD_SYMBOL))

.PHONY: scorecard-tweet-install
scorecard-tweet-install: ## Install the daily scorecard tweet timer (16:15 ET Mon-Fri)
	@echo "$(BLUE)=== Installing Scorecard Tweet Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-scorecard-tweet.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-scorecard-tweet.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-scorecard-tweet.timer
	@echo "$(GREEN)✅ Scorecard tweet timer (16:15 ET Mon-Fri) installed and started$(NC)"
	@echo "$(YELLOW)Status:      systemctl status zerogex-oa-scorecard-tweet.timer$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-scorecard-tweet$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-scorecard-tweet.service$(NC)"

.PHONY: scorecard-tweet-status
scorecard-tweet-status: ## Show scorecard tweet timer status + last/next fire + recent log
	@echo "$(BLUE)=== Scorecard Tweet Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-scorecard-tweet.timer' || true
	@echo ""
	@systemctl status zerogex-oa-scorecard-tweet.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-scorecard-tweet -n 30 --no-pager || true

# =============================================================================
# Daily Gamma Forecast Card + 4 PM Receipt (07:00 + 16:05 ET weekdays)
# =============================================================================
# Two crons that commit + grade one immutable daily_forecast row per trading
# day per symbol.  Override symbol with FORECAST_SYMBOLS=SPY (default), or
# backfill a specific date with FORECAST_DATE=YYYY-MM-DD.
.PHONY: forecast-writer-dry-run
forecast-writer-dry-run: ## Dry-run today's morning forecast (always logs, never writes)
	@echo "$(BLUE)=== Dry-run Gamma Forecast writer ===$(NC)"
	@$(PY) -m src.jobs.forecast_writer --dry-run \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOLS),--symbol $(FORECAST_SYMBOLS))

.PHONY: forecast-writer
forecast-writer: ## Write today's morning forecast row (idempotent; immutable after first write)
	@echo "$(BLUE)=== Writing Gamma Forecast morning row ===$(NC)"
	@$(PY) -m src.jobs.forecast_writer \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOLS),--symbol $(FORECAST_SYMBOLS))

.PHONY: forecast-receipt-dry-run
forecast-receipt-dry-run: ## Dry-run today's forecast receipt (always logs, never writes)
	@echo "$(BLUE)=== Dry-run Gamma Forecast receipt ===$(NC)"
	@$(PY) -m src.jobs.forecast_receipt --dry-run \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOLS),--symbol $(FORECAST_SYMBOLS))

.PHONY: forecast-receipt
forecast-receipt: ## Write today's receipt against the immutable morning commitment
	@echo "$(BLUE)=== Writing Gamma Forecast receipt ===$(NC)"
	@$(PY) -m src.jobs.forecast_receipt \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOLS),--symbol $(FORECAST_SYMBOLS))

.PHONY: cone-writer-dry-run
cone-writer-dry-run: ## Dry-run one intraday cone fire (always logs, never writes). Vars: CONE_AT=YYYY-MM-DDTHH:MM
	@echo "$(BLUE)=== Dry-run intraday cone writer ===$(NC)"
	@$(PY) -m src.jobs.intraday_cone_writer --dry-run \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(CONE_AT),--at $(CONE_AT) --allow-off-window) \
		$(if $(FORECAST_SYMBOLS),--symbol $(FORECAST_SYMBOLS))

.PHONY: cone-writer
cone-writer: ## Commit one intraday cone fire (idempotent; immutable after first write)
	@echo "$(BLUE)=== Committing intraday cone ===$(NC)"
	@$(PY) -m src.jobs.intraday_cone_writer \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(CONE_AT),--at $(CONE_AT) --allow-off-window) \
		$(if $(FORECAST_SYMBOLS),--symbol $(FORECAST_SYMBOLS))

.PHONY: cone-receipt-dry-run
cone-receipt-dry-run: ## Dry-run grading of every matured cone horizon (never writes)
	@echo "$(BLUE)=== Dry-run intraday cone grading ===$(NC)"
	@$(PY) -m src.jobs.intraday_cone_receipt --dry-run \
		$(if $(CONE_AT),--at $(CONE_AT))

.PHONY: cone-receipt
cone-receipt: ## Grade every matured cone horizon (write-once per claim)
	@echo "$(BLUE)=== Grading matured cone horizons ===$(NC)"
	@$(PY) -m src.jobs.intraday_cone_receipt \
		$(if $(CONE_AT),--at $(CONE_AT))

.PHONY: cone-backfill
cone-backfill: ## Replay a whole session's cone fires at 15m spacing. Vars: FORECAST_DATE=YYYY-MM-DD (required)
	@echo "$(BLUE)=== Backfilling intraday cones for $(FORECAST_DATE) ===$(NC)"
	@if [ -z "$(FORECAST_DATE)" ]; then \
		echo "$(RED)FORECAST_DATE=YYYY-MM-DD is required$(NC)"; exit 1; \
	fi
	@for t in 09:45 10:00 10:15 10:30 10:45 11:00 11:15 11:30 11:45 \
			  12:00 12:15 12:30 12:45 13:00 13:15 13:30 13:45 \
			  14:00 14:15 14:30 14:45 15:00 15:15 15:30; do \
		$(PY) -m src.jobs.intraday_cone_writer \
			--date $(FORECAST_DATE) --at "$(FORECAST_DATE)T$$t" \
			$(if $(FORECAST_SYMBOLS),--symbol $(FORECAST_SYMBOLS)) || true; \
	done
	@echo "$(YELLOW)Now grade them:  make cone-receipt$(NC)"

.PHONY: cone-calibration
cone-calibration: ## Per-session cone report: predicted vs realized hold, and model vol basis vs what the tape did. Vars: SESSIONS=20 (default), SYMBOL=SPY (optional scope).
	@echo "$(BLUE)=== Cone Calibration Report ===$(NC)"
	@SESSIONS="$${SESSIONS:-20}"; \
	SYMBOL_FILTER=""; \
	if [ -n "$${SYMBOL}" ]; then SYMBOL_FILTER="AND symbol = '$${SYMBOL}'"; fi; \
	echo "$(YELLOW)vol_ratio = what the tape actually did, over what the model's vol basis$(NC)"; \
	echo "$(YELLOW)expected. 1.00 is an ordinary day. Well BELOW 1 means the bands were$(NC)"; \
	echo "$(YELLOW)drawn for more movement than happened, so they hold more often than$(NC)"; \
	echo "$(YELLOW)predicted -- underconfident. Well ABOVE 1 is the reverse.$(NC)"; \
	echo "$(YELLOW)gap = realized hold rate minus mean predicted. Near 0 is calibrated.$(NC)"; \
	echo "$(YELLOW)vol_anchor is what the cone assumed today would deliver against a$(NC)"; \
	echo "$(YELLOW)normal day, and anchor_src says where it came from: 'measured' is$(NC)"; \
	echo "$(YELLOW)the median of prior GRADED sessions, 'committed' is the morning$(NC)"; \
	echo "$(YELLOW)forecast's prediction (which itself falls back to a neutral 1.0 on$(NC)"; \
	echo "$(YELLOW)a cold start), 'none' is no claim at all. If vol_anchor sits near$(NC)"; \
	echo "$(YELLOW)1.00 while vol_ratio sits near 0.5, the anchor is the problem.$(NC)"; \
	echo "$(YELLOW)realized_range_pct is the FULL 09:30-16:00 cash session from$(NC)"; \
	echo "$(YELLOW)underlying_quotes. It deliberately does not reuse the graded$(NC)"; \
	echo "$(YELLOW)windows: those start at 10:15 and so miss the opening 45 minutes,$(NC)"; \
	echo "$(YELLOW)which carry 23% of the day's variance -- measuring there understated$(NC)"; \
	echo "$(YELLOW)the range by ~12% and biased vol_ratio low.$(NC)"; \
	echo "$(YELLOW)chop = how far price actually TRAVELLED over the range it covered.$(NC)"; \
	echo "$(YELLOW)A one-way trend day is near 1; a day that sawtooths through the same$(NC)"; \
	echo "$(YELLOW)range is many times that. It is here because the cone grades PATH$(NC)"; \
	echo "$(YELLOW)containment -- price must never leave the band at any point -- while$(NC)"; \
	echo "$(YELLOW)vol_ratio only knows high minus low. Two days with the same range and$(NC)"; \
	echo "$(YELLOW)very different chop break very different numbers of bands, and$(NC)"; \
	echo "$(YELLOW)vol_ratio cannot tell them apart. A normal vol_ratio sitting next to a$(NC)"; \
	echo "$(YELLOW)high chop and a large negative gap means the day was JAGGED, not big --$(NC)"; \
	echo "$(YELLOW)which is a different problem from the vol basis being wrong.$(NC)"; \
	echo ""; \
	echo "$(BLUE)--- Per session x symbol ---$(NC)"; \
	$(PSQL) -P pager=off -c "WITH c AS ( \
		SELECT session_date, symbol, \
		       COUNT(*) AS claims, \
		       COUNT(*) FILTER (WHERE held) AS held_n, \
		       AVG(hold_prob) AS mean_pred, \
		       AVG(daily_sigma / NULLIF(anchor_spot,0)) AS sigma_frac, \
		       AVG(vol_ratio_applied) AS vol_anchor, \
		       MIN(vol_ratio_source) AS anchor_src, \
		       model_version AS model_ver, \
		       AVG(anchor_spot) AS spot \
		FROM intraday_forecast \
		WHERE held IS NOT NULL $${SYMBOL_FILTER} \
		  AND session_date >= (CURRENT_DATE - ($${SESSIONS} * 2)) \
		GROUP BY session_date, symbol, model_version), \
		tape AS ( \
		SELECT d, symbol, MAX(high) - MIN(low) AS rng, SUM(ABS(dc)) AS path \
		FROM ( \
		  SELECT (timestamp AT TIME ZONE 'America/New_York')::date AS d, \
		         symbol, high, low, \
		         close - LAG(close) OVER (PARTITION BY symbol, \
		             (timestamp AT TIME ZONE 'America/New_York')::date \
		             ORDER BY timestamp) AS dc \
		  FROM underlying_quotes \
		  WHERE timestamp >= ((CURRENT_DATE - ($${SESSIONS} * 2))::timestamp \
		                      AT TIME ZONE 'America/New_York') \
		    AND symbol = ANY(ARRAY(SELECT DISTINCT symbol FROM c)) \
		    AND (timestamp AT TIME ZONE 'America/New_York')::time \
		        BETWEEN TIME '09:30' AND TIME '16:00' \
		) b GROUP BY 1, 2), \
		s AS ( \
		SELECT c.*, t.rng / NULLIF(c.spot,0) AS realized_frac, \
		       t.path / NULLIF(t.rng, 0) AS chop \
		FROM c LEFT JOIN tape t \
		  ON t.d = c.session_date AND t.symbol = c.symbol) \
		SELECT session_date, symbol, claims, \
		       ROUND(100.0 * held_n / claims, 1) AS hold_pct, \
		       ROUND(100.0 * mean_pred, 1)       AS pred_pct, \
		       ROUND(100.0 * (held_n::numeric / claims - mean_pred), 1) AS gap_pts, \
		       ROUND(vol_anchor::numeric, 2)     AS vol_anchor, \
		       anchor_src, \
		       model_ver, \
		       ROUND(100.0 * sigma_frac, 3)      AS model_sigma_pct, \
		       ROUND(100.0 * realized_frac, 3)   AS realized_range_pct, \
		       ROUND((realized_frac / NULLIF(1.5958 * sigma_frac, 0))::numeric, 2) AS vol_ratio, \
		       ROUND(chop::numeric, 1)           AS chop \
		FROM s ORDER BY session_date DESC, symbol, model_ver;" || echo "$(YELLOW)(the per-session query FAILED -- its error is above. The other sections are unaffected.)$(NC)"; \
	echo ""; \
	echo "$(BLUE)--- Per SYMBOL (current cohort only) ---$(NC)"; \
	echo "$(YELLOW)Read this before the per-horizon table. An aggregate gap near zero$(NC)"; \
	echo "$(YELLOW)can be every symbol calibrated, or two large biases cancelling -- and$(NC)"; \
	echo "$(YELLOW)those call for opposite actions. The published page filters by symbol,$(NC)"; \
	echo "$(YELLOW)so a reader on one symbol sees ITS numbers, not this average.$(NC)"; \
	echo "$(YELLOW)baseline is the Brier of the honest strawman: always predict this$(NC)"; \
	echo "$(YELLOW)symbol's own realized hold rate. skill = 1 - brier/baseline, so it$(NC)"; \
	echo "$(YELLOW)asks whether the PER-CLAIM confidence carried information or whether$(NC)"; \
	echo "$(YELLOW)the cone merely discovered that ~80% of bands hold. gap_pts near zero$(NC)"; \
	echo "$(YELLOW)with skill near zero is a calibrated model that has told you nothing,$(NC)"; \
	echo "$(YELLOW)and it is the state a published hold probability must not be in --$(NC)"; \
	echo "$(YELLOW)which is why cone_tweet gates on skill and not on gap_pts.$(NC)"; \
	echo "$(YELLOW)SPLIT BY MODEL, for the same reason the per-horizon table is. This$(NC)"; \
	echo "$(YELLOW)table pooled versions until 2026-09-27 and reported one publishable$(NC)"; \
	echo "$(YELLOW)verdict per symbol over a mix of two models, which is not a verdict$(NC)"; \
	echo "$(YELLOW)about either of them. Compare a version only against itself, and only$(NC)"; \
	echo "$(YELLOW)over sessions both versions actually cover.$(NC)"; \
	$(PSQL) -P pager=off -c "WITH s AS ( \
		SELECT symbol, model_version, COUNT(*) AS claims, \
		       COUNT(*) FILTER (WHERE held)::numeric / COUNT(*) AS h, \
		       AVG(hold_prob) AS pred, \
		       AVG(brier)     AS brier \
		FROM intraday_forecast \
		WHERE held IS NOT NULL AND vol_ratio_source IS NOT NULL $${SYMBOL_FILTER} \
		  AND session_date >= (CURRENT_DATE - ($${SESSIONS} * 2)) \
		GROUP BY symbol, model_version) \
		SELECT model_version, symbol, claims, \
		       ROUND(100.0 * h, 1)            AS hold_pct, \
		       ROUND(100.0 * pred, 1)         AS pred_pct, \
		       ROUND(100.0 * (h - pred), 1)   AS gap_pts, \
		       ROUND(brier::numeric, 4)       AS brier, \
		       ROUND((h * (1 - h))::numeric, 4) AS baseline, \
		       ROUND((1 - brier / NULLIF(h * (1 - h), 0))::numeric, 4) AS skill, \
		       CASE WHEN (1 - brier / NULLIF(h * (1 - h), 0)) >= 0.01 \
		            THEN 'yes' ELSE 'NO' END AS publishable \
		FROM s ORDER BY model_version DESC, skill DESC NULLS LAST;" || echo "$(YELLOW)(the per-symbol query FAILED -- its error is above. The other sections are unaffected.)$(NC)"; \
	echo ""; \
	echo "$(BLUE)--- Per horizon, SPLIT BY MODEL ---$(NC)"; \
	echo "$(YELLOW)Never read across rows here. A session backfilled under an older$(NC)"; \
	echo "$(YELLOW)model is not evidence about the current one, and averaging the two$(NC)"; \
	echo "$(YELLOW)makes a stale cohort look like a regression. 'pre-anchor' marks rows$(NC)"; \
	echo "$(YELLOW)written before the vol anchor existed -- re-backfill those sessions$(NC)"; \
	echo "$(YELLOW)before drawing any conclusion from them.$(NC)"; \
	$(PSQL) -P pager=off -c "SELECT model_version, \
		       CASE WHEN vol_ratio_source IS NULL THEN 'pre-anchor' ELSE 'current' END AS cohort, \
		       horizon_min, COUNT(*) AS claims, \
		       ROUND(100.0 * COUNT(*) FILTER (WHERE held) / COUNT(*), 1) AS hold_pct, \
		       ROUND(100.0 * AVG(hold_prob), 1) AS pred_pct, \
		       ROUND(100.0 * (COUNT(*) FILTER (WHERE held)::numeric / COUNT(*) - AVG(hold_prob)), 1) AS gap_pts, \
		       ROUND(AVG(brier)::numeric, 4) AS brier \
		FROM intraday_forecast \
		WHERE held IS NOT NULL $${SYMBOL_FILTER} \
		  AND session_date >= (CURRENT_DATE - ($${SESSIONS} * 2)) \
		GROUP BY model_version, cohort, horizon_min \
		ORDER BY model_version, cohort, horizon_min;" || echo "$(YELLOW)(the per-horizon query FAILED -- its error is above. The other sections are unaffected.)$(NC)"; \
	echo ""; \
	echo "$(YELLOW)One session decides nothing -- a quiet day and a wrong vol basis look$(NC)"; \
	echo "$(YELLOW)identical in a single row. Backfill several sessions, including a$(NC)"; \
	echo "$(YELLOW)volatile one, before changing any constant. If vol_ratio sits near 1$(NC)"; \
	echo "$(YELLOW)while gap_pts stays large, the vol basis is fine and the cone geometry$(NC)"; \
	echo "$(YELLOW)is what needs tuning. If vol_ratio is persistently far from 1, the$(NC)"; \
	echo "$(YELLOW)basis is the problem and tuning the geometry would just paper over it.$(NC)"

.PHONY: cone-tweet-preview
cone-tweet-preview: ## Render what the cone receipt tweet WOULD have said on each of the last N sessions. Never posts. Vars: SESSIONS=10
	@echo "$(BLUE)=== Cone tweet preview (nothing is posted) ===$(NC)"
	@echo "$(YELLOW)Each block is one session: the exact copy that would have gone out$(NC)"
	@echo "$(YELLOW)that evening, the gate's verdict on it, and the per-symbol numbers$(NC)"
	@echo "$(YELLOW)underneath. The record shown is the record AS OF that session's$(NC)"
	@echo "$(YELLOW)close -- not today's totals backdated, which would be reporting a$(NC)"
	@echo "$(YELLOW)track record that did not exist yet.$(NC)"
	@echo "$(YELLOW)Read the per-symbol block before deciding anything: an aggregate can$(NC)"
	@echo "$(YELLOW)clear the gate while one symbol inside it has no skill at all.$(NC)"
	@echo ""
	@$(PY) -m src.jobs.cone_tweet --preview-sessions $${SESSIONS:-10}

.PHONY: cone-tweet-dry-run
cone-tweet-dry-run: ## Dry-run today's cone receipt tweet (assembles + gates + logs, posts nothing). Vars: FORECAST_DATE=YYYY-MM-DD
	@echo "$(BLUE)=== Dry-run cone receipt tweet ===$(NC)"
	@$(PY) -m src.jobs.cone_tweet --mode receipt \
		$$( [ -n "$${FORECAST_DATE}" ] && echo "--date $${FORECAST_DATE}" ) \
		$$( [ -n "$${FORECAST_DATE}" ] && echo "--allow-non-trading-day" )

.PHONY: cone-tweet-email
cone-tweet-email: ## Send yourself one cone draft email right now, to check it renders. Vars: FORECAST_DATE=YYYY-MM-DD
	@echo "$(BLUE)=== Sending one cone draft email ===$(NC)"
	@echo "$(YELLOW)Goes to CONE_TWEET_EMAIL_TO, or BULLETIN_TWEET_EMAIL_TO if that$(NC)"
	@echo "$(YELLOW)is unset. Reuses RESEND_API_KEY and RESEND_FROM_EMAIL from .env.$(NC)"
	@echo "$(YELLOW)Posts nothing -- there is no --post here and no way to add one.$(NC)"
	@$(PY) -m src.jobs.cone_tweet --mode receipt --email \
		$$( [ -n "$${FORECAST_DATE}" ] && echo "--date $${FORECAST_DATE}" ) \
		$$( [ -n "$${FORECAST_DATE}" ] && echo "--allow-non-trading-day" )

.PHONY: cone-tweet-install
cone-tweet-install: ## Install the 16:15 ET cone tweet timer IN REVIEW MODE (emails you the draft, posts nothing).
	@echo "$(BLUE)=== Installing Cone Tweet Timer (review mode) ===$(NC)"
	@echo "$(YELLOW)The unit ships WITHOUT --post. Every weekday at 16:15 ET it builds$(NC)"
	@echo "$(YELLOW)the tweet, runs the publication gate, emails you the draft, journals$(NC)"
	@echo "$(YELLOW)everything -- and posts nothing. The email arrives whether the gate$(NC)"
	@echo "$(YELLOW)cleared or refused; the refused days are the informative ones, since$(NC)"
	@echo "$(YELLOW)they show how far the weakest symbol still is from clearing.$(NC)"
	@echo "$(YELLOW)Needs CONE_TWEET_EMAIL_TO (or BULLETIN_TWEET_EMAIL_TO) in .env.$(NC)"
	@echo "$(YELLOW)Check it renders first:  make cone-tweet-email$(NC)"
	@echo "$(YELLOW)To go live LATER: add --post to the ExecStart line in$(NC)"
	@echo "$(YELLOW)/etc/systemd/system/zerogex-oa-cone-tweet.service, then daemon-reload.$(NC)"
	@sudo cp setup/systemd/zerogex-oa-cone-tweet.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-cone-tweet.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-cone-tweet.timer
	@echo "$(GREEN)✅ Cone tweet timer installed (dry-run)$(NC)"
	@echo ""
	@systemctl list-timers --all --no-pager 'zerogex-oa-cone-tweet.timer' || true
	@echo ""
	@echo "$(YELLOW)Logs:  journalctl -u zerogex-oa-cone-tweet -f$(NC)"

.PHONY: cone-install
cone-install: ## Install + enable ONLY the two intraday cone timers (writer 15m 09:45-15:30, grader 10:05-16:50).
	@echo "$(BLUE)=== Installing Intraday Cone Timers ===$(NC)"
	@echo "$(YELLOW)Deliberately narrower than forecast-install, which also re-copies and$(NC)"
	@echo "$(YELLOW)re-enables the four daily-forecast units. Those are already running in$(NC)"
	@echo "$(YELLOW)production, and there is no reason to touch a working cron to start a$(NC)"
	@echo "$(YELLOW)new one.$(NC)"
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-writer.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-writer.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-receipt.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-receipt.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-forecast-cone-writer.timer
	@sudo systemctl enable --now zerogex-oa-forecast-cone-receipt.timer
	@echo "$(GREEN)✅ Cone timers installed$(NC)"
	@echo ""
	@systemctl list-timers --all --no-pager 'zerogex-oa-forecast-cone-*' || true
	@echo ""
	@echo "$(YELLOW)The writer only fires 09:45-15:30 ET Mon-Fri, so NEXT will read$(NC)"
	@echo "$(YELLOW)tomorrow morning outside those hours -- that is the window, not a fault.$(NC)"
	@echo "$(YELLOW)Symbols come from FORECAST_SYMBOLS in .env (systemd reads that file, NOT$(NC)"
	@echo "$(YELLOW)your shell); unset there, the writer silently does SPY alone.$(NC)"
	@echo "$(YELLOW)Logs:  journalctl -u zerogex-oa-forecast-cone-writer -f$(NC)"

.PHONY: cone-status
cone-status: ## Cone timers, last/next fire, recent logs, and today's committed claims.
	@echo "$(BLUE)=== Cone Timers ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-forecast-cone-*' || true
	@echo ""
	@echo "$(BLUE)=== Today's committed claims ===$(NC)"
	@$(PSQL) -c "SELECT symbol, COUNT(*) AS claims, COUNT(DISTINCT forecast_ts) AS fires, \
		MIN(forecast_ts) AS first_fire, MAX(forecast_ts) AS last_fire, \
		MIN(model_version) AS model_ver \
		FROM intraday_forecast WHERE session_date = CURRENT_DATE \
		GROUP BY symbol ORDER BY symbol;"
	@echo ""
	@echo "$(BLUE)=== Recent writer log ===$(NC)"
	@sudo journalctl -u zerogex-oa-forecast-cone-writer -n 20 --no-pager || true

.PHONY: cone-tune
cone-tune: ## Sweep cone parameters against GRADED claims offline -- no re-backfill. Vars: SESSIONS=60, HOLDOUT=0.33, OBJECTIVE=brier|gap, SYMBOL=NDX
	@echo "$(BLUE)=== Cone Parameter Sweep (offline, against stored claims) ===$(NC)"
	@echo "$(YELLOW)Every graded claim stores the window extremes the tape reached, which$(NC)"
	@echo "$(YELLOW)decide whether ANY band would have held -- so candidates are scored$(NC)"
	@echo "$(YELLOW)against real outcomes without re-running a backfill.$(NC)"
	@echo "$(YELLOW)HOLDOUT splits by SESSION, not by claim: claims within a session are$(NC)"
	@echo "$(YELLOW)nowhere near independent, so a per-claim split would leak and report a$(NC)"
	@echo "$(YELLOW)fit far better than it is. Ship nothing that fails out of sample.$(NC)"
	@$(PY) -m src.jobs.cone_tune \
		$(if $(SESSIONS),--sessions $(SESSIONS)) \
		$(if $(HOLDOUT),--holdout $(HOLDOUT)) \
		$(if $(OBJECTIVE),--objective $(OBJECTIVE)) \
		$(if $(SYMBOL),--symbol $(SYMBOL))

.PHONY: cone-prune
cone-prune: ## Delete intraday_forecast rows for a session. Vars: SESSION=YYYY-MM-DD (required), SYMBOL=SPY (optional scope). Dry-run by default; pass CONFIRM=yes to execute.
	@echo "$(BLUE)=== Cone Prune (intraday_forecast) ===$(NC)"
	@if [ -z "$${SESSION}" ]; then \
		echo "$(RED)SESSION=YYYY-MM-DD is required -- refusing to run without an explicit session.$(NC)"; \
		echo "$(YELLOW)Deletes every cone committed for that ONE session.$(NC)"; \
		echo "$(YELLOW)  make cone-prune SESSION=2026-09-18                 # all symbols$(NC)"; \
		echo "$(YELLOW)  make cone-prune SESSION=2026-09-18 SYMBOL=SPY      # scope to one symbol$(NC)"; \
		echo "$(YELLOW)  make cone-prune SESSION=2026-09-18 CONFIRM=yes     # actually delete$(NC)"; \
		exit 1; \
	fi; \
	if ! echo "$${SESSION}" | grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2}$$'; then \
		echo "$(RED)SESSION='$${SESSION}' is not a YYYY-MM-DD date.$(NC)"; \
		exit 1; \
	fi; \
	SYMBOL_FILTER=""; \
	if [ -n "$${SYMBOL}" ]; then \
		echo "$(YELLOW)Scoping to SYMBOL='$${SYMBOL}'.$(NC)"; \
		SYMBOL_FILTER="AND symbol = '$${SYMBOL}'"; \
	else \
		echo "$(YELLOW)No SYMBOL set -> ALL symbols.$(NC)"; \
	fi; \
	echo "$(YELLOW)Target: intraday_forecast rows with session_date = '$${SESSION}' (permanent DELETE).$(NC)"; \
	echo "$(YELLOW)Cones are immutable once written, so a backfill produced from bad inputs$(NC)"; \
	echo "$(YELLOW)cannot be corrected in place -- it has to be deleted and re-run. That is$(NC)"; \
	echo "$(YELLOW)the ONLY reason this target exists. Deleting a session that was committed$(NC)"; \
	echo "$(YELLOW)live erases a public claim and the verdict it earned; do not.$(NC)"; \
	echo "$(BLUE)--- Rows to delete (grouped by symbol) ---$(NC)"; \
	$(PSQL) -c "SELECT symbol, COUNT(*) AS n_claims, COUNT(DISTINCT forecast_ts) AS n_fires, \
		COUNT(*) FILTER (WHERE graded_at IS NOT NULL) AS graded, \
		COUNT(*) FILTER (WHERE held) AS held, \
		MIN(anchor_spot) AS min_anchor, MAX(anchor_spot) AS max_anchor \
		FROM intraday_forecast WHERE session_date = '$${SESSION}' $${SYMBOL_FILTER} \
		GROUP BY symbol ORDER BY symbol;"; \
	echo "$(YELLOW)min_anchor = max_anchor means the writer never re-anchored -- the symptom$(NC)"; \
	echo "$(YELLOW)of a backfill run before the point-in-time read fix.$(NC)"; \
	if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to DELETE the rows above.$(NC)"; \
	else \
		echo "$(BLUE)--- Deleting ---$(NC)"; \
		ROWS=$$($(PSQL) -t -A -c "WITH deleted AS (DELETE FROM intraday_forecast WHERE session_date = '$${SESSION}' $${SYMBOL_FILTER} RETURNING 1) SELECT COUNT(*) FROM deleted;"); \
		echo "$(GREEN)✓ Deleted $${ROWS} intraday_forecast row(s) for $${SESSION}.$(NC)"; \
		echo "$(YELLOW)Re-run:  make cone-backfill FORECAST_DATE=$${SESSION} && make cone-receipt$(NC)"; \
	fi

.PHONY: forecast-prune
forecast-prune: ## Delete daily_forecast rows before a cutoff. Vars: BEFORE=YYYY-MM-DD (required), SYMBOL=SPY (optional scope). Dry-run by default; pass CONFIRM=yes to execute.
	@echo "$(BLUE)=== Forecast Prune (daily_forecast) ===$(NC)"
	@if [ -z "$${BEFORE}" ]; then \
		echo "$(RED)BEFORE=YYYY-MM-DD is required -- refusing to run without an explicit cutoff.$(NC)"; \
		echo "$(YELLOW)Deletes rows with date < BEFORE (BEFORE itself is kept).$(NC)"; \
		echo "$(YELLOW)  make forecast-prune BEFORE=2026-07-06             # keep 2026-07-06 and newer, all symbols$(NC)"; \
		echo "$(YELLOW)  make forecast-prune BEFORE=2026-07-06 SYMBOL=SPY  # scope to one symbol$(NC)"; \
		echo "$(YELLOW)  make forecast-prune BEFORE=2026-07-06 CONFIRM=yes # actually delete$(NC)"; \
		exit 1; \
	fi; \
	if ! echo "$${BEFORE}" | grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2}$$'; then \
		echo "$(RED)BEFORE='$${BEFORE}' is not a YYYY-MM-DD date.$(NC)"; \
		exit 1; \
	fi; \
	SYMBOL_FILTER=""; \
	if [ -n "$${SYMBOL}" ]; then \
		echo "$(YELLOW)Scoping to SYMBOL='$${SYMBOL}'.$(NC)"; \
		SYMBOL_FILTER="AND symbol = '$${SYMBOL}'"; \
	else \
		echo "$(YELLOW)No SYMBOL set -> ALL symbols.$(NC)"; \
	fi; \
	echo "$(YELLOW)Target: daily_forecast rows with date < '$${BEFORE}' (permanent DELETE).$(NC)"; \
	echo "$(YELLOW)These are immutable public commitments + 4 PM receipts. Snapshot first if$(NC)"; \
	echo "$(YELLOW)you may want them back, e.g. inside psql:$(NC)"; \
	echo "$(YELLOW)  CREATE TABLE daily_forecast_archive AS$(NC)"; \
	echo "$(YELLOW)  SELECT * FROM daily_forecast WHERE date < '$${BEFORE}' $${SYMBOL_FILTER};$(NC)"; \
	echo "$(BLUE)--- Rows to delete (grouped by symbol) ---$(NC)"; \
	$(PSQL) -c "SELECT symbol, COUNT(*) AS n_rows, MIN(date) AS oldest, MAX(date) AS newest, \
		COUNT(*) FILTER (WHERE receipt_ts IS NOT NULL) AS graded \
		FROM daily_forecast WHERE date < '$${BEFORE}' $${SYMBOL_FILTER} \
		GROUP BY symbol ORDER BY symbol;"; \
	if [ "$${CONFIRM}" != "yes" ]; then \
		echo "$(YELLOW)Dry run. Re-run with CONFIRM=yes to DELETE the rows above.$(NC)"; \
	else \
		echo "$(BLUE)--- Deleting ---$(NC)"; \
		ROWS=$$($(PSQL) -t -A -c "WITH deleted AS (DELETE FROM daily_forecast WHERE date < '$${BEFORE}' $${SYMBOL_FILTER} RETURNING 1) SELECT COUNT(*) FROM deleted;"); \
		echo "$(GREEN)✓ Deleted $${ROWS} daily_forecast row(s) before $${BEFORE}.$(NC)"; \
		echo "$(YELLOW)The /forecast list refreshes on its ISR cache (~1 h landing / ~30 min detail).$(NC)"; \
	fi

.PHONY: session-levels-dry-run
session-levels-dry-run: ## Dry-run the session-levels capture (pre-market + prev-session H/L; never writes)
	@echo "$(BLUE)=== Dry-run session-levels capture ===$(NC)"
	@$(PY) -m src.jobs.session_levels --dry-run \
		$(if $(SESSION_LEVELS_DATE),--date $(SESSION_LEVELS_DATE)) \
		$(if $(SESSION_LEVELS_SYMBOLS),--symbols $(SESSION_LEVELS_SYMBOLS))

.PHONY: session-levels
session-levels: ## Capture pre-market + previous-session high/low into session_levels
	@echo "$(BLUE)=== Capturing session levels (pre-market + prev-session H/L) ===$(NC)"
	@$(PY) -m src.jobs.session_levels \
		$(if $(SESSION_LEVELS_DATE),--date $(SESSION_LEVELS_DATE)) \
		$(if $(SESSION_LEVELS_SYMBOLS),--symbols $(SESSION_LEVELS_SYMBOLS))

.PHONY: session-levels-install
session-levels-install: ## Install the session-levels capture timer (every 5 min 04:00-09:55 ET + 10:00 finalize; Mon-Fri)
	@echo "$(BLUE)=== Installing session-levels timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-session-levels.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-session-levels.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-session-levels.timer
	@echo "$(GREEN)✅ session-levels timer installed (04:00-09:55 ET every 5 min + 10:00 finalize; Mon-Fri)$(NC)"
	@echo "$(YELLOW)Status:  systemctl list-timers 'zerogex-oa-session-levels*'$(NC)"
	@echo "$(YELLOW)Logs:    journalctl -u zerogex-oa-session-levels$(NC)"

.PHONY: session-levels-status
session-levels-status: ## Show the session-levels timer + last run logs
	@echo "$(BLUE)=== Session-levels timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-session-levels.timer' || true
	@echo ""
	@systemctl status zerogex-oa-session-levels.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-session-levels -n 30 --no-pager || true

.PHONY: forecast-calibrate-dry-run
forecast-calibrate-dry-run: ## Dry-run tonight's Layer-2 calibration nudges (never writes)
	@$(PY) -m src.jobs.forecast_calibrate --dry-run \
		$(if $(FORECAST_SYMBOLS),--symbols $(FORECAST_SYMBOLS))

.PHONY: forecast-calibrate
forecast-calibrate: ## Recalibrate Layer-2 scalars from trailing 20 receipts (per symbol)
	@$(PY) -m src.jobs.forecast_calibrate \
		$(if $(FORECAST_SYMBOLS),--symbols $(FORECAST_SYMBOLS))

.PHONY: forecast-install
forecast-install: ## Install all forecast timers (08:30 writer, 16:05 receipt, 20:00 calibrate; Mon-Fri)
	@echo "$(BLUE)=== Installing Forecast Timers ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-forecast-writer.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-writer.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-receipt.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-receipt.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-calibrate.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-calibrate.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-writer.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-writer.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-receipt.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-cone-receipt.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-forecast-writer.timer
	@sudo systemctl enable --now zerogex-oa-forecast-receipt.timer
	@sudo systemctl enable --now zerogex-oa-forecast-calibrate.timer
	@sudo systemctl enable --now zerogex-oa-forecast-cone-writer.timer
	@sudo systemctl enable --now zerogex-oa-forecast-cone-receipt.timer
	@echo "$(GREEN)✅ Forecast timers installed (08:30 writer, 16:05 receipt, 20:00 calibrate, 15m cone writer + grader; Mon-Fri)$(NC)"
	@echo "$(YELLOW)Status:  systemctl list-timers 'zerogex-oa-forecast-*'$(NC)"
	@echo "$(YELLOW)Logs:    journalctl -u zerogex-oa-forecast-writer -u zerogex-oa-forecast-receipt -u zerogex-oa-forecast-calibrate$(NC)"

.PHONY: forecast-status
forecast-status: ## Show both forecast timers + last/next fire + recent logs
	@echo "$(BLUE)=== Forecast Timers ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-forecast-*.timer' || true
	@echo ""
	@systemctl status zerogex-oa-forecast-writer.service --no-pager -l || true
	@echo ""
	@systemctl status zerogex-oa-forecast-receipt.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-forecast-writer -u zerogex-oa-forecast-receipt -n 30 --no-pager || true

# =============================================================================
# Gamma Forecast auto-tweet (Phase 3b — 08:40 + 16:10 ET weekdays)
# =============================================================================
# Companion crons to the forecast writer/receipt.  Two modes share one script:
#   * morning tweet at 08:40 ET (after the 08:30 writer commits the row)
#   * receipt tweet at 16:10 ET (after the 16:05 receipt writer grades it)
# Both dry-run unless X_BOT_BEARER_TOKEN is set AND --post is passed.
.PHONY: forecast-tweet-morning-dry-run
forecast-tweet-morning-dry-run: ## Dry-run today's morning forecast tweet
	@echo "$(BLUE)=== Dry-run morning forecast tweet ===$(NC)"
	@$(PY) -m src.jobs.forecast_tweet --mode morning \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOL),--symbol $(FORECAST_SYMBOL))

.PHONY: forecast-tweet-receipt-dry-run
forecast-tweet-receipt-dry-run: ## Dry-run today's receipt forecast tweet
	@echo "$(BLUE)=== Dry-run receipt forecast tweet ===$(NC)"
	@$(PY) -m src.jobs.forecast_tweet --mode receipt \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOL),--symbol $(FORECAST_SYMBOL))

.PHONY: forecast-tweet-morning-post
forecast-tweet-morning-post: ## Post today's morning forecast tweet (needs X_BOT_BEARER_TOKEN)
	@echo "$(BLUE)=== Posting morning forecast tweet ===$(NC)"
	@$(PY) -m src.jobs.forecast_tweet --mode morning --post \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOL),--symbol $(FORECAST_SYMBOL))

.PHONY: forecast-tweet-receipt-post
forecast-tweet-receipt-post: ## Post today's receipt forecast tweet (needs X_BOT_BEARER_TOKEN)
	@echo "$(BLUE)=== Posting receipt forecast tweet ===$(NC)"
	@$(PY) -m src.jobs.forecast_tweet --mode receipt --post \
		$(if $(FORECAST_DATE),--date $(FORECAST_DATE)) \
		$(if $(FORECAST_SYMBOL),--symbol $(FORECAST_SYMBOL))

.PHONY: forecast-tweet-install
forecast-tweet-install: ## Install both forecast tweet timers (08:40 + 16:10 ET Mon-Fri)
	@echo "$(BLUE)=== Installing Forecast Tweet Timers ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-forecast-tweet-morning.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-tweet-morning.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-tweet-receipt.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-forecast-tweet-receipt.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-forecast-tweet-morning.timer
	@sudo systemctl enable --now zerogex-oa-forecast-tweet-receipt.timer
	@echo "$(GREEN)✅ Forecast tweet timers installed (08:40 morning, 16:10 receipt; Mon-Fri)$(NC)"

.PHONY: forecast-tweet-status
forecast-tweet-status: ## Show forecast tweet timers + last/next fire + recent logs
	@echo "$(BLUE)=== Forecast Tweet Timers ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-forecast-tweet-*.timer' || true
	@echo ""
	@sudo journalctl -u zerogex-oa-forecast-tweet-morning -u zerogex-oa-forecast-tweet-receipt -n 30 --no-pager || true

# =============================================================================
# Live Bulletin auto-tweet (09:15 pre-market, 16:05 close ET)
# =============================================================================
# Two fires per trading day, one script (there is no midday post).  Each
# fire screenshots the lead symbol's live Live Bulletin card (the frontend's
# Playwright helper), writes the post from that card's numbers and the
# latest CNBC headlines, has it fact-checked, and only then posts it with
# the card attached.  Anything that goes wrong holds the post and emails
# the reasons.  Every mode is dry-run by default; artifacts (post + reply +
# PNG + manifest.json) land in $BULLETIN_TWEET_ARTIFACT_DIR (default
# /var/lib/zerogex-oa/bulletin-tweets) for operator inspection before
# flipping --post on.
#
# Override the symbols fetched with BULLETIN_TWEET_SYMBOLS (default SPY), the
# symbol the post is about with BULLETIN_TWEET_LEAD_SYMBOL (default SPY),
# or a specific date with BULLETIN_TWEET_DATE=YYYY-MM-DD.
.PHONY: bulletin-tweet-premarket-dry-run
bulletin-tweet-premarket-dry-run: ## Dry-run today's pre-market bulletin tweet (09:15 slot)
	@echo "$(BLUE)=== Dry-run pre-market bulletin tweet ===$(NC)"
	@$(PY) -m src.jobs.bulletin_tweet --mode premarket \
		$(if $(BULLETIN_TWEET_DATE),--date $(BULLETIN_TWEET_DATE)) \
		$(if $(BULLETIN_TWEET_SYMBOLS),--symbols $(BULLETIN_TWEET_SYMBOLS)) \
		$(if $(BULLETIN_TWEET_LEAD_SYMBOL),--lead-symbol $(BULLETIN_TWEET_LEAD_SYMBOL))

.PHONY: bulletin-tweet-close-dry-run
bulletin-tweet-close-dry-run: ## Dry-run today's post-market bulletin tweet (16:05 slot)
	@echo "$(BLUE)=== Dry-run post-market bulletin tweet ===$(NC)"
	@$(PY) -m src.jobs.bulletin_tweet --mode close \
		$(if $(BULLETIN_TWEET_DATE),--date $(BULLETIN_TWEET_DATE)) \
		$(if $(BULLETIN_TWEET_SYMBOLS),--symbols $(BULLETIN_TWEET_SYMBOLS)) \
		$(if $(BULLETIN_TWEET_LEAD_SYMBOL),--lead-symbol $(BULLETIN_TWEET_LEAD_SYMBOL))

.PHONY: bulletin-tweet-premarket-post
bulletin-tweet-premarket-post: ## Post today's pre-market bulletin tweet (needs the four X OAuth1 keys)
	@echo "$(BLUE)=== Posting pre-market bulletin tweet ===$(NC)"
	@$(PY) -m src.jobs.bulletin_tweet --mode premarket --post \
		$(if $(BULLETIN_TWEET_DATE),--date $(BULLETIN_TWEET_DATE)) \
		$(if $(BULLETIN_TWEET_SYMBOLS),--symbols $(BULLETIN_TWEET_SYMBOLS)) \
		$(if $(BULLETIN_TWEET_LEAD_SYMBOL),--lead-symbol $(BULLETIN_TWEET_LEAD_SYMBOL))

.PHONY: bulletin-tweet-close-post
bulletin-tweet-close-post: ## Post today's post-market bulletin tweet (needs the four X OAuth1 keys)
	@echo "$(BLUE)=== Posting post-market bulletin tweet ===$(NC)"
	@$(PY) -m src.jobs.bulletin_tweet --mode close --post \
		$(if $(BULLETIN_TWEET_DATE),--date $(BULLETIN_TWEET_DATE)) \
		$(if $(BULLETIN_TWEET_SYMBOLS),--symbols $(BULLETIN_TWEET_SYMBOLS)) \
		$(if $(BULLETIN_TWEET_LEAD_SYMBOL),--lead-symbol $(BULLETIN_TWEET_LEAD_SYMBOL))

.PHONY: bulletin-tweet-bootstrap
bulletin-tweet-bootstrap: ## One-shot runtime bootstrap (idempotent): ffmpeg + Node + Playwright + Chromium + directories
	@echo "$(BLUE)=== Bootstrapping Bulletin Tweet runtime ===$(NC)"
	@bash deploy/steps/205.bulletin_tweet_setup

.PHONY: bulletin-tweet-install
bulletin-tweet-install: ## Install both bulletin tweet timers (09:15, 16:05 ET Mon-Fri) and retire the old midday one
	@echo "$(BLUE)=== Installing Live Bulletin Tweet Timers ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-bulletin-tweet-premarket.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-bulletin-tweet-premarket.timer /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-bulletin-tweet-close.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-bulletin-tweet-close.timer /etc/systemd/system/
	@# The 12:30 midday post was retired; stop and remove its timer if this box still has it.
	@sudo systemctl disable --now zerogex-oa-bulletin-tweet-midday.timer 2>/dev/null || true
	@sudo rm -f /etc/systemd/system/zerogex-oa-bulletin-tweet-midday.timer /etc/systemd/system/zerogex-oa-bulletin-tweet-midday.service
	@sudo install -d -o ubuntu -g ubuntu -m 0755 /var/lib/zerogex-oa/bulletin-tweets
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-bulletin-tweet-premarket.timer
	@sudo systemctl enable --now zerogex-oa-bulletin-tweet-close.timer
	@echo "$(GREEN)✅ Bulletin tweet timers installed (09:15 premarket, 16:05 close; Mon-Fri)$(NC)"
	@echo "$(YELLOW)Status:      systemctl list-timers 'zerogex-oa-bulletin-tweet-*'$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-bulletin-tweet-premarket -u zerogex-oa-bulletin-tweet-close$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-bulletin-tweet-close.service$(NC)"

.PHONY: bulletin-tweet-status
bulletin-tweet-status: ## Show bulletin tweet timers, which posts are on autopilot, and recent logs
	@echo "$(BLUE)=== Bulletin Tweet Timers ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-bulletin-tweet-*.timer' || true
	@echo ""
	@echo "$(BLUE)=== Autopilot (BULLETIN_TWEET_AUTOPILOT_MORNING / _CLOSE in .env) ===$(NC)"
	@$(PY) -c "from src.jobs.bulletin_tweet import autopilot_report; print(autopilot_report())" 2>/dev/null \
		|| echo "Couldn't read the autopilot settings (is the venv in place?)"
	@echo ""
	@sudo journalctl -u zerogex-oa-bulletin-tweet-premarket -u zerogex-oa-bulletin-tweet-close -n 30 --no-pager || true

# =============================================================================
# Daily ATM IV history backfill (pre-open seed of daily_atm_iv)
# =============================================================================
# Re-seeds the trailing 30 days of daily_atm_iv from option_chains.  The live
# writer in analytics UPSERTs today's row each cycle; this is the safety net
# for historical gaps (a missed analytics EOD cycle, deploy mid-window) that
# would otherwise null out iv_low/iv_high in the signals iv_rank read.
# Override with DAILY_ATM_IV_SYMBOLS / DAILY_ATM_IV_DAYS.
.PHONY: daily-atm-iv-backfill
daily-atm-iv-backfill: ## Re-seed daily_atm_iv 30-day history (idempotent, runs nightly via timer)
	@echo "$(BLUE)=== Backfilling daily_atm_iv history ===$(NC)"
	@$(PY) -m src.tools.daily_atm_iv_backfill \
		$(if $(DAILY_ATM_IV_SYMBOLS),--symbols $(DAILY_ATM_IV_SYMBOLS)) \
		$(if $(DAILY_ATM_IV_DAYS),--days $(DAILY_ATM_IV_DAYS))

# Spread Monitor history.  The analytics writer UPSERTs today's three rows
# (calls / puts / blended) each cash-session cycle; this seeds the trailing
# window the page compares today against, and is the safety net for gaps a
# missed EOD cycle would leave.  Idempotent — safe to re-run.
# Override with SPREAD_STATS_SYMBOLS / SPREAD_STATS_DAYS.
.PHONY: daily-spread-stats-backfill
daily-spread-stats-backfill: ## Seed daily_spread_stats history from option_chains (idempotent; default 90 days)
	@echo "$(BLUE)=== Backfilling daily_spread_stats history ===$(NC)"
	@$(PY) -m src.tools.daily_spread_stats_backfill \
		$(if $(SPREAD_STATS_SYMBOLS),--symbols $(SPREAD_STATS_SYMBOLS)) \
		$(if $(SPREAD_STATS_DAYS),--days $(SPREAD_STATS_DAYS))

# Seeds spread_surface_stats: the same reduction as above, but cut by
# moneyness bucket and DTE bucket and stamped with a 30-minute time-of-day
# bucket, which is what lets the Spread Surface view rank a 15:40 reading
# against prior sessions at 15:40 rather than against their whole day.
#
# Far heavier than the daily backfill — one anchor per half-hour bucket per
# session rather than one per session — so the default window is shorter.
# Idempotent; re-running over buckets the live writer has already filled
# corrects them in place.  Override with SURFACE_SYMBOLS / SURFACE_DAYS.
.PHONY: spread-surface-backfill
spread-surface-backfill: ## Seed spread_surface_stats time-of-day history from option_chains (idempotent; default 45 days)
	@echo "$(BLUE)=== Backfilling spread_surface_stats history ===$(NC)"
	@$(PY) -m src.tools.spread_surface_backfill \
		$(if $(SURFACE_SYMBOLS),--symbols $(SURFACE_SYMBOLS)) \
		$(if $(SURFACE_DAYS),--days $(SURFACE_DAYS))

# Backtesting platform: archive + calibration jobs (run nightly via timers).
# Override with ARCHIVE_DAYS / ARCHIVE_UNDERLYINGS, CALIB_DAYS / CALIB_UNDERLYINGS.
.PHONY: backtest-archive
backtest-archive: ## Copy prior day's option_chains into option_chains_archive (idempotent)
	@echo "$(BLUE)=== Archiving option_chains → option_chains_archive ===$(NC)"
	@$(PY) -m src.tools.backtest_archive \
		$(if $(ARCHIVE_DAYS),--days $(ARCHIVE_DAYS)) \
		$(if $(ARCHIVE_UNDERLYINGS),--underlyings $(ARCHIVE_UNDERLYINGS))

.PHONY: pattern-calibration-refresh
pattern-calibration-refresh: ## Refresh playbook_pattern_stats + report calibrated bases
	@echo "$(BLUE)=== Refreshing playbook pattern calibration ===$(NC)"
	@$(PY) -m src.tools.pattern_calibration_refresh \
		$(if $(CALIB_DAYS),--days $(CALIB_DAYS)) \
		$(if $(CALIB_UNDERLYINGS),--underlyings $(CALIB_UNDERLYINGS))

.PHONY: pattern-calibration-compare
pattern-calibration-compare: ## Side-by-side of underlying_touch vs option_pnl bases (read-only)
	@echo "$(BLUE)=== Comparing calibration sources ===$(NC)"
	@$(PY) -m src.tools.pattern_calibration_refresh --compare \
		$(if $(CALIB_UNDERLYINGS),--underlyings $(CALIB_UNDERLYINGS))

.PHONY: pattern-calibration-explain
pattern-calibration-explain: ## Drill into one pattern's option_pnl trades (PATTERN=<id> [CALIB_UNDERLYINGS=SPY] [CALIB_DAYS=60])
	@echo "$(BLUE)=== Explaining $(PATTERN) realized P&L ===$(NC)"
	@$(PY) -m src.tools.pattern_calibration_refresh --explain $(PATTERN) \
		$(if $(CALIB_DAYS),--days $(CALIB_DAYS)) \
		$(if $(CALIB_UNDERLYINGS),--underlyings $(CALIB_UNDERLYINGS))

.PHONY: pattern-calibration-structures
pattern-calibration-structures: ## Compare per-pattern economics as single long vs defined-risk vertical (read-only)
	@echo "$(BLUE)=== Comparing structures (single vs vertical) ===$(NC)"
	@$(PY) -m src.tools.pattern_calibration_refresh --structures \
		$(if $(CALIB_DAYS),--days $(CALIB_DAYS)) \
		$(if $(CALIB_UNDERLYINGS),--underlyings $(CALIB_UNDERLYINGS))

# Playbook learning loop: every Card graded against what price did next, and
# the entry bar each pattern has earned per symbol. See
# docs/design/playbook-learning-loop.md.
.PHONY: playbook-grade
playbook-grade: ## Grade Playbook Cards against what price did next (backfill; DAYS=90, SYMBOLS="SPY QQQ", REBUILD=1 regrades from scratch)
	@echo "$(BLUE)=== Grading Playbook Cards ===$(NC)"
	@$(PY) -m src.signals.playbook.grading \
		$(if $(DAYS),--days $(DAYS)) \
		$(if $(SYMBOLS),--underlyings $(SYMBOLS)) \
		$(if $(REBUILD),--rebuild)

.PHONY: playbook-record
playbook-record: ## Playbook track record and entry bar per pattern and symbol (read-only; DAYS=90, SYMBOL=SPY)
	@$(PY) -m src.tools.playbook_record \
		$(if $(DAYS),--days $(DAYS)) \
		$(if $(SYMBOL),--symbol $(SYMBOL))

.PHONY: playbook-restore-cards
playbook-restore-cards: ## Put back Action Cards + grades production lacks, from a restored RDS copy (FROM=zerogex-restore; rehearses unless CONFIRM=yes)
	@if [ -z "$(FROM)" ]; then \
		echo "$(RED)Usage: make playbook-restore-cards FROM=<restored instance or host> [CONFIRM=yes]$(NC)"; \
		exit 2; \
	fi
	@$(PY) -m src.tools.restore_action_cards --source "$(FROM)" $(if $(filter yes,$(CONFIRM)),--apply)

.PHONY: backtest-worker
backtest-worker: ## Run the backtest worker (drains queued runs; needs BACKTEST_WORKER_ENABLED=1)
	@echo "$(BLUE)=== Starting backtest worker ===$(NC)"
	@$(PY) -m src.backtesting.worker

.PHONY: daily-atm-iv-backfill-install
daily-atm-iv-backfill-install: ## Install the pre-open daily_atm_iv backfill timer (06:00 ET)
	@echo "$(BLUE)=== Installing daily_atm_iv Backfill Timer ===$(NC)"
	@sudo cp setup/systemd/zerogex-oa-daily-atm-iv-backfill.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-daily-atm-iv-backfill.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-daily-atm-iv-backfill.timer
	@echo "$(GREEN)✅ daily_atm_iv backfill timer (06:00 ET) installed and started$(NC)"
	@echo "$(YELLOW)Status:      systemctl status zerogex-oa-daily-atm-iv-backfill.timer$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-daily-atm-iv-backfill$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-daily-atm-iv-backfill.service$(NC)"

.PHONY: daily-atm-iv-backfill-status
daily-atm-iv-backfill-status: ## Show daily_atm_iv backfill timer status + last/next fire + recent log
	@echo "$(BLUE)=== daily_atm_iv Backfill Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-daily-atm-iv-backfill.timer' || true
	@echo ""
	@systemctl status zerogex-oa-daily-atm-iv-backfill.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-daily-atm-iv-backfill -n 30 --no-pager || true

# =============================================================================
# Lightweight System / Application Monitor
# =============================================================================
# Captures one sample per minute (CPU %, mem %, root + /var/log disk %, per-engine
# error/warning counts, analytics cycle-time from "Stage timings" log lines) and
# folds it into the *currently open* hourly + daily bucket in a single JSON
# state file.  See src/tools/system_monitor.py for the full description.
#
# Override knobs (env vars; honoured by the script *and* its systemd service):
#   MONITOR_STATE_FILE        default ~ubuntu/monitoring/state.json
#   MONITOR_SERVICES          default ingestion,analytics,signals,api
#   MONITOR_ANALYTICS_SERVICE default zerogex-oa-analytics
#   MONITOR_DISK_MOUNTS       default /,/var/log
#   MONITOR_HOURLY_RETENTION  default 720 (30 days)
#   MONITOR_DAILY_RETENTION   default 90

.PHONY: system-monitor
system-monitor: ## Take a single monitoring sample (also runs every minute via timer once installed)
	@$(PY) -m src.tools.system_monitor

.PHONY: system-monitor-show
system-monitor-show: ## Pretty-print the latest hourly + daily aggregate from the state file
	@$(PY) -m src.tools.system_monitor --show

.PHONY: system-monitor-show-json
system-monitor-show-json: ## Dump the entire monitor state file as JSON (for piping into jq)
	@$(PY) -m src.tools.system_monitor --show --json

.PHONY: system-monitor-install
system-monitor-install: ## Install the per-minute system-monitor timer
	@echo "$(BLUE)=== Installing System Monitor Timer (1-minute cadence) ===$(NC)"
	@sudo install -d -o ubuntu -g ubuntu -m 0755 /home/ubuntu/monitoring
	@sudo cp setup/systemd/zerogex-oa-system-monitor.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-system-monitor.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-system-monitor.timer
	@echo "$(GREEN)✅ system-monitor timer installed and started (fires every 60s)$(NC)"
	@echo "$(YELLOW)Status:      systemctl status zerogex-oa-system-monitor.timer$(NC)"
	@echo "$(YELLOW)Logs:        journalctl -u zerogex-oa-system-monitor$(NC)"
	@echo "$(YELLOW)Latest:      make system-monitor-show$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-system-monitor.service$(NC)"

.PHONY: system-monitor-uninstall
system-monitor-uninstall: ## Remove the system-monitor timer (keeps state file)
	@echo "$(YELLOW)Removing system-monitor timer (state file preserved)...$(NC)"
	@sudo systemctl disable --now zerogex-oa-system-monitor.timer 2>/dev/null || true
	@sudo rm -f /etc/systemd/system/zerogex-oa-system-monitor.service \
	            /etc/systemd/system/zerogex-oa-system-monitor.timer
	@sudo systemctl daemon-reload
	@echo "$(GREEN)✅ system-monitor timer removed; state file at /home/ubuntu/monitoring/state.json untouched$(NC)"

.PHONY: system-monitor-status
system-monitor-status: ## Show system-monitor timer status + last/next fire + recent log
	@echo "$(BLUE)=== System Monitor Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-system-monitor.timer' || true
	@echo ""
	@systemctl status zerogex-oa-system-monitor.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-system-monitor -n 30 --no-pager || true

.PHONY: systemd-sync
systemd-sync: ## Install CHANGED unit files only, reload, report what needs restarting (restarts nothing)
# `make deploy` is the wrong tool for a one-line unit change: it reinstalls
# units, enables timers, restarts services and touches nginx/journald. When
# only a .service or .timer file moved, the whole of what deploy does for it
# is a verbatim copy plus a daemon-reload (see deploy/steps/100.systemd and
# 110.api_server -- both plain `cp`). This does exactly that, for units
# ALREADY installed, and restarts nothing: it prints what a restart would
# pick up and leaves the timing to you.
	@echo "$(BLUE)=== Syncing systemd unit files ===$(NC)"
	@changed=""; missing=""; \
	for f in setup/systemd/*.service setup/systemd/*.timer; do \
	  [ -e "$$f" ] || continue; \
	  n=$$(basename "$$f"); \
	  if [ ! -f "/etc/systemd/system/$$n" ]; then missing="$$missing $$n"; continue; fi; \
	  if ! cmp -s "$$f" "/etc/systemd/system/$$n"; then \
	    sudo cp "$$f" "/etc/systemd/system/$$n" && changed="$$changed $$n"; \
	  fi; \
	done; \
	if [ -n "$$changed" ]; then \
	  sudo systemctl daemon-reload; \
	  echo "$(GREEN)Updated:$(NC)"; \
	  for n in $$changed; do \
	    if systemctl is-active --quiet "$$n" 2>/dev/null; then \
	      echo "  $$n  $(YELLOW)(running the old unit — sudo systemctl restart $$n)$(NC)"; \
	    else \
	      echo "  $$n"; \
	    fi; \
	  done; \
	else \
	  echo "  Nothing to do — every installed unit already matches the repo."; \
	fi; \
	if [ -n "$$missing" ]; then \
	  echo "$(YELLOW)In the repo but NOT installed$(NC) (deliberately not installed here —"; \
	  echo "$(YELLOW)installing a new unit is activation, not a sync; use make deploy or$(NC)"; \
	  echo "$(YELLOW)the unit's own install target):$(NC)"; \
	  for n in $$missing; do echo "  $$n"; done; \
	fi
.PHONY: alert-template-install
alert-template-install: ## Install zerogex-alert@.service template + sample env (does NOT enable OnFailure= hooks)
	@echo "$(BLUE)=== Installing failure-alert template ===$(NC)"
	@command -v jq >/dev/null 2>&1 || { \
		echo "$(YELLOW)Note: jq is required for slack/pagerduty/webhook backends; installing...$(NC)"; \
		sudo apt-get install -y jq; \
	}
	@sudo cp setup/systemd/zerogex-alert@.service /etc/systemd/system/
	@sudo install -d -o root -g ubuntu -m 0750 /etc/zerogex
	@if [ ! -f /etc/zerogex/alert.env ]; then \
		sudo install -o root -g ubuntu -m 0640 setup/systemd/zerogex-alert.env.example /etc/zerogex/alert.env; \
		echo "$(GREEN)✅ Sample config written to /etc/zerogex/alert.env (backend = stderr by default)$(NC)"; \
	else \
		echo "$(YELLOW)⚠ /etc/zerogex/alert.env already exists — leaving in place; reference setup/systemd/zerogex-alert.env.example for new options$(NC)"; \
	fi
	@sudo systemctl daemon-reload
	@echo "$(GREEN)✅ zerogex-alert@.service template installed$(NC)"
	@echo ""
	@echo "$(YELLOW)Next steps:$(NC)"
	@echo "  1. Edit /etc/zerogex/alert.env, choose ALERT_BACKEND, fill in secret(s)."
	@echo "  2. Smoke-test: make alert-template-test"
	@echo "  3. Enable wiring on the peer units (uncomment OnFailure= line):"
	@echo "       sudo systemctl edit zerogex-oa-normalizer-refresh.service"
	@echo "       sudo systemctl edit zerogex-oa-normalizer-healthcheck.service"
	@echo "     Add:"
	@echo "       [Unit]"
	@echo "       OnFailure=zerogex-alert@%n.service"
	@echo "     (or uncomment the existing line in setup/systemd/<unit>.service and re-run normalizer-cache-install)"

.PHONY: alert-template-test
alert-template-test: ## Fire one synthetic alert through the template (verifies dispatcher + backend)
	@echo "$(BLUE)=== Sending synthetic alert via current ALERT_BACKEND ===$(NC)"
# Clear the cooldown first, or a smoke test repeated inside
# ALERT_MIN_INTERVAL_SEC is correctly suppressed and reads as broken wiring.
	@$(MAKE) --no-print-directory alert-cooldown-reset
	@sudo systemctl start 'zerogex-alert@zerogex-oa-normalizer-healthcheck.service'
	@echo "$(GREEN)✅ Triggered. View result:$(NC)"
	@echo "  journalctl -u 'zerogex-alert@zerogex-oa-normalizer-healthcheck.service' -n 30 --no-pager"

.PHONY: alert-cooldown-reset
alert-cooldown-reset: ## Forget alert cooldowns so the next failure pages immediately
	@sudo rm -f /var/lib/zerogex-alert/*.state 2>/dev/null || true
	@echo "$(GREEN)✅ Alert cooldown state cleared$(NC)"

.PHONY: alert-cooldown-status
alert-cooldown-status: ## Show which units are inside an alert cooldown, and how many alerts are held
	@if ! ls /var/lib/zerogex-alert/*.state >/dev/null 2>&1; then \
		echo "No cooldowns active (no unit has alerted recently)."; \
	else \
		now=$$(date +%s); \
		for f in /var/lib/zerogex-alert/*.state; do \
			read -r epoch sig held _ < "$$f" || continue; \
			unit=$$(basename "$$f" .state); \
			printf '  %-52s last sent %5ss ago, %s held\n' "$$unit" "$$((now - epoch))" "$$held"; \
		done; \
	fi

.PHONY: liveness-watch-install
liveness-watch-install: ## Install the per-minute liveness watchdog (alerts when a critical service is DOWN)
	@echo "$(BLUE)=== Installing liveness watchdog (1-minute cadence) ===$(NC)"
	@sudo install -d -o ubuntu -g ubuntu -m 0755 /home/ubuntu/monitoring
	@chmod +x setup/systemd/zerogex-liveness-watch.sh
	@sudo cp setup/systemd/zerogex-oa-liveness-watch.service /etc/systemd/system/
	@sudo cp setup/systemd/zerogex-oa-liveness-watch.timer /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now zerogex-oa-liveness-watch.timer
	@echo "$(GREEN)✅ liveness watchdog installed and started (fires every 60s)$(NC)"
	@echo "$(YELLOW)Alerts route through /etc/zerogex/alert.env (default backend=stderr → journal).$(NC)"
	@echo "$(YELLOW)  For real paging: make alert-template-install, then edit /etc/zerogex/alert.env$(NC)"
	@echo "$(YELLOW)Status:      make liveness-watch-status$(NC)"
	@echo "$(YELLOW)Trigger now: sudo systemctl start zerogex-oa-liveness-watch.service$(NC)"

.PHONY: liveness-watch-uninstall
liveness-watch-uninstall: ## Remove the liveness watchdog timer (keeps per-unit state files)
	@echo "$(YELLOW)Removing liveness watchdog timer...$(NC)"
	@sudo systemctl disable --now zerogex-oa-liveness-watch.timer 2>/dev/null || true
	@sudo rm -f /etc/systemd/system/zerogex-oa-liveness-watch.service \
	            /etc/systemd/system/zerogex-oa-liveness-watch.timer
	@sudo systemctl daemon-reload
	@echo "$(GREEN)✅ liveness watchdog removed; state under /home/ubuntu/monitoring/liveness untouched$(NC)"

.PHONY: liveness-watch-status
liveness-watch-status: ## Show liveness watchdog timer status + last run + recent alerts
	@echo "$(BLUE)=== Liveness Watchdog Timer ===$(NC)"
	@systemctl list-timers --all --no-pager 'zerogex-oa-liveness-watch.timer' || true
	@echo ""
	@systemctl status zerogex-oa-liveness-watch.service --no-pager -l || true
	@echo ""
	@sudo journalctl -u zerogex-oa-liveness-watch -n 30 --no-pager || true

.PHONY: liveness-watch-test
liveness-watch-test: ## Run the watchdog once now (against live services) and show its output
	@echo "$(BLUE)=== Running liveness watchdog once ===$(NC)"
	@sudo systemctl start zerogex-oa-liveness-watch.service
	@echo "$(GREEN)✅ Ran. Recent output:$(NC)"
	@sudo journalctl -u zerogex-oa-liveness-watch -n 20 --no-pager || true

.PHONY: api-health-assert
api-health-assert: ## Assert API is active AND serving /api/health/live — exit 1 if not (post-restart/deploy gate)
	@echo "$(BLUE)=== Asserting API health ===$(NC)"
	@if [ -e "$(ENGINE_BOX_MARKER)" ]; then \
		echo "$(GREEN)✔ Engine box: the API runs on the web box, so there is nothing to assert here$(NC)"; \
		exit 0; \
	fi; \
	if ! systemctl is-active --quiet $(API_SERVICE); then \
		echo "$(RED)✖ $(API_SERVICE) is NOT active — the restart/deploy left it down$(NC)"; \
		echo "  Inspect: sudo systemctl status $(API_SERVICE) --no-pager -l"; \
		exit 1; \
	fi
	@code=$$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 http://127.0.0.1:8000/api/health/live 2>/dev/null || echo 000); \
	if [ "$$code" = "200" ]; then \
		echo "$(GREEN)✔ $(API_SERVICE) active and serving /api/health/live (HTTP 200)$(NC)"; \
	else \
		echo "$(RED)✖ /api/health/live returned $$code (expected 200) — process up but not serving$(NC)"; \
		echo "  Inspect: sudo journalctl -u $(API_SERVICE) -n 50 --no-pager"; \
		exit 1; \
	fi

# =============================================================================
# Engine box: the engines on a box of their own (docs/runbooks/engine_box_split.md)
# =============================================================================
# The engines are the ThetaData terminal, ingestion, analytics, signals, wall
# alerts and the backtest worker. ThetaData keeps one session per account, so
# they run on exactly one box; these move them without ever running them on two.
# Each acts only with CONFIRM=yes, and prints its plan without it.
ENGINE_BOX_SCRIPT = deploy/engine_box.sh

.PHONY: engine-status
engine-status: ## What this box runs (engines, API, scheduled jobs), the handoff record, and anything unsafe. Read-only
	@bash $(ENGINE_BOX_SCRIPT) status

.PHONY: engine-prepare
engine-prepare: ## On a NEW engine box: mark it, install the base system and the engine units WITHOUT starting them. CONFIRM=yes [SKIP_DEPLOY=1]
	@bash $(ENGINE_BOX_SCRIPT) prepare $(if $(filter yes,$(CONFIRM)),--confirm) $(if $(filter 1 yes,$(SKIP_DEPLOY)),--skip-deploy)

.PHONY: engine-release
engine-release: ## Switch the engines OFF on this box (stop, disable, guard) so the other box can take them. CONFIRM=yes
	@bash $(ENGINE_BOX_SCRIPT) release $(if $(filter yes,$(CONFIRM)),--confirm)

.PHONY: engine-takeover
engine-takeover: ## Switch the engines ON here, after engine-release on the other box. CONFIRM=yes [FORCE=yes only if that box is dead]
	@bash $(ENGINE_BOX_SCRIPT) takeover $(if $(filter yes,$(CONFIRM)),--confirm) $(if $(filter yes,$(FORCE)),--force)

# =============================================================================
# Wall alerts — members' Call/Put Wall hit / break / hold alerts
# =============================================================================
# The detector (src/alerts/wall_alert_engine.py) is its own always-on service,
# zerogex-oa-wall-alerts, so a fault in it can never cost the product its GEX
# numbers or its API. Start/stop/restart/logs come from SERVICE_TARGETS above
# (make wall-alerts-restart etc.). It is NOT restarted by services-restart:
# after pulling a change under src/alerts/, run make wall-alerts-restart.
# Design and runbook: docs/design/wall-alerts.md.

.PHONY: wall-alerts-install
wall-alerts-install: ## Install + start the wall-alert detector service (run AFTER make schema-apply)
	@echo "$(BLUE)=== Installing Wall Alerts service ===$(NC)"
	@HAS=$$($(PSQL) -tAc "SELECT to_regclass('public.wall_alert_detector_state') IS NOT NULL" | tr -d '[:space:]'); \
	if [ "$$HAS" != "t" ]; then \
		echo "$(RED)✖ The wall_alert_* tables are missing. Run make schema-apply first.$(NC)"; \
		exit 1; \
	fi
	@sudo cp setup/systemd/$(WALL_ALERTS_SERVICE).service /etc/systemd/system/
	@sudo systemctl daemon-reload
	@sudo systemctl enable --now $(WALL_ALERTS_SERVICE)
	@sleep 3
	@sudo systemctl status $(WALL_ALERTS_SERVICE) --no-pager -l | head -15
	@echo "$(GREEN)✅ Wall alerts service installed and started$(NC)"
	@echo "$(YELLOW)Health: make wall-alerts-health    Logs: make wall-alerts-logs$(NC)"

.PHONY: wall-alerts-health
wall-alerts-health: ## Wall alerts: service state, per-symbol heartbeat, today's alerts, the outbox, member rules
	@echo "$(GREEN)Wall Alerts Health Check$(NC)"
	@echo "========================"
	@if systemctl is-active --quiet $(WALL_ALERTS_SERVICE); then echo "Status: $(GREEN)ACTIVE$(NC)"; else echo "Status: $(RED)INACTIVE$(NC)"; fi
	@echo ""
	@echo "Heartbeat (state is rewritten at least once a minute during the session):"
	@$(PSQL) -P pager=off -c "SELECT underlying, COUNT(*) AS streams, MAX(session_date) AS session_date, to_char(MAX(updated_at) AT TIME ZONE 'America/New_York', 'MM-DD HH24:MI:SS') AS newest_et, date_trunc('second', NOW() - MIN(updated_at)) AS oldest_age FROM wall_alert_detector_state GROUP BY underlying ORDER BY underlying;"
	@echo "Today's events (every profile, subscribed or not):"
	@$(PSQL) -P pager=off -c "SELECT underlying, profile, to_char(touch_bp / 100.0, 'FM0.00') || '%' AS touch, event_type, COUNT(*) AS n, to_char(MAX(detected_at) AT TIME ZONE 'America/New_York', 'HH24:MI:SS') AS last_et FROM wall_alert_events WHERE session_date = (NOW() AT TIME ZONE 'America/New_York')::date GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4;"
	@echo "Deliveries, last 24h:"
	@$(PSQL) -P pager=off -c "SELECT channel, status, COUNT(*) AS n, MAX(error) FILTER (WHERE status IN ('failed', 'cancelled')) AS sample_error FROM wall_alert_deliveries WHERE created_at > NOW() - interval '24 hours' GROUP BY 1, 2 ORDER BY 1, 2;"
	@echo "Member rules:"
	@$(PSQL) -P pager=off -c "SELECT COUNT(*) AS rules, COUNT(*) FILTER (WHERE enabled) AS enabled, COUNT(DISTINCT end_user) AS members, COUNT(*) FILTER (WHERE enabled AND (channels ->> 'email')::boolean) AS with_email, COUNT(*) FILTER (WHERE enabled AND (channels ->> 'webhook')::boolean) AS with_webhook, COUNT(*) FILTER (WHERE enabled AND touch_bp IS NOT NULL) AS custom_touch FROM wall_alert_rules;"
	@echo "Recent errors / warnings:"
	@sudo journalctl -u $(WALL_ALERTS_SERVICE) -n 500 --no-pager | grep -E " - (ERROR|WARNING) - " | tail -10 || echo "None"

.PHONY: wall-alerts-replay
wall-alerts-replay: ## What wall alerts a stored session would have produced, per sensitivity. SYMBOL=SPX DATE=2026-10-13 [PROFILE=balanced] [TOUCH=0.10] [EXPLAIN=1] [JSON=1]. Read-only
	@if [ -z "$(SYMBOL)" ]; then echo "$(RED)Usage: make wall-alerts-replay SYMBOL=SPX [DATE=YYYY-MM-DD] [PROFILE=balanced] [TOUCH=0.10] [EXPLAIN=1]$(NC)"; exit 2; fi
	@$(PY) -m src.alerts.wall_alert_engine --replay $(SYMBOL) \
		$(if $(DATE),--date $(DATE)) \
		$(if $(PROFILE),--profile $(PROFILE)) \
		$(if $(TOUCH),--touch $(TOUCH)) \
		$(if $(EXPLAIN),--explain) \
		$(if $(JSON),--json)

.PHONY: wall-alerts-db-test
wall-alerts-db-test: ## Run the wall-alert SQL harness (store, service tick, API). WRITES DATA — requires WALL_ALERTS_TEST_DSN=... (a scratch DB)
	@if [ -z "$(WALL_ALERTS_TEST_DSN)" ]; then \
		echo "$(RED)Refusing to run: WALL_ALERTS_TEST_DSN is not set.$(NC)"; \
		echo "$(YELLOW)This harness writes and deletes rows, so it never inherits the .env database."; \
		echo "Point it at a scratch database with schema.sql applied:"; \
		echo "  make wall-alerts-db-test WALL_ALERTS_TEST_DSN=postgresql://user@host:5432/scratch$(NC)"; \
		exit 1; \
	fi
	@PGPASSFILE="$${PGPASSFILE:-$$HOME/.pgpass}" \
		WALL_ALERTS_TEST_DSN="$(WALL_ALERTS_TEST_DSN)" \
		$(PY) -m pytest tests/test_wall_alerts_db.py -m integration --no-cov -q
