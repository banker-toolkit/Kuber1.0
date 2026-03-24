# -*- coding: utf-8 -*-
"""
database/__init__.py
Re-exports the most commonly used vault functions so callers can do:
    from database import get_open_positions, log_trade, ...
"""

from database.vault import (
    init_live_db,
    init_decisions_db,
    get_live_conn,
    get_decisions_conn,
    get_archive_conn,
    log_signal,
    log_trade,
    log_broker_interaction,
    get_open_positions,
    get_sector_position_count,
    upsert_position,
    delete_position,
    log_obi_event,
    get_strategy_version,
    list_strategy_versions,
    upsert_instance,
    get_instance,
    list_instances,
    log_shadow,
    get_today_dossier,
    upsert_daily_dossier,
)
