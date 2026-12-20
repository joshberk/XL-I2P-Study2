"""Seed handling with deduplicated discovery events.

Study 1 wrote 400,720 seed_events rows (one host had 17,993 duplicates).
``record_seed_event`` now upserts on (host, source_type, source_key): repeat
observations bump ``count``/``last_seen_at`` instead of inserting rows.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Iterable

from sqlalchemy import select
from sqlalchemy.dialects import mysql, sqlite
from sqlalchemy.orm import Session

from .models import NetworkObservation, SeedEvent, Site, now
from .states import SiteState
from .utils import base_url_for_host, extract_i2p_host, site_type_for_host


# Network-observation source carrying the VPS floodfill sensor's router-info
# harvest (written by vps_harvester/ingest). Routerinfo records have host NULL.
FLOODFILL_SOURCE_TYPE = "vps_floodfill_netdb"


def _upsert_stmt(session: Session, model, values: dict, conflict_cols: list[str],
                 updates: dict):
    """Atomic INSERT ... ON DUPLICATE KEY / ON CONFLICT DO UPDATE.

    crawl_batch runs concurrent site crawls in separate sessions, each
    committing only at the end of its site. A SELECT-then-INSERT upsert
    races there: two crawls discovering the same new host both miss the
    SELECT (the other's insert is uncommitted), both INSERT, and the loser
    gets IntegrityError 1062 on the unique key, poisoning its session
    (PendingRollbackError) and losing the whole site crawl. Observed live
    2026-12-18 and 2026-12-19 (duplicate '81chan.i2p' on uq_sites_host).
    The dialect upsert makes the database arbitrate instead.
    Returns None on dialects without an upsert form; callers fall back to
    SELECT-then-INSERT.
    """
    dialect = session.bind.dialect.name if session.bind is not None else ""
    if dialect == "mysql":
        stmt = mysql.insert(model).values(**values)
        return stmt.on_duplicate_key_update(**updates)
    if dialect == "sqlite":
        stmt = sqlite.insert(model).values(**values)
        return stmt.on_conflict_do_update(index_elements=conflict_cols, set_=updates)
    return None


def upsert_site(
    session: Session,
    host: str,
    source: str = "manual",
    state_if_new: str = SiteState.NEW.value,
    network_source: str | None = None,
    discovery_method: str | None = None,
    is_cross_layer: bool = False,
) -> Site:
    ts = now()
    updates: dict = {}
    if network_source:
        updates["network_source"] = network_source
        updates["last_network_observed_at"] = ts
    if discovery_method:
        updates["discovery_method"] = discovery_method
    if is_cross_layer:
        updates["is_cross_layer"] = True
        updates["cross_layer_validated_at"] = ts
    values = dict(
        host=host,
        base_url=base_url_for_host(host),
        site_type=site_type_for_host(host),
        state=state_if_new,
        source=source,
        network_source=network_source,
        discovery_method=discovery_method,
        is_cross_layer=is_cross_layer,
        cross_layer_validated_at=ts if is_cross_layer else None,
        last_network_observed_at=ts if network_source else None,
    )
    # A no-op self-assignment keeps the upsert valid when there is nothing
    # to update on conflict.
    stmt = _upsert_stmt(session, Site, values, ["host"], updates or {"host": host})
    if stmt is not None:
        session.execute(stmt)
        return session.scalar(
            select(Site).where(Site.host == host)
            .execution_options(populate_existing=True)
        )
    existing = session.scalar(select(Site).where(Site.host == host))
    if existing:
        for field, value in updates.items():
            setattr(existing, field, value)
        return existing
    site = Site(**values)
    session.add(site)
    session.flush()
    return site


def record_seed_event(
    session: Session,
    host: str,
    source_type: str,
    source_detail: str | None = None,
    discovered_from_site_id: int | None = None,
    discovered_from_page_id: int | None = None,
    epoch_id: int | None = None,
) -> SeedEvent:
    """Upsert a discovery event: duplicates increment count instead of rows."""
    key = SeedEvent.make_key(source_detail)
    ts = now()
    updates: dict = {"count": SeedEvent.count + 1, "last_seen_at": ts}
    if epoch_id is not None:
        updates["epoch_id"] = epoch_id
    values = dict(
        host=host,
        source_type=source_type,
        source_detail=(source_detail or "")[:2048] or None,
        source_key=key,
        discovered_from_site_id=discovered_from_site_id,
        discovered_from_page_id=discovered_from_page_id,
        epoch_id=epoch_id,
        count=1,
        first_seen_at=ts,
        last_seen_at=ts,
    )
    stmt = _upsert_stmt(
        session, SeedEvent, values,
        ["host", "source_type", "source_key"], updates,
    )
    if stmt is not None:
        session.execute(stmt)
        return session.scalar(
            select(SeedEvent).where(
                SeedEvent.host == host,
                SeedEvent.source_type == source_type,
                SeedEvent.source_key == key,
            ).execution_options(populate_existing=True)
        )
    existing = session.scalar(
        select(SeedEvent).where(
            SeedEvent.host == host,
            SeedEvent.source_type == source_type,
            SeedEvent.source_key == key,
        )
    )
    if existing:
        existing.count += 1
        existing.last_seen_at = ts
        if epoch_id is not None:
            existing.epoch_id = epoch_id
        return existing
    event = SeedEvent(**values)
    session.add(event)
    return event


def import_seed_file(
    session: Session,
    path: str | Path,
    source_type: str = "seed_file",
    epoch_id: int | None = None,
) -> tuple[int, int]:
    path = Path(path)
    inserted = 0
    seen = 0
    for line in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        host = extract_i2p_host(line)
        if not host:
            continue
        seen += 1
        before = session.scalar(select(Site.id).where(Site.host == host))
        upsert_site(session, host, source=source_type, state_if_new=SiteState.NEW.value)
        record_seed_event(session, host, source_type, str(path), epoch_id=epoch_id)
        if before is None:
            inserted += 1
    return inserted, seen


def _candidate_values_from_json(obj: object) -> Iterable[str]:
    if isinstance(obj, dict):
        for value in obj.values():
            yield from _candidate_values_from_json(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from _candidate_values_from_json(value)
    elif isinstance(obj, str):
        yield obj


def import_cross_layer_file(
    session: Session,
    path: str | Path,
    source_type: str = "floodfill_netdb",
    epoch_id: int | None = None,
) -> tuple[int, int, int]:
    """Import network-layer/floodfill observations and any embedded eepsite hosts.

    Returns: (new_sites, valid_hosts_seen, observations_written).
    """
    path = Path(path)
    text = path.read_text(encoding="utf-8", errors="ignore")
    candidates: list[str] = []

    if path.suffix.lower() in {".json", ".jsonl"}:
        for line in text.splitlines() or [text]:
            line = line.strip()
            if not line:
                continue
            try:
                candidates.extend(_candidate_values_from_json(json.loads(line)))
            except json.JSONDecodeError:
                candidates.append(line)
    elif path.suffix.lower() in {".csv", ".tsv"}:
        dialect = "excel-tab" if path.suffix.lower() == ".tsv" else "excel"
        for row in csv.reader(text.splitlines(), dialect=dialect):
            candidates.extend(row)
    else:
        candidates.extend(text.splitlines())

    inserted = 0
    seen = 0
    observations = 0
    for raw in candidates:
        host = extract_i2p_host(str(raw))
        if not host:
            continue
        seen += 1
        before = session.scalar(select(Site.id).where(Site.host == host))
        upsert_site(
            session,
            host,
            source=source_type,
            state_if_new=SiteState.DISCOVERED.value,
            network_source=source_type,
            discovery_method=source_type,
            is_cross_layer=True,
        )
        record_seed_event(session, host, source_type, str(path), epoch_id=epoch_id)
        session.add(
            NetworkObservation(
                host=host,
                epoch_id=epoch_id,
                source_type=source_type,
                source_detail=str(path),
                raw_value=str(raw)[:4000],
            )
        )
        observations += 1
        if before is None:
            inserted += 1
    return inserted, seen, observations
