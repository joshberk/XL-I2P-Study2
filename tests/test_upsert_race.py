"""Race-safety tests for upsert_site / record_seed_event.

crawl_batch runs concurrent site crawls in separate sessions that commit
only at the end of each site. Two crawls discovering the same new host
used to race SELECT-then-INSERT: the loser got IntegrityError 1062 on
uq_sites_host, its session was poisoned (PendingRollbackError), and the
whole site crawl was lost. Observed live 2026-12-18 and 2026-12-19
(duplicate '81chan.i2p'). The upserts are now atomic at the database.
"""
from __future__ import annotations

import threading

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

from xl_i2p.models import Base, SeedEvent, Site
from xl_i2p.seeds import record_seed_event, upsert_site


def _site_count(session):
    return session.scalar(select(func.count()).select_from(Site))


def test_upsert_site_repeat_updates_in_place(db_session):
    s = db_session
    first = upsert_site(s, "81chan.i2p", source="crawl_discovery",
                        state_if_new="DISCOVERED")
    s.commit()
    again = upsert_site(s, "81chan.i2p", source="crawl_discovery",
                        state_if_new="DISCOVERED",
                        network_source="vps_floodfill_netdb",
                        discovery_method="floodfill_netdb",
                        is_cross_layer=True)
    s.commit()
    assert _site_count(s) == 1
    assert again.id == first.id
    assert again.state == "DISCOVERED"  # state_if_new does not overwrite
    assert again.network_source == "vps_floodfill_netdb"
    assert again.discovery_method == "floodfill_netdb"
    assert again.is_cross_layer is True
    assert again.last_network_observed_at is not None
    assert again.cross_layer_validated_at is not None


def test_upsert_site_concurrent_sessions_same_host(tmp_path):
    """The live race: session A inserts a new host uncommitted while
    session B upserts the same host. B must wait, then land on A's row
    instead of raising IntegrityError."""
    engine = create_engine(
        f"sqlite:///{tmp_path}/race.db",
        connect_args={"timeout": 30},
    )
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)

    session_a = Session()
    site_a = upsert_site(session_a, "81chan.i2p", source="crawl_discovery",
                         state_if_new="DISCOVERED")
    # Deliberately uncommitted: B's upsert now contends with A's insert.
    result: dict = {}

    def run_b():
        session_b = Session()
        try:
            site_b = upsert_site(session_b, "81chan.i2p",
                                 source="crawl_discovery",
                                 state_if_new="DISCOVERED")
            session_b.commit()
            result["id"] = site_b.id
        except Exception as exc:  # noqa: BLE001 - asserted below
            result["error"] = exc
        finally:
            session_b.close()

    thread = threading.Thread(target=run_b)
    thread.start()
    threading.Event().wait(0.5)  # let B reach the contended insert
    session_a.commit()
    thread.join(timeout=30)

    assert "error" not in result, f"concurrent upsert raised: {result.get('error')!r}"
    assert result["id"] == site_a.id
    check = Session()
    assert _site_count(check) == 1
    check.close()
    session_a.close()


def test_record_seed_event_repeat_bumps_count(db_session):
    s = db_session
    record_seed_event(s, "81chan.i2p", "crawl_discovery", "http://a.i2p/")
    s.commit()
    event = record_seed_event(s, "81chan.i2p", "crawl_discovery",
                              "http://a.i2p/", epoch_id=None)
    s.commit()
    assert s.scalar(select(func.count()).select_from(SeedEvent)) == 1
    assert event.count == 2
