"""Over-long URLs are truncated to the column width at the write boundary.
Regression tests for the Dec 8, 2026 DataError 1406 crash: a >1,857-char
link URL raised at flush and poisoned the cycle session. The suite runs
on in-memory SQLite, which does not enforce VARCHAR lengths, so these
tests assert the stored length rather than the absence of a DataError.
"""
from __future__ import annotations

from sqlalchemy import select

from xl_i2p.crawler import (
    MAX_STORED_CONTENT_TYPE_LEN,
    MAX_STORED_HOST_LEN,
    MAX_STORED_URL_LEN,
    save_link,
    save_page_result,
)
from xl_i2p.httpfetch import FetchResult
from xl_i2p.models import CrawlAttempt, Epoch, Link, NetworkObservation, Page, Site
from xl_i2p.seeds import upsert_site


def _long_url(n: int = 3000) -> str:
    return "http://example.i2p/" + "x" * (n - len("http://example.i2p/"))


def test_save_link_truncates_overlong_url(db_session):
    s = db_session
    epoch = Epoch(label="e1", status="OPEN")
    s.add(epoch)
    s.commit()
    site = upsert_site(s, "example.i2p", source="test")
    page = save_page_result(
        s, site,
        FetchResult(url="http://example.i2p/", status_code=200,
                    content_type="text/html", content=b"<html></html>",
                    elapsed_ms=5, error_type=None, error_message=None),
        depth=0, epoch_id=epoch.id,
    )
    s.commit()
    long_url = _long_url()
    save_link(s, site, page, long_url, "example.i2p", None, epoch.id)
    s.commit()
    stored = s.scalars(
        select(Link).where(Link.source_page_id == page.id)).one()
    assert len(stored.target_url) == MAX_STORED_URL_LEN == 2048
    assert stored.target_url == long_url[:2048]


def test_save_page_result_truncates_overlong_url(db_session):
    s = db_session
    epoch = Epoch(label="e1", status="OPEN")
    s.add(epoch)
    s.commit()
    site = upsert_site(s, "example.i2p", source="test")
    long_url = _long_url()
    page = save_page_result(
        s, site,
        FetchResult(url=long_url, status_code=200,
                    content_type="text/html", content=b"<html></html>",
                    elapsed_ms=5, error_type=None, error_message=None),
        depth=0, epoch_id=epoch.id,
    )
    s.commit()
    assert len(page.url) == 2048
    assert len(page.normalized_url) == 2048
    assert page.url == long_url[:2048]


def test_url_guard_matches_model_columns():
    """The guard constant must track the model, or a column change
    silently leaves the guard wrong."""
    assert MAX_STORED_URL_LEN == Link.__table__.c.target_url.type.length
    assert MAX_STORED_URL_LEN == Page.__table__.c.url.type.length
    assert MAX_STORED_URL_LEN == Page.__table__.c.normalized_url.type.length


def test_host_and_content_type_guards_match_model_columns():
    """Host and content-type guards must track their columns too (F1/F2)."""
    assert MAX_STORED_HOST_LEN == Link.__table__.c.target_host.type.length
    assert MAX_STORED_HOST_LEN == Site.__table__.c.host.type.length
    assert MAX_STORED_CONTENT_TYPE_LEN == Page.__table__.c.content_type.type.length


def _overlong_host(n: int = 300) -> str:
    return "x" * (n - len(".i2p")) + ".i2p"


def test_save_link_skips_overlong_host(db_session):
    """F1: a link whose host exceeds the column width is dropped, not stored.

    An over-long host cannot be truncated (that would fabricate an identity
    and collide on uq_sites_host); the whole edge is skipped instead. Before
    the guard this raised DataError 1406 at flush on MariaDB and poisoned the
    cycle session, killing the whole site crawl.
    """
    s = db_session
    epoch = Epoch(label="e1", status="OPEN")
    s.add(epoch)
    s.commit()
    site = upsert_site(s, "example.i2p", source="test")
    page = save_page_result(
        s, site,
        FetchResult(url="http://example.i2p/", status_code=200,
                    content_type="text/html", content=b"<html></html>",
                    elapsed_ms=5, error_type=None, error_message=None),
        depth=0, epoch_id=epoch.id,
    )
    s.commit()
    long_host = _overlong_host()
    assert len(long_host) > MAX_STORED_HOST_LEN
    save_link(s, site, page, f"http://{long_host}/", long_host, None, epoch.id)
    s.commit()
    # No link row, and no site row was fabricated for the over-long host.
    assert s.scalars(select(Link).where(Link.source_page_id == page.id)).all() == []
    assert s.scalar(select(Site).where(Site.host == long_host)) is None


def test_save_page_result_truncates_overlong_content_type(db_session):
    """F2: an attacker-controlled Content-Type header is capped to the column."""
    s = db_session
    epoch = Epoch(label="e1", status="OPEN")
    s.add(epoch)
    s.commit()
    site = upsert_site(s, "example.i2p", source="test")
    long_ct = "text/html; charset=" + "x" * 400
    page = save_page_result(
        s, site,
        FetchResult(url="http://example.i2p/", status_code=200,
                    content_type=long_ct, content=b"<html></html>",
                    elapsed_ms=5, error_type=None, error_message=None),
        depth=0, epoch_id=epoch.id,
    )
    s.commit()
    assert len(page.content_type) == MAX_STORED_CONTENT_TYPE_LEN == 255
    assert page.content_type == long_ct[:255]


def test_manual_indexes_declared_in_models():
    """F3: the two authorized live indexes must be declared in the models so
    db_init / a schema rebuild reproduces them. F6: the source_type index
    built live on Dec 9, 2026 must be declared too."""
    ca = {i.name for i in CrawlAttempt.__table__.indexes}
    no = {i.name for i in NetworkObservation.__table__.indexes}
    assert "idx_crawl_attempts_epoch_status_type_site" in ca
    assert "idx_netobs_hash_source_observed" in no
    assert "idx_netobs_source_type" in no
