"""Over-long URLs are truncated to the column width at the write boundary.
Regression tests for the Dec 8, 2026 DataError 1406 crash: a >1,857-char
link URL raised at flush and poisoned the cycle session. The suite runs
on in-memory SQLite, which does not enforce VARCHAR lengths, so these
tests assert the stored length rather than the absence of a DataError.
"""
from __future__ import annotations

from sqlalchemy import select

from xl_i2p.crawler import MAX_STORED_URL_LEN, save_link, save_page_result
from xl_i2p.httpfetch import FetchResult
from xl_i2p.models import Epoch, Link, Page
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
