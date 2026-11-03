"""Crawl selection tests: only validated sites are crawl-eligible.

Regression for the epoch 2026-Q4-02 collapse: the rollover retry reset
made ~19.5k never-validated RETRY_READY sites crawl-eligible, and every
one failed I2P_DEST_NOT_FOUND while verify (a disjoint, 100% validated
set) stayed healthy. Crawl selection must require a validated
network-layer association (is_cross_layer + cross_layer_validated_at).
"""
from __future__ import annotations

from sqlalchemy import select

from xl_i2p.crawler import select_sites_for_crawling
from xl_i2p.models import CrawlAttempt, Epoch, Site, now
from xl_i2p.states import AttemptType, EpochStatus, SiteState


def _make_site(session, host, state, *, validated=False, flag_only=False):
    site = Site(host=host, base_url=f"http://{host}/", state=state)
    if validated:
        site.is_cross_layer = True
        site.cross_layer_validated_at = now()
    elif flag_only:
        site.is_cross_layer = True
    session.add(site)
    session.commit()
    return site.id


def test_crawl_selection_requires_validated_association(db_session):
    s = db_session
    epoch = Epoch(label="2026-Q4-02", status=EpochStatus.OPEN.value)
    s.add(epoch)
    s.commit()

    validated_reachable = _make_site(
        s, "validated-reachable.i2p", SiteState.REACHABLE.value, validated=True)
    plain_reachable = _make_site(
        s, "plain-reachable.i2p", SiteState.REACHABLE.value)
    validated_retry = _make_site(
        s, "validated-retry.i2p", SiteState.RETRY_READY.value, validated=True)
    plain_retry = _make_site(
        s, "plain-retry.i2p", SiteState.RETRY_READY.value)
    validated_unreachable = _make_site(
        s, "validated-unreachable.i2p", SiteState.UNREACHABLE.value, validated=True)
    flag_only_reachable = _make_site(
        s, "flag-only-reachable.i2p", SiteState.REACHABLE.value, flag_only=True)

    jobs = select_sites_for_crawling(s, 10, epoch)
    selected_ids = {site_id for site_id, _attempt_id in jobs}

    assert selected_ids == {validated_reachable, validated_retry}
    for not_selected in (plain_reachable, plain_retry,
                         validated_unreachable, flag_only_reachable):
        assert not_selected not in selected_ids

    # Only the selected sites were claimed (state + crawl attempt rows).
    attempts = list(s.scalars(
        select(CrawlAttempt).where(CrawlAttempt.attempt_type == AttemptType.CRAWL.value)
    ))
    assert {a.site_id for a in attempts} == {validated_reachable, validated_retry}
    assert s.get(Site, validated_reachable).state == SiteState.CRAWLING.value
    assert s.get(Site, plain_retry).state == SiteState.RETRY_READY.value
