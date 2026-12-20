"""Site crawler with epoch tagging, backoff, and per-site containment.

Ported from the Study 1 pipeline (BFS, 25-page cap, depth limit, politeness
delay, per-site sessions). Hardened for Study 2:
  * pages/links/attempts/seed events tagged with the active epoch; pages are
    keyed per (normalized_url, epoch_id) so re-crawls are new observations
  * every failure classified with the real taxonomy (Study 1 logged every
    crawl failure as UNKNOWN_ERROR)
  * HTTP 4xx/5xx page responses count as page errors (not usable content)
  * exponential backoff with jitter; MAX_RETRIES then terminal ERROR state
    for the epoch (the janitor + epoch rollover re-probe later)
  * per-site try/except containment + asyncio.gather(return_exceptions=True)
  * page cap enforced strictly
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter, deque
from urllib.parse import urlparse

import httpx
from sqlalchemy import select
from sqlalchemy.orm import Session

from .config import settings
from .httpfetch import FetchResult, fetch_bounded, is_parseable_content_type
from .models import CrawlAttempt, Epoch, Link, Page, Site, now
from .parser import parse_html
from .proxy import tcp_proxy_available
from .retry import exhausted, schedule_retry
from .seeds import record_seed_event, upsert_site
from .states import AttemptStatus, AttemptType, ErrorType, SiteState
from .taxonomy import classify_exception, classify_http_status
from .utils import host_from_url, normalize_url, site_type_for_host

logger = logging.getLogger(__name__)


def select_sites_for_crawling(
    session: Session, limit: int, epoch: Epoch
) -> list[tuple[int, int]]:
    """Claim up to ``limit`` sites for crawling; returns (site_id, attempt_id)."""
    from sqlalchemy import or_

    stmt = (
        select(Site)
        .where(
            Site.state.in_([SiteState.REACHABLE.value, SiteState.RETRY_READY.value]),
            # Crawl only destinations with a validated network-layer
            # association. The proxy can only resolve destinations the
            # network layer knows; unvalidated RETRY_READY sites fail
            # ~100% I2P_DEST_NOT_FOUND (epoch 2026-Q4-02 collapse: the
            # rollover retry reset flooded this selection with ~19.5k
            # never-validated sites, 0 of which had ever been reached).
            # Verify + the cross-layer pass are what validate a site;
            # once validated it becomes eligible here, so unvalidated
            # sites are deferred until validated, not dropped.
            Site.is_cross_layer.is_(True),
            Site.cross_layer_validated_at.is_not(None),
            or_(Site.next_retry_at.is_(None), Site.next_retry_at <= now()),
            # A REACHABLE site already crawled this epoch is done for the epoch.
            or_(
                Site.state != SiteState.REACHABLE.value,
                Site.last_crawled_at.is_(None),
                Site.last_crawled_at < epoch.started_at,
            ),
        )
        .order_by(Site.last_crawled_at.is_not(None), Site.last_crawled_at.asc(), Site.id.asc())
        .limit(limit)
    )
    jobs: list[tuple[int, int]] = []
    for site in session.scalars(stmt):
        site.state = SiteState.CRAWLING.value
        attempt = CrawlAttempt(
            site_id=site.id,
            epoch_id=epoch.id,
            attempt_type=AttemptType.CRAWL.value,
            status=AttemptStatus.STARTED.value,
            discovery_source=site.source,
            is_cross_layer=bool(site.is_cross_layer),
        )
        session.add(attempt)
        session.flush()
        jobs.append((site.id, attempt.id))
    session.commit()
    return jobs


async def fetch(
    client: httpx.AsyncClient, url: str, timeout_seconds: float | None = None
) -> FetchResult:
    """Fetch one URL, never buffering more than ``max_content_bytes``."""
    return await fetch_bounded(client, url, timeout_seconds=timeout_seconds)


def page_is_html(result: FetchResult) -> bool:
    if result.content is None:
        return False
    # Shared with httpfetch's pre-download fast-fail so the two never disagree.
    return is_parseable_content_type(result.content_type)


# Column widths (xl_i2p/models.py, schema.sql): Link.target_url, Page.url
# and Page.normalized_url are String(2048). A longer URL raises DataError
# 1406 at flush and poisons the session (PendingRollbackError), which used
# to kill the whole site crawl - Dec 8, 2026, cycle 5769: a >1,857-char
# .b32.i2p URL did exactly that (19 errors in the cycle). Over-long URLs
# are truncated here, at the write boundary, before any dedupe lookup or
# insert. Truncation (not skip) follows the existing convention in
# seeds.py (source_detail[:2048]) and cross_layer.py (input_value[:2048])
# and keeps the graph edge; two distinct URLs sharing a 2048-char prefix
# would collide into one row, which is negligible for measurement.
MAX_STORED_URL_LEN = 2048  # Link.target_url, Page.url, Page.normalized_url
# Sibling column widths on the same write paths. A URL guard alone is not
# enough: the host parsed from an over-long link (Site.host, Link.target_host,
# SeedEvent.host) and the response content-type (Page.content_type) are also
# written here, and a value longer than its column raises the same DataError
# 1406 -> PendingRollbackError that aborts the whole site crawl.
MAX_STORED_HOST_LEN = 255          # Site.host, Link.target_host, SeedEvent.host
MAX_STORED_CONTENT_TYPE_LEN = 255  # Page.content_type


def _fit_url(url: str) -> str:
    """Truncate a URL to its column width; log when truncation bites."""
    if len(url) > MAX_STORED_URL_LEN:
        logger.warning(
            "truncating over-long URL (%d chars) to %d; original value lost",
            len(url), MAX_STORED_URL_LEN,
        )
        return url[:MAX_STORED_URL_LEN]
    return url


def save_page_result(
    session: Session, site: Site, result: FetchResult, depth: int, epoch_id: int | None
) -> Page:
    # Truncate before the dedupe lookup: the stored value is the truncated
    # one, so the lookup must compare truncated-to-truncated, or a re-fetch
    # of the same over-long URL would miss the dedupe and hit the unique
    # constraint instead.
    normalized = _fit_url(normalize_url(result.url))
    page = session.scalar(
        select(Page).where(Page.normalized_url == normalized, Page.epoch_id == epoch_id)
    )
    if not page:
        page = Page(site_id=site.id, epoch_id=epoch_id, url=_fit_url(result.url),
                    normalized_url=normalized, depth=depth)
        session.add(page)
        session.flush()
    page.http_status = result.status_code
    # Content-Type is an attacker-controlled response header; cap it to the
    # column width so a pathological value cannot raise DataError 1406.
    page.content_type = (
        result.content_type[:MAX_STORED_CONTENT_TYPE_LEN]
        if result.content_type else None
    )
    page.content_length = len(result.content) if result.content is not None else None
    page.response_time_ms = result.elapsed_ms
    page.error_type = result.error_type
    page.error_message = result.error_message
    page.fetched_at = now()
    return page


def save_link(
    session: Session,
    source_site: Site,
    source_page: Page,
    target_url: str,
    target_host: str,
    anchor_text: str | None,
    epoch_id: int | None,
) -> None:
    # Guard the host first. Unlike a URL, an over-long host cannot be
    # truncated: the truncated string would be a fabricated eepsite identity
    # that collides on uq_sites_host and corrupts the link graph. A host that
    # does not fit its column is not a storable destination, so drop the edge
    # (an over-long host is malformed link junk, not a reachable eepsite).
    if len(target_host) > MAX_STORED_HOST_LEN:
        logger.warning(
            "skipping link with over-long host (%d chars > %d); not a "
            "storable eepsite identity", len(target_host), MAX_STORED_HOST_LEN,
        )
        return
    # Truncate the URL before the seed event and the dedupe lookup (see
    # _fit_url): the stored target_url is the truncated one, so dedupe must
    # compare truncated-to-truncated. The seed event already truncates its own
    # source_detail to 2048 (seeds.py); the anchor text is already capped at
    # 512 by the parser (parser.py).
    target_url = _fit_url(target_url)
    target = upsert_site(session, target_host, source="crawl_discovery",
                         state_if_new=SiteState.DISCOVERED.value)
    record_seed_event(
        session,
        target_host,
        "crawl_discovery",
        target_url,
        discovered_from_site_id=source_site.id,
        discovered_from_page_id=source_page.id,
        epoch_id=epoch_id,
    )
    existing = session.scalar(
        select(Link).where(Link.source_page_id == source_page.id, Link.target_url == target_url)
    )
    if existing:
        existing.last_seen_at = now()
        return
    session.add(
        Link(
            source_site_id=source_site.id,
            source_page_id=source_page.id,
            epoch_id=epoch_id,
            target_host=target_host,
            target_url=target_url,
            target_site_id=target.id,
            anchor_text=anchor_text,
            link_type=site_type_for_host(target_host),
        )
    )


def _apply_crawl_failure(
    session: Session, site: Site, attempt: CrawlAttempt,
    counts: dict[str, int], page_errors: Counter,
) -> None:
    dominant = page_errors.most_common(1)
    error_type = dominant[0][0] if dominant else ErrorType.UNKNOWN_ERROR.value
    site.last_crawled_at = now()
    site.failure_count += 1
    site.last_error_type = error_type
    site.last_error_message = f"crawl fetched no usable pages ({dict(page_errors)})"
    attempt.finished_at = now()
    attempt.pages_fetched = counts["pages_fetched"]
    attempt.links_found = counts["links_found"]
    attempt.status = AttemptStatus.FAILED.value
    attempt.error_type = error_type
    attempt.error_message = site.last_error_message

    if exhausted(site):
        site.state = SiteState.ERROR.value
        site.next_retry_at = None  # terminal for this epoch
        logger.info("crawl: %s terminal ERROR after %d failures (%s)",
                    site.host, site.failure_count, error_type)
    else:
        site.state = SiteState.RETRY_READY.value
        delay = schedule_retry(site)
        logger.debug("crawl: %s failed (%s), retry in %.0fs", site.host, error_type, delay)


async def _crawl_one_site_inner(
    session: Session, site_id: int, attempt_id: int, epoch_id: int | None
) -> dict[str, int]:
    site = session.get(Site, site_id)
    attempt = session.get(CrawlAttempt, attempt_id)
    if site is None or attempt is None:
        return {"pages_fetched": 0, "links_found": 0, "errors": 1, "skipped": 1}

    counts = {"pages_fetched": 0, "links_found": 0, "errors": 0, "skipped": 0}
    page_errors: Counter = Counter()
    queue: deque[tuple[str, int]] = deque([(site.base_url, 0)])
    seen_urls: set[str] = set()

    # Per-site wall-clock budget: bounds the combined cost of many
    # individually-slow pages plus politeness delays. Each fetch gets the
    # tighter of the fetch default and the site remainder, so no fetch
    # starts that cannot finish inside the budget. On exhaustion the
    # partial crawl is kept and marked SITE_BUDGET_EXHAUSTED (truncated,
    # not unreachable). Version-robust catch: on Python 3.10
    # asyncio.TimeoutError is distinct from the builtin (unified in 3.11).
    site_budget = settings.site_budget_seconds
    fetch_default_timeout = settings.fetch_total_timeout_seconds
    site_deadline = time.monotonic() + site_budget
    truncated = False

    async def _crawl_pages(client: httpx.AsyncClient) -> None:
        nonlocal truncated
        while queue and counts["pages_fetched"] < settings.max_pages_per_site:
            url, depth = queue.popleft()
            normalized = normalize_url(url)
            if normalized in seen_urls or depth > settings.max_depth_per_site:
                continue
            seen_urls.add(normalized)

            remaining = site_deadline - time.monotonic()
            if remaining <= 0:
                truncated = True
                logger.warning("site %s: budget exhausted after %d pages",
                               site.host, counts["pages_fetched"])
                break
            result = await fetch(
                client, normalized,
                timeout_seconds=min(fetch_default_timeout, remaining),
            )
            page = save_page_result(session, site, result, depth, epoch_id)
            counts["pages_fetched"] += 1

            if result.error_type:
                counts["errors"] += 1
                page_errors[result.error_type] += 1
                session.commit()
                continue

            if not page_is_html(result):
                page.error_type = ErrorType.NON_HTML_CONTENT.value
                page_errors[ErrorType.NON_HTML_CONTENT.value] += 1
                counts["errors"] += 1
                session.commit()
                continue

            try:
                parsed = parse_html(result.content or b"", normalized)
                page.title = parsed.title
                page.text_length = parsed.text_length
                page.word_count = parsed.word_count
                page.content_hash = parsed.content_hash
                for link in parsed.links:
                    save_link(session, site, page, link.url, link.host, link.anchor_text, epoch_id)
                    counts["links_found"] += 1
                    if link.host == site.host and depth + 1 <= settings.max_depth_per_site:
                        queue.append((link.url, depth + 1))
                session.commit()
            except Exception as exc:
                error_type, error_message = classify_exception(exc)
                page.error_type = ErrorType.PARSER_ERROR.value
                page.error_message = f"{error_type}: {error_message}"
                page_errors[ErrorType.PARSER_ERROR.value] += 1
                counts["errors"] += 1
                session.commit()

            if settings.crawl_delay_seconds > 0:
                await asyncio.sleep(settings.crawl_delay_seconds)

    try:
        async with httpx.AsyncClient(
            proxy=settings.i2p_http_proxy,
            timeout=settings.request_timeout_seconds,
            follow_redirects=True,
        ) as client:
            try:
                await asyncio.wait_for(_crawl_pages(client), timeout=site_budget)
            except (asyncio.TimeoutError, TimeoutError):
                truncated = True
                logger.warning("site %s: budget wait_for fired after %d pages",
                               site.host, counts["pages_fetched"])
    except Exception as exc:
        # Transport-level blowup mid-crawl: classify and treat as site failure.
        error_type, error_message = classify_exception(exc)
        logger.warning("crawl of %s aborted: %s %s", site.host, error_type, error_message)
        page_errors[error_type] += 1
        counts["errors"] += 1

    site.last_crawled_at = now()
    attempt.finished_at = now()
    attempt.pages_fetched = counts["pages_fetched"]
    attempt.links_found = counts["links_found"]

    if counts["pages_fetched"] > 0 and counts["errors"] < counts["pages_fetched"]:
        site.state = SiteState.CRAWLED.value
        site.success_count += 1
        # failure_count is consecutive: a success clears the streak, so the
        # retry-exhaustion limit (retry.py) measures consecutive failures.
        site.failure_count = 0
        site.last_seen_at = now()
        site.last_error_type = None
        site.last_error_message = None
        site.next_retry_at = None
        attempt.status = AttemptStatus.SUCCESS.value
        logger.debug("crawled %s: %d pages, %d links", site.host,
                     counts["pages_fetched"], counts["links_found"])
    else:
        _apply_crawl_failure(session, site, attempt, counts, page_errors)

    if truncated:
        # Budget exhaustion truncates the measurement; it does not establish
        # that the site is unreachable. Recorded on the attempt (queryable
        # for analysis) without disturbing the SUCCESS/FAILED outcome above.
        attempt.error_type = ErrorType.SITE_BUDGET_EXHAUSTED.value
        attempt.error_message = (
            f"site budget ({site_budget:.0f}s) exhausted after "
            f"{counts['pages_fetched']} pages; coverage truncated"
        )
        page_errors[ErrorType.SITE_BUDGET_EXHAUSTED.value] += 1
        logger.info("crawl of %s truncated by site budget: %d pages, %d links",
                    site.host, counts["pages_fetched"], counts["links_found"])

    session.commit()
    return counts


async def crawl_one_site(site_id: int, attempt_id: int, epoch_id: int | None) -> dict[str, int]:
    """Crawl one site in its own session with full exception containment."""
    from .db import SessionLocal

    with SessionLocal() as session:
        try:
            return await _crawl_one_site_inner(session, site_id, attempt_id, epoch_id)
        except Exception as exc:  # containment: never kill the batch
            logger.exception("contained error crawling site %d", site_id)
            error_type, error_message = classify_exception(exc)
            # Roll back before touching the session again: after a failed
            # flush/commit the session is in pending-rollback state and any
            # query raises PendingRollbackError, masking the real error
            # (observed live 2026-12-18/19 alongside duplicate-host 1062s).
            session.rollback()
            try:
                site = session.get(Site, site_id)
                attempt = session.get(CrawlAttempt, attempt_id)
                if site is not None and attempt is not None:
                    _apply_crawl_failure(
                        session, site, attempt,
                        {"pages_fetched": 0, "links_found": 0, "errors": 1, "skipped": 0},
                        Counter({error_type: 1}),
                    )
                    session.commit()
                else:
                    session.rollback()
            except Exception:
                session.rollback()
                logger.exception("failed to record contained crawl error for site %d", site_id)
            return {"pages_fetched": 0, "links_found": 0, "errors": 1, "skipped": 0, "contained": 1}


async def crawl_batch(session: Session, limit: int, epoch: Epoch) -> dict[str, int]:
    if not tcp_proxy_available():
        logger.warning("crawl batch skipped: I2P proxy unavailable")
        return {"sites": 0, "pages_fetched": 0, "links_found": 0, "errors": 0,
                "skipped": 0, "proxy_unavailable": 1}

    jobs = select_sites_for_crawling(session, limit, epoch)
    totals = {"sites": 0, "pages_fetched": 0, "links_found": 0, "errors": 0,
              "skipped": 0, "proxy_unavailable": 0}
    if not jobs:
        return totals

    semaphore = asyncio.Semaphore(max(1, settings.max_concurrent_sites))

    async def run_one(site_id: int, attempt_id: int):
        async with semaphore:
            return await crawl_one_site(site_id, attempt_id, epoch.id)

    results = await asyncio.gather(
        *(run_one(site_id, attempt_id) for site_id, attempt_id in jobs),
        return_exceptions=True,
    )
    for result in results:
        if isinstance(result, BaseException):
            logger.exception("crawl task raised outside containment: %r", result)
            totals["errors"] += 1
            continue
        totals["sites"] += 1
        for key in ("pages_fetched", "links_found", "errors", "skipped"):
            totals[key] += result.get(key, 0)
    return totals
