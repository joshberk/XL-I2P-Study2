"""Epoch lifecycle.

Study 1 was additive, not longitudinal: epochs were never modeled. Study 2
opens one epoch at a time; every observation row is tagged with the epoch;
opening a new epoch resets ``next_retry_at`` so the whole cohort is
re-probed (availability churn) and re-crawled (content/link churn).
"""
from __future__ import annotations

import logging

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.orm import Session

from .config import settings
from .models import Epoch, Site, now
from .states import EpochStatus

logger = logging.getLogger(__name__)


class EpochError(RuntimeError):
    pass


def get_open_epoch(session: Session) -> Epoch | None:
    return session.scalar(
        select(Epoch).where(Epoch.status == EpochStatus.OPEN.value).order_by(Epoch.id.desc())
    )


def get_epoch(session: Session, label: str) -> Epoch | None:
    return session.scalar(select(Epoch).where(Epoch.label == label))


def open_epoch(session: Session, label: str, note: str | None = None, _commit: bool = True) -> Epoch:
    """Open a new epoch and reset the cohort's retry schedule for re-probing."""
    label = label.strip()
    if not label:
        raise EpochError("epoch label must not be empty")
    already_open = get_open_epoch(session)
    if already_open is not None:
        raise EpochError(
            f"epoch '{already_open.label}' is already OPEN; close it or --resume it first"
        )
    if get_epoch(session, label) is not None:
        raise EpochError(f"epoch '{label}' already exists")
    epoch = Epoch(
        label=label,
        status=EpochStatus.OPEN.value,
        config_json=settings.snapshot_json(),
        note=note,
    )
    session.add(epoch)
    session.flush()
    # Cohort reset: every site becomes eligible for re-verification this epoch.
    # Terminal-for-epoch states (UNREACHABLE/ERROR) are re-probed because their
    # last_checked_at predates this epoch's start. failure_count is reset too:
    # it measures *consecutive* failures (retry.py), so the streak must not
    # leak across epochs.
    # NOTE: updated_at is pinned explicitly — session.execute(update(Site))
    # is ORM-enabled and would otherwise fire onupdate=now on every row,
    # which would mask stuck VERIFYING/CRAWLING rows from the janitor.
    result = session.execute(
        update(Site).values(next_retry_at=None, failure_count=0, updated_at=Site.updated_at)
    )
    if _commit:
        session.commit()
    logger.info(
        "opened epoch '%s' (id=%d); reset next_retry_at for %d sites",
        label,
        epoch.id,
        result.rowcount,
    )
    return epoch


def close_epoch(session: Session, label: str, _commit: bool = True) -> Epoch:
    epoch = get_epoch(session, label)
    if epoch is None:
        raise EpochError(f"no such epoch '{label}'")
    if epoch.status != EpochStatus.OPEN.value:
        raise EpochError(f"epoch '{label}' is not OPEN")
    epoch.status = EpochStatus.CLOSED.value
    epoch.ended_at = now()
    if _commit:
        session.commit()
    logger.info("closed epoch '%s'", label)
    return epoch


def list_epochs(session: Session) -> list[Epoch]:
    return list(session.scalars(select(Epoch).order_by(Epoch.id)))


def _next_label(label: str) -> str:
    """Derive the next epoch label by incrementing a trailing -NN suffix."""
    import re

    match = re.search(r"-(\d+)$", label)
    if match:
        stem, num = label[: match.start()], int(match.group(1))
        return f"{stem}-{num + 1:02d}"
    return f"{label}-02"


def rollover_if_due(session: Session, *, strict: bool = True) -> Epoch | None:
    """Close the open epoch and open the next one if it reached its max age.

    Returns the newly opened epoch, the still-current open epoch if no
    rollover was due, or None if no epoch is open. Idempotent and safe to
    call from both the systemd rollover timer and the crawler loop: if two
    actors race, the loser sees the freshly opened epoch and returns it.
    ``strict`` controls what happens on a transient database error
    (OperationalError, e.g. lock wait timeout) during the commit: when
    True (default, used by the systemd timer) the error is re-raised so
    a missed rollover stays visible as a failed service run; when False
    (used by the crawler backstop and at startup) the still-open epoch
    is returned so the cycle carries on and retries next cycle.
    """
    if not settings.epoch_auto_rollover:
        return get_open_epoch(session)
    # The whole body - both the reads that decide whether a rollover is due
    # and the close+open commit - runs inside one guard. A transient
    # OperationalError anywhere here (not only at the commit) must be swallowed
    # in non-strict mode, or the documented "a transient lock wait must not
    # abort the cycle / stop startup" guarantee would not hold for a lock wait
    # on the reads. ``current`` is captured so the handler can return the
    # still-open epoch without re-reading an instance expired by the rollback.
    current: Epoch | None = None
    try:
        current = get_open_epoch(session)
        if current is None:
            return None
        age_days = (now() - current.started_at).total_seconds() / 86400
        if age_days < settings.epoch_duration_days:
            return current
        logger.info(
            "epoch '%s' reached %.1f days (limit %d); rolling over",
            current.label,
            age_days,
            settings.epoch_duration_days,
        )
        # Atomic close+open in a single transaction. The old two-commit
        # sequence could crash in between, leaving no open epoch: the crawler
        # then waits forever ("no open epoch") and the timer sees nothing to roll.
        close_epoch(session, current.label, _commit=False)
        new_epoch = open_epoch(session, _next_label(current.label),
                               note=f"auto-rollover from '{current.label}'",
                               _commit=False)
        session.commit()
        return new_epoch
    except (EpochError, IntegrityError):
        session.rollback()
        # Lost a race with another rollover actor (duplicate label), or the
        # epoch vanished; return whatever is open.
        logger.info("rollover race detected; using the epoch opened by the winner")
        winner = get_open_epoch(session)
        if winner is None:
            raise EpochError("rollover race left no open epoch")
        return winner
    except OperationalError as exc:
        # Transient database contention (lock wait timeout 1205, deadlock
        # 1213) during the rollover reads or the close+open commit: the epoch
        # stays open and the rollover is retried by the next scheduler cycle
        # and the next timer run. This must not abort the caller's cycle -
        # Dec 3-8, 2026, an uncaught 1205 here aborted every scheduler cycle
        # before any crawl work ran, while the process looked alive. The
        # exception is logged without touching ``current`` (expired by the
        # rollback); ``current`` is None only if the opening read itself failed.
        session.rollback()
        logger.warning(
            "rollover hit transient database error; keeping the current "
            "epoch open (%s)", exc,
        )
        if strict:
            raise
        return current
