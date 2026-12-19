"""Supabase PostgreSQL persistence layer for Private - Vault.

The database is the single source of truth for schedules, links, post tracking,
locks and delivery ledgers.  Every multi-step operation is idempotent and uses
either a database lease or a version compare-and-set guard.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Iterable

import asyncpg

from config import DATABASE_URL, DATABASE_SSL, TEXT_KEYS

log = logging.getLogger("pv.db")
_pool: asyncpg.Pool | None = None
MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "supabase" / "migrations"


def _dict(row) -> dict | None:
    return dict(row) if row is not None else None


def _dicts(rows) -> list[dict]:
    return [dict(row) for row in rows]


async def init() -> None:
    """Create the pool and apply migrations in order (safe on an existing DB)."""
    global _pool
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is missing in the environment")
    if _pool is None:
        _pool = await asyncpg.create_pool(
            DATABASE_URL,
            min_size=1,
            max_size=10,
            command_timeout=30,
            ssl=DATABASE_SSL if "postgres.local" not in DATABASE_URL else None,
            statement_cache_size=0,  # Supabase transaction pooler compatibility.
        )
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        sql = path.read_text(encoding="utf-8")
        await execute(sql)
        await execute(
            "INSERT INTO pv_schema_migrations(version) VALUES ($1) ON CONFLICT DO NOTHING",
            path.stem,
        )
    for key, default in TEXT_KEYS.items():
        await execute(
            "INSERT INTO pv_texts(key, value) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            key,
            default,
        )
    log.info("Database ready; %s migration file(s) applied", len(list(MIGRATIONS_DIR.glob('*.sql'))))


async def close() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


async def fetch(sql: str, *args) -> list[dict]:
    if _pool is None:
        raise RuntimeError("Database is not initialized")
    async with _pool.acquire() as conn:
        return _dicts(await conn.fetch(sql, *args))


async def fetchrow(sql: str, *args) -> dict | None:
    if _pool is None:
        raise RuntimeError("Database is not initialized")
    async with _pool.acquire() as conn:
        return _dict(await conn.fetchrow(sql, *args))


async def execute(sql: str, *args) -> str:
    if _pool is None:
        raise RuntimeError("Database is not initialized")
    async with _pool.acquire() as conn:
        return await conn.execute(sql, *args)


async def value(sql: str, *args):
    row = await fetchrow(sql, *args)
    return next(iter(row.values())) if row else None


# --------------------------------------------------------------------------
# Distributed leases.  In-memory locks are not sufficient across restarts.
# --------------------------------------------------------------------------

async def try_lock(key: str, owner: str, ttl_seconds: int) -> bool:
    row = await fetchrow(
        """
        INSERT INTO pv_locks(lock_key, owner, expires_at)
        VALUES ($1, $2, NOW() + ($3 * INTERVAL '1 second'))
        ON CONFLICT (lock_key) DO UPDATE
            SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at
            WHERE pv_locks.expires_at < NOW() OR pv_locks.owner = EXCLUDED.owner
        RETURNING lock_key
        """,
        key,
        owner,
        ttl_seconds,
    )
    return row is not None


async def release_lock(key: str, owner: str) -> None:
    await execute("DELETE FROM pv_locks WHERE lock_key = $1 AND owner = $2", key, owner)


# --------------------------------------------------------------------------
# Editable texts and deduplicated owner error notifications.
# --------------------------------------------------------------------------

async def get_text(key: str) -> str:
    return str(await value("SELECT value FROM pv_texts WHERE key = $1", key) or "")


async def set_text(key: str, text: str) -> None:
    await execute(
        """
        INSERT INTO pv_texts(key, value) VALUES ($1, $2)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()
        """,
        key,
        text,
    )


async def should_notify(fingerprint: str, window_seconds: int) -> bool:
    row = await fetchrow(
        """
        INSERT INTO pv_error_dedup(fingerprint, last_notified_at, count)
        VALUES ($1, NOW(), 1)
        ON CONFLICT (fingerprint) DO UPDATE
            SET count = pv_error_dedup.count + 1
            WHERE pv_error_dedup.last_notified_at < NOW() - ($2 * INTERVAL '1 second')
        RETURNING fingerprint
        """,
        fingerprint,
        window_seconds,
    )
    if row is not None:
        return True
    # Refresh the counter even while suppressing so it stays meaningful.
    await execute(
        "UPDATE pv_error_dedup SET count = count + 1 WHERE fingerprint = $1",
        fingerprint,
    )
    return False


# --------------------------------------------------------------------------
# Channels and isolated feature lists.
# --------------------------------------------------------------------------

async def upsert_channel(
    chat_id: int,
    title: str,
    username: str | None,
    public_link: str | None,
    chat_type: str,
    is_admin: bool,
    rights: dict,
) -> None:
    await execute(
        """
        INSERT INTO pv_channels(chat_id, title, username, public_link, chat_type, is_admin, rights)
        VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)
        ON CONFLICT (chat_id) DO UPDATE SET
            title = EXCLUDED.title, username = EXCLUDED.username,
            public_link = EXCLUDED.public_link, chat_type = EXCLUDED.chat_type,
            is_admin = EXCLUDED.is_admin, rights = EXCLUDED.rights,
            updated_at = NOW()
        """,
        chat_id,
        title,
        username,
        public_link,
        chat_type,
        is_admin,
        __import__("json").dumps(rights),
    )


async def set_channel_admin(chat_id: int, is_admin: bool, rights: dict) -> None:
    await execute(
        "UPDATE pv_channels SET is_admin = $2, rights = $3::jsonb, updated_at = NOW() WHERE chat_id = $1",
        chat_id,
        is_admin,
        __import__("json").dumps(rights),
    )


async def get_channel(chat_id: int) -> dict | None:
    return await fetchrow("SELECT * FROM pv_channels WHERE chat_id = $1", chat_id)


async def list_channels(chat_ids: Iterable[int]) -> list[dict]:
    ids = list(chat_ids)
    if not ids:
        return []
    return await fetch("SELECT * FROM pv_channels WHERE chat_id = ANY($1::bigint[])", ids)


async def add_feature_channel(feature: str, channel_id: int, section: str = "default", settings: dict | None = None) -> bool:
    row = await fetchrow(
        """
        INSERT INTO pv_feature_channels(feature, channel_id, section, settings)
        VALUES ($1,$2,$3,$4::jsonb)
        ON CONFLICT (feature, channel_id, section) DO NOTHING
        RETURNING feature
        """,
        feature,
        channel_id,
        section,
        __import__("json").dumps(settings or {}),
    )
    return row is not None


async def remove_feature_channel(feature: str, channel_id: int, section: str | None = None) -> int:
    if section is None:
        result = await execute(
            "DELETE FROM pv_feature_channels WHERE feature = $1 AND channel_id = $2",
            feature,
            channel_id,
        )
    else:
        result = await execute(
            "DELETE FROM pv_feature_channels WHERE feature = $1 AND channel_id = $2 AND section = $3",
            feature,
            channel_id,
            section,
        )
    return int(result.split()[-1]) if result and result.split()[-1].isdigit() else 0


async def list_feature_channels(feature: str, section: str | None = None) -> list[dict]:
    if section is None:
        rows = await fetch(
            """
            SELECT c.*, f.section, f.settings FROM pv_feature_channels f
            JOIN pv_channels c ON c.chat_id = f.channel_id
            WHERE f.feature = $1 ORDER BY f.section, c.title
            """,
            feature,
        )
    else:
        rows = await fetch(
            """
            SELECT c.*, f.section, f.settings FROM pv_feature_channels f
            JOIN pv_channels c ON c.chat_id = f.channel_id
            WHERE f.feature = $1 AND f.section = $2 ORDER BY c.title
            """,
            feature,
            section,
        )
    return rows


async def is_feature_channel(feature: str, channel_id: int, section: str | None = None) -> bool:
    if section is None:
        row = await fetchrow(
            "SELECT 1 FROM pv_feature_channels WHERE feature = $1 AND channel_id = $2 LIMIT 1",
            feature,
            channel_id,
        )
    else:
        row = await fetchrow(
            "SELECT 1 FROM pv_feature_channels WHERE feature = $1 AND channel_id = $2 AND section = $3",
            feature,
            channel_id,
            section,
        )
    return row is not None


async def remove_channel_everywhere(channel_id: int) -> list[str]:
    rows = await fetch(
        "SELECT feature, section FROM pv_feature_channels WHERE channel_id = $1",
        channel_id,
    )
    await execute("DELETE FROM pv_feature_channels WHERE channel_id = $1", channel_id)
    return [f"{r['feature']}:{r['section']}" for r in rows]


# --------------------------------------------------------------------------
# Link Rotate mappings.
# --------------------------------------------------------------------------

async def create_mapping(source_id: int, destination_id: int, interval_seconds: int, now=None) -> dict | None:
    row = await fetchrow(
        """
        INSERT INTO pv_link_mappings(source_chat_id, destination_chat_id, interval_seconds, next_run_at)
        VALUES ($1,$2,$3,COALESCE($4, NOW() + ($3::integer * INTERVAL '1 second')))
        ON CONFLICT (source_chat_id, destination_chat_id) DO NOTHING
        RETURNING *
        """,
        source_id,
        destination_id,
        interval_seconds,
        now,
    )
    return _dict(row)


async def set_link_rotate_interval(seconds: int) -> None:
    """Apply one shared interval in seconds to every active route."""
    seconds = int(seconds)
    await execute(
        "INSERT INTO pv_texts(key, value) VALUES ('link_rotate_interval_seconds', $1) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        str(seconds),
    )
    await execute(
        """
        UPDATE pv_link_mappings
        SET interval_seconds = $1::integer,
            next_run_at = CASE WHEN paused THEN next_run_at
                               ELSE NOW() + ($1::integer * INTERVAL '1 second') END,
            updated_at = NOW()
        """,
        seconds,
    )


async def get_mapping(mapping_id: int) -> dict | None:
    return await fetchrow("SELECT * FROM pv_link_mappings WHERE id = $1", mapping_id)


async def list_mappings(source_id: int | None = None, destination_id: int | None = None) -> list[dict]:
    clauses, args = [], []
    if source_id is not None:
        args.append(source_id)
        clauses.append(f"source_chat_id = ${len(args)}")
    if destination_id is not None:
        args.append(destination_id)
        clauses.append(f"destination_chat_id = ${len(args)}")
    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    return await fetch(f"SELECT * FROM pv_link_mappings{where} ORDER BY id", *args)


async def set_mapping_interval(mapping_id: int, seconds: int) -> dict | None:
    """Changing the shared interval applies immediately: next = now + interval."""
    return await fetchrow(
        """
        UPDATE pv_link_mappings
        SET interval_seconds = $2::integer, next_run_at = NOW() + ($2::integer * INTERVAL '1 second'),
            version = version + 1, updated_at = NOW()
        WHERE id = $1 RETURNING *
        """,
        mapping_id,
        seconds,
    )


async def set_mapping_paused(mapping_id: int, paused: bool, restart: bool = False) -> dict | None:
    """Pause keeps the current link; Start restarts a full interval from now."""
    return await fetchrow(
        """
        UPDATE pv_link_mappings SET paused = $2,
            next_run_at = CASE WHEN $2 THEN next_run_at
                          WHEN $3 THEN NOW() + (interval_seconds * INTERVAL '1 second')
                          ELSE next_run_at END,
            version = version + 1, updated_at = NOW()
        WHERE id = $1 RETURNING *
        """,
        mapping_id,
        paused,
        restart,
    )


async def due_mappings(limit: int = 50) -> list[dict]:
    return await fetch(
        """
        SELECT * FROM pv_link_mappings
        WHERE paused = FALSE AND next_run_at <= NOW() AND rotation_status = 'idle'
        ORDER BY next_run_at LIMIT $1
        """,
        limit,
    )


async def begin_rotation(mapping_id: int, version: int, lease: str) -> dict | None:
    """CAS claim: only one worker may start a rotation for a mapping."""
    return await fetchrow(
        """
        UPDATE pv_link_mappings SET rotation_status = 'running', version = version + 1
        WHERE id = $1 AND version = $2 AND rotation_status = 'idle' AND paused = FALSE
        RETURNING *
        """,
        mapping_id,
        version,
    )


async def set_pending_link(mapping_id: int, link: str) -> None:
    await execute(
        "UPDATE pv_link_mappings SET pending_new_link = $2, rotation_status = 'pending' WHERE id = $1",
        mapping_id,
        link,
    )


async def commit_rotation(mapping_id: int, version: int, next_run_at) -> dict | None:
    """Commit the new link and discard the old value; never store a revoked URL."""
    return await fetchrow(
        """
        UPDATE pv_link_mappings SET
            current_active_invite_link = pending_new_link,
            pending_new_link = NULL,
            invite_link_version = invite_link_version + 1,
            rotation_status = 'idle',
            next_run_at = COALESCE($3, NOW() + (interval_seconds * INTERVAL '1 second')),
            version = version + 1, updated_at = NOW()
        WHERE id = $1 AND version = $2
        RETURNING *
        """,
        mapping_id,
        version,
        next_run_at,
    )


async def abort_rotation(mapping_id: int, version: int, retry_at=None) -> None:
    await execute(
        """
        UPDATE pv_link_mappings
        SET rotation_status = 'idle', version = version + 1,
            next_run_at = COALESCE($3, NOW() + INTERVAL '1 minute')
        WHERE id = $1 AND version = $2
        """,
        mapping_id,
        version,
        retry_at,
    )


async def reset_rotation(mapping_id: int) -> None:
    await execute(
        "UPDATE pv_link_mappings SET rotation_status = 'idle', pending_new_link = NULL WHERE id = $1",
        mapping_id,
    )


# --------------------------------------------------------------------------
# Tracked posts, alerts and replacement operations.
# --------------------------------------------------------------------------

async def create_post(
    mapping_id: int,
    destination_chat_id: int,
    message_id: int,
    content: dict,
    media_type: str,
    owner_caption: str,
    entities: list,
    alert_block: str | None,
    alert_uploaded_at=None,
    published_at=None,
) -> dict:
    import json

    return await fetchrow(
        """
        INSERT INTO pv_link_posts(mapping_id, destination_chat_id, active_message_id, content,
            media_type, owner_caption, entities, alert_block, alert_uploaded_at,
            published_at, next_refresh_at)
        VALUES ($1,$2,$3,$4::jsonb,$5,$6,$7::jsonb,$8,$9,COALESCE($10::timestamptz, NOW()),
                COALESCE($10, NOW()) + (47 * INTERVAL '1 hour'))
        RETURNING *
        """,
        mapping_id,
        destination_chat_id,
        message_id,
        json.dumps(content),
        media_type,
        owner_caption,
        json.dumps(entities),
        alert_block,
        alert_uploaded_at,
        published_at,
    )


async def replace_post_content(
    post_id: int, expected_version: int, message_id: int, content: dict,
    media_type: str, owner_caption: str, entities: list, alert_block: str,
    alert_uploaded_at, published_at,
) -> bool:
    """Atomically point a tracked post at its newly published replacement."""
    import json

    result = await execute(
        """
        UPDATE pv_link_posts
        SET active_message_id = $3, content = $4::jsonb, media_type = $5,
            owner_caption = $6, entities = $7::jsonb, alert_block = $8,
            alert_uploaded_at = $9::timestamptz, published_at = $10::timestamptz,
            next_refresh_at = $10::timestamptz + (47 * INTERVAL '1 hour'),
            status = 'active', version = version + 1, updated_at = NOW()
        WHERE id = $1 AND version = $2 AND status IN ('active', 'legacy')
        """,
        post_id, expected_version, message_id, json.dumps(content), media_type,
        owner_caption, json.dumps(entities), alert_block, alert_uploaded_at, published_at,
    )
    return "UPDATE 1" in result


async def get_post(post_id: int) -> dict | None:
    return await fetchrow("SELECT * FROM pv_link_posts WHERE id = $1", post_id)


async def list_posts(mapping_id: int, statuses: Iterable[str] = ("active",)) -> list[dict]:
    return await fetch(
        "SELECT * FROM pv_link_posts WHERE mapping_id = $1 AND status = ANY($2::text[]) ORDER BY id",
        mapping_id,
        list(statuses),
    )


async def count_tracked(destination_chat_id: int) -> int:
    return int(await value(
        """
        SELECT COUNT(*) FROM pv_link_posts
        WHERE destination_chat_id = $1 AND status IN ('active', 'legacy')
        """,
        destination_chat_id,
    ) or 0)


async def update_post_alert(post_id: int, alert_block: str, uploaded_at) -> None:
    await execute(
        "UPDATE pv_link_posts SET alert_block = $2, alert_uploaded_at = $3, updated_at = NOW() WHERE id = $1",
        post_id,
        alert_block,
        uploaded_at,
    )


async def delete_post_record(post_id: int, mapping_id: int) -> bool:
    """Hard-delete one released post and its cascading replacement-operation data.

    Keep mapping/channel configuration and active invite-link state untouched.
    Cancel the mapping's pending alert job only when no active tracked posts
    remain on that route.
    """
    result = await execute(
        """
        DELETE FROM pv_link_posts
        WHERE id = $1 AND mapping_id = $2 AND status IN ('active', 'legacy')
        """,
        post_id,
        mapping_id,
    )
    deleted = "DELETE 1" in result
    if not deleted:
        return False
    await execute(
        """
        UPDATE pv_alert_jobs
        SET status = 'cancelled', updated_at = NOW()
        WHERE mapping_id = $1
          AND status IN ('pending', 'running')
          AND NOT EXISTS (
              SELECT 1 FROM pv_link_posts
              WHERE mapping_id = $1 AND status IN ('active', 'legacy')
          )
        """,
        mapping_id,
    )
    return True


async def mark_post_status(post_id: int, version: int, status: str) -> bool:
    result = await execute(
        "UPDATE pv_link_posts SET status = $3, version = version + 1, updated_at = NOW() WHERE id = $1 AND version = $2",
        post_id,
        version,
        status,
    )
    return "UPDATE 1" in result


async def set_post_message(post_id: int, version: int, message_id: int) -> bool:
    result = await execute(
        "UPDATE pv_link_posts SET active_message_id = $3, version = version + 1 WHERE id = $1 AND version = $2",
        post_id,
        version,
        message_id,
    )
    return "UPDATE 1" in result


async def due_posts(limit: int = 20) -> list[dict]:
    return await fetch(
        """
        SELECT p.* FROM pv_link_posts AS p
        INNER JOIN pv_link_mappings AS m ON m.id = p.mapping_id
        WHERE p.status IN ('active', 'legacy')
          AND p.next_refresh_at <= NOW()
          AND m.paused = FALSE
        ORDER BY p.next_refresh_at LIMIT $1
        """,
        limit,
    )


async def open_alert_job(mapping_id: int, event_at) -> dict:
    """One pending/running job per mapping; repost one minute after latest upload."""
    row = await fetchrow(
        """
        INSERT INTO pv_alert_jobs(mapping_id, first_event_at, latest_event_at, due_at)
        VALUES ($1, $2::timestamptz, $2::timestamptz, $2::timestamptz + INTERVAL '1 minute')
        ON CONFLICT (mapping_id) WHERE status IN ('pending', 'running')
        DO UPDATE SET latest_event_at = EXCLUDED.latest_event_at,
            due_at = EXCLUDED.due_at, version = pv_alert_jobs.version + 1,
            updated_at = NOW()
        RETURNING *
        """,
        mapping_id,
        event_at,
    )
    return row


async def get_alert_job(job_id: int) -> dict | None:
    return await fetchrow("SELECT * FROM pv_alert_jobs WHERE id = $1", job_id)


async def due_alert_jobs(limit: int = 20) -> list[dict]:
    return await fetch(
        "SELECT * FROM pv_alert_jobs WHERE status = 'pending' AND due_at <= NOW() ORDER BY due_at LIMIT $1",
        limit,
    )


async def claim_alert_job(job_id: int, version: int) -> bool:
    result = await execute(
        "UPDATE pv_alert_jobs SET status = 'running', version = version + 1 WHERE id = $1 AND version = $2 AND status = 'pending'",
        job_id,
        version,
    )
    return "UPDATE 1" in result


async def finish_alert_job(job_id: int, status: str) -> None:
    await execute(
        "UPDATE pv_alert_jobs SET status = $2, updated_at = NOW() WHERE id = $1",
        job_id,
        status,
    )


async def supersede_alert_jobs(post_id: int) -> None:
    """Prevent a stale alert job from reposting a replaced copy (§5.4)."""
    await execute(
        """
        UPDATE pv_alert_jobs SET status = 'superseded', updated_at = NOW()
        WHERE mapping_id = (SELECT mapping_id FROM pv_link_posts WHERE id = $1)
          AND status IN ('pending', 'running')
        """,
        post_id,
    )


async def create_replacement(operation_id: str, post_id: int, mapping_id: int, kind: str,
                             old_message_id: int, version: int, invite_version: int) -> dict:
    row = await fetchrow(
        """
        INSERT INTO pv_replacement_operations(operation_id, post_id, mapping_id,
            operation_type, old_message_id, expected_post_version, invite_link_version)
        VALUES ($1,$2,$3,$4,$5,$6,$7)
        ON CONFLICT (operation_id) DO NOTHING
        RETURNING *
        """,
        operation_id,
        post_id,
        mapping_id,
        kind,
        old_message_id,
        version,
        invite_version,
    )
    if row is None:
        row = await fetchrow(
            "SELECT * FROM pv_replacement_operations WHERE operation_id = $1",
            operation_id,
        )
    return row


async def get_replacement(operation_id: str) -> dict | None:
    return await fetchrow("SELECT * FROM pv_replacement_operations WHERE operation_id = $1", operation_id)


async def mark_replacement(operation_id: str, status: str, **fields) -> None:
    allowed = {
        "new_message_id", "started_at", "sent_at", "committed_at",
        "retry_count", "last_error_code", "lease_until",
    }
    # Reserve $1 for operation_id and $2 for status. Optional fields
    # must start at $3; otherwise asyncpg receives more arguments than the
    # highest placeholder when a field such as started_at is supplied.
    updates, args = [], [operation_id, status]
    for key, val in fields.items():
        if key in allowed:
            args.append(val)
            updates.append(f"{key} = ${len(args)}")
    updates.append("status = $2")
    await execute(
        f"UPDATE pv_replacement_operations SET {', '.join(updates)} WHERE operation_id = $1",
        *args,
    )


async def unfinished_replacements() -> list[dict]:
    return await fetch(
        """
        SELECT * FROM pv_replacement_operations
        WHERE status IN ('pending', 'running', 'sent', 'committed')
        ORDER BY created_at LIMIT 100
        """
    )


async def has_active_replacement(post_id: int, except_op: str = "") -> bool:
    row = await fetchrow(
        """
        SELECT 1 FROM pv_replacement_operations
        WHERE post_id = $1 AND operation_id <> $2
          AND status IN ('pending', 'running', 'sent', 'committed')
          AND (lease_until IS NULL OR lease_until > NOW())
        LIMIT 1
        """,
        post_id,
        except_op,
    )
    return row is not None


# --------------------------------------------------------------------------
# Users, Strict Entry state, join requests and approval queue.
# --------------------------------------------------------------------------

async def save_user(user_id: int, first_name: str, username: str | None) -> dict:
    await execute(
        """
        INSERT INTO pv_users(user_id, first_name, username, join_date, last_activity_at, started)
        VALUES ($1,$2,$3,NOW(),NOW(),TRUE)
        ON CONFLICT (user_id) DO UPDATE SET
            first_name = EXCLUDED.first_name,
            username = EXCLUDED.username,
            started = TRUE,
            last_activity_at = NOW()
        """,
        user_id,
        first_name or "",
        username,
    )
    return await fetchrow("SELECT * FROM pv_users WHERE user_id = $1", user_id)


async def touch_activity(user_id: int) -> None:
    await execute(
        "UPDATE pv_users SET last_activity_at = NOW(), started = TRUE WHERE user_id = $1",
        user_id,
    )


async def get_user(user_id: int) -> dict | None:
    return await fetchrow("SELECT * FROM pv_users WHERE user_id = $1", user_id)


async def welcome_sent(user_id: int) -> bool:
    row = await fetchrow("SELECT welcome_sent FROM pv_users WHERE user_id = $1", user_id)
    return bool(row and row["welcome_sent"])


async def mark_welcome_sent(user_id: int) -> None:
    await execute("UPDATE pv_users SET welcome_sent = TRUE WHERE user_id = $1", user_id)


async def mark_blocked(user_id: int, blocked: bool = True) -> None:
    await execute("UPDATE pv_users SET blocked = $2 WHERE user_id = $1", user_id, blocked)


async def overview(owner_ids: Iterable[int]) -> dict:
    owners = list(owner_ids) or [0]
    row = await fetchrow(
        """
        SELECT
            COUNT(*) FILTER (WHERE user_id <> ALL($1::bigint[])) AS total,
            COUNT(*) FILTER (WHERE user_id <> ALL($1::bigint[])
                AND last_activity_at >= NOW() - INTERVAL '30 days') AS active,
            COUNT(*) FILTER (WHERE user_id <> ALL($1::bigint[]) AND blocked) AS blocked,
            COUNT(*) FILTER (WHERE user_id <> ALL($1::bigint[])
                AND join_date >= DATE_TRUNC('day', NOW() AT TIME ZONE 'Asia/Kolkata')
                    AT TIME ZONE 'Asia/Kolkata') AS new_today
        FROM pv_users WHERE started = TRUE
        """,
        owners,
    )
    return dict(row or {})


async def get_user_page(page: int, owner_ids: Iterable[int], page_size: int = 10,
                        query: str | None = None) -> tuple[list[dict], int]:
    owners = list(owner_ids) or [0]
    where = ["started = TRUE", "user_id <> ALL($1::bigint[])"]
    args: list[Any] = [owners]
    if query:
        args.append(f"%{query}%")
        where.append(f"(first_name ILIKE ${len(args)} OR username ILIKE ${len(args)} OR user_id::text LIKE ${len(args)})")
    where_sql = " AND ".join(where)
    total = int(await value(f"SELECT COUNT(*) FROM pv_users WHERE {where_sql}", *args) or 0)
    args.extend([page_size, (max(1, page) - 1) * page_size])
    rows = await fetch(
        f"SELECT * FROM pv_users WHERE {where_sql} ORDER BY join_date DESC LIMIT ${len(args)-1} OFFSET ${len(args)}",
        *args,
    )
    return rows, total


async def search_users(query: str, owner_ids: Iterable[int]) -> list[dict]:
    rows, _ = await get_user_page(1, owner_ids, page_size=10, query=query)
    return rows


async def export_rows(owner_ids: Iterable[int]) -> list[dict]:
    owners = list(owner_ids) or [0]
    return await fetch(
        """
        SELECT user_id, first_name, username,
            TO_CHAR(join_date AT TIME ZONE 'Asia/Kolkata', 'YYYY-MM-DD HH24:MI') AS join_date,
            CASE WHEN blocked THEN 'blocked' ELSE 'active' END AS status
        FROM pv_users WHERE started = TRUE AND user_id <> ALL($1::bigint[])
        ORDER BY user_id
        """,
        owners,
    )


async def recipients(owner_ids: Iterable[int]) -> list[int]:
    owners = list(owner_ids) or [0]
    rows = await fetch(
        "SELECT user_id FROM pv_users WHERE started = TRUE AND blocked = FALSE AND user_id <> ALL($1::bigint[])",
        owners,
    )
    return [int(r["user_id"]) for r in rows]


async def save_owner_screen(owner_id: int, chat_id: int, message_id: int) -> None:
    await execute(
        """
        INSERT INTO pv_owner_screens(owner_id, chat_id, message_id) VALUES ($1,$2,$3)
        ON CONFLICT (owner_id) DO UPDATE SET chat_id = EXCLUDED.chat_id,
            message_id = EXCLUDED.message_id, updated_at = NOW()
        """,
        owner_id,
        chat_id,
        message_id,
    )


async def get_owner_screen(owner_id: int) -> dict | None:
    return await fetchrow("SELECT * FROM pv_owner_screens WHERE owner_id = $1", owner_id)


async def save_user_screen(user_id: int, chat_id: int, message_id: int, kind: str = "strict_entry") -> None:
    await execute(
        """
        INSERT INTO pv_user_screens(user_id, chat_id, message_id, kind) VALUES ($1,$2,$3,$4)
        ON CONFLICT (user_id) DO UPDATE SET chat_id = EXCLUDED.chat_id,
            message_id = EXCLUDED.message_id, kind = EXCLUDED.kind, updated_at = NOW()
        """,
        user_id,
        chat_id,
        message_id,
        kind,
    )


async def get_user_screen(user_id: int) -> dict | None:
    return await fetchrow("SELECT * FROM pv_user_screens WHERE user_id = $1", user_id)


async def save_pending_request(user_id: int, channel_id: int, status: str = "pending", expires_at=None) -> None:
    await execute(
        """
        INSERT INTO pv_pending_join_requests(user_id, channel_id, status, expires_at)
        VALUES ($1,$2,$3,$4)
        ON CONFLICT (user_id, channel_id) DO UPDATE SET status = EXCLUDED.status,
            expires_at = EXCLUDED.expires_at, created_at = NOW()
        """,
        user_id,
        channel_id,
        status,
        expires_at,
    )


async def get_pending_request(user_id: int, channel_id: int) -> dict | None:
    return await fetchrow(
        "SELECT * FROM pv_pending_join_requests WHERE user_id = $1 AND channel_id = $2",
        user_id,
        channel_id,
    )


async def delete_pending_request(user_id: int, channel_id: int) -> None:
    await execute(
        "DELETE FROM pv_pending_join_requests WHERE user_id = $1 AND channel_id = $2",
        user_id,
        channel_id,
    )


async def save_user_invite(user_id: int, channel_id: int, invite_link: str, expires_at) -> dict | None:
    """At most one active invite per user/target pair."""
    return await fetchrow(
        """
        INSERT INTO pv_user_invites(user_id, channel_id, invite_link, status, expires_at)
        VALUES ($1,$2,$3,'active',$4)
        ON CONFLICT (user_id, channel_id) DO UPDATE SET
            invite_link = EXCLUDED.invite_link, status = 'active',
            expires_at = EXCLUDED.expires_at, created_at = NOW()
        WHERE pv_user_invites.status <> 'active'
           OR pv_user_invites.expires_at < NOW()
        RETURNING *
        """,
        user_id,
        channel_id,
        invite_link,
        expires_at,
    )


async def get_user_invite(user_id: int, channel_id: int) -> dict | None:
    return await fetchrow(
        "SELECT * FROM pv_user_invites WHERE user_id = $1 AND channel_id = $2",
        user_id,
        channel_id,
    )


async def set_invite_status(user_id: int, channel_id: int, status: str) -> None:
    await execute(
        "UPDATE pv_user_invites SET status = $3 WHERE user_id = $1 AND channel_id = $2",
        user_id,
        channel_id,
        status,
    )


async def record_approval_request(channel_id: int, user_id: int) -> bool:
    row = await fetchrow(
        """
        INSERT INTO pv_approval_requests(channel_id, user_id) VALUES ($1,$2)
        ON CONFLICT (channel_id, user_id) DO NOTHING
        RETURNING channel_id
        """,
        channel_id,
        user_id,
    )
    return row is not None


async def set_approval_status(channel_id: int, user_id: int, status: str,
                              attempts: int = 0, next_attempt_at=None, error: str | None = None) -> None:
    await execute(
        """
        UPDATE pv_approval_requests SET status = $3, attempts = $4,
            next_attempt_at = COALESCE($5, NOW()), last_error_code = $6, updated_at = NOW()
        WHERE channel_id = $1 AND user_id = $2
        """,
        channel_id,
        user_id,
        status,
        attempts,
        next_attempt_at,
        error,
    )


async def due_approvals(limit: int = 20) -> list[dict]:
    return await fetch(
        """
        SELECT * FROM pv_approval_requests
        WHERE status = 'pending' AND next_attempt_at <= NOW()
        ORDER BY next_attempt_at LIMIT $1
        """,
        limit,
    )


# --------------------------------------------------------------------------
# Broadcast operation and per-recipient ledger (exactly-once limitation §9).
# --------------------------------------------------------------------------

async def create_broadcast(operation_id: str, content: dict, buttons: list, recipients: Iterable[int]) -> dict:
    import json

    user_ids = list(recipients)
    async with _require_pool().acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO pv_broadcasts(operation_id, content, buttons, total)
                VALUES ($1,$2::jsonb,$3::jsonb,$4)
                ON CONFLICT (operation_id) DO NOTHING
                """,
                operation_id,
                json.dumps(content),
                json.dumps(buttons),
                len(user_ids),
            )
            if user_ids:
                await conn.executemany(
                    """
                    INSERT INTO pv_broadcast_recipients(operation_id, user_id) VALUES ($1,$2)
                    ON CONFLICT (operation_id, user_id) DO NOTHING
                    """,
                    [(operation_id, uid) for uid in user_ids],
                )
    return await get_broadcast(operation_id)


def _require_pool():
    if _pool is None:
        raise RuntimeError("Database is not initialized")
    return _pool


async def get_broadcast(operation_id: str) -> dict | None:
    return await fetchrow("SELECT * FROM pv_broadcasts WHERE operation_id = $1", operation_id)


async def active_broadcasts() -> list[dict]:
    return await fetch(
        "SELECT * FROM pv_broadcasts WHERE status IN ('pending','sending') ORDER BY created_at"
    )


async def set_broadcast_status(operation_id: str, status: str, completed: bool = False) -> None:
    await execute(
        """
        UPDATE pv_broadcasts SET status = $2,
            completed_at = CASE WHEN $3 THEN NOW() ELSE completed_at END
        WHERE operation_id = $1
        """,
        operation_id,
        status,
        completed,
    )


async def pending_recipients(operation_id: str, limit: int) -> list[dict]:
    return await fetch(
        """
        SELECT * FROM pv_broadcast_recipients
        WHERE operation_id = $1 AND status = 'pending'
        ORDER BY user_id LIMIT $2
        """,
        operation_id,
        limit,
    )


async def mark_recipient(operation_id: str, user_id: int, status: str,
                         attempts: int = 0, error: str | None = None) -> None:
    await execute(
        """
        UPDATE pv_broadcast_recipients SET status = $3, attempts = $4,
            last_error_code = $5, updated_at = NOW()
        WHERE operation_id = $1 AND user_id = $2
        """,
        operation_id,
        user_id,
        status,
        attempts,
        error,
    )


async def refresh_broadcast_counts(operation_id: str) -> dict:
    row = await fetchrow(
        """
        UPDATE pv_broadcasts SET
            sent = (SELECT COUNT(*) FROM pv_broadcast_recipients
                    WHERE operation_id = $1 AND status = 'sent'),
            failed = (SELECT COUNT(*) FROM pv_broadcast_recipients
                    WHERE operation_id = $1 AND status = 'failed'),
            blocked = (SELECT COUNT(*) FROM pv_broadcast_recipients
                    WHERE operation_id = $1 AND status = 'blocked')
        WHERE operation_id = $1 RETURNING *
        """,
        operation_id,
    )
    return dict(row or {})


async def broadcast_history(limit: int = 10) -> list[dict]:
    return await fetch("SELECT * FROM pv_broadcasts ORDER BY created_at DESC LIMIT $1", limit)


async def cleanup_broadcast(operation_id: str) -> None:
    """Remove transient progress only after a terminal, audited summary exists."""
    await execute(
        "DELETE FROM pv_broadcast_recipients WHERE operation_id = $1 AND status = 'pending'",
        operation_id,
    )
