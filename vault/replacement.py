"""Safe post replacement: alert repost and 47-hour refresh share this path.

Sequence (§5.4): DB lease → re-read latest state → send new copy with current
link → persist new message ID → CAS-commit pointer/deadline → delete old copy →
release lease.  The only working copy is never deleted before confirmation.
"""

from __future__ import annotations

import json
import logging
import uuid
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton, MessageEntity

from config import LOCK_TTL_SECONDS, OWNER_ID
import vault.db as db
from domain import (
    as_utc,
    compose_caption,
    deployment_obsolete,
    may_commit_replacement,
    next_refresh_at,
    caption_entities_with_alert,
    retry_after_seconds,
    send_attempts_exhausted,
    utcnow,
)
from vault.common import notify_owner, safe_delete, telegram_error_code

log = logging.getLogger("pv.replacement")


def _label_markup(label: str, url: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=label, url=url)]])


async def send_copy(bot, destination_chat_id: int, content: dict, caption: str,
                    invite_url: str, label: str, raw_entities=None,
                    owner_caption: str = "", alert_block: str | None = None):
    """Publish one copy while preserving the owner's original Telegram entities."""
    markup = _label_markup(label or "JOIN CHANNEL", invite_url)
    media_type = content.get("type", "text")
    file_id = content.get("file_id")
    if isinstance(raw_entities, str):
        raw_entities = json.loads(raw_entities)
    entity_data = caption_entities_with_alert(owner_caption, alert_block, raw_entities)
    entities = [MessageEntity(**item) for item in entity_data]
    if media_type == "text":
        return await bot.send_message(
            destination_chat_id, caption or content.get("text", ""),
            entities=entities or None, parse_mode=None,
            reply_markup=markup, disable_web_page_preview=True,
        )
    if media_type == "photo":
        return await bot.send_photo(
            destination_chat_id, file_id, caption=caption or None,
            caption_entities=entities or None, parse_mode=None, reply_markup=markup,
        )
    if media_type == "video":
        return await bot.send_video(
            destination_chat_id, file_id, caption=caption or None,
            caption_entities=entities or None, parse_mode=None, reply_markup=markup,
        )
    if media_type == "document":
        return await bot.send_document(
            destination_chat_id, file_id, caption=caption or None,
            caption_entities=entities or None, parse_mode=None, reply_markup=markup,
        )
    if media_type == "sticker":
        return await bot.send_sticker(destination_chat_id, file_id, reply_markup=markup)
    raise ValueError(f"Unsupported media type for tracked post: {media_type}")


async def start_replacement(bot, post_id: int, operation_type: str) -> str:
    """Return a terminal/deferred status string for the caller."""
    post = await db.get_post(post_id)
    if not post or post["status"] not in ("active", "legacy"):
        return "skipped"
    if await db.has_active_replacement(post_id):
        return "deferred"

    owner = uuid.uuid4().hex
    op = await db.create_replacement(
        owner, post_id, post["mapping_id"], operation_type,
        post["active_message_id"], post["version"], post.get("invite_link_version", 0) or 0,
    )
    lock_key = f"post:{post_id}"
    if not await db.try_lock(lock_key, owner, LOCK_TTL_SECONDS):
        await db.mark_replacement(owner, "superseded", last_error_code="LOCK_HELD")
        return "deferred"

    try:
        await db.mark_replacement(owner, "running", started_at=utcnow())
        latest = await db.get_post(post_id)
        if not latest or not may_commit_replacement(op["expected_post_version"], latest["version"]):
            await db.mark_replacement(owner, "superseded", last_error_code="VERSION_CHANGED")
            return "superseded"
        if deployment_obsolete(latest["active_message_id"], op["old_message_id"]):
            await db.mark_replacement(owner, "superseded", last_error_code="OLD_COPY_NOT_ACTIVE")
            return "superseded"

        mapping = await db.get_mapping(latest["mapping_id"])
        link = mapping.get("current_active_invite_link") if mapping else None
        if not link and mapping and not mapping.get("paused"):
            # Recover a missing active link instead of leaving this post due
            # forever (which made the scheduler retry and notify repeatedly).
            try:
                created = await bot.create_chat_invite_link(
                    chat_id=mapping["source_chat_id"],
                    name="Private Vault active",
                    creates_join_request=False,
                )
                await db.execute(
                    """
                    UPDATE pv_link_mappings
                    SET current_active_invite_link = $2, updated_at = NOW()
                    WHERE id = $1 AND current_active_invite_link IS NULL
                    """,
                    latest["mapping_id"], created.invite_link,
                )
                refreshed = await db.get_mapping(latest["mapping_id"])
                link = refreshed.get("current_active_invite_link") if refreshed else None
            except Exception as exc:
                log.warning(
                    "Could not recover invite link for mapping %s: %s",
                    latest["mapping_id"], type(exc).__name__,
                )
        if not link:
            # Do not leave next_refresh_at in the past: scheduler ticks every
            # few seconds, so a permanently broken mapping otherwise retries
            # continuously. Paused mappings are intentionally not repaired.
            await db.mark_replacement(owner, "failed", last_error_code="NO_ACTIVE_LINK")
            await db.execute(
                """
                UPDATE pv_link_posts
                SET next_refresh_at = NOW() + INTERVAL '15 minutes',
                    updated_at = NOW()
                WHERE id = $1 AND status IN ('active','legacy')
                """,
                post_id,
            )
            # Persistent mapping configuration failure: keep retrying the job,
            # but never send internal scheduler diagnostics to users or sub-owners.
            # The primary owner is notified at most once per 24 hours per mapping.
            fingerprint = f"replace|nolink|{latest['mapping_id']}"
            if OWNER_ID and await db.should_notify(fingerprint, 24 * 60 * 60):
                try:
                    await bot.send_message(
                        OWNER_ID,
                        "<b>Replacement paused</b>\\n\\n"
                        f"Mapping {latest['mapping_id']} has no active invite link. "
                        "The existing copy was kept. The bot will retry in 15 minutes; "
                        "check that it can create invite links in the Source channel.",
                        parse_mode="HTML",
                    )
                except Exception as notify_exc:
                    log.warning("Could not notify primary owner about mapping %s: %s",
                                latest["mapping_id"], type(notify_exc).__name__)
            return "failed"

        label = await db.get_text("join_button_label") or "JOIN CHANNEL"
        caption = compose_caption(latest["owner_caption"], latest.get("alert_block"))
        raw_content = latest.get("content") or {}
        content = raw_content
        # Some older rows may contain JSON encoded more than once. Decode
        # until the stored content is the expected mapping, never pass a
        # plain string into send_copy(content.get(...)).
        for _ in range(3):
            if isinstance(content, str):
                try:
                    content = json.loads(content)
                except (TypeError, ValueError):
                    break
            else:
                break
        if not isinstance(content, dict):
            raise ValueError(
                f"Invalid stored post content for Post #{post_id}: "
                f"expected object, got {type(content).__name__}"
            )
        try:
            sent = await send_copy(
                bot, latest["destination_chat_id"], content, caption, link, label,
                latest.get("entities") or [], latest.get("owner_caption") or "",
                latest.get("alert_block"),
            )
        except Exception as exc:
            attempts = int(op.get("retry_count") or 0) + 1
            code = telegram_error_code(exc)
            await db.mark_replacement(
                owner, "failed", retry_count=attempts, last_error_code=code,
            )
            if not send_attempts_exhausted(attempts):
                # Keep the old copy; the scheduler retries via due_posts.  The
                # failed operation is closed so no duplicate send can occur.
                await db.mark_replacement(owner, "superseded", retry_count=attempts, last_error_code=f"RETRY:{code}")
                await db.execute(
                    """
                    UPDATE pv_link_posts SET next_refresh_at = NOW() + ($2 * INTERVAL '1 second')
                    WHERE id = $1 AND status IN ('active','legacy')
                    """,
                    post_id, max(30, int(retry_after_seconds(exc) or 2 ** attempts)),
                )
            await notify_owner(
                bot,
                "<b>Replacement send failed</b>\n\n"
                f"Post #{post_id}: {code} ({str(exc)[:240]}). The working copy was kept and the job will retry.",
                fingerprint=f"replace|send|{post_id}|{code}",
            )
            return "failed"

        published_at = as_utc(sent.date)
        await db.mark_replacement(
            owner, "sent", new_message_id=sent.message_id,
            sent_at=published_at, retry_count=int(op.get("retry_count") or 0),
        )
        result = await db.execute(
            """
            UPDATE pv_link_posts
            SET active_message_id = $3, version = version + 1, status = 'active',
                published_at = $4, next_refresh_at = $5, updated_at = NOW()
            WHERE id = $1 AND version = $2
            """,
            post_id, op["expected_post_version"], sent.message_id,
            published_at, next_refresh_at(published_at),
        )
        if "UPDATE 1" not in result:
            await db.mark_replacement(owner, "superseded", last_error_code="COMMIT_CAS_FAILED")
            with __import__("contextlib").suppress(Exception):
                await safe_delete(bot, latest["destination_chat_id"], sent.message_id)
            return "superseded"

        await db.mark_replacement(owner, "committed", committed_at=utcnow())
        # A normal safety refresh or manual replacement invalidates stale
        # alert work. An ALERT_REPOST must leave its own claimed job alive.
        if operation_type != "ALERT_REPOST":
            await db.supersede_alert_jobs(post_id)

        deleted = await safe_delete(bot, latest["destination_chat_id"], op["old_message_id"])
        if not deleted:
            await db.execute(
                """
                UPDATE pv_link_posts SET status = 'legacy', updated_at = NOW()
                WHERE id = $1 AND status = 'active'
                """,
                post_id,
            )
            await notify_owner(
                bot,
                "<b>Old copy kept as legacy</b>\n\n"
                f"Post #{post_id}: Telegram refused deletion (48-hour limit or inaccessible). "
                "Its button is still updated on rotation.",
                fingerprint=f"legacy|{post_id}|{op['old_message_id']}",
            )
        await db.mark_replacement(owner, "done")
        return "done"
    except Exception as exc:
        log.exception("Replacement %s crashed", owner)
        code = telegram_error_code(exc)
        await db.mark_replacement(owner, "failed", last_error_code=code)
        await notify_owner(
            bot,
            f"<b>Replacement error</b>\n\nPost #{post_id}: {code}. Existing copy was kept.",
            fingerprint=f"replace|error|{post_id}|{code}",
        )
        return "failed"
    finally:
        await db.release_lock(lock_key, owner)


async def reconcile_after_restart(bot) -> None:
    """Resolve operations interrupted between Telegram send and DB commit."""
    for op in await db.unfinished_replacements():
        post = await db.get_post(op["post_id"])
        if not post:
            await db.mark_replacement(op["operation_id"], "superseded", last_error_code="POST_GONE")
            continue
        if op["status"] in ("sent", "committed") and op.get("new_message_id"):
            # Telegram accepted a send; the DB pointer may be older.  Re-read
            # state and only commit if this operation still owns the active copy.
            if may_commit_replacement(op["expected_post_version"], post["version"]) and \
                    post["active_message_id"] == op["old_message_id"]:
                published_at = as_utc(op.get("sent_at") or utcnow())
                await db.execute(
                    """
                    UPDATE pv_link_posts SET active_message_id = $3, version = version + 1,
                        published_at = $4, next_refresh_at = $5, updated_at = NOW()
                    WHERE id = $1 AND version = $2
                    """,
                    op["post_id"], op["expected_post_version"], op["new_message_id"],
                    published_at, next_refresh_at(published_at),
                )
                await db.mark_replacement(op["operation_id"], "done", committed_at=utcnow())
            else:
                await db.mark_replacement(op["operation_id"], "superseded", last_error_code="RECONCILE_VERSION")
        elif op["status"] in ("pending", "running"):
            # No send confirmed: safe to retry through the normal path.
            await db.mark_replacement(op["operation_id"], "failed", last_error_code="RESTART_RETRY")
