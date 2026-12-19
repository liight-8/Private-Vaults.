"""Owner-only three-stage operational reset. Registered users are preserved."""

from __future__ import annotations

import logging
from contextlib import suppress

from aiogram import Router, F
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.types import CallbackQuery, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder

import vault.db as db
from config import TEXT_KEYS
from vault.common import answer, is_owner

log = logging.getLogger("pv.clear")
router = Router()
router.message.filter(lambda message: bool(message.from_user and is_owner(message.from_user.id)))
router.callback_query.filter(lambda callback: is_owner(callback.from_user.id))

CONFIRM_TEXT = (
    "<b>Clear Data — permanent reset</b>\n\n"
    "This removes configured channels, mappings, posts, invite links, requests, "
    "screens, schedules, broadcasts and custom settings. Registered users and "
    "their statistics will remain. The bot will also leave every channel/group "
    "recorded in its database. This cannot be undone."
)


def _keyboard(stage: int):
    builder = InlineKeyboardBuilder()
    labels = {
        0: ("⚠️ Clear Data", "pv:clear:step:1"),
        1: ("Confirm 1/3", "pv:clear:step:2"),
        2: ("Confirm 2/3", "pv:clear:step:3"),
        3: ("🚨 FINAL CLEAR", "pv:clear:execute"),
    }
    label, data = labels[stage]
    builder.button(text=label, callback_data=data)
    builder.button(text="Cancel", callback_data="pv:clear:cancel")
    builder.adjust(1, 1)
    return builder.as_markup()


@router.message(Command("clear", ignore_case=True))
async def clear_command(message: Message, state: FSMContext):
    await state.clear()
    await message.answer(
        "Owner-only maintenance command. Continue only if you intend to reset the bot.",
        reply_markup=_keyboard(0),
    )


@router.callback_query(F.data == "pv:clear:cancel")
async def clear_cancel(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    with suppress(Exception):
        await callback.message.edit_text("Clear Data cancelled.")
    await answer(callback, "Cancelled")


@router.callback_query(F.data.startswith("pv:clear:step:"))
async def clear_step(callback: CallbackQuery, state: FSMContext):
    stage = int(callback.data.rsplit(":", 1)[1])
    if stage not in (1, 2, 3):
        await answer(callback, "Invalid confirmation.", alert=True)
        return
    expected = await state.get_data()
    previous = int(expected.get("clear_stage", 0))
    if stage != previous + 1:
        await answer(callback, "Start again with /Clear.", alert=True)
        return
    await state.update_data(clear_stage=stage)
    messages = {
        1: "<b>Confirmation 1/3</b>\n\nAll configured feature data will be removed.",
        2: "<b>Confirmation 2/3</b>\n\nTracked posts and bot-created invite links will be deleted/revoked where Telegram permits.",
        3: "<b>Confirmation 3/3</b>\n\nLast chance. Press FINAL CLEAR to execute the reset.",
    }
    await callback.message.edit_text(messages[stage], parse_mode="HTML", reply_markup=_keyboard(stage))
    await answer(callback)


@router.callback_query(F.data == "pv:clear:execute")
async def clear_execute(callback: CallbackQuery, state: FSMContext, bot):
    data = await state.get_data()
    if int(data.get("clear_stage", 0)) != 3:
        await answer(callback, "Complete all three confirmations first.", alert=True)
        return

    # Capture Telegram resources before clearing the operational tables.
    channels = await db.fetch("SELECT chat_id FROM pv_channels")
    mappings = await db.fetch(
        "SELECT source_chat_id, current_active_invite_link, pending_new_link FROM pv_link_mappings"
    )
    user_invites = await db.fetch(
        "SELECT channel_id, invite_link FROM pv_user_invites WHERE status = 'active'"
    )
    posts = await db.fetch(
        "SELECT destination_chat_id, active_message_id FROM pv_link_posts"
    )

    invite_pairs = set()
    for row in mappings:
        for link in (row.get("current_active_invite_link"), row.get("pending_new_link")):
            if link:
                invite_pairs.add((int(row["source_chat_id"]), link))
    for row in user_invites:
        if row.get("invite_link"):
            invite_pairs.add((int(row["channel_id"]), row["invite_link"]))

    deleted_posts = 0
    for row in posts:
        try:
            await bot.delete_message(
                chat_id=int(row["destination_chat_id"]),
                message_id=int(row["active_message_id"]),
            )
            deleted_posts += 1
        except Exception as exc:
            log.info("Clear reset: post deletion skipped: %s", exc)

    revoked_links = 0
    for chat_id, invite_link in invite_pairs:
        try:
            await bot.revoke_chat_invite_link(chat_id=chat_id, invite_link=invite_link)
            revoked_links += 1
        except Exception as exc:
            log.info("Clear reset: invite revoke skipped for %s: %s", chat_id, exc)

    # One atomic TRUNCATE clears every operational table and resets all sequences.
    await db.execute("""
        TRUNCATE TABLE
            pv_broadcast_recipients,
            pv_broadcasts,
            pv_replacement_operations,
            pv_alert_jobs,
            pv_link_posts,
            pv_link_mappings,
            pv_approval_requests,
            pv_pending_join_requests,
            pv_user_invites,
            pv_user_screens,
            pv_owner_screens,
            pv_feature_channels,
            pv_channels,
            pv_locks,
            pv_error_dedup,
            pv_texts
        RESTART IDENTITY CASCADE
    """)
    for key, default in TEXT_KEYS.items():
        await db.execute(
            "INSERT INTO pv_texts(key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
            key, default,
        )

    left_chats = 0
    for row in channels:
        try:
            await bot.leave_chat(chat_id=int(row["chat_id"]))
            left_chats += 1
        except Exception as exc:
            log.info("Clear reset: leave chat skipped for %s: %s", row["chat_id"], exc)

    await state.clear()
    with suppress(Exception):
        await callback.message.edit_text(
            "<b>Clear Data completed.</b>\n\n"
            "Registered users/statistics preserved. Operational data and custom settings reset.\n"
            f"Posts deleted: {deleted_posts}\n"
            f"Invite links revoked: {revoked_links}\n"
            f"Known chats left: {left_chats}\n\n"
            "The bot is ready for fresh setup. Some Telegram actions may be skipped if permissions were missing.",
            parse_mode="HTML",
        )
    await answer(callback, "Reset completed")
