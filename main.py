"""Private - Vault v2.2 entry point: webhook service, health check and workers."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress

from aiohttp import web
from aiogram import Bot, Dispatcher
from aiogram.types import ErrorEvent
from aiogram.webhook.aiohttp_server import SimpleRequestHandler

import config
import vault.db as db
from vault import (
    alert,
    broadcast,
    channel_setup,
    clear_data,
    link_rotate,
    owner,
    request_approval,
    scheduler,
    statistics,
    strict_entry,
)
from vault.common import notify_owner

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("pv")


def validate_config() -> None:
    if not config.BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is missing in the environment")
    if not config.OWNER_ID:
        raise RuntimeError("OWNER_ID must be a numeric Telegram user ID")
    if not config.DATABASE_URL:
        raise RuntimeError("DATABASE_URL is missing in the environment")
    if config.WEBHOOK_BASE_URL and not config.WEBHOOK_SECRET:
        raise RuntimeError("WEBHOOK_SECRET is required for webhook mode")


# A valid-shaped placeholder keeps modules importable for tests and migration
# tooling; real startup validates the environment before any Telegram call.
bot = Bot(config.BOT_TOKEN or "0:import_only")
dp = Dispatcher()


@dp.errors()
async def error_handler(event: ErrorEvent) -> None:
    """Users only ever see a neutral retry line; details go to owners."""
    log.exception("Unhandled update error", exc_info=event.exception)
    exc = event.exception
    update = event.update
    try:
        if update.callback_query:
            with suppress(Exception):
                await update.callback_query.answer("Something went wrong. Please try again.")
        elif update.message:
            with suppress(Exception):
                await update.message.answer("Please try again in a moment.")
        await notify_owner(
            bot,
            f"<b>Unhandled error</b>\n\n{type(exc).__name__}: {str(exc)[:300]}",
            fingerprint=f"error|{type(exc).__name__}|{str(exc)[:80]}",
        )
    except Exception:
        log.exception("Error handler itself failed")


# Order matters: owner router handles owner /start first; the Strict Entry
# user router only accepts non-owner users.
dp.include_router(owner.router)
dp.include_router(clear_data.router)
dp.include_router(channel_setup.router)
dp.include_router(link_rotate.router)
dp.include_router(strict_entry.setup_router)
dp.include_router(request_approval.setup_router)
dp.include_router(statistics.router)
dp.include_router(broadcast.router)
dp.include_router(alert.router)
dp.include_router(strict_entry.user_router)


async def health(request: web.Request) -> web.Response:
    """Liveness for Render; due jobs are recovered from the DB on startup."""
    return web.json_response({"status": "ok", "service": "private-vault", "version": "2.2"})


async def create_app() -> web.AppRunner:
    app = web.Application()
    app.router.add_get("/", health)
    app.router.add_get("/health", health)
    if config.WEBHOOK_BASE_URL:
        SimpleRequestHandler(
            dispatcher=dp, bot=bot, secret_token=config.WEBHOOK_SECRET
        ).register(app, path=config.WEBHOOK_PATH)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", config.PORT)
    await site.start()
    return runner


async def main() -> None:
    validate_config()
    await db.init()
    channel_setup.set_bot(bot)
    jobs = await scheduler.start_scheduler(bot)
    runner = await create_app()
    try:
        if config.WEBHOOK_BASE_URL:
            await bot.set_webhook(
                url=config.webhook_url(),
                secret_token=config.WEBHOOK_SECRET,
                allowed_updates=dp.resolve_used_update_types(),
                drop_pending_updates=True,
            )
            log.info("Private - Vault started in webhook mode")
            await asyncio.Event().wait()
        else:
            log.info("WEBHOOK_BASE_URL not set: using long polling (local development)")
            await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        with suppress(Exception):
            if config.WEBHOOK_BASE_URL:
                await bot.delete_webhook()
        await jobs.shutdown()
        await runner.cleanup()
        await db.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
