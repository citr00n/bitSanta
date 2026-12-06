"""Configuration and long-polling entry point."""
import asyncio
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
import os
import re

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties

from .bot import background_loop, make_router
from .store import GameStore


@dataclass(frozen=True)
class Settings:
    token: str
    admin_id: int
    invite_code: str
    db_path: str
    draw_at: datetime | None

    @classmethod
    def from_env(cls):
        token = os.environ.get('BOT_TOKEN', '')
        if not token:
            raise ValueError('BOT_TOKEN')
        raw_admin = os.environ.get('ADMIN_ID', '')
        if not re.fullmatch(r'[0-9]+', raw_admin) or int(raw_admin) <= 0:
            raise ValueError('ADMIN_ID')
        invite = os.environ.get('INVITE_CODE', '')
        if not re.fullmatch(r'[A-Za-z0-9_-]{16,40}', invite):
            raise ValueError('INVITE_CODE')
        raw_draw = os.environ.get('DRAW_AT', '')
        draw = None
        if raw_draw:
            try:
                draw = datetime.fromisoformat(raw_draw)
                if draw.utcoffset() is None:
                    raise ValueError
            except ValueError:
                raise ValueError('DRAW_AT') from None
        return cls(token, int(raw_admin), invite, os.environ.get('DB_PATH', 'bitsanta.sqlite3'), draw)


async def main():
    settings = Settings.from_env()
    store = GameStore(settings.db_path)
    try:
        bot = Bot(settings.token, default=DefaultBotProperties(link_preview_is_disabled=True))
        worker = None
        try:
            me = await bot.get_me()
            dispatcher = Dispatcher()
            lock = asyncio.Lock()
            dispatcher.include_router(make_router(store, settings, me.username, lock))
            worker = asyncio.create_task(background_loop(store, settings, bot, lock))
            await dispatcher.start_polling(bot, handle_as_tasks=False, close_bot_session=False)
        finally:
            try:
                if worker is not None:
                    worker.cancel()
                    with suppress(asyncio.CancelledError):
                        await worker
            finally:
                await bot.session.close()
    finally:
        store.close()


if __name__ == '__main__':
    asyncio.run(main())
