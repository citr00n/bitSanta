import asyncio
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from aiogram import Bot, Dispatcher
from aiogram.client.session.base import BaseSession
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import AnswerCallbackQuery, EditMessageText, GetChat, GetFile, SendDocument, SendMessage, SendPhoto
from aiogram.types import Update, Message, Chat, User, CallbackQuery, Contact, Document, File, MessageOriginHiddenUser, PhotoSize

from bitsanta.bot import ANONYMITY_REMINDER, make_router, GIFT_BUDGET, process_cycle
from bitsanta.__main__ import Settings
from bitsanta.store import GameStore


class Session(BaseSession):
    def __init__(self):
        super().__init__()
        self.sent = []
        self.fail_target = None
        self.usernames = {}
        self.fail_get_chat = False
        self.messages = {}
        self.latest = {}
        self.last_message_id = None
        self.missing_edits = set()
        self.unchanged_edits = set()
        self.files = {}

    async def close(self):
        pass

    async def make_request(self, bot, method, timeout=None):
        self.sent.append(method)
        if isinstance(method, AnswerCallbackQuery):
            return True
        if isinstance(method, GetChat):
            if self.fail_get_chat:
                raise TelegramNetworkError(method=method, message='offline')
            return Chat(id=method.chat_id, type='private', username=self.usernames.get(method.chat_id))
        if isinstance(method, GetFile):
            if method.file_id not in self.files:
                raise TelegramBadRequest(method=method, message='file not found')
            return File(file_id=method.file_id, file_unique_id=method.file_id, file_path=method.file_id,
                        file_size=len(self.files[method.file_id]))
        if isinstance(method, EditMessageText):
            key = (method.chat_id, method.message_id)
            if key in self.missing_edits or key not in self.messages:
                raise TelegramBadRequest(method=method, message='message to edit not found')
            if key in self.unchanged_edits:
                raise TelegramBadRequest(method=method, message='message is not modified')
            msg = Message(message_id=method.message_id, date=datetime.now(timezone.utc),
                          chat=Chat(id=method.chat_id, type='private'), text=method.text,
                          reply_markup=method.reply_markup)
            self.messages[key] = msg
            self.latest[method.chat_id] = method.message_id
            self.last_message_id = method.message_id
            return msg
        if isinstance(method, (SendMessage, SendPhoto, SendDocument)) and method.chat_id == self.fail_target:
            raise TelegramNetworkError(method=method, message='offline')
        if isinstance(method, SendMessage):
            msg = Message(message_id=len(self.sent), date=datetime.now(timezone.utc),
                          chat=Chat(id=method.chat_id, type='private'), text=method.text,
                          reply_markup=method.reply_markup)
            self.messages[(method.chat_id, msg.message_id)] = msg
            self.latest[method.chat_id] = msg.message_id
            self.last_message_id = msg.message_id
            return msg
        if isinstance(method, SendDocument):
            document = Document(file_id='sent', file_unique_id='sent')
            msg = Message(message_id=len(self.sent), date=datetime.now(timezone.utc),
                          chat=Chat(id=method.chat_id, type='private'), document=document)
            self.last_message_id = msg.message_id
            return msg
        if isinstance(method, SendPhoto):
            photo = PhotoSize(file_id=str(method.photo), file_unique_id='test', width=1, height=1)
            msg = Message(message_id=len(self.sent), date=datetime.now(timezone.utc),
                          chat=Chat(id=method.chat_id, type='private'), photo=[photo],
                          reply_markup=method.reply_markup)
            self.messages[(method.chat_id, msg.message_id)] = msg
            self.last_message_id = msg.message_id
            return msg
        raise AssertionError(type(method))

    async def stream_content(self, url, *args, **kwargs):
        yield self.files[str(url).rsplit('/', 1)[-1]]


class RegistrationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = GameStore(':memory:')
        self.session = Session()
        self.bot = Bot('123456:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghi', session=self.session)
        self.dp = Dispatcher()
        self.dp.include_router(make_router(self.store, SimpleNamespace(admin_id=1, invite_code='abcdefghijklmnop'), 'test_bot'))
        self.n = 0

    async def asyncTearDown(self):
        self.store.close()
        await self.bot.session.close()

    async def send(self, text, username='alice', user_id=10, **extra):
        self.n += 1
        self.session.usernames[user_id] = username
        user = User(id=user_id, is_bot=False, first_name='A', username=username)
        msg = Message(message_id=self.n, date=datetime.now(timezone.utc), chat=Chat(id=user_id, type='private'), from_user=user, text=text, **extra)
        await self.dp.feed_update(self.bot, Update(update_id=self.n, message=msg))

    async def click(self, data, username='alice', message_id=None, user_id=10):
        self.n += 1
        user = User(id=user_id, is_bot=False, first_name='A', username=username)
        target = message_id or self.session.latest.get(user_id, len(self.session.sent))
        existing = self.session.messages.get((user_id, target))
        if existing and existing.reply_markup and '|' not in data:
            for row in existing.reply_markup.inline_keyboard:
                for button in row:
                    if button.callback_data and button.callback_data.startswith(data + '|'):
                        data = button.callback_data
        msg = Message(message_id=target, date=datetime.now(timezone.utc), chat=Chat(id=user_id, type='private'), text='screen')
        query = CallbackQuery(id=str(self.n), from_user=user, chat_instance='x', message=msg, data=data)
        await self.dp.feed_update(self.bot, Update(update_id=self.n, callback_query=query))

    async def test_draw_backup_is_sent_to_admin_and_retried_without_blocking_players(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11):
            self.store.save_profile(user, f'user{user}', 'original', '')
        await self.send('/admin', user_id=1)
        await self.click('1:admin:draw', user_id=1)
        await self.click('1:admin:draw:confirm', user_id=1)
        self.assertIn('Жеребьёвка проведена', self.session.sent[-1].text)
        snapshot = self.store.db.execute('SELECT data FROM draw_backups').fetchone()[0]
        self.assertTrue(self.store.update_player(10, 'wishes', 'updated', 1))
        self.session.fail_target = 1
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None, admin_id=1), self.bot,
                            asyncio.Lock(), now + timedelta(seconds=1))
        attempts = self.session.sent[before:]
        self.assertEqual(len([m for m in attempts if isinstance(m, SendDocument)]), 1)
        self.assertEqual({m.chat_id for m in attempts if isinstance(m, SendMessage)}, {10, 11})
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM draw_backups').fetchone()[0], 1)
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None, admin_id=1), self.bot,
                            asyncio.Lock(), now + timedelta(seconds=32))
        docs = [m for m in self.session.sent[before:] if isinstance(m, SendDocument)]
        self.assertEqual(len(docs), 1)
        self.assertEqual(docs[0].chat_id, 1)
        self.assertEqual(docs[0].document.data, snapshot)
        self.assertEqual(self.store.inspect_backup(snapshot)['participants'], 2)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM draw_backups').fetchone()[0], 0)

    async def test_scheduled_draw_sends_snapshot_to_admin(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11):
            self.store.save_profile(user, f'user{user}', '', '')
        await process_cycle(self.store, SimpleNamespace(draw_at=now, admin_id=1), self.bot, asyncio.Lock(), now)
        docs = [m for m in self.session.sent if isinstance(m, SendDocument)]
        self.assertEqual(len(docs), 1)
        self.assertEqual(docs[0].chat_id, 1)
        self.assertEqual(self.store.inspect_backup(docs[0].document.data)['drawn_at'], now.isoformat())
        await process_cycle(self.store, SimpleNamespace(draw_at=now, admin_id=1), self.bot,
                            asyncio.Lock(), now + timedelta(seconds=5))
        self.assertEqual(len([m for m in self.session.sent if isinstance(m, SendDocument)]), 1)

    async def test_admin_export_import_confirmation_and_access_control(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11):
            self.store.save_profile(user, f'user{user}', 'original', '')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        self.assertEqual(self.store.draw(now), 'ok')
        await self.send('/admin', user_id=1)
        self.assertIn('💾 Экспорт игры', str(self.session.sent[-1].reply_markup))
        await self.click('1:admin:backup:export', user_id=1)
        exported = next(m.document.data for m in reversed(self.session.sent) if isinstance(m, SendDocument))
        self.assertTrue(self.store.update_player(10, 'wishes', 'later', 1))
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (8)')
        self.store.db.commit()
        self.session.files['backup'] = exported
        doc = Document(file_id='backup', file_unique_id='backup', file_name='backup.json', file_size=len(exported))
        for outsider in (9, 20):
            before = len(self.session.sent)
            await self.click('1:admin:backup:export', user_id=outsider)
            await self.click('1:admin:backup:import', user_id=outsider)
            await self.send(None, user_id=outsider, document=doc)
            await self.click('1:admin:backup:confirm', user_id=outsider)
            self.assertFalse(any(isinstance(m, (SendMessage, EditMessageText, SendDocument))
                                 for m in self.session.sent[before:]))
        await self.click('1:admin:backup:import', user_id=1)
        self.assertIn('права модераторов', self.session.sent[-1].text)
        self.session.files['bad'] = b'not-json'
        await self.send(None, user_id=1,
                        document=Document(file_id='bad', file_unique_id='bad', file_size=8))
        self.assertIn('повреждена', self.session.sent[-1].text)
        await self.send(None, user_id=1, document=doc)
        self.assertIn('участников 2', self.session.sent[-1].text)
        self.assertEqual(self.store.participant(10)['wishes'], 'later')
        screen_id = self.session.last_message_id
        stale = next(b.callback_data for row in self.session.messages[(1, screen_id)].reply_markup.inline_keyboard
                     for b in row if b.callback_data.startswith('1:admin:backup:confirm|'))
        await self.click('1:admin:menu', user_id=1)
        await self.click(stale, user_id=1, message_id=screen_id)
        self.assertEqual(self.store.participant(10)['wishes'], 'later')
        await self.click('1:admin:backup:import', user_id=1)
        await self.send(None, user_id=1, document=doc)
        await self.click(stale, user_id=1, message_id=screen_id)
        self.assertEqual(self.store.participant(10)['wishes'], 'later')
        await self.click('1:admin:backup:confirm', user_id=1)
        self.assertIn('Игра восстановлена', self.session.sent[-1].text)
        self.assertNotEqual(self.store.game()['round_id'], 1)
        self.assertEqual(self.store.participant(10)['wishes'], 'original')
        self.assertEqual([r[0] for r in self.store.db.execute('SELECT user_id FROM moderators')], [9])
        await self.click('1:admin:backup:confirm', user_id=1)
        self.assertIn('прошлой игре', self.session.sent[-1].text)

    async def test_import_rejects_oversized_download_without_changing_game(self):
        self.store.save_profile(10, 'user10', '', '')
        await self.click('1:admin:backup:import', user_id=1)
        with patch('bitsanta.bot.BACKUP_MAX_BYTES', 8):
            await self.send(None, user_id=1,
                            document=Document(file_id='large', file_unique_id='large', file_size=9))
            self.assertIn('не более', self.session.sent[-1].text)
            self.session.files['large'] = b'x' * 9
            await self.send(None, user_id=1, document=Document(file_id='large', file_unique_id='large'))
            self.assertIn('Не удалось загрузить', self.session.sent[-1].text)
        self.assertEqual(self.store.participant(10)['username'], 'user10')

    async def test_admin_search_players_by_username_and_id(self):
        self.store.save_profile(10, 'Same_Name', 'книга', '')
        self.store.save_profile(11, 'same_name', '', '')
        self.store.save_profile(12, 'unique_name', '', '')
        self.store.save_profile(2**63 - 1, 'largest_id', '', '')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        await self.send('/admin', user_id=1)
        await self.click('1:admin:players:0', user_id=1)
        self.assertIn('🔎 Поиск участника', str(self.session.sent[-1].reply_markup))
        await self.click('1:admin:players:search', user_id=1)
        await self.send('@SAME_NAME', user_id=1)
        self.assertIn('Найдено несколько', self.session.sent[-1].text)
        buttons = [(b.text, b.callback_data) for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn(('@Same_Name — ID 10', '1:admin:player:view:a:0'), buttons)
        self.assertIn(('@same_name — ID 11', '1:admin:player:view:b:0'), buttons)
        await self.click('1:admin:player:view:b:0', user_id=1)
        self.assertIn('Ник: @same_name', self.session.sent[-1].text)
        await self.click('1:admin:players:search', user_id=1)
        await self.send('unknown', user_id=1)
        self.assertIn('не найден', self.session.sent[-1].text)
        await self.send('9' * 100, user_id=1)
        self.assertIn('не найден', self.session.sent[-1].text)
        await self.send('UNIQUE_NAME', user_id=1)
        self.assertIn('ID: 12', self.session.sent[-1].text)
        await self.click('1:admin:players:search', user_id=1)
        await self.send(str(2**63 - 1), user_id=1)
        self.assertIn('Ник: @largest_id', self.session.sent[-1].text)
        await self.click('1:admin:players:search', user_id=1)
        await self.click('1:menu', user_id=1)
        before = len(self.session.sent)
        await self.send('10', user_id=1)
        self.assertEqual(len(self.session.sent), before)
        for outsider in (9, 20):
            await self.send('/menu', user_id=outsider)
            before = len(self.session.sent)
            await self.click('1:admin:players:search', user_id=outsider)
            await self.send('10', user_id=outsider)
            await self.click('1:admin:player:view:a:0', user_id=outsider)
            self.assertFalse(any(isinstance(m, (SendMessage, EditMessageText)) for m in self.session.sent[before:]))

    async def test_only_admin_sees_current_santa_and_recipient(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12):
            self.store.save_profile(user, f'user{user}', '', '')
        await self.click('1:admin:player:view:a:0', user_id=1)
        self.assertIn('Санта: Не назначен', self.session.sent[-1].text)
        self.assertIn('Получатель: Не назначен', self.session.sent[-1].text)
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(10, 11), (11, 12), (12, 10)])
        self.store.db.commit()
        await self.click('1:admin:player:view:a:0', user_id=1)
        self.assertIn('Санта: @user12 (ID: 12)', self.session.sent[-1].text)
        self.assertIn('Получатель: @user11 (ID: 11)', self.session.sent[-1].text)
        await self.send('/menu', user_id=10)
        self.assertNotIn('@user12', self.session.sent[-1].text)
        before = len(self.session.sent)
        await self.click('1:admin:player:view:a:0', user_id=10)
        self.assertFalse(any(isinstance(m, (SendMessage, EditMessageText)) for m in self.session.sent[before:]))
        self.store.db.execute('UPDATE assignments SET received_at=? WHERE santa_id=12', (now.isoformat(),))
        self.store.db.commit()
        self.assertTrue(self.store.exclude(12, 'rules', 1, now))
        await self.click('1:admin:player:view:a:0', user_id=1)
        self.assertIn('Санта: @user12 (ID: 12) — исключён', self.session.sent[-1].text)
        self.assertIn('Получатель: @user11 (ID: 11)', self.session.sent[-1].text)
        await self.click('1:admin:player:view:b:0', user_id=1)
        self.assertIn('Получатель: Не назначен', self.session.sent[-1].text)
        self.assertTrue(self.store.finish(1, now))
        await self.click('1:admin:player:view:a:0', user_id=1)
        self.assertIn('Санта: @user12 (ID: 12) — исключён', self.session.sent[-1].text)

    async def test_player_views_own_profile_until_game_ends(self):
        self.store.save_profile(10, 'user10', 'книга\nнастольная игра', 'сладости')
        self.store.save_profile(11, 'user11', '', '')
        await self.send('/menu', user_id=10)
        self.assertIn('📋 Моя анкета', str(self.session.sent[-1].reply_markup))
        await self.click('1:reg:view', user_id=10)
        for expected in ('Ник: @user10', 'Вишлист: книга\nнастольная игра', 'Банлист: сладости'):
            self.assertIn(expected, self.session.sent[-1].text)
        self.assertIn('1:reg:edit', str(self.session.sent[-1].reply_markup))
        await self.click('1:reg:edit', user_id=10)
        await self.send('новое желание', user_id=10)
        await self.click('1:reg:skip:exclusions', user_id=10)
        await self.click('1:reg:view', user_id=10)
        self.assertIn('Вишлист: новое желание', self.session.sent[-1].text)
        self.assertIn('Банлист: Не указан', self.session.sent[-1].text)
        await self.click('1:reg:view', user_id=11)
        self.assertIn('Ник: @user11', self.session.sent[-1].text)
        self.assertNotIn('новое желание', self.session.sent[-1].text)
        self.assertIn('Вишлист: Не указан', self.session.sent[-1].text)
        await self.send('/menu', user_id=12)
        self.assertNotIn('📋 Моя анкета', str(self.session.sent[-1].reply_markup))
        await self.click('1:reg:view', user_id=12)
        self.assertIn('Анкета доступна', self.session.sent[-1].text)
        self.assertNotIn('новое желание', self.session.sent[-1].text)
        self.store.db.execute("UPDATE participants SET blocked_at='blocked' WHERE user_id=11")
        self.store.db.commit()
        await self.click('1:reg:view', user_id=11)
        self.assertIn('Анкета доступна', self.session.sent[-1].text)
        self.assertTrue(self.store.withdraw(10, 1, datetime.now(timezone.utc)))
        await self.click('1:reg:view', user_id=10)
        self.assertIn('Анкета доступна', self.session.sent[-1].text)
        self.assertTrue(self.store.save_profile(10, 'user10', 'новое', ''))
        self.store.db.execute("UPDATE game SET drawn_at='2026-01-01T00:00:00+00:00'")
        self.store.db.commit()
        await self.send('/menu', user_id=10)
        self.assertIn('📋 Моя анкета', str(self.session.sent[-1].reply_markup))
        await self.click('1:reg:view', user_id=10)
        self.assertIn('Вишлист: новое', self.session.sent[-1].text)
        self.store.db.execute("UPDATE game SET ended_at='2026-01-02T00:00:00+00:00'")
        self.store.db.commit()
        await self.click('1:reg:view', user_id=10)
        self.assertIn('Анкета доступна', self.session.sent[-1].text)

    async def test_redraw_preview_is_bounded_and_marked_players_are_visible(self):
        now = datetime.now(timezone.utc)
        for uid in (10, 11):
            self.store.save_profile(uid, f'user{uid}', '', '')
        self.store.draw(now)
        for uid in range(100, 140):
            self.assertEqual(self.store.add_unassigned_player(uid, 'a' * 24 + str(uid), 1, now), 'ok')
        await self.click('1:admin:redraw', user_id=1)
        self.assertIn('Отмечены (40)', self.session.sent[-1].text)
        self.assertIn('ещё 15', self.session.sent[-1].text)
        self.assertLess(len(self.session.sent[-1].text.encode('utf-16-le')) // 2, 4096)
        await self.click('1:admin:players:0', user_id=1)
        buttons = [button.text for row in self.session.sent[-1].reply_markup.inline_keyboard for button in row]
        self.assertTrue(any(label.startswith('🎲 @') for label in buttons))

    async def test_late_players_redraw_without_changing_existing_pairs(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(now)
        original = [tuple(row) for row in self.store.db.execute(
            'SELECT id,santa_id,recipient_id FROM assignments ORDER BY id')]
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.commit()
        self.session.usernames.update({20: 'late20', 21: 'late21'})
        for new_id in (20, 21):
            await self.click('1:admin:late', user_id=1)
            self.assertIn('согласиться', self.session.sent[-1].text)
            await self.send(str(new_id), user_id=1)
            self.assertIn('без Санты и получателя', self.session.sent[-1].text)
            await self.click('1:admin:late:confirm', user_id=1)
            self.assertIn('сохранены', self.session.sent[-1].text)
        self.assertEqual(self.store.redraw_snapshot()['candidates'], (20, 21))
        self.assertEqual(self.store.db.execute(
            'SELECT COUNT(*) FROM assignments WHERE santa_id IN (20,21) OR recipient_id IN (20,21)').fetchone()[0], 0)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc))
        notices = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        for uid in (20, 21):
            self.assertTrue(any(m.chat_id == uid and 'Тебя добавили' in m.text for m in notices))
        await self.click('1:admin:redraw', user_id=1)
        self.assertIn('неотмеченных', self.session.sent[-1].text)
        await self.click('1:admin:redraw:confirm', user_id=1)
        self.assertIn('завершена', self.session.sent[-1].text)
        self.assertEqual(original, [tuple(row) for row in self.store.db.execute(
            'SELECT id,santa_id,recipient_id FROM assignments WHERE santa_id IN (10,11,12) ORDER BY id')])
        self.assertEqual({tuple(row) for row in self.store.db.execute(
            'SELECT santa_id,recipient_id FROM assignments WHERE santa_id IN (20,21)')}, {(20, 21), (21, 20)})
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc))
        notices = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        for uid, other in ((20, 21), (21, 20)):
            self.assertTrue(any(m.chat_id == uid and f'@late{other}' in m.text for m in notices))
            incoming = [m for m in notices if m.chat_id == uid and 'Твой Тайный Санта изменился' in m.text]
            self.assertTrue(incoming)
            self.assertNotIn(f'@late{other}', incoming[0].text)

    async def test_marked_redraw_fills_single_unmarked_hole_and_keeps_santa_anonymous(self):
        now = datetime.now(timezone.utc)
        for uid in (10, 11, 12):
            self.store.save_profile(uid, f'user{uid}', '', '')
        self.store.draw(now)
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.execute('DELETE FROM assignments')
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(10, 11), (11, 12), (12, 10)])
        self.store.db.commit()
        for uid in (10, 11):
            await self.click(f'1:admin:player:view:{uid:x}:0', user_id=1)
            await self.click('1:admin:player:reset', user_id=1)
            self.assertIn('Подтверждённые', self.session.sent[-1].text)
            await self.click('1:admin:player:reset:confirm', user_id=1)
            self.assertIn('отмечен', self.session.sent[-1].text)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc))
        notices = [m for m in self.session.sent[before:] if isinstance(m, SendMessage) and m.chat_id in (10, 11)]
        for m in notices:
            self.assertNotIn('@user10', m.text)
            self.assertNotIn('@user11', m.text)
            self.assertNotIn('@user12', m.text)
        await self.click('1:admin:redraw', user_id=1)
        self.assertIn('неотмеченного участника отсутствуют обе роли', self.session.sent[-1].text)
        await self.click('1:admin:redraw:confirm', user_id=1)
        self.assertIn('завершена', self.session.sent[-1].text)
        rows = self.store.db.execute('SELECT santa_id,recipient_id FROM assignments').fetchall()
        self.assertEqual({r['santa_id'] for r in rows}, {10, 11, 12})
        self.assertEqual({r['recipient_id'] for r in rows}, {10, 11, 12})
        self.assertTrue(all(r['santa_id'] != r['recipient_id'] for r in rows))
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc))
        notices = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)
                   and 'Твой Тайный Санта изменился' in m.text]
        for notice in notices:
            santa = next(r['santa_id'] for r in rows if r['recipient_id'] == notice.chat_id)
            self.assertNotIn(f'@user{santa}', notice.text)
        self.assertEqual({m.chat_id for m in notices}, {10, 11, 12})

    async def test_reset_redraw_guards_confirmed_gifts_and_stale_previews(self):
        now = datetime.now(timezone.utc)
        for uid in (10, 11, 12):
            self.store.save_profile(uid, f'user{uid}', '', '')
        self.store.draw(now)
        await self.click('1:admin:redraw', user_id=1)
        self.assertIn('минимум двух', self.session.sent[-1].text)
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:player:reset', user_id=1)
        screen = self.session.last_message_id
        callback = next(b.callback_data for row in self.session.messages[(1, screen)].reply_markup.inline_keyboard
                        for b in row if b.callback_data.startswith('1:admin:player:reset:confirm|'))
        self.store.db.execute('UPDATE assignments SET revision=revision+1 WHERE santa_id=10')
        self.store.db.commit()
        await self.click(callback, user_id=1, message_id=screen)
        self.assertIn('изменились', self.session.sent[-1].text)
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())
        self.store.db.execute("UPDATE assignments SET received_at='2026-01-01' WHERE santa_id=10")
        self.store.db.commit()
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:player:reset', user_id=1)
        await self.click('1:admin:player:reset:confirm', user_id=1)
        self.assertIn('подтверждённый', self.session.sent[-1].text)
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())
        await self.click('1:admin:redraw', user_id=10)
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())

    async def test_redraw_completes_multiple_unmarked_holes(self):
        now = datetime.now(timezone.utc)
        for uid in (10, 11, 12, 13):
            self.store.save_profile(uid, f'user{uid}', '', '')
        self.store.draw(now)
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.execute('DELETE FROM assignments')
        self.store.db.commit()
        self.session.usernames.update({20: 'late20', 21: 'late21'})
        for uid in (20, 21):
            await self.click('1:admin:late', user_id=1)
            await self.send(str(uid), user_id=1)
            await self.click('1:admin:late:confirm', user_id=1)
        await self.click('1:admin:redraw', user_id=1)
        self.assertIn('неотмеченных', self.session.sent[-1].text)
        await self.click('1:admin:redraw:confirm', user_id=1)
        self.assertIn('завершена', self.session.sent[-1].text)
        rows = self.store.db.execute('SELECT santa_id,recipient_id FROM assignments').fetchall()
        self.assertEqual({r['santa_id'] for r in rows}, {10, 11, 12, 13, 20, 21})
        self.assertEqual({r['recipient_id'] for r in rows}, {10, 11, 12, 13, 20, 21})
        self.assertTrue(all(r['santa_id'] != r['recipient_id'] for r in rows))

    async def test_redraw_impossible_and_stale_snapshot_do_not_change_assignments(self):
        now = datetime.now(timezone.utc)
        for uid in (10, 11, 12):
            self.store.save_profile(uid, f'user{uid}', '', '')
        self.store.draw(now)
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.execute('DELETE FROM assignments')
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id,received_at) VALUES (?,?,?)',
                                  [(10, 11, '2026-01-01'), (11, 12, None), (12, 10, None)])
        self.store.db.execute("UPDATE participants SET blocked_at='2026-01-01' WHERE user_id=11")
        self.store.db.execute('DELETE FROM assignments WHERE santa_id=11')
        self.store.db.commit()
        self.session.usernames.update({20: 'late20', 21: 'late21'})
        for uid in (20, 21):
            await self.click('1:admin:late', user_id=1)
            await self.send(str(uid), user_id=1)
            await self.click('1:admin:late:confirm', user_id=1)
        original = [tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')]
        await self.click('1:admin:redraw', user_id=1)
        await self.click('1:admin:redraw:confirm', user_id=1)
        self.assertIn('Невозможно', self.session.sent[-1].text)
        self.assertEqual(original, [tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')])
        await self.click('1:admin:redraw', user_id=1)
        screen = self.session.last_message_id
        callback = next(b.callback_data for row in self.session.messages[(1, screen)].reply_markup.inline_keyboard
                        for b in row if b.callback_data.startswith('1:admin:redraw:confirm|'))
        self.store.unmark_redraw(20, 1)
        await self.click(callback, user_id=1, message_id=screen)
        self.assertIn('изменились', self.session.sent[-1].text)
        self.assertEqual(original, [tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')])

    async def test_manual_assignment_unmarks_and_unmark_suppresses_stale_notice(self):
        now = datetime.now(timezone.utc)
        for uid in (10, 11, 12):
            self.store.save_profile(uid, f'user{uid}', '', '')
        self.store.draw(now)
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.commit()
        self.session.usernames.update({20: 'late20', 21: 'late21'})
        for uid in (20, 21):
            await self.click('1:admin:late', user_id=1)
            await self.send(str(uid), user_id=1)
            await self.click('1:admin:late:confirm', user_id=1)
        await self.click('1:admin:player:view:14:0', user_id=1)
        await self.click('1:admin:assignment:start:recipient', user_id=1)
        self.assertIn('снимаются', self.session.sent[-1].text)
        await self.send('21', user_id=1)
        await self.click('1:admin:assignment:confirm', user_id=1)
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())
        self.assertEqual(self.store.db.execute(
            'SELECT recipient_id FROM assignments WHERE santa_id=20').fetchone()[0], 21)

    async def test_recipient_reassignment_notifies_all_four_roles_anonymously(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12, 13):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(now)
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.execute('DELETE FROM assignments')
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(10, 11), (11, 12), (12, 13), (13, 10)])
        self.store.db.execute('UPDATE assignments SET ready=1,revealed=1,revision=1 WHERE santa_id=10')
        old_edge = self.store.db.execute('SELECT id FROM assignments WHERE santa_id=10').fetchone()[0]
        self.store.db.commit()
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:assignment:start:recipient', user_id=1)
        await self.send('13', user_id=1)
        self.assertIn('готовности', self.session.sent[-1].text)
        await self.click('1:admin:assignment:confirm', user_id=1)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc))
        notices = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertCountEqual([m.chat_id for m in notices], [10, 11, 12, 13])
        messages = {m.chat_id: m for m in notices}
        self.assertIn('@user13', messages[10].text)
        self.assertIn('@user11', messages[12].text)
        for recipient, new_santa in ((11, 12), (13, 10)):
            self.assertIn('Твой Тайный Санта изменился', messages[recipient].text)
            self.assertNotIn(f'@user{new_santa}', messages[recipient].text)
            self.assertNotIn(str(new_santa), messages[recipient].text)
            self.assertIn('chat:santa:', str(messages[recipient].reply_markup))
        self.assertEqual(self.store.db.execute('SELECT ready FROM assignments WHERE santa_id=10').fetchone()[0], 0)
        await self.click(f'1:chat:recipient:{old_edge:x}', user_id=10)
        self.assertIn('Назначения нет', self.session.sent[-1].text)

    async def test_assignment_preview_stale_confirmation_and_new_edges(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12, 13):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(now)
        outgoing = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=10').fetchone()
        incoming = self.store.db.execute(
            'SELECT * FROM assignments WHERE santa_id<>10 AND recipient_id<>10').fetchone()
        desired = incoming['recipient_id']
        await self.send('/admin', user_id=1)
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:assignment:start:recipient', user_id=1)
        await self.send(str(desired), user_id=1)
        self.assertIn('Сейчас:', self.session.sent[-1].text)
        self.assertIn('Будет:', self.session.sent[-1].text)
        self.assertIn('куплены', self.session.sent[-1].text)
        screen = self.session.last_message_id
        stale = next(b.callback_data for row in self.session.messages[(1, screen)].reply_markup.inline_keyboard
                     for b in row if b.callback_data.startswith('1:admin:assignment:confirm|'))
        self.store.db.execute('UPDATE assignments SET revision=revision+1 WHERE id=?', (outgoing['id'],))
        self.store.db.commit()
        await self.click(stale, user_id=1, message_id=screen)
        self.assertIn('изменились', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute('SELECT recipient_id FROM assignments WHERE santa_id=10').fetchone()[0], outgoing['recipient_id'])
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:assignment:start:recipient', user_id=1)
        await self.send(str(desired), user_id=1)
        await self.click('1:admin:assignment:confirm', user_id=1)
        self.assertIn('сохранены', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute('SELECT recipient_id FROM assignments WHERE santa_id=10').fetchone()[0], desired)
        await self.click(stale, user_id=1, message_id=screen)
        self.assertEqual(self.store.db.execute('SELECT recipient_id FROM assignments WHERE santa_id=10').fetchone()[0], desired)
    async def test_change_santa_with_missing_edges_and_phase_boundary(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(now)
        self.store.db.execute('DELETE FROM assignments')
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.commit()
        await self.send('/admin', user_id=1)
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:assignment:start:santa', user_id=1)
        await self.send('@USER11', user_id=1)
        self.assertIn('@user11', self.session.sent[-1].text)
        self.assertIn('@user10', self.session.sent[-1].text)
        await self.click('1:admin:assignment:confirm', user_id=1)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=11').fetchone()
        self.assertEqual(edge['recipient_id'], 10)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), datetime.now(timezone.utc))
        notices = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        notice = next(m for m in notices if m.chat_id == 10)
        self.assertNotIn('@user11', notice.text)
        self.assertNotIn('11', notice.text)
        self.assertIn('chat:santa:', str(notice.reply_markup))
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:assignment:start:santa', user_id=1)
        await self.send('12', user_id=1)
        self.store.finish(1, datetime.now(timezone.utc))
        await self.click('1:admin:assignment:confirm', user_id=1)
        self.assertIn('завершена', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute('SELECT santa_id FROM assignments WHERE recipient_id=10').fetchone()[0], 11)
    async def test_stale_assignment_notifications_are_not_delivered(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(now)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=10').fetchone()
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.execute('DELETE FROM assignments WHERE id=?', (edge['id'],))
        self.store.db.execute('INSERT INTO outbox(target_id,kind,assignment_id,not_before) VALUES (?,?,?,?)',
                              (10, 'recipient_changed', edge['id'], now.isoformat()))
        self.store.db.execute('INSERT INTO outbox(target_id,kind,assignment_id,not_before) VALUES (?,?,?,?)',
                              (10, 'santa_changed', None, now.isoformat()))
        self.store.db.commit()
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now)
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))



    async def test_exchange_profile_edit_notifies_only_current_santa_and_ends_read_only(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12):
            self.store.save_profile(user, f'user{user}', 'old', '')
        self.store.draw(now)
        santa = self.store.db.execute('SELECT santa_id FROM assignments WHERE recipient_id=10').fetchone()[0]
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.commit()
        await self.send('/menu', user_id=10, username='user10')
        await self.click('1:reg:edit', user_id=10, username='user10')
        await self.send('новый список', user_id=10, username='user10')
        await self.send('сладости', user_id=10, username='user10')
        self.assertEqual(self.store.participant(10)['wishes'], 'новый список')
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), datetime.now(timezone.utc))
        notices = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual([m.chat_id for m in notices], [santa])
        self.assertIn('новый список', notices[0].text)
        await self.click('1:reg:edit', user_id=10, username='user10')
        await self.send('не сохранять', user_id=10, username='user10')
        self.store.finish(1, datetime.now(timezone.utc))
        await self.send('не сохранять', user_id=10, username='user10')
        self.assertEqual(self.store.participant(10)['wishes'], 'новый список')

    async def test_admin_announcements_deliver_to_active_players_and_retry(self):
        now = datetime.now(timezone.utc)
        for user in (10, 11, 12, 13, 14):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.db.execute("UPDATE participants SET withdrawn_at='withdrawn' WHERE user_id=13")
        self.store.db.execute("UPDATE participants SET blocked_at='blocked' WHERE user_id=14")
        self.store.db.commit()
        await self.send('/admin', user_id=1)
        self.assertIn('📢 Объявление участникам', str(self.session.sent[-1].reply_markup))
        await self.click('1:admin:announce', user_id=1)
        await self.send('  Встреча <в пятницу> https://example.com  ', user_id=1)
        self.assertIn('Активных участников сейчас: 3', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        await self.click('1:admin:announce:send', user_id=1)
        self.assertIn('очередь для 3', self.session.sent[-1].text)
        self.assertEqual({row['target_id'] for row in self.store.db.execute("SELECT * FROM outbox WHERE kind='announcement'")},
                         {10, 11, 12})
        await self.click('1:admin:announce:send', user_id=1)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='announcement'").fetchone()[0], 3)
        self.store.db.execute("UPDATE participants SET blocked_at='blocked' WHERE user_id=12")
        self.store.db.commit()
        self.session.fail_target = 10
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now + timedelta(seconds=1))
        attempts = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual({m.chat_id for m in attempts}, {10, 11})
        delivered = next(m for m in attempts if m.chat_id == 11)
        self.assertEqual(delivered.text, '📢 Объявление\n\nВстреча <в пятницу> https://example.com')
        self.assertIsNone(delivered.parse_mode)
        self.assertTrue(delivered.link_preview_options.is_disabled)
        self.assertEqual(delivered.reply_markup.inline_keyboard[-1][0].callback_data, '1:menu')
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='announcement'").fetchone()[0], 1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM announcements').fetchone()[0], 1)
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now + timedelta(seconds=32))
        delivered = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual([m.chat_id for m in delivered], [10])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM announcements').fetchone()[0], 0)

    async def test_announcement_validation_privacy_and_stale_confirmation(self):
        self.store.save_profile(10, 'user10', '', '')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        for outsider in (9, 20):
            await self.click('1:admin:announce', user_id=outsider)
            await self.send('Не должен отправиться', user_id=outsider)
            await self.click('1:admin:announce:send', user_id=outsider)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        await self.click('1:admin:announce', user_id=1)
        await self.send('x' * 3001, user_id=1)
        self.assertIn('до 3000', self.session.sent[-1].text)
        await self.send(None, user_id=1, photo=[PhotoSize(file_id='photo', file_unique_id='p', width=1, height=1)])
        self.assertIn('непустой текст', self.session.sent[-1].text)
        await self.send('x' * 3000, user_id=1)
        screen_id = self.session.last_message_id
        stale = next(b.callback_data for row in self.session.messages[(1, screen_id)].reply_markup.inline_keyboard
                     for b in row if b.callback_data.startswith('1:admin:announce:send|'))
        await self.click('1:admin:menu', user_id=1)
        await self.click('1:admin:announce', user_id=1)
        await self.send('Новое объявление', user_id=1)
        await self.click(stale, user_id=1, message_id=screen_id)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        await self.click('1:menu', user_id=1)
        await self.click('1:admin:announce:send', user_id=1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        await self.click('1:admin:announce', user_id=1)
        await self.send('Старый раунд', user_id=1)
        self.assertTrue(self.store.reset(1, None))
        await self.click('1:admin:announce:send', user_id=1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    async def test_announcement_without_active_recipients(self):
        await self.click('1:admin:announce', user_id=1)
        await self.send('Привет', user_id=1)
        await self.click('1:admin:announce:send', user_id=1)
        self.assertIn('Нет активных участников', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM announcements').fetchone()[0], 0)

    async def test_admin_bans_from_player_card_in_every_phase(self):
        for phase in ('registration', 'exchange', 'ended'):
            with self.subTest(phase=phase):
                round_id = self.store.game()['round_id']
                prefix = f'{round_id:x}:'
                for user in (10, 11, 12):
                    self.store.save_profile(user, f'user{user}', '', '')
                if phase != 'registration':
                    self.store.db.execute("UPDATE game SET drawn_at='2026-01-01T00:00:00+00:00'")
                    self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                              [(10, 11), (11, 12), (12, 10)])
                    if phase == 'ended':
                        self.store.db.execute("UPDATE game SET ended_at='2026-01-02T00:00:00+00:00'")
                    self.store.db.commit()
                await self.click(prefix + 'admin:player:view:b:0', user_id=1)
                screen_id = self.session.last_message_id
                stale_ban = next(b.callback_data for row in self.session.messages[(1, screen_id)].reply_markup.inline_keyboard
                                 for b in row if b.callback_data.startswith(prefix + 'admin:player:ban|'))
                await self.click(prefix + 'admin:player:view:c:0', user_id=1)
                await self.click(stale_ban, user_id=1, message_id=screen_id)
                await self.click(prefix + 'admin:ban:reason:rules', user_id=1)
                self.assertIsNone(self.store.participant(12)['blocked_at'])
                await self.click(prefix + 'admin:player:view:b:0', user_id=1)
                await self.click(prefix + 'admin:player:ban', user_id=1)
                self.assertIn('@user11', self.session.sent[-1].text)
                await self.click(prefix + 'admin:ban:reason:rules', user_id=1)
                await self.click(prefix + 'admin:ban:confirm:yes', user_id=1)
                person = self.store.participant(11)
                self.assertEqual(person['block_reason'], 'rules')
                self.assertEqual(person['ban_missing'], int(phase != 'registration'))
                self.assertIsNone(self.store.participant(12)['blocked_at'])
                if phase == 'exchange':
                    self.assertIsNotNone(self.store.db.execute(
                        'SELECT id FROM assignments WHERE santa_id=10 AND recipient_id=12').fetchone())
                await self.click(prefix + 'admin:player:view:b:0', user_id=1)
                self.assertNotIn('admin:player:ban', str(self.session.sent[-1].reply_markup))
                self.assertTrue(self.store.reset(round_id, None))

    async def test_admin_player_list_is_private_and_paginated(self):
        for user in range(1, 13):
            self.store.save_profile(user, f'user{user:02}', f'желание{user}', f'стоп{user}')
        self.store.db.execute("UPDATE participants SET blocked_at='blocked', block_reason='rules', ban_missing=1 WHERE user_id=2")
        self.store.db.execute("UPDATE participants SET withdrawn_at='withdrawn' WHERE user_id=3")
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        await self.send('/admin', user_id=1)
        buttons = [(b.text, b.callback_data) for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn(('👤 Участники', '1:admin:players:0'), buttons)
        await self.click('1:admin:players:0', user_id=1)
        buttons = [(b.text, b.callback_data) for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn(('@user02 — исключён', '1:admin:player:view:2:0'), buttons)
        self.assertIn(('@user03 — вышел', '1:admin:player:view:3:0'), buttons)
        self.assertIn(('➡️', '1:admin:players:1'), buttons)
        await self.click('1:admin:players:1', user_id=1)
        buttons = [(b.text, b.callback_data) for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn(('@user12 — участвует', '1:admin:player:view:c:1'), buttons)
        await self.click('1:admin:player:view:2:0', user_id=1)
        text = self.session.sent[-1].text
        for expected in ('ID: 2', 'Ник: @user02', 'Статус: Исключён', 'Причина исключения: Нарушение правил',
                         'Учитывать несданный подарок: Да', 'Вишлист: желание2', 'Банлист: стоп2'):
            self.assertIn(expected, text)
        for outsider in (9, 20):
            await self.send('/menu', user_id=outsider)
            self.assertNotIn('👤 Участники', str(self.session.sent[-1].reply_markup))
            before = len(self.session.sent)
            await self.click('1:admin:players:0', user_id=outsider)
            await self.click('1:admin:player:view:2:0', user_id=outsider)
            await self.click('1:admin:player:edit:wishes', user_id=outsider)
            await self.send('чужое изменение', user_id=outsider)
            self.assertFalse(any(isinstance(m, (SendMessage, EditMessageText)) for m in self.session.sent[before:]))
        self.assertEqual(self.store.participant(2)['wishes'], 'желание2')

    async def test_admin_edits_profiles_after_draw_and_finish(self):
        now = datetime.now(timezone.utc)
        for user in (1, 10, 11):
            self.store.save_profile(user, f'user{user}', 'старое', 'еда')
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(1, 11), (11, 10), (10, 1)])
        self.store.db.commit()
        await self.click('1:admin:player:view:a:0', user_id=1)
        before = len(self.session.sent)
        await self.click('1:admin:player:edit:wishes', user_id=1)
        await self.send('x' * 801, user_id=1)
        self.assertIn('до 800', self.session.sent[-1].text)
        await self.send('x' * 800, user_id=1)
        self.assertEqual(self.store.participant(10)['wishes'], 'x' * 800)
        await self.click('1:admin:player:edit:exclusions', user_id=1)
        await self.send(None, user_id=1, photo=[PhotoSize(file_id='photo', file_unique_id='p', width=1, height=1)])
        self.assertEqual(self.store.participant(10)['exclusions'], 'еда')
        await self.click('1:admin:player:clear', user_id=1)
        self.assertEqual(self.store.participant(10)['exclusions'], '')
        await self.click('1:admin:player:edit:username', user_id=1)
        await self.send('неверный ник', user_id=1)
        self.assertIn('корректный @username', self.session.sent[-1].text)
        await self.send('@new_name', user_id=1)
        self.assertEqual(self.store.participant(10)['username'], 'new_name')
        self.assertFalse(any(isinstance(m, (SendMessage, EditMessageText, SendPhoto)) and m.chat_id in (10, 11)
                             for m in self.session.sent[before:]))
        await self.click('1:recipient', user_id=11)
        self.assertIn('@new_name', self.session.sent[-1].text)
        self.assertIn('x' * 800, self.session.sent[-1].text)
        self.assertNotIn('администратор', self.session.sent[-1].text.lower())
        self.assertTrue(self.store.finish(1, now))
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:player:edit:wishes', user_id=1)
        await self.send('после завершения', user_id=1)
        self.assertEqual(self.store.participant(10)['wishes'], 'после завершения')
        self.store.db.execute("UPDATE participants SET blocked_at='blocked' WHERE user_id=10")
        self.store.db.commit()
        await self.click('1:admin:player:view:a:0', user_id=1)
        await self.click('1:admin:player:edit:exclusions', user_id=1)
        await self.send('новый стоп-лист', user_id=1)
        self.assertEqual(self.store.participant(10)['exclusions'], 'новый стоп-лист')
        self.assertEqual(self.store.participant(10)['blocked_at'], 'blocked')

    async def test_stale_admin_profile_controls_cannot_edit_other_player(self):
        for user in (10, 11):
            self.store.save_profile(user, f'user{user}', 'old', '')
        await self.click('1:admin:player:view:a:0', user_id=1)
        screen_id = self.session.last_message_id
        stale = next(b.callback_data for row in self.session.messages[(1, screen_id)].reply_markup.inline_keyboard
                     for b in row if b.callback_data.startswith('1:admin:player:edit:wishes|'))
        await self.click('1:admin:player:view:b:0', user_id=1)
        await self.click(stale, user_id=1, message_id=screen_id)
        await self.send('ошибочное изменение', user_id=1)
        self.assertEqual(self.store.participant(10)['wishes'], 'old')
        self.assertEqual(self.store.participant(11)['wishes'], 'old')
        await self.click('1:admin:player:edit:wishes', user_id=1)
        stale_clear = next(b.callback_data for row in self.session.messages[(1, screen_id)].reply_markup.inline_keyboard
                           for b in row if b.callback_data.startswith('1:admin:player:clear|'))
        await self.click('1:menu', user_id=1)
        await self.click(stale_clear, user_id=1, message_id=screen_id)
        self.assertEqual(self.store.participant(11)['wishes'], 'old')

    async def test_navigation_and_registration_edit_one_bot_screen(self):
        await self.send('/start join_1_abcdefghijklmnop')
        screen_id = self.session.last_message_id
        before = len(self.session.sent)
        await self.click('1:reg:accept')
        self.assertIsInstance(self.session.sent[-1], EditMessageText)
        self.assertEqual(self.session.sent[-1].message_id, screen_id)
        await self.send('книга')
        self.assertIsInstance(self.session.sent[-1], EditMessageText)
        self.assertEqual(self.session.sent[-1].message_id, screen_id)
        await self.send('еда')
        self.assertEqual(self.session.sent[-1].text, 'Анкета сохранена.')
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
        await self.send('/menu')
        self.assertIsInstance(self.session.sent[-1], SendMessage)
        new_id = self.session.last_message_id
        self.assertNotEqual(new_id, screen_id)
        await self.click('1:rules')
        self.assertIsInstance(self.session.sent[-1], EditMessageText)
        self.assertEqual(self.session.sent[-1].message_id, new_id)

    async def test_commands_open_new_screens_when_old_history_is_hidden(self):
        self.store.save_profile(1, 'user1', '', '')
        await self.send('/menu', user_id=1)
        for command in ('/start', '/menu', '/help', '/id', '/stats', '/support', '/mod', '/admin'):
            with self.subTest(command=command):
                old_id = self.session.latest[1]
                self.assertIn((1, old_id), self.session.messages)
                before = len(self.session.sent)
                await self.send(command, user_id=1)
                operations = self.session.sent[before:]
                self.assertTrue(any(isinstance(m, SendMessage) for m in operations))
                self.assertFalse(any(isinstance(m, EditMessageText) for m in operations))
                self.assertNotEqual(self.session.latest[1], old_id)
                screen_id = self.session.latest[1]
                await self.click('1:menu', user_id=1)
                self.assertIsInstance(self.session.sent[-1], EditMessageText)
                self.assertEqual(self.session.sent[-1].message_id, screen_id)

    async def test_deleted_and_unchanged_screen_handling(self):
        await self.send('/menu')
        screen_id = self.session.last_message_id
        self.session.unchanged_edits.add((10, screen_id))
        before = len(self.session.sent)
        await self.click('1:menu')
        self.assertEqual(len([m for m in self.session.sent[before:] if isinstance(m, SendMessage)]), 0)
        self.session.unchanged_edits.remove((10, screen_id))
        self.session.missing_edits.add((10, screen_id))
        await self.click('1:rules')
        self.assertIsInstance(self.session.sent[-1], SendMessage)
        self.assertIn('Правила игры', self.session.sent[-1].text)
        new_id = self.session.last_message_id
        self.assertNotEqual(new_id, screen_id)
        await self.click('1:guide')
        self.assertIsInstance(self.session.sent[-1], EditMessageText)
        self.assertEqual(self.session.sent[-1].message_id, new_id)

    async def test_notification_content_is_not_overwritten(self):
        now = datetime.now(timezone.utc)
        for user in (1, 2):
            self.store.save_profile(user, f'user{user}', '', '')
        self.assertEqual(self.store.draw(now), 'ok')
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now)
        notification_id = self.session.latest[1]
        original = self.session.messages[(1, notification_id)].text
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        await self.send('/menu', user_id=1)
        before = len(self.session.sent)
        await self.click(f"1:chat:recipient:{edge['id']:x}", user_id=1, message_id=notification_id)
        operations = self.session.sent[before:]
        self.assertFalse(any(isinstance(m, EditMessageText) and m.message_id == notification_id for m in operations))
        self.assertEqual(self.session.messages[(1, notification_id)].text, original)
        self.assertTrue(any(isinstance(m, SendMessage) and 'Отправь сообщение' in m.text for m in operations))

    async def test_old_confirmation_on_reused_screen_is_rejected(self):
        self.store.save_profile(10, 'target10', '', '')
        await self.click('1:admin:ban', user_id=1)
        await self.send('target10', user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        screen_id = self.session.last_message_id
        stale = next(b.callback_data for row in self.session.messages[(1, screen_id)].reply_markup.inline_keyboard
                     for b in row if b.callback_data.startswith('1:admin:ban:confirm:no|'))
        await self.click('1:menu', user_id=1)
        await self.click('1:admin:ban', user_id=1)
        await self.send('target10', user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        self.assertEqual(self.session.last_message_id, screen_id)
        await self.click(stale, user_id=1, message_id=screen_id)
        self.assertIsNone(self.store.participant(10)['blocked_at'])
        await self.click('1:admin:ban:confirm:no', user_id=1, message_id=screen_id)
        self.assertIsNotNone(self.store.participant(10)['blocked_at'])

    async def test_ticket_photo_error_remains_visible_on_edited_screen(self):
        await self.click('1:support:request', user_id=90)
        await self.send(None, user_id=90, photo=[PhotoSize(file_id='photo', file_unique_id='p', width=1, height=1)])
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.send('/mod', user_id=1)
        screen_id = self.session.last_message_id
        self.session.fail_target = 1
        await self.click(f"1:mod:view:{ticket['id']}", user_id=1)
        self.assertIsInstance(self.session.sent[-1], EditMessageText)
        self.assertEqual(self.session.sent[-1].message_id, screen_id)
        self.assertIn('Не удалось показать фото', self.session.sent[-1].text)

    async def test_reveal_confirmation_fits_callback_limit_for_large_ids(self):
        for user in (1, 2):
            self.store.save_profile(user, f'user{user}', '', '')
        round_id = 2**63 - 1
        edge_id = 2**63 - 2
        revision = 2**63 - 2
        self.store.db.execute('UPDATE game SET round_id=?, drawn_at=?', (round_id, datetime.now(timezone.utc).isoformat()))
        self.store.db.execute('INSERT INTO assignments(id,santa_id,recipient_id,ready,revision) VALUES (?,1,2,1,?)',
                              (edge_id, revision))
        self.store.db.commit()
        prefix = f'{round_id:x}:'
        await self.click(f'{prefix}gift:reveal:{edge_id:x}:{revision:x}', user_id=1)
        buttons = [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertTrue(all(len(data.encode()) <= 64 for data in buttons))
        await self.click(f'{prefix}gift:confirm', user_id=1)
        self.assertEqual(self.store.db.execute('SELECT revealed FROM assignments WHERE id=?', (edge_id,)).fetchone()[0], 1)

    async def test_draw_reminders_start_three_hours_before_and_reach_late_registrants(self):
        draw_at = datetime(2030, 5, 6, 18, tzinfo=timezone(timedelta(hours=3)))
        settings = SimpleNamespace(draw_at=draw_at)
        lock = asyncio.Lock()
        for user in (1, 2, 3, 4):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.db.execute("UPDATE participants SET blocked_at='blocked' WHERE user_id=3")
        self.store.db.execute("UPDATE participants SET withdrawn_at='withdrawn' WHERE user_id=4")
        self.store.db.commit()
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, lock, draw_at - timedelta(hours=2))
        await process_cycle(self.store, settings, self.bot, lock, draw_at - timedelta(hours=3, seconds=1))
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
        await process_cycle(self.store, settings, self.bot, lock, draw_at - timedelta(hours=3))
        sent = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertCountEqual([m.chat_id for m in sent], [1, 2])
        self.assertTrue(all('⏰ Напоминание' in m.text and draw_at.isoformat() in m.text for m in sent))
        self.assertTrue(all(any(b.callback_data == '1:menu' for row in m.reply_markup.inline_keyboard for b in row)
                            for m in sent))
        before = len(self.session.sent)
        await process_cycle(self.store, settings, self.bot, lock, draw_at - timedelta(hours=2, minutes=59))
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
        self.store.save_profile(5, 'lateuser', '', '')
        await process_cycle(self.store, settings, self.bot, lock, draw_at - timedelta(hours=2))
        sent = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual([m.chat_id for m in sent], [5])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM draw_reminders WHERE delivered=1').fetchone()[0], 3)

    async def test_draw_reminder_retries_across_restart_and_reset(self):
        draw_at = datetime(2030, 5, 6, 15, tzinfo=timezone.utc)
        now = draw_at - timedelta(hours=3)
        settings = SimpleNamespace(draw_at=draw_at)
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'reminders.sqlite3')
            store = GameStore(path)
            for user in (1, 2):
                store.save_profile(user, f'user{user}', '', '')
            try:
                self.session.fail_target = 1
                await process_cycle(store, settings, self.bot, asyncio.Lock(), now)
                self.assertEqual(store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 1)
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM draw_reminders WHERE delivered=1').fetchone()[0], 1)
            finally:
                store.close()
            store = GameStore(path)
            try:
                self.session.fail_target = None
                before = len(self.session.sent)
                await process_cycle(store, settings, self.bot, asyncio.Lock(), now + timedelta(seconds=29))
                self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
                await process_cycle(store, settings, self.bot, asyncio.Lock(), now + timedelta(seconds=30))
                sent = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
                self.assertEqual([m.chat_id for m in sent], [1])
                await process_cycle(store, settings, self.bot, asyncio.Lock(), now + timedelta(minutes=1))
                self.assertEqual(len([m for m in self.session.sent[before:] if isinstance(m, SendMessage)]), 1)
                self.assertTrue(store.reset(1, draw_at))
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM draw_reminders').fetchone()[0], 0)
                store.save_profile(1, 'user1', '', '')
                before = len(self.session.sent)
                await process_cycle(store, settings, self.bot, asyncio.Lock(), now + timedelta(minutes=2))
                self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
            finally:
                store.close()

    async def test_draw_reminder_cancellation_and_changed_schedule(self):
        now = datetime(2030, 5, 6, 12, tzinfo=timezone.utc)
        old_draw = now + timedelta(hours=2)
        new_draw = now + timedelta(hours=1)
        for user in (1, 2):
            self.store.save_profile(user, f'user{user}', '', '')
        self.session.fail_target = 1
        await process_cycle(self.store, SimpleNamespace(draw_at=old_draw), self.bot, asyncio.Lock(), now)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 1)
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=new_draw), self.bot, asyncio.Lock(), now + timedelta(seconds=1))
        sent = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertCountEqual([m.chat_id for m in sent], [1, 2])
        self.assertTrue(all(new_draw.isoformat() in m.text and old_draw.isoformat() not in m.text for m in sent))
        self.store.save_profile(3, 'user3', '', '')
        self.session.fail_target = 3
        await process_cycle(self.store, SimpleNamespace(draw_at=new_draw), self.bot, asyncio.Lock(), now + timedelta(seconds=2))
        self.assertTrue(self.store.withdraw(3, 1, now))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 0)
        self.store.save_profile(3, 'user3', '', '')
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=new_draw), self.bot, asyncio.Lock(), now + timedelta(seconds=3))
        self.assertEqual([m.chat_id for m in self.session.sent[before:] if isinstance(m, SendMessage)], [3])
        self.store.save_profile(4, 'user4', '', '')
        self.session.fail_target = 4
        await process_cycle(self.store, SimpleNamespace(draw_at=new_draw), self.bot, asyncio.Lock(), now + timedelta(seconds=4))
        self.assertTrue(self.store.exclude(4, 'rules', 1, now))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 0)
        self.store.save_profile(5, 'user5', '', '')
        self.session.fail_target = 5
        await process_cycle(self.store, SimpleNamespace(draw_at=new_draw), self.bot, asyncio.Lock(), now + timedelta(seconds=5))
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now + timedelta(seconds=5))
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 0)
        await process_cycle(self.store, SimpleNamespace(draw_at=new_draw), self.bot, asyncio.Lock(),
                            now + timedelta(seconds=5, milliseconds=100))
        self.assertEqual(self.store.draw(now + timedelta(seconds=6)), 'ok')
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 0)
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=new_draw), self.bot, asyncio.Lock(), now + timedelta(seconds=6))
        sent = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertFalse(any('⏰ Напоминание' in m.text for m in sent))

    async def test_expired_reminder_is_discarded_when_draw_cannot_start(self):
        draw_at = datetime(2030, 5, 6, 15, tzinfo=timezone.utc)
        self.store.save_profile(1, 'user1', '', '')
        self.session.fail_target = 1
        await process_cycle(self.store, SimpleNamespace(draw_at=draw_at), self.bot,
                            asyncio.Lock(), draw_at - timedelta(seconds=1))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 1)
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=draw_at), self.bot, asyncio.Lock(), draw_at)
        self.assertIsNone(self.store.game()['drawn_at'])
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='draw_reminder'").fetchone()[0], 0)

    async def test_configured_draw_date_and_refreshable_countdown(self):
        variables = {'BOT_TOKEN': '123:fake', 'ADMIN_ID': '1', 'INVITE_CODE': 'abcdefghijklmnop',
                     'DRAW_AT': '2026-12-13T23:30:00+03:00'}
        with patch.dict(os.environ, variables, clear=True):
            settings = Settings.from_env()
        self.dp = Dispatcher()
        self.dp.include_router(make_router(self.store, settings, 'test_bot'))
        now = datetime(2026, 12, 10, 17, tzinfo=timezone.utc)
        date_text = '2026-12-13T23:30:00+03:00'
        with patch('bitsanta.bot.datetime', wraps=datetime) as clock:
            clock.now.return_value = now
            await self.send('/start', user_id=90)
            self.assertIn(date_text, self.session.sent[-2].text)
            menu = self.session.sent[-1]
            self.assertIn(date_text, menu.text)
            self.assertIn('⏳ До жеребьёвки: 3 д. 3 ч. 30 мин.', menu.text)
            buttons = [(b.text, b.callback_data) for row in menu.reply_markup.inline_keyboard for b in row]
            self.assertIn(('🔄 Обновить отсчёт', '1:menu'), buttons)
            clock.now.return_value = now + timedelta(seconds=61)
            await self.click('1:menu', user_id=90)
            self.assertIn('⏳ До жеребьёвки: 3 д. 3 ч. 29 мин.', self.session.sent[-1].text)
            await self.click('1:rules', user_id=90)
            rules = self.session.sent[-1].text
            self.assertIn(date_text, rules)
            await self.send('/start join_1_abcdefghijklmnop', user_id=91)
            self.assertTrue(self.session.sent[-1].text.endswith(rules))
            clock.now.return_value = settings.draw_at.astimezone(timezone.utc) - timedelta(seconds=30)
            await self.send('/menu', user_id=90)
            self.assertIn('⏳ До жеребьёвки: 1 мин.', self.session.sent[-1].text)
            clock.now.return_value = settings.draw_at.astimezone(timezone.utc)
            await self.send('/menu', user_id=90)
            self.assertIn('Время жеребьёвки наступило; ожидаем проведения.', self.session.sent[-1].text)
            self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
            self.store.db.commit()
            await self.send('/menu', user_id=90)
            self.assertNotIn('⏳ До жеребьёвки', self.session.sent[-1].text)
            self.assertNotIn(date_text, self.session.sent[-1].text)
            self.assertTrue(self.store.reset(1, settings.draw_at))
            await self.send('/start', user_id=90)
            self.assertNotIn(date_text, self.session.sent[-2].text)
            self.assertNotIn(date_text, self.session.sent[-1].text)
            await self.click('2:rules', user_id=90)
            self.assertNotIn(date_text, self.session.sent[-1].text)

    async def test_ban_choice_controls_unconfirmed_results(self):
        now = datetime.now(timezone.utc)
        for phase in ('exchange', 'ended'):
            for include in (False, True):
                for confirmed in (False, True):
                    with self.subTest(phase=phase, include=include, confirmed=confirmed):
                        round_id = self.store.game()['round_id']
                        prefix = f'{round_id:x}:'
                        for user in (1, 2, 3, 4):
                            self.store.save_profile(user, f'user{user}', '', '')
                        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
                        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                                  [(1, 2), (2, 3), (3, 4), (4, 1)])
                        if confirmed:
                            self.store.db.execute('UPDATE assignments SET received_at=? WHERE santa_id=2',
                                                  (now.isoformat(),))
                        self.store.db.commit()
                        if phase == 'ended':
                            self.assertTrue(self.store.finish(round_id, now))
                        await self.click(prefix + 'admin:ban', user_id=1)
                        await self.send('user2', user_id=1)
                        await self.click(prefix + 'admin:ban:reason:rules', user_id=1)
                        buttons = [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
                        self.assertTrue(any(b.startswith(prefix + 'admin:ban:confirm:yes|') for b in buttons))
                        self.assertTrue(any(b.startswith(prefix + 'admin:ban:confirm:no|') for b in buttons))
                        confirmation = self.session.last_message_id
                        choice = prefix + 'admin:ban:confirm:' + ('yes' if include else 'no')
                        await self.click(choice, user_id=2, message_id=confirmation)
                        await self.click(choice, user_id=1, message_id=confirmation + 1)
                        self.assertIsNone(self.store.participant(2)['blocked_at'])
                        await self.click(choice, user_id=1, message_id=confirmation)
                        await self.click(choice, user_id=1, message_id=confirmation)
                        self.assertIsNotNone(self.store.participant(2)['blocked_at'])
                        if phase == 'exchange':
                            self.assertTrue(self.store.finish(round_id, now))
                        await self.click(prefix + 'admin:results:0', user_id=1)
                        text = self.session.sent[-1].text
                        expected_total = (3 if phase == 'exchange' and confirmed else 4 if confirmed else
                                          3 + int(include))
                        self.assertIn(f'Получение подтверждено: {int(confirmed)} из {expected_total}', text)
                        if include and not confirmed:
                            self.assertIn('@user2', text)
                        else:
                            self.assertNotIn('@user2', text)
                        self.assertTrue(self.store.reset(round_id, None))

    async def test_ban_before_draw_does_not_create_missing_gift(self):
        now = datetime.now(timezone.utc)
        for user in (1, 2, 3, 4):
            self.store.save_profile(user, f'user{user}', '', '')
        await self.click('1:admin:ban', user_id=1)
        await self.send('user2', user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        await self.click('1:admin:ban:confirm:yes', user_id=1)
        self.assertEqual(self.store.draw(now), 'ok')
        self.assertTrue(self.store.finish(1, now))
        await self.click('1:admin:results:0', user_id=1)
        self.assertIn('Получение подтверждено: 0 из 3', self.session.sent[-1].text)
        self.assertNotIn('@user2', self.session.sent[-1].text)

    async def test_counted_banned_gift_paginates_with_other_results(self):
        now = datetime.now(timezone.utc)
        for user in range(1, 32):
            self.store.save_profile(user, f'user{user:02}', '', '')
        self.assertEqual(self.store.draw(now), 'ok')
        self.assertTrue(self.store.exclude(1, 'rules', 1, now, count_missing=True))
        self.assertTrue(self.store.finish(1, now))
        await self.click('1:admin:results:0', user_id=1)
        self.assertIn('Получение подтверждено: 0 из 31', self.session.sent[-1].text)
        self.assertIn('@user01', self.session.sent[-1].text)
        self.assertNotIn('@user31', self.session.sent[-1].text)
        await self.click('1:admin:results:1', user_id=1)
        self.assertIn('@user31', self.session.sent[-1].text)
        self.assertNotIn('@user01', self.session.sent[-1].text)

    async def test_legacy_post_finish_ban_keeps_unconfirmed_gift_in_results(self):
        now = datetime.now(timezone.utc)
        for user in (1, 2):
            self.store.save_profile(user, f'user{user}', '', '')
        self.assertEqual(self.store.draw(now), 'ok')
        self.assertTrue(self.store.finish(1, now))
        self.store.db.execute('UPDATE participants SET blocked_at=? WHERE user_id=2', (now.isoformat(),))
        self.store.db.commit()
        await self.click('1:admin:results:0', user_id=1)
        self.assertIn('Получение подтверждено: 0 из 2', self.session.sent[-1].text)
        self.assertIn('@user2', self.session.sent[-1].text)

    async def test_admin_sees_ticket_usernames_but_moderator_does_not(self):
        self.store.save_profile(11, 'target11', '', '')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (2)')
        self.store.db.commit()
        await self.click('1:support:request', user_id=90, username='requester')
        await self.send('Вопрос', user_id=90, username='requester')
        request = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.click(f"1:mod:view:{request['id']}", user_id=2)
        self.assertNotIn('@requester', self.session.sent[-1].text)
        self.assertIn(f"1:mod:ban:t:{request['id']}", [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row])
        await self.click(f"1:mod:view:{request['id']}", user_id=1)
        self.assertIn('Автор: @requester', self.session.sent[-1].text)
        self.assertIn(f"1:admin:ban:t:{request['id']}", [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row])
        await self.click('1:support:complaint:other', user_id=10, username='reporter')
        await self.send('@target11', user_id=10, username='reporter')
        await self.send('Жалоба', user_id=10, username='reporter')
        complaint = self.store.db.execute("SELECT * FROM tickets WHERE kind='complaint'").fetchone()
        await self.click(f"1:mod:view:{complaint['id']}", user_id=2)
        self.assertNotIn('@reporter', self.session.sent[-1].text)
        self.assertNotIn('@target11', self.session.sent[-1].text)
        await self.click(f"1:mod:view:{complaint['id']}", user_id=1)
        self.assertIn('Автор жалобы: @reporter', self.session.sent[-1].text)
        self.assertIn('Жалоба на: @target11', self.session.sent[-1].text)
        before = len(self.session.sent)
        await self.click(f"1:mod:view:{complaint['id']}", user_id=42)
        self.assertFalse(any(isinstance(m, (GetChat, SendMessage)) for m in self.session.sent[before:]))

    async def test_legacy_ticket_nickname_lookup_and_failure(self):
        now = datetime.now(timezone.utc)
        self.assertTrue(self.store.create_ticket('request', 90, 90, 'Старый вопрос', 1, now))
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.session.usernames[90] = 'legacyuser'
        await self.click(f"1:mod:view:{ticket['id']}", user_id=1)
        self.assertIn('Автор: @legacyuser', self.session.sent[-1].text)
        self.session.fail_get_chat = True
        await self.click(f"1:mod:view:{ticket['id']}", user_id=1)
        self.assertIn('ник неизвестен или не установлен', self.session.sent[-1].text)
        self.assertIn('Старый вопрос', self.session.sent[-1].text)

    async def test_moderator_ban_request_from_unregistered_support(self):
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (2)')
        self.store.db.commit()
        await self.click('1:support:request', user_id=90, username='guest90')
        await self.send('Вопрос', user_id=90, username='guest90')
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.click(f"1:mod:ban:t:{ticket['id']}", user_id=2)
        self.assertNotIn('@guest90', self.session.sent[-1].text)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        await self.click('1:mod:ban:confirm', user_id=2)
        request = self.store.db.execute('SELECT * FROM ban_requests').fetchone()
        self.assertEqual((request['target_id'], request['ticket_id']), (90, ticket['id']))
        self.assertEqual(self.store.count(), 0)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        notification = next(m for m in self.session.sent[before:] if isinstance(m, SendMessage))
        self.assertEqual(notification.chat_id, 1)
        self.assertIn(f"обращению №{ticket['id']}", notification.text)
        await self.click(f"1:admin:ban:reject:{request['id']}", user_id=1)
        await self.send('/start join_1_abcdefghijklmnop', user_id=90, username='guest90')
        await self.click('1:reg:accept', user_id=90, username='guest90')
        await self.send('книга', user_id=90, username='guest90')
        await self.send('еда', user_id=90, username='guest90')
        self.assertEqual(self.store.count(), 1)
        await self.click('1:support:request', user_id=92, username='guest92')
        await self.send('Другое обращение', user_id=92, username='guest92')
        second = self.store.db.execute('SELECT * FROM tickets WHERE subject_id=92').fetchone()
        await self.click(f"1:mod:ban:t:{second['id']}", user_id=2)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        await self.click('1:mod:ban:confirm', user_id=2)
        pending = self.store.db.execute('SELECT * FROM ban_requests WHERE resolved_at IS NULL').fetchone()
        await self.click(f"1:admin:ban:req:{pending['id']}", user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        await self.click('1:admin:ban:confirm:no', user_id=1)
        self.assertIsNotNone(self.store.participant(92)['blocked_at'])
        self.assertEqual(self.store.db.execute('SELECT resolution FROM ban_requests WHERE id=?', (pending['id'],)).fetchone()[0], 'approved')
        self.assertEqual(self.store.count(), 1)

    async def test_admin_bans_unregistered_support_author(self):
        await self.click('1:support:request', user_id=91, username='guest91')
        await self.send('Вопрос', user_id=91, username='guest91')
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.click(f"1:admin:ban:t:{ticket['id']}", user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        await self.click('1:admin:ban:confirm:no', user_id=1)
        self.assertIsNotNone(self.store.participant(91)['blocked_at'])
        self.assertEqual(self.store.count(), 0)
        await self.send('/start join_1_abcdefghijklmnop', user_id=91, username='guest91')
        await self.click('1:reg:join', user_id=91, username='guest91')
        self.assertIn('больше не участвуешь', self.session.sent[-1].text)
        await self.send('/support', user_id=91, username='guest91')
        self.assertIn('Выбери тип обращения', self.session.sent[-1].text)

    async def test_withdrawal_confirmation_and_reregistration(self):
        self.store.save_profile(10, 'alice', 'книга', 'печенье')
        await self.send('/menu')
        callbacks = [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn('1:reg:leave', callbacks)
        await self.click('1:reg:edit')
        await self.send('новое')
        await self.click('1:reg:leave')
        confirmation = self.session.last_message_id
        await self.click('1:menu')
        await self.click('1:reg:leave:confirm', message_id=confirmation)
        self.assertEqual(self.store.count(), 1)
        self.assertEqual(self.store.participant(10)['wishes'], 'книга')
        await self.click('1:reg:leave')
        confirmation = self.session.last_message_id
        await self.click('1:reg:leave:confirm', message_id=confirmation + 1)
        self.assertEqual(self.store.count(), 1)
        await self.click('1:reg:leave:confirm', message_id=confirmation)
        self.assertEqual(self.store.count(), 0)
        self.assertEqual((self.store.participant(10)['wishes'], self.store.participant(10)['exclusions']), ('', ''))
        callbacks = [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn('1:reg:join', callbacks)
        self.assertNotIn('1:reg:leave', callbacks)
        await self.send('старый стоп-лист')
        self.assertEqual(self.store.count(), 0)
        await self.click('1:reg:join')
        await self.send('abcdefghijklmnop')
        self.assertIn('До жеребьёвки можно выйти', self.session.sent[-1].text)
        await self.click('1:reg:accept')
        await self.send('новая книга')
        await self.send('молоко')
        self.assertEqual(self.store.count(), 1)
        self.assertEqual(self.store.participant(10)['wishes'], 'новая книга')
        await self.click('1:reg:leave')
        await self.click('1:reg:leave:confirm')
        await self.send('/start join_1_abcdefghijklmnop')
        self.assertIn('Регистрируясь', self.session.sent[-1].text)
        await self.click('1:reg:accept')
        await self.send('подарок')
        await self.send('орехи')
        self.assertEqual(self.store.count(), 1)
        self.assertIsNone(self.store.participant(10)['withdrawn_at'])

    async def test_withdrawal_confirmation_cannot_run_after_draw(self):
        for user in (10, 11):
            self.store.save_profile(user, f'user{user}', 'wishes', '')
        await self.click('1:reg:leave', user_id=10)
        confirmation = self.session.last_message_id
        self.assertEqual(self.store.draw(datetime.now(timezone.utc)), 'ok')
        await self.click('1:reg:leave:confirm', user_id=10, message_id=confirmation)
        self.assertIn('только до жеребьёвки', self.session.sent[-1].text)
        self.assertEqual(self.store.count(), 2)
        self.assertIsNone(self.store.participant(10)['withdrawn_at'])
        await self.send('/menu', user_id=10)
        callbacks = [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertNotIn('1:reg:leave', callbacks)
        await self.click('1:reg:leave', user_id=10)
        self.assertIn('только до жеребьёвки', self.session.sent[-1].text)

    async def test_anonymous_photo_chat_in_both_directions(self):
        for user in (1, 2, 3):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(datetime.now(timezone.utc))
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        recipient = edge['recipient_id']
        photos = [PhotoSize(file_id='small', file_unique_id='s', width=1, height=1),
                  PhotoSize(file_id='large', file_unique_id='l', width=10, height=10)]
        await self.click(f"1:chat:recipient:{edge['id']:x}", user_id=1)
        self.assertIn('фото', self.session.sent[-1].text)
        before = len(self.session.sent)
        await self.send(None, user_id=1, photo=photos, caption='  Привет *мир*  ')
        sent = [m for m in self.session.sent[before:] if isinstance(m, SendPhoto)]
        self.assertEqual(len(sent), 1)
        self.assertEqual((sent[0].chat_id, sent[0].photo), (recipient, 'large'))
        self.assertEqual(sent[0].caption, '🎅 Сообщение от твоего Санты\n\nПривет *мир*')
        self.assertIsNone(sent[0].parse_mode)
        self.assertIsNone(sent[0].caption_entities)
        callbacks = [b.callback_data for row in sent[0].reply_markup.inline_keyboard for b in row]
        self.assertIn(f"1:chat:santa:{edge['id']:x}", callbacks)
        self.assertEqual(self.session.sent[-1].text, 'Сообщение отправлено')
        await self.click(f"1:chat:santa:{edge['id']:x}", user_id=recipient)
        before = len(self.session.sent)
        await self.send(None, user_id=recipient, photo=photos)
        sent = [m for m in self.session.sent[before:] if isinstance(m, SendPhoto)]
        self.assertEqual(len(sent), 1)
        self.assertEqual((sent[0].chat_id, sent[0].caption), (1, '🎁 Сообщение от твоего получателя'))
        callbacks = [b.callback_data for row in sent[0].reply_markup.inline_keyboard for b in row]
        self.assertIn(f"1:chat:recipient:{edge['id']:x}", callbacks)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 0)

    async def test_chat_photo_limits_forwarding_albums_and_retry(self):
        for user in (1, 2, 3):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(datetime.now(timezone.utc))
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        photo = [PhotoSize(file_id='photo', file_unique_id='p', width=1, height=1)]
        origin = MessageOriginHiddenUser(type='hidden_user', date=datetime.now(timezone.utc), sender_user_name='X')
        await self.click(f"1:chat:recipient:{edge['id']:x}", user_id=1)
        before = len(self.session.sent)
        await self.send(None, user_id=1, photo=photo, forward_origin=origin)
        await self.send(None, user_id=1, photo=photo, media_group_id='album')
        await self.send(None, user_id=1, photo=photo, caption='x' * 951)
        await self.send(None, user_id=1, photo=photo, caption='😀' * 476)
        self.assertFalse(any(isinstance(m, SendPhoto) for m in self.session.sent[before:]))
        self.session.fail_target = edge['recipient_id']
        await self.send(None, user_id=1, photo=photo, caption='x' * 950)
        self.assertIn('Не удалось отправить', self.session.sent[-1].text)
        self.session.fail_target = None
        await self.send(None, user_id=1, photo=photo, caption='😀' * 475)
        self.assertEqual(self.session.sent[-1].text, 'Сообщение отправлено')
        await self.click(f"1:chat:recipient:{edge['id']:x}", user_id=1)
        await self.send(None, user_id=1, photo=photo, caption='x' * 950)
        self.assertEqual(self.session.sent[-1].text, 'Сообщение отправлено')

    async def test_chat_photo_rejected_after_assignment_changes(self):
        now = datetime.now(timezone.utc)
        for user in (1, 2, 3):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(now)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        await self.click(f"1:chat:recipient:{edge['id']:x}", user_id=1)
        self.assertTrue(self.store.exclude(edge['recipient_id'], 'rules', 1, now))
        before = len(self.session.sent)
        await self.send(None, user_id=1, photo=[PhotoSize(file_id='photo', file_unique_id='p', width=1, height=1)])
        self.assertFalse(any(isinstance(m, SendPhoto) for m in self.session.sent[before:]))
        self.assertIn('Назначения нет', self.session.sent[-1].text)

    async def test_moderator_ban_request_by_username_and_admin_approval(self):
        self.store.save_profile(10, 'target10', '', '')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (2)')
        self.store.db.commit()
        await self.send('/mod', user_id=2)
        callbacks = [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn('1:mod:ban', callbacks)
        await self.click('1:mod:ban', user_id=2)
        await self.send('@TARGET10', user_id=2)
        self.assertIn('@target10', self.session.sent[-1].text)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        confirmation = self.session.last_message_id
        await self.click('1:mod:ban:confirm', user_id=2, message_id=confirmation + 1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ban_requests').fetchone()[0], 0)
        await self.click('1:mod:ban:confirm', user_id=2, message_id=confirmation)
        self.assertIn('администратору', self.session.sent[-1].text)
        request = self.store.db.execute('SELECT * FROM ban_requests').fetchone()
        self.assertEqual((request['target_id'], request['reason'], request['ticket_id']), (10, 'rules', None))
        self.assertIsNone(self.store.participant(10)['blocked_at'])
        await self.click('1:mod:ban', user_id=2)
        await self.send('10', user_id=2)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        await self.click('1:mod:ban:confirm', user_id=2)
        self.assertIn('уже ожидает', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='ban_request'").fetchone()[0], 1)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        notifications = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual(len(notifications), 1)
        self.assertEqual(notifications[0].chat_id, 1)
        self.assertIn('@target10', notifications[0].text)
        self.assertIn('нарушение правил', notifications[0].text)
        await self.click(f"1:admin:ban:req:{request['id']}", user_id=2)
        self.assertIsNone(self.store.participant(10)['blocked_at'])
        await self.click(f"1:admin:ban:req:{request['id']}", user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        await self.click('1:admin:ban:confirm:no', user_id=1)
        self.assertIsNotNone(self.store.participant(10)['blocked_at'])
        self.assertEqual(self.store.db.execute('SELECT resolution FROM ban_requests').fetchone()[0], 'approved')
        await self.click(f"1:admin:ban:reject:{request['id']}", user_id=1)
        self.assertIn('уже рассмотрен', self.session.sent[-1].text)

    async def test_complaint_ban_request_is_anonymous_and_can_be_rejected(self):
        for user in (10, 11):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (2)')
        self.store.db.commit()
        await self.click('1:support:complaint:other', user_id=10)
        await self.send('@user11', user_id=10)
        await self.send('Приватная причина жалобы', user_id=10)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.click(f"1:mod:view:{ticket['id']}", user_id=2)
        callbacks = [b.callback_data for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn(f"1:mod:ban:t:{ticket['id']}", callbacks)
        await self.click(f"1:mod:ban:t:{ticket['id']}", user_id=2)
        self.assertNotIn('@user11', self.session.sent[-1].text)
        await self.click('1:mod:ban:reason:unavailable', user_id=2)
        await self.click('1:mod:ban:confirm', user_id=2)
        request = self.store.db.execute('SELECT * FROM ban_requests').fetchone()
        self.assertEqual((request['ticket_id'], request['target_id']), (ticket['id'], 11))
        await self.send('/admin', user_id=1)
        callbacks = [(b.text, b.callback_data) for row in self.session.sent[-1].reply_markup.inline_keyboard for b in row]
        self.assertIn(('🚫 Запросы на исключение (1)', '1:admin:ban:requests:0'), callbacks)
        await self.click('1:admin:ban:requests:0', user_id=1)
        self.assertNotIn('@user11', str(self.session.sent[-1].reply_markup))
        await self.click(f"1:admin:ban:show:{request['id']}", user_id=1)
        self.assertNotIn('@user11', self.session.sent[-1].text)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        notification = next(m for m in self.session.sent[before:] if isinstance(m, SendMessage))
        self.assertEqual(notification.chat_id, 1)
        self.assertIn(f"жалобе №{ticket['id']}", notification.text)
        self.assertNotIn('@user11', notification.text)
        self.assertNotIn('Приватная причина жалобы', notification.text)
        await self.click(f"1:admin:ban:reject:{request['id']}", user_id=2)
        self.assertIsNone(self.store.db.execute('SELECT resolved_at FROM ban_requests').fetchone()[0])
        await self.click(f"1:admin:ban:reject:{request['id']}", user_id=1)
        self.assertEqual(self.store.db.execute('SELECT resolution FROM ban_requests').fetchone()[0], 'rejected')
        self.assertIsNone(self.store.participant(11)['blocked_at'])
        await self.click(f"1:mod:ban:t:{ticket['id']}", user_id=2)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        await self.click('1:mod:ban:confirm', user_id=2)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ban_requests').fetchone()[0], 2)
        second = self.store.db.execute('SELECT * FROM ban_requests WHERE resolved_at IS NULL').fetchone()
        await self.click(f"1:admin:ban:req:{second['id']}", user_id=1)
        self.assertNotIn('@user11', self.session.sent[-1].text)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        await self.click('1:admin:ban:confirm:no', user_id=1)
        self.assertIsNotNone(self.store.participant(11)['blocked_at'])
        self.assertEqual(self.store.db.execute('SELECT resolution FROM ban_requests WHERE id=?', (second['id'],)).fetchone()[0],
                         'approved')
        self.assertTrue(self.store.reset(1, None))
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ban_requests').fetchone()[0], 0)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        await self.click(f"1:admin:ban:req:{request['id']}", user_id=1)
        self.assertIn('прошлой игре', self.session.sent[-1].text)

    async def test_ban_request_retry_and_revoked_moderator(self):
        self.store.save_profile(10, 'target10', '', '')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (2)')
        self.store.db.commit()
        await self.click('1:mod:ban', user_id=2)
        await self.send('target10', user_id=2)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        self.store.db.execute('DELETE FROM moderators WHERE user_id=2')
        self.store.db.commit()
        await self.click('1:mod:ban:confirm', user_id=2)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ban_requests').fetchone()[0], 0)
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (2)')
        self.store.db.commit()
        await self.click('1:mod:ban', user_id=2)
        await self.send('target10', user_id=2)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        await self.click('1:mod:ban:confirm', user_id=2)
        request = self.store.db.execute('SELECT * FROM ban_requests').fetchone()
        now = datetime.now(timezone.utc) + timedelta(seconds=1)
        self.session.fail_target = 1
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 1)
        self.session.fail_target = None
        await self.click(f"1:admin:ban:reject:{request['id']}", user_id=1)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now + timedelta(seconds=30))
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        await self.click('1:mod:ban', user_id=2)
        await self.send('target10', user_id=2)
        await self.click('1:mod:ban:reason:rules', user_id=2)
        await self.click('1:mod:ban:confirm', user_id=2)
        self.session.fail_target = 1
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now + timedelta(seconds=31))
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now + timedelta(seconds=61))
        notifications = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual(len(notifications), 1)
        self.assertEqual(notifications[0].chat_id, 1)
        self.assertIn('@target10', notifications[0].text)

    async def test_player_guide_on_start_and_menu(self):
        await self.send('/start', user_id=90)
        messages = [m for m in self.session.sent if isinstance(m, SendMessage) and m.chat_id == 90]
        self.assertEqual(len(messages), 2)
        guide, menu = messages
        self.assertEqual(guide.parse_mode, 'Markdown')
        for heading in ('*1. Регистрация*', '*2. Жеребьёвка*', '*3. Подготовка и передача подарка*',
                        '*4. Завершение*', '*5. Помощь и жалобы*', '*6. Исключение участника*'):
            self.assertIn(heading, guide.text)
        self.assertIn(GIFT_BUDGET, guide.text)
        self.assertNotIn('Регистрация продлится до', guide.text)
        self.assertNotIn('13 декабря', guide.text)
        self.assertIn('После отметки можешь по желанию раскрыть свой ник', guide.text)
        self.assertIn('бот по возможности соединит его Санту с его получателем', guide.text)
        self.assertIn('сначала у него нет Санты и получателя', guide.text)
        self.assertIn('не раскрывая личность Санты', guide.text)
        self.assertIn('bitSanta', menu.text)
        self.assertNotIn('⏳ До жеребьёвки', menu.text)
        callbacks = [button.callback_data for row in menu.reply_markup.inline_keyboard for button in row]
        self.assertIn('1:guide', callbacks)
        await self.click('1:guide', user_id=90)
        self.assertEqual(self.session.sent[-1].parse_mode, 'Markdown')
        self.assertIn('*🎄 Как играть', self.session.sent[-1].text)
        before = len(self.session.sent)
        await self.send('/start join_1_abcdefghijklmnop', user_id=11)
        messages = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual(len(messages), 2)
        self.assertEqual(messages[0].parse_mode, 'Markdown')
        self.assertIn('Регистрируясь', messages[1].text)
        await self.click('1:reg:accept', user_id=11)
        await self.send('книга', user_id=11)
        await self.send('еда', user_id=11)
        before = len(self.session.sent)
        await self.send('/start', user_id=11)
        messages = [m for m in self.session.sent[before:] if isinstance(m, (SendMessage, EditMessageText))]
        self.assertEqual(len(messages), 1)
        self.assertIn('bitSanta', messages[0].text)

    async def test_ticket_photo_dialog_and_reminders(self):
        image = [PhotoSize(file_id='small', file_unique_id='s', width=10, height=10),
                 PhotoSize(file_id='large', file_unique_id='l', width=100, height=100)]
        await self.send('/support', user_id=90, username=None)
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)
        self.assertNotIn('Администратор может видеть', self.session.sent[-1].text)
        await self.click('1:support:request', user_id=90, username=None)
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)
        self.assertNotIn('Администратор может видеть', self.session.sent[-1].text)
        await self.send(None, user_id=90, username=None, photo=image, caption='  Подпись  ')
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.assertEqual((ticket['reason'], ticket['photo_file_id']), ('Подпись', 'large'))
        self.assertEqual(self.session.sent[-1].text, 'Обращение сохранено')
        before = len(self.session.sent)
        await self.click(f"1:mod:view:{ticket['id']}", user_id=1)
        displayed = self.session.sent[before:]
        self.assertTrue(any(isinstance(m, SendPhoto) and m.photo == 'large' and m.chat_id == 1 for m in displayed))
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)
        before = len(self.session.sent)
        await self.click(f"1:tk:v:{ticket['subject_token']}", user_id=90)
        self.assertTrue(any(isinstance(m, SendPhoto) and m.photo == 'large' for m in self.session.sent[before:]))
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)
        await self.click(f"1:mod:reply:{ticket['id']}", user_id=1)
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)
        reply_image = [PhotoSize(file_id='staff-photo', file_unique_id='staff', width=1, height=1)]
        await self.send(None, user_id=1, photo=reply_image, caption='  Ответ с фото  ')
        stored = self.store.db.execute('SELECT * FROM ticket_messages').fetchone()
        self.assertEqual((stored['side'], stored['body'], stored['photo_file_id']), ('staff', 'Ответ с фото', 'staff-photo'))
        events = [row['kind'] for row in self.store.db.execute('SELECT * FROM outbox ORDER BY id')]
        self.assertEqual(events, ['ticket_staff_photo', 'ticket_staff'])
        await self.click(f"1:mod:close:{ticket['id']}", user_id=1)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        delivered = [m for m in self.session.sent[before:] if isinstance(m, (SendPhoto, SendMessage))]
        self.assertEqual(len(delivered), 2)
        self.assertIsInstance(delivered[0], SendPhoto)
        self.assertEqual((delivered[0].chat_id, delivered[0].photo), (90, 'staff-photo'))
        self.assertIsInstance(delivered[1], SendMessage)
        self.assertEqual(delivered[1].chat_id, 90)
        self.assertIn('Ответ с фото', delivered[1].text)
        self.assertIn(ANONYMITY_REMINDER, delivered[1].text)
        self.assertNotIn('Подпись', delivered[1].text)
        self.assertNotIn(str(ticket['id']), delivered[1].text)
        await self.click(f"1:mod:open:{ticket['id']}", user_id=1)
        await self.click(f"1:tk:r:{ticket['subject_token']}", user_id=90)
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)
        before = len(self.session.sent)
        await self.send(None, user_id=90, photo=image)
        self.assertEqual(self.session.sent[-1].text, 'Ответ сохранён.')
        self.assertFalse(any(isinstance(m, SendPhoto) for m in self.session.sent[before:]))
        stored = self.store.db.execute("SELECT * FROM ticket_messages WHERE side='subject'").fetchone()
        self.assertEqual((stored['body'], stored['photo_file_id']), ('', 'large'))
        for user, action in ((1, f"1:mod:h:{ticket['id']}:0"),
                             (90, f"1:tk:h:{ticket['subject_token']}:0")):
            before = len(self.session.sent)
            await self.click(action, user_id=user)
            self.assertTrue(any(isinstance(m, SendPhoto) and m.photo == 'large' for m in self.session.sent[before:]))
            self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)

    async def test_ticket_photo_rejects_forwarded_album_and_long_caption(self):
        image = [PhotoSize(file_id='valid', file_unique_id='v', width=1, height=1)]
        origin = MessageOriginHiddenUser(type='hidden_user', date=datetime.now(timezone.utc), sender_user_name='X')
        await self.click('1:support:request', user_id=90)
        await self.send(None, user_id=90, photo=image, forward_origin=origin)
        await self.send(None, user_id=90, photo=image, media_group_id='album')
        await self.send(None, user_id=90, photo=image, caption='x' * 1001)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM tickets').fetchone()[0], 0)
        await self.send(None, user_id=90, photo=image, caption='x' * 1000)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.assertEqual(len(ticket['reason']), 1000)
        self.assertEqual(ticket['photo_file_id'], 'valid')

    async def test_complaint_photo_stays_hidden_from_subject(self):
        for user in (10, 11):
            self.store.save_profile(user, f'user{user}', '', '')
        await self.click('1:support:complaint:other', user_id=10)
        await self.send('@user11', user_id=10)
        image = [PhotoSize(file_id='complaint-photo', file_unique_id='c', width=1, height=1)]
        await self.send(None, user_id=10, photo=image, caption='Причина жалобы')
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.assertEqual(ticket['subject_id'], 11)
        before = len(self.session.sent)
        await self.click(f"1:mod:view:{ticket['id']}", user_id=1)
        self.assertTrue(any(isinstance(m, SendPhoto) and m.photo == 'complaint-photo' for m in self.session.sent[before:]))
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)
        await self.click(f"1:mod:reply:{ticket['id']}", user_id=1)
        await self.send('Уточнение', user_id=1)
        before = len(self.session.sent)
        await self.click(f"1:tk:v:{ticket['subject_token']}", user_id=11)
        self.assertFalse(any(isinstance(m, SendPhoto) for m in self.session.sent[before:]))
        self.assertNotIn('Причина жалобы', self.session.sent[-1].text)
        self.assertIn(ANONYMITY_REMINDER, self.session.sent[-1].text)

    async def test_staff_photo_delivery_retry_preserves_order(self):
        image = [PhotoSize(file_id='staff-photo', file_unique_id='s', width=1, height=1)]
        await self.click('1:support:request', user_id=90)
        await self.send('Вопрос', user_id=90)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.click(f"1:mod:reply:{ticket['id']}", user_id=1)
        await self.send(None, user_id=1, photo=image, caption='Ответ')
        now = datetime.now(timezone.utc) + timedelta(seconds=1)
        self.session.fail_target = 90
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 2)
        self.session.fail_target = None
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now + timedelta(seconds=30))
        sent = [m for m in self.session.sent[before:] if isinstance(m, (SendPhoto, SendMessage))]
        self.assertEqual([type(m) for m in sent], [SendPhoto, SendMessage])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    async def test_ticket_photo_draft_respects_closure_and_role_revocation(self):
        image = [PhotoSize(file_id='photo', file_unique_id='p', width=1, height=1)]
        await self.click('1:support:request', user_id=90)
        await self.send('Вопрос', user_id=90)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        await self.click(f"1:mod:reply:{ticket['id']}", user_id=9)
        self.store.db.execute('DELETE FROM moderators WHERE user_id=9')
        self.store.db.commit()
        await self.send(None, user_id=9, photo=image)
        self.assertIn('доступ недоступен', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 0)
        await self.click(f"1:tk:r:{ticket['subject_token']}", user_id=90)
        await self.click(f"1:mod:close:{ticket['id']}", user_id=1)
        await self.send(None, user_id=90, photo=image)
        self.assertIn('Диалог закрыт', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 0)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    async def test_admin_ticket_badge_counts_open_tickets(self):
        def ticket_button(message):
            return next((button for row in message.reply_markup.inline_keyboard for button in row
                         if button.callback_data == '1:mod:list:o:0'), None)

        await self.send('/menu', user_id=1)
        self.assertEqual(ticket_button(self.session.sent[-1]).text, '🎫 Жалобы и тикеты (0)')
        await self.send('/admin', user_id=1)
        self.assertEqual(ticket_button(self.session.sent[-1]).text, '🎫 Жалобы и тикеты (0)')
        for user in (10, 11):
            await self.click('1:support:request', user_id=user)
            await self.send('Вопрос', user_id=user)
        ticket = self.store.db.execute('SELECT id FROM tickets ORDER BY id').fetchone()[0]
        await self.send('/menu', user_id=1)
        self.assertEqual(ticket_button(self.session.sent[-1]).text, '🎫 Жалобы и тикеты (2)')
        await self.click(f'1:mod:close:{ticket}', user_id=1)
        await self.send('/admin', user_id=1)
        self.assertEqual(ticket_button(self.session.sent[-1]).text, '🎫 Жалобы и тикеты (1)')
        await self.click(f'1:mod:open:{ticket}', user_id=1)
        await self.send('/menu', user_id=1)
        self.assertEqual(ticket_button(self.session.sent[-1]).text, '🎫 Жалобы и тикеты (2)')
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        await self.send('/menu', user_id=9)
        self.assertEqual(ticket_button(self.session.sent[-1]).text, '🎫 Жалобы и тикеты')
        await self.send('/menu', user_id=90)
        self.assertIsNone(ticket_button(self.session.sent[-1]))
        self.assertTrue(self.store.reset(1, None))
        await self.send('/menu', user_id=1)
        button = next(button for row in self.session.sent[-1].reply_markup.inline_keyboard for button in row
                      if button.callback_data == '2:mod:list:o:0')
        self.assertEqual(button.text, '🎫 Жалобы и тикеты (0)')

    async def test_main_menu_shows_phase_count_and_only_own_recipient(self):
        now = datetime.now(timezone.utc)
        await self.send('/start', user_id=90)
        text = self.session.sent[-1].text
        self.assertIn('Фаза: Регистрация', text)
        self.assertIn('Участников в игре: 0', text)
        self.assertIn('Твой получатель: Не назначен', text)
        buttons = [button.text for row in self.session.sent[-1].reply_markup.inline_keyboard for button in row]
        self.assertNotIn('📊 Статистика', buttons)
        for user in (1, 2, 3, 4):
            self.store.save_profile(user, f'user{user}', '', '')
        await self.send('/menu', user_id=1)
        self.assertIn('Участников в игре: 4', self.session.sent[-1].text)
        self.assertIn('Твой получатель: Не назначен', self.session.sent[-1].text)
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(1, 2), (2, 3), (3, 4), (4, 1)])
        self.store.db.commit()
        await self.send('/menu', user_id=1)
        text = self.session.sent[-1].text
        self.assertIn('Фаза: Обмен подарками', text)
        self.assertIn('Твой получатель: @user2', text)
        self.assertNotIn('@user3', text)
        self.assertNotIn('@user4', text)
        await self.send('/menu', user_id=90)
        self.assertIn('Твой получатель: Не назначен', self.session.sent[-1].text)
        self.assertNotIn('@user', self.session.sent[-1].text)
        self.assertTrue(self.store.exclude(2, 'rules', 1, now))
        await self.click('1:menu', user_id=1)
        self.assertIn('Участников в игре: 3', self.session.sent[-1].text)
        self.assertIn('Твой получатель: @user3', self.session.sent[-1].text)
        await self.send('/menu', user_id=2)
        self.assertIn('Твой получатель: Не назначен', self.session.sent[-1].text)
        self.assertNotIn('@user', self.session.sent[-1].text)
        self.assertTrue(self.store.finish(1, now))
        await self.send('/menu', user_id=1)
        self.assertIn('Фаза: Игра завершена', self.session.sent[-1].text)
        self.assertIn('Твой получатель: @user3', self.session.sent[-1].text)
        await self.send('/stats', user_id=90)
        self.assertEqual(self.session.sent[-1].text, 'Участников в игре: 3')
        self.assertTrue(self.store.reset(1, None))
        await self.send('/menu', user_id=1)
        self.assertIn('Фаза: Регистрация', self.session.sent[-1].text)
        self.assertIn('Участников в игре: 0', self.session.sent[-1].text)
        self.assertIn('Твой получатель: Не назначен', self.session.sent[-1].text)

    async def test_main_menu_hides_blocked_recipient_after_confirmed_delivery(self):
        now = datetime.now(timezone.utc)
        for user in (1, 2, 3):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id,received_at) VALUES (?,?,?)',
                                  [(1, 2, now.isoformat()), (2, 3, None), (3, 1, None)])
        self.store.db.commit()
        self.assertTrue(self.store.exclude(2, 'rules', 1, now))
        await self.send('/menu', user_id=1)
        self.assertIn('Твой получатель: Подарок получен', self.session.sent[-1].text)
        self.assertNotIn('@user2', self.session.sent[-1].text)

    async def test_registration(self):
        await self.send('/start')
        self.assertIn('bitSanta', self.session.sent[-1].text)
        await self.click('1:reg:join')
        self.assertIn('токен', self.session.sent[-1].text)
        await self.send('/start join_1_wrong')
        await self.click('1:reg:join')
        self.assertIn('токен', self.session.sent[-1].text)
        await self.send('/start join_1_abcdefghijklmnop')
        self.assertIn(GIFT_BUDGET, self.session.sent[-1].text)
        await self.send('книга')
        self.assertEqual(self.store.count(), 0)
        await self.click('1:reg:accept')
        await self.send('книга')
        await self.send('печенье', username=None)
        self.assertEqual(self.store.count(), 0)
        await self.send('печенье')
        self.assertEqual(self.store.count(), 1)
        self.assertEqual(self.store.participant(10)['wishes'], 'книга')
        await self.click('1:reg:edit')
        await self.send('новое')
        await self.click('1:menu')
        self.assertEqual(self.store.participant(10)['wishes'], 'книга')
        await self.click('1:reg:edit')
        await self.send('новое')
        await self.send('еда')
        self.assertEqual(self.store.count(), 1)
        self.assertEqual(self.store.participant(10)['wishes'], 'новое')

    async def test_late_profile_rejected(self):
        await self.send('/start join_1_abcdefghijklmnop')
        await self.click('1:reg:accept')
        await self.send('книга')
        self.store.db.execute("UPDATE game SET drawn_at='2026-01-01'")
        self.store.db.commit()
        await self.send('печенье')
        self.assertEqual(self.store.count(), 0)

    async def test_skip_and_stale_buttons(self):
        await self.send('/start join_1_abcdefghijklmnop')
        consent_id = self.session.last_message_id
        await self.click('1:reg:accept', message_id=consent_id + 100)
        await self.send('книга')
        self.assertEqual(self.store.count(), 0)
        await self.click('1:reg:accept', message_id=consent_id)
        wishes_id = self.session.last_message_id
        stale_skip = next(b.callback_data for row in self.session.messages[(10, wishes_id)].reply_markup.inline_keyboard
                          for b in row if b.callback_data.startswith('1:reg:skip:wishes|'))
        await self.send('x' * 801)
        self.assertIn('до 800 символов', self.session.sent[-1].text)
        self.assertIn('Расскажи о своих пожеланиях (вишлист).', self.session.sent[-1].text)
        await self.click(stale_skip, message_id=wishes_id)
        await self.send('книга')
        await self.click('1:reg:skip:exclusions')
        self.assertEqual(self.store.participant(10)['wishes'], 'книга')
        self.assertEqual(self.store.participant(10)['exclusions'], '')

    async def test_budget_and_cancel_across_profile_screens(self):
        await self.click('1:rules')
        self.assertIn(GIFT_BUDGET, self.session.sent[-1].text)
        self.assertEqual(self.session.sent[-1].parse_mode, 'Markdown')
        for expected in ('После жеребьёвки бот сообщит',
                         'можно отменить участие', 'Пиши получателю только через бота',
                         'После отметки можешь по желанию раскрыть свой ник', 'напиши в поддержку',
                         'бот по возможности соединит его Санту с его получателем',
                         'Правила могут дополняться'):
            self.assertIn(expected, self.session.sent[-1].text)
        self.assertNotIn('Регистрация продлится до', self.session.sent[-1].text)
        self.assertNotIn('13 декабря', self.session.sent[-1].text)
        rules = self.session.sent[-1].text
        await self.send('/start join_1_abcdefghijklmnop')
        self.assertIn('чрезвычайная ситуация', self.session.sent[-1].text)
        self.assertIn(GIFT_BUDGET, self.session.sent[-1].text)
        self.assertTrue(self.session.sent[-1].text.endswith(rules))
        self.assertEqual(self.session.sent[-1].parse_mode, 'Markdown')
        await self.click('1:menu')
        await self.send('книга')
        self.assertEqual(self.store.count(), 0)
        await self.send('/start join_1_abcdefghijklmnop')
        await self.click('1:reg:accept')
        self.assertEqual(self.session.sent[-1].text, 'Расскажи о своих пожеланиях (вишлист).')
        await self.send('  книга  ')
        self.assertEqual(self.session.sent[-1].text, 'Что не стоит дарить (банлист)? Например, сладости, печенье или любая еда.')
        await self.send('  печенье  ')
        self.assertEqual(self.store.participant(10)['wishes'], 'книга')
        self.assertEqual(self.store.participant(10)['exclusions'], 'печенье')
        await self.click('1:reg:edit')
        self.assertEqual(self.session.sent[-1].text, 'Расскажи о своих пожеланиях (вишлист).')
        await self.send('новое')
        self.assertEqual(self.session.sent[-1].text, 'Что не стоит дарить (банлист)? Например, сладости, печенье или любая еда.')
        await self.send('еда')
        self.assertEqual(self.store.participant(10)['exclusions'], 'еда')

    async def test_old_invitation_and_button(self):
        self.store.db.execute('UPDATE game SET round_id=2')
        self.store.db.commit()
        await self.send('/start join_1_abcdefghijklmnop')
        await self.click('2:reg:join')
        self.assertIn('токен', self.session.sent[-1].text)
        await self.click('1:reg:accept')
        self.assertIn('прошлой игре', self.session.sent[-1].text)

    async def test_admin_draw_confirmation(self):
        await self.click('1:admin:draw', user_id=1)
        self.assertIn('минимум 2', self.session.sent[-1].text)
        self.store.save_profile(1, 'user1', 'книга', 'печенье')
        await self.click('1:admin:draw', user_id=1)
        self.assertIn('минимум 2', self.session.sent[-1].text)
        self.store.save_profile(2, 'user2', 'книга', 'печенье')
        await self.click('1:admin:draw', user_id=10)
        self.assertIsNone(self.store.game()['drawn_at'])
        await self.click('1:admin:draw', user_id=1)
        confirmation = self.session.last_message_id
        await self.click('1:admin:draw:confirm', user_id=1, message_id=confirmation + 100)
        self.assertIsNone(self.store.game()['drawn_at'])
        await self.click('1:admin:draw:confirm', user_id=1, message_id=confirmation)
        self.assertIsNotNone(self.store.game()['drawn_at'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 2)
        await self.click('1:admin:draw', user_id=1)
        self.assertIn('уже состоялась', self.session.sent[-1].text)

    async def test_timer_and_delivery_isolation(self):
        now = datetime(2026, 12, 20, 15, tzinfo=timezone.utc)
        settings = SimpleNamespace(draw_at=now)
        lock = asyncio.Lock()
        self.store.save_profile(1, 'user1', 'wish1', '')
        await process_cycle(self.store, settings, self.bot, lock, now - timedelta(seconds=1))
        await process_cycle(self.store, settings, self.bot, lock, now)
        self.assertIsNone(self.store.game()['drawn_at'])
        self.store.save_profile(2, 'user2', 'wish2', '')
        class FakeBot:
            def __init__(self):
                self.sent = []
                self.fail = True
            async def send_message(self, chat_id, text, reply_markup):
                if chat_id == 1 and self.fail:
                    raise TelegramNetworkError(method=SendMessage(chat_id=chat_id, text=text), message='offline')
                self.sent.append((chat_id, text))
        bot = FakeBot()
        await process_cycle(self.store, settings, bot, lock, now)
        self.assertEqual({item[0] for item in bot.sent}, {2})
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 1)
        bot.fail = False
        await process_cycle(self.store, settings, bot, lock, now + timedelta(seconds=29))
        self.assertEqual(len(bot.sent), 1)
        await process_cycle(self.store, settings, bot, lock, now + timedelta(seconds=30))
        self.assertEqual({item[0] for item in bot.sent}, {1, 2})
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    async def test_delivery_preserves_order_for_delayed_chat(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        for i in range(1, 4):
            self.store.save_profile(i, f'user{i}', f'wish{i}', '')
        self.store.draw(now)
        edge = self.store.db.execute('SELECT id FROM assignments WHERE santa_id=1').fetchone()[0]
        self.store.db.execute('INSERT INTO outbox(target_id,kind,assignment_id,not_before) VALUES (?,?,?,?)',
                              (1, 'draw', edge, now.isoformat()))
        self.store.db.commit()
        class FakeBot:
            def __init__(self):
                self.fail = True
                self.sent = []
            async def send_message(self, chat_id, text, reply_markup):
                if chat_id == 1 and self.fail:
                    raise TelegramNetworkError(method=SendMessage(chat_id=chat_id, text=text), message='offline')
                self.sent.append((chat_id, text))
        bot = FakeBot()
        lock = asyncio.Lock()
        settings = SimpleNamespace(draw_at=None)
        await process_cycle(self.store, settings, bot, lock, now)
        self.assertCountEqual([x[0] for x in bot.sent], [2, 3])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox WHERE target_id=1').fetchone()[0], 2)
        bot.fail = False
        await process_cycle(self.store, settings, bot, lock, now + timedelta(seconds=30))
        self.assertEqual([x[0] for x in bot.sent[2:]], [1, 1])
        for user, text in bot.sent:
            recipient = self.store.db.execute('''SELECT p.username FROM assignments a
                JOIN participants p ON p.user_id=a.recipient_id WHERE a.santa_id=?''', (user,)).fetchone()[0]
            self.assertIn('@' + recipient, text)
            self.assertEqual(text.count('@'), 1)

    async def test_anonymous_conversation_and_stale_edge(self):
        now = datetime.now(timezone.utc)
        for i in range(1, 4):
            self.store.save_profile(i, f'user{i}', 'книга', '')
        self.store.draw(now)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        recipient = edge['recipient_id']
        edge_id = edge['id']
        await self.click(f'1:chat:recipient:{edge_id:x}', user_id=1)
        origin = MessageOriginHiddenUser(type='hidden_user', date=now, sender_user_name='Somebody')
        await self.send('пересланное', user_id=1, forward_origin=origin)
        await self.send(None, user_id=1, contact=Contact(phone_number='123', first_name='A'))
        self.assertFalse(any(isinstance(x, SendMessage) and x.chat_id == recipient for x in self.session.sent))
        await self.send('Встречаемся у входа?', user_id=1)
        to_recipient = [x for x in self.session.sent if isinstance(x, SendMessage) and x.chat_id == recipient]
        self.assertEqual(len(to_recipient), 1)
        self.assertEqual(to_recipient[0].text, '🎅 Сообщение от твоего Санты\n\nВстречаемся у входа?')
        self.assertNotIn('@', to_recipient[0].text)
        await self.click(f'1:chat:santa:{edge_id:x}', user_id=recipient)
        await self.send('Да, после пары', user_id=recipient)
        sent = [x for x in self.session.sent if isinstance(x, SendMessage) and 'Да, после пары' in x.text]
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0].chat_id, 1)
        self.assertEqual(sent[0].text, '🎁 Сообщение от твоего получателя\n\nДа, после пары')
        await self.click(f'1:chat:recipient:{edge_id:x}', user_id=1)
        self.store.db.execute('DELETE FROM assignments WHERE id=?', (edge_id,))
        self.store.db.commit()
        await self.send('старый адресат', user_id=1)
        self.assertFalse(any(isinstance(x, SendMessage) and 'старый адресат' in x.text for x in self.session.sent))

    async def test_gift_readiness_reveal_and_receipt(self):
        now = datetime.now(timezone.utc)
        for i in range(1, 4):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(now)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        eid, recipient = edge['id'], edge['recipient_id']
        async def click_gift(action, revision=None, user=1, message_id=None):
            data = '1:gift:confirm' if action == 'confirm' else f"1:gift:{action}:{eid:x}" + (f':{revision:x}' if revision is not None else '')
            await self.click(data, user_id=user, message_id=message_id)
        def state():
            return self.store.db.execute('SELECT * FROM assignments WHERE id=?', (eid,)).fetchone()
        await click_gift('received', user=recipient)
        self.assertIsNone(state()['received_at'])
        await click_gift('confirm', 0)
        self.assertEqual(state()['revealed'], 0)
        await click_gift('ready', 0)
        await click_gift('ready', 0)
        self.assertEqual(state()['revision'], 1)
        await click_gift('unready', 1)
        await click_gift('received', user=recipient)
        self.assertIsNone(state()['received_at'])
        await click_gift('ready', 2)
        await click_gift('reveal', 3)
        confirmation = self.session.last_message_id
        await self.click('1:menu', user_id=1)
        await click_gift('confirm', 3, message_id=confirmation)
        self.assertEqual(state()['revealed'], 0)
        await click_gift('reveal', 3)
        confirmation = self.session.last_message_id
        await click_gift('confirm', 3, message_id=confirmation)
        await click_gift('confirm', 3, message_id=confirmation)
        self.assertEqual(state()['revealed'], 1)
        await click_gift('unready', 4)
        await self.click('1:incoming', user_id=recipient)
        self.assertIn('@user1', self.session.sent[-1].text)
        await click_gift('ready', 5)
        await click_gift('received', user=recipient)
        self.assertIsNotNone(state()['received_at'])
        revision = state()['revision']
        await click_gift('received', user=recipient)
        await click_gift('unready', revision)
        self.assertEqual(state()['revision'], revision)
        kinds = [row[0] for row in self.store.db.execute(
            'SELECT kind FROM outbox WHERE assignment_id=? AND kind != ?', (eid, 'draw'))]
        self.assertEqual(kinds, ['ready', 'unready', 'ready', 'reveal', 'unready', 'ready'])
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        reveals = [x for x in self.session.sent if isinstance(x, SendMessage)
                   and x.chat_id == recipient and x.text == '🎅 Твой Тайный Санта — @user1']
        self.assertEqual(len(reveals), 1)

    async def test_admin_exclusion_relinks_and_notifies_only_neighbors(self):
        now = datetime.now(timezone.utc)
        for i in range(1, 5):
            self.store.save_profile(i, f'user{i}', f'wish{i}', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(1, 2), (2, 3), (3, 4), (4, 1)])
        self.store.db.commit()
        old = self.store.db.execute('SELECT id FROM assignments WHERE santa_id=1').fetchone()[0]
        await self.click(f'1:chat:recipient:{old:x}', user_id=1)
        await self.click('1:admin:ban', user_id=1)
        await self.send('@USER2', user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        confirmation = self.session.last_message_id
        await self.click('1:admin:ban:confirm:no', user_id=1, message_id=confirmation)
        await self.click('1:admin:ban:confirm:no', user_id=1, message_id=confirmation)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        self.assertEqual(edge['recipient_id'], 3)
        self.assertNotEqual(edge['id'], old)
        self.assertEqual(self.store.count(), 3)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        sent = [x for x in self.session.sent[before:] if isinstance(x, SendMessage)]
        self.assertCountEqual([x.chat_id for x in sent], [1, 2, 3])
        to_santa = next(x for x in sent if x.chat_id == 1)
        to_recipient = next(x for x in sent if x.chat_id == 3)
        self.assertIn('@user3', to_santa.text)
        self.assertIn('новый Тайный Санта', to_recipient.text)
        self.assertNotIn('@user1', to_recipient.text)

    async def test_admin_can_exclude_by_username_in_every_phase(self):
        now = datetime.now(timezone.utc)
        for phase in ('registration', 'exchange', 'ended'):
            with self.subTest(phase=phase):
                round_id = self.store.game()['round_id']
                prefix = f'{round_id:x}:'
                for user in (2, 3, 4):
                    self.store.save_profile(user, f'user{user}', '', '')
                if phase != 'registration':
                    self.assertEqual(self.store.draw(now), 'ok')
                if phase == 'ended':
                    self.assertTrue(self.store.finish(round_id, now))
                before = [tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')]
                await self.send('/admin', user_id=1)
                labels = [button.text for row in self.session.sent[-1].reply_markup.inline_keyboard for button in row]
                self.assertIn('🚫 Исключить участника', labels)
                await self.click(prefix + 'admin:ban', user_id=9)
                await self.send('user2', user_id=9)
                self.assertIsNone(self.store.participant(2)['blocked_at'])
                await self.click(prefix + 'admin:ban', user_id=1)
                await self.send('@USER2' if phase == 'exchange' else 'UsEr2', user_id=1)
                self.assertIn('@user2', self.session.sent[-1].text)
                await self.click(prefix + 'admin:ban:reason:rules', user_id=1)
                confirmation = self.session.last_message_id
                await self.click(prefix + 'admin:ban:confirm:no', user_id=1, message_id=confirmation)
                self.assertIsNotNone(self.store.participant(2)['blocked_at'])
                self.assertEqual(self.store.count(), 2)
                after = [tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')]
                if phase in ('registration', 'ended'):
                    self.assertEqual(after, before)
                else:
                    self.assertTrue(all(2 not in (row[1], row[2]) for row in after))
                if phase != 'ended':
                    await self.click(prefix + 'admin:ban:confirm:no', user_id=1, message_id=confirmation)
                    self.assertEqual(self.store.count(), 2)
                self.assertTrue(self.store.reset(round_id, None))

    async def test_menu_and_help_commands(self):
        await self.send('/start join_1_abcdefghijklmnop')
        await self.click('1:reg:accept')
        await self.send('книга')
        await self.send('/menu')
        self.assertIn('🎄 bitSanta', self.session.sent[-1].text)
        await self.send('печенье')
        self.assertEqual(self.store.count(), 0)
        await self.send('/help')
        text = self.session.sent[-1].text
        self.assertIn('/menu', text)
        self.assertIn('/help', text)
        self.assertIn('/support', text)
        self.assertNotIn('/admin', text)
        await self.send('/help', user_id=1)
        self.assertIn('/admin', self.session.sent[-1].text)
        self.assertIn('/mod', self.session.sent[-1].text)

    async def test_exclusion_confirmation_uses_current_phase(self):
        now = datetime.now(timezone.utc)
        for user in (2, 3, 4, 5):
            self.store.save_profile(user, f'user{user}', '', '')
        await self.click('1:admin:ban', user_id=1)
        await self.send('user2', user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        confirmation = self.session.last_message_id
        self.assertEqual(self.store.draw(now), 'ok')
        await self.click('1:admin:ban:confirm:no', user_id=1, message_id=confirmation)
        self.assertIsNotNone(self.store.participant(2)['blocked_at'])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM assignments').fetchone()[0], 3)

    async def test_moderator_grant_and_revoke(self):
        await self.click('1:admin:mods:add', user_id=2)
        await self.send('3', user_id=2)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM moderators').fetchone()[0], 0)
        await self.click('1:admin:mods:add', user_id=1)
        await self.send('١٢', user_id=1)
        await self.send('4503599627370496', user_id=1)
        await self.send('1', user_id=1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM moderators').fetchone()[0], 0)
        await self.send('2', user_id=1)
        await self.click('1:admin:mods:add', user_id=1)
        await self.send('2', user_id=1)
        await self.click('1:admin:mods:add', user_id=1)
        await self.send('3', user_id=1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM moderators').fetchone()[0], 2)
        await self.click('1:admin:mods:revoke:2', user_id=1)
        confirmation = self.session.last_message_id
        await self.click('1:admin:mods:confirm', user_id=1, message_id=confirmation + 100)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM moderators').fetchone()[0], 2)
        await self.click('1:admin:mods:confirm', user_id=1, message_id=confirmation)
        await self.click('1:admin:mods:confirm', user_id=1, message_id=confirmation)
        self.assertEqual([x[0] for x in self.store.db.execute('SELECT user_id FROM moderators')], [3])

    async def test_support_complaint_moderation_dialog_and_revocation(self):
        now = datetime.now(timezone.utc)
        for i in (10, 11, 12):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(10, 11), (11, 12), (12, 10)])
        self.store.db.executemany('INSERT INTO moderators(user_id) VALUES (?)', [(2,), (3,)])
        self.store.db.commit()
        await self.click('1:support:complaint:recipient', user_id=10)
        before = len(self.session.sent)
        await self.send('Пишет напрямую', user_id=10)
        outputs = [m for m in self.session.sent[before:] if isinstance(m, (SendMessage, EditMessageText))]
        self.assertEqual([(m.chat_id, m.text) for m in outputs], [(10, 'Жалоба сохранена')])
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.assertEqual(ticket['subject_id'], 11)
        token, tid = ticket['subject_token'], ticket['id']
        await self.click(f'1:tk:v:{token}', user_id=11)
        await self.click(f'1:mod:view:{tid}', user_id=2)
        self.assertIn('Пишет напрямую', self.session.sent[-1].text)
        self.assertNotIn('@user11', self.session.sent[-1].text)
        for moderator, text in [(2, 'Уточни, пожалуйста, что произошло'), (3, 'Второй ответ')]:
            await self.click(f'1:mod:reply:{tid}', user_id=moderator)
            await self.send(text, user_id=moderator)
            self.assertIn('поставлен на доставку', self.session.sent[-1].text)
        await self.click(f'1:tk:r:{token}', user_id=99)
        await self.send('посторонний', user_id=99)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 2)
        before = len(self.session.sent)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        pushed = [m for m in self.session.sent[before:] if isinstance(m, SendMessage)]
        self.assertEqual([m.chat_id for m in pushed], [11, 11])
        self.assertTrue(all('Пишет напрямую' not in m.text and 'user10' not in m.text for m in pushed))
        await self.click(f'1:tk:v:{token}', user_id=11)
        self.assertNotIn('Пишет напрямую', self.session.sent[-1].text)
        await self.click(f'1:tk:r:{token}', user_id=11)
        await self.send('Мой ответ', user_id=11)
        await self.click(f'1:mod:h:{tid}:0', user_id=3)
        self.assertIn('Мой ответ', self.session.sent[-1].text)
        await self.click(f'1:mod:reply:{tid}', user_id=2)
        await self.click(f'1:mod:close:{tid}', user_id=3)
        await self.send('после закрытия', user_id=2)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 3)
        await self.click(f'1:mod:open:{tid}', user_id=1)
        await self.click(f'1:mod:reply:{tid}', user_id=2)
        self.store.db.execute('DELETE FROM moderators WHERE user_id=2')
        self.store.db.commit()
        await self.send('после отзыва', user_id=2)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 3)
        await self.click(f'1:admin:ban:t:{tid}', user_id=1)
        self.assertIn(f'тикета №{tid}', self.session.sent[-1].text)
        self.assertNotIn('@user11', self.session.sent[-1].text)
        self.assertNotIn('11', self.session.sent[-1].text)

    async def test_unregistered_support_request_and_changed_complaint(self):
        await self.send('/support', user_id=90, username=None)
        await self.click('1:support:request', user_id=90, username=None)
        await self.send('Нужна помощь', user_id=90, username=None)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.assertEqual(ticket['subject_id'], 90)
        await self.click(f"1:tk:v:{ticket['subject_token']}", user_id=90)
        self.assertIn('Нужна помощь', self.session.sent[-1].text)
        for i in (10, 11, 12):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (datetime.now(timezone.utc).isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(10, 11), (11, 12), (12, 10)])
        self.store.db.commit()
        await self.click('1:support:complaint:recipient', user_id=10)
        self.store.db.execute('DELETE FROM assignments WHERE santa_id=10')
        self.store.db.commit()
        await self.send('старая связь', user_id=10)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM tickets').fetchone()[0], 1)

    async def test_finish_results_and_support_after_game(self):
        await self.click('1:admin:finish', user_id=1)
        self.assertIn('Сначала', self.session.sent[-1].text)
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (datetime.now(timezone.utc).isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(1, 2), (2, 3), (3, 1)])
        self.store.db.commit()
        a = self.store.db.execute('SELECT id FROM assignments WHERE santa_id=1').fetchone()[0]
        b = self.store.db.execute('SELECT id FROM assignments WHERE santa_id=2').fetchone()[0]
        c = self.store.db.execute('SELECT id FROM assignments WHERE santa_id=3').fetchone()[0]
        await self.click(f'1:gift:ready:{a:x}:0', user_id=1)
        await self.click(f'1:gift:received:{a:x}', user_id=2)
        await self.click(f'1:gift:ready:{b:x}:0', user_id=2)
        await self.click(f'1:chat:recipient:{c:x}', user_id=3)
        await self.click('1:support:request', user_id=90)
        await self.send('Вопрос', user_id=90)
        tid = self.store.db.execute('SELECT id FROM tickets').fetchone()[0]
        await self.click(f'1:mod:reply:{tid}', user_id=1)
        await self.send('Ответ', user_id=1)
        await self.click('1:admin:finish', user_id=1)
        cancelled = self.session.last_message_id
        await self.click('1:menu', user_id=1)
        await self.click('1:admin:finish:confirm', user_id=1, message_id=cancelled)
        self.assertIsNone(self.store.game()['ended_at'])
        await self.click('1:admin:finish', user_id=1)
        confirm = self.session.last_message_id
        await self.click('1:admin:finish:confirm', user_id=1, message_id=confirm)
        self.assertIn('1 из 3', self.session.sent[-1].text)
        self.assertNotIn('@user1', self.session.sent[-1].text)
        self.assertIn('@user2', self.session.sent[-1].text)
        self.assertIn('@user3', self.session.sent[-1].text)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='ticket_staff'").fetchone()[0], 1)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM outbox WHERE kind='ready'").fetchone()[0], 0)
        await self.send('уже поздно', user_id=3)
        self.assertFalse(any(isinstance(m, SendMessage) and 'уже поздно' in m.text for m in self.session.sent))
        await self.click(f'1:gift:ready:{c:x}:0', user_id=3)
        self.assertEqual(self.store.db.execute('SELECT ready FROM assignments WHERE id=?', (c,)).fetchone()[0], 0)
        await self.click('1:admin:finish', user_id=1)
        self.assertIn('1 из 3', self.session.sent[-1].text)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        self.assertTrue(any(isinstance(m, SendMessage) and m.chat_id == 90 and 'Ответ' in m.text for m in self.session.sent))

    async def test_all_gifts_confirmed_results(self):
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.db.execute('UPDATE game SET drawn_at=?, ended_at=?', ('2026-01-01', '2026-01-02'))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id,received_at) VALUES (?,?,?)',
                                  [(1, 2, '2026-01-02'), (2, 3, '2026-01-02'), (3, 1, '2026-01-02')])
        self.store.db.commit()
        await self.click('1:admin:finish', user_id=1)
        self.assertIn('Получение всех подарков подтверждено.', self.session.sent[-1].text)

    async def test_reset_clears_state_forms_and_old_buttons(self):
        now = datetime.now(timezone.utc)
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(now)
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        await self.click('1:support:request', user_id=90)
        await self.send('Вопрос', user_id=90)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        token, tid = ticket['subject_token'], ticket['id']
        await self.click(f'1:mod:reply:{tid}', user_id=9)
        await self.send('Ответ', user_id=9)
        await self.click(f'1:tk:r:{token}', user_id=90)
        await self.click('1:admin:reset', user_id=1)
        old_confirm = self.session.last_message_id
        await self.click('1:menu', user_id=1)
        await self.click('1:admin:reset:confirm', user_id=1, message_id=old_confirm)
        self.assertEqual(self.store.game()['round_id'], 1)
        await self.click('1:admin:reset', user_id=1)
        confirm = self.session.last_message_id
        await self.click('1:admin:reset:confirm', user_id=1, message_id=confirm)
        self.assertEqual(self.store.game()['round_id'], 2)
        for table in ('outbox', 'ticket_messages', 'tickets', 'assignments', 'participants'):
            self.assertEqual(self.store.db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0], 0)
        self.assertEqual(self.store.db.execute('SELECT user_id FROM moderators').fetchone()[0], 9)
        await self.send('старый черновик', user_id=90)
        await self.click(f'1:tk:r:{token}', user_id=90)
        self.assertIn('прошлой игре', self.session.sent[-1].text)
        await self.click('1:admin:reset:confirm', user_id=1, message_id=confirm)
        self.assertEqual(self.store.game()['round_id'], 2)
        await self.send('/start join_1_abcdefghijklmnop', user_id=10)
        await self.click('2:reg:join', user_id=10)
        self.assertIn('токен', self.session.sent[-1].text)
        await self.send('/mod', user_id=9)
        self.assertIn('Тикетов нет', self.session.sent[-1].text)

    async def test_reset_retires_automatic_draw_time(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        self.assertTrue(self.store.reset(1, now))
        for i in range(1, 4):
            self.store.save_profile(i, f'user{i}', '', '')
        await process_cycle(self.store, SimpleNamespace(draw_at=now), self.bot, asyncio.Lock(), now + timedelta(seconds=5))
        self.assertIsNone(self.store.game()['drawn_at'])
        await process_cycle(self.store, SimpleNamespace(draw_at=now + timedelta(seconds=1)), self.bot,
                            asyncio.Lock(), now + timedelta(seconds=5))
        self.assertIsNotNone(self.store.game()['drawn_at'])

    async def test_exclusion_chain_with_old_chat_and_ticket(self):
        now = datetime.now(timezone.utc)
        for i in (10, 11, 12, 13):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(10, 11), (11, 12), (12, 13), (13, 10)])
        self.store.db.commit()
        old = self.store.db.execute('SELECT id FROM assignments WHERE santa_id=10').fetchone()[0]
        await self.click(f'1:chat:recipient:{old:x}', user_id=10)
        await self.click('1:admin:ban', user_id=1)
        await self.send('11', user_id=1)
        await self.click('1:admin:ban:reason:unavailable', user_id=1)
        confirm = self.session.last_message_id
        await self.click('1:admin:ban:confirm:no', user_id=1, message_id=confirm)
        await self.send('только старому адресату', user_id=10)
        self.assertFalse(any(isinstance(m, SendMessage) and 'только старому адресату' in m.text for m in self.session.sent))
        await self.click(f'1:gift:ready:{old:x}:0', user_id=10)
        self.assertEqual(self.store.count(), 3)
        await self.send('/stats', user_id=11)
        self.assertEqual(self.session.sent[-1].text, 'Участников в игре: 3')
        await self.send('/support', user_id=11)
        self.assertIn('Выбери тип', self.session.sent[-1].text)
        await self.click('1:support:complaint:other', user_id=13)
        await self.send('@USER12', user_id=13)
        await self.send('Нарушение', user_id=13)
        tid = self.store.db.execute('SELECT id FROM tickets').fetchone()[0]
        await self.click(f'1:admin:ban:t:{tid}', user_id=1)
        self.assertNotIn('@user12', self.session.sent[-1].text)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        confirm = self.session.last_message_id
        await self.click('1:admin:ban:confirm:no', user_id=1, message_id=confirm)
        edges = {(r['santa_id'], r['recipient_id']) for r in self.store.db.execute('SELECT * FROM assignments')}
        self.assertEqual(edges, {(10, 13), (13, 10)})
        await self.click('1:admin:ban', user_id=1)
        await self.send('13', user_id=1)
        await self.click('1:admin:ban:reason:rules', user_id=1)
        confirm = self.session.last_message_id
        await self.click('1:admin:ban:confirm:no', user_id=1, message_id=confirm)
        self.assertEqual(self.store.count(), 1)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM assignments').fetchone()[0], 0)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM tickets').fetchone()[0], 1)

    async def test_complaint_lookup_rules_and_other_party(self):
        for uid, name in [(10, 'same'), (11, 'same'), (12, 'other')]:
            self.store.save_profile(uid, name, '', '')
        await self.click('1:support:complaint:other', user_id=10)
        for bad in ('@missing', '@same'):
            await self.send(bad, user_id=10)
            self.assertIn('Проверь ник', self.session.sent[-1].text)
        await self.send('@OtHeR', user_id=10)
        await self.send('текст жалобы', user_id=10)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.assertEqual(ticket['subject_id'], 12)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 0)

    async def test_reveal_after_receipt(self):
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(datetime.now(timezone.utc))
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        eid, recipient = edge['id'], edge['recipient_id']
        await self.click(f'1:gift:ready:{eid:x}:0', user_id=1)
        await self.click(f'1:gift:received:{eid:x}', user_id=recipient)
        await self.click(f'1:gift:reveal:{eid:x}:2', user_id=1)
        confirm = self.session.last_message_id
        await self.click('1:gift:confirm', user_id=1, message_id=confirm)
        self.assertEqual(self.store.db.execute('SELECT revealed FROM assignments WHERE id=?', (eid,)).fetchone()[0], 1)

    async def test_permanent_delivery_error_drops_only_one_chat(self):
        now = datetime.now(timezone.utc)
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(now)
        class FakeBot:
            def __init__(self):
                self.sent = []
            async def send_message(self, chat_id, text, reply_markup):
                if chat_id == 1:
                    raise TelegramForbiddenError(method=SendMessage(chat_id=chat_id, text=text), message='forbidden')
                self.sent.append(chat_id)
        bot = FakeBot()
        with self.assertLogs(level='WARNING') as logs:
            await process_cycle(self.store, SimpleNamespace(draw_at=None), bot, asyncio.Lock(), now)
        self.assertCountEqual(bot.sent, [2, 3])
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
        self.assertIn('TelegramForbiddenError', logs.output[0])

    async def test_late_registration_callbacks_and_large_chat_id(self):
        await self.send('/start join_1_abcdefghijklmnop')
        self.store.db.execute("UPDATE game SET drawn_at='2026-01-01'")
        self.store.db.commit()
        await self.click('1:reg:accept')
        self.assertIn('закрыты', self.session.sent[-1].text)
        await self.click('1:reg:skip:wishes')
        self.assertIn('закрыты', self.session.messages[(10, self.session.latest[10])].text)
        await self.click('1:chat:recipient:ffffffffffffffff')

    async def test_complaint_about_santa_visibility_and_reply(self):
        now = datetime.now(timezone.utc)
        for i in (10, 11, 12):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (now.isoformat(),))
        self.store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                  [(10, 11), (11, 12), (12, 10)])
        self.store.db.commit()
        await self.click('1:support:complaint:santa', user_id=10)
        await self.send('жалоба без имени', user_id=10)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        self.assertEqual(ticket['subject_id'], 12)
        token, tid = ticket['subject_token'], ticket['id']
        await self.click('1:tk:list:0', user_id=12)
        self.assertEqual(self.session.sent[-1].text, 'Диалогов нет')
        await self.click(f'1:mod:reply:{tid}', user_id=1)
        await self.send('Ответ', user_id=1)
        await self.click('1:tk:list:0', user_id=12)
        self.assertEqual(self.session.sent[-1].text, 'Сообщения модерации')
        await self.click(f'1:tk:v:{token}', user_id=12)
        self.assertNotIn('жалоба без имени', self.session.sent[-1].text)
        await self.click(f'1:tk:r:{token}', user_id=10)
        await self.send('заявитель не участник диалога', user_id=10)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 1)

    async def test_persistent_draw_delivery_and_retired_time(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'game.sqlite3')
            store = GameStore(path)
            for i in (1, 2, 3):
                store.save_profile(i, f'user{i}', '', '')
            self.assertEqual(store.draw(now), 'ok')
            store.close()
            store = GameStore(path)
            try:
                await process_cycle(store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now)
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM assignments').fetchone()[0], 3)
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
                self.assertTrue(store.reset(1, now))
            finally:
                store.close()
            store = GameStore(path)
            try:
                for i in (1, 2, 3):
                    store.save_profile(i, f'user{i}', '', '')
                await process_cycle(store, SimpleNamespace(draw_at=now), self.bot,
                                    asyncio.Lock(), now + timedelta(seconds=5))
                self.assertIsNone(store.game()['drawn_at'])
                self.assertEqual(store.draw(now + timedelta(seconds=5)), 'ok')
            finally:
                store.close()

    async def test_retry_after_does_not_block_other_chats(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(now)
        class FakeBot:
            def __init__(self):
                self.fail = True
                self.sent = []
            async def send_message(self, chat_id, text, reply_markup):
                if chat_id == 1 and self.fail:
                    raise TelegramRetryAfter(method=SendMessage(chat_id=chat_id, text=text), message='flood', retry_after=12)
                self.sent.append(chat_id)
        bot = FakeBot()
        lock = asyncio.Lock()
        await process_cycle(self.store, SimpleNamespace(draw_at=None), bot, lock, now)
        self.assertCountEqual(bot.sent, [2, 3])
        bot.fail = False
        await process_cycle(self.store, SimpleNamespace(draw_at=None), bot, lock, now + timedelta(seconds=11))
        self.assertCountEqual(bot.sent, [2, 3])
        await process_cycle(self.store, SimpleNamespace(draw_at=None), bot, lock, now + timedelta(seconds=12))
        self.assertCountEqual(bot.sent, [1, 2, 3])

    async def test_results_pagination_and_empty(self):
        self.store.db.execute("UPDATE game SET drawn_at='2026-01-01', ended_at='2026-01-02'")
        self.store.db.commit()
        await self.click('1:admin:results:0', user_id=1)
        self.assertIn('Нет назначений для итогов', self.session.sent[-1].text)
        self.store.db.execute('UPDATE game SET drawn_at=NULL, ended_at=NULL')
        self.store.db.commit()
        for i in range(1, 33):
            self.store.save_profile(i, f'user{i:02}', '', '')
        self.store.draw(datetime.now(timezone.utc))
        self.store.finish(1, datetime.now(timezone.utc))
        await self.click('1:admin:results:0', user_id=1)
        self.assertEqual(self.session.sent[-1].text.count('@'), 30)
        await self.click('1:admin:results:1', user_id=1)
        self.assertEqual(self.session.sent[-1].text.count('@'), 2)
        before = len(self.session.sent)
        await self.click('1:admin:results:0', user_id=2)
        self.assertFalse(any(isinstance(m, SendMessage) for m in self.session.sent[before:]))

    async def test_support_text_limits_and_forwarded_messages(self):
        await self.click('1:support:request', user_id=90)
        origin = MessageOriginHiddenUser(type='hidden_user', date=datetime.now(timezone.utc), sender_user_name='X')
        await self.send('пересланное', user_id=90, forward_origin=origin)
        await self.send(' ', user_id=90)
        await self.send('x' * 1001, user_id=90)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM tickets').fetchone()[0], 0)
        await self.send('x' * 1000, user_id=90)
        self.assertEqual(self.store.db.execute('SELECT length(reason) FROM tickets').fetchone()[0], 1000)

    async def test_ready_unready_delivery_order_after_retry(self):
        now = datetime.now(timezone.utc)
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(now)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        self.store.db.execute('DELETE FROM outbox')
        self.store.db.commit()
        self.assertTrue(self.store.gift_action('ready', edge['id'], 1, 0, now))
        self.assertTrue(self.store.gift_action('unready', edge['id'], 1, 1, now))
        recipient = edge['recipient_id']
        class FakeBot:
            def __init__(self):
                self.fail = True
                self.texts = []
            async def send_message(self, chat_id, text, reply_markup):
                if self.fail:
                    raise TelegramNetworkError(method=SendMessage(chat_id=chat_id, text=text), message='offline')
                self.texts.append((chat_id, text))
        bot = FakeBot()
        lock = asyncio.Lock()
        settings = SimpleNamespace(draw_at=None)
        await process_cycle(self.store, settings, bot, lock, now)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 2)
        bot.fail = False
        await process_cycle(self.store, settings, bot, lock, now + timedelta(seconds=30))
        self.assertEqual([x[0] for x in bot.texts], [recipient, recipient])
        self.assertIn('подготовил', bot.texts[0][1])
        self.assertIn('отменил', bot.texts[1][1])

    async def test_new_invitation_after_reset(self):
        await self.click('1:admin:reset', user_id=1)
        confirm = self.session.last_message_id
        await self.click('1:admin:reset:confirm', user_id=1, message_id=confirm)
        self.assertIn('join_2_abcdefghijklmnop', self.session.sent[-1].text)
        await self.send('/start join_2_abcdefghijklmnop', user_id=10)
        await self.click('2:reg:accept', user_id=10)
        await self.send('книга', user_id=10)
        await self.send('печенье', user_id=10)
        self.assertEqual(self.store.count(), 1)

    async def test_token_entry_and_personalized_menu(self):
        await self.send('/start')
        buttons = [button.text for row in self.session.sent[-1].reply_markup.inline_keyboard for button in row]
        self.assertIn('🎄 Участвовать', buttons)
        self.assertNotIn('✏️ Изменить пожелания', buttons)
        await self.click('1:reg:join')
        await self.send('wrong-token')
        self.assertIn('Неверный токен', self.session.sent[-1].text)
        self.assertNotIn('wrong-token', self.session.sent[-1].text)
        self.assertEqual(self.store.count(), 0)
        await self.send(' abcdefghijklmnop ')
        self.assertIn('чрезвычайная ситуация', self.session.sent[-1].text)
        self.assertIn('*📜 Правила игры*', self.session.sent[-1].text)
        self.assertIn('сначала остаётся без Санты и получателя', self.session.sent[-1].text)
        self.assertNotIn('13 декабря', self.session.sent[-1].text)
        self.assertEqual(self.session.sent[-1].parse_mode, 'Markdown')
        await self.click('1:reg:accept')
        await self.send('книга')
        await self.send('печенье')
        await self.send('/start')
        buttons = [button.text for row in self.session.sent[-1].reply_markup.inline_keyboard for button in row]
        self.assertNotIn('🎄 Участвовать', buttons)
        self.assertIn('✏️ Изменить пожелания', buttons)
        await self.send('/start abcdefghijklmnop')
        self.assertIn('bitSanta', self.session.sent[-1].text)
        self.assertEqual(self.store.count(), 1)

    async def test_token_start_cancel_and_late_entry(self):
        await self.send('/start abcdefghijklmnop')
        self.assertIn('чрезвычайная ситуация', self.session.sent[-1].text)
        await self.click('1:menu')
        await self.send('книга')
        self.assertEqual(self.store.count(), 0)
        await self.click('1:reg:join')
        self.store.db.execute("UPDATE game SET drawn_at='2026-01-01'")
        self.store.db.commit()
        await self.send('abcdefghijklmnop')
        self.assertIn('Регистрация закрыта', self.session.sent[-1].text)
        self.assertEqual(self.store.count(), 0)
        await self.send('/start abcdefghijklmnop')
        self.assertIn('bitSanta', self.session.sent[-1].text)
        self.assertEqual(self.store.count(), 0)

    async def test_old_link_and_blocked_user_cannot_start_registration(self):
        self.store.save_profile(10, 'alice', '', '')
        self.store.db.execute("UPDATE participants SET blocked_at='2026-01-01' WHERE user_id=10")
        self.store.db.execute('UPDATE game SET round_id=2')
        self.store.db.commit()
        await self.send('/start join_1_abcdefghijklmnop', user_id=11)
        self.assertTrue(any(isinstance(m, SendMessage) and 'недействительны' in m.text for m in self.session.sent))
        await self.send('/start abcdefghijklmnop')
        buttons = [button.text for row in self.session.sent[-1].reply_markup.inline_keyboard for button in row]
        self.assertNotIn('🎄 Участвовать', buttons)
        self.assertNotIn('✏️ Изменить пожелания', buttons)
        await self.click('2:reg:join')
        self.assertIn('больше не участвуешь', self.session.sent[-1].text)

    async def test_group_updates_are_ignored(self):
        user = User(id=1, is_bot=False, first_name='A', username='alice')
        message = Message(message_id=1, date=datetime.now(timezone.utc),
                          chat=Chat(id=-100, type='supergroup', title='group'),
                          from_user=user, text='/admin')
        before = len(self.session.sent)
        await self.dp.feed_update(self.bot, Update(update_id=999, message=message))
        self.assertEqual(len(self.session.sent), before)

    async def test_complaint_subject_closed_form_and_reopen(self):
        await self.click('1:support:request', user_id=90)
        await self.send('помощь', user_id=90)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        tid, token = ticket['id'], ticket['subject_token']
        await self.click(f'1:tk:r:{token}', user_id=90)
        await self.click(f'1:mod:close:{tid}', user_id=1)
        await self.send('после закрытия', user_id=90)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM ticket_messages').fetchone()[0], 0)
        await self.click(f'1:mod:open:{tid}', user_id=1)
        await self.click(f'1:tk:r:{token}', user_id=90)
        await self.send('после открытия', user_id=90)
        self.assertEqual(self.store.db.execute('SELECT body FROM ticket_messages').fetchone()[0], 'после открытия')

    async def test_excluded_player_support_and_ticket_after_finish(self):
        now = datetime.now(timezone.utc)
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(now)
        self.store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
        self.store.db.commit()
        self.assertTrue(self.store.exclude(2, 'rules', 1, now))
        await self.send('/support', user_id=2)
        await self.click('1:support:request', user_id=2)
        await self.send('Мне нужна помощь', user_id=2)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.click(f"1:mod:reply:{ticket['id']}", user_id=9)
        await self.send('Ответ после игры', user_id=9)
        await self.click('1:admin:finish', user_id=1)
        confirmation = self.session.last_message_id
        await self.click('1:admin:finish:confirm', user_id=1, message_id=confirmation)
        await self.send('/mod', user_id=9)
        await self.click(f"1:mod:view:{ticket['id']}", user_id=9)
        self.assertIn('Мне нужна помощь', self.session.sent[-1].text)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot,
                            asyncio.Lock(), datetime.now(timezone.utc) + timedelta(seconds=1))
        self.assertTrue(any(isinstance(m, SendMessage) and m.chat_id == 2 and 'Ответ после игры' in m.text for m in self.session.sent))
        await self.click(f"1:tk:r:{ticket['subject_token']}", user_id=2)
        await self.send('Спасибо', user_id=2)
        self.assertEqual(self.store.db.execute("SELECT COUNT(*) FROM ticket_messages WHERE side='subject'").fetchone()[0], 1)
        await self.click('1:support:complaint:other', user_id=3)
        await self.send('@user2', user_id=3)
        await self.send('Жалоба после игры', user_id=3)
        self.assertEqual(self.store.db.execute('SELECT COUNT(*) FROM tickets').fetchone()[0], 2)
        await self.click('1:admin:ban', user_id=1)
        self.assertIn('@username', self.session.sent[-1].text)
        await self.click('1:admin:ban', user_id=9)
        self.assertEqual(self.store.count(), 2)

    async def test_chat_retry_and_text_limit(self):
        now = datetime.now(timezone.utc)
        for i in (1, 2, 3):
            self.store.save_profile(i, f'user{i}', '', '')
        self.store.draw(now)
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        await self.click(f"1:chat:recipient:{edge['id']:x}", user_id=1)
        await self.send('x' * 1501, user_id=1)
        self.assertIn('до 1500', self.session.sent[-1].text)
        self.session.fail_target = edge['recipient_id']
        await self.send('x' * 1500, user_id=1)
        self.assertIn('Не удалось отправить', self.session.sent[-1].text)
        self.session.fail_target = None
        await self.send('x' * 1500, user_id=1)
        self.assertEqual(self.session.sent[-1].text, 'Сообщение отправлено')

    async def test_reset_confirmation_in_each_phase(self):
        now = datetime.now(timezone.utc)
        for phase in ('registration', 'exchange', 'ended'):
            round_id = self.store.game()['round_id']
            for i in (1, 2, 3):
                self.store.save_profile(i, f'user{i}', '', '')
            if phase != 'registration':
                self.assertEqual(self.store.draw(now), 'ok')
            if phase == 'ended':
                self.assertTrue(self.store.finish(round_id, now))
            await self.click(f'{round_id:x}:admin:reset', user_id=1)
            confirm = self.session.last_message_id
            await self.click(f'{round_id:x}:admin:reset:confirm', user_id=1, message_id=confirm)
            self.assertEqual(self.store.game()['round_id'], round_id + 1)
            await self.send('/stats', user_id=90)
            self.assertEqual(self.session.sent[-1].text, 'Участников в игре: 0')

    async def test_menu_navigation_on_information_and_ticket_screens(self):
        def callbacks(message):
            return [button.callback_data for row in message.reply_markup.inline_keyboard for button in row]

        await self.send('/start')
        self.assertNotIn('1:menu', callbacks(self.session.sent[-1]))
        for action in ('1:rules', '1:stats', '1:support', '1:support:complaint'):
            await self.click(action)
            self.assertEqual(callbacks(self.session.sent[-1]).count('1:menu'), 1)
            await self.click('1:menu')
            self.assertIn('bitSanta', self.session.sent[-1].text)
        for command in ('/help', '/id', '/stats'):
            await self.send(command)
            self.assertEqual(callbacks(self.session.sent[-1]).count('1:menu'), 1)
        await self.send('/admin', user_id=1)
        self.assertEqual(callbacks(self.session.sent[-1]).count('1:menu'), 1)
        await self.click('1:support:request')
        await self.send('Вопрос')
        self.assertEqual(callbacks(self.session.sent[-1]).count('1:menu'), 1)
        ticket = self.store.db.execute('SELECT * FROM tickets').fetchone()
        await self.click(f"1:mod:view:{ticket['id']}", user_id=1)
        self.assertIn('1:mod:list:o:0', callbacks(self.session.sent[-1]))
        self.assertEqual(callbacks(self.session.sent[-1]).count('1:menu'), 1)
        await self.click(f"1:mod:h:{ticket['id']}:0", user_id=1)
        self.assertIn(f"1:mod:view:{ticket['id']}", callbacks(self.session.sent[-1]))
        self.assertEqual(callbacks(self.session.sent[-1]).count('1:menu'), 1)
        await self.click(f"1:tk:v:{ticket['subject_token']}")
        self.assertIn('1:tk:list:0', callbacks(self.session.sent[-1]))
        self.assertEqual(callbacks(self.session.sent[-1]).count('1:menu'), 1)

    async def test_menu_navigation_on_notifications_and_chat(self):
        now = datetime.now(timezone.utc)
        for user in (1, 2):
            self.store.save_profile(user, f'user{user}', '', '')
        self.store.draw(now)
        await process_cycle(self.store, SimpleNamespace(draw_at=None), self.bot, asyncio.Lock(), now)
        notifications = [m for m in self.session.sent if isinstance(m, SendMessage)]
        self.assertEqual(len(notifications), 2)
        for message in notifications:
            callbacks = [b.callback_data for row in message.reply_markup.inline_keyboard for b in row]
            self.assertEqual(callbacks.count('1:menu'), 1)
            self.assertTrue(any(':chat:recipient:' in callback for callback in callbacks))
        edge = self.store.db.execute('SELECT * FROM assignments WHERE santa_id=1').fetchone()
        await self.click(f"1:chat:recipient:{edge['id']:x}", user_id=1)
        await self.send('Привет', user_id=1)
        sent = [m for m in self.session.sent if isinstance(m, SendMessage) and 'Привет' in m.text]
        self.assertEqual(len(sent), 1)
        callbacks = [b.callback_data for row in sent[0].reply_markup.inline_keyboard for b in row]
        self.assertIn('1:menu', callbacks)
        self.assertIn(f"1:chat:santa:{edge['id']:x}", callbacks)
        await self.click('1:menu', user_id=edge['recipient_id'])
        self.assertIn('bitSanta', self.session.sent[-1].text)

    async def test_menu_navigation_uses_current_round_and_cancels_forms(self):
        await self.send('/start join_1_abcdefghijklmnop')
        await self.click('1:reg:accept')
        await self.send('книга')
        await self.click('1:menu')
        await self.send('печенье')
        self.assertEqual(self.store.count(), 0)
        self.store.db.execute('UPDATE game SET round_id=2')
        self.store.db.commit()
        await self.click('1:rules')
        markup = self.session.sent[-1].reply_markup
        self.assertEqual(markup.inline_keyboard[0][0].callback_data, '2:menu')
        await self.click('2:menu')
        self.assertIn('bitSanta', self.session.sent[-1].text)
