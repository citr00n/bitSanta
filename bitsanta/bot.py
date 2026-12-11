"""Private-chat interface for bitSanta."""
import asyncio
from datetime import datetime, timedelta, timezone
import logging
import hmac
import io
import math
import re
import secrets
from types import SimpleNamespace

from aiogram import F, Router
from aiogram.exceptions import (TelegramAPIError, TelegramBadRequest, TelegramNetworkError,
                                TelegramRetryAfter, TelegramServerError)
from aiogram.filters import Command, CommandStart
from aiogram.types import BufferedInputFile, InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions

from .store import BACKUP_MAX_BYTES

GIFT_BUDGET = ('Минимальный бюджет подарка — 500 ₽. Верхнего лимита нет, но не стоит дарить '
               'слишком дорогой подарок или рассчитывать получить подарок намного дороже минимальной суммы. '
               'Главное — сделать человеку приятно и подарить новогоднее настроение!')
ANONYMITY_REMINDER = ('🔒 Чтобы не раскрыть личность, не указывай имена, ники и контакты '
                      'и проверь, нет ли личных данных на фото или в его метаданных. '
                      'По содержанию текста и фото всё равно могут догадаться, кто ты.')
GAME_RULES = (
    '*📜 Правила игры*\n\n'
    '*Регистрация и жеребьёвка*\n'
    'До жеребьёвки можно отменить участие в меню бота. '
    'После жеребьёвки бот сообщит, кому ты готовишь подарок.\n\n'
    '*Подарок*\n' + GIFT_BUDGET + '\n'
    'Учитывай пожелания и стоп-лист получателя.\n\n'
    '*Общение и передача*\n'
    'Пиши получателю только через бота, чтобы сохранить анонимность. Когда подарок готов, отметь это в боте. '
    'После отметки можешь по желанию раскрыть свой ник; отменить раскрытие нельзя. '
    'После передачи получатель подтверждает получение подарка в боте.\n\n'
    '*Если не получается участвовать*\n'
    'Если из-за непредвиденных обстоятельств ты не можешь подарить подарок, напиши в поддержку. '
    'Если организатор исключит участника, бот по возможности соединит его Санту с его получателем; '
    'пересвязка возможна не всегда.\n\n'
    'Во время обмена можно изменить пожелания и стоп-лист. Добавленный после жеребьёвки участник '
    'сначала остаётся без Санты и получателя до ручного назначения или повторной жеребьёвки. '
    'Бот сообщит об изменениях, не называя Санту.\n\n'
    'Правила могут дополняться; актуальная версия всегда доступна в боте.'
)

GAME_GUIDE = (
    '*🎄 Как играть в bitSanta*\n\n'
    '*1. Регистрация*\n'
    'Нажми «🎄 Участвовать», введи токен от организатора и заполни пожелания и стоп-лист. '
    'До жеребьёвки можно выйти из игры через меню '
    'и при желании зарегистрироваться снова. После жеребьёвки ты обещаешь подготовить подарок; '
    'при чрезвычайной ситуации сразу сообщи организатору.\n\n'
    + GIFT_BUDGET + '\n\n'
    '*2. Жеребьёвка*\n'
    'После жеребьёвки бот покажет тебе одного получателя '
    'и его пожелания. Твой Санта останется неизвестен. Для теста достаточно двух участников, '
    'но тогда они смогут догадаться, кто кому дарит подарок.\n\n'
    '*3. Подготовка и передача подарка*\n'
    'Учитывай пожелания и стоп-лист. Когда подарок готов, отметь это в карточке получателя. '
    'После отметки можешь по желанию раскрыть свой ник; отменить раскрытие нельзя. '
    'Напиши получателю или своему Санте через бот и договоритесь о передаче; можно отправить фото. Не пиши напрямую. '
    'Во время обмена можно обновить пожелания и стоп-лист; твой Санта получит обновлённую анкету. '
    'Организатор может добавить опоздавшего участника: сначала у него нет Санты и получателя, '
    'пока организатор не назначит их вручную или не проведёт повторную жеребьёвку. '
    'Бот сообщит затронутым участникам об изменении, не раскрывая личность Санты.\n\n'
    'После встречи получатель нажимает «✅ Подарок получен».\n\n'
    '*4. Завершение*\n'
    'Организатор завершает игру вручную. После этого подтвердить получение или написать игровому '
    'собеседнику через бот уже нельзя; поддержка остаётся доступной.\n\n'
    '*5. Помощь и жалобы*\n'
    'В «🆘 Поддержка» можно отправить обращение или жалобу. На обращение модерация ответит тебе; '
    'при ответе на жалобу сообщение получит тот участник, на которого она подана. '
    'Администратор может видеть ники автора и адресата тикета, модераторы их не видят. '
    'Модераторы могут попросить администратора исключить участника. '
    'Не раскрывай личные данные в тексте и на фото: по содержанию могут догадаться, кто ты.\n\n'
    '*6. Исключение участника*\n'
    'Если ты не можешь подготовить подарок, напиши в поддержку. Если организатор исключит участника до '
    'жеребьёвки, он не попадёт в неё. Во время игры бот по возможности соединит его Санту с его получателем; '
    'если подарок уже подтверждён или пересвязать нельзя, нового назначения может не быть. '
    'Исключённому остаётся доступна поддержка. Правила могут дополняться; актуальная версия — в боте.'
)


class BackupBuffer(io.BytesIO):
    def write(self, data):
        if self.tell() + len(data) > BACKUP_MAX_BYTES:
            raise ValueError('Backup exceeds the download limit')
        return super().write(data)


def _with_menu(store, markup):
    callback = f"{store.game()['round_id']:x}:menu"
    if markup and any(button.callback_data == callback
                      for row in markup.inline_keyboard for button in row):
        return markup
    rows = list(markup.inline_keyboard) if markup else []
    rows.append([InlineKeyboardButton(text='↩️ В меню', callback_data=callback)])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def recipient_card(store, assignment_id, santa_id, controls=True):
    row = store.db.execute('''SELECT a.*, p.username, p.wishes, p.exclusions,
        p.blocked_at AS recipient_blocked, s.blocked_at AS santa_blocked
        FROM assignments a JOIN participants p ON p.user_id=a.recipient_id
        JOIN participants s ON s.user_id=a.santa_id
        WHERE a.id=? AND a.santa_id=?''', (assignment_id, santa_id)).fetchone()
    if row is None:
        return None
    active = row['recipient_blocked'] is None and row['santa_blocked'] is None
    if not active:
        return ('Подарок получен', None) if row['received_at'] else None
    text = (f"🎯 Твой получатель: @{row['username']}\n"
            f"Пожелания: {row['wishes'] or 'Не указано'}\n"
            f"Стоп-лист: {row['exclusions'] or 'Не указано'}")
    if row['received_at']:
        text += '\n\nПодарок получен'
    if store.game()['ended_at']:
        return text + '\n\nИгра завершена', None
    prefix = f"{store.game()['round_id']:x}:"
    text += '\n\nНе пиши напрямую — используй кнопку ниже'
    buttons = [[InlineKeyboardButton(text='✉️ Написать получателю',
                                    callback_data=f"{prefix}chat:recipient:{row['id']:x}")]]
    if controls:
        if not row['received_at']:
            action = 'unready' if row['ready'] else 'ready'
            label = '↩️ Отменить готовность' if row['ready'] else '🎁 Подарок готов'
            buttons.append([InlineKeyboardButton(text=label,
                callback_data=f"{prefix}gift:{action}:{row['id']:x}:{row['revision']:x}")])
        if row['ready'] and not row['revealed']:
            buttons.append([InlineKeyboardButton(text='🎭 Раскрыть, кто я',
                callback_data=f"{prefix}gift:reveal:{row['id']:x}:{row['revision']:x}")])
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


def incoming_card(store, assignment_id, recipient_id, event=None):
    row = store.db.execute('''SELECT a.*, s.username, s.blocked_at AS santa_blocked,
        r.blocked_at AS recipient_blocked FROM assignments a
        JOIN participants s ON s.user_id=a.santa_id
        JOIN participants r ON r.user_id=a.recipient_id
        WHERE a.id=? AND a.recipient_id=?''', (assignment_id, recipient_id)).fetchone()
    if row is None:
        return None
    active = row['santa_blocked'] is None and row['recipient_blocked'] is None
    if not active:
        return ('Подарок получен', None) if row['received_at'] and event is None else None
    if event == 'ready':
        text = '🎁 Твой Санта подготовил подарок! Договоритесь о передаче через бота.'
    elif event == 'unready':
        text = '↩️ Твой Санта отменил отметку о готовности подарка.'
    elif event == 'reveal':
        text = f"🎅 Твой Тайный Санта — @{row['username']}"
    elif row['received_at']:
        text = 'Подарок получен'
    elif row['ready']:
        text = '🎁 Твой Санта подготовил подарок! Договоритесь о передаче через бота.'
    else:
        text = 'Твой Санта ещё не отметил готовность подарка.'
    if row['revealed'] and event is None:
        text += f"\n🎅 Твой Тайный Санта — @{row['username']}"
    if store.game()['ended_at']:
        return text + '\n\nИгра завершена', None
    prefix = f"{store.game()['round_id']:x}:"
    buttons = [[InlineKeyboardButton(text='💬 Написать моему Санте',
                                    callback_data=f"{prefix}chat:santa:{row['id']:x}")]]
    if row['ready'] and not row['received_at']:
        buttons.append([InlineKeyboardButton(text='✅ Подарок получен',
                                             callback_data=f"{prefix}gift:received:{row['id']:x}")])
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


def chat_target(store, edge_id, role, user_id):
    game = store.game()
    if not game['drawn_at'] or game['ended_at']:
        return None
    row = store.db.execute('''SELECT a.santa_id, a.recipient_id FROM assignments a
        JOIN participants s ON s.user_id=a.santa_id
        JOIN participants r ON r.user_id=a.recipient_id
        WHERE a.id=? AND s.blocked_at IS NULL AND r.blocked_at IS NULL''', (edge_id,)).fetchone()
    if row is None:
        return None
    if role == 'recipient' and row['santa_id'] == user_id:
        return row['recipient_id']
    if role == 'santa' and row['recipient_id'] == user_id:
        return row['santa_id']
    return None


def exclusion_card(store, row):
    kind, target, edge = row['kind'], row['target_id'], row['assignment_id']
    if kind == 'player_blocked':
        return 'Ты больше не участвуешь в игре. Если есть вопросы, напиши в поддержку.', None
    text = 'Твой получатель вышел из игры.' if kind == 'recipient_left' else 'Твой Тайный Санта вышел из игры.'
    if edge and not store.game()['ended_at']:
        if kind == 'recipient_left':
            card = recipient_card(store, edge, target)
            if card and chat_target(store, edge, 'recipient', target):
                return text + '\n\n' + card[0], card[1]
        elif chat_target(store, edge, 'santa', target):
            prefix = f"{store.game()['round_id']:x}:"
            buttons = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                text='💬 Написать моему Санте', callback_data=f'{prefix}chat:santa:{edge:x}')]])
            return text + '\n\nУ тебя новый Тайный Санта', buttons
    return text, None


def ban_request_card(store, request_id):
    request = store.db.execute('''SELECT r.*, p.username, t.kind AS ticket_kind FROM ban_requests r
        JOIN participants p ON p.user_id=r.target_id LEFT JOIN tickets t ON t.id=r.ticket_id
        WHERE r.id=? AND r.resolved_at IS NULL AND p.blocked_at IS NULL''', (request_id,)).fetchone()
    if not request:
        return None
    prefix = f"{store.game()['round_id']:x}:"
    target = (f"по {'жалобе' if request['ticket_kind'] == 'complaint' else 'обращению'} №{request['ticket_id']}" if request['ticket_id'] is not None
              else f"участника @{request['username']}")
    reason = ('нарушение правил' if request['reason'] == 'rules'
              else 'не может получить или вручить подарок')
    buttons = [[InlineKeyboardButton(text='Рассмотреть', callback_data=f"{prefix}admin:ban:req:{request['id']}")],
               [InlineKeyboardButton(text='Отклонить', callback_data=f"{prefix}admin:ban:reject:{request['id']}")]]
    if request['ticket_id'] is not None:
        buttons.insert(0, [InlineKeyboardButton(text='Открыть тикет',
            callback_data=f"{prefix}mod:view:{request['ticket_id']}")])
    return (f'🚫 Модератор просит исключить {target}.\nПричина: {reason}.',
            InlineKeyboardMarkup(inline_keyboard=buttons))


async def process_cycle(store, settings, bot, lock, now):
    """Run one automatic-draw check and drain currently deliverable events."""
    now = now.astimezone(timezone.utc)
    draw_at = getattr(settings, 'draw_at', None)
    async with lock:
        game = store.game()
        retired = game['retired_draw_at']
        if (draw_at is not None and now >= draw_at.astimezone(timezone.utc)
                and (retired is None or datetime.fromisoformat(retired) != draw_at)):
            try:
                store.draw(now)
            except ValueError:
                logging.error('Automatic draw failed: game backup exceeds the export limit')
        store.schedule_draw_reminders(now, draw_at)
    if getattr(settings, 'admin_id', None):
        async with lock:
            backup = store.db.execute('SELECT * FROM draw_backups WHERE not_before<=? ORDER BY id LIMIT 1',
                                      (now.isoformat(),)).fetchone()
            if backup is not None:
                try:
                    document = BufferedInputFile(backup['data'], filename=f"bitsanta-draw-{backup['round_id']}.json")
                    await bot.send_document(settings.admin_id, document,
                        caption='💾 Копия игры на момент жеребьёвки. Храни файл в безопасности: в нём личные данные и назначения.')
                except TelegramRetryAfter as exc:
                    retry = now + timedelta(seconds=max(1, exc.retry_after))
                    store.db.execute('UPDATE draw_backups SET not_before=? WHERE id=?', (retry.isoformat(), backup['id']))
                except (TelegramNetworkError, TelegramServerError):
                    retry = now + timedelta(seconds=30)
                    store.db.execute('UPDATE draw_backups SET not_before=? WHERE id=?', (retry.isoformat(), backup['id']))
                except TelegramAPIError as exc:
                    logging.warning('Backup delivery failed: %s', type(exc).__name__)
                    retry = now + timedelta(hours=1)
                    store.db.execute('UPDATE draw_backups SET not_before=? WHERE id=?', (retry.isoformat(), backup['id']))
                else:
                    store.db.execute('DELETE FROM draw_backups WHERE id=?', (backup['id'],))
                store.db.commit()
    while True:
        async with lock:
            row = store.db.execute('''SELECT o.* FROM outbox o
                WHERE o.not_before <= ? AND o.kind IN ('draw','ready','unready','reveal',
                    'player_blocked','recipient_left','santa_left','ticket_staff','ticket_staff_photo','ban_request','draw_reminder','announcement',
                    'recipient_changed','santa_changed','late_joined','profile_updated','redraw_marked')
                AND NOT EXISTS (SELECT 1 FROM outbox prev
                    WHERE prev.target_id=o.target_id AND prev.id<o.id)
                ORDER BY o.id LIMIT 1''', (now.isoformat(),)).fetchone()
            if row is None:
                return
            photo = None
            if row['kind'] == 'draw':
                card = recipient_card(store, row['assignment_id'], row['target_id'], controls=False)
            elif row['kind'] in ('ready', 'unready', 'reveal'):
                card = incoming_card(store, row['assignment_id'], row['target_id'], event=row['kind'])
            elif row['kind'] in ('recipient_changed', 'santa_changed', 'late_joined', 'profile_updated'):
                game = store.game()
                person = store.participant(row['target_id'])
                card = None
                if (game['drawn_at'] and not game['ended_at'] and person
                        and person['blocked_at'] is None and person['withdrawn_at'] is None):
                    edge = row['assignment_id']
                    kind = row['kind']
                    if edge is None:
                        column = 'recipient_id' if kind == 'santa_changed' else 'santa_id'
                        current = store.db.execute(f'SELECT 1 FROM assignments WHERE {column}=?',
                                                   (row['target_id'],)).fetchone()
                        if current is None and kind in ('recipient_changed', 'santa_changed', 'late_joined'):
                            card = ({'santa_changed': 'Твой Тайный Санта изменился. Сейчас Санта не назначен.',
                                     'recipient_changed': 'Твой получатель изменился. Сейчас получатель не назначен.',
                                     'late_joined': 'Тебя добавили в игру. Сейчас получатель не назначен.'}[kind], None)
                    elif kind == 'santa_changed':
                        if chat_target(store, edge, 'santa', row['target_id']):
                            prefix = f"{game['round_id']:x}:"
                            buttons = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                                text='💬 Написать моему Санте', callback_data=f'{prefix}chat:santa:{edge:x}')]])
                            card = ('Твой Тайный Санта изменился.', buttons)
                    elif chat_target(store, edge, 'recipient', row['target_id']):
                        current_card = recipient_card(store, edge, row['target_id'])
                        if current_card:
                            title = {'recipient_changed': 'Твой получатель изменился.',
                                     'late_joined': 'Тебя добавили в игру.',
                                     'profile_updated': 'Анкета твоего получателя обновлена.'}[kind]
                            card = (title + '\n\n' + current_card[0], current_card[1])
            elif row['kind'] == 'redraw_marked':
                game = store.game()
                person = store.participant(row['target_id'])
                card = (('Твои назначения сброшены. Организатор отметил тебя для повторной жеребьёвки.', None)
                        if game['drawn_at'] and not game['ended_at'] and person
                        and person['blocked_at'] is None and person['withdrawn_at'] is None
                        and store.db.execute('SELECT 1 FROM redraw_candidates WHERE user_id=?',
                                             (row['target_id'],)).fetchone() else None)
            elif row['kind'] in ('ticket_staff', 'ticket_staff_photo'):
                msg = store.db.execute('''SELECT m.body, m.photo_file_id, t.subject_token FROM ticket_messages m
                    JOIN tickets t ON t.id=m.ticket_id WHERE m.id=? AND t.subject_id=?''',
                    (row['ticket_message_id'], row['target_id'])).fetchone()
                if msg:
                    prefix = f"{store.game()['round_id']:x}:"
                    buttons = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(
                        text='Ответить модерации', callback_data=f"{prefix}tk:r:{msg['subject_token']}")]])
                    if row['kind'] == 'ticket_staff_photo':
                        photo = msg['photo_file_id']
                        card = ('', buttons) if photo else None
                    else:
                        card = ('🎫 Сообщение от модерации\n\n' + msg['body'] + '\n\n' + ANONYMITY_REMINDER, buttons)
                else:
                    card = None
            elif row['kind'] == 'draw_reminder':
                reminder = store.db.execute('''SELECT r.id FROM draw_reminders r
                    JOIN participants p ON p.user_id=r.user_id
                    WHERE r.id=? AND r.round_id=? AND r.user_id=?
                        AND p.blocked_at IS NULL AND p.withdrawn_at IS NULL''',
                    (row['draw_reminder_id'], store.game()['round_id'], row['target_id'])).fetchone()
                if reminder is not None and draw_at is not None and store.game()['drawn_at'] is None:
                    card = (f'⏰ Напоминание: жеребьёвка запланирована на {draw_at.isoformat()}. '
                            'До неё можно отменить участие через главное меню.', None)
                else:
                    card = None
            elif row['kind'] == 'announcement':
                announcement = store.db.execute('''SELECT a.body FROM announcements a
                    JOIN participants p ON p.user_id=?
                    WHERE a.id=? AND p.blocked_at IS NULL AND p.withdrawn_at IS NULL''',
                    (row['target_id'], row['announcement_id'])).fetchone()
                card = ('📢 Объявление\n\n' + announcement['body'], None) if announcement else None
            elif row['kind'] == 'ban_request':
                card = ban_request_card(store, row['ban_request_id'])
            else:
                card = exclusion_card(store, row)
            try:
                if photo:
                    await bot.send_photo(row['target_id'], photo=photo, reply_markup=_with_menu(store, card[1]))
                elif card is not None:
                    options = ({'parse_mode': None, 'link_preview_options': LinkPreviewOptions(is_disabled=True)}
                               if row['kind'] == 'announcement' else {})
                    await bot.send_message(row['target_id'], card[0], reply_markup=_with_menu(store, card[1]), **options)
            except TelegramRetryAfter as exc:
                retry = now + timedelta(seconds=max(1, exc.retry_after))
                store.db.execute('UPDATE outbox SET not_before=? WHERE id=?', (retry.isoformat(), row['id']))
            except (TelegramNetworkError, TelegramServerError):
                retry = now + timedelta(seconds=30)
                store.db.execute('UPDATE outbox SET not_before=? WHERE id=?', (retry.isoformat(), row['id']))
            except TelegramAPIError as exc:
                logging.warning('Delivery failed: %s %s', row['kind'], type(exc).__name__)
                store.db.execute('DELETE FROM outbox WHERE id=?', (row['id'],))
                if row['kind'] == 'draw_reminder':
                    store.db.execute('UPDATE draw_reminders SET delivered=1 WHERE id=?', (row['draw_reminder_id'],))
            else:
                store.db.execute('DELETE FROM outbox WHERE id=?', (row['id'],))
                if row['kind'] == 'draw_reminder':
                    if card is None:
                        store.db.execute('DELETE FROM draw_reminders WHERE id=? AND delivered=0', (row['draw_reminder_id'],))
                    else:
                        store.db.execute('UPDATE draw_reminders SET delivered=1 WHERE id=?', (row['draw_reminder_id'],))
            if row['kind'] == 'announcement':
                store.db.execute('''DELETE FROM announcements WHERE id=?
                    AND NOT EXISTS (SELECT 1 FROM outbox WHERE announcement_id=?)''',
                    (row['announcement_id'], row['announcement_id']))
            store.db.commit()


async def background_loop(store, settings, bot, lock):
    while True:
        await process_cycle(store, settings, bot, lock, datetime.now(timezone.utc))
        await asyncio.sleep(5)


def make_router(store, settings, bot_username, lock=None):
    lock = lock or asyncio.Lock()
    router = Router()
    router.message.filter(F.chat.type == 'private')
    router.callback_query.filter(F.message.chat.type == 'private')
    forms = {}
    screens = {}

    def guarded(key):
        return (key in ('reg:accept', 'gift:confirm', 'admin:player:clear', 'admin:player:back',
                        'admin:player:ban', 'admin:announce:send', 'admin:backup:confirm',
                        'admin:late:confirm', 'admin:assignment:confirm', 'admin:player:reset',
                        'admin:player:reset:confirm', 'admin:player:unmark', 'admin:redraw:confirm')
                or key.startswith(('reg:skip:', 'admin:ban:confirm:', 'admin:ban:reason:', 'admin:player:edit:',
                                   'admin:assignment:start:'))
                or key in ('reg:leave:confirm', 'mod:ban:confirm', 'admin:reset:confirm',
                           'admin:finish:confirm', 'admin:mods:confirm', 'admin:draw:confirm'))

    def keyboard(rows):
        prefix = f"{store.game()['round_id']:x}:"
        nonce = secrets.token_urlsafe(8) if any(guarded(key) for row in rows for _, key in row) else None
        return InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=text, callback_data=prefix + key + (f'|{nonce}' if guarded(key) else ''))
             for text, key in row] for row in rows])

    def scheduled_draw_at(game):
        draw_at = getattr(settings, 'draw_at', None)
        if draw_at is None or game['drawn_at'] is not None:
            return None
        retired = game['retired_draw_at']
        if retired is not None and datetime.fromisoformat(retired) == draw_at:
            return None
        return draw_at

    def draw_notice():
        draw_at = scheduled_draw_at(store.game())
        return f'\n\n🗓 Жеребьёвка: {draw_at.isoformat()}' if draw_at is not None else ''

    def game_rules():
        return GAME_RULES + draw_notice()

    async def _screen(message, text, reply_markup, **kwargs):
        chat_id = message.chat.id
        current = screens.get(chat_id)
        from_user = getattr(message, 'from_user', None)
        is_callback_message = from_user is None or from_user.is_bot
        is_command = not is_callback_message and (getattr(message, 'text', None) or '').startswith('/')
        target = (current[0] if current and not is_command
                  and (not is_callback_message or current[0] == message.message_id) else None)
        nonce = next((button.callback_data.rsplit('|', 1)[1]
                      for row in reply_markup.inline_keyboard for button in row
                      if button.callback_data and '|' in button.callback_data), None)
        if target is not None:
            try:
                sent = await message.bot.edit_message_text(text, chat_id=chat_id, message_id=target,
                                                           reply_markup=reply_markup, **kwargs)
            except TelegramBadRequest as exc:
                error = exc.message.lower()
                if 'message is not modified' in error:
                    sent = SimpleNamespace(message_id=target)
                elif any(reason in error for reason in ('message to edit not found', "message can't be edited",
                                                        'there is no text in the message to edit')):
                    sent = await message.bot.send_message(chat_id, text, reply_markup=reply_markup, **kwargs)
                else:
                    raise
        else:
            sent = await message.bot.send_message(chat_id, text, reply_markup=reply_markup, **kwargs)
        screens[chat_id] = (sent.message_id, nonce)
        return sent

    async def _answer(message, text, **kwargs):
        markup = kwargs.pop('reply_markup', None)
        return await _screen(message, text, reply_markup=_with_menu(store, markup), **kwargs)

    async def _show_ticket_photo(message, photo_file_id):
        try:
            await message.bot.send_photo(message.chat.id, photo=photo_file_id, reply_markup=_with_menu(store, None))
            return True
        except TelegramAPIError:
            return False

    def is_staff(user_id):
        return (user_id == settings.admin_id or
                store.db.execute('SELECT 1 FROM moderators WHERE user_id=?', (user_id,)).fetchone() is not None)

    def ticket_queue_button(user_id):
        label = '🎫 Жалобы и тикеты'
        if user_id == settings.admin_id:
            count = store.db.execute('SELECT COUNT(*) FROM tickets WHERE closed_at IS NULL').fetchone()[0]
            label += f' ({count})'
        return label, 'mod:list:o:0'

    async def menu(message, user_id, notice=None):
        forms.pop(user_id, None)
        participant = store.participant(user_id)
        game = store.game()
        rows = []
        if participant is None or (participant['withdrawn_at'] is not None and participant['blocked_at'] is None):
            rows.append([('🎄 Участвовать', 'reg:join')])
        elif participant['blocked_at'] is None and participant['withdrawn_at'] is None and not game['ended_at']:
            rows.append([('📋 Моя анкета', 'reg:view')])
            rows.append([('✏️ Изменить пожелания', 'reg:edit')])
            if game['drawn_at'] is None:
                rows.append([('🚪 Выйти из игры', 'reg:leave')])
        rows.extend([[('📘 Как играть', 'guide')],
                     [('📜 Правила', 'rules')],
                     [('🆘 Поддержка', 'support')],
                     [('💬 Сообщения модерации', 'tk:list:0')]])
        recipient = 'Не назначен'
        if participant and participant['blocked_at'] is None and game['drawn_at']:
            assignment = store.db.execute('''SELECT p.username, p.blocked_at, a.received_at
                FROM assignments a JOIN participants p ON p.user_id=a.recipient_id
                WHERE a.santa_id=?''', (user_id,)).fetchone()
            if assignment:
                if assignment['blocked_at'] is None:
                    recipient = '@' + assignment['username']
                elif assignment['received_at']:
                    recipient = 'Подарок получен'
            rows.insert(0, [('🎯 Мой получатель', 'recipient')])
            rows.insert(1, [('🎁 Статус моего подарка', 'incoming')])
            if not game['ended_at']:
                incoming = store.db.execute('SELECT id FROM assignments WHERE recipient_id=?', (user_id,)).fetchone()
                if incoming and chat_target(store, incoming['id'], 'santa', user_id):
                    rows.insert(1, [('💬 Написать моему Санте', f"chat:santa:{incoming['id']:x}")])
        if is_staff(user_id):
            rows.append([ticket_queue_button(user_id)])
        if user_id == settings.admin_id:
            rows.append([('⚙️ Администрирование', 'admin:menu')])
        draw_at = scheduled_draw_at(game)
        timing = ''
        if draw_at is not None:
            seconds = (draw_at.astimezone(timezone.utc) - datetime.now(timezone.utc)).total_seconds()
            if seconds <= 0:
                countdown = 'Время жеребьёвки наступило; ожидаем проведения.'
            else:
                minutes = math.ceil(seconds / 60)
                days, minutes = divmod(minutes, 24 * 60)
                hours, minutes = divmod(minutes, 60)
                parts = ([f'{days} д.'] if days else []) + ([f'{hours} ч.'] if hours or days else [])
                parts.append(f'{minutes} мин.')
                countdown = ' '.join(parts)
            timing = f'\n🗓 Жеребьёвка: {draw_at.isoformat()}\n⏳ До жеребьёвки: {countdown}'
            rows.append([('🔄 Обновить отсчёт', 'menu')])
        phase = 'Игра завершена' if game['ended_at'] else 'Обмен подарками' if game['drawn_at'] else 'Регистрация'
        text = (f'🎄 bitSanta — Тайный Санта\n\n'
                f'📍 Фаза: {phase}\n'
                f'👥 Участников в игре: {store.count()}\n'
                f'🎯 Твой получатель: {recipient}{timing}')
        await _screen(message, (notice + '\n\n' if notice else '') + text, reply_markup=keyboard(rows))

    async def game_guide(message, standalone=False):
        text = GAME_GUIDE + draw_notice()
        if standalone:
            await message.answer(text, parse_mode='Markdown', reply_markup=_with_menu(store, None))
        else:
            await _answer(message, text, parse_mode='Markdown')

    async def field(message, form, error=None):
        label = ('Расскажи о своих пожеланиях (вишлист).' if form['stage'] == 'wishes'
                 else 'Что не стоит дарить (банлист)? Например, сладости, печенье или любая еда.')
        sent = await _answer(message, (error + '\n\n' if error else '') + label, reply_markup=keyboard([
            [('➖ Ничего не указывать', 'reg:skip:' + form['stage'])], [('↩️ В меню', 'menu')]]))
        form['message_id'] = sent.message_id

    async def registration_consent(message, user_id):
        sent = await _answer(message, 'Регистрируясь, ты обязуешься не выбывать из игры после жеребьёвки и подготовить подарок для своего получателя. До жеребьёвки можно выйти через меню. Исключение — чрезвычайная ситуация. Если она возникнет, сообщи организатору как можно скорее.\n\n' + game_rules(), parse_mode='Markdown', reply_markup=keyboard([[('✅ Принимаю и участвую', 'reg:accept')], [('↩️ В меню', 'menu')]]))
        forms[user_id] = {'stage': 'consent', 'message_id': sent.message_id}

    @router.message(CommandStart())
    async def start(message):
        user = message.from_user.id
        forms.pop(user, None)
        participant = store.participant(user)
        if participant is None or (participant['withdrawn_at'] is not None and participant['blocked_at'] is None):
            screens.pop(message.chat.id, None)
            await game_guide(message, standalone=True)
        parts = (message.text or '').split(maxsplit=1)
        if len(parts) == 2:
            expected = f"join_{store.game()['round_id']:x}_{settings.invite_code}"
            argument = parts[1].encode()
            valid = (hmac.compare_digest(argument, expected.encode()) or
                     hmac.compare_digest(argument, settings.invite_code.encode()))
            if valid:
                if (participant is None or (participant['withdrawn_at'] is not None and participant['blocked_at'] is None)) and store.game()['drawn_at'] is None:
                    await registration_consent(message, user)
                else:
                    await menu(message, user)
                return
            await menu(message, user, notice='Ссылка или токен недействительны. Возьми актуальные данные у организатора.')
            return
        await menu(message, user)

    @router.message(Command('menu'))
    async def menu_command(message):
        await menu(message, message.from_user.id)

    @router.message(Command('help'))
    async def help_command(message):
        text = ('Команды bitSanta:\n'
                '/menu — главное меню\n'
                '/help — справка\n'
                '/stats — число участников\n'
                '/support — поддержка\n'
                '/id — твой Telegram ID\n'
                '/start — открыть главное меню')
        if is_staff(message.from_user.id):
            text += '\n/mod — жалобы и тикеты'
        if message.from_user.id == settings.admin_id:
            text += '\n/admin — управление игрой'
        await _answer(message, text)

    @router.message(Command('id'))
    async def identity(message):
        await _answer(message, str(message.from_user.id))

    @router.message(Command('stats'))
    async def stats(message):
        await _answer(message, f'Участников в игре: {store.count()}')

    @router.message(Command('support'))
    async def support_command(message):
        forms.pop(message.from_user.id, None)
        await support_screen(message)

    @router.message(Command('mod'))
    async def mod_command(message):
        if not is_staff(message.from_user.id):
            return
        forms.pop(message.from_user.id, None)
        await staff_list(message, 'o', 0, message.from_user.id)

    @router.message(Command('admin'))
    async def admin(message):
        if message.from_user.id != settings.admin_id:
            return
        forms.pop(message.from_user.id, None)
        await admin_menu(message)

    async def admin_menu(message):
        game = store.game()
        status = 'завершена' if game['ended_at'] else 'обмен подарками' if game['drawn_at'] else 'регистрация'
        link = f"https://t.me/{bot_username}?start=join_{game['round_id']:x}_{settings.invite_code}"
        rows = [[('🎲 Запустить жеребьёвку', 'admin:draw')],
                [('🏁 Завершить игру / Итоги', 'admin:finish')],
                [('🧹 Сбросить игру', 'admin:reset')]]
        if game['drawn_at'] and not game['ended_at']:
            rows.append([('➕ Добавить участника', 'admin:late')])
            count = store.db.execute('''SELECT COUNT(*) FROM redraw_candidates c
                JOIN participants p ON p.user_id=c.user_id
                WHERE p.blocked_at IS NULL AND p.withdrawn_at IS NULL''').fetchone()[0]
            rows.append([(f'🎲 Повторная жеребьёвка отмеченных ({count})', 'admin:redraw')])
        rows.append([('👤 Участники', 'admin:players:0')])
        rows.append([('📢 Объявление участникам', 'admin:announce')])
        rows.append([('💾 Экспорт игры', 'admin:backup:export'), ('📥 Импорт игры', 'admin:backup:import')])
        rows.append([('👥 Модераторы', 'admin:mods:0')])
        rows.append([ticket_queue_button(settings.admin_id)])
        rows.append([('🚫 Исключить участника', 'admin:ban')])
        pending = store.db.execute('SELECT COUNT(*) FROM ban_requests WHERE resolved_at IS NULL').fetchone()[0]
        rows.append([(f'🚫 Запросы на исключение ({pending})', 'admin:ban:requests:0')])
        await _answer(message, f'Участников: {store.count()}\nСтатус: {status}\nТокен регистрации: {settings.invite_code}\n{link}', reply_markup=keyboard(rows))

    async def admin_players_screen(message, page):
        players = store.db.execute('''SELECT p.user_id,p.username,p.blocked_at,p.withdrawn_at,
            EXISTS(SELECT 1 FROM redraw_candidates c WHERE c.user_id=p.user_id) AS marked
            FROM participants p ORDER BY p.username='', lower(p.username), p.user_id LIMIT 11 OFFSET ?''',
            (page * 10,)).fetchall()
        rows = []
        for person in players[:10]:
            name = '@' + person['username'] if person['username'] else f"ID {person['user_id']}"
            status = 'исключён' if person['blocked_at'] else 'вышел' if person['withdrawn_at'] else 'участвует'
            rows.append([((('🎲 ' if person['marked'] else '') + f'{name} — {status}'),
                          f"admin:player:view:{person['user_id']:x}:{page:x}")])
        nav = []
        if page:
            nav.append(('⬅️', f'admin:players:{page-1:x}'))
        if len(players) > 10:
            nav.append(('➡️', f'admin:players:{page+1:x}'))
        if nav:
            rows.append(nav)
        rows.append([('🔎 Поиск участника', 'admin:players:search')])
        rows.append([('↩️ К администрированию', 'admin:menu')])
        await _answer(message, 'Участники игры' if players else 'Участников нет.', reply_markup=keyboard(rows))

    async def admin_player_screen(message, user, target_id, page, notice=None):
        person = store.participant(target_id)
        if person is None:
            forms.pop(user, None)
            await _answer(message, 'Участник не найден.')
            return
        status = 'Исключён' if person['blocked_at'] else 'Вышел' if person['withdrawn_at'] else 'Участвует'
        username = '@' + person['username'] if person['username'] else 'Не указан'
        details = ''
        if person['blocked_at']:
            reason = {'unavailable': 'Не может получить или вручить подарок',
                      'rules': 'Нарушение правил'}.get(person['block_reason'], 'Не указана')
            missing = {0: 'Нет', 1: 'Да'}.get(person['ban_missing'], 'Неизвестно для старого исключения')
            details = f"\nПричина исключения: {reason}\nУчитывать несданный подарок: {missing}"
        assignments = store.db.execute('''SELECT 'santa' AS role, p.user_id, p.username, p.blocked_at
            FROM assignments a JOIN participants p ON p.user_id=a.santa_id WHERE a.recipient_id=?
            UNION ALL
            SELECT 'recipient' AS role, p.user_id, p.username, p.blocked_at
            FROM assignments a JOIN participants p ON p.user_id=a.recipient_id WHERE a.santa_id=?''',
            (target_id, target_id)).fetchall()
        names = {}
        for assignment in assignments:
            name = ('@' + assignment['username'] + f" (ID: {assignment['user_id']})"
                    if assignment['username'] else f"ID: {assignment['user_id']}")
            names[assignment['role']] = name + (' — исключён' if assignment['blocked_at'] else '')
        marked = store.db.execute('SELECT 1 FROM redraw_candidates WHERE user_id=?', (target_id,)).fetchone() is not None
        text = (f"ID: {person['user_id']}\nНик: {username}\nСтатус: {status}{details}\n"
                f"Отмечен для жеребьёвки: {'Да' if marked else 'Нет'}\n\n"
                f"Санта: {names.get('santa', 'Не назначен')}\n"
                f"Получатель: {names.get('recipient', 'Не назначен')}\n\n"
                f"Вишлист: {person['wishes'] or 'Не указан'}\n\n"
                f"Банлист: {person['exclusions'] or 'Не указан'}")
        if notice:
            text = notice + '\n\n' + text
        rows = [[('✏️ Изменить ник', 'admin:player:edit:username')],
                [('✏️ Изменить вишлист', 'admin:player:edit:wishes')],
                [('✏️ Изменить банлист', 'admin:player:edit:exclusions')]]
        game = store.game()
        if game['drawn_at'] and not game['ended_at'] and person['blocked_at'] is None and person['withdrawn_at'] is None:
            rows.extend([[('🎯 Изменить получателя', 'admin:assignment:start:recipient')],
                         [('🎅 Изменить Санту', 'admin:assignment:start:santa')]])
            rows.append([('🧹 Сбросить назначения и отметить', 'admin:player:reset')])
            if marked:
                rows.append([('➖ Снять отметку', 'admin:player:unmark')])
        if person['blocked_at'] is None:
            rows.append([('🚫 Исключить участника', 'admin:player:ban')])
        rows.append([('↩️ К участникам', f'admin:players:{page:x}')])
        sent = await _answer(message, text, reply_markup=keyboard(rows))
        forms[user] = {'stage': 'admin_player_view', 'target_id': target_id, 'page': page,
                       'round_id': store.game()['round_id'], 'message_id': sent.message_id}
    def active_exchange():
        game = store.game()
        return bool(game['drawn_at'] and not game['ended_at'])

    def active_player(user_id):
        person = store.participant(user_id)
        return person if person and person['blocked_at'] is None and person['withdrawn_at'] is None else None

    def lookup_player(value):
        if value.isascii() and value.isdecimal() and len(value) <= 19 and 1 <= int(value) < 2**63:
            return store.db.execute('SELECT * FROM participants WHERE user_id=?', (int(value),)).fetchall()
        if value.startswith('@') and re.fullmatch(r'[A-Za-z0-9_]{1,32}', value[1:]):
            return store.db.execute('SELECT * FROM participants WHERE username=? COLLATE NOCASE', (value[1:],)).fetchall()
        return []

    def edge_for(column, user_id):
        return store.db.execute(f'SELECT * FROM assignments WHERE {column}=?', (user_id,)).fetchone()

    def edge_version(edge):
        return (edge['id'], edge['revision']) if edge else None

    def player_label(user_id):
        person = store.participant(user_id)
        return f"@{person['username']} (ID {user_id})" if person and person['username'] else f'ID {user_id}'

    def edge_label(edge):
        if edge is None:
            return 'нет назначения'
        status = ('получен' if edge['received_at'] else
                  ('готов' if edge['ready'] else 'не готов') + (', раскрыт' if edge['revealed'] else ', не раскрыт'))
        return f"{player_label(edge['santa_id'])} → {player_label(edge['recipient_id'])} ({status})"

    warning = ('Подарки уже могли быть куплены. У изменённых назначений отметки готовности и раскрытия '
               'сбросятся. Ранее отправленные сообщения и раскрытие личности отменить нельзя.')

    def profile_form_allowed(user, form):
        game = store.game()
        if form.get('round_id') != game['round_id'] or game['ended_at']:
            return False
        if form.get('editing'):
            return active_player(user) is not None
        return game['drawn_at'] is None


    async def admin_player_edit_screen(message, form, error=None):
        field = form['field']
        if field == 'username':
            prompt = 'Пришли новый @username. Изменится только ник в боте, не в Telegram.'
        else:
            prompt = ('Пришли новый вишлист (до 800 символов).' if field == 'wishes'
                      else 'Пришли новый банлист (до 800 символов).')
        rows = [[('➖ Очистить', 'admin:player:clear')]] if field != 'username' else []
        rows.append([('↩️ К участнику', 'admin:player:back')])
        sent = await _answer(message, (error + '\n\n' if error else '') + prompt, reply_markup=keyboard(rows))
        form['message_id'] = sent.message_id

    async def results_screen(message, page=0):
        if not store.game()['ended_at']:
            await _answer(message, 'Игра ещё не завершена.')
            return
        result_rows = '''WITH result_rows AS (
            SELECT p.user_id, p.username, a.received_at FROM assignments a
                JOIN participants p ON p.user_id=a.santa_id
                WHERE a.received_at IS NOT NULL OR p.blocked_at IS NULL OR p.ban_missing IS NOT 0
            UNION ALL
            SELECT p.user_id, p.username, NULL AS received_at FROM participants p
                WHERE p.ban_missing=1 AND NOT EXISTS
                    (SELECT 1 FROM assignments a WHERE a.santa_id=p.user_id)
        )'''
        total, received = store.db.execute(result_rows + ' SELECT COUNT(*), COUNT(received_at) FROM result_rows').fetchone()
        missing = total - received
        if page < 0 or (page and page * 30 >= missing):
            return
        text = f'Получение подтверждено: {received} из {total}\n\n'
        if not total:
            text += 'Нет назначений для итогов'
        elif not missing:
            text += 'Получение всех подарков подтверждено.'
        else:
            players = store.db.execute(result_rows + ''' SELECT username FROM result_rows
                WHERE received_at IS NULL ORDER BY lower(username), user_id LIMIT 30 OFFSET ?''',
                (page * 30,)).fetchall()
            text += 'Санты, чьи подарки не подтверждены получателями:\n' + '\n'.join('@' + p['username'] for p in players)
        nav = []
        if page:
            nav.append(('⬅️', f'admin:results:{page-1}'))
        if (page + 1) * 30 < missing:
            nav.append(('➡️', f'admin:results:{page+1}'))
        rows = [nav] if nav else []
        rows.append([('↩️ В меню', 'menu')])
        await _answer(message, text, reply_markup=keyboard(rows))

    async def moderators_screen(message, page=0):
        count = store.db.execute('SELECT COUNT(*) FROM moderators').fetchone()[0]
        if page < 0 or (page and page * 10 >= count):
            page = 0
        mods = store.db.execute('SELECT user_id FROM moderators ORDER BY user_id LIMIT 10 OFFSET ?',
                                (page * 10,)).fetchall()
        rows = [[(f"➖ Отозвать {row['user_id']}", f"admin:mods:revoke:{row['user_id']:x}")] for row in mods]
        nav = []
        if page:
            nav.append(('⬅️', f'admin:mods:{page - 1}'))
        if (page + 1) * 10 < count:
            nav.append(('➡️', f'admin:mods:{page + 1}'))
        if nav:
            rows.append(nav)
        rows.extend([[('➕ Выдать права', 'admin:mods:add')], [('↩️ В меню', 'menu')]])
        text = 'Модераторы:\n' + ('\n'.join(str(row['user_id']) for row in mods) if mods else 'Нет модераторов')
        await _answer(message, text, reply_markup=keyboard(rows))

    async def ban_requests_screen(message, page):
        if page < 0:
            return
        requests = store.db.execute('''SELECT r.id, r.ticket_id, p.username FROM ban_requests r
            JOIN participants p ON p.user_id=r.target_id
            WHERE r.resolved_at IS NULL ORDER BY r.id LIMIT 11 OFFSET ?''', (page * 10,)).fetchall()
        rows = [[((f"Тикет №{r['ticket_id']}" if r['ticket_id'] is not None else '@' + r['username']),
                  f"admin:ban:show:{r['id']}")] for r in requests[:10]]
        nav = []
        if page:
            nav.append(('⬅️', f'admin:ban:requests:{page - 1}'))
        if len(requests) > 10:
            nav.append(('➡️', f'admin:ban:requests:{page + 1}'))
        if nav:
            rows.append(nav)
        rows.append([('↩️ В меню', 'menu')])
        await _answer(message, 'Запросы на исключение' if requests else 'Запросов на исключение нет',
                      reply_markup=keyboard(rows))

    async def support_screen(message):
        await _answer(message, 'Выбери тип обращения.\n\n' + ANONYMITY_REMINDER,
            reply_markup=keyboard([[('✉️ Обращение', 'support:request')],
                                   [('🚩 Жалоба на участника', 'support:complaint')],
                                   [('💬 Сообщения модерации', 'tk:list:0')], [('↩️ В меню', 'menu')]]))

    async def staff_list(message, state, page, user_id):
        if state not in ('o', 'c') or page < 0:
            return
        closed = state == 'c'
        rows = store.db.execute('''SELECT t.*,
            COALESCE((SELECT MAX(created_at) FROM ticket_messages m WHERE m.ticket_id=t.id),t.created_at) AS recent
            FROM tickets t WHERE (t.closed_at IS NOT NULL)=?
            ORDER BY recent DESC, t.id DESC LIMIT 11 OFFSET ?''', (closed, page * 10)).fetchall()
        buttons = [[('Открытые', 'mod:list:o:0'), ('Закрытые', 'mod:list:c:0')]]
        for ticket in rows[:10]:
            label = 'Обращение' if ticket['kind'] == 'request' else 'Жалоба'
            buttons.append([(f"#{ticket['id']} — {label}", f"mod:view:{ticket['id']}")])
        nav = []
        if page:
            nav.append(('⬅️', f'mod:list:{state}:{page-1}'))
        if len(rows) > 10:
            nav.append(('➡️', f'mod:list:{state}:{page+1}'))
        if nav:
            buttons.append(nav)
        if user_id != settings.admin_id:
            buttons.append([('🚫 Запросить исключение', 'mod:ban')])
        buttons.append([('↩️ В меню', 'menu')])
        await _answer(message, 'Тикеты' if rows else 'Тикетов нет', reply_markup=keyboard(buttons))

    async def staff_view(message, ticket, user_id):
        label = 'Обращение' if ticket['kind'] == 'request' else 'Жалоба'
        state = 'Закрыт' if ticket['closed_at'] else 'Открыт'
        rows = [[('📜 История', f"mod:h:{ticket['id']}:0")]]
        if ticket['closed_at']:
            rows.append([('Переоткрыть', f"mod:open:{ticket['id']}")])
        else:
            rows.extend([[('Ответить в диалог', f"mod:reply:{ticket['id']}")],
                         [('Закрыть', f"mod:close:{ticket['id']}")]])
        if user_id == settings.admin_id:
            rows.append([('🚫 Исключить участника', f"admin:ban:t:{ticket['id']}")])
        else:
            rows.append([('🚫 Запросить исключение', f"mod:ban:t:{ticket['id']}")])
        rows.append([('↩️ К тикетам', 'mod:list:o:0')])
        photo_error = (ticket['photo_file_id'] and not await _show_ticket_photo(message, ticket['photo_file_id']))
        identity = ''
        if user_id == settings.admin_id:
            reporter = '@' + ticket['reporter_username'] if ticket['reporter_username'] else None
            person = store.participant(ticket['subject_id'])
            subject = '@' + person['username'] if person and person['username'] else None
            if subject is None and (ticket['kind'] == 'complaint' or reporter is None):
                try:
                    chat = await message.bot.get_chat(ticket['subject_id'])
                    subject = '@' + chat.username if chat.username else None
                except TelegramAPIError:
                    pass
            if ticket['kind'] == 'request':
                identity = f"\nАвтор: {reporter or subject or 'ник неизвестен или не установлен'}"
            else:
                identity = (f"\nАвтор жалобы: {reporter or 'ник неизвестен или не установлен'}"
                            f"\nЖалоба на: {subject or 'ник неизвестен или не установлен'}")
        text = f"Тикет №{ticket['id']}\n{label}\n{state}{identity}\n\n{ticket['reason']}\n\n{ANONYMITY_REMINDER}"
        if photo_error:
            text += '\n\nНе удалось показать фото. Попробуй открыть тикет ещё раз.'
        await _answer(message, text,
                             reply_markup=keyboard(rows))

    def subject_ticket(token, user):
        return store.db.execute('''SELECT t.* FROM tickets t WHERE t.subject_token=? AND t.subject_id=?
            AND (t.kind='request' OR EXISTS (SELECT 1 FROM ticket_messages m
                 WHERE m.ticket_id=t.id AND m.side='staff'))''', (token, user)).fetchone()

    async def subject_list(message, user, page):
        if page < 0:
            return
        tickets = store.db.execute('''SELECT t.*,
            COALESCE((SELECT MAX(created_at) FROM ticket_messages m WHERE m.ticket_id=t.id),t.created_at) AS recent
            FROM tickets t WHERE t.subject_id=? AND (t.kind='request' OR EXISTS
            (SELECT 1 FROM ticket_messages m WHERE m.ticket_id=t.id AND m.side='staff'))
            ORDER BY recent DESC,t.id DESC LIMIT 11 OFFSET ?''', (user, page * 10)).fetchall()
        rows = [[('Обращение' if t['kind'] == 'request' else 'Диалог с модерацией',
                  f"tk:v:{t['subject_token']}")] for t in tickets[:10]]
        nav = []
        if page:
            nav.append(('⬅️', f'tk:list:{page-1:x}'))
        if len(tickets) > 10:
            nav.append(('➡️', f'tk:list:{page+1:x}'))
        if nav:
            rows.append(nav)
        rows.append([('↩️ В меню', 'menu')])
        await _answer(message, 'Сообщения модерации' if tickets else 'Диалогов нет', reply_markup=keyboard(rows))

    async def subject_view(message, ticket):
        token = ticket['subject_token']
        text = ('Твоё обращение:\n' + ticket['reason']) if ticket['kind'] == 'request' else 'Диалог с модерацией'
        text += '\n\nЗакрыт' if ticket['closed_at'] else '\n\nОткрыт'
        text += '\n\n' + ANONYMITY_REMINDER
        if ticket['kind'] == 'request' and ticket['photo_file_id'] and not await _show_ticket_photo(message, ticket['photo_file_id']):
            text += '\n\nНе удалось показать фото. Попробуй открыть тикет ещё раз.'
        rows = [[('📜 История', f'tk:h:{token}:0')]]
        if not ticket['closed_at']:
            rows.append([('Ответить модерации', f'tk:r:{token}')])
        rows.append([('↩️ К диалогам', 'tk:list:0')])
        await _answer(message, text, reply_markup=keyboard(rows))

    async def history_screen(message, ticket, page, staff):
        if page < 0:
            return
        count = store.db.execute('SELECT COUNT(*) FROM ticket_messages WHERE ticket_id=?', (ticket['id'],)).fetchone()[0]
        item = store.db.execute('SELECT * FROM ticket_messages WHERE ticket_id=? ORDER BY id DESC LIMIT 1 OFFSET ?',
                                (ticket['id'], page)).fetchone()
        if item is None and page:
            return
        text = (('Модерация' if item['side'] == 'staff' else 'Пользователь') + '\n\n' + item['body']) if item else 'История пуста'
        text += '\n\n' + ANONYMITY_REMINDER
        if item and item['photo_file_id'] and not await _show_ticket_photo(message, item['photo_file_id']):
            text += '\n\nНе удалось показать фото. Попробуй открыть тикет ещё раз.'
        base = f"mod:h:{ticket['id']}:" if staff else f"tk:h:{ticket['subject_token']}:"
        encode = str if staff else lambda n: f'{n:x}'
        nav = []
        if page:
            nav.append(('Новее', base + encode(page - 1)))
        if page + 1 < count:
            nav.append(('Старее', base + encode(page + 1)))
        rows = [nav] if nav else []
        rows.append([('↩️ Назад', f"mod:view:{ticket['id']}" if staff else f"tk:v:{ticket['subject_token']}")])
        await _answer(message, text, reply_markup=keyboard(rows))

    async def ban_reason_screen(message, admin_id, person, label, ticket_id=None):
        forms[admin_id] = {'stage': 'ban_reason', 'target_id': person['user_id'], 'label': label,
                           'ticket_id': ticket_id, 'round_id': store.game()['round_id']}
        await _answer(message, f'Исключить {label}? Выбери причину.', reply_markup=keyboard([
            [('Не может получить или вручить подарок', 'admin:ban:reason:unavailable')],
            [('Нарушение правил', 'admin:ban:reason:rules')], [('↩️ В меню', 'menu')]]))

    async def moderator_ban_reason_screen(message, user, person, label, ticket_id=None):
        forms[user] = {'stage': 'mod_ban_reason', 'target_id': person['user_id'], 'ticket_id': ticket_id,
                       'label': label, 'round_id': store.game()['round_id']}
        await _answer(message, f'Запросить исключение {label}? Выбери причину.', reply_markup=keyboard([
            [('Не может получить или вручить подарок', 'mod:ban:reason:unavailable')],
            [('Нарушение правил', 'mod:ban:reason:rules')], [('↩️ В меню', 'menu')]]))

    async def advance(message, user, value):
        form = forms[user]
        if not profile_form_allowed(user, form):
            forms.pop(user, None)
            await _answer(message, 'Регистрация и редактирование закрыты.')
            return
        if form['stage'] == 'wishes':
            form['wishes'] = value
            form['stage'] = 'exclusions'
            await field(message, form)
            return
        username = message.from_user.username
        if not username:
            await field(message, form, error='Установи @username в Telegram и вернись к этому шагу.')
            return
        async with lock:
            saved = profile_form_allowed(user, form) and store.save_profile(user, username, form['wishes'], value)
        if saved:
            forms.pop(user, None)
            await _answer(message, 'Анкета сохранена.')
        else:
            forms.pop(user, None)
            await _answer(message, 'Регистрация и редактирование закрыты.')

    @router.callback_query()
    async def callback(query):
        await query.answer()
        user = query.from_user.id
        try:
            round_hex, key = query.data.split(':', 1)
        except (AttributeError, ValueError):
            return
        if round_hex != f"{store.game()['round_id']:x}":
            await _answer(query.message, 'Эта кнопка относится к прошлой игре. Открой /start.')
            return
        key, separator, nonce = key.partition('|')
        if guarded(key) and (not separator or screens.get(query.message.chat.id) != (query.message.message_id, nonce)):
            return
        if key == 'gift:confirm':
            form = forms.get(user, {})
            if form.get('stage') != 'reveal_confirm' or form.get('message_id') != query.message.message_id:
                return
            key = f"gift:confirm:{form['edge_id']:x}:{form['revision']:x}"
        elif key.startswith('gift:confirm:'):
            return
        if key == 'menu':
            await menu(query.message, user)
        elif key == 'guide':
            forms.pop(user, None)
            await game_guide(query.message)
        elif key == 'support':
            forms.pop(user, None)
            await support_screen(query.message)
        elif key == 'support:request':
            forms[user] = {'stage': 'ticket_new', 'kind': 'request', 'subject_id': user,
                           'round_id': store.game()['round_id']}
            await _answer(query.message, 'Отправь текст до 1000 символов или одно фото с подписью до 1000 символов.\n\n' + ANONYMITY_REMINDER,
                                       reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
        elif key == 'support:complaint':
            forms.pop(user, None)
            rows = []
            if store.db.execute('SELECT 1 FROM assignments WHERE recipient_id=?', (user,)).fetchone():
                rows.append([('На моего Санту', 'support:complaint:santa')])
            if store.db.execute('SELECT 1 FROM assignments WHERE santa_id=?', (user,)).fetchone():
                rows.append([('На моего получателя', 'support:complaint:recipient')])
            rows.extend([[('На другого участника', 'support:complaint:other')], [('↩️ В меню', 'menu')]])
            await _answer(query.message, 'На кого жалоба?', reply_markup=keyboard(rows))
        elif key.startswith('support:complaint:'):
            role = key.removeprefix('support:complaint:')
            forms.pop(user, None)
            if role == 'other':
                forms[user] = {'stage': 'complaint_lookup', 'round_id': store.game()['round_id']}
                await _answer(query.message, 'Пришли точный @username участника.',
                                           reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
                return
            if role not in ('santa', 'recipient'):
                return
            column = 'recipient_id' if role == 'santa' else 'santa_id'
            edge = store.db.execute(f'SELECT * FROM assignments WHERE {column}=?', (user,)).fetchone()
            if edge is None:
                await _answer(query.message, 'Назначения нет. Выбери адресата заново или отправь обращение.')
                return
            subject = edge['santa_id'] if role == 'santa' else edge['recipient_id']
            forms[user] = {'stage': 'ticket_new', 'kind': 'complaint', 'subject_id': subject,
                           'edge_id': edge['id'], 'role': role, 'round_id': store.game()['round_id']}
            await _answer(query.message, 'Отправь текст до 1000 символов или одно фото с подписью до 1000 символов.\n\n' + ANONYMITY_REMINDER,
                                       reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
        elif key == 'mod:ban' or key.startswith('mod:ban:'):
            if not is_staff(user) or user == settings.admin_id:
                forms.pop(user, None)
                return
            if key == 'mod:ban':
                forms[user] = {'stage': 'mod_ban_lookup', 'round_id': store.game()['round_id']}
                await _answer(query.message, 'Пришли числовой Telegram ID из /id или точный @username участника.',
                              reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
            elif key.startswith('mod:ban:t:'):
                try:
                    ticket_id = int(key.removeprefix('mod:ban:t:'))
                    if not 1 <= ticket_id < 2**63:
                        return
                except ValueError:
                    return
                ticket = store.db.execute('SELECT * FROM tickets WHERE id=?', (ticket_id,)).fetchone()
                person = store.participant(ticket['subject_id']) if ticket else None
                if ticket is None or (person is not None and person['blocked_at'] is not None):
                    await _answer(query.message, 'Запрос недоступен или участник не найден.')
                    return
                await moderator_ban_reason_screen(query.message, user, person or {'user_id': ticket['subject_id']},
                                                  f'адресата тикета №{ticket_id}', ticket_id)
            elif key.startswith('mod:ban:reason:'):
                form = forms.get(user, {})
                reason = key.removeprefix('mod:ban:reason:')
                if form.get('stage') != 'mod_ban_reason' or reason not in ('unavailable', 'rules'):
                    return
                sent = await _answer(query.message, f"Отправить администратору запрос на исключение {form['label']}?",
                                     reply_markup=keyboard([[('🚫 Да, отправить', 'mod:ban:confirm')],
                                                            [('↩️ В меню', 'menu')]]))
                form.update(stage='mod_ban_confirm', reason=reason, message_id=sent.message_id)
            elif key == 'mod:ban:confirm':
                form = forms.get(user, {})
                if form.get('stage') != 'mod_ban_confirm' or form.get('message_id') != query.message.message_id:
                    return
                forms.pop(user, None)
                result = store.request_ban(user, settings.admin_id, form['target_id'], form['reason'],
                                           form['round_id'], datetime.now(timezone.utc), form['ticket_id'])
                answers = {'created': 'Запрос сохранён; уведомление администратору поставлено на доставку.',
                           'pending': 'Запрос на исключение этого участника уже ожидает решения.',
                           'unavailable': 'Запрос недоступен или участник не найден.'}
                await _answer(query.message, answers[result])
        elif key.startswith('mod:'):
            forms.pop(user, None)
            if not is_staff(user):
                return
            parts = key.split(':')
            try:
                if len(parts) == 4 and parts[1] == 'list':
                    await staff_list(query.message, parts[2], int(parts[3]), user)
                    return
                ticket_id = int(parts[2])
                if not 1 <= ticket_id < 2**63:
                    return
                ticket = store.db.execute('SELECT * FROM tickets WHERE id=?', (ticket_id,)).fetchone()
                if ticket is None:
                    await _answer(query.message, 'Тикет не найден.')
                    return
                action = parts[1]
                if action == 'view' and len(parts) == 3:
                    await staff_view(query.message, ticket, user)
                elif action == 'h' and len(parts) == 4:
                    await history_screen(query.message, ticket, int(parts[3]), True)
                elif action == 'reply' and len(parts) == 3 and not ticket['closed_at']:
                    forms[user] = {'stage': 'ticket_reply', 'side': 'staff', 'ticket_id': ticket_id,
                                   'round_id': store.game()['round_id']}
                    await _answer(query.message, 'Отправь текст до 1000 символов или одно фото с подписью до 1000 символов.\n\n' + ANONYMITY_REMINDER,
                                               reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
                elif action in ('close', 'open') and len(parts) == 3:
                    closed = datetime.now(timezone.utc).isoformat() if action == 'close' else None
                    store.db.execute('UPDATE tickets SET closed_at=? WHERE id=? AND (closed_at IS NULL)=?',
                                     (closed, ticket_id, action == 'close'))
                    store.db.commit()
                    await staff_view(query.message, store.db.execute('SELECT * FROM tickets WHERE id=?', (ticket_id,)).fetchone(), user)
            except (ValueError, IndexError, OverflowError):
                return
        elif key.startswith('tk:'):
            forms.pop(user, None)
            parts = key.split(':')
            try:
                if len(parts) == 3 and parts[1] == 'list':
                    await subject_list(query.message, user, int(parts[2], 16))
                    return
                token = parts[2]
                ticket = subject_ticket(token, user)
                if ticket is None:
                    return
                if parts[1] == 'v' and len(parts) == 3:
                    await subject_view(query.message, ticket)
                elif parts[1] == 'h' and len(parts) == 4:
                    await history_screen(query.message, ticket, int(parts[3], 16), False)
                elif parts[1] == 'r' and len(parts) == 3 and not ticket['closed_at']:
                    forms[user] = {'stage': 'ticket_reply', 'side': 'subject', 'ticket_id': ticket['id'],
                                   'round_id': store.game()['round_id']}
                    await _answer(query.message, 'Отправь текст до 1000 символов или одно фото с подписью до 1000 символов.\n\n' + ANONYMITY_REMINDER,
                                               reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
            except (ValueError, IndexError, OverflowError):
                return
        elif key.startswith('admin:ban:requests:') and user == settings.admin_id:
            try:
                page = int(key.removeprefix('admin:ban:requests:'))
                if page < 0 or page >= 2**59:
                    return
            except ValueError:
                return
            forms.pop(user, None)
            await ban_requests_screen(query.message, page)
        elif key.startswith('admin:ban:show:') and user == settings.admin_id:
            try:
                request_id = int(key.removeprefix('admin:ban:show:'))
                if not 1 <= request_id < 2**63:
                    return
            except ValueError:
                return
            forms.pop(user, None)
            card = ban_request_card(store, request_id)
            if card:
                await _answer(query.message, card[0], reply_markup=card[1])
            else:
                await _answer(query.message, 'Запрос уже рассмотрен или не найден.')
        elif (key.startswith('admin:ban:req:') or key.startswith('admin:ban:reject:')) and user == settings.admin_id:
            reject = key.startswith('admin:ban:reject:')
            try:
                request_id = int(key.rsplit(':', 1)[1])
                if not 1 <= request_id < 2**63:
                    return
            except ValueError:
                return
            forms.pop(user, None)
            if reject:
                async with lock:
                    changed = store.reject_ban_request(request_id, store.game()['round_id'], datetime.now(timezone.utc))
                await _answer(query.message, 'Запрос отклонён.' if changed else 'Запрос уже рассмотрен или не найден.')
            else:
                request = store.db.execute('SELECT * FROM ban_requests WHERE id=? AND resolved_at IS NULL',
                                           (request_id,)).fetchone()
                person = store.participant(request['target_id']) if request else None
                if not person or person['blocked_at'] is not None:
                    await _answer(query.message, 'Запрос уже рассмотрен или участник не найден.')
                    return
                label = (f"адресата тикета №{request['ticket_id']}" if request['ticket_id'] is not None
                         else '@' + person['username'])
                await ban_reason_screen(query.message, user, person, label, request['ticket_id'])
        elif key.startswith('admin:ban:t:') and user == settings.admin_id:
            try:
                ticket_id = int(key.removeprefix('admin:ban:t:'))
                if not 1 <= ticket_id < 2**63:
                    return
            except ValueError:
                return
            ticket = store.db.execute('SELECT * FROM tickets WHERE id=?', (ticket_id,)).fetchone()
            person = store.participant(ticket['subject_id']) if ticket else None
            if ticket is None or (person is not None and person['blocked_at'] is not None):
                await _answer(query.message, 'Исключение недоступно или участник не найден.')
                return
            await ban_reason_screen(query.message, user, person or {'user_id': ticket['subject_id']},
                                    f'адресата тикета №{ticket_id}', ticket_id)
        elif key == 'admin:menu' and user == settings.admin_id:
            forms.pop(user, None)
            await admin_menu(query.message)
        elif key == 'admin:late' and user == settings.admin_id:
            forms.pop(user, None)
            if not active_exchange():
                await _answer(query.message, 'Добавление доступно только во время обмена.')
                return
            forms[user] = {'stage': 'late_id', 'round_id': store.game()['round_id']}
            await _answer(query.message, 'Попроси участника сначала открыть бота, ознакомиться с правилами, '
                          'согласиться участвовать и прислать свой числовой ID из /id. '
                          'У участника должен быть установлен @username. Пришли его ID.',
                          reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key in ('admin:late:confirm', 'admin:assignment:confirm') and user == settings.admin_id:
            form = forms.get(user, {})
            stage = 'late_confirm' if key == 'admin:late:confirm' else 'assignment_confirm'
            if form.get('stage') != stage or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                now = datetime.now(timezone.utc)
                if stage == 'late_confirm':
                    result = store.add_unassigned_player(form['new_id'], form['username'],
                                                         form['round_id'], now)
                else:
                    result = store.reassign_pair(form['santa_id'], form['recipient_id'],
                                                 form['santa_edge'], form['recipient_edge'],
                                                 form['round_id'], now)
            answers = {'ok': 'Изменения сохранены. Уведомления поставлены в очередь.',
                       'stale': 'Назначения изменились. Начни заново и проверь новый предпросмотр.',
                       'closed': 'Игра завершена или обмен ещё не начался.',
                       'exists': 'Этот участник уже есть в игре или недоступен для добавления.',
                       'invalid': 'Изменение недоступно: проверь участников и подтверждённые подарки.'}
            await _answer(query.message, answers[result],
                          reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key == 'admin:redraw' and user == settings.admin_id:
            forms.pop(user, None)
            if not active_exchange():
                await _answer(query.message, 'Повторная жеребьёвка доступна только во время обмена.')
                return
            snapshot = store.redraw_snapshot()
            candidates = snapshot['candidates']
            if len(candidates) < 2:
                await _answer(query.message, 'Для повторной жеребьёвки нужно отметить минимум двух участников.')
                return
            missing_out = set(snapshot['missing_outgoing']) - set(candidates)
            missing_in = set(snapshot['missing_incoming']) - set(candidates)
            labels = '\n'.join(player_label(uid) for uid in candidates[:25])
            if len(candidates) > 25:
                labels += f'\n… и ещё {len(candidates) - 25}; отметки видны в списке участников.'
            text = (f'Отмечены ({len(candidates)}):\n{labels}' +
                    '\n\nБудут заполнены недостающие роли и у неотмеченных активных участников; '
                    'остальные существующие назначения не изменятся. Подтверждённые подарки сохранятся.')
            if len(missing_out) == len(missing_in) == 1 and missing_out == missing_in:
                text += ('\nУ одного неотмеченного участника отсутствуют обе роли: его включат '
                         'в новую связь отмеченной группы, чтобы он не дарил себе.')
            if len(snapshot['missing_outgoing']) != len(snapshot['missing_incoming']):
                text += '\nКоличество незаполненных ролей различается: завершить жеребьёвку невозможно.'
            rows = [[('🎲 Провести повторную жеребьёвку', 'admin:redraw:confirm')]]
            if len(candidates) > 25:
                rows.append([('👤 Список участников', 'admin:players:0')])
            rows.append([('↩️ К администрированию', 'admin:menu')])
            sent = await _answer(query.message, text, reply_markup=keyboard(rows))
            forms[user] = {'stage': 'redraw_confirm', 'snapshot': snapshot,
                           'round_id': store.game()['round_id'], 'message_id': sent.message_id}
        elif key == 'admin:redraw:confirm' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'redraw_confirm' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                result = store.redraw_marked(form['snapshot'], form['round_id'], datetime.now(timezone.utc))
            answers = {'ok': 'Повторная жеребьёвка завершена. Уведомления поставлены в очередь.',
                       'stale': 'Состав или назначения изменились. Открой новый предпросмотр.',
                       'closed': 'Игра завершена или обмен ещё не начался.',
                       'too_few': 'Для повторной жеребьёвки нужно отметить минимум двух участников.',
                       'invalid': 'Повторная жеребьёвка недоступна для выбранных участников.',
                       'impossible': 'Невозможно заполнить все роли, сохранив подтверждённые подарки и остальные назначения. Игра не изменена.',
                       'backup_failed': 'Не удалось сохранить резервную копию. Игра не изменена.'}
            await _answer(query.message, answers[result],
                          reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))

        elif key in ('admin:player:reset', 'admin:player:unmark') and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'admin_player_view' or form.get('message_id') != query.message.message_id:
                return
            target, page = form['target_id'], form['page']
            if not active_exchange() or not active_player(target):
                forms.pop(user, None)
                await _answer(query.message, 'Действие доступно только для активного участника во время обмена.')
                return
            if key == 'admin:player:unmark':
                async with lock:
                    result = store.unmark_redraw(target, form['round_id'])
                await admin_player_screen(query.message, user, target, page,
                    'Отметка снята.' if result == 'ok' else 'Не удалось снять отметку: игра или участник изменились.')
                return
            outgoing, incoming = edge_for('santa_id', target), edge_for('recipient_id', target)
            text = (f"Санта: {player_label(incoming['santa_id']) if incoming else 'Не назначен'}\n"
                    f"Получатель: {player_label(outgoing['recipient_id']) if outgoing else 'Не назначен'}\n\n"
                    'Сбросить оба назначения и отметить только этого участника? Его Санта останется без '
                    'получателя, а получатель — без Санты. Подтверждённые полученные подарки сбросить нельзя.\n\n'
                    + warning)
            sent = await _answer(query.message, text, reply_markup=keyboard([
                [('🧹 Сбросить и отметить', 'admin:player:reset:confirm')],
                [('↩️ К администрированию', 'admin:menu')]]))
            form.update(stage='player_reset_confirm', outgoing=edge_version(outgoing),
                        incoming=edge_version(incoming), message_id=sent.message_id)
        elif key == 'admin:player:reset:confirm' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'player_reset_confirm' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                result = store.reset_player_assignments(form['target_id'], form['outgoing'], form['incoming'],
                                                        form['round_id'], datetime.now(timezone.utc))
            answers = {'ok': 'Назначения сброшены, участник отмечен.',
                       'already': 'Участник уже отмечен и назначения отсутствуют.',
                       'stale': 'Назначения изменились. Открой новый предпросмотр.',
                       'closed': 'Игра завершена или обмен ещё не начался.',
                       'invalid': 'Нельзя сбросить подтверждённый подарок или изменить этого участника.'}
            await _answer(query.message, answers[result],
                          reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))

        elif key == 'admin:backup:export' and user == settings.admin_id:
            forms.pop(user, None)
            try:
                async with lock:
                    data = store.export_game()
                    round_id = store.game()['round_id']
                await query.message.bot.send_document(user, BufferedInputFile(data, filename=f'bitsanta-round-{round_id}.json'),
                    caption='💾 Копия игры. Храни файл в безопасности: в нём личные данные и назначения.')
            except ValueError:
                await _answer(query.message, 'Копия слишком большая для экспорта через Telegram.')
            except TelegramAPIError:
                await _answer(query.message, 'Не удалось отправить копию. Попробуй ещё раз.')
            else:
                await _answer(query.message, 'Копия игры отправлена файлом.',
                              reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key == 'admin:backup:import' and user == settings.admin_id:
            forms[user] = {'stage': 'backup_input', 'round_id': store.game()['round_id']}
            await _answer(query.message,
                'Пришли файл копии bitSanta в формате JSON (до 20 МиБ). Восстановление заменит текущую игру, '
                'анкеты, тикеты, права модераторов и очередь сообщений. Старые кнопки и ссылки перестанут работать; '
                'уведомления из копии могут быть доставлены повторно.',
                reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key == 'admin:backup:confirm' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'backup_confirm' or form.get('message_id') != query.message.message_id:
                return
            async with lock:
                try:
                    store.import_game(form['data'])
                except ValueError:
                    forms.pop(user, None)
                    await _answer(query.message, 'Копия повреждена или несовместима; текущая игра не изменена.')
                    return
                forms.clear()
                screens.clear()
            await _answer(query.message, 'Игра восстановлена. Старые кнопки и ссылки недействительны; открой /menu.',
                          reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key == 'admin:reset' and user == settings.admin_id:
            forms.pop(user, None)
            sent = await _answer(query.message, 'Удалить все анкеты, назначения, статусы, исключения, тикеты с перепиской и итоги? Права модераторов сохранятся. Неотправленные копии жеребьёвки останутся в очереди для администратора. Старая ссылка и кнопки перестанут работать. Отменить нельзя.',
                reply_markup=keyboard([[('🧹 Да, сбросить всё', 'admin:reset:confirm')], [('↩️ В меню', 'menu')]]))
            forms[user] = {'stage': 'reset_confirm', 'message_id': sent.message_id, 'round_id': store.game()['round_id']}
        elif key == 'admin:reset:confirm' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'reset_confirm' or form.get('message_id') != query.message.message_id:
                return
            async with lock:
                changed = store.reset(form['round_id'], getattr(settings, 'draw_at', None))
                if changed:
                    forms.clear()
            if changed:
                await admin_menu(query.message)
            else:
                forms.pop(user, None)
                await _answer(query.message, 'Эта кнопка относится к прошлой игре. Открой /start.')
        elif key == 'admin:finish' and user == settings.admin_id:
            forms.pop(user, None)
            game = store.game()
            if not game['drawn_at']:
                await _answer(query.message, 'Сначала проведи жеребьёвку')
            elif game['ended_at']:
                await results_screen(query.message)
            else:
                sent = await _answer(query.message, 'Завершить игру? После этого участники больше не смогут подтвердить получение подарка.',
                    reply_markup=keyboard([[('✅ Завершить', 'admin:finish:confirm')], [('↩️ В меню', 'menu')]]))
                forms[user] = {'stage': 'finish_confirm', 'message_id': sent.message_id, 'round_id': game['round_id']}
        elif key == 'admin:finish:confirm' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'finish_confirm' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                store.finish(form['round_id'], datetime.now(timezone.utc))
            await results_screen(query.message)
        elif key.startswith('admin:results:') and user == settings.admin_id:
            forms.pop(user, None)
            try:
                page = int(key.removeprefix('admin:results:'))
                if page > 2**31:
                    return
            except ValueError:
                return
            await results_screen(query.message, page)
        elif key == 'admin:players:search' and user == settings.admin_id:
            forms[user] = {'stage': 'admin_player_search', 'round_id': store.game()['round_id']}
            await _answer(query.message, 'Пришли точный @username или числовой Telegram ID участника.',
                          reply_markup=keyboard([[('↩️ К участникам', 'admin:players:0')]]))
        elif key.startswith('admin:players:') and user == settings.admin_id:
            try:
                page = int(key.removeprefix('admin:players:'), 16)
                if page < 0 or page >= 2**31:
                    return
            except ValueError:
                return
            forms.pop(user, None)
            await admin_players_screen(query.message, page)
        elif key.startswith('admin:player:view:') and user == settings.admin_id:
            try:
                raw_id, raw_page = key.removeprefix('admin:player:view:').split(':')
                target_id, page = int(raw_id, 16), int(raw_page, 16)
                if not 1 <= target_id < 2**63 or not 0 <= page < 2**31:
                    return
            except ValueError:
                return
            forms.pop(user, None)
            await admin_player_screen(query.message, user, target_id, page)
        elif key.startswith('admin:assignment:start:') and user == settings.admin_id:
            form = forms.get(user, {})
            role = key.removeprefix('admin:assignment:start:')
            if (form.get('stage') != 'admin_player_view' or form.get('message_id') != query.message.message_id
                    or role not in ('recipient', 'santa')):
                return
            if not active_exchange() or not active_player(form['target_id']):
                forms.pop(user, None)
                await _answer(query.message, 'Изменение доступно только для активного участника во время обмена.')
                return
            form.update(stage='assignment_lookup', role=role)
            await _answer(query.message, 'При назначении вручную участники, получающие назначение, снимаются с повторной жеребьёвки. Пришли точный @username или числовой ID нового '
                          + ('получателя.' if role == 'recipient' else 'Санты.'),
                          reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key == 'admin:player:ban' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'admin_player_view' or form.get('message_id') != query.message.message_id:
                return
            person = store.participant(form['target_id'])
            if person is None or person['blocked_at'] is not None:
                forms.pop(user, None)
                await _answer(query.message, 'Исключение недоступно или участник не найден.')
                return
            label = '@' + person['username'] if person['username'] else f"ID {person['user_id']}"
            await ban_reason_screen(query.message, user, person, label)
        elif key.startswith('admin:player:edit:') and user == settings.admin_id:
            form = forms.get(user, {})
            profile_field = key.removeprefix('admin:player:edit:')
            if (form.get('stage') != 'admin_player_view' or form.get('message_id') != query.message.message_id
                    or profile_field not in ('username', 'wishes', 'exclusions')):
                return
            form.update(stage='admin_player_edit', field=profile_field)
            await admin_player_edit_screen(query.message, form)
        elif key == 'admin:player:back' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'admin_player_edit' or form.get('message_id') != query.message.message_id:
                return
            await admin_player_screen(query.message, user, form['target_id'], form['page'])
        elif key == 'admin:player:clear' and user == settings.admin_id:
            form = forms.get(user, {})
            if (form.get('stage') != 'admin_player_edit' or form.get('message_id') != query.message.message_id
                    or form.get('field') not in ('wishes', 'exclusions')):
                return
            forms.pop(user, None)
            async with lock:
                changed = store.update_player(form['target_id'], form['field'], '', form['round_id'], datetime.now(timezone.utc))
            if changed:
                await admin_player_screen(query.message, user, form['target_id'], form['page'], 'Анкета обновлена.')
            else:
                await _answer(query.message, 'Участник не найден или игра изменилась.')
        elif key == 'admin:mods:add' and user == settings.admin_id:
            forms[user] = {'stage': 'mod_add', 'round_id': store.game()['round_id']}
            await _answer(query.message, 'Пришли числовой ID из /id.',
                                       reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
        elif key.startswith('admin:mods:revoke:') and user == settings.admin_id:
            try:
                target = int(key.removeprefix('admin:mods:revoke:'), 16)
            except ValueError:
                return
            if not (1 <= target < 2**52) or not store.db.execute(
                    'SELECT 1 FROM moderators WHERE user_id=?', (target,)).fetchone():
                await moderators_screen(query.message)
                return
            sent = await _answer(query.message, f'Отозвать права у {target}?', reply_markup=keyboard([
                [('✅ Да, отозвать', 'admin:mods:confirm')], [('↩️ В меню', 'menu')]]))
            forms[user] = {'stage': 'mod_revoke', 'target_id': target,
                           'message_id': sent.message_id, 'round_id': store.game()['round_id']}
        elif key == 'admin:mods:confirm' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'mod_revoke' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            store.db.execute('DELETE FROM moderators WHERE user_id=?', (form['target_id'],))
            store.db.commit()
            await moderators_screen(query.message)
        elif key.startswith('admin:mods:') and user == settings.admin_id:
            try:
                page = int(key.removeprefix('admin:mods:'))
            except ValueError:
                return
            forms.pop(user, None)
            await moderators_screen(query.message, page)
        elif key == 'admin:announce' and user == settings.admin_id:
            forms[user] = {'stage': 'announcement_input', 'round_id': store.game()['round_id']}
            await _answer(query.message, 'Пришли текст объявления для всех активных участников (до 3000 символов).',
                          reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key == 'admin:announce:send' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'announcement_confirm' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                count = store.enqueue_announcement(form['body'], form['round_id'], datetime.now(timezone.utc))
            if count is None:
                text = 'Игра изменилась. Открой администрирование заново.'
            elif count == 0:
                text = 'Нет активных участников. Объявление не отправлено.'
            else:
                text = f'Объявление поставлено в очередь для {count} участников.'
            await _answer(query.message, text, reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
        elif key == 'admin:ban' and user == settings.admin_id:
            game = store.game()
            forms.pop(user, None)
            forms[user] = {'stage': 'ban_lookup', 'round_id': game['round_id']}
            await _answer(query.message, 'Пришли числовой Telegram ID из /id или точный @username участника.',
                                       reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
        elif key.startswith('admin:ban:reason:') and user == settings.admin_id:
            form = forms.get(user, {})
            reason = key.removeprefix('admin:ban:reason:')
            if form.get('stage') != 'ban_reason' or reason not in ('unavailable', 'rules'):
                return
            label = form['label']
            sent = await _answer(query.message, f'Исключить {label}? Отменить нельзя. Учитывать его неподтверждённый подарок в итогах, если он есть?', reply_markup=keyboard([
                [('🚫 Исключить и учитывать', 'admin:ban:confirm:yes')],
                [('🚫 Исключить и не учитывать', 'admin:ban:confirm:no')], [('↩️ В меню', 'menu')]]))
            form.update(stage='ban_confirm', reason=reason, message_id=sent.message_id)
        elif key in ('admin:ban:confirm:yes', 'admin:ban:confirm:no') and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'ban_confirm' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                changed = store.exclude(form['target_id'], form['reason'], form['round_id'],
                                        datetime.now(timezone.utc), form.get('ticket_id'),
                                        count_missing=key.endswith(':yes'))
            await _answer(query.message, 'Участник исключён.' if changed else 'Исключение недоступно или участник не найден.')
        elif key == 'admin:draw' and user == settings.admin_id:
            forms.pop(user, None)
            game = store.game()
            if game['ended_at']:
                await _answer(query.message, 'Игра завершена. Для новой игры сначала сбрось текущую.')
            elif game['drawn_at']:
                await _answer(query.message, 'Жеребьёвка уже состоялась')
            elif store.count() < 2:
                await _answer(query.message, 'Для одного круга нужны минимум 2 участника')
            else:
                sent = await _answer(query.message, 'Запустить жеребьёвку?', reply_markup=keyboard([
                    [('🎲 Да, запустить', 'admin:draw:confirm')], [('↩️ В меню', 'menu')]]))
                forms[user] = {'stage': 'draw_confirm', 'message_id': sent.message_id}
        elif key == 'admin:draw:confirm' and user == settings.admin_id:
            form = forms.get(user, {})
            if form.get('stage') != 'draw_confirm' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                if round_hex != f"{store.game()['round_id']:x}":
                    await _answer(query.message, 'Эта кнопка относится к прошлой игре. Открой /start.')
                    return
                try:
                    result = store.draw(datetime.now(timezone.utc))
                except ValueError:
                    result = 'backup_failed'
            await _answer(query.message, {'ok': 'Жеребьёвка проведена.', 'too_few': 'Для одного круга нужны минимум 2 участника',
                                        'drawn': 'Жеребьёвка уже состоялась',
                                        'ended': 'Игра завершена. Для новой игры сначала сбрось текущую.',
                                        'backup_failed': 'Жеребьёвка не проведена: копия игры слишком большая для экспорта.'}[result])
        elif key == 'recipient':
            forms.pop(user, None)
            row = store.db.execute('SELECT id FROM assignments WHERE santa_id=?', (user,)).fetchone()
            card = recipient_card(store, row['id'], user) if row else None
            if card:
                await _answer(query.message, card[0], reply_markup=card[1])
            else:
                await _answer(query.message, 'Назначения нет')
        elif key == 'incoming':
            forms.pop(user, None)
            row = store.db.execute('SELECT id FROM assignments WHERE recipient_id=?', (user,)).fetchone()
            card = incoming_card(store, row['id'], user) if row else None
            await _answer(query.message, card[0] if card else 'Назначения нет',
                                       reply_markup=card[1] if card else None)
        elif key.startswith('gift:'):
            parts = key.split(':')
            try:
                action, raw_edge = parts[1:3]
                edge_id = int(raw_edge, 16)
                if edge_id <= 0 or edge_id > 2**63 - 1 or f'{edge_id:x}' != raw_edge:
                    return
                if action == 'received' and len(parts) == 3:
                    revision = None
                elif action in ('ready', 'unready', 'reveal', 'confirm') and len(parts) == 4:
                    revision = int(parts[3], 16)
                    if revision < 0 or revision > 2**63 - 1 or f'{revision:x}' != parts[3]:
                        return
                else:
                    return
            except ValueError:
                return
            except IndexError:
                return
            if action == 'reveal':
                forms.pop(user, None)
                edge = store.db.execute('SELECT * FROM assignments WHERE id=?', (edge_id,)).fetchone()
                if (edge and edge['santa_id'] == user and edge['ready'] and not edge['revealed']
                        and edge['revision'] == revision and chat_target(store, edge_id, 'recipient', user)):
                    sent = await _answer(query.message, 'Получатель увидит твой @ник. Отменить раскрытие нельзя.',
                        reply_markup=keyboard([[('✅ Да, раскрыть', 'gift:confirm')],
                                               [('↩️ В меню', 'menu')]]))
                    forms[user] = {'stage': 'reveal_confirm', 'message_id': sent.message_id,
                                   'edge_id': edge_id, 'revision': revision}
                else:
                    card = recipient_card(store, edge_id, user)
                    await _answer(query.message, card[0] if card else 'Назначения нет',
                                               reply_markup=card[1] if card else None)
                return
            if action == 'confirm':
                form = forms.get(user, {})
                if (form.get('stage') != 'reveal_confirm' or form.get('message_id') != query.message.message_id
                        or form.get('edge_id') != edge_id or form.get('revision') != revision):
                    return
                action = 'reveal'
            forms.pop(user, None)
            changed = store.gift_action(action, edge_id, user, revision, datetime.now(timezone.utc))
            if action == 'received' and changed:
                await _answer(query.message, '✅ Получение подарка подтверждено.')
            else:
                card = (incoming_card(store, edge_id, user) if action == 'received'
                        else recipient_card(store, edge_id, user))
                await _answer(query.message, card[0] if card else 'Назначения нет',
                                           reply_markup=card[1] if card else None)
        elif key.startswith('chat:'):
            forms.pop(user, None)
            parts = key.split(':')
            try:
                role, raw_edge = parts[1:]
                edge_id = int(raw_edge, 16)
                if edge_id <= 0 or edge_id > 2**63 - 1 or f'{edge_id:x}' != raw_edge:
                    raise ValueError
            except (ValueError, IndexError):
                return
            if chat_target(store, edge_id, role, user) is None:
                await _answer(query.message, 'Назначения нет или игра завершена.')
                return
            forms[user] = {'stage': 'chat', 'edge_id': edge_id, 'role': role,
                           'round_id': store.game()['round_id']}
            target = 'получателю' if role == 'recipient' else 'твоему Санте'
            await _answer(query.message, f'Отправь сообщение или одно фото {target}. Не указывай имя или контакты и проверь фото на личные данные, если нужна анонимность.',
                                       reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
        elif key == 'stats':
            forms.pop(user, None)
            await _answer(query.message, f'Участников в игре: {store.count()}')
        elif key == 'rules':
            forms.pop(user, None)
            await _answer(query.message, game_rules(), parse_mode='Markdown')
        elif key == 'reg:view':
            forms.pop(user, None)
            participant = store.participant(user)
            if (store.game()['ended_at'] is not None or participant is None
                    or participant['blocked_at'] is not None or participant['withdrawn_at'] is not None):
                await _answer(query.message, 'Анкета доступна активным участникам до завершения игры.')
                return
            text = (f"📋 Твоя анкета\n\nНик: @{participant['username']}\n\n"
                    f"Вишлист: {participant['wishes'] or 'Не указан'}\n\n"
                    f"Банлист: {participant['exclusions'] or 'Не указан'}")
            await _answer(query.message, text, reply_markup=keyboard([
                [('✏️ Изменить пожелания', 'reg:edit')], [('↩️ В меню', 'menu')]]))
        elif key == 'reg:leave':
            forms.pop(user, None)
            participant = store.participant(user)
            if (store.game()['drawn_at'] is not None or participant is None
                    or participant['blocked_at'] is not None or participant['withdrawn_at'] is not None):
                await _answer(query.message, 'Выйти из игры можно только до жеребьёвки, пока ты участвуешь.')
                return
            sent = await _answer(query.message, 'Выйти из игры? Пожелания и стоп-лист будут удалены. До жеребьёвки можно зарегистрироваться снова.',
                                 reply_markup=keyboard([[('🚪 Да, выйти', 'reg:leave:confirm')], [('↩️ В меню', 'menu')]]))
            forms[user] = {'stage': 'leave_confirm', 'message_id': sent.message_id, 'round_id': store.game()['round_id']}
        elif key == 'reg:leave:confirm':
            form = forms.get(user, {})
            if form.get('stage') != 'leave_confirm' or form.get('message_id') != query.message.message_id:
                return
            forms.pop(user, None)
            async with lock:
                changed = store.withdraw(user, form['round_id'], datetime.now(timezone.utc))
            if changed:
                await menu(query.message, user, notice='Ты вышел из игры. До жеребьёвки можно зарегистрироваться снова.')
            else:
                await _answer(query.message, 'Выйти из игры можно только до жеребьёвки, пока ты участвуешь.')
        elif key in ('reg:join', 'reg:edit'):
            participant = store.participant(user)
            if store.game()['ended_at'] or (key == 'reg:join' and store.game()['drawn_at']):
                forms.pop(user, None)
                await _answer(query.message, 'Регистрация и редактирование закрыты.')
            elif participant and participant['blocked_at'] is not None:
                forms.pop(user, None)
                await _answer(query.message, 'Ты больше не участвуешь в игре.')
            elif key == 'reg:edit' and participant and participant['withdrawn_at'] is None:
                forms[user] = {'stage': 'wishes', 'editing': True, 'round_id': store.game()['round_id']}
                await field(query.message, forms[user])
            elif key == 'reg:join' and (participant is None or participant['withdrawn_at'] is not None):
                forms[user] = {'stage': 'reg_token', 'round_id': store.game()['round_id']}
                await _answer(query.message, 'Введи токен регистрации, который выдал организатор.',
                                           reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
            else:
                await menu(query.message, user)
        elif key == 'reg:accept' and forms.get(user, {}).get('stage') == 'consent' and forms[user].get('message_id') == query.message.message_id:
            if store.game()['drawn_at'] is not None:
                forms.pop(user, None)
                await _answer(query.message, 'Регистрация и редактирование закрыты.')
            else:
                forms[user] = {'stage': 'wishes', 'editing': False, 'round_id': store.game()['round_id']}
                await field(query.message, forms[user])
        elif (key.startswith('reg:skip:') and forms.get(user, {}).get('stage') == key.removeprefix('reg:skip:')
              and forms[user].get('message_id') == query.message.message_id):
            # Callback messages are authored by the bot; use the actual user for username.
            await advance_callback(query, user)

    async def advance_callback(query, user):
        form = forms[user]
        if not profile_form_allowed(user, form):
            forms.pop(user, None)
            await _answer(query.message, 'Регистрация и редактирование закрыты.')
            return
        if form['stage'] == 'wishes':
            form['wishes'] = ''
            form['stage'] = 'exclusions'
            await field(query.message, form)
        elif not query.from_user.username:
            await field(query.message, form, error='Установи @username в Telegram и вернись к этому шагу.')
        else:
            async with lock:
                saved = profile_form_allowed(user, form) and store.save_profile(user, query.from_user.username, form['wishes'], '')
            forms.pop(user, None)
            await _answer(query.message, 'Анкета сохранена.' if saved else 'Регистрация и редактирование закрыты.')

    @router.message()
    async def input_text(message):
        user = message.from_user.id
        form = forms.get(user)
        if not form:
            return
        if form.get('stage') == 'backup_input':
            if user != settings.admin_id or form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                return
            document = message.document
            if document is None or (document.file_size is not None and document.file_size > BACKUP_MAX_BYTES):
                await _answer(message, 'Пришли файл копии JSON размером не более 20 МиБ.',
                              reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
                return
            buffer = BackupBuffer()
            try:
                await message.bot.download(document, destination=buffer)
            except (TelegramAPIError, asyncio.TimeoutError, OSError, ValueError):
                await _answer(message, 'Не удалось загрузить файл. Проверь размер и попробуй снова.',
                              reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
                return
            data = buffer.getvalue()
            try:
                info = store.inspect_backup(data)
            except ValueError:
                await _answer(message, 'Копия повреждена или несовместима. Пришли корректный файл.',
                              reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
                return
            phase = 'завершена' if info['ended_at'] else 'обмен подарками' if info['drawn_at'] else 'регистрация'
            sent = await _answer(message,
                f"В копии: раунд {info['round_id']}, участников {info['participants']}, фаза: {phase}.\n\n"
                'Заменить текущую игру, тикеты, права модераторов и очередь данными из копии? '
                'Старые кнопки и ссылки перестанут работать, уведомления могут повториться.',
                reply_markup=keyboard([[('📥 Да, восстановить', 'admin:backup:confirm')],
                                       [('↩️ К администрированию', 'admin:menu')]]))
            forms[user] = {'stage': 'backup_confirm', 'data': data,
                           'round_id': form['round_id'], 'message_id': sent.message_id}
            return
        if form.get('stage') in ('late_id', 'assignment_lookup'):
            if (user != settings.admin_id or form['round_id'] != store.game()['round_id']
                    or not active_exchange()):
                forms.pop(user, None)
                await _answer(message, 'Игра изменилась или обмен завершён. Начни заново.')
                return
            value = (message.text or '').strip()
            if form['stage'] == 'late_id':
                if not (value.isascii() and value.isdecimal() and len(value) <= 16 and 1 <= int(value) < 2**52):
                    await _answer(message, 'Пришли числовой Telegram ID из /id.')
                    return
                new_id = int(value)
                existing = store.participant(new_id)
                if existing and (existing['blocked_at'] is not None or existing['withdrawn_at'] is None):
                    await _answer(message, 'Этот участник уже есть в игре или недоступен для добавления.')
                    return
                try:
                    chat = await message.bot.get_chat(new_id)
                except TelegramAPIError:
                    await _answer(message, 'Не удалось получить личный чат. Участник должен сначала открыть бота и прислать /id.')
                    return
                if chat.type != 'private' or not chat.username:
                    await _answer(message, 'Нужен личный чат с установленным @username. Попроси участника открыть бота и настроить ник.')
                    return
                if form['round_id'] != store.game()['round_id'] or not active_exchange():
                    forms.pop(user, None)
                    await _answer(message, 'Игра изменилась или обмен завершён. Начни заново.')
                    return
                sent = await _answer(message, f'Добавить @{chat.username} (ID {new_id}) без Санты и получателя? '
                    'Участник будет отмечен для повторной жеребьёвки. Убедись, что он согласен с правилами и участием.',
                    reply_markup=keyboard([[('✅ Добавить', 'admin:late:confirm')],
                                           [('↩️ К администрированию', 'admin:menu')]]))
                form.update(stage='late_confirm', new_id=new_id, username=chat.username, message_id=sent.message_id)
                return
            matches = lookup_player(value)
            if len(matches) != 1:
                await _answer(message, 'Участник не найден или ник неоднозначен. Пришли точный @username или числовой ID.')
                return
            other = matches[0]
            if not active_player(other['user_id']):
                await _answer(message, 'Участник исключён или вышел из игры.')
                return
            target = form['target_id']
            if not active_player(target) or target == other['user_id']:
                await _answer(message, 'Нельзя назначить участника самому себе или использовать неактивного участника.')
                return
            santa = target if form['role'] == 'recipient' else other['user_id']
            recipient = other['user_id'] if form['role'] == 'recipient' else target
            outgoing = edge_for('santa_id', santa)
            incoming = edge_for('recipient_id', recipient)
            if outgoing and outgoing['recipient_id'] == recipient:
                await _answer(message, 'Это назначение уже существует.')
                return
            if any(edge and (edge['received_at'] or not active_player(edge['santa_id'])
                             or not active_player(edge['recipient_id'])) for edge in (outgoing, incoming)):
                await _answer(message, 'Нельзя изменить подтверждённый подарок или связь с неактивным участником.')
                return
            text = (f'Сейчас:\n{edge_label(outgoing)}\n{edge_label(incoming)}\n\n'
                    f'Будет:\n{player_label(santa)} → {player_label(recipient)}\n')
            if outgoing and incoming:
                old_santa, old_recipient = incoming['santa_id'], outgoing['recipient_id']
                if old_santa == old_recipient:
                    text += (f'{player_label(old_santa)} останется без получателя и без Санты '
                             '(назначение себе невозможно).\n')
                else:
                    text += f'{player_label(old_santa)} → {player_label(old_recipient)}\n'
            elif outgoing:
                text += f"{player_label(outgoing['recipient_id'])} останется без Санты.\n"
            elif incoming:
                text += f"{player_label(incoming['santa_id'])} останется без получателя.\n"
            sent = await _answer(message, text + '\nУчастники, получающие назначение, снимаются с повторной жеребьёвки.\n\n' + warning, reply_markup=keyboard([
                [('✅ Изменить назначения', 'admin:assignment:confirm')], [('↩️ К администрированию', 'admin:menu')]]))
            form.update(stage='assignment_confirm', santa_id=santa, recipient_id=recipient,
                        santa_edge=edge_version(outgoing), recipient_edge=edge_version(incoming),
                        message_id=sent.message_id)
            return
        if form.get('stage') == 'admin_player_search':
            if user != settings.admin_id or form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                return
            value = (message.text or '').strip()
            if value.isascii() and value.isdecimal() and len(value) <= 19 and 1 <= int(value) < 2**63:
                matches = store.db.execute('SELECT user_id, username FROM participants WHERE user_id=?',
                                           (int(value),)).fetchall()
            else:
                name = value.removeprefix('@')
                matches = (store.db.execute('''SELECT user_id, username FROM participants
                    WHERE username=? COLLATE NOCASE ORDER BY user_id LIMIT 11''', (name,)).fetchall()
                    if re.fullmatch(r'[A-Za-z0-9_]{1,32}', name) else [])
            if len(matches) == 1:
                forms.pop(user, None)
                await admin_player_screen(message, user, matches[0]['user_id'], 0)
            elif matches:
                rows = [[(f"@{person['username']} — ID {person['user_id']}",
                          f"admin:player:view:{person['user_id']:x}:0")] for person in matches[:10]]
                rows.append([('↩️ К участникам', 'admin:players:0')])
                text = 'Найдено несколько участников. Выбери нужного или пришли точный ID.'
                if len(matches) > 10:
                    text += ' Показаны первые 10.'
                await _answer(message, text, reply_markup=keyboard(rows))
            else:
                await _answer(message, 'Участник не найден. Пришли точный @username или числовой Telegram ID.',
                              reply_markup=keyboard([[('↩️ К участникам', 'admin:players:0')]]))
            return
        if form.get('stage') == 'announcement_input':
            if user != settings.admin_id or form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                return
            text = (message.text or '').strip()
            if not text or len(text) > 3000:
                await _answer(message, 'Пришли непустой текст объявления до 3000 символов.',
                              reply_markup=keyboard([[('↩️ К администрированию', 'admin:menu')]]))
                return
            sent = await _answer(message,
                f'Предпросмотр объявления:\n\n{text}\n\nАктивных участников сейчас: {store.count()}. Отправить?',
                reply_markup=keyboard([[('📢 Отправить', 'admin:announce:send')],
                                       [('↩️ К администрированию', 'admin:menu')]]))
            forms[user] = {'stage': 'announcement_confirm', 'body': text,
                           'round_id': form['round_id'], 'message_id': sent.message_id}
            return
        if form.get('stage') == 'admin_player_edit':
            if user != settings.admin_id or form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                return
            value = (message.text or '').strip()
            if form['field'] == 'username':
                value = value.removeprefix('@')
                valid = re.fullmatch(r'[A-Za-z0-9_]{1,32}', value) is not None
                error = 'Пришли корректный @username длиной до 32 символов.'
            else:
                valid = bool(value) and len(value) <= 800
                error = 'Пришли непустой текст до 800 символов или выбери «Очистить».'
            if not valid:
                await admin_player_edit_screen(message, form, error=error)
                return
            forms.pop(user, None)
            async with lock:
                changed = store.update_player(form['target_id'], form['field'], value, form['round_id'], datetime.now(timezone.utc))
            if changed:
                await admin_player_screen(message, user, form['target_id'], form['page'], 'Анкета обновлена.')
            else:
                await _answer(message, 'Участник не найден или игра изменилась.')
            return
        if form.get('stage') == 'reg_token':
            game = store.game()
            participant = store.participant(user)
            if game['round_id'] != form['round_id'] or game['drawn_at'] is not None:
                forms.pop(user, None)
                await _answer(message, 'Регистрация закрыта или игра изменилась. Открой /start.')
            elif participant is not None and (participant['blocked_at'] is not None or participant['withdrawn_at'] is None):
                await menu(message, user)
            elif not hmac.compare_digest((message.text or '').strip().encode(), settings.invite_code.encode()):
                await _answer(message, 'Неверный токен. Попробуй ещё раз или попроси актуальный токен у организатора.')
            else:
                await registration_consent(message, user)
            return
        if form.get('stage') == 'complaint_lookup':
            if form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                await _answer(message, 'Игра изменилась. Выбери адресата заново.')
                return
            text = (message.text or '').strip()
            matches = (store.db.execute('SELECT * FROM participants WHERE username=? COLLATE NOCASE',
                                        (text[1:],)).fetchall() if text.startswith('@') else [])
            if len(matches) != 1 or matches[0]['user_id'] == user:
                await _answer(message, 'Проверь ник, выбери адресата заново или отправь обращение.')
                return
            forms[user] = {'stage': 'ticket_new', 'kind': 'complaint',
                           'subject_id': matches[0]['user_id'], 'round_id': form['round_id']}
            await _answer(message, 'Отправь текст до 1000 символов или одно фото с подписью до 1000 символов.\n\n' + ANONYMITY_REMINDER,
                                 reply_markup=keyboard([[('↩️ В меню', 'menu')]]))
            return
        if form.get('stage') in ('ticket_new', 'ticket_reply'):
            if form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                await _answer(message, 'Игра изменилась. Открой поддержку заново.')
                return
            if form['stage'] == 'ticket_reply':
                ticket = store.db.execute('SELECT * FROM tickets WHERE id=?', (form['ticket_id'],)).fetchone()
                permitted = (ticket is not None and not ticket['closed_at'] and
                             (is_staff(user) if form['side'] == 'staff' else
                              subject_ticket(ticket['subject_token'], user) is not None))
                if not permitted:
                    forms.pop(user, None)
                    await _answer(message, 'Диалог закрыт или доступ недоступен.')
                    return
            photo_file_id = message.photo[-1].file_id if message.photo else None
            text = ((message.caption if photo_file_id else message.text) or '').strip()
            if ((not photo_file_id and not text) or len(text) > 1000
                    or message.forward_origin is not None or message.media_group_id is not None):
                await _answer(message, 'Отправь непересланный текст до 1000 символов или одно фото с подписью до 1000 символов, не альбом.')
                return
            now = datetime.now(timezone.utc)
            if form['stage'] == 'ticket_new':
                saved = store.create_ticket(form['kind'], form['subject_id'], user, text,
                    form['round_id'], now, form.get('edge_id'), form.get('role'), photo_file_id=photo_file_id,
                    reporter_username=message.from_user.username)
                answer = ('Обращение сохранено' if form['kind'] == 'request' else 'Жалоба сохранена') if saved else 'Проверь адресата и выбери его заново или отправь обращение.'
            else:
                saved = store.reply_ticket(form['ticket_id'], user, settings.admin_id, form['side'],
                                           text, form['round_id'], now, photo_file_id=photo_file_id)
                answer = ('Ответ сохранён и поставлен на доставку.' if form['side'] == 'staff'
                          else 'Ответ сохранён.') if saved else 'Диалог закрыт или доступ недоступен.'
            forms.pop(user, None)
            await _answer(message, answer)
            return
        if form.get('stage') == 'mod_add':
            if user != settings.admin_id or form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                return
            text = (message.text or '').strip()
            if not text.isascii() or not text.isdecimal() or len(text) > 16 or not (1 <= int(text) < 2**52):
                await _answer(message, 'Пришли числовой ID от 1 до 4503599627370495.')
                return
            target = int(text)
            if target == settings.admin_id:
                await _answer(message, 'Администратору не нужно выдавать права модератора.')
                return
            store.db.execute('INSERT OR IGNORE INTO moderators(user_id) VALUES (?)', (target,))
            store.db.commit()
            forms.pop(user, None)
            await moderators_screen(message)
            return
        if form.get('stage') in ('ban_lookup', 'mod_ban_lookup'):
            allowed = (user == settings.admin_id if form['stage'] == 'ban_lookup'
                       else user != settings.admin_id and is_staff(user))
            if not allowed or form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                return
            text = (message.text or '').strip()
            if text.isascii() and text.isdecimal() and len(text) <= 16:
                rows = store.db.execute('SELECT * FROM participants WHERE user_id=?', (int(text),)).fetchall()
            else:
                username = text[1:] if text.startswith('@') else text
                rows = store.db.execute('SELECT * FROM participants WHERE username=? COLLATE NOCASE', (username,)).fetchall()
            if len(rows) > 1:
                await _answer(message, 'Несколько участников с таким ником. Пришли числовой ID.')
            elif not rows or rows[0]['blocked_at'] is not None:
                await _answer(message, 'Участник не найден')
            else:
                if form['stage'] == 'ban_lookup':
                    await ban_reason_screen(message, user, rows[0], '@' + rows[0]['username'])
                else:
                    await moderator_ban_reason_screen(message, user, rows[0], '@' + rows[0]['username'])
            return
        if form.get('stage') == 'chat':
            target = chat_target(store, form['edge_id'], form['role'], user)
            if target is None or form['round_id'] != store.game()['round_id']:
                forms.pop(user, None)
                await _answer(message, 'Назначения нет или игра завершена.')
                return
            role = form['role']
            title = '🎅 Сообщение от твоего Санты' if role == 'recipient' else '🎁 Сообщение от твоего получателя'
            reverse = 'santa' if role == 'recipient' else 'recipient'
            photo = message.photo[-1].file_id if message.photo else None
            text = ((message.caption if photo else message.text) or '').strip()
            if (message.forward_origin is not None or message.media_group_id is not None
                    or (not photo and (not text or len(text) > 1500))
                    or (photo and len(text) + sum(ord(char) > 0xffff for char in text) > 950)):
                await _answer(message, 'Отправь непересланный текст до 1500 символов или одно фото с подписью до 950 символов (эмодзи могут занимать два символа). Альбомы не поддерживаются.')
                return
            buttons = _with_menu(store, keyboard([[('💬 Ответить', f"chat:{reverse}:{form['edge_id']:x}")]]))
            try:
                if photo:
                    await message.bot.send_photo(target, photo, caption=title + ('\n\n' + text if text else ''),
                                                 parse_mode=None, reply_markup=buttons)
                else:
                    await message.bot.send_message(target, title + '\n\n' + text, parse_mode=None,
                        link_preview_options=LinkPreviewOptions(is_disabled=True), reply_markup=buttons)
            except TelegramAPIError:
                await _answer(message, 'Не удалось отправить сообщение. Попробуй ещё раз.')
                return
            forms.pop(user, None)
            await _answer(message, 'Сообщение отправлено')
            return
        if form.get('stage') not in ('wishes', 'exclusions'):
            return
        text = (message.text or '').strip()
        if not text or len(text) > 800:
            await field(message, form, error='Введи непустой текст длиной до 800 символов или выбери пропуск.')
            return
        await advance(message, user, text)

    return router
