import os
import asyncio
import json
from datetime import datetime, timezone
import sqlite3
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from bitsanta.__main__ import Settings
from bitsanta.store import BACKUP_MAX_BYTES, GameStore


class SettingsTests(unittest.TestCase):
    def test_configuration(self):
        base = {'BOT_TOKEN': '123:secret', 'ADMIN_ID': '123', 'INVITE_CODE': 'abcdefghijklmnop'}
        with patch.dict(os.environ, base, clear=True):
            self.assertIsNone(Settings.from_env().draw_at)
            self.assertEqual(Settings.from_env().db_path, 'bitsanta.sqlite3')
        for name, value in [('BOT_TOKEN', ''), ('ADMIN_ID', '-1'), ('INVITE_CODE', 'bad'), ('DRAW_AT', '2026-01-01T10:00:00')]:
            with self.subTest(name=name), patch.dict(os.environ, {**base, name: value}, clear=True):
                with self.assertRaisesRegex(ValueError, name):
                    Settings.from_env()
        with patch.dict(os.environ, {**base, 'DRAW_AT': '2026-12-20T18:00:00+03:00'}, clear=True):
            self.assertEqual(Settings.from_env().draw_at.utcoffset().total_seconds(), 10800)


class StoreTests(unittest.TestCase):
    def test_backup_roundtrip_restores_complete_state_and_rekeys(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'restored.sqlite3')
            source = GameStore(':memory:')
            target = GameStore(path)
            try:
                for user in (1, 2, 3):
                    source.save_profile(user, f'u{user}', 'книга', 'еда')
                source.db.execute('INSERT INTO moderators VALUES (42)')
                source.db.commit()
                self.assertEqual(source.draw(now), 'ok')
                self.assertTrue(source.create_ticket('request', 80, 80, 'вопрос', 1, now))
                self.assertTrue(source.reply_ticket(1, 42, 42, 'staff', 'ответ', 1, now))
                source.enqueue_announcement('новость', 1, now)
                source.db.execute("INSERT INTO ban_requests(target_id,reason,created_at) VALUES (1,'rules',?)",
                                  (now.isoformat(),))
                source.db.execute("INSERT INTO draw_reminders(round_id,user_id,draw_at) VALUES (1,1,?)",
                                  (now.isoformat(),))
                source.db.execute("INSERT INTO draw_reminders(round_id,user_id,draw_at) VALUES (7,1,?)",
                                  (now.isoformat(),))
                source.db.execute("INSERT INTO outbox(target_id,kind,draw_reminder_id,not_before) "
                                  "VALUES (1,'draw_reminder',1,?)", (now.isoformat(),))
                source.db.execute("UPDATE sqlite_sequence SET seq=100 WHERE name='assignments'")
                source.db.commit()
                data = source.export_game()
                self.assertEqual(source.inspect_backup(data),
                                 {'participants': 3, 'round_id': 1,
                                  'drawn_at': now.isoformat(), 'ended_at': None})
                zoned = json.loads(data)
                zoned['tables']['game'][0]['retired_draw_at'] = '2026-12-20T15:00:00+03:00'
                source.inspect_backup(json.dumps(zoned).encode())
                timestamp_columns = {
                    'game': ('drawn_at', 'ended_at', 'retired_draw_at'),
                    'participants': ('blocked_at', 'withdrawn_at'),
                    'assignments': ('received_at',),
                    'tickets': ('created_at', 'closed_at'),
                    'ticket_messages': ('created_at',),
                    'ban_requests': ('created_at', 'resolved_at'),
                    'draw_reminders': ('draw_at',),
                    'outbox': ('not_before',),
                }
                for table, columns in timestamp_columns.items():
                    for column in columns:
                        for bad in ('invalid', '2026-12-20T12:00:00'):
                            with self.subTest(table=table, column=column, value=bad):
                                broken = json.loads(data)
                                broken['tables'][table][0][column] = bad
                                with self.assertRaises(ValueError):
                                    source.import_game(json.dumps(broken).encode())
                                self.assertEqual(source.export_game(), data)
                for table, column, value in (
                    ('participants', 'ban_missing', 2),
                    ('participants', 'block_reason', 'unknown'),
                    ('assignments', 'ready', 2),
                    ('assignments', 'revealed', -1),
                    ('assignments', 'revision', -1),
                    ('ban_requests', 'resolution', 'unknown'),
                    ('outbox', 'kind', 'unknown'),
                    ('draw_reminders', 'delivered', 2),
                ):
                    with self.subTest(table=table, column=column):
                        broken = json.loads(data)
                        broken['tables'][table][0][column] = value
                        with self.assertRaises(ValueError):
                            source.import_game(json.dumps(broken).encode())
                        self.assertEqual(source.export_game(), data)
                target.db.execute('INSERT INTO moderators VALUES (99)')
                target.db.execute("INSERT INTO draw_backups(round_id,data,not_before) VALUES (9,?,?)",
                                  (b'pending', now.isoformat()))
                target.db.commit()
                with patch('bitsanta.store.secrets.randbelow', side_effect=[0, 6, 8]):
                    target.import_game(data)
                self.assertEqual(target.game()['round_id'], 9)
                self.assertEqual(target.db.execute('SELECT user_id FROM moderators').fetchone()[0], 42)
                self.assertEqual(target.db.execute('SELECT data FROM draw_backups').fetchone()[0], b'pending')
                restored = json.loads(target.export_game())
                original = json.loads(data)
                original['tables']['game'][0]['round_id'] = 9
                original['tables']['draw_reminders'][0]['round_id'] = 9
                self.assertEqual(restored, original)
                target.close()
                target = GameStore(path)
                self.assertEqual(target.game()['round_id'], 9)
                self.assertEqual(json.loads(target.export_game()), original)
            finally:
                source.close()
                target.close()

    def test_invalid_backups_never_change_live_state(self):
        store = GameStore(':memory:')
        try:
            store.save_profile(1, 'alice', '', '')
            before = store.export_game()
            archive = json.loads(before)
            invalid = [b'{', b'{"version":1,"version":1}', b'\xff',
                       b' ' * (BACKUP_MAX_BYTES + 1)]
            for mutate in (
                lambda a: a.update(version=2),
                lambda a: a['tables']['participants'][0].update(user_id=True),
                lambda a: a['tables']['participants'][0].update(extra='x'),
                lambda a: a['tables']['game'][0].update(ended_at='2026-01-01'),
                lambda a: a['tables']['participants'].append(a['tables']['participants'][0].copy()),
                lambda a: a['sqlite_sequence'].update(assignments=-1),
                lambda a: a['tables']['outbox'].append(
                    dict(id=1, target_id=1, kind='announcement', assignment_id=None,
                         ticket_message_id=None, ban_request_id=None, draw_reminder_id=None,
                         announcement_id=999, not_before='2026-12-20T00:00:00+00:00')),
            ):
                value = json.loads(before)
                mutate(value)
                invalid.append(json.dumps(value).encode())
            for data in invalid:
                with self.subTest(data=data[:100]):
                    with self.assertRaises(ValueError):
                        store.inspect_backup(data)
                    with self.assertRaises(ValueError):
                        store.import_game(data)
                    self.assertEqual(store.export_game(), before)
        finally:
            store.close()

    def test_backup_fits_localized_content_within_size_limit(self):
        store = GameStore(':memory:')
        try:
            store.save_profile(1, 'alice', 'я' * 500, '')
            with patch('bitsanta.store.BACKUP_MAX_BYTES', 2500):
                data = store.export_game()
                self.assertEqual(store.inspect_backup(data)['participants'], 1)
        finally:
            store.close()

    def test_draw_backup_atomic_snapshot_and_reset_preservation(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        store = GameStore(':memory:')
        try:
            self.assertEqual(store.draw(now), 'too_few')
            for user in (1, 2, 3):
                store.save_profile(user, f'u{user}', '', '')
            with patch('bitsanta.store.BACKUP_MAX_BYTES', 1):
                with self.assertRaises(ValueError):
                    store.draw(now)
            self.assertIsNone(store.game()['drawn_at'])
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM assignments').fetchone()[0], 0)
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM draw_backups').fetchone()[0], 0)
            self.assertEqual(store.draw(now), 'ok')
            backup = store.db.execute('SELECT * FROM draw_backups').fetchone()
            self.assertEqual(backup['round_id'], 1)
            self.assertEqual(backup['not_before'], now.isoformat())
            self.assertEqual(backup['data'], store.export_game())
            self.assertEqual(store.draw(now), 'drawn')
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM draw_backups').fetchone()[0], 1)
            self.assertTrue(store.reset(1, None))
            self.assertEqual(store.db.execute('SELECT data FROM draw_backups').fetchone()[0], backup['data'])
        finally:
            store.close()

    def test_existing_ticket_database_is_migrated_without_data_loss(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'legacy.sqlite3')
            db = sqlite3.connect(path)
            db.executescript('''
                CREATE TABLE participants (user_id INTEGER PRIMARY KEY, username TEXT NOT NULL, wishes TEXT NOT NULL,
                    exclusions TEXT NOT NULL, blocked_at TEXT, block_reason TEXT);
                INSERT INTO participants VALUES (9, 'legacy', 'Пожелание', 'Еда', NULL, NULL);
                CREATE TABLE tickets (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, subject_id INTEGER NOT NULL,
                    subject_token TEXT NOT NULL UNIQUE, reason TEXT NOT NULL, created_at TEXT NOT NULL, closed_at TEXT);
                CREATE TABLE ticket_messages (id INTEGER PRIMARY KEY, ticket_id INTEGER NOT NULL REFERENCES tickets(id),
                    side TEXT NOT NULL, body TEXT NOT NULL, created_at TEXT NOT NULL);
                CREATE TABLE outbox (id INTEGER PRIMARY KEY, target_id INTEGER NOT NULL, kind TEXT NOT NULL,
                    assignment_id INTEGER, ticket_message_id INTEGER, not_before TEXT NOT NULL);
                INSERT INTO tickets VALUES (1, 'request', 90, 'legacy-token', 'Старый вопрос', '2026-01-01', NULL);
                INSERT INTO ticket_messages VALUES (1, 1, 'staff', 'Старый ответ', '2026-01-02');
            ''')
            db.close()
            store = GameStore(path)
            try:
                ticket = store.db.execute('SELECT * FROM tickets WHERE id=1').fetchone()
                message = store.db.execute('SELECT * FROM ticket_messages WHERE id=1').fetchone()
                self.assertEqual(ticket['reason'], 'Старый вопрос')
                self.assertIsNone(ticket['photo_file_id'])
                self.assertEqual(message['body'], 'Старый ответ')
                self.assertIn('ban_request_id', [row['name'] for row in store.db.execute('PRAGMA table_info(outbox)')])
                self.assertIn('draw_reminder_id', [row['name'] for row in store.db.execute('PRAGMA table_info(outbox)')])
                self.assertIn('announcement_id', [row['name'] for row in store.db.execute('PRAGMA table_info(outbox)')])
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM draw_backups').fetchone()[0], 0)
                self.assertEqual(store.enqueue_announcement('Новость', 1, now), 1)
                self.assertIsNone(store.participant(9)['withdrawn_at'])
                self.assertIsNone(store.participant(9)['ban_missing'])
                self.assertEqual(store.participant(9)['wishes'], 'Пожелание')
                self.assertIsNone(ticket['reporter_username'])
                self.assertIsNone(message['photo_file_id'])
                self.assertTrue(store.create_ticket('request', 91, 91, '', 1, now, photo_file_id='initial-photo'))
                self.assertTrue(store.reply_ticket(1, 1, 1, 'staff', 'Фото', 1, now, photo_file_id='reply-photo'))
            finally:
                store.close()
            store = GameStore(path)
            try:
                self.assertEqual(store.db.execute('SELECT photo_file_id FROM tickets WHERE subject_id=91').fetchone()[0], 'initial-photo')
                self.assertEqual(store.db.execute('SELECT photo_file_id FROM ticket_messages WHERE body=?', ('Фото',)).fetchone()[0], 'reply-photo')
                self.assertEqual([row['kind'] for row in store.db.execute('SELECT * FROM outbox ORDER BY id')],
                                 ['announcement', 'ticket_staff_photo', 'ticket_staff'])
            finally:
                store.close()

    def test_announcements_persist_for_active_recipients_and_reset(self):
        now = datetime.fromisoformat('2026-12-20T18:00:00+03:00')
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'announcements.sqlite3')
            store = GameStore(path)
            try:
                self.assertEqual(store.enqueue_announcement('Nobody', 1, now), 0)
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM announcements').fetchone()[0], 0)
                for user in range(1, 5):
                    store.save_profile(user, f'user{user}', '', '')
                self.assertTrue(store.withdraw(3, 1, now))
                self.assertTrue(store.exclude(4, 'rules', 1, now))
                self.assertIsNone(store.enqueue_announcement('Stale', 2, now))
                self.assertEqual(store.enqueue_announcement('Общее сообщение', 1, now), 2)
            finally:
                store.close()
            store = GameStore(path)
            try:
                announcements = store.db.execute('SELECT * FROM announcements').fetchall()
                self.assertEqual(len(announcements), 1)
                self.assertEqual(announcements[0]['body'], 'Общее сообщение')
                rows = store.db.execute("SELECT * FROM outbox WHERE kind='announcement' ORDER BY target_id").fetchall()
                self.assertEqual([row['target_id'] for row in rows], [1, 2])
                self.assertEqual({row['announcement_id'] for row in rows}, {announcements[0]['id']})
                self.assertEqual({row['not_before'] for row in rows}, {'2026-12-20T15:00:00+00:00'})
                self.assertTrue(store.reset(1, None))
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM announcements').fetchone()[0], 0)
                self.assertIsNone(store.enqueue_announcement('Old round', 1, now))
            finally:
                store.close()

    def test_withdrawal_preserves_moderation_and_excludes_player_from_draw(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        store = GameStore(':memory:')
        try:
            for user in (10, 11, 12):
                self.assertTrue(store.save_profile(user, f'user{user}', 'wishes', 'exclusions'))
            store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
            store.db.commit()
            self.assertEqual(store.request_ban(9, 1, 10, 'rules', 1, now), 'created')
            self.assertTrue(store.create_ticket('request', 10, 10, 'Вопрос', 1, now))
            self.assertFalse(store.withdraw(10, 2, now))
            self.assertTrue(store.withdraw(10, 1, now))
            self.assertFalse(store.withdraw(10, 1, now))
            self.assertEqual(store.count(), 2)
            self.assertEqual((store.participant(10)['wishes'], store.participant(10)['exclusions']), ('', ''))
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM tickets').fetchone()[0], 1)
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM ban_requests WHERE resolved_at IS NULL').fetchone()[0], 1)
            self.assertEqual(store.draw(now), 'ok')
            self.assertEqual({row['santa_id'] for row in store.db.execute('SELECT * FROM assignments')}, {11, 12})
            self.assertFalse(store.withdraw(11, 1, now))
            self.assertFalse(store.save_profile(10, 'user10', 'new', ''))
        finally:
            store.close()

    def test_withdrawn_participant_can_rejoin_unless_blocked(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        store = GameStore(':memory:')
        try:
            self.assertTrue(store.save_profile(10, 'user10', 'old', ''))
            self.assertTrue(store.withdraw(10, 1, now))
            self.assertTrue(store.save_profile(10, 'user10', 'new', ''))
            self.assertIsNone(store.participant(10)['withdrawn_at'])
            self.assertEqual(store.count(), 1)
            self.assertTrue(store.withdraw(10, 1, now))
            self.assertTrue(store.exclude(10, 'rules', 1, now))
            self.assertFalse(store.save_profile(10, 'user10', 'new', ''))
            self.assertEqual(store.count(), 0)
        finally:
            store.close()

    def test_admin_player_updates_only_profile_fields_in_current_round(self):
        store = GameStore(':memory:')
        try:
            store.save_profile(10, 'user10', 'old', 'food')
            self.assertFalse(store.update_player(10, 'blocked_at', 'anything', 1))
            self.assertFalse(store.update_player(10, 'wishes', 'wrong round', 2))
            self.assertFalse(store.update_player(99, 'wishes', 'missing', 1))
            self.assertTrue(store.update_player(10, 'wishes', 'new', 1))
            self.assertEqual(store.participant(10)['wishes'], 'new')
            self.assertIsNone(store.participant(10)['blocked_at'])
            self.assertEqual(store.participant(10)['exclusions'], 'food')
        finally:
            store.close()

    def test_profiles_and_phase(self):
        store = GameStore(':memory:')
        try:
            self.assertTrue(store.save_profile(1, 'alice', 'книга', 'печенье'))
            self.assertTrue(store.save_profile(1, 'alice', 'новое', 'еда'))
            self.assertEqual(store.count(), 1)
            self.assertEqual(store.participant(1)['wishes'], 'новое')
            store.db.execute("UPDATE game SET drawn_at='2026-01-01T00:00:00+00:00'")
            store.db.commit()
            self.assertFalse(store.save_profile(2, 'bob', '', ''))
            self.assertEqual(store.count(), 1)
        finally:
            store.close()

    def test_draw_cycles_and_persistence(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        for size in (2, 3, 7):
            with self.subTest(size=size), tempfile.TemporaryDirectory() as directory:
                path = os.path.join(directory, 'game.sqlite3')
                store = GameStore(path)
                self.assertEqual(store.draw(now), 'too_few')
                for user in range(1, size + 1):
                    self.assertTrue(store.save_profile(user, f'u{user}', '', ''))
                    if user == 1:
                        self.assertEqual(store.draw(now), 'too_few')
                        self.assertIsNone(store.game()['drawn_at'])
                self.assertEqual(store.draw(now), 'ok')
                self.assertEqual(store.draw(now), 'drawn')
                store.close()
                store = GameStore(path)
                rows = store.db.execute('SELECT santa_id, recipient_id FROM assignments').fetchall()
                links = {row['santa_id']: row['recipient_id'] for row in rows}
                visited = set()
                current = 1
                for _ in range(size):
                    self.assertNotIn(current, visited)
                    visited.add(current)
                    current = links[current]
                self.assertEqual(current, 1)
                self.assertEqual(len(visited), size)
                self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], size)
                store.close()

    def test_exclusion_relinks_and_preserves_receipts(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        for confirmed in (None, (1, 2), (2, 3)):
            with self.subTest(confirmed=confirmed):
                store = GameStore(':memory:')
                try:
                    for i in range(1, 5):
                        store.save_profile(i, f'user{i}', '', '')
                    store.db.execute("UPDATE game SET drawn_at='2026-01-01T00:00:00+00:00'")
                    store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                         [(1, 2), (2, 3), (3, 4), (4, 1)])
                    if confirmed:
                        store.db.execute('UPDATE assignments SET received_at=? WHERE santa_id=? AND recipient_id=?',
                                         (now.isoformat(), *confirmed))
                    store.db.commit()
                    self.assertTrue(store.exclude(2, 'rules', 1, now))
                    self.assertFalse(store.exclude(2, 'rules', 1, now))
                    edges = {(r['santa_id'], r['recipient_id']): r for r in
                             store.db.execute('SELECT * FROM assignments')}
                    self.assertIn((3, 4), edges)
                    self.assertIn((4, 1), edges)
                    if confirmed:
                        self.assertIn(confirmed, edges)
                        self.assertIsNotNone(edges[confirmed]['received_at'])
                        self.assertNotIn((1, 3), edges)
                    else:
                        self.assertIn((1, 3), edges)
                        self.assertEqual(edges[(1, 3)]['revision'], 0)
                        self.assertEqual(edges[(1, 3)]['ready'], 0)
                    self.assertEqual(store.count(), 3)
                    events = [(r['target_id'], r['kind']) for r in store.db.execute('SELECT * FROM outbox')]
                    self.assertCountEqual(events, [(2, 'player_blocked'), (1, 'recipient_left'), (3, 'santa_left')])
                finally:
                    store.close()

    def test_exclusion_before_draw_and_after_finish(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        store = GameStore(':memory:')
        try:
            for user in range(1, 5):
                store.save_profile(user, f'user{user}', '', '')
            self.assertTrue(store.exclude(2, 'rules', 1, now))
            self.assertFalse(store.save_profile(2, 'user2', 'new wishes', ''))
            self.assertEqual(store.draw(now), 'ok')
            edges = list(store.db.execute('SELECT santa_id, recipient_id FROM assignments'))
            self.assertEqual(len(edges), 3)
            self.assertTrue(all(2 not in tuple(row) for row in edges))
            self.assertTrue(store.finish(1, now))
            before = [tuple(row) for row in store.db.execute('SELECT * FROM assignments ORDER BY id')]
            self.assertTrue(store.exclude(3, 'unavailable', 1, now))
            after = [tuple(row) for row in store.db.execute('SELECT * FROM assignments ORDER BY id')]
            self.assertEqual(after, before)
            self.assertEqual(store.count(), 2)
            events = list(store.db.execute("SELECT kind, target_id FROM outbox WHERE target_id=3"))
            self.assertEqual([tuple(row) for row in events], [('player_blocked', 3)])
            self.assertFalse(store.exclude(3, 'rules', 1, now))
        finally:
            store.close()

    def test_exclusion_never_creates_self_assignment(self):
        store = GameStore(':memory:')
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        try:
            for i in range(1, 3):
                store.save_profile(i, f'user{i}', '', '')
            store.db.execute("UPDATE game SET drawn_at='2026-01-01T00:00:00+00:00'")
            store.db.executemany('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)', [(1, 2), (2, 1)])
            store.db.commit()
            self.assertTrue(store.exclude(2, 'unavailable', 1, now))
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM assignments').fetchone()[0], 0)
            self.assertEqual(store.db.execute('SELECT COUNT(*) FROM outbox WHERE target_id=1').fetchone()[0], 2)
        finally:
            store.close()

    def test_reset_in_all_phases(self):
        now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        for phase in ('registration', 'exchange', 'ended'):
            with self.subTest(phase=phase):
                store = GameStore(':memory:')
                try:
                    for i in range(1, 4):
                        store.save_profile(i, f'user{i}', '', '')
                    store.db.execute('INSERT INTO moderators(user_id) VALUES (9)')
                    store.db.commit()
                    if phase != 'registration':
                        self.assertEqual(store.draw(now), 'ok')
                    if phase == 'ended':
                        self.assertTrue(store.finish(1, now))
                    self.assertTrue(store.reset(1, now))
                    self.assertEqual(store.game()['round_id'], 2)
                    self.assertIsNone(store.game()['drawn_at'])
                    self.assertIsNone(store.game()['ended_at'])
                    self.assertEqual(store.count(), 0)
                    self.assertEqual(store.db.execute('SELECT COUNT(*) FROM moderators').fetchone()[0], 1)
                    self.assertFalse(store.reset(1, now))
                finally:
                    store.close()


class ExchangeChangesTests(unittest.TestCase):
    def setUp(self):
        self.store = GameStore(':memory:')
        self.addCleanup(self.store.close)
        self.now = datetime(2026, 12, 20, tzinfo=timezone.utc)
        for user in range(1, 7):
            self.store.save_profile(user, f'user{user}', 'old', '')
        self.store.db.execute('UPDATE game SET drawn_at=?', (self.now.isoformat(),))
        for santa, recipient in ((1, 2), (2, 3), (3, 4), (4, 1)):
            self.store.db.execute('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)', (santa, recipient))
        self.store.db.commit()

    def edge(self, santa):
        return self.store.db.execute('SELECT * FROM assignments WHERE santa_id=?', (santa,)).fetchone()

    def key(self, santa):
        edge = self.edge(santa)
        return (edge['id'], edge['revision']) if edge else None

    def events(self):
        return [(r['target_id'], r['kind'], r['assignment_id'])
                for r in self.store.db.execute('SELECT * FROM outbox ORDER BY id')]

    def test_late_join_is_unassigned_and_preserves_edges(self):
        self.store.db.execute('UPDATE participants SET withdrawn_at=? WHERE user_id=5', (self.now.isoformat(),))
        self.store.db.commit()
        before = [tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')]
        self.assertEqual(self.store.add_unassigned_player(5, 'new5', 1, self.now), 'ok')
        self.assertEqual([tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')], before)
        self.assertIsNone(self.store.participant(5)['withdrawn_at'])
        self.assertEqual(self.store.redraw_snapshot()['candidates'], (5,))
        self.assertEqual(self.events(), [(5, 'late_joined', None)])
        self.assertEqual(self.store.add_unassigned_player(7, 'u', 2, self.now), 'stale')
        self.assertEqual(self.store.add_unassigned_player(2, 'u', 1, self.now), 'exists')
        self.store.db.execute('UPDATE participants SET blocked_at=? WHERE user_id=6', (self.now.isoformat(),))
        self.store.db.commit()
        self.assertEqual(self.store.add_unassigned_player(6, 'u', 1, self.now), 'invalid')

    def test_two_marked_redraw_and_backup(self):
        self.store.db.execute('UPDATE participants SET withdrawn_at=? WHERE user_id IN (5,6)', (self.now.isoformat(),))
        self.store.db.commit()
        for user in (7, 8):
            self.assertEqual(self.store.add_unassigned_player(user, f'u{user}', 1, self.now), 'ok')
        before = [tuple(row) for row in self.store.db.execute('SELECT * FROM assignments ORDER BY id')]
        snapshot = self.store.redraw_snapshot()
        self.assertEqual(snapshot['candidates'], (7, 8))
        self.assertEqual(self.store.redraw_marked(snapshot, 1, self.now), 'ok')
        self.assertEqual([tuple(row) for row in self.store.db.execute(
            'SELECT * FROM assignments WHERE santa_id<=4 ORDER BY id')], before)
        self.assertEqual((self.edge(7)['recipient_id'], self.edge(8)['recipient_id']), (8, 7))
        self.assertEqual(self.store.redraw_snapshot(), {'candidates': (), 'missing_outgoing': (), 'missing_incoming': ()})
        self.assertFalse(any(kind == 'redraw_marked' for _, kind, _ in self.events()))
        backup = self.store.db.execute('SELECT data FROM draw_backups').fetchone()[0]
        self.assertEqual(backup, self.store.export_game())
        self.store.inspect_backup(backup)

    def test_reset_two_completes_unmarked_holes(self):
        self.store.db.execute('UPDATE participants SET withdrawn_at=? WHERE user_id IN (5,6)', (self.now.isoformat(),))
        self.store.db.commit()
        first = self.key(1)
        fourth = self.key(4)
        self.assertEqual(self.store.reset_player_assignments(1, first, fourth, 1, self.now), 'ok')
        self.assertEqual(self.store.reset_player_assignments(3, self.key(3), self.key(2), 1, self.now), 'ok')
        self.assertEqual(self.store.redraw_marked(self.store.redraw_snapshot(), 1, self.now), 'ok')
        snapshot = self.store.redraw_snapshot()
        self.assertEqual((snapshot['missing_outgoing'], snapshot['missing_incoming']), ((), ()))
        self.assertEqual(self.edge(2)['recipient_id'], 4)
        self.assertEqual(self.edge(4)['recipient_id'], 2)

    def test_singleton_hole_splices_new_edge(self):
        for user in (5, 6):
            self.assertEqual(self.store.reset_player_assignments(user, None, None, 1, self.now), 'ok')
        self.assertEqual(self.store.reassign_pair(1, 3, self.key(1), self.key(2), 1, self.now), 'ok')
        unchanged = self.key(1), self.key(3), self.key(4)
        self.assertEqual(self.store.redraw_marked(self.store.redraw_snapshot(), 1, self.now), 'ok')
        self.assertEqual((self.key(1), self.key(3), self.key(4)), unchanged)
        self.assertIn(self.edge(2)['recipient_id'], (5, 6))
        self.assertEqual(self.store.redraw_snapshot()['missing_incoming'], ())
        self.assertEqual(self.store.redraw_snapshot()['missing_outgoing'], ())

    def test_reset_confirmed_stale_and_unmark(self):
        first, incoming = self.key(1), self.key(4)
        self.store.db.execute('UPDATE assignments SET received_at=? WHERE santa_id=4', (self.now.isoformat(),))
        self.store.db.commit()
        before = self.store.export_game()
        self.assertEqual(self.store.reset_player_assignments(1, first, incoming, 1, self.now), 'invalid')
        self.assertEqual(self.store.export_game(), before)
        self.assertEqual(self.store.reset_player_assignments(1, first, (incoming[0], 99), 1, self.now), 'stale')
        self.assertEqual(self.store.reset_player_assignments(5, None, None, 1, self.now), 'ok')
        self.assertEqual(self.store.reset_player_assignments(5, None, None, 1, self.now), 'already')
        snapshot = self.store.redraw_snapshot()
        self.assertEqual(self.store.redraw_marked(snapshot, 1, self.now), 'too_few')
        self.assertEqual(self.store.unmark_redraw(5, 1), 'ok')
        self.assertEqual(self.store.redraw_marked(snapshot, 1, self.now), 'stale')
        self.assertEqual(self.store.unmark_redraw(5, 1), 'invalid')
        self.assertNotIn((5, 'redraw_marked', None), self.events())

    def test_manual_pair_clears_marks_and_pending_notices(self):
        for user in (5, 6):
            self.assertEqual(self.store.reset_player_assignments(user, None, None, 1, self.now), 'ok')
        self.assertEqual(self.store.reassign_pair(5, 6, None, None, 1, self.now), 'ok')
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())
        self.assertFalse(any(kind == 'redraw_marked' for _, kind, _ in self.events()))

    def test_failed_backup_and_unequal_gaps_roll_back(self):
        for user in (5, 6):
            self.assertEqual(self.store.reset_player_assignments(user, None, None, 1, self.now), 'ok')
        snapshot = self.store.redraw_snapshot()
        before = self.store.export_game()
        with patch.object(self.store, 'export_game', side_effect=ValueError('too large')):
            self.assertEqual(self.store.redraw_marked(snapshot, 1, self.now), 'backup_failed')
        self.assertEqual(self.store.export_game(), before)
        self.store.db.execute('UPDATE participants SET blocked_at=? WHERE user_id=1', (self.now.isoformat(),))
        self.store.db.execute('DELETE FROM assignments WHERE santa_id=1')
        self.store.db.commit()
        before = self.store.export_game()
        self.assertEqual(self.store.redraw_marked(self.store.redraw_snapshot(), 1, self.now), 'impossible')
        self.assertEqual(self.store.export_game(), before)

    def test_candidates_backup_old_import_and_lifecycle(self):
        self.assertEqual(self.store.reset_player_assignments(5, None, None, 1, self.now), 'ok')
        data = self.store.export_game()
        restored = GameStore(':memory:')
        self.addCleanup(restored.close)
        restored.import_game(data)
        self.assertEqual(restored.redraw_snapshot()['candidates'], (5,))
        old = json.loads(data)
        del old['tables']['redraw_candidates']
        restored.import_game(json.dumps(old).encode())
        self.assertEqual(restored.redraw_snapshot()['candidates'], ())
        legacy_draw = GameStore(':memory:')
        self.addCleanup(legacy_draw.close)
        for user in (1, 2):
            legacy_draw.save_profile(user, f'u{user}', '', '')
        self.assertEqual(legacy_draw.draw(self.now), 'ok')
        old_snapshot = json.loads(legacy_draw.db.execute('SELECT data FROM draw_backups').fetchone()[0])
        del old_snapshot['tables']['redraw_candidates']
        restored.import_game(json.dumps(old_snapshot).encode())
        self.assertEqual(restored.redraw_snapshot()['candidates'], ())
        self.assertTrue(self.store.exclude(5, 'rules', 1, self.now))
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())
        self.assertEqual(self.store.reset_player_assignments(6, None, None, 1, self.now), 'ok')
        self.assertTrue(self.store.finish(1, self.now))
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())
        self.assertFalse(any(kind == 'redraw_marked' for _, kind, _ in self.events()))
        self.assertTrue(self.store.reset(1, None))
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())

    def test_swap_changes_four_roles_and_invalidates_old_revision(self):
        first, second = self.key(1), self.key(3)
        self.store.db.execute('UPDATE assignments SET ready=1,revealed=1 WHERE santa_id IN (1,3)')
        self.store.db.commit()
        self.assertEqual(self.store.reassign_pair(1, 4, first, second, 1, self.now), 'ok')
        self.assertEqual((self.edge(1)['recipient_id'], self.edge(3)['recipient_id']), (4, 2))
        self.assertEqual((self.edge(1)['ready'], self.edge(3)['revealed']), (0, 0))
        self.assertEqual(set(self.events()), {(1, 'recipient_changed', self.edge(1)['id']),
                         (3, 'recipient_changed', self.edge(3)['id']),
                         (4, 'santa_changed', self.edge(1)['id']),
                         (2, 'santa_changed', self.edge(3)['id'])})
        self.assertEqual(self.store.reassign_pair(1, 4, first, second, 1, self.now), 'stale')

    def test_missing_edges_and_self_swap_leave_unassigned(self):
        # 1→2 and 2→3 become 1→3; the other two roles must be unassigned.
        self.assertEqual(self.store.reassign_pair(1, 3, self.key(1), self.key(2), 1, self.now), 'ok')
        self.assertIsNone(self.edge(2))
        self.assertIn((2, 'recipient_changed', None), self.events())
        self.assertIn((2, 'santa_changed', None), self.events())
        # Replacing an unassigned Santa against an occupied recipient releases its old Santa.
        self.assertEqual(self.store.reassign_pair(5, 3, None, self.key(1), 1, self.now), 'ok')
        self.assertIsNone(self.edge(1))
        self.assertEqual(self.edge(5)['recipient_id'], 3)
        self.assertIn((1, 'recipient_changed', None), self.events())
        # Neither edge exists, then replacing only an outgoing edge releases its recipient.
        self.assertEqual(self.store.reassign_pair(6, 2, None, None, 1, self.now), 'ok')
        self.assertEqual(self.store.reassign_pair(6, 5, self.key(6), None, 1, self.now), 'ok')
        self.assertIn((2, 'santa_changed', None), self.events())
        self.assertEqual(sum(event[:2] == (2, 'santa_changed') for event in self.events()), 1)

    def test_reassign_validation_preserves_confirmed_and_stale_edges(self):
        first, second = self.key(1), self.key(3)
        self.assertEqual(self.store.reassign_pair(1, 1, first, None, 1, self.now), 'invalid')
        self.assertEqual(self.store.reassign_pair(1, 2, first, first, 1, self.now), 'invalid')
        self.assertEqual(self.store.reassign_pair(1, 4, (first[0], 99), second, 1, self.now), 'stale')
        self.store.db.execute('UPDATE assignments SET received_at=? WHERE santa_id=3', (self.now.isoformat(),))
        self.store.db.commit()
        self.assertEqual(self.store.reassign_pair(1, 4, first, second, 1, self.now), 'invalid')
        self.assertEqual(self.key(1), first)
        self.assertEqual(self.key(3), second)
        self.assertEqual(self.events(), [])
        self.store.db.execute('UPDATE participants SET withdrawn_at=? WHERE user_id=4', (self.now.isoformat(),))
        self.store.db.commit()
        self.assertEqual(self.store.reassign_pair(1, 4, first, second, 1, self.now), 'invalid')

    def test_profile_changes_notify_santa_only_and_player_edits_end_with_game(self):
        edge = self.edge(1)
        self.assertTrue(self.store.save_profile(2, 'user2', 'new', 'food', self.now))
        self.assertTrue(self.store.save_profile(2, 'user2', 'new', 'food', self.now))
        self.assertTrue(self.store.update_player(2, 'exclusions', 'nuts', 1, self.now))
        self.assertEqual(self.events(), [(1, 'profile_updated', edge['id'])] * 2)
        self.assertFalse(self.store.save_profile(9, 'new', '', '', self.now))
        self.store.db.execute('UPDATE participants SET withdrawn_at=? WHERE user_id=5', (self.now.isoformat(),))
        self.store.db.commit()
        self.assertFalse(self.store.save_profile(5, 'user5', '', '', self.now))
        self.assertTrue(self.store.update_player(5, 'wishes', 'admin edit', 1, self.now))
        self.store.db.execute('UPDATE participants SET blocked_at=? WHERE user_id=2', (self.now.isoformat(),))
        self.store.db.commit()
        self.assertTrue(self.store.update_player(2, 'wishes', 'blocked edit', 1, self.now))
        self.assertEqual(self.events(), [(1, 'profile_updated', edge['id'])] * 2)
        self.assertTrue(self.store.finish(1, self.now))
        self.assertEqual(self.events(), [])
        self.assertFalse(self.store.save_profile(2, 'user2', 'later', '', self.now))
        self.assertTrue(self.store.update_player(2, 'wishes', 'later', 1, self.now))
        self.assertEqual(self.store.participant(2)['wishes'], 'later')
        self.assertEqual(self.events(), [])
        self.assertEqual(self.store.add_unassigned_player(9, 'u', 1, self.now), 'closed')
        self.assertEqual(self.store.reassign_pair(1, 4, self.key(1), self.key(3), 1, self.now), 'closed')

    def test_concurrent_revision_change_rejects_reset(self):
        first, second = self.key(1), self.key(3)
        incoming = self.key(4)
        self.assertTrue(self.store.gift_action('ready', first[0], 1, first[1], self.now))
        events = self.events()
        self.assertEqual(self.store.reassign_pair(1, 4, first, second, 1, self.now), 'stale')
        self.assertEqual(self.store.reset_player_assignments(1, first, incoming, 1, self.now), 'stale')
        self.assertEqual(self.events(), events)
        self.assertEqual(self.store.reset_player_assignments(1, self.key(1), incoming, 1, self.now), 'ok')
        self.assertNotIn((2, 'ready', first[0]), self.events())

    def test_exclusion_clears_pending_role_changes_and_backup_roundtrip(self):
        first, second = self.key(1), self.key(2)
        self.assertEqual(self.store.reassign_pair(1, 3, first, second, 1, self.now), 'ok')
        self.assertEqual(self.store.add_unassigned_player(7, 'user7', 1, self.now), 'ok')
        self.assertTrue(self.store.save_profile(3, 'user3', 'new', '', self.now))
        backup = self.store.export_game()
        restored = GameStore(':memory:')
        self.addCleanup(restored.close)
        restored.import_game(backup)
        self.assertEqual([r['kind'] for r in restored.db.execute('SELECT * FROM outbox ORDER BY id')],
                         [event[1] for event in self.events()])
        self.assertTrue(self.store.exclude(7, 'rules', 1, self.now))
        self.assertNotIn('late_joined', [event[1] for event in self.events()])
        self.assertEqual(self.store.redraw_snapshot()['candidates'], ())


class ShutdownTests(unittest.IsolatedAsyncioTestCase):
    async def test_resources_close_even_if_worker_failed(self):
        from bitsanta.__main__ import main
        store = MagicMock()
        bot = MagicMock()
        bot.get_me = AsyncMock(return_value=MagicMock(username='test_bot'))
        bot.session.close = AsyncMock()
        dispatcher = MagicMock()
        async def polling(*args, **kwargs):
            await asyncio.sleep(0)
        async def failing_worker(*args, **kwargs):
            raise RuntimeError('worker failed')
        dispatcher.start_polling = polling
        config = MagicMock(token='123:secret', db_path='unused')
        with patch('bitsanta.__main__.Settings.from_env', return_value=config), \
             patch('bitsanta.__main__.GameStore', return_value=store), \
             patch('bitsanta.__main__.Bot', return_value=bot), \
             patch('bitsanta.__main__.Dispatcher', return_value=dispatcher), \
             patch('bitsanta.__main__.make_router', return_value=object()), \
             patch('bitsanta.__main__.background_loop', failing_worker):
            with self.assertRaisesRegex(RuntimeError, 'worker failed'):
                await main()
        bot.session.close.assert_awaited_once()
        store.close.assert_called_once()

    async def test_store_closes_if_bot_construction_fails(self):
        from bitsanta.__main__ import main
        store = MagicMock()
        config = MagicMock(token='invalid', db_path='unused')
        with patch('bitsanta.__main__.Settings.from_env', return_value=config), \
             patch('bitsanta.__main__.GameStore', return_value=store), \
             patch('bitsanta.__main__.Bot', side_effect=ValueError('invalid token')):
            with self.assertRaises(ValueError):
                await main()
        store.close.assert_called_once()
