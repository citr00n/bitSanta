"""SQLite-backed game state."""
from datetime import datetime, timedelta, timezone
import json
import random
import secrets
import sqlite3

BACKUP_MAX_BYTES = 20 * 1024 * 1024
BACKUP_VERSION = 1
BACKUP_TABLES = (
    'game', 'participants', 'moderators', 'assignments', 'redraw_candidates', 'tickets',
    'ticket_messages', 'ban_requests', 'draw_reminders', 'announcements', 'outbox',
)
SEQUENCE_TABLES = ('assignments', 'ban_requests', 'draw_reminders')
BACKUP_TIMESTAMPS = {
    'game': ('drawn_at', 'ended_at', 'retired_draw_at'),
    'participants': ('blocked_at', 'withdrawn_at'),
    'assignments': ('received_at',),
    'tickets': ('created_at', 'closed_at'),
    'ticket_messages': ('created_at',),
    'ban_requests': ('created_at', 'resolved_at'),
    'draw_reminders': ('draw_at',),
    'outbox': ('not_before',),
}
BACKUP_FLAGS = {
    'participants': ('ban_missing',),
    'assignments': ('ready', 'revealed'),
    'draw_reminders': ('delivered',),
}
BACKUP_CHOICES = {
    'participants': {'block_reason': (None, 'unavailable', 'rules')},
    'ban_requests': {'resolution': (None, 'approved', 'rejected')},
    'outbox': {'kind': ('draw', 'ready', 'unready', 'reveal', 'player_blocked',
                        'recipient_left', 'santa_left', 'ticket_staff', 'ticket_staff_photo',
                        'ban_request', 'draw_reminder', 'announcement', 'profile_updated',
                        'recipient_changed', 'santa_changed', 'late_joined', 'redraw_marked')},
}


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate JSON key')
        result[key] = value
    return result


def _invalid_constant(value):
    raise ValueError('Invalid JSON constant')


def _replace_backup_tables(db, archive):
    for table in reversed(BACKUP_TABLES):
        db.execute(f'DELETE FROM {table}')
    for table in BACKUP_TABLES:
        for row in archive['tables'][table]:
            columns = tuple(row)
            names = ', '.join(f'"{name}"' for name in columns)
            placeholders = ', '.join('?' for _ in columns)
            db.execute(f'INSERT INTO {table} ({names}) VALUES ({placeholders})',
                       tuple(row[name] for name in columns))
    db.execute("DELETE FROM sqlite_sequence WHERE name IN ('assignments', 'ban_requests', 'draw_reminders')")
    db.executemany('INSERT INTO sqlite_sequence(name, seq) VALUES (?, ?)',
                   archive['sqlite_sequence'].items())


def _validate_backup(data):
    if not isinstance(data, bytes) or len(data) > BACKUP_MAX_BYTES:
        raise ValueError('Invalid backup size or type')
    try:
        archive = json.loads(data.decode('utf-8'), object_pairs_hook=_unique_object,
                             parse_constant=_invalid_constant)
        if (type(archive) is not dict or set(archive) != {'version', 'tables', 'sqlite_sequence'}
                or type(archive['version']) is not int or archive['version'] != BACKUP_VERSION
                or type(archive['tables']) is not dict
                or set(archive['tables']) not in (set(BACKUP_TABLES), set(BACKUP_TABLES) - {'redraw_candidates'})
                or type(archive['sqlite_sequence']) is not dict
                or not set(archive['sqlite_sequence']).issubset(SEQUENCE_TABLES)):
            raise ValueError('Invalid backup structure')
        archive['tables'].setdefault('redraw_candidates', [])
        for value in archive['sqlite_sequence'].values():
            if type(value) is not int or not 0 <= value <= 2**63 - 1:
                raise ValueError('Invalid sequence')
        isolated = GameStore(':memory:')
        try:
            for table in BACKUP_TABLES:
                columns = list(isolated.db.execute(f'PRAGMA table_info({table})'))
                rows = archive['tables'][table]
                if type(rows) is not list:
                    raise ValueError('Invalid table')
                for row in rows:
                    if type(row) is not dict or set(row) != {column['name'] for column in columns}:
                        raise ValueError('Invalid columns')
                    for column in columns:
                        value = row[column['name']]
                        if value is None:
                            if column['notnull'] or column['pk']:
                                raise ValueError('Missing required value')
                        elif column['type'] == 'INTEGER':
                            if type(value) is not int or not -(2**63) <= value < 2**63:
                                raise ValueError('Invalid integer')
                        elif column['type'] == 'TEXT':
                            if type(value) is not str:
                                raise ValueError('Invalid text')
                        else:
                            raise ValueError('Unsupported column type')
                    for name in BACKUP_TIMESTAMPS.get(table, ()):
                        value = row[name]
                        if value is not None and datetime.fromisoformat(value).utcoffset() is None:
                            raise ValueError('Timestamp must include a timezone')
                    for name in BACKUP_FLAGS.get(table, ()):
                        if row[name] not in (None, 0, 1):
                            raise ValueError('Invalid status flag')
                    for name, choices in BACKUP_CHOICES.get(table, {}).items():
                        if row[name] not in choices:
                            raise ValueError('Invalid status value')
                    if table == 'assignments' and row['revision'] < 0:
                        raise ValueError('Invalid revision')
            _replace_backup_tables(isolated.db, archive)
            game = isolated.game()
            if (game is None or game['round_id'] <= 0
                    or (game['ended_at'] is not None and game['drawn_at'] is None)
                    or any(game[key] == '' for key in ('drawn_at', 'ended_at'))
                    or (game['drawn_at'] is None and isolated.db.execute(
                        'SELECT 1 FROM assignments LIMIT 1').fetchone())):
                raise ValueError('Invalid game phase')
            for table in SEQUENCE_TABLES:
                maximum = isolated.db.execute(f'SELECT MAX(id) FROM {table}').fetchone()[0]
                if maximum is not None and archive['sqlite_sequence'].get(table, -1) < maximum:
                    raise ValueError('Invalid sequence high-water mark')
            summary = {'participants': isolated.count(), 'round_id': game['round_id'],
                       'drawn_at': game['drawn_at'], 'ended_at': game['ended_at']}
            return archive, summary
        finally:
            isolated.close()
    except (UnicodeError, ValueError, TypeError, OverflowError, RecursionError, sqlite3.Error) as exc:
        raise ValueError('Invalid game backup') from exc


def inspect_backup(data):
    return _validate_backup(data)[1]




class GameStore:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA foreign_keys=ON')
        self.db.execute('PRAGMA secure_delete=ON')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS game (
                id INTEGER PRIMARY KEY CHECK(id=1), round_id INTEGER NOT NULL DEFAULT 1,
                drawn_at TEXT, ended_at TEXT, retired_draw_at TEXT
            );
            INSERT OR IGNORE INTO game(id) VALUES (1);
            CREATE TABLE IF NOT EXISTS participants (
                user_id INTEGER PRIMARY KEY, username TEXT NOT NULL, wishes TEXT NOT NULL,
                exclusions TEXT NOT NULL, blocked_at TEXT, block_reason TEXT, withdrawn_at TEXT, ban_missing INTEGER
            );
            CREATE TABLE IF NOT EXISTS moderators (
                user_id INTEGER PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS assignments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                santa_id INTEGER NOT NULL UNIQUE REFERENCES participants(user_id),
                recipient_id INTEGER NOT NULL UNIQUE REFERENCES participants(user_id),
                ready INTEGER NOT NULL DEFAULT 0, revealed INTEGER NOT NULL DEFAULT 0,
                received_at TEXT, revision INTEGER NOT NULL DEFAULT 0,
                CHECK(santa_id <> recipient_id)
            );
            CREATE TABLE IF NOT EXISTS redraw_candidates (
                user_id INTEGER PRIMARY KEY REFERENCES participants(user_id)
            );
            CREATE TABLE IF NOT EXISTS tickets (
                id INTEGER PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('request','complaint')),
                subject_id INTEGER NOT NULL, subject_token TEXT NOT NULL UNIQUE, reason TEXT NOT NULL,
                created_at TEXT NOT NULL, closed_at TEXT, photo_file_id TEXT, reporter_username TEXT
            );
            CREATE TABLE IF NOT EXISTS ticket_messages (
                id INTEGER PRIMARY KEY, ticket_id INTEGER NOT NULL REFERENCES tickets(id),
                side TEXT NOT NULL CHECK(side IN ('staff','subject')), body TEXT NOT NULL,
                created_at TEXT NOT NULL, photo_file_id TEXT
            );
            CREATE TABLE IF NOT EXISTS ban_requests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                target_id INTEGER NOT NULL REFERENCES participants(user_id),
                ticket_id INTEGER REFERENCES tickets(id),
                reason TEXT NOT NULL CHECK(reason IN ('unavailable','rules')),
                created_at TEXT NOT NULL, resolved_at TEXT, resolution TEXT
            );
            CREATE UNIQUE INDEX IF NOT EXISTS ban_requests_pending_target
                ON ban_requests(target_id) WHERE resolved_at IS NULL;
            CREATE TABLE IF NOT EXISTS draw_reminders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                round_id INTEGER NOT NULL, user_id INTEGER NOT NULL REFERENCES participants(user_id),
                draw_at TEXT NOT NULL, delivered INTEGER NOT NULL DEFAULT 0,
                UNIQUE(round_id, user_id, draw_at)
            );
            CREATE TABLE IF NOT EXISTS announcements (
                id INTEGER PRIMARY KEY, body TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY,
                target_id INTEGER NOT NULL,
                kind TEXT NOT NULL,
                assignment_id INTEGER,
                ticket_message_id INTEGER,
                ban_request_id INTEGER,
                draw_reminder_id INTEGER,
                announcement_id INTEGER REFERENCES announcements(id),
                not_before TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS draw_backups (
                id INTEGER PRIMARY KEY, round_id INTEGER NOT NULL,
                data BLOB NOT NULL, not_before TEXT NOT NULL
            );
        ''')
        for table, column, column_type in (('participants', 'withdrawn_at', 'TEXT'),
                                           ('participants', 'ban_missing', 'INTEGER'),
                                           ('tickets', 'photo_file_id', 'TEXT'),
                                           ('tickets', 'reporter_username', 'TEXT'),
                                           ('ticket_messages', 'photo_file_id', 'TEXT'),
                                           ('outbox', 'ban_request_id', 'INTEGER'),
                                           ('outbox', 'draw_reminder_id', 'INTEGER'),
                                           ('outbox', 'announcement_id', 'INTEGER REFERENCES announcements(id)')):
            columns = {row['name'] for row in self.db.execute(f'PRAGMA table_info({table})')}
            if column not in columns:
                self.db.execute(f'ALTER TABLE {table} ADD COLUMN {column} {column_type}')
        self.db.execute('CREATE INDEX IF NOT EXISTS outbox_announcement_id ON outbox(announcement_id)')
        self.db.commit()

    def close(self):
        self.db.close()

    def export_game(self):
        owns_transaction = not self.db.in_transaction
        if owns_transaction:
            self.db.execute('BEGIN')
        try:
            tables = {table: [dict(row) for row in self.db.execute(f'SELECT * FROM {table} ORDER BY rowid')]
                      for table in BACKUP_TABLES}
            sequences = {row['name']: row['seq'] for row in self.db.execute(
                "SELECT name, seq FROM sqlite_sequence WHERE name IN "
                "('assignments', 'ban_requests', 'draw_reminders') ORDER BY name")}
            data = json.dumps({'version': BACKUP_VERSION, 'tables': tables,
                               'sqlite_sequence': sequences}, ensure_ascii=False,
                              separators=(',', ':')).encode('utf-8')
            if len(data) > BACKUP_MAX_BYTES:
                raise ValueError('Game backup exceeds size limit')
            return data
        finally:
            if owns_transaction:
                self.db.rollback()

    inspect_backup = staticmethod(inspect_backup)

    def import_game(self, data):
        archive, _ = _validate_backup(data)
        self.db.execute('BEGIN IMMEDIATE')
        try:
            current_round = self.game()['round_id']
            imported_round = archive['tables']['game'][0]['round_id']
            used_rounds = {current_round, imported_round}
            used_rounds.update(row['round_id'] for row in archive['tables']['draw_reminders'])
            while True:
                new_round = secrets.randbelow(2**63 - 2) + 1
                if new_round not in used_rounds:
                    break
            _replace_backup_tables(self.db, archive)
            self.db.execute('UPDATE game SET round_id=? WHERE id=1', (new_round,))
            self.db.execute('UPDATE draw_reminders SET round_id=? WHERE round_id=?',
                            (new_round, imported_round))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def game(self):
        return self.db.execute('SELECT * FROM game WHERE id=1').fetchone()

    def participant(self, user_id):
        return self.db.execute('SELECT * FROM participants WHERE user_id=?', (user_id,)).fetchone()

    def count(self):
        return self.db.execute('SELECT COUNT(*) FROM participants WHERE blocked_at IS NULL AND withdrawn_at IS NULL').fetchone()[0]

    def _profile_notification(self, user_id, now):
        edge = self.db.execute('''SELECT a.id, a.santa_id FROM assignments a
            JOIN participants s ON s.user_id=a.santa_id
            WHERE a.recipient_id=? AND s.blocked_at IS NULL AND s.withdrawn_at IS NULL''',
            (user_id,)).fetchone()
        if edge:
            self.db.execute('INSERT INTO outbox(target_id,kind,assignment_id,not_before) VALUES (?,?,?,?)',
                            (edge['santa_id'], 'profile_updated', edge['id'],
                             (now or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()))

    def save_profile(self, user_id, username, wishes, exclusions, now=None):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            participant = self.participant(user_id)
            if (game['ended_at'] is not None
                    or (participant is not None and participant['blocked_at'] is not None)
                    or (game['drawn_at'] is not None and
                        (participant is None or participant['withdrawn_at'] is not None))):
                self.db.rollback()
                return False
            changed = participant is not None and (participant['wishes'] != wishes
                                                     or participant['exclusions'] != exclusions)
            self.db.execute('''INSERT INTO participants(user_id, username, wishes, exclusions)
                VALUES (?, ?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET
                username=excluded.username, wishes=excluded.wishes, exclusions=excluded.exclusions, withdrawn_at=NULL''',
                (user_id, username, wishes, exclusions))
            if game['drawn_at'] is not None and changed:
                self._profile_notification(user_id, now)
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def update_player(self, user_id, field, value, round_id, now=None):
        if field not in ('username', 'wishes', 'exclusions'):
            return False
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            participant = self.participant(user_id)
            if game['round_id'] != round_id or participant is None:
                self.db.rollback()
                return False
            self.db.execute(f'UPDATE participants SET {field}=? WHERE user_id=?', (value, user_id))
            if (game['drawn_at'] is not None and game['ended_at'] is None
                    and participant['blocked_at'] is None and participant['withdrawn_at'] is None
                    and field in ('wishes', 'exclusions') and participant[field] != value):
                self._profile_notification(user_id, now)
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def _replace_edges(self, old_edges, new_pairs, now):
        """Replace edges and enqueue notifications only for changed roles."""
        outgoing = {edge['santa_id']: None for edge in old_edges}
        incoming = {edge['recipient_id']: None for edge in old_edges}
        for santa, recipient in new_pairs:
            outgoing.setdefault(santa, None)
            incoming.setdefault(recipient, None)
        for edge in old_edges:
            self.db.execute("""DELETE FROM outbox WHERE assignment_id=?
                AND kind IN ('draw','ready','unready','reveal','profile_updated')""", (edge['id'],))
            self.db.execute('DELETE FROM assignments WHERE id=?', (edge['id'],))
        for santa, recipient in new_pairs:
            edge_id = self.db.execute('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                      (santa, recipient)).lastrowid
            outgoing[santa] = edge_id
            incoming[recipient] = edge_id
        timestamp = now.astimezone(timezone.utc).isoformat()
        for kind, roles in (('recipient_changed', outgoing), ('santa_changed', incoming)):
            for target, edge_id in roles.items():
                self.db.execute('DELETE FROM outbox WHERE target_id=? AND kind=?', (target, kind))
                if kind == 'recipient_changed':
                    welcome = self.db.execute("""UPDATE outbox SET assignment_id=?
                        WHERE target_id=? AND kind='late_joined'""", (edge_id, target))
                    if welcome.rowcount:
                        continue
                self.db.execute('INSERT INTO outbox(target_id,kind,assignment_id,not_before) VALUES (?,?,?,?)',
                                (target, kind, edge_id, timestamp))
        return outgoing, incoming

    def add_unassigned_player(self, user_id, username, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['round_id'] != round_id:
                self.db.rollback()
                return 'stale'
            if not game['drawn_at'] or game['ended_at']:
                self.db.rollback()
                return 'closed'
            person = self.participant(user_id)
            if person is not None and (person['blocked_at'] is not None
                    or (person['withdrawn_at'] is not None and self.db.execute(
                        'SELECT 1 FROM assignments WHERE santa_id=? OR recipient_id=?',
                        (user_id, user_id)).fetchone())):
                self.db.rollback()
                return 'invalid'
            if person is not None and person['withdrawn_at'] is None:
                self.db.rollback()
                return 'exists'
            self.db.execute('''INSERT INTO participants(user_id,username,wishes,exclusions)
                VALUES (?,?,'','') ON CONFLICT(user_id) DO UPDATE SET username=excluded.username,
                wishes='', exclusions='', withdrawn_at=NULL''', (user_id, username))
            self.db.execute('INSERT OR IGNORE INTO redraw_candidates(user_id) VALUES (?)', (user_id,))
            self.db.execute("DELETE FROM outbox WHERE target_id=? AND kind IN ('late_joined','redraw_marked')",
                            (user_id,))
            self.db.execute('INSERT INTO outbox(target_id,kind,not_before) VALUES (?,?,?)',
                            (user_id, 'late_joined', now.astimezone(timezone.utc).isoformat()))
            self.db.commit()
            return 'ok'
        except BaseException:
            self.db.rollback()
            raise

    def reset_player_assignments(self, user_id, expected_outgoing, expected_incoming, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['round_id'] != round_id:
                self.db.rollback()
                return 'stale'
            if not game['drawn_at'] or game['ended_at']:
                self.db.rollback()
                return 'closed'
            person = self.participant(user_id)
            if person is None or person['blocked_at'] is not None or person['withdrawn_at'] is not None:
                self.db.rollback()
                return 'invalid'
            outgoing = self.db.execute('SELECT * FROM assignments WHERE santa_id=?', (user_id,)).fetchone()
            incoming = self.db.execute('SELECT * FROM assignments WHERE recipient_id=?', (user_id,)).fetchone()
            identity = lambda edge: (edge['id'], edge['revision']) if edge is not None else None
            if identity(outgoing) != expected_outgoing or identity(incoming) != expected_incoming:
                self.db.rollback()
                return 'stale'
            if any(edge['received_at'] is not None for edge in (outgoing, incoming) if edge):
                self.db.rollback()
                return 'invalid'
            if not outgoing and not incoming and self.db.execute(
                    'SELECT 1 FROM redraw_candidates WHERE user_id=?', (user_id,)).fetchone():
                self.db.rollback()
                return 'already'
            self._replace_edges([edge for edge in (outgoing, incoming) if edge], [], now)
            self.db.execute('INSERT OR IGNORE INTO redraw_candidates(user_id) VALUES (?)', (user_id,))
            self.db.execute("""DELETE FROM outbox WHERE target_id=? AND kind IN
                ('recipient_changed','santa_changed','redraw_marked')""", (user_id,))
            self.db.execute('INSERT INTO outbox(target_id,kind,not_before) VALUES (?,?,?)',
                            (user_id, 'redraw_marked', now.astimezone(timezone.utc).isoformat()))
            self.db.commit()
            return 'ok'
        except BaseException:
            self.db.rollback()
            raise

    def unmark_redraw(self, user_id, round_id):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['round_id'] != round_id:
                self.db.rollback()
                return 'stale'
            if not game['drawn_at'] or game['ended_at']:
                self.db.rollback()
                return 'closed'
            cursor = self.db.execute('DELETE FROM redraw_candidates WHERE user_id=?', (user_id,))
            if not cursor.rowcount:
                self.db.rollback()
                return 'invalid'
            self.db.execute("DELETE FROM outbox WHERE target_id=? AND kind='redraw_marked'", (user_id,))
            self.db.commit()
            return 'ok'
        except BaseException:
            self.db.rollback()
            raise

    def redraw_snapshot(self):
        active = "p.blocked_at IS NULL AND p.withdrawn_at IS NULL"
        candidates = tuple(row[0] for row in self.db.execute(
            f'''SELECT p.user_id FROM participants p JOIN redraw_candidates c ON c.user_id=p.user_id
                WHERE {active} ORDER BY p.user_id'''))
        missing_outgoing = tuple(row[0] for row in self.db.execute(
            f'''SELECT p.user_id FROM participants p WHERE {active} AND NOT EXISTS
                (SELECT 1 FROM assignments a WHERE a.santa_id=p.user_id) ORDER BY p.user_id'''))
        missing_incoming = tuple(row[0] for row in self.db.execute(
            f'''SELECT p.user_id FROM participants p WHERE {active} AND NOT EXISTS
                (SELECT 1 FROM assignments a WHERE a.recipient_id=p.user_id) ORDER BY p.user_id'''))
        return {'candidates': candidates, 'missing_outgoing': missing_outgoing,
                'missing_incoming': missing_incoming}

    def redraw_marked(self, expected_snapshot, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['round_id'] != round_id:
                self.db.rollback()
                return 'stale'
            if not game['drawn_at'] or game['ended_at']:
                self.db.rollback()
                return 'closed'
            snapshot = self.redraw_snapshot()
            if snapshot != expected_snapshot:
                self.db.rollback()
                return 'stale'
            candidates = snapshot['candidates']
            if self.db.execute('SELECT COUNT(*) FROM redraw_candidates').fetchone()[0] != len(candidates):
                self.db.rollback()
                return 'invalid'
            if len(candidates) < 2:
                self.db.rollback()
                return 'too_few'
            marked = set(candidates)
            outgoing, incoming = snapshot['missing_outgoing'], snapshot['missing_incoming']
            if not marked.issubset(outgoing) or not marked.issubset(incoming):
                self.db.rollback()
                return 'invalid'
            if len(outgoing) != len(incoming):
                self.db.rollback()
                return 'impossible'
            senders = [user for user in outgoing if user not in marked]
            recipients = [user for user in incoming if user not in marked]
            shuffled = list(candidates)
            random.SystemRandom().shuffle(shuffled)
            pairs = [(user, shuffled[(index + 1) % len(shuffled)])
                     for index, user in enumerate(shuffled)]
            if len(senders) == 1 and senders == recipients:
                santa, recipient = pairs.pop(0)
                pairs.extend(((santa, senders[0]), (senders[0], recipient)))
            else:
                conflicts = [i for i, (s, r) in enumerate(zip(senders, recipients)) if s == r]
                if len(conflicts) == 1:
                    if len(senders) == 1:
                        self.db.rollback()
                        return 'impossible'
                    conflicts.append(0 if conflicts[0] else 1)
                if conflicts:
                    values = [recipients[i] for i in conflicts]
                    for index, value in zip(conflicts, values[1:] + values[:1]):
                        recipients[index] = value
                pairs.extend(zip(senders, recipients))
            self._replace_edges([], pairs, now)
            remaining = self.redraw_snapshot()
            if remaining['missing_outgoing'] or remaining['missing_incoming']:
                self.db.rollback()
                return 'impossible'
            self.db.execute('DELETE FROM redraw_candidates')
            self.db.execute("DELETE FROM outbox WHERE kind='redraw_marked'")
            try:
                backup = self.export_game()
            except ValueError:
                self.db.rollback()
                return 'backup_failed'
            self.db.execute('INSERT INTO draw_backups(round_id,data,not_before) VALUES (?,?,?)',
                            (round_id, backup, now.astimezone(timezone.utc).isoformat()))
            self.db.commit()
            return 'ok'
        except BaseException:
            self.db.rollback()
            raise

    def reassign_pair(self, santa_id, recipient_id, expected_santa_edge, expected_recipient_edge, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['round_id'] != round_id:
                self.db.rollback()
                return 'stale'
            if not game['drawn_at'] or game['ended_at']:
                self.db.rollback()
                return 'closed'
            santa, recipient = self.participant(santa_id), self.participant(recipient_id)
            if (santa_id == recipient_id or santa is None or recipient is None
                    or any(p['blocked_at'] is not None or p['withdrawn_at'] is not None
                           for p in (santa, recipient))):
                self.db.rollback()
                return 'invalid'
            old_santa = self.db.execute('SELECT * FROM assignments WHERE santa_id=?', (santa_id,)).fetchone()
            old_recipient = self.db.execute('SELECT * FROM assignments WHERE recipient_id=?', (recipient_id,)).fetchone()
            identity = lambda edge: (edge['id'], edge['revision']) if edge is not None else None
            if identity(old_santa) != expected_santa_edge or identity(old_recipient) != expected_recipient_edge:
                self.db.rollback()
                return 'stale'
            if ((old_santa and old_santa['recipient_id'] == recipient_id)
                    or any(edge['received_at'] is not None for edge in (old_santa, old_recipient) if edge)):
                self.db.rollback()
                return 'invalid'
            edges = [edge for edge in (old_santa, old_recipient) if edge is not None]
            # Existing edges can involve an excluded player after a confirmed transfer;
            # never create a new edge involving an inactive former partner.
            pairs = [(santa_id, recipient_id)]
            if old_santa and old_recipient:
                other_santa = old_recipient['santa_id']
                other_recipient = old_santa['recipient_id']
                if other_santa != other_recipient:
                    s, r = self.participant(other_santa), self.participant(other_recipient)
                    if all(p['blocked_at'] is None and p['withdrawn_at'] is None for p in (s, r)):
                        pairs.append((other_santa, other_recipient))
            self._replace_edges(edges, pairs, now)
            assigned = {user for pair in pairs for user in pair}
            self.db.executemany('DELETE FROM redraw_candidates WHERE user_id=?', ((user,) for user in assigned))
            self.db.executemany("DELETE FROM outbox WHERE target_id=? AND kind='redraw_marked'",
                                ((user,) for user in assigned))
            self.db.commit()
            return 'ok'
        except BaseException:
            self.db.rollback()
            raise

    def withdraw(self, user_id, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['round_id'] != round_id or game['drawn_at'] is not None:
                self.db.rollback()
                return False
            cursor = self.db.execute('''UPDATE participants SET withdrawn_at=?, wishes='', exclusions=''
                WHERE user_id=? AND blocked_at IS NULL AND withdrawn_at IS NULL''',
                (now.astimezone(timezone.utc).isoformat(), user_id))
            if cursor.rowcount:
                self.db.execute("DELETE FROM outbox WHERE target_id=? AND kind='draw_reminder'", (user_id,))
                self.db.execute('DELETE FROM draw_reminders WHERE user_id=? AND delivered=0', (user_id,))
            self.db.commit()
            return cursor.rowcount == 1
        except BaseException:
            self.db.rollback()
            raise

    def draw(self, now):
        """Create a single cycle and its notification records atomically."""
        now = now.astimezone(timezone.utc).isoformat()
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['ended_at'] is not None:
                self.db.rollback()
                return 'ended'
            if game['drawn_at'] is not None:
                self.db.rollback()
                return 'drawn'
            ids = [row[0] for row in self.db.execute(
                'SELECT user_id FROM participants WHERE blocked_at IS NULL AND withdrawn_at IS NULL')]
            if len(ids) < 2:
                self.db.rollback()
                return 'too_few'
            self.db.execute("DELETE FROM outbox WHERE kind='draw_reminder'")
            random.SystemRandom().shuffle(ids)
            for index, santa in enumerate(ids):
                recipient = ids[(index + 1) % len(ids)]
                cursor = self.db.execute('INSERT INTO assignments(santa_id, recipient_id) VALUES (?, ?)',
                                         (santa, recipient))
                self.db.execute('INSERT INTO outbox(target_id, kind, assignment_id, not_before) VALUES (?, ?, ?, ?)',
                                (santa, 'draw', cursor.lastrowid, now))
            self.db.execute('UPDATE game SET drawn_at=? WHERE id=1', (now,))
            backup = self.export_game()
            self.db.execute('INSERT INTO draw_backups(round_id, data, not_before) VALUES (?, ?, ?)',
                            (game['round_id'], backup, now))
            self.db.commit()
            return 'ok'
        except BaseException:
            self.db.rollback()
            raise

    def enqueue_announcement(self, body, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            if self.game()['round_id'] != round_id:
                self.db.rollback()
                return None
            count = self.count()
            if count:
                cursor = self.db.execute('INSERT INTO announcements(body) VALUES (?)', (body,))
                self.db.execute('''INSERT INTO outbox(target_id,kind,announcement_id,not_before)
                    SELECT user_id, 'announcement', ?, ? FROM participants
                    WHERE blocked_at IS NULL AND withdrawn_at IS NULL''',
                    (cursor.lastrowid, now.astimezone(timezone.utc).isoformat()))
            self.db.commit()
            return count
        except BaseException:
            self.db.rollback()
            raise

    def schedule_draw_reminders(self, now, draw_at):
        now = now.astimezone(timezone.utc)
        game = self.game()
        retired = game['retired_draw_at']
        active = (draw_at is not None and game['drawn_at'] is None
                  and (retired is None or datetime.fromisoformat(retired) != draw_at)
                  and now < draw_at.astimezone(timezone.utc))
        with self.db:
            if not active:
                self.db.execute("DELETE FROM outbox WHERE kind='draw_reminder'")
            else:
                deadline = draw_at.astimezone(timezone.utc).isoformat()
                self.db.execute('''DELETE FROM outbox WHERE kind='draw_reminder' AND draw_reminder_id IN
                    (SELECT id FROM draw_reminders WHERE round_id<>? OR draw_at<>?)''',
                    (game['round_id'], deadline))
                if draw_at.astimezone(timezone.utc) - now <= timedelta(hours=3):
                    self.db.execute('''INSERT OR IGNORE INTO draw_reminders(round_id,user_id,draw_at)
                        SELECT ?, p.user_id, ? FROM participants p
                        WHERE p.blocked_at IS NULL AND p.withdrawn_at IS NULL
                            AND NOT EXISTS (SELECT 1 FROM draw_reminders r
                                WHERE r.round_id=? AND r.user_id=p.user_id AND r.draw_at=?)''',
                        (game['round_id'], deadline, game['round_id'], deadline))
                    self.db.execute('''INSERT INTO outbox(target_id,kind,draw_reminder_id,not_before)
                        SELECT r.user_id, 'draw_reminder', r.id, ? FROM draw_reminders r
                        JOIN participants p ON p.user_id=r.user_id
                        WHERE r.round_id=? AND r.draw_at=? AND r.delivered=0
                            AND p.blocked_at IS NULL AND p.withdrawn_at IS NULL
                            AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.kind='draw_reminder'
                                            AND o.draw_reminder_id=r.id)''',
                        (now.isoformat(), game['round_id'], deadline))

    def gift_action(self, action, edge_id, user_id, revision, now):
        """Apply one gift transition if its assignment and revision remain current."""
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            row = self.db.execute('''SELECT a.*, s.blocked_at AS santa_blocked,
                r.blocked_at AS recipient_blocked FROM assignments a
                JOIN participants s ON s.user_id=a.santa_id
                JOIN participants r ON r.user_id=a.recipient_id WHERE a.id=?''', (edge_id,)).fetchone()
            if (not game['drawn_at'] or game['ended_at'] or row is None
                    or row['santa_blocked'] is not None or row['recipient_blocked'] is not None):
                self.db.rollback()
                return False
            if action == 'received':
                valid = row['recipient_id'] == user_id and row['ready'] and row['received_at'] is None
            else:
                valid = (row['santa_id'] == user_id and row['revision'] == revision
                         and ((action == 'ready' and not row['ready'] and row['received_at'] is None)
                              or (action == 'unready' and row['ready'] and row['received_at'] is None)
                              or (action == 'reveal' and row['ready'] and not row['revealed'])))
            if not valid:
                self.db.rollback()
                return False
            timestamp = now.astimezone(timezone.utc).isoformat()
            if action == 'received':
                self.db.execute('UPDATE assignments SET received_at=?, revision=revision+1 WHERE id=?', (timestamp, edge_id))
            else:
                column = 'revealed' if action == 'reveal' else 'ready'
                value = 0 if action == 'unready' else 1
                self.db.execute(f'UPDATE assignments SET {column}=?, revision=revision+1 WHERE id=?', (value, edge_id))
                self.db.execute('INSERT INTO outbox(target_id,kind,assignment_id,not_before) VALUES (?,?,?,?)',
                                (row['recipient_id'], action, edge_id, timestamp))
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def exclude(self, user_id, reason, round_id, now, ticket_id=None, count_missing=False):
        """Exclude a participant, reconnecting affected edges only during exchange."""
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            person = self.participant(user_id)
            ticket = (self.db.execute('SELECT subject_id FROM tickets WHERE id=?', (ticket_id,)).fetchone()
                      if ticket_id is not None else None)
            if (game['round_id'] != round_id or reason not in ('unavailable', 'rules')
                    or (ticket_id is not None and (ticket is None or ticket['subject_id'] != user_id))
                    or (person is None and ticket is None) or (person is not None and person['blocked_at'] is not None)):
                self.db.rollback()
                return False
            timestamp = now.astimezone(timezone.utc).isoformat()
            if person is None:
                self.db.execute('''INSERT INTO participants(user_id,username,wishes,exclusions,withdrawn_at)
                                VALUES (?, '', '', '', ?)''', (user_id, timestamp))
            outgoing = (self.db.execute('SELECT * FROM assignments WHERE santa_id=?', (user_id,)).fetchone()
                        if game['drawn_at'] else None)
            if game['drawn_at'] and not game['ended_at']:
                incoming = self.db.execute('SELECT * FROM assignments WHERE recipient_id=?', (user_id,)).fetchone()
            else:
                incoming = None
            missing = int(bool(count_missing and outgoing and outgoing['received_at'] is None))
            self.db.execute('UPDATE participants SET blocked_at=?, block_reason=?, ban_missing=? WHERE user_id=?',
                            (timestamp, reason, missing, user_id))
            self.db.execute('DELETE FROM redraw_candidates WHERE user_id=?', (user_id,))
            self.db.execute("DELETE FROM outbox WHERE target_id=? AND kind='draw_reminder'", (user_id,))
            self.db.execute('DELETE FROM draw_reminders WHERE user_id=? AND delivered=0', (user_id,))
            self.db.execute('''UPDATE ban_requests SET resolved_at=?, resolution='approved'
                WHERE target_id=? AND resolved_at IS NULL''', (timestamp, user_id))
            edges = [row for row in (incoming, outgoing) if row is not None] if not game['ended_at'] else []
            for edge in edges:
                self.db.execute("""DELETE FROM outbox WHERE kind IN
                    ('draw','ready','unready','reveal','profile_updated','recipient_changed','santa_changed','late_joined')
                    AND assignment_id=?""", (edge['id'],))
                self.db.execute("DELETE FROM outbox WHERE target_id=? AND kind='recipient_changed'",
                                (edge['santa_id'],))
                self.db.execute("DELETE FROM outbox WHERE target_id=? AND kind='santa_changed'",
                                (edge['recipient_id'],))
                if edge['received_at'] is None:
                    self.db.execute('DELETE FROM assignments WHERE id=?', (edge['id'],))
            self.db.execute("""DELETE FROM outbox WHERE target_id=?
                AND kind IN ('draw','ready','unready','reveal','profile_updated',
                             'recipient_changed','santa_changed','late_joined','redraw_marked')""", (user_id,))
            santa = incoming['santa_id'] if incoming else None
            recipient = outgoing['recipient_id'] if outgoing and not game['ended_at'] else None
            santa_active = santa is not None and self.participant(santa)['blocked_at'] is None
            recipient_active = recipient is not None and self.participant(recipient)['blocked_at'] is None
            new_edge = None
            if (incoming and outgoing and incoming['received_at'] is None and outgoing['received_at'] is None
                    and santa_active and recipient_active and santa != recipient):
                new_edge = self.db.execute('INSERT INTO assignments(santa_id,recipient_id) VALUES (?,?)',
                                           (santa, recipient)).lastrowid
            notifications = [(user_id, 'player_blocked', None)]
            if santa_active:
                notifications.append((santa, 'recipient_left', new_edge))
            if recipient_active:
                notifications.append((recipient, 'santa_left', new_edge))
            self.db.executemany('INSERT INTO outbox(target_id,kind,assignment_id,not_before) VALUES (?,?,?,?)',
                                [(target, kind, edge, timestamp) for target, kind, edge in notifications])
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def request_ban(self, moderator_id, admin_id, target_id, reason, round_id, now, ticket_id=None):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            person = self.participant(target_id)
            moderator = self.db.execute('SELECT 1 FROM moderators WHERE user_id=?', (moderator_id,)).fetchone()
            ticket = (self.db.execute('SELECT kind, subject_id FROM tickets WHERE id=?', (ticket_id,)).fetchone()
                      if ticket_id is not None else None)
            if (self.game()['round_id'] != round_id or moderator_id == admin_id or not moderator
                    or reason not in ('unavailable', 'rules')
                    or (person is not None and person['blocked_at'] is not None)
                    or (ticket_id is not None and (ticket is None or ticket['subject_id'] != target_id))
                    or (person is None and ticket is None)):
                self.db.rollback()
                return 'unavailable'
            if self.db.execute('SELECT 1 FROM ban_requests WHERE target_id=? AND resolved_at IS NULL',
                               (target_id,)).fetchone():
                self.db.rollback()
                return 'pending'
            timestamp = now.astimezone(timezone.utc).isoformat()
            if person is None:
                self.db.execute('''INSERT INTO participants(user_id,username,wishes,exclusions,withdrawn_at)
                                VALUES (?, '', '', '', ?)''', (target_id, timestamp))
            request = self.db.execute('''INSERT INTO ban_requests(target_id,ticket_id,reason,created_at)
                                      VALUES (?,?,?,?)''', (target_id, ticket_id, reason, timestamp))
            self.db.execute('''INSERT INTO outbox(target_id,kind,ban_request_id,not_before)
                            VALUES (?,?,?,?)''', (admin_id, 'ban_request', request.lastrowid, timestamp))
            self.db.commit()
            return 'created'
        except BaseException:
            self.db.rollback()
            raise

    def reject_ban_request(self, request_id, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            if self.game()['round_id'] != round_id:
                self.db.rollback()
                return False
            cursor = self.db.execute('''UPDATE ban_requests SET resolved_at=?, resolution='rejected'
                WHERE id=? AND resolved_at IS NULL''', (now.astimezone(timezone.utc).isoformat(), request_id))
            self.db.commit()
            return cursor.rowcount == 1
        except BaseException:
            self.db.rollback()
            raise

    def create_ticket(self, kind, subject_id, reporter_id, body, round_id, now, edge_id=None, role=None, photo_file_id=None, reporter_username=None):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            valid = self.game()['round_id'] == round_id
            if kind == 'request':
                valid = valid and subject_id == reporter_id
            elif kind == 'complaint':
                valid = valid and subject_id != reporter_id and self.participant(subject_id) is not None
                if edge_id is not None:
                    edge = self.db.execute('SELECT * FROM assignments WHERE id=?', (edge_id,)).fetchone()
                    valid = valid and edge is not None and (
                        (role == 'santa' and edge['recipient_id'] == reporter_id and edge['santa_id'] == subject_id)
                        or (role == 'recipient' and edge['santa_id'] == reporter_id and edge['recipient_id'] == subject_id))
            else:
                valid = False
            if not valid:
                self.db.rollback()
                return False
            self.db.execute('''INSERT INTO tickets(kind,subject_id,subject_token,reason,created_at,photo_file_id,reporter_username)
                            VALUES (?,?,?,?,?,?,?)''',
                            (kind, subject_id, secrets.token_urlsafe(12), body,
                             now.astimezone(timezone.utc).isoformat(), photo_file_id, reporter_username))
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def reply_ticket(self, ticket_id, actor_id, admin_id, side, body, round_id, now, photo_file_id=None):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            ticket = self.db.execute('SELECT * FROM tickets WHERE id=?', (ticket_id,)).fetchone()
            staff = actor_id == admin_id or self.db.execute(
                'SELECT 1 FROM moderators WHERE user_id=?', (actor_id,)).fetchone() is not None
            visible = ticket is not None and (ticket['kind'] == 'request' or self.db.execute(
                "SELECT 1 FROM ticket_messages WHERE ticket_id=? AND side='staff' LIMIT 1", (ticket_id,)).fetchone())
            valid = (self.game()['round_id'] == round_id and ticket is not None and ticket['closed_at'] is None
                     and ((side == 'staff' and staff) or
                          (side == 'subject' and ticket['subject_id'] == actor_id and visible)))
            if not valid:
                self.db.rollback()
                return False
            timestamp = now.astimezone(timezone.utc).isoformat()
            msg = self.db.execute('''INSERT INTO ticket_messages(ticket_id,side,body,created_at,photo_file_id)
                                  VALUES (?,?,?,?,?)''', (ticket_id, side, body, timestamp, photo_file_id))
            if side == 'staff':
                if photo_file_id:
                    self.db.execute('INSERT INTO outbox(target_id,kind,ticket_message_id,not_before) VALUES (?,?,?,?)',
                                    (ticket['subject_id'], 'ticket_staff_photo', msg.lastrowid, timestamp))
                self.db.execute('INSERT INTO outbox(target_id,kind,ticket_message_id,not_before) VALUES (?,?,?,?)',
                                (ticket['subject_id'], 'ticket_staff', msg.lastrowid, timestamp))
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def finish(self, round_id, now):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            if game['round_id'] != round_id or not game['drawn_at'] or game['ended_at']:
                self.db.rollback()
                return False
            self.db.execute('UPDATE game SET ended_at=? WHERE id=1', (now.astimezone(timezone.utc).isoformat(),))
            self.db.execute("""DELETE FROM outbox WHERE kind IN
                ('draw','ready','unready','reveal','profile_updated','recipient_changed','santa_changed','late_joined','redraw_marked')""")
            self.db.execute('DELETE FROM redraw_candidates')
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def reset(self, round_id, draw_at):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            if self.game()['round_id'] != round_id:
                self.db.rollback()
                return False
            for table in ('outbox', 'announcements', 'draw_reminders', 'ban_requests', 'ticket_messages', 'tickets', 'assignments', 'redraw_candidates', 'participants'):
                self.db.execute(f'DELETE FROM {table}')
            retired = draw_at.astimezone(timezone.utc).isoformat() if draw_at is not None else self.game()['retired_draw_at']
            self.db.execute('''UPDATE game SET round_id=round_id+1, drawn_at=NULL,
                ended_at=NULL, retired_draw_at=? WHERE id=1''', (retired,))
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise
