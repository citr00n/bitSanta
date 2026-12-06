"""SQLite-backed game state."""
from datetime import timezone
import random
import secrets
import sqlite3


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
                exclusions TEXT NOT NULL, blocked_at TEXT, block_reason TEXT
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
            CREATE TABLE IF NOT EXISTS tickets (
                id INTEGER PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('request','complaint')),
                subject_id INTEGER NOT NULL, subject_token TEXT NOT NULL UNIQUE, reason TEXT NOT NULL,
                created_at TEXT NOT NULL, closed_at TEXT
            );
            CREATE TABLE IF NOT EXISTS ticket_messages (
                id INTEGER PRIMARY KEY, ticket_id INTEGER NOT NULL REFERENCES tickets(id),
                side TEXT NOT NULL CHECK(side IN ('staff','subject')), body TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS outbox (
                id INTEGER PRIMARY KEY,
                target_id INTEGER NOT NULL,
                kind TEXT NOT NULL,
                assignment_id INTEGER,
                ticket_message_id INTEGER,
                not_before TEXT NOT NULL
            );
        ''')
        self.db.commit()

    def close(self):
        self.db.close()

    def game(self):
        return self.db.execute('SELECT * FROM game WHERE id=1').fetchone()

    def participant(self, user_id):
        return self.db.execute('SELECT * FROM participants WHERE user_id=?', (user_id,)).fetchone()

    def count(self):
        return self.db.execute('SELECT COUNT(*) FROM participants WHERE blocked_at IS NULL').fetchone()[0]

    def save_profile(self, user_id, username, wishes, exclusions):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            if self.game()['drawn_at'] is not None:
                self.db.rollback()
                return False
            participant = self.participant(user_id)
            if participant is not None and participant['blocked_at'] is not None:
                self.db.rollback()
                return False
            self.db.execute('''INSERT INTO participants(user_id, username, wishes, exclusions)
                VALUES (?, ?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET
                username=excluded.username, wishes=excluded.wishes, exclusions=excluded.exclusions''',
                (user_id, username, wishes, exclusions))
            self.db.commit()
            return True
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
                'SELECT user_id FROM participants WHERE blocked_at IS NULL')]
            if len(ids) < 2:
                self.db.rollback()
                return 'too_few'
            random.SystemRandom().shuffle(ids)
            for index, santa in enumerate(ids):
                recipient = ids[(index + 1) % len(ids)]
                cursor = self.db.execute('INSERT INTO assignments(santa_id, recipient_id) VALUES (?, ?)',
                                         (santa, recipient))
                self.db.execute('INSERT INTO outbox(target_id, kind, assignment_id, not_before) VALUES (?, ?, ?, ?)',
                                (santa, 'draw', cursor.lastrowid, now))
            self.db.execute('UPDATE game SET drawn_at=? WHERE id=1', (now,))
            self.db.commit()
            return 'ok'
        except BaseException:
            self.db.rollback()
            raise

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

    def exclude(self, user_id, reason, round_id, now):
        """Exclude a participant, reconnecting affected edges only during exchange."""
        self.db.execute('BEGIN IMMEDIATE')
        try:
            game = self.game()
            person = self.participant(user_id)
            if (game['round_id'] != round_id or person is None or person['blocked_at'] is not None
                    or reason not in ('unavailable', 'rules')):
                self.db.rollback()
                return False
            if game['drawn_at'] and not game['ended_at']:
                incoming = self.db.execute('SELECT * FROM assignments WHERE recipient_id=?', (user_id,)).fetchone()
                outgoing = self.db.execute('SELECT * FROM assignments WHERE santa_id=?', (user_id,)).fetchone()
            else:
                incoming = outgoing = None
            timestamp = now.astimezone(timezone.utc).isoformat()
            self.db.execute('UPDATE participants SET blocked_at=?, block_reason=? WHERE user_id=?',
                            (timestamp, reason, user_id))
            edges = [row for row in (incoming, outgoing) if row is not None]
            for edge in edges:
                self.db.execute("""DELETE FROM outbox WHERE kind IN ('draw','ready','unready','reveal')
                                   AND assignment_id=?""", (edge['id'],))
                if edge['received_at'] is None:
                    self.db.execute('DELETE FROM assignments WHERE id=?', (edge['id'],))
            self.db.execute("""DELETE FROM outbox WHERE target_id=?
                AND kind IN ('draw','ready','unready','reveal')""", (user_id,))
            santa = incoming['santa_id'] if incoming else None
            recipient = outgoing['recipient_id'] if outgoing else None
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

    def create_ticket(self, kind, subject_id, reporter_id, body, round_id, now, edge_id=None, role=None):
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
            self.db.execute('INSERT INTO tickets(kind,subject_id,subject_token,reason,created_at) VALUES (?,?,?,?,?)',
                            (kind, subject_id, secrets.token_urlsafe(12), body, now.astimezone(timezone.utc).isoformat()))
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise

    def reply_ticket(self, ticket_id, actor_id, admin_id, side, body, round_id, now):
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
            msg = self.db.execute('INSERT INTO ticket_messages(ticket_id,side,body,created_at) VALUES (?,?,?,?)',
                                  (ticket_id, side, body, timestamp))
            if side == 'staff':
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
            self.db.execute("DELETE FROM outbox WHERE kind IN ('draw','ready','unready','reveal')")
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
            for table in ('outbox', 'ticket_messages', 'tickets', 'assignments', 'participants'):
                self.db.execute(f'DELETE FROM {table}')
            retired = draw_at.astimezone(timezone.utc).isoformat() if draw_at is not None else self.game()['retired_draw_at']
            self.db.execute('''UPDATE game SET round_id=round_id+1, drawn_at=NULL,
                ended_at=NULL, retired_draw_at=? WHERE id=1''', (retired,))
            self.db.commit()
            return True
        except BaseException:
            self.db.rollback()
            raise
