"""
Core message engine for SQLiteMsg-CLI.

This module implements the core message queue, pub/sub, priority queue,
delayed messages, and scheduled tasks functionality using SQLite.
"""

import sqlite3
import json
import time
import uuid
import threading
from typing import Any, Dict, List, Optional, Tuple, Callable
from datetime import datetime

from ..utils.config import (
    DEFAULT_DB_PATH, DEFAULT_PRIORITY, DEFAULT_BATCH_SIZE,
    DEFAULT_POLL_INTERVAL, STATUS_PENDING, STATUS_PROCESSING,
    STATUS_COMPLETED, STATUS_FAILED, STATUS_DEAD_LETTER,
    TYPE_NORMAL, TYPE_DELAYED, TYPE_SCHEDULED, TYPE_BROADCAST,
    MAX_RETRIES, RETRY_DELAY, VALID_STATUSES, VALID_TYPES
)
from ..utils.helpers import (
    print_success, print_error, print_warning, format_timestamp
)


class MessageEngine:
    """
    Core message engine built on SQLite.

    Provides message queue, pub/sub, priority queue, delayed messages,
    and scheduled tasks functionality.
    """

    def __init__(self, db_path: str = DEFAULT_DB_PATH):
        """Initialize the message engine with a SQLite database."""
        self.db_path = db_path
        self._local = threading.local()
        self._init_db()

    def _get_conn(self) -> sqlite3.Connection:
        """Get thread-local database connection."""
        if not hasattr(self._local, 'conn') or self._local.conn is None:
            self._local.conn = sqlite3.connect(
                self.db_path,
                check_same_thread=False,
                timeout=30.0
            )
            self._local.conn.row_factory = sqlite3.Row
            self._local.conn.execute("PRAGMA journal_mode=WAL")
            self._local.conn.execute("PRAGMA synchronous=NORMAL")
            self._local.conn.execute("PRAGMA busy_timeout=5000")
            self._local.conn.execute("PRAGMA foreign_keys=ON")
        return self._local.conn

    def _init_db(self):
        """Initialize database schema."""
        conn = self._get_conn()
        cursor = conn.cursor()

        # Queues table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS queues (
                name TEXT PRIMARY KEY,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                max_retries INTEGER DEFAULT 3,
                delay_policy TEXT DEFAULT 'none',
                metadata TEXT DEFAULT '{}'
            )
        """)

        # Messages table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                id TEXT PRIMARY KEY,
                queue_name TEXT NOT NULL,
                topic TEXT DEFAULT '',
                msg_type TEXT DEFAULT 'normal',
                status TEXT DEFAULT 'pending',
                priority INTEGER DEFAULT 5,
                payload TEXT NOT NULL,
                headers TEXT DEFAULT '{}',
                created_at REAL NOT NULL,
                scheduled_at REAL,
                available_at REAL,
                claimed_at REAL,
                completed_at REAL,
                failed_at REAL,
                retry_count INTEGER DEFAULT 0,
                max_retries INTEGER DEFAULT 3,
                error_message TEXT DEFAULT '',
                expire_at REAL,
                correlation_id TEXT DEFAULT '',
                group_id TEXT DEFAULT '',
                FOREIGN KEY (queue_name) REFERENCES queues(name) ON DELETE CASCADE
            )
        """)

        # Subscriptions table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS subscriptions (
                id TEXT PRIMARY KEY,
                subscriber_name TEXT NOT NULL,
                topic_pattern TEXT NOT NULL,
                queue_name TEXT NOT NULL,
                created_at REAL NOT NULL,
                active INTEGER DEFAULT 1,
                metadata TEXT DEFAULT '{}'
            )
        """)

        # Notifications log
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS notifications (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                topic TEXT NOT NULL,
                message_id TEXT NOT NULL,
                subscriber_name TEXT NOT NULL,
                notified_at REAL NOT NULL,
                status TEXT DEFAULT 'delivered'
            )
        """)

        # Dead letter table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dead_letters (
                id TEXT PRIMARY KEY,
                original_message_id TEXT NOT NULL,
                queue_name TEXT NOT NULL,
                topic TEXT DEFAULT '',
                payload TEXT NOT NULL,
                headers TEXT DEFAULT '{}',
                failed_at REAL NOT NULL,
                error_message TEXT DEFAULT '',
                retry_count INTEGER DEFAULT 0,
                created_at REAL NOT NULL
            )
        """)

        # Scheduled tasks table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS scheduled_tasks (
                id TEXT PRIMARY KEY,
                task_name TEXT NOT NULL,
                queue_name TEXT NOT NULL,
                cron_expr TEXT DEFAULT '',
                payload TEXT NOT NULL,
                headers TEXT DEFAULT '{}',
                last_run_at REAL,
                next_run_at REAL NOT NULL,
                active INTEGER DEFAULT 1,
                run_count INTEGER DEFAULT 0,
                created_at REAL NOT NULL
            )
        """)

        # Indexes for performance
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_queue_status
            ON messages(queue_name, status, priority DESC, created_at ASC)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_topic
            ON messages(topic, status)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_scheduled
            ON messages(scheduled_at, status)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_available
            ON messages(available_at, status)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_correlation
            ON messages(correlation_id)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_messages_group
            ON messages(group_id, status)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_subscriptions_topic
            ON subscriptions(topic_pattern, active)
        """)
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_scheduled_next_run
            ON scheduled_tasks(next_run_at, active)
        """)

        # Create default queue
        now = time.time()
        cursor.execute("""
            INSERT OR IGNORE INTO queues (name, created_at, updated_at)
            VALUES (?, ?, ?)
        """, ("default", now, now))

        conn.commit()

    def close(self):
        """Close the database connection."""
        if hasattr(self._local, 'conn') and self._local.conn:
            self._local.conn.close()
            self._local.conn = None

    # ─── Queue Management ───────────────────────────────────────

    def create_queue(self, name: str, max_retries: int = 3,
                      metadata: Optional[Dict] = None) -> bool:
        """Create a new message queue."""
        conn = self._get_conn()
        now = time.time()
        try:
            conn.execute("""
                INSERT INTO queues (name, created_at, updated_at, max_retries, metadata)
                VALUES (?, ?, ?, ?, ?)
            """, (name, now, now, max_retries,
                  json.dumps(metadata or {}, ensure_ascii=False)))
            conn.commit()
            return True
        except sqlite3.IntegrityError:
            print_error(f"Queue '{name}' already exists")
            return False

    def delete_queue(self, name: str, force: bool = False) -> bool:
        """Delete a queue and optionally its messages."""
        conn = self._get_conn()
        try:
            if not force:
                count = conn.execute(
                    "SELECT COUNT(*) FROM messages WHERE queue_name = ? AND status = ?",
                    (name, STATUS_PENDING)
                ).fetchone()[0]
                if count > 0:
                    print_warning(f"Queue '{name}' has {count} pending messages. Use --force to delete.")
                    return False

            conn.execute("DELETE FROM queues WHERE name = ?", (name,))
            conn.commit()
            return True
        except Exception as e:
            print_error(f"Failed to delete queue: {e}")
            return False

    def list_queues(self) -> List[Dict]:
        """List all queues with message counts."""
        conn = self._get_conn()
        rows = conn.execute("""
            SELECT q.name, q.created_at, q.updated_at, q.max_retries,
                   COUNT(CASE WHEN m.status = 'pending' THEN 1 END) as pending,
                   COUNT(CASE WHEN m.status = 'processing' THEN 1 END) as processing,
                   COUNT(CASE WHEN m.status = 'completed' THEN 1 END) as completed,
                   COUNT(CASE WHEN m.status = 'failed' THEN 1 END) as failed,
                   COUNT(CASE WHEN m.status = 'dead_letter' THEN 1 END) as dead,
                   COUNT(m.id) as total
            FROM queues q
            LEFT JOIN messages m ON q.name = m.queue_name
            GROUP BY q.name
            ORDER BY q.name
        """).fetchall()

        return [dict(row) for row in rows]

    def get_queue_stats(self, name: str) -> Optional[Dict]:
        """Get detailed statistics for a specific queue."""
        conn = self._get_conn()
        row = conn.execute("""
            SELECT q.name, q.created_at, q.updated_at, q.max_retries, q.metadata,
                   COUNT(CASE WHEN m.status = 'pending' THEN 1 END) as pending,
                   COUNT(CASE WHEN m.status = 'processing' THEN 1 END) as processing,
                   COUNT(CASE WHEN m.status = 'completed' THEN 1 END) as completed,
                   COUNT(CASE WHEN m.status = 'failed' THEN 1 END) as failed,
                   COUNT(CASE WHEN m.status = 'dead_letter' THEN 1 END) as dead_letter,
                   COUNT(m.id) as total,
                   AVG(CASE WHEN m.completed_at IS NOT NULL
                       THEN m.completed_at - m.claimed_at END) as avg_process_time
            FROM queues q
            LEFT JOIN messages m ON q.name = m.queue_name
            WHERE q.name = ?
            GROUP BY q.name
        """, (name,)).fetchone()

        return dict(row) if row else None

    # ─── Message Operations ─────────────────────────────────────

    def publish(self, queue: str, payload: Any, topic: str = "",
                priority: int = DEFAULT_PRIORITY, headers: Optional[Dict] = None,
                delay: float = 0, scheduled_at: Optional[float] = None,
                correlation_id: str = "", group_id: str = "",
                expire_at: Optional[float] = None) -> Optional[str]:
        """
        Publish a message to a queue.

        Args:
            queue: Target queue name
            payload: Message payload (will be JSON-serialized)
            topic: Topic for pub/sub routing
            priority: Priority (1=highest, 10=lowest)
            headers: Optional message headers
            delay: Delay in seconds before message becomes available
            scheduled_at: Unix timestamp for scheduled delivery
            correlation_id: Correlation ID for message grouping
            group_id: Group ID for message grouping
            expire_at: Unix timestamp when message expires

        Returns:
            Message ID if successful, None otherwise
        """
        conn = self._get_conn()
        msg_id = str(uuid.uuid4())
        now = time.time()

        # Determine message type
        if scheduled_at:
            msg_type = TYPE_SCHEDULED
        elif delay > 0:
            msg_type = TYPE_DELAYED
        else:
            msg_type = TYPE_NORMAL

        # Calculate availability time
        available_at = now + delay if delay > 0 else now
        if scheduled_at and scheduled_at > now:
            available_at = scheduled_at

        # Serialize payload
        if not isinstance(payload, str):
            payload_str = json.dumps(payload, ensure_ascii=False, default=str)
        else:
            payload_str = payload

        try:
            conn.execute("""
                INSERT INTO messages
                (id, queue_name, topic, msg_type, status, priority, payload,
                 headers, created_at, scheduled_at, available_at,
                 correlation_id, group_id, expire_at, max_retries)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (msg_id, queue, topic, msg_type, STATUS_PENDING,
                  priority, payload_str,
                  json.dumps(headers or {}, ensure_ascii=False),
                  now, scheduled_at, available_at,
                  correlation_id, group_id, expire_at,
                  self._get_queue_max_retries(conn, queue)))

            # Update queue timestamp
            conn.execute(
                "UPDATE queues SET updated_at = ? WHERE name = ?",
                (now, queue)
            )
            conn.commit()

            # Trigger pub/sub notifications
            if topic:
                self._notify_subscribers(conn, topic, msg_id, queue)

            return msg_id
        except Exception as e:
            print_error(f"Failed to publish message: {e}")
            return None

    def consume(self, queue: str, batch_size: int = DEFAULT_BATCH_SIZE,
                timeout: float = 0, group_id: str = "") -> List[Dict]:
        """
        Consume messages from a queue.

        Args:
            queue: Queue name to consume from
            batch_size: Maximum messages to consume
            timeout: Wait timeout in seconds (0=immediate)
            group_id: Only consume messages for this group

        Returns:
            List of consumed messages
        """
        conn = self._get_conn()
        now = time.time()
        messages = []

        # Build query
        query = """
            SELECT * FROM messages
            WHERE queue_name = ? AND status = ? AND available_at <= ?
        """
        params: List[Any] = [queue, STATUS_PENDING, now]

        if group_id:
            query += " AND group_id = ?"
            params.append(group_id)

        # Exclude expired messages
        query += " AND (expire_at IS NULL OR expire_at > ?)"
        params.append(now)

        query += " ORDER BY priority ASC, created_at ASC LIMIT ?"
        params.append(batch_size)

        rows = conn.execute(query, params).fetchall()

        for row in rows:
            msg = dict(row)
            # Claim the message
            conn.execute("""
                UPDATE messages
                SET status = ?, claimed_at = ?
                WHERE id = ? AND status = ?
            """, (STATUS_PROCESSING, now, msg['id'], STATUS_PENDING))

            if conn.total_changes > 0:
                messages.append(msg)

        if messages:
            conn.commit()

        return messages

    def ack(self, message_id: str) -> bool:
        """Acknowledge (complete) a message."""
        conn = self._get_conn()
        now = time.time()
        cursor = conn.execute("""
            UPDATE messages
            SET status = ?, completed_at = ?
            WHERE id = ? AND status = ?
        """, (STATUS_COMPLETED, now, message_id, STATUS_PROCESSING))
        conn.commit()
        return cursor.rowcount > 0

    def nack(self, message_id: str, error_message: str = "") -> bool:
        """
        Negative acknowledge a message (retry or dead letter).

        Returns True if message was retried or moved to dead letter.
        """
        conn = self._get_conn()
        now = time.time()

        # Get current retry count
        msg = conn.execute(
            "SELECT retry_count, max_retries, queue_name, topic, payload, headers, group_id, correlation_id FROM messages WHERE id = ?",
            (message_id,)
        ).fetchone()

        if not msg:
            return False

        retry_count = msg['retry_count'] + 1
        max_retries = msg['max_retries']

        if retry_count >= max_retries:
            # Move to dead letter
            dl_id = str(uuid.uuid4())
            conn.execute("""
                INSERT INTO dead_letters
                (id, original_message_id, queue_name, topic, payload,
                 headers, failed_at, error_message, retry_count, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (dl_id, message_id, msg['queue_name'], msg['topic'],
                  msg['payload'], msg['headers'], now, error_message,
                  retry_count, now))

            conn.execute("""
                UPDATE messages SET status = ? WHERE id = ?
            """, (STATUS_DEAD_LETTER, message_id))
            conn.commit()
            return True
        else:
            # Retry: reset to pending with backoff delay
            backoff = RETRY_DELAY * (2 ** (retry_count - 1))
            conn.execute("""
                UPDATE messages
                SET status = ?, retry_count = ?, error_message = ?,
                    claimed_at = NULL, available_at = ?
                WHERE id = ?
            """, (STATUS_PENDING, retry_count, error_message,
                  now + backoff, message_id))
            conn.commit()
            return True

    def requeue(self, message_id: str, delay: float = 0) -> bool:
        """Requeue a message for reprocessing."""
        conn = self._get_conn()
        now = time.time()
        cursor = conn.execute("""
            UPDATE messages
            SET status = ?, retry_count = 0, error_message = '',
                claimed_at = NULL, available_at = ?
            WHERE id = ? AND status IN (?, ?)
        """, (STATUS_PENDING, now + delay, message_id,
              STATUS_FAILED, STATUS_DEAD_LETTER))
        conn.commit()
        return cursor.rowcount > 0

    def purge(self, queue: str, status: Optional[str] = None) -> int:
        """Purge messages from a queue."""
        conn = self._get_conn()
        if status:
            cursor = conn.execute(
                "DELETE FROM messages WHERE queue_name = ? AND status = ?",
                (queue, status))
        else:
            cursor = conn.execute(
                "DELETE FROM messages WHERE queue_name = ?", (queue,))
        conn.commit()
        return cursor.rowcount

    def get_message(self, message_id: str) -> Optional[Dict]:
        """Get a specific message by ID."""
        conn = self._get_conn()
        row = conn.execute(
            "SELECT * FROM messages WHERE id = ?", (message_id,)
        ).fetchone()
        return dict(row) if row else None

    def search_messages(self, queue: str, status: Optional[str] = None,
                         topic: str = "", limit: int = 50,
                         offset: int = 0) -> List[Dict]:
        """Search messages in a queue with filters."""
        conn = self._get_conn()
        query = "SELECT * FROM messages WHERE queue_name = ?"
        params: List[Any] = [queue]

        if status:
            query += " AND status = ?"
            params.append(status)
        if topic:
            query += " AND topic = ?"
            params.append(topic)

        query += " ORDER BY created_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])

        rows = conn.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    # ─── Pub/Sub Operations ────────────────────────────────────

    def subscribe(self, subscriber_name: str, topic_pattern: str,
                  queue_name: str, metadata: Optional[Dict] = None) -> Optional[str]:
        """Subscribe to a topic pattern."""
        conn = self._get_conn()
        sub_id = str(uuid.uuid4())
        now = time.time()

        try:
            conn.execute("""
                INSERT INTO subscriptions
                (id, subscriber_name, topic_pattern, queue_name, created_at, metadata)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (sub_id, subscriber_name, topic_pattern, queue_name, now,
                  json.dumps(metadata or {}, ensure_ascii=False)))
            conn.commit()
            return sub_id
        except Exception as e:
            print_error(f"Failed to subscribe: {e}")
            return None

    def unsubscribe(self, subscriber_name: str, topic_pattern: str) -> bool:
        """Unsubscribe from a topic pattern."""
        conn = self._get_conn()
        cursor = conn.execute("""
            DELETE FROM subscriptions
            WHERE subscriber_name = ? AND topic_pattern = ?
        """, (subscriber_name, topic_pattern))
        conn.commit()
        return cursor.rowcount > 0

    def _match_topic(self, topic: str, pattern: str) -> bool:
        """Check if a topic matches a pattern (* is wildcard)."""
        if pattern == "*" or pattern == topic:
            return True
        # Convert glob-style pattern to simple matching
        if pattern.endswith(".*"):
            prefix = pattern[:-2]
            return topic.startswith(prefix + ".") or topic == prefix
        if pattern.startswith("*."):
            suffix = pattern[2:]
            return topic.endswith(suffix) or topic == suffix
        if "*" in pattern:
            parts = pattern.split("*")
            return all(p in topic for p in parts if p)
        return topic == pattern

    def _get_matching_subscribers(self, conn: sqlite3.Connection,
                                   topic: str) -> List[Dict]:
        """Get all subscribers matching a topic."""
        all_subs = conn.execute("""
            SELECT * FROM subscriptions WHERE active = 1
        """).fetchall()
        return [dict(r) for r in all_subs
                if self._match_topic(topic, r['topic_pattern'])]

    def list_subscriptions(self, topic: str = "") -> List[Dict]:
        """List all subscriptions."""
        conn = self._get_conn()
        if topic:
            rows = conn.execute("""
                SELECT * FROM subscriptions WHERE active = 1
            """).fetchall()
            return [dict(r) for r in rows
                    if self._match_topic(topic, r['topic_pattern'])]
        else:
            rows = conn.execute("""
                SELECT * FROM subscriptions WHERE active = 1
                ORDER BY subscriber_name
            """).fetchall()
            return [dict(row) for row in rows]

    def broadcast(self, topic: str, payload: Any, priority: int = DEFAULT_PRIORITY,
                  headers: Optional[Dict] = None) -> int:
        """
        Broadcast a message to all subscribers of a topic.

        Returns the number of subscribers that received the message.
        """
        conn = self._get_conn()
        subscriptions = self.list_subscriptions(topic)

        count = 0
        for sub in subscriptions:
            msg_id = self.publish(
                queue=sub['queue_name'],
                payload=payload,
                topic=topic,
                priority=priority,
                headers=headers,
                correlation_id=str(uuid.uuid4())
            )
            if msg_id:
                count += 1
                # Log notification
                conn.execute("""
                    INSERT INTO notifications (topic, message_id, subscriber_name, notified_at)
                    VALUES (?, ?, ?, ?)
                """, (topic, msg_id, sub['subscriber_name'], time.time()))
                conn.commit()

        return count

    def _notify_subscribers(self, conn: sqlite3.Connection, topic: str,
                             message_id: str, queue: str):
        """Internal: notify subscribers of a new message."""
        subs = self._get_matching_subscribers(conn, topic)

        now = time.time()
        for sub in subs:
            conn.execute("""
                INSERT INTO notifications (topic, message_id, subscriber_name, notified_at)
                VALUES (?, ?, ?, ?)
            """, (topic, message_id, sub['subscriber_name'], now))

    # ─── Scheduled Tasks ────────────────────────────────────────

    def schedule_task(self, task_name: str, queue: str, payload: Any,
                      cron_expr: str = "", first_run_at: Optional[float] = None,
                      headers: Optional[Dict] = None) -> Optional[str]:
        """
        Schedule a recurring task.

        Args:
            task_name: Unique task name
            queue: Target queue for task messages
            payload: Task payload
            cron_expr: Cron expression (simplified: '*/5s', '*/1m', '*/1h', '*/1d')
            first_run_at: First run timestamp (default: now)
            headers: Optional headers
        """
        conn = self._get_conn()
        task_id = str(uuid.uuid4())
        now = time.time()

        next_run = first_run_at or now
        if cron_expr:
            next_run = self._parse_cron_next(cron_expr, now)

        payload_str = json.dumps(payload, ensure_ascii=False, default=str) \
            if not isinstance(payload, str) else payload

        try:
            conn.execute("""
                INSERT INTO scheduled_tasks
                (id, task_name, queue_name, cron_expr, payload, headers,
                 next_run_at, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (task_id, task_name, queue, cron_expr, payload_str,
                  json.dumps(headers or {}, ensure_ascii=False),
                  next_run, now))
            conn.commit()
            return task_id
        except Exception as e:
            print_error(f"Failed to schedule task: {e}")
            return None

    def check_scheduled_tasks(self) -> List[str]:
        """Check and fire due scheduled tasks. Returns list of message IDs created."""
        conn = self._get_conn()
        now = time.time()

        tasks = conn.execute("""
            SELECT * FROM scheduled_tasks
            WHERE active = 1 AND next_run_at <= ?
        """, (now,)).fetchall()

        msg_ids = []
        for task in tasks:
            msg_id = self.publish(
                queue=task['queue_name'],
                payload=json.loads(task['payload']),
                headers=json.loads(task['headers']),
                topic=f"_scheduled:{task['task_name']}"
            )
            if msg_id:
                msg_ids.append(msg_id)

            # Update next run time
            if task['cron_expr']:
                next_run = self._parse_cron_next(task['cron_expr'], now)
            else:
                # One-time task, deactivate
                next_run = 0
                conn.execute(
                    "UPDATE scheduled_tasks SET active = 0 WHERE id = ?",
                    (task['id'],))

            conn.execute("""
                UPDATE scheduled_tasks
                SET last_run_at = ?, next_run_at = ?, run_count = run_count + 1
                WHERE id = ?
            """, (now, next_run, task['id']))

        if msg_ids:
            conn.commit()

        return msg_ids

    def list_scheduled_tasks(self) -> List[Dict]:
        """List all scheduled tasks."""
        conn = self._get_conn()
        rows = conn.execute("""
            SELECT * FROM scheduled_tasks ORDER BY next_run_at ASC
        """).fetchall()
        return [dict(row) for row in rows]

    def remove_scheduled_task(self, task_name: str) -> bool:
        """Remove a scheduled task."""
        conn = self._get_conn()
        cursor = conn.execute(
            "DELETE FROM scheduled_tasks WHERE task_name = ?",
            (task_name,))
        conn.commit()
        return cursor.rowcount > 0

    def _parse_cron_next(self, cron_expr: str, base_time: float) -> float:
        """Parse simplified cron expression and return next run time."""
        cron_expr = cron_expr.strip().lower()

        try:
            if cron_expr.endswith('s'):
                interval = int(cron_expr[:-1])
                return base_time + max(interval, 1)
            elif cron_expr.endswith('m'):
                interval = int(cron_expr[:-1])
                return base_time + max(interval, 1) * 60
            elif cron_expr.endswith('h'):
                interval = int(cron_expr[:-1])
                return base_time + max(interval, 1) * 3600
            elif cron_expr.endswith('d'):
                interval = int(cron_expr[:-1])
                return base_time + max(interval, 1) * 86400
            else:
                # Try as seconds
                interval = int(cron_expr)
                return base_time + max(interval, 1)
        except (ValueError, TypeError):
            return base_time + 60  # Default: 1 minute

    # ─── Dead Letter Operations ─────────────────────────────────

    def list_dead_letters(self, queue: str = "", limit: int = 50) -> List[Dict]:
        """List dead letter messages."""
        conn = self._get_conn()
        if queue:
            rows = conn.execute("""
                SELECT * FROM dead_letters
                WHERE queue_name = ?
                ORDER BY failed_at DESC LIMIT ?
            """, (queue, limit)).fetchall()
        else:
            rows = conn.execute("""
                SELECT * FROM dead_letters
                ORDER BY failed_at DESC LIMIT ?
            """, (limit,)).fetchall()
        return [dict(row) for row in rows]

    def retry_dead_letter(self, dead_letter_id: str, queue: str) -> Optional[str]:
        """Retry a dead letter message by republishing it."""
        conn = self._get_conn()
        dl = conn.execute(
            "SELECT * FROM dead_letters WHERE id = ?",
            (dead_letter_id,)
        ).fetchone()

        if not dl:
            return None

        msg_id = self.publish(
            queue=queue,
            payload=json.loads(dl['payload']),
            headers=json.loads(dl['headers']),
            topic=dl['topic']
        )

        if msg_id:
            conn.execute(
                "DELETE FROM dead_letters WHERE id = ?",
                (dead_letter_id,))
            conn.commit()

        return msg_id

    # ─── Dashboard Statistics ───────────────────────────────────

    def get_dashboard_stats(self) -> Dict:
        """Get comprehensive dashboard statistics."""
        conn = self._get_conn()

        # Queue stats
        queue_count = conn.execute("SELECT COUNT(*) FROM queues").fetchone()[0]
        total_messages = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
        pending = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE status = 'pending'"
        ).fetchone()[0]
        processing = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE status = 'processing'"
        ).fetchone()[0]
        completed = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE status = 'completed'"
        ).fetchone()[0]
        failed = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE status = 'failed'"
        ).fetchone()[0]
        dead_letters = conn.execute(
            "SELECT COUNT(*) FROM dead_letters"
        ).fetchone()[0]

        # Subscription stats
        sub_count = conn.execute(
            "SELECT COUNT(*) FROM subscriptions WHERE active = 1"
        ).fetchone()[0]

        # Scheduled task stats
        task_count = conn.execute(
            "SELECT COUNT(*) FROM scheduled_tasks WHERE active = 1"
        ).fetchone()[0]

        # Topic stats
        topics = conn.execute("""
            SELECT topic, COUNT(*) as count FROM messages
            WHERE topic != '' GROUP BY topic ORDER BY count DESC LIMIT 10
        """).fetchall()

        # Recent messages
        recent = conn.execute("""
            SELECT id, queue_name, topic, status, priority, created_at
            FROM messages ORDER BY created_at DESC LIMIT 10
        """).fetchall()

        # Throughput (messages per minute in last hour)
        one_hour_ago = time.time() - 3600
        hourly_count = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE created_at > ?",
            (one_hour_ago,)
        ).fetchone()[0]

        return {
            "queue_count": queue_count,
            "total_messages": total_messages,
            "pending": pending,
            "processing": processing,
            "completed": completed,
            "failed": failed,
            "dead_letters": dead_letters,
            "subscription_count": sub_count,
            "scheduled_tasks": task_count,
            "top_topics": [dict(r) for r in topics],
            "recent_messages": [dict(r) for r in recent],
            "messages_per_hour": hourly_count,
            "messages_per_minute": round(hourly_count / 60, 1)
        }

    # ─── Internal Helpers ──────────────────────────────────────

    def _get_queue_max_retries(self, conn: sqlite3.Connection,
                                queue_name: str) -> int:
        """Get max retries for a queue."""
        row = conn.execute(
            "SELECT max_retries FROM queues WHERE name = ?",
            (queue_name,)
        ).fetchone()
        return row['max_retries'] if row else MAX_RETRIES

    def get_db_info(self) -> Dict:
        """Get database information."""
        conn = self._get_conn()
        tables = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
        ).fetchall()
        table_stats = {}
        for t in tables:
            name = t['name']
            count = conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
            table_stats[name] = count

        return {
            "db_path": self.db_path,
            "tables": table_stats,
            "version": conn.execute(
                "SELECT sqlite_version()").fetchone()[0]
        }
