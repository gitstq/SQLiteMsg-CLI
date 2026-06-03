"""
Tests for SQLiteMsg-CLI core engine.
"""

import os
import sys
import json
import time
import tempfile
import unittest

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.core.engine import MessageEngine
from src.utils.config import STATUS_PENDING, STATUS_PROCESSING, STATUS_COMPLETED
from src.utils.helpers import (
    format_timestamp, format_duration, truncate_text,
    validate_priority, validate_queue_name
)


class TestMessageEngine(unittest.TestCase):
    """Test cases for the MessageEngine class."""

    def setUp(self):
        """Set up test database."""
        self.db_fd, self.db_path = tempfile.mkstemp(suffix=".db")
        self.engine = MessageEngine(db_path=self.db_path)

    def tearDown(self):
        """Clean up test database."""
        self.engine.close()
        os.close(self.db_fd)
        os.unlink(self.db_path)

    def test_create_queue(self):
        """Test queue creation."""
        result = self.engine.create_queue("test_queue", max_retries=5)
        self.assertTrue(result)

        # Duplicate should fail
        result = self.engine.create_queue("test_queue")
        self.assertFalse(result)

    def test_list_queues(self):
        """Test queue listing."""
        self.engine.create_queue("queue_a")
        self.engine.create_queue("queue_b")

        queues = self.engine.list_queues()
        self.assertEqual(len(queues), 3)  # Including default queue

    def test_publish_and_consume(self):
        """Test basic publish and consume."""
        self.engine.create_queue("test")

        msg_id = self.engine.publish("test", {"data": "hello"})
        self.assertIsNotNone(msg_id)

        messages = self.engine.consume("test")
        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0]['id'], msg_id)

        # Payload should be preserved
        payload = json.loads(messages[0]['payload'])
        self.assertEqual(payload, {"data": "hello"})

    def test_ack_message(self):
        """Test message acknowledgement."""
        self.engine.create_queue("test")
        msg_id = self.engine.publish("test", "test_msg")

        messages = self.engine.consume("test")
        self.assertEqual(len(messages), 1)

        result = self.engine.ack(msg_id)
        self.assertTrue(result)

        # Message should be completed
        msg = self.engine.get_message(msg_id)
        self.assertEqual(msg['status'], STATUS_COMPLETED)

    def test_nack_and_retry(self):
        """Test nack with retry logic."""
        self.engine.create_queue("test", max_retries=2)
        msg_id = self.engine.publish("test", "retry_msg")

        # First nack
        self.engine.consume("test")
        result = self.engine.nack(msg_id, "test error")
        self.assertTrue(result)

        msg = self.engine.get_message(msg_id)
        self.assertEqual(msg['status'], STATUS_PENDING)
        self.assertEqual(msg['retry_count'], 1)

    def test_nack_dead_letter(self):
        """Test nack exceeding max retries moves to dead letter."""
        self.engine.create_queue("test", max_retries=2)
        msg_id = self.engine.publish("test", "fail_msg")

        # First consume and nack
        self.engine.consume("test")
        self.engine.nack(msg_id, "error 1")

        # Second consume and nack (should go to dead letter)
        self.engine.consume("test")
        self.engine.nack(msg_id, "error 2")

        msg = self.engine.get_message(msg_id)
        self.assertEqual(msg['status'], 'dead_letter')

        dls = self.engine.list_dead_letters()
        self.assertEqual(len(dls), 1)

    def test_priority_ordering(self):
        """Test that higher priority messages are consumed first."""
        self.engine.create_queue("test")
        self.engine.publish("test", {"order": "low"}, priority=10)
        self.engine.publish("test", {"order": "high"}, priority=1)
        self.engine.publish("test", {"order": "mid"}, priority=5)

        messages = self.engine.consume("test", batch_size=3)
        self.assertEqual(len(messages), 3)

        payloads = [json.loads(m['payload'])['order'] for m in messages]
        self.assertEqual(payloads, ["high", "mid", "low"])

    def test_delayed_message(self):
        """Test delayed message delivery."""
        self.engine.create_queue("test")
        msg_id = self.engine.publish("test", "delayed", delay=2.0)

        # Should not be available immediately
        messages = self.engine.consume("test")
        self.assertEqual(len(messages), 0)

        msg = self.engine.get_message(msg_id)
        self.assertEqual(msg['msg_type'], 'delayed')

    def test_pubsub(self):
        """Test pub/sub functionality."""
        self.engine.create_queue("notifications")
        self.engine.subscribe("alert_service", "alerts.*", "notifications")

        count = self.engine.broadcast("alerts.critical", {"level": "critical"})
        self.assertEqual(count, 1)

        messages = self.engine.consume("notifications")
        self.assertEqual(len(messages), 1)

    def test_scheduled_task(self):
        """Test scheduled task creation."""
        self.engine.create_queue("tasks")
        task_id = self.engine.schedule_task(
            "daily_report", "tasks",
            {"type": "report"}, cron_expr="*/1h"
        )
        self.assertIsNotNone(task_id)

        tasks = self.engine.list_scheduled_tasks()
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]['task_name'], 'daily_report')

    def test_queue_stats(self):
        """Test queue statistics."""
        self.engine.create_queue("stats_test")
        self.engine.publish("stats_test", "msg1")
        self.engine.publish("stats_test", "msg2")

        stats = self.engine.get_queue_stats("stats_test")
        self.assertIsNotNone(stats)
        self.assertEqual(stats['pending'], 2)
        self.assertEqual(stats['total'], 2)

    def test_purge(self):
        """Test message purging."""
        self.engine.create_queue("purge_test")
        self.engine.publish("purge_test", "msg1")
        self.engine.publish("purge_test", "msg2")

        count = self.engine.purge("purge_test")
        self.assertEqual(count, 2)

        stats = self.engine.get_queue_stats("purge_test")
        self.assertEqual(stats['total'], 0)

    def test_dashboard_stats(self):
        """Test dashboard statistics."""
        stats = self.engine.get_dashboard_stats()
        self.assertIn('queue_count', stats)
        self.assertIn('total_messages', stats)
        self.assertIn('pending', stats)
        self.assertEqual(stats['queue_count'], 1)  # default queue

    def test_search_messages(self):
        """Test message search."""
        self.engine.create_queue("search_test")
        self.engine.publish("search_test", "msg1", topic="topic_a")
        self.engine.publish("search_test", "msg2", topic="topic_b")

        results = self.engine.search_messages("search_test", topic="topic_a")
        self.assertEqual(len(results), 1)

    def test_requeue(self):
        """Test message requeue."""
        self.engine.create_queue("requeue_test")
        msg_id = self.engine.publish("requeue_test", "requeue_msg")

        # Consume and nack until dead letter
        self.engine.consume("requeue_test")
        self.engine.nack(msg_id)
        self.engine.consume("requeue_test")
        self.engine.nack(msg_id)
        self.engine.consume("requeue_test")
        self.engine.nack(msg_id)

        # Requeue
        result = self.engine.requeue(msg_id)
        self.assertTrue(result)

        msg = self.engine.get_message(msg_id)
        self.assertEqual(msg['status'], STATUS_PENDING)
        self.assertEqual(msg['retry_count'], 0)

    def test_correlation_id(self):
        """Test correlation ID tracking."""
        self.engine.create_queue("corr_test")
        self.engine.publish("corr_test", "msg1", correlation_id="corr-001")
        self.engine.publish("corr_test", "msg2", correlation_id="corr-001")

        results = self.engine.search_messages("corr_test")
        self.assertEqual(len(results), 2)

    def test_db_info(self):
        """Test database info retrieval."""
        info = self.engine.get_db_info()
        self.assertIn('db_path', info)
        self.assertIn('tables', info)
        self.assertIn('version', info)


class TestHelperFunctions(unittest.TestCase):
    """Test utility helper functions."""

    def test_format_timestamp(self):
        result = format_timestamp(None)
        self.assertEqual(result, "N/A")

        result = format_timestamp(0)
        self.assertIn("1970", result)

    def test_format_duration(self):
        self.assertEqual(format_duration(0.0005), "<1ms")
        self.assertEqual(format_duration(0.5), "500.0ms")
        self.assertEqual(format_duration(90), "1m 30s")

    def test_validate_priority(self):
        self.assertTrue(validate_priority(1))
        self.assertTrue(validate_priority(10))
        self.assertFalse(validate_priority(0))
        self.assertFalse(validate_priority(11))
        self.assertFalse(validate_priority("high"))

    def test_validate_queue_name(self):
        self.assertTrue(validate_queue_name("my_queue"))
        self.assertTrue(validate_queue_name("my.queue"))
        self.assertTrue(validate_queue_name("my-queue"))
        self.assertFalse(validate_queue_name(""))
        self.assertFalse(validate_queue_name("my queue"))
        self.assertFalse(validate_queue_name("my/queue"))

    def test_truncate_text(self):
        self.assertEqual(truncate_text("hello", 10), "hello")
        self.assertEqual(truncate_text("hello world!", 8), "hello...")

    def test_export_json(self):
        import tempfile
        data = [{"key": "value"}]
        fd, path = tempfile.mkstemp(suffix=".json")
        os.close(fd)
        try:
            from src.utils.helpers import export_to_json
            export_to_json(data, path)
            with open(path, 'r') as f:
                loaded = json.load(f)
            self.assertEqual(loaded, data)
        finally:
            os.unlink(path)


if __name__ == "__main__":
    unittest.main()
