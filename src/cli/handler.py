"""
CLI command handler for SQLiteMsg-CLI.

Parses command-line arguments and dispatches to appropriate engine methods.
"""

import sys
import argparse
import json
import time
import os
from typing import Optional

from ..core.engine import MessageEngine
from ..tui.dashboard import TUIDashboard
from ..utils.config import (
    VERSION, APP_NAME, DEFAULT_DB_PATH, DEFAULT_PRIORITY,
    DEFAULT_BATCH_SIZE, EXPORT_FORMATS, VALID_STATUSES, Colors
)
from ..utils.helpers import (
    print_banner, print_success, print_error, print_warning, print_info,
    print_header, format_timestamp, format_duration, format_size,
    truncate_text, get_db_size, validate_priority, validate_queue_name,
    export_to_json, export_to_csv, export_to_markdown, export_to_txt
)


class CLIHandler:
    """Command-line interface handler for SQLiteMsg-CLI."""

    def __init__(self):
        self.parser = self._build_parser()
        self.engine: Optional[MessageEngine] = None

    def _build_parser(self) -> argparse.ArgumentParser:
        """Build the argument parser."""
        parser = argparse.ArgumentParser(
            prog="sqlitemsg",
            description="📨 SQLiteMsg-CLI - Lightweight Terminal SQLite Message Queue & Pub/Sub Engine",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            epilog="""
Examples:
  sqlitemsg queue create myqueue
  sqlitemsg pub myqueue --payload '{"task": "hello"}' --topic "events"
  sqlitemsg consume myqueue --batch 5
  sqlitemsg ack <message_id>
  sqlitemsg sub mysubscriber "events.*" myqueue
  sqlitemsg broadcast "alerts" --payload '{"msg": "urgent"}'
  sqlitemsg schedule daily-report myqueue --payload '{"type": "report"}' --cron "*/1d"
  sqlitemsg dashboard
  sqlitemsg stats
  sqlitemsg export --format json --output messages.json

Version: """ + VERSION + "\n            "
        )
        parser.add_argument("-v", "--version", action="version",
                            version=f"{APP_NAME} v{VERSION}")
        parser.add_argument("-d", "--db", default=DEFAULT_DB_PATH,
                            help=f"Database file path (default: {DEFAULT_DB_PATH})")
        parser.add_argument("-q", "--quiet", action="store_true",
                            help="Suppress non-error output")

        subparsers = parser.add_subparsers(dest="command", help="Available commands")

        # ─── Queue Commands ─────────────────────────────────────
        queue_parser = subparsers.add_parser("queue", help="Queue management",
                                              aliases=["q"])
        queue_sub = queue_parser.add_subparsers(dest="action")

        # queue create
        qc = queue_sub.add_parser("create", help="Create a new queue")
        qc.add_argument("name", help="Queue name")
        qc.add_argument("--retries", type=int, default=3,
                        help="Max retry count (default: 3)")

        # queue delete
        qd = queue_sub.add_parser("delete", help="Delete a queue")
        qd.add_argument("name", help="Queue name")
        qd.add_argument("--force", action="store_true",
                        help="Force delete even with pending messages")

        # queue list
        queue_sub.add_parser("list", help="List all queues")

        # queue stats
        qs = queue_sub.add_parser("stats", help="Queue statistics")
        qs.add_argument("name", help="Queue name")

        # queue purge
        qp = queue_sub.add_parser("purge", help="Purge messages from queue")
        qp.add_argument("name", help="Queue name")
        qp.add_argument("--status", choices=VALID_STATUSES,
                        help="Only purge messages with specific status")

        # ─── Publish Command ─────────────────────────────────────
        pub_parser = subparsers.add_parser("pub", help="Publish a message",
                                            aliases=["publish", "send"])
        pub_parser.add_argument("queue", help="Target queue name")
        pub_parser.add_argument("--payload", "-p", required=True,
                                help="Message payload (JSON string or text)")
        pub_parser.add_argument("--topic", "-t", default="",
                                help="Topic for pub/sub routing")
        pub_parser.add_argument("--priority", type=int, default=DEFAULT_PRIORITY,
                                help=f"Priority 1-10 (default: {DEFAULT_PRIORITY})")
        pub_parser.add_argument("--delay", type=float, default=0,
                                help="Delay in seconds before message is available")
        pub_parser.add_argument("--scheduled", type=float, default=0,
                                help="Unix timestamp for scheduled delivery")
        pub_parser.add_argument("--expire", type=float, default=0,
                                help="Unix timestamp when message expires")
        pub_parser.add_argument("--correlation", default="",
                                help="Correlation ID")
        pub_parser.add_argument("--group", default="",
                                help="Group ID")
        pub_parser.add_argument("--header", action="append", default=[],
                                help="Custom header (key=value format)")

        # ─── Consume Command ─────────────────────────────────────
        con_parser = subparsers.add_parser("consume", help="Consume messages",
                                            aliases=["recv", "receive"])
        con_parser.add_argument("queue", help="Queue name to consume from")
        con_parser.add_argument("--batch", "-b", type=int, default=1,
                                help=f"Number of messages to consume (default: 1)")
        con_parser.add_argument("--timeout", type=float, default=0,
                                help="Wait timeout in seconds (0=immediate)")
        con_parser.add_argument("--watch", "-w", action="store_true",
                                help="Watch mode: continuously consume messages")
        con_parser.add_argument("--group", default="",
                                help="Only consume messages for this group")
        con_parser.add_argument("--output", "-o", choices=["json", "text"],
                                default="text", help="Output format")

        # ─── Ack/Nack Commands ──────────────────────────────────
        ack_parser = subparsers.add_parser("ack", help="Acknowledge a message")
        ack_parser.add_argument("message_id", help="Message ID to acknowledge")

        nack_parser = subparsers.add_parser("nack", help="Negative acknowledge")
        nack_parser.add_argument("message_id", help="Message ID to nack")
        nack_parser.add_argument("--error", "-e", default="",
                                help="Error message for the failure")

        requeue_parser = subparsers.add_parser("requeue", help="Requeue a message")
        requeue_parser.add_argument("message_id", help="Message ID to requeue")
        requeue_parser.add_argument("--delay", type=float, default=0,
                                     help="Delay before requeue")

        # ─── Subscribe Commands ─────────────────────────────────
        sub_parser = subparsers.add_parser("sub", help="Subscribe to a topic")
        sub_parser.add_argument("subscriber", help="Subscriber name")
        sub_parser.add_argument("topic", help="Topic pattern (* for all)")
        sub_parser.add_argument("queue", help="Target queue for messages")

        unsub_parser = subparsers.add_parser("unsub", help="Unsubscribe from topic")
        unsub_parser.add_argument("subscriber", help="Subscriber name")
        unsub_parser.add_argument("topic", help="Topic pattern")

        sub_list_parser = subparsers.add_parser("subs", help="List subscriptions")
        sub_list_parser.add_argument("--topic", default="", help="Filter by topic")

        # ─── Broadcast Command ─────────────────────────────────
        bc_parser = subparsers.add_parser("broadcast", help="Broadcast to topic subscribers")
        bc_parser.add_argument("topic", help="Topic to broadcast on")
        bc_parser.add_argument("--payload", "-p", required=True,
                               help="Broadcast payload")
        bc_parser.add_argument("--priority", type=int, default=DEFAULT_PRIORITY,
                               help="Priority for broadcast messages")

        # ─── Schedule Command ────────────────────────────────────
        sch_parser = subparsers.add_parser("schedule", help="Schedule a task")
        sch_parser.add_argument("name", help="Task name")
        sch_parser.add_argument("queue", help="Target queue")
        sch_parser.add_argument("--payload", "-p", required=True,
                                help="Task payload")
        sch_parser.add_argument("--cron", default="",
                                help="Cron expression (e.g., */5s, */1m, */1h, */1d)")
        sch_parser.add_argument("--at", type=float, default=0,
                                help="First run at timestamp")

        sch_list_parser = subparsers.add_parser("schedules", help="List scheduled tasks")
        sch_rm_parser = subparsers.add_parser("unschedule", help="Remove scheduled task")
        sch_rm_parser.add_argument("name", help="Task name to remove")

        # ─── Dead Letter Commands ────────────────────────────────
        dl_parser = subparsers.add_parser("dead", help="Dead letter management")
        dl_sub = dl_parser.add_subparsers(dest="action")
        dl_sub.add_parser("list", help="List dead letter messages")
        dl_list = dl_sub.add_parser("retry", help="Retry a dead letter message")
        dl_list.add_argument("id", help="Dead letter message ID")
        dl_list.add_argument("--queue", required=True, help="Target queue for retry")

        # ─── Dashboard Command ───────────────────────────────────
        dash_parser = subparsers.add_parser("dashboard", help="Interactive TUI dashboard",
                                            aliases=["dash", "ui"])
        dash_parser.add_argument("--refresh", type=float, default=1.0,
                                 help="Refresh interval in seconds")

        # ─── Stats Command ───────────────────────────────────────
        stats_parser = subparsers.add_parser("stats", help="Show statistics")
        stats_parser.add_argument("--json", action="store_true",
                                  help="Output as JSON")

        # ─── Export Command ─────────────────────────────────────
        export_parser = subparsers.add_parser("export", help="Export data")
        export_parser.add_argument("--format", "-f", choices=EXPORT_FORMATS,
                                   default="json", help="Export format")
        export_parser.add_argument("--output", "-o", required=True,
                                    help="Output file path")
        export_parser.add_argument("--queue", default="",
                                    help="Filter by queue")
        export_parser.add_argument("--status", default="",
                                    help="Filter by status")
        export_parser.add_argument("--type", choices=["messages", "queues", "subscriptions", "dead_letters"],
                                    default="messages", help="Data type to export")

        # ─── Info Command ────────────────────────────────────────
        subparsers.add_parser("info", help="Database information")

        # ─── Get Command ────────────────────────────────────────
        get_parser = subparsers.add_parser("get", help="Get message details")
        get_parser.add_argument("message_id", help="Message ID")

        # ─── Search Command ──────────────────────────────────────
        search_parser = subparsers.add_parser("search", help="Search messages")
        search_parser.add_argument("queue", help="Queue name")
        search_parser.add_argument("--status", default="", help="Filter by status")
        search_parser.add_argument("--topic", default="", help="Filter by topic")
        search_parser.add_argument("--limit", type=int, default=20, help="Result limit")

        return parser

    def run(self):
        """Run the CLI handler."""
        args = self.parser.parse_args()

        if not args.command:
            print_banner()
            self.parser.print_help()
            return

        # Initialize engine
        self.engine = MessageEngine(db_path=args.db)

        try:
            self._dispatch(args)
        except KeyboardInterrupt:
            print(f"\n  {Colors.YELLOW}Interrupted.{Colors.RESET}")
        except Exception as e:
            print_error(f"Unexpected error: {e}")
            sys.exit(1)
        finally:
            self.engine.close()

    def _dispatch(self, args):
        """Dispatch command to handler."""
        cmd = args.command.lower()
        quiet = getattr(args, 'quiet', False)

        if not quiet:
            print_banner()

        # Queue commands
        if cmd in ("queue", "q"):
            self._handle_queue(args)
        elif cmd == "pub" or cmd == "publish" or cmd == "send":
            self._handle_publish(args)
        elif cmd == "consume" or cmd == "recv" or cmd == "receive":
            self._handle_consume(args)
        elif cmd == "ack":
            self._handle_ack(args)
        elif cmd == "nack":
            self._handle_nack(args)
        elif cmd == "requeue":
            self._handle_requeue(args)
        elif cmd == "sub":
            self._handle_subscribe(args)
        elif cmd == "unsub":
            self._handle_unsubscribe(args)
        elif cmd == "subs":
            self._handle_list_subscriptions(args)
        elif cmd == "broadcast":
            self._handle_broadcast(args)
        elif cmd == "schedule":
            self._handle_schedule(args)
        elif cmd == "schedules":
            self._handle_list_schedules(args)
        elif cmd == "unschedule":
            self._handle_unschedule(args)
        elif cmd == "dead":
            self._handle_dead_letter(args)
        elif cmd in ("dashboard", "dash", "ui"):
            self._handle_dashboard(args)
        elif cmd == "stats":
            self._handle_stats(args)
        elif cmd == "export":
            self._handle_export(args)
        elif cmd == "info":
            self._handle_info(args)
        elif cmd == "get":
            self._handle_get(args)
        elif cmd == "search":
            self._handle_search(args)
        else:
            print_error(f"Unknown command: {cmd}")
            self.parser.print_help()

    # ─── Queue Handlers ─────────────────────────────────────────

    def _handle_queue(self, args):
        action = getattr(args, 'action', None)
        if action == "create":
            if not validate_queue_name(args.name):
                print_error("Invalid queue name. Use alphanumeric, underscore, hyphen, or dot.")
                return
            if self.engine.create_queue(args.name, args.retries):
                print_success(f"Queue '{args.name}' created (max retries: {args.retries})")
        elif action == "delete":
            if self.engine.delete_queue(args.name, args.force):
                print_success(f"Queue '{args.name}' deleted")
        elif action == "list":
            self._print_queue_list()
        elif action == "stats":
            self._print_queue_stats(args.name)
        elif action == "purge":
            count = self.engine.purge(args.name, args.status)
            print_success(f"Purged {count} messages from '{args.name}'")
        else:
            print_info("Use: queue create|delete|list|stats|purge")

    def _print_queue_list(self):
        queues = self.engine.list_queues()
        if not queues:
            print_info("No queues found")
            return

        print_header("Queue List")
        for q in queues:
            name = q['name']
            pending = q['pending']
            total = q['total']
            print(f"  {Colors.BOLD}{name}{Colors.RESET} "
                  f"│ Pending: {format_size(pending)} "
                  f"│ Total: {format_size(total)} "
                  f"│ Created: {format_timestamp(q['created_at'])}")

    def _print_queue_stats(self, name: str):
        stats = self.engine.get_queue_stats(name)
        if not stats:
            print_error(f"Queue '{name}' not found")
            return

        print_header(f"Queue: {name}")
        print(f"  {Colors.BOLD}Created:{Colors.RESET}       {format_timestamp(stats['created_at'])}")
        print(f"  {Colors.BOLD}Max Retries:{Colors.RESET}   {stats['max_retries']}")
        print(f"  {Colors.BOLD}Pending:{Colors.RESET}       {format_size(stats['pending'])}")
        print(f"  {Colors.BOLD}Processing:{Colors.RESET}   {format_size(stats['processing'])}")
        print(f"  {Colors.BOLD}Completed:{Colors.RESET}     {format_size(stats['completed'])}")
        print(f"  {Colors.BOLD}Failed:{Colors.RESET}        {format_size(stats['failed'])}")
        print(f"  {Colors.BOLD}Dead Letters:{Colors.RESET}   {format_size(stats['dead_letter'])}")
        print(f"  {Colors.BOLD}Total:{Colors.RESET}         {format_size(stats['total'])}")
        avg_time = stats.get('avg_process_time')
        if avg_time:
            print(f"  {Colors.BOLD}Avg Process:{Colors.RESET}    {format_duration(avg_time)}")

    # ─── Message Handlers ───────────────────────────────────────

    def _handle_publish(self, args):
        if not validate_priority(args.priority):
            print_error("Priority must be between 1 and 10")
            return

        # Parse payload
        try:
            payload = json.loads(args.payload)
        except json.JSONDecodeError:
            payload = args.payload

        # Parse headers
        headers = {}
        for h in args.header:
            if "=" in h:
                k, v = h.split("=", 1)
                headers[k] = v

        scheduled_at = args.scheduled if args.scheduled > 0 else None
        expire_at = args.expire if args.expire > 0 else None

        msg_id = self.engine.publish(
            queue=args.queue,
            payload=payload,
            topic=args.topic,
            priority=args.priority,
            headers=headers,
            delay=args.delay,
            scheduled_at=scheduled_at,
            correlation_id=args.correlation,
            group_id=args.group,
            expire_at=expire_at
        )

        if msg_id:
            print_success(f"Message published: {msg_id}")
            if args.delay > 0:
                print_info(f"  Delay: {args.delay}s (available at: {format_timestamp(time.time() + args.delay)})")
            if scheduled_at:
                print_info(f"  Scheduled at: {format_timestamp(scheduled_at)}")
        else:
            print_error("Failed to publish message")

    def _handle_consume(self, args):
        if args.watch:
            self._watch_mode(args)
            return

        messages = self.engine.consume(
            queue=args.queue,
            batch_size=args.batch,
            timeout=args.timeout,
            group_id=args.group
        )

        if not messages:
            print_info("No messages available")
            return

        if args.output == "json":
            for msg in messages:
                print(json.dumps({
                    "id": msg['id'],
                    "queue": msg['queue_name'],
                    "topic": msg['topic'],
                    "priority": msg['priority'],
                    "payload": json.loads(msg['payload']),
                    "headers": json.loads(msg['headers']),
                    "created_at": msg['created_at']
                }, ensure_ascii=False, indent=2))
        else:
            print_header(f"Consumed {len(messages)} message(s)")
            for i, msg in enumerate(messages, 1):
                print(f"  {Colors.BOLD}#{i}{Colors.RESET} {Colors.CYAN}{msg['id']}{Colors.RESET}")
                print(f"     Queue: {msg['queue_name']} │ Topic: {msg['topic'] or '-'} │ Priority: {msg['priority']}")
                try:
                    payload = json.loads(msg['payload'])
                    payload_str = json.dumps(payload, ensure_ascii=False, indent=6)
                except (json.JSONDecodeError, TypeError):
                    payload_str = f"     {msg['payload']}"
                print(f"     Payload: {payload_str}")
                print()

    def _watch_mode(self, args):
        """Continuous watch mode for consuming messages."""
        print_info(f"Watching queue '{args.queue}'... (Ctrl+C to stop)")
        total = 0
        try:
            while True:
                messages = self.engine.consume(
                    queue=args.queue,
                    batch_size=args.batch,
                    group_id=args.group
                )
                if messages:
                    for msg in messages:
                        total += 1
                        try:
                            payload = json.loads(msg['payload'])
                            payload_preview = truncate_text(
                                json.dumps(payload, ensure_ascii=False), 60)
                        except (json.JSONDecodeError, TypeError):
                            payload_preview = truncate_text(msg['payload'], 60)

                        print(f"  {Colors.GREEN}#{total}{Colors.RESET} "
                              f"{Colors.CYAN}{msg['id'][:8]}{Colors.RESET} │ "
                              f"{payload_preview}")

                        # Auto-ack
                        self.engine.ack(msg['id'])
                time.sleep(0.5)
        except KeyboardInterrupt:
            print(f"\n  {Colors.YELLOW}Stopped. Total consumed: {total}{Colors.RESET}")

    def _handle_ack(self, args):
        if self.engine.ack(args.message_id):
            print_success(f"Message {args.message_id} acknowledged")
        else:
            print_error(f"Message {args.message_id} not found or not in processing state")

    def _handle_nack(self, args):
        if self.engine.nack(args.message_id, args.error):
            print_success(f"Message {args.message_id} nacked")
        else:
            print_error(f"Message {args.message_id} not found")

    def _handle_requeue(self, args):
        if self.engine.requeue(args.message_id, args.delay):
            print_success(f"Message {args.message_id} requeued")
        else:
            print_error(f"Message {args.message_id} not found or not requeueable")

    # ─── Pub/Sub Handlers ───────────────────────────────────────

    def _handle_subscribe(self, args):
        sub_id = self.engine.subscribe(args.subscriber, args.topic, args.queue)
        if sub_id:
            print_success(f"Subscribed: {args.subscriber} → '{args.topic}' → {args.queue}")
            print_info(f"  Subscription ID: {sub_id}")
        else:
            print_error("Failed to subscribe")

    def _handle_unsubscribe(self, args):
        if self.engine.unsubscribe(args.subscriber, args.topic):
            print_success(f"Unsubscribed: {args.subscriber} from '{args.topic}'")
        else:
            print_error("Subscription not found")

    def _handle_list_subscriptions(self, args):
        subs = self.engine.list_subscriptions(args.topic)
        if not subs:
            print_info("No active subscriptions")
            return

        print_header("Subscriptions")
        for s in subs:
            print(f"  {Colors.BOLD}{s['subscriber_name']}{Colors.RESET} "
                  f"│ Pattern: {s['topic_pattern']} "
                  f"│ Queue: {s['queue_name']} "
                  f"│ Since: {format_timestamp(s['created_at'])}")

    def _handle_broadcast(self, args):
        try:
            payload = json.loads(args.payload)
        except json.JSONDecodeError:
            payload = args.payload

        count = self.engine.broadcast(
            topic=args.topic,
            payload=payload,
            priority=args.priority
        )
        print_success(f"Broadcast to {count} subscriber(s) on topic '{args.topic}'")

    # ─── Schedule Handlers ──────────────────────────────────────

    def _handle_schedule(self, args):
        try:
            payload = json.loads(args.payload)
        except json.JSONDecodeError:
            payload = args.payload

        first_at = args.at if args.at > 0 else None
        task_id = self.engine.schedule_task(
            task_name=args.name,
            queue=args.queue,
            payload=payload,
            cron_expr=args.cron,
            first_run_at=first_at
        )
        if task_id:
            print_success(f"Task '{args.name}' scheduled")
            if args.cron:
                print_info(f"  Cron: {args.cron}")
            print_info(f"  Task ID: {task_id}")

    def _handle_list_schedules(self, args):
        tasks = self.engine.list_scheduled_tasks()
        if not tasks:
            print_info("No scheduled tasks")
            return

        print_header("Scheduled Tasks")
        for t in tasks:
            status = f"{Colors.GREEN}active{Colors.RESET}" if t['active'] else f"{Colors.DIM}inactive{Colors.RESET}"
            print(f"  {Colors.BOLD}{t['task_name']}{Colors.RESET} "
                  f"│ Queue: {t['queue_name']} "
                  f"│ Cron: {t['cron_expr'] or 'once'} "
                  f"│ Runs: {t['run_count']} "
                  f"│ {status}")

    def _handle_unschedule(self, args):
        if self.engine.remove_scheduled_task(args.name):
            print_success(f"Task '{args.name}' removed")
        else:
            print_error(f"Task '{args.name}' not found")

    # ─── Dead Letter Handlers ───────────────────────────────────

    def _handle_dead_letter(self, args):
        action = getattr(args, 'action', None)
        if action == "list":
            dls = self.engine.list_dead_letters()
            if not dls:
                print_info("No dead letter messages")
                return
            print_header("Dead Letter Messages")
            for dl in dls:
                print(f"  {Colors.RED}{dl['id'][:12]}{Colors.RESET} "
                      f"│ Queue: {dl['queue_name']} "
                      f"│ Retries: {dl['retry_count']} "
                      f"│ Error: {truncate_text(dl['error_message'], 30)}")
        elif action == "retry":
            msg_id = self.engine.retry_dead_letter(args.id, args.queue)
            if msg_id:
                print_success(f"Dead letter {args.id[:12]} retried as {msg_id}")
            else:
                print_error("Dead letter not found")
        else:
            print_info("Use: dead list|retry")

    # ─── Dashboard Handler ───────────────────────────────────────

    def _handle_dashboard(self, args):
        dashboard = TUIDashboard(self.engine)
        dashboard.start(refresh_rate=args.refresh)

    # ─── Stats Handler ──────────────────────────────────────────

    def _handle_stats(self, args):
        stats = self.engine.get_dashboard_stats()

        if args.json:
            print(json.dumps(stats, indent=2, ensure_ascii=False, default=str))
            return

        print_header("System Statistics")
        print(f"  {Colors.BOLD}Queues:{Colors.RESET}         {stats['queue_count']}")
        print(f"  {Colors.BOLD}Total Messages:{Colors.RESET} {stats['total_messages']}")
        print(f"  {Colors.BOLD}Pending:{Colors.RESET}        {format_size(stats['pending'])}")
        print(f"  {Colors.BOLD}Processing:{Colors.RESET}    {format_size(stats['processing'])}")
        print(f"  {Colors.BOLD}Completed:{Colors.RESET}     {format_size(stats['completed'])}")
        print(f"  {Colors.BOLD}Failed:{Colors.RESET}        {format_size(stats['failed'])}")
        print(f"  {Colors.BOLD}Dead Letters:{Colors.RESET}   {format_size(stats['dead_letters'])}")
        print(f"  {Colors.BOLD}Subscriptions:{Colors.RESET}  {stats['subscription_count']}")
        print(f"  {Colors.BOLD}Scheduled Tasks:{Colors.RESET} {stats['scheduled_tasks']}")
        print(f"  {Colors.BOLD}Throughput:{Colors.RESET}    {stats['messages_per_minute']}/min")

    # ─── Export Handler ─────────────────────────────────────────

    def _handle_export(self, args):
        if args.type == "messages":
            data = self.engine.search_messages(
                queue=args.queue or "default",
                status=args.status or None,
                limit=10000
            )
            # Parse payloads for export
            for msg in data:
                try:
                    msg['payload'] = json.loads(msg['payload'])
                    msg['headers'] = json.loads(msg['headers'])
                except (json.JSONDecodeError, TypeError):
                    pass
            title = "Messages Export"
        elif args.type == "queues":
            data = self.engine.list_queues()
            title = "Queues Export"
        elif args.type == "subscriptions":
            data = self.engine.list_subscriptions()
            title = "Subscriptions Export"
        elif args.type == "dead_letters":
            data = self.engine.list_dead_letters()
            for dl in data:
                try:
                    dl['payload'] = json.loads(dl['payload'])
                    dl['headers'] = json.loads(dl['headers'])
                except (json.JSONDecodeError, TypeError):
                    pass
            title = "Dead Letters Export"
        else:
            print_error(f"Unknown export type: {args.type}")
            return

        exporters = {
            "json": export_to_json,
            "csv": export_to_csv,
            "markdown": export_to_markdown,
            "txt": export_to_txt,
        }

        exporter = exporters.get(args.format)
        if exporter:
            if args.format == "markdown":
                exporter(data, args.output, title=title)
            else:
                exporter(data, args.output)
            print_success(f"Exported {len(data)} records to {args.output} ({args.format})")
        else:
            print_error(f"Unsupported format: {args.format}")

    # ─── Info Handler ───────────────────────────────────────────

    def _handle_info(self, args):
        info = self.engine.get_db_info()
        db_size = get_db_size(self.engine.db_path)

        print_header("Database Information")
        print(f"  {Colors.BOLD}Database:{Colors.RESET}       {info['db_path']}")
        print(f"  {Colors.BOLD}Size:{Colors.RESET}            {db_size}")
        print(f"  {Colors.BOLD}SQLite Version:{Colors.RESET}  {info['version']}")
        print(f"  {Colors.BOLD}Tables:{Colors.RESET}")
        for table, count in info['tables'].items():
            print(f"    {table}: {count} records")

    # ─── Get Handler ────────────────────────────────────────────

    def _handle_get(self, args):
        msg = self.engine.get_message(args.message_id)
        if not msg:
            print_error(f"Message {args.message_id} not found")
            return

        print_header(f"Message: {msg['id']}")
        print(f"  {Colors.BOLD}Queue:{Colors.RESET}       {msg['queue_name']}")
        print(f"  {Colors.BOLD}Topic:{Colors.RESET}       {msg['topic'] or '-'}")
        print(f"  {Colors.BOLD}Type:{Colors.RESET}        {msg['msg_type']}")
        print(f"  {Colors.BOLD}Status:{Colors.RESET}      {msg['status']}")
        print(f"  {Colors.BOLD}Priority:{Colors.RESET}    {msg['priority']}")
        print(f"  {Colors.BOLD}Retry Count:{Colors.RESET}  {msg['retry_count']}/{msg['max_retries']}")
        print(f"  {Colors.BOLD}Created:{Colors.RESET}     {format_timestamp(msg['created_at'])}")
        if msg['scheduled_at']:
            print(f"  {Colors.BOLD}Scheduled:{Colors.RESET}   {format_timestamp(msg['scheduled_at'])}")
        if msg['claimed_at']:
            print(f"  {Colors.BOLD}Claimed:{Colors.RESET}     {format_timestamp(msg['claimed_at'])}")
        if msg['completed_at']:
            print(f"  {Colors.BOLD}Completed:{Colors.RESET}   {format_timestamp(msg['completed_at'])}")
        if msg['error_message']:
            print(f"  {Colors.BOLD}Error:{Colors.RESET}       {msg['error_message']}")
        print(f"  {Colors.BOLD}Payload:{Colors.RESET}")
        try:
            payload = json.loads(msg['payload'])
            print(f"    {json.dumps(payload, indent=4, ensure_ascii=False)}")
        except (json.JSONDecodeError, TypeError):
            print(f"    {msg['payload']}")
