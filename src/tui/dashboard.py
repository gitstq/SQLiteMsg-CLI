"""
Terminal UI (TUI) Dashboard for SQLiteMsg-CLI.

Provides a real-time interactive dashboard for monitoring queues,
messages, subscriptions, and scheduled tasks.
"""

import time
import os
import signal
from typing import Dict, List, Optional

from ..core.engine import MessageEngine
from ..utils.config import (
    Colors, TUI_REFRESH_RATE, TUI_MAX_VISIBLE_MESSAGES,
    STATUS_PENDING, STATUS_PROCESSING, STATUS_COMPLETED,
    STATUS_FAILED, STATUS_DEAD_LETTER
)
from ..utils.helpers import (
    format_timestamp, format_duration, format_size,
    truncate_text, get_db_size
)


class TUIDashboard:
    """
    Interactive terminal UI dashboard for monitoring message queues.
    """

    def __init__(self, engine: MessageEngine):
        self.engine = engine
        self.running = False
        self._last_stats = None
        self._setup_signal_handlers()

    def _setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown."""
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        self.running = False

    def start(self, refresh_rate: float = TUI_REFRESH_RATE):
        """Start the TUI dashboard."""
        self.running = True
        self._clear_screen()

        while self.running:
            try:
                self._render()
                time.sleep(refresh_rate)
            except KeyboardInterrupt:
                self.running = False
            except Exception as e:
                self.running = False
                print(f"\n{Colors.RED}Dashboard error: {e}{Colors.RESET}")

        self._clear_screen()
        print(f"\n  {Colors.CYAN}Dashboard stopped.{Colors.RESET}\n")

    def _clear_screen(self):
        """Clear the terminal screen."""
        os.system('clear' if os.name != 'nt' else 'cls')

    def _render(self):
        """Render the full dashboard."""
        stats = self.engine.get_dashboard_stats()
        self._last_stats = stats

        self._clear_screen()

        # Header
        self._render_header(stats)

        # Overview cards
        self._render_overview(stats)

        # Queue summary
        self._render_queues()

        # Top topics
        if stats.get('top_topics'):
            self._render_topics(stats['top_topics'])

        # Recent messages
        if stats.get('recent_messages'):
            self._render_recent_messages(stats['recent_messages'])

        # Footer
        self._render_footer()

    def _render_header(self, stats: Dict):
        """Render dashboard header."""
        db_size = get_db_size(self.engine.db_path)
        now = time.strftime("%Y-%m-%d %H:%M:%S")

        print(f"""
  {Colors.BOLD}{Colors.CYAN}╔══════════════════════════════════════════════════════════════════╗{Colors.RESET}
  {Colors.BOLD}{Colors.CYAN}║{Colors.RESET}  {Colors.BOLD}📨 SQLiteMsg-CLI Dashboard{Colors.RESET}                                    {Colors.CYAN}║{Colors.RESET}
  {Colors.BOLD}{Colors.CYAN}║{Colors.RESET}  {Colors.DIM}Queues: {stats['queue_count']} │ Messages: {stats['total_messages']} │ DB: {db_size}{Colors.RESET}              {Colors.CYAN}║{Colors.RESET}
  {Colors.BOLD}{Colors.CYAN}║{Colors.RESET}  {Colors.DIM}Updated: {now} │ Throughput: {stats['messages_per_minute']}/min{Colors.RESET}     {Colors.CYAN}║{Colors.RESET}
  {Colors.BOLD}{Colors.CYAN}╚══════════════════════════════════════════════════════════════════╝{Colors.RESET}
""")

    def _render_overview(self, stats: Dict):
        """Render overview stat cards."""
        cards = [
            (f"⏳ Pending", stats['pending'], Colors.YELLOW),
            (f"⚡ Processing", stats['processing'], Colors.BLUE),
            (f"✅ Completed", stats['completed'], Colors.GREEN),
            (f"❌ Failed", stats['failed'], Colors.RED),
            (f"💀 Dead Letters", stats['dead_letters'], Colors.MAGENTA),
            (f"📡 Subscribers", stats['subscription_count'], Colors.CYAN),
            (f"⏰ Scheduled", stats['scheduled_tasks'], Colors.WHITE),
        ]

        # Render cards in a row
        card_width = 22
        cards_per_row = 4
        rows = [cards[i:i+cards_per_row] for i in range(0, len(cards), cards_per_row)]

        for row in rows:
            line_parts = []
            for label, value, color in row:
                formatted = f"{color}{value}{Colors.RESET}"
                card = f"  {label}: {formatted}"
                line_parts.append(card.ljust(card_width))

            print("  " + "".join(line_parts))
        print()

    def _render_queues(self):
        """Render queue summary table."""
        queues = self.engine.list_queues()

        if not queues:
            print(f"  {Colors.DIM}No queues found.{Colors.RESET}\n")
            return

        print(f"  {Colors.BOLD}{Colors.BLUE}━━ Queues ━━{Colors.RESET}\n")

        # Table header
        header = f"  {'Name':<20} {'Pending':>8} {'Active':>8} {'Done':>8} {'Failed':>8} {'Total':>8}"
        print(f"  {Colors.DIM}{header}{Colors.RESET}")
        print(f"  {Colors.DIM}{'─' * 72}{Colors.RESET}")

        for q in queues:
            name = truncate_text(q['name'], 18)
            pending = format_size(q['pending'])
            active = format_size(q['processing'])
            done = format_size(q['completed'])
            failed = format_size(q['failed'])
            total = format_size(q['total'])

            print(f"  {name:<20} {pending:>8} {active:>8} {done:>8} {failed:>8} {total:>8}")

        print()

    def _render_topics(self, topics: list):
        """Render top topics."""
        print(f"  {Colors.BOLD}{Colors.BLUE}━━ Top Topics ━━{Colors.RESET}\n")

        max_bar_width = 30
        max_count = max(t['count'] for t in topics) if topics else 1

        for topic in topics[:8]:
            name = truncate_text(topic['topic'], 20)
            count = topic['count']
            bar_len = int((count / max_count) * max_bar_width) if max_count > 0 else 0
            bar = f"{Colors.GREEN}{'█' * bar_len}{Colors.DIM}{'░' * (max_bar_width - bar_len)}{Colors.RESET}"

            print(f"  {name:<22} {bar} {Colors.BOLD}{count}{Colors.RESET}")

        print()

    def _render_recent_messages(self, messages: list):
        """Render recent messages table."""
        print(f"  {Colors.BOLD}{Colors.BLUE}━━ Recent Messages ━━{Colors.RESET}\n")

        header = f"  {'ID':<10} {'Queue':<12} {'Topic':<12} {'Status':<12} {'Pri':>4} {'Time':<20}"
        print(f"  {Colors.DIM}{header}{Colors.RESET}")
        print(f"  {Colors.DIM}{'─' * 78}{Colors.RESET}")

        status_colors = {
            STATUS_PENDING: Colors.YELLOW,
            STATUS_PROCESSING: Colors.BLUE,
            STATUS_COMPLETED: Colors.GREEN,
            STATUS_FAILED: Colors.RED,
            STATUS_DEAD_LETTER: Colors.MAGENTA,
        }

        for msg in messages[:TUI_MAX_VISIBLE_MESSAGES]:
            msg_id = msg['id'][:8]
            queue = truncate_text(msg['queue_name'], 10)
            topic = truncate_text(msg['topic'] or '-', 10)
            status = msg['status']
            color = status_colors.get(status, Colors.RESET)
            priority = msg['priority']
            created = format_timestamp(msg['created_at'])

            print(f"  {msg_id:<10} {queue:<12} {topic:<12} {color}{status:<12}{Colors.RESET} {priority:>4} {created:<20}")

        print()

    def _render_footer(self):
        """Render dashboard footer."""
        print(f"  {Colors.DIM}{'─' * 78}{Colors.RESET}")
        print(f"  {Colors.DIM}Press Ctrl+C to exit │ Auto-refresh: {TUI_REFRESH_RATE}s{Colors.RESET}")
        print()
