#!/usr/bin/env python3
"""
SQLiteMsg-CLI - Lightweight Terminal SQLite Message Queue & Pub/Sub Engine

A zero-dependency, pure Python message queue and pub/sub system built on SQLite.
Features: priority queues, delayed messages, scheduled tasks, cross-process
notification, TUI dashboard, multi-format export.
"""

import sys
import os

# Ensure src package is importable
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from src.core.engine import MessageEngine
from src.cli.handler import CLIHandler
from src.utils.config import VERSION, BANNER


def main():
    """Main entry point for SQLiteMsg-CLI."""
    handler = CLIHandler()
    handler.run()


if __name__ == "__main__":
    main()
