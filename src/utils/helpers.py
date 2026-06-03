"""
Utility functions for SQLiteMsg-CLI.
"""

import json
import csv
import io
import time
import os
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from .config import Colors, VERSION


def print_banner():
    """Print the application banner."""
    from .config import BANNER
    print(BANNER)


def print_success(msg: str):
    """Print a success message."""
    print(f"  {Colors.GREEN}✓{Colors.RESET} {msg}")


def print_error(msg: str):
    """Print an error message."""
    print(f"  {Colors.RED}✗{Colors.RESET} {msg}")


def print_warning(msg: str):
    """Print a warning message."""
    print(f"  {Colors.YELLOW}⚠{Colors.RESET} {msg}")


def print_info(msg: str):
    """Print an info message."""
    print(f"  {Colors.CYAN}ℹ{Colors.RESET} {msg}")


def print_header(msg: str):
    """Print a section header."""
    print(f"\n  {Colors.BOLD}{Colors.BLUE}━━ {msg} ━━{Colors.RESET}\n")


def format_timestamp(ts: Optional[float]) -> str:
    """Format a Unix timestamp to a readable string."""
    if ts is None:
        return "N/A"
    dt = datetime.fromtimestamp(ts)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def format_duration(seconds: float) -> str:
    """Format duration in seconds to human-readable string."""
    if seconds < 0.001:
        return "<1ms"
    elif seconds < 1:
        return f"{seconds * 1000:.1f}ms"
    elif seconds < 60:
        return f"{seconds:.1f}s"
    elif seconds < 3600:
        minutes = int(seconds // 60)
        secs = int(seconds % 60)
        return f"{minutes}m {secs}s"
    else:
        hours = int(seconds // 3600)
        minutes = int((seconds % 3600) // 60)
        return f"{hours}h {minutes}m"


def format_size(count: int) -> str:
    """Format message count with color coding."""
    if count == 0:
        return f"{Colors.DIM}0{Colors.RESET}"
    elif count < 10:
        return f"{Colors.GREEN}{count}{Colors.RESET}"
    elif count < 100:
        return f"{Colors.YELLOW}{count}{Colors.RESET}"
    else:
        return f"{Colors.RED}{count}{Colors.RESET}"


def truncate_text(text: str, max_len: int = 50) -> str:
    """Truncate text to max length with ellipsis."""
    if len(text) <= max_len:
        return text
    return text[:max_len - 3] + "..."


def validate_priority(priority: int) -> bool:
    """Validate priority value (1-10)."""
    return isinstance(priority, int) and 1 <= priority <= 10


def validate_queue_name(name: str) -> bool:
    """Validate queue name."""
    if not name or not isinstance(name, str):
        return False
    if len(name) > 128:
        return False
    # Allow alphanumeric, underscore, hyphen, dot
    allowed = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-.")
    return all(c in allowed for c in name)


def export_to_json(data: List[Dict], filepath: str) -> None:
    """Export data to JSON file."""
    with open(filepath, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False, default=str)


def export_to_csv(data: List[Dict], filepath: str) -> None:
    """Export data to CSV file."""
    if not data:
        return
    fieldnames = list(data[0].keys())
    with open(filepath, 'w', encoding='utf-8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)


def export_to_markdown(data: List[Dict], filepath: str, title: str = "Data Export") -> None:
    """Export data to Markdown file."""
    if not data:
        with open(filepath, 'w', encoding='utf-8') as f:
            f.write(f"# {title}\n\nNo data to export.\n")
        return

    lines = [f"# {title}", "", f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", ""]
    fieldnames = list(data[0].keys())

    # Table header
    header = "| " + " | ".join(fieldnames) + " |"
    separator = "| " + " | ".join(["---"] * len(fieldnames)) + " |"
    lines.extend([header, separator])

    # Table rows
    for row in data:
        values = [str(row.get(k, "")) for k in fieldnames]
        lines.append("| " + " | ".join(values) + " |")

    with open(filepath, 'w', encoding='utf-8') as f:
        f.write("\n".join(lines))


def export_to_txt(data: List[Dict], filepath: str) -> None:
    """Export data to plain text file."""
    with open(filepath, 'w', encoding='utf-8') as f:
        f.write(f"SQLiteMsg-CLI Data Export\n")
        f.write(f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        f.write(f"Total Records: {len(data)}\n")
        f.write("=" * 60 + "\n\n")
        for i, row in enumerate(data, 1):
            f.write(f"--- Record {i} ---\n")
            for key, value in row.items():
                f.write(f"  {key}: {value}\n")
            f.write("\n")


def get_db_size(db_path: str) -> str:
    """Get database file size in human-readable format."""
    if not os.path.exists(db_path):
        return "0 B"
    size = os.path.getsize(db_path)
    for unit in ['B', 'KB', 'MB', 'GB']:
        if size < 1024:
            return f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} TB"
