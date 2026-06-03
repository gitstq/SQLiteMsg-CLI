"""
Configuration module for SQLiteMsg-CLI.
"""

VERSION = "1.0.0"
APP_NAME = "SQLiteMsg-CLI"
APP_DESC_EN = "Lightweight Terminal SQLite Message Queue & Pub/Sub Engine"
APP_DESC_ZH = "轻量级终端SQLite消息队列与发布订阅引擎"

BANNER = f"""
╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║   📨 SQLiteMsg-CLI v{VERSION}                                ║
║   {APP_DESC_EN:<56s}║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝
"""

# Default database file
DEFAULT_DB_PATH = "sqlitemsg.db"

# Queue configuration defaults
DEFAULT_QUEUE_NAME = "default"
DEFAULT_PRIORITY = 5
MAX_PRIORITY = 10
MIN_PRIORITY = 1

# Polling configuration
DEFAULT_POLL_INTERVAL = 1.0  # seconds
DEFAULT_BATCH_SIZE = 10
DEFAULT_TIMEOUT = 30  # seconds

# Notification configuration
NOTIFY_CHECK_INTERVAL = 0.5  # seconds
MAX_RETRIES = 3
RETRY_DELAY = 1.0  # seconds

# TUI configuration
TUI_REFRESH_RATE = 1.0  # seconds
TUI_MAX_VISIBLE_MESSAGES = 20

# Export formats
EXPORT_FORMATS = ["json", "csv", "markdown", "txt"]

# ANSI color codes
class Colors:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    RED = "\033[31m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    BLUE = "\033[34m"
    MAGENTA = "\033[35m"
    CYAN = "\033[36m"
    WHITE = "\033[37m"
    BG_RED = "\033[41m"
    BG_GREEN = "\033[42m"
    BG_YELLOW = "\033[43m"
    BG_BLUE = "\033[44m"

# Status constants
STATUS_PENDING = "pending"
STATUS_PROCESSING = "processing"
STATUS_COMPLETED = "completed"
STATUS_FAILED = "failed"
STATUS_DEAD_LETTER = "dead_letter"

# Message types
TYPE_NORMAL = "normal"
TYPE_DELAYED = "delayed"
TYPE_SCHEDULED = "scheduled"
TYPE_BROADCAST = "broadcast"

VALID_STATUSES = [STATUS_PENDING, STATUS_PROCESSING, STATUS_COMPLETED,
                  STATUS_FAILED, STATUS_DEAD_LETTER]
VALID_TYPES = [TYPE_NORMAL, TYPE_DELAYED, TYPE_SCHEDULED, TYPE_BROADCAST]
