import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
MAILBOX_DIR = os.path.join(DATA_DIR, "mailboxes")
QUEUE_DIR = os.path.join(DATA_DIR, "queue")
QUEUE_META_DIR = os.path.join(QUEUE_DIR, "meta")
QUEUE_DATA_DIR = os.path.join(QUEUE_DIR, "data")
DB_PATH = os.path.join(DATA_DIR, "metadata.db")

SMTP_HOST = "0.0.0.0"
SMTP_PORT = 2525
POP3_HOST = "0.0.0.0"
POP3_PORT = 2110
IMAP_HOST = "0.0.0.0"
IMAP_PORT = 2143

LOCAL_DOMAINS = {"localhost", "example.local"}

USERS = {
    "alice": "password123",
    "bob": "password456",
}

MAX_SMTP_SESSIONS = 100
MAX_POP3_SESSIONS = 50
MAX_IMAP_SESSIONS = 50

MAX_MESSAGE_SIZE = 35 * 1024 * 1024

RETRY_SCHEDULE = [60, 300, 900, 3600, 7200, 14400, 28800]
MAX_RETRIES = len(RETRY_SCHEDULE)
BOUNCE_FROM = "MAILER-DAEMON@example.local"
