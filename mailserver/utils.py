import email
import email.utils
import os
import re
import time
import logging
from email.header import decode_header

from mailserver import config

logger = logging.getLogger("mailserver")


def ensure_dirs():
    for d in [config.DATA_DIR, config.MAILBOX_DIR, config.QUEUE_DIR,
              config.QUEUE_META_DIR, config.QUEUE_DATA_DIR]:
        os.makedirs(d, exist_ok=True)


def parse_email_address(addr: str) -> str:
    if "<" in addr and ">" in addr:
        return addr[addr.index("<") + 1:addr.index(">")].strip().lower()
    return addr.strip().lower()


def is_local_domain(domain: str) -> bool:
    return domain.lower() in config.LOCAL_DOMAINS


def get_domain_from_address(addr: str) -> str:
    if "@" in addr:
        return addr.rsplit("@", 1)[1].lower()
    return ""


def get_local_part(addr: str) -> str:
    if "@" in addr:
        return addr.rsplit("@", 1)[0].lower()
    return addr.lower()


def is_local_user(username: str) -> bool:
    return username.lower() in config.USERS


def decode_header_value(value: str) -> str:
    if not value:
        return ""
    parts = decode_header(value)
    decoded = []
    for part, charset in parts:
        if isinstance(part, bytes):
            decoded.append(part.decode(charset or "utf-8", errors="replace"))
        else:
            decoded.append(part)
    return "".join(decoded)


def parse_message_headers(raw_data: bytes) -> dict:
    headers = {}
    try:
        msg = email.message_from_bytes(raw_data)
        for key in msg.keys():
            if key.lower() not in headers:
                headers[key.lower()] = decode_header_value(msg[key])
    except Exception:
        pass
    return headers


def generate_message_id() -> str:
    return f"<{int(time.time())}.{os.urandom(8).hex()}@{list(config.LOCAL_DOMAINS)[0]}>"


def format_rfc2822_date(ts: float = None) -> str:
    if ts is None:
        ts = time.time()
    return email.utils.formatdate(ts, localtime=True)


def create_bounce_message(original_sender: str, recipient: str,
                          error: str, original_data: bytes) -> bytes:
    boundary = f"bounce_{os.urandom(8).hex()}"
    headers = (
        f"From: {config.BOUNCE_FROM}\r\n"
        f"To: {original_sender}\r\n"
        f"Subject: Mail Delivery Failure: {recipient}\r\n"
        f"Date: {format_rfc2822_date()}\r\n"
        f"Message-ID: {generate_message_id()}\r\n"
        f"MIME-Version: 1.0\r\n"
        f"Content-Type: multipart/report; report-type=delivery-status;\r\n"
        f"  boundary=\"{boundary}\"\r\n"
        f"\r\n"
    )
    human_part = (
        f"--{boundary}\r\n"
        f"Content-Type: text/plain; charset=utf-8\r\n"
        f"\r\n"
        f"This is a mechanically generated message.\r\n\r\n"
        f"Your message could not be delivered to <{recipient}>.\r\n\r\n"
        f"Error: {error}\r\n"
        f"\r\n"
    )
    ds_part = (
        f"--{boundary}\r\n"
        f"Content-Type: message/delivery-status\r\n"
        f"\r\n"
        f"Reporting-MTA: dns; {list(config.LOCAL_DOMAINS)[0]}\r\n"
        f"Arrival-Date: {format_rfc2822_date()}\r\n"
        f"\r\n"
        f"Final-Recipient: rfc822; {recipient}\r\n"
        f"Action: failed\r\n"
        f"Status: 5.0.0\r\n"
        f"Diagnostic-Code: smtp; {error}\r\n"
        f"\r\n"
    )
    original_part = (
        f"--{boundary}\r\n"
        f"Content-Type: message/rfc822\r\n"
        f"\r\n"
    )
    closing = f"\r\n--{boundary}--\r\n"

    try:
        original_text = original_data.decode("utf-8", errors="replace")
    except Exception:
        original_text = original_data.decode("latin-1", errors="replace")

    return (headers + human_part + ds_part + original_part +
            original_text + closing).encode("utf-8")
