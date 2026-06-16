import time
import uuid
from dataclasses import dataclass, field
from enum import Enum


class DeliveryStatus(Enum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    DEFERRED = "deferred"
    BOUNCED = "bounced"
    DELIVERED = "delivered"


class RecipientType(Enum):
    LOCAL = "local"
    REMOTE = "remote"


@dataclass
class Envelope:
    sender: str = ""
    recipients: list[str] = field(default_factory=list)


@dataclass
class MailMessage:
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    envelope: Envelope = field(default_factory=Envelope)
    raw_data: bytes = b""
    timestamp: float = field(default_factory=time.time)


@dataclass
class QueueEntry:
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    message_id: str = ""
    recipient: str = ""
    recipient_type: RecipientType = RecipientType.LOCAL
    status: DeliveryStatus = DeliveryStatus.PENDING
    retry_count: int = 0
    next_retry_at: float = 0.0
    last_error: str = ""
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)


@dataclass
class MailboxMessage:
    uid: int = 0
    message_id: str = ""
    user: str = ""
    folder: str = "INBOX"
    flags: list[str] = field(default_factory=list)
    internal_date: str = ""
    size: int = 0
    filepath: str = ""


@dataclass
class IMAPFolder:
    name: str = ""
    uid_validity: int = 0
    uid_next: int = 1
    messages: int = 0
    unseen: int = 0
