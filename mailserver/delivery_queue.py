import asyncio
import json
import os
import time
import logging

from mailserver import config
from mailserver.models import (
    DeliveryStatus,
    MailMessage,
    QueueEntry,
    RecipientType,
)
from mailserver.mailbox import MailboxStore
from mailserver.router import AddressRouter
from mailserver.smtp_client import SMTPClient
from mailserver.utils import (
    create_bounce_message,
    ensure_dirs,
    get_domain_from_address,
    get_local_part,
)

logger = logging.getLogger("mailserver.queue")


class DeliveryQueue:
    def __init__(self, mailbox_store: MailboxStore, router: AddressRouter):
        self.mailbox_store = mailbox_store
        self.router = router
        self.smtp_client = SMTPClient(router)
        self._queue: dict[str, QueueEntry] = {}
        self._messages: dict[str, MailMessage] = {}
        self._lock = asyncio.Lock()
        self._event = asyncio.Event()
        self._running = False
        ensure_dirs()

    async def start(self):
        self._running = True
        self._load_from_disk()
        asyncio.create_task(self._delivery_loop())
        logger.info("Delivery queue started")

    async def stop(self):
        self._running = False
        self._event.set()

    async def enqueue(self, message: MailMessage) -> list[str]:
        entry_ids = []
        async with self._lock:
            self._messages[message.id] = message
            self._save_message_to_disk(message)

            for rcpt in message.envelope.recipients:
                rcpt_type = self.router.route(rcpt)
                entry = QueueEntry(
                    message_id=message.id,
                    recipient=rcpt,
                    recipient_type=rcpt_type,
                    status=DeliveryStatus.PENDING,
                    next_retry_at=time.time(),
                )
                self._queue[entry.id] = entry
                self._save_entry_to_disk(entry)
                entry_ids.append(entry.id)
                logger.info(
                    "Queued: entry=%s msg=%s rcpt=%s type=%s",
                    entry.id, message.id, rcpt, rcpt_type.value,
                )

        self._event.set()
        return entry_ids

    async def _delivery_loop(self):
        while self._running:
            try:
                await self._process_pending()
            except Exception as e:
                logger.error("Delivery loop error: %s", e)

            try:
                await asyncio.wait_for(self._event.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                pass
            self._event.clear()

    async def _process_pending(self):
        now = time.time()
        entries_to_process = []

        async with self._lock:
            for entry in self._queue.values():
                if entry.status in (DeliveryStatus.PENDING, DeliveryStatus.DEFERRED):
                    if entry.next_retry_at <= now:
                        entries_to_process.append(entry)

        for entry in entries_to_process:
            if not self._running:
                break
            try:
                await self._deliver_entry(entry)
            except Exception as e:
                logger.error("Delivery error for entry %s: %s", entry.id, e)

    async def _deliver_entry(self, entry: QueueEntry):
        message = self._messages.get(entry.message_id)
        if message is None:
            message = self._load_message_from_disk(entry.message_id)
            if message is None:
                logger.error("Message %s not found, removing entry", entry.message_id)
                async with self._lock:
                    self._queue.pop(entry.id, None)
                    self._remove_entry_from_disk(entry.id)
                return
            self._messages[message.id] = message

        async with self._lock:
            entry.status = DeliveryStatus.IN_PROGRESS
            self._save_entry_to_disk(entry)

        try:
            if entry.recipient_type == RecipientType.LOCAL:
                success, error = await self._deliver_local(entry, message)
            else:
                success, error = await self._deliver_remote(entry, message)

            if success:
                async with self._lock:
                    entry.status = DeliveryStatus.DELIVERED
                    entry.updated_at = time.time()
                    self._save_entry_to_disk(entry)
                logger.info("Delivered: entry=%s rcpt=%s", entry.id, entry.recipient)
                self._try_cleanup_message(entry.message_id)
            else:
                await self._handle_failure(entry, message, error)
        except Exception as e:
            await self._handle_failure(entry, message, str(e))

    async def _deliver_local(self, entry: QueueEntry,
                             message: MailMessage) -> tuple[bool, str]:
        user = get_local_part(entry.recipient)
        try:
            uid = self.mailbox_store.deliver_message(user, message.raw_data)
            if uid < 0:
                return False, f"Local delivery failed: unknown user {user}"
            return True, ""
        except Exception as e:
            return False, f"Local delivery error: {e}"

    async def _deliver_remote(self, entry: QueueEntry,
                              message: MailMessage) -> tuple[bool, str]:
        try:
            return await self.smtp_client.send(
                message.envelope.sender, entry.recipient, message.raw_data
            )
        except Exception as e:
            return False, str(e)

    async def _handle_failure(self, entry: QueueEntry, message: MailMessage,
                              error: str):
        is_permanent = self._is_permanent_error(error)
        entry.last_error = error
        entry.updated_at = time.time()

        if is_permanent or entry.retry_count >= config.MAX_RETRIES:
            async with self._lock:
                entry.status = DeliveryStatus.BOUNCED
                self._save_entry_to_disk(entry)
            logger.warning(
                "Bouncing: entry=%s rcpt=%s permanent=%s retries=%d error=%s",
                entry.id, entry.recipient, is_permanent,
                entry.retry_count, error,
            )
            await self._send_bounce(entry, message, error)
            self._try_cleanup_message(entry.message_id)
        else:
            delay = config.RETRY_SCHEDULE[
                min(entry.retry_count, len(config.RETRY_SCHEDULE) - 1)
            ]
            async with self._lock:
                entry.status = DeliveryStatus.DEFERRED
                entry.retry_count += 1
                entry.next_retry_at = time.time() + delay
                self._save_entry_to_disk(entry)
            logger.info(
                "Deferred: entry=%s rcpt=%s retry=%d next_in=%ds",
                entry.id, entry.recipient, entry.retry_count, delay,
            )
            self._event.set()

    def _is_permanent_error(self, error: str) -> bool:
        permanent_patterns = ["550", "551", "552", "553", "554",
                              "no such user", "unknown user",
                              "mailbox not found", "invalid recipient"]
        error_lower = error.lower()
        return any(p in error_lower for p in permanent_patterns)

    async def _send_bounce(self, entry: QueueEntry, message: MailMessage,
                           error: str):
        if not message.envelope.sender or message.envelope.sender == "":
            return

        bounce_data = create_bounce_message(
            message.envelope.sender, entry.recipient, error, message.raw_data
        )

        bounce_msg = MailMessage(
            envelope={
                "sender": "",
                "recipients": [message.envelope.sender],
            },
            raw_data=bounce_data,
        )

        from mailserver.models import Envelope
        bounce_msg.envelope = Envelope(
            sender="",
            recipients=[message.envelope.sender],
        )

        await self.enqueue(bounce_msg)
        logger.info("Bounce sent to %s", message.envelope.sender)

    def _try_cleanup_message(self, message_id: str):
        has_pending = False
        for entry in self._queue.values():
            if entry.message_id == message_id and entry.status not in (
                DeliveryStatus.DELIVERED, DeliveryStatus.BOUNCED
            ):
                has_pending = True
                break

        if not has_pending:
            self._messages.pop(message_id, None)
            self._remove_message_from_disk(message_id)
            entries_to_remove = [
                eid for eid, e in self._queue.items()
                if e.message_id == message_id
                and e.status in (DeliveryStatus.DELIVERED, DeliveryStatus.BOUNCED)
            ]
            for eid in entries_to_remove:
                del self._queue[eid]
                self._remove_entry_from_disk(eid)

    def _save_message_to_disk(self, message: MailMessage):
        path = os.path.join(config.QUEUE_DATA_DIR, message.id)
        try:
            with open(path, "wb") as f:
                f.write(message.raw_data)
        except Exception as e:
            logger.error("Failed to save message %s: %s", message.id, e)

    def _save_entry_to_disk(self, entry: QueueEntry):
        path = os.path.join(config.QUEUE_META_DIR, entry.id)
        try:
            data = {
                "id": entry.id,
                "message_id": entry.message_id,
                "recipient": entry.recipient,
                "recipient_type": entry.recipient_type.value,
                "status": entry.status.value,
                "retry_count": entry.retry_count,
                "next_retry_at": entry.next_retry_at,
                "last_error": entry.last_error,
                "created_at": entry.created_at,
                "updated_at": entry.updated_at,
            }
            with open(path, "w") as f:
                json.dump(data, f)
        except Exception as e:
            logger.error("Failed to save entry %s: %s", entry.id, e)

    def _load_message_from_disk(self, message_id: str) -> MailMessage | None:
        path = os.path.join(config.QUEUE_DATA_DIR, message_id)
        if not os.path.exists(path):
            return None
        try:
            with open(path, "rb") as f:
                return MailMessage(id=message_id, raw_data=f.read())
        except Exception:
            return None

    def _remove_message_from_disk(self, message_id: str):
        path = os.path.join(config.QUEUE_DATA_DIR, message_id)
        try:
            if os.path.exists(path):
                os.remove(path)
        except Exception:
            pass

    def _remove_entry_from_disk(self, entry_id: str):
        path = os.path.join(config.QUEUE_META_DIR, entry_id)
        try:
            if os.path.exists(path):
                os.remove(path)
        except Exception:
            pass

    def _load_from_disk(self):
        if not os.path.exists(config.QUEUE_META_DIR):
            return

        for filename in os.listdir(config.QUEUE_META_DIR):
            path = os.path.join(config.QUEUE_META_DIR, filename)
            try:
                with open(path) as f:
                    data = json.load(f)
                entry = QueueEntry(
                    id=data["id"],
                    message_id=data["message_id"],
                    recipient=data["recipient"],
                    recipient_type=RecipientType(data["recipient_type"]),
                    status=DeliveryStatus(data["status"]),
                    retry_count=data["retry_count"],
                    next_retry_at=data["next_retry_at"],
                    last_error=data.get("last_error", ""),
                    created_at=data["created_at"],
                    updated_at=data["updated_at"],
                )
                if entry.status in (DeliveryStatus.PENDING,
                                    DeliveryStatus.DEFERRED):
                    entry.status = DeliveryStatus.PENDING
                    entry.next_retry_at = time.time()
                self._queue[entry.id] = entry
            except Exception as e:
                logger.error("Failed to load queue entry %s: %s", filename, e)

        logger.info("Loaded %d queue entries from disk", len(self._queue))
