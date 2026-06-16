import asyncio
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mailserver import config
from mailserver.utils import ensure_dirs
from mailserver.mailbox import MailboxStore
from mailserver.router import AddressRouter
from mailserver.delivery_queue import DeliveryQueue
from mailserver.smtp_server import SMTPServer
from mailserver.pop3_server import POP3Server
from mailserver.imap_server import IMAPServer


async def main():
    ensure_dirs()

    mailbox_store = MailboxStore()
    router = AddressRouter()
    queue = DeliveryQueue(mailbox_store, router)
    smtp_server = SMTPServer(queue, router)
    pop3_server = POP3Server(mailbox_store)
    imap_server = IMAPServer(mailbox_store)

    await queue.start()
    await smtp_server.start()
    await pop3_server.start()
    await imap_server.start()

    print("READY", flush=True)

    stop_event = asyncio.Event()
    try:
        await stop_event.wait()
    except asyncio.CancelledError:
        pass

    await smtp_server.stop()
    await pop3_server.stop()
    await imap_server.stop()
    await queue.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
