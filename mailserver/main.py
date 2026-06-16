import asyncio
import logging
import signal
import sys

from mailserver import config
from mailserver.utils import ensure_dirs
from mailserver.mailbox import MailboxStore
from mailserver.router import AddressRouter
from mailserver.delivery_queue import DeliveryQueue
from mailserver.smtp_server import SMTPServer
from mailserver.pop3_server import POP3Server
from mailserver.imap_server import IMAPServer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("mailserver.main")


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

    logger.info("=" * 60)
    logger.info("MailServer started successfully")
    logger.info("  SMTP : %s:%d", config.SMTP_HOST, config.SMTP_PORT)
    logger.info("  POP3 : %s:%d", config.POP3_HOST, config.POP3_PORT)
    logger.info("  IMAP : %s:%d", config.IMAP_HOST, config.IMAP_PORT)
    logger.info("  Local domains: %s", ", ".join(config.LOCAL_DOMAINS))
    logger.info("  Users: %s", ", ".join(config.USERS.keys()))
    logger.info("=" * 60)

    stop_event = asyncio.Event()

    def signal_handler():
        logger.info("Shutdown signal received")
        stop_event.set()

    if sys.platform != "win32":
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, signal_handler)
    else:
        try:
            loop = asyncio.get_running_loop()
            loop.add_signal_handler(signal.SIGINT, signal_handler)
        except NotImplementedError:
            pass

    try:
        await stop_event.wait()
    except KeyboardInterrupt:
        pass

    logger.info("Shutting down...")
    await smtp_server.stop()
    await pop3_server.stop()
    await imap_server.stop()
    await queue.stop()
    logger.info("MailServer stopped")


if __name__ == "__main__":
    asyncio.run(main())
