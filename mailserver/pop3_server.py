import asyncio
import email
import hashlib
import logging

from mailserver import config
from mailserver.mailbox import MailboxStore

logger = logging.getLogger("mailserver.pop3")


class POP3Session:
    TRANSACTION = 1
    UPDATE = 2

    def __init__(self, reader: asyncio.StreamReader,
                 writer: asyncio.StreamWriter, mailbox_store: MailboxStore):
        self.reader = reader
        self.writer = writer
        self.mailbox_store = mailbox_store
        self.user: str | None = None
        self.authenticated = False
        self.state = 0
        self._messages: list[dict] = []
        self._deleted_uids: set[int] = set()
        self._closed = False

    async def send(self, line: str):
        self.writer.write((line + "\r\n").encode("utf-8"))
        await self.writer.drain()

    async def handle(self):
        try:
            await self.send("+OK POP3 MailServer ready")
            while not self._closed:
                try:
                    line_raw = await asyncio.wait_for(
                        self.reader.readline(), timeout=300
                    )
                except asyncio.TimeoutError:
                    await self.send("-ERR Timeout")
                    break
                except ConnectionResetError:
                    break

                if not line_raw:
                    break

                line = line_raw.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    continue

                parts = line.split(None, 1)
                cmd = parts[0].upper()
                arg = parts[1] if len(parts) > 1 else ""

                handler = {
                    "USER": self._cmd_user,
                    "PASS": self._cmd_pass,
                    "STAT": self._cmd_stat,
                    "LIST": self._cmd_list,
                    "RETR": self._cmd_retr,
                    "DELE": self._cmd_dele,
                    "NOOP": self._cmd_noop,
                    "RSET": self._cmd_rset,
                    "TOP": self._cmd_top,
                    "UIDL": self._cmd_uidl,
                    "QUIT": self._cmd_quit,
                    "CAPA": self._cmd_capa,
                    "APOP": self._cmd_apop,
                }.get(cmd)

                if handler:
                    await handler(arg)
                else:
                    await self.send("-ERR Unknown command")
        except Exception as e:
            logger.error("POP3 session error: %s", e)
        finally:
            if self.state == self.TRANSACTION:
                self._update_state()
            self._close()

    def _close(self):
        if not self._closed:
            self._closed = True
            try:
                self.writer.close()
            except Exception:
                pass

    def _load_messages(self):
        if self.user:
            self._messages = self.mailbox_store.list_messages(self.user, "INBOX")

    def _update_state(self):
        for uid in self._deleted_uids:
            self.mailbox_store.delete_message(self.user, uid, "INBOX")
        logger.info("POP3 update: deleted %d messages for %s",
                     len(self._deleted_uids), self.user)

    def _get_msg(self, seq_str: str) -> dict | None:
        try:
            seq = int(seq_str)
        except ValueError:
            return None
        if seq < 1 or seq > len(self._messages):
            return None
        msg = self._messages[seq - 1]
        if msg["uid"] in self._deleted_uids:
            return None
        return msg

    async def _cmd_user(self, arg: str):
        if self.authenticated:
            await self.send("-ERR Already authenticated")
            return
        if not arg:
            await self.send("-ERR Missing username")
            return
        self.user = arg.lower()
        await self.send("+OK")

    async def _cmd_pass(self, arg: str):
        if self.authenticated:
            await self.send("-ERR Already authenticated")
            return
        if self.user is None:
            await self.send("-ERR Send USER first")
            return
        if self.mailbox_store.authenticate(self.user, arg):
            self.authenticated = True
            self.state = self.TRANSACTION
            self._load_messages()
            await self.send(f"+OK Logged in, {len(self._messages)} messages")
        else:
            self.user = None
            await self.send("-ERR Authentication failed")

    async def _cmd_stat(self, arg: str):
        if not self.authenticated:
            await self.send("-ERR Not authenticated")
            return
        total_size = 0
        count = 0
        for msg in self._messages:
            if msg["uid"] not in self._deleted_uids:
                count += 1
                total_size += msg["size"]
        await self.send(f"+OK {count} {total_size}")

    async def _cmd_list(self, arg: str):
        if not self.authenticated:
            await self.send("-ERR Not authenticated")
            return
        if arg:
            msg = self._get_msg(arg)
            if msg is None:
                await self.send("-ERR No such message")
                return
            seq = self._messages.index(msg) + 1
            await self.send(f"+OK {seq} {msg['size']}")
            return

        count = sum(1 for msg in self._messages if msg["uid"] not in self._deleted_uids)
        await self.send(f"+OK {count} messages")
        for i, msg in enumerate(self._messages):
            if msg["uid"] not in self._deleted_uids:
                await self.send(f"{i + 1} {msg['size']}")
        await self.send(".")

    async def _cmd_retr(self, arg: str):
        if not self.authenticated:
            await self.send("-ERR Not authenticated")
            return
        msg = self._get_msg(arg)
        if msg is None:
            await self.send("-ERR No such message")
            return
        raw = self.mailbox_store.get_message_raw(msg["filepath"])
        if raw is None:
            await self.send("-ERR Message not found on disk")
            return
        await self.send(f"+OK {len(raw)} octets")
        for line in raw.decode("utf-8", errors="replace").split("\r\n"):
            if line.startswith("."):
                await self.send("." + line)
            else:
                await self.send(line)
        await self.send(".")
        if "\\Seen" not in (msg.get("flags") or ""):
            self.mailbox_store.set_flags(
                self.user, msg["uid"], ["Seen"], "INBOX", "add"
            )

    async def _cmd_dele(self, arg: str):
        if not self.authenticated:
            await self.send("-ERR Not authenticated")
            return
        msg = self._get_msg(arg)
        if msg is None:
            await self.send("-ERR No such message")
            return
        self._deleted_uids.add(msg["uid"])
        await self.send("+OK marked for deletion")

    async def _cmd_noop(self, arg: str):
        await self.send("+OK")

    async def _cmd_rset(self, arg: str):
        self._deleted_uids.clear()
        await self.send("+OK")

    async def _cmd_top(self, arg: str):
        if not self.authenticated:
            await self.send("-ERR Not authenticated")
            return
        parts = arg.split(None, 1)
        if len(parts) < 2:
            await self.send("-ERR Syntax: TOP <msg> <n>")
            return
        msg = self._get_msg(parts[0])
        if msg is None:
            await self.send("-ERR No such message")
            return
        try:
            n = int(parts[1])
        except ValueError:
            await self.send("-ERR Invalid line count")
            return
        raw = self.mailbox_store.get_message_raw(msg["filepath"])
        if raw is None:
            await self.send("-ERR Message not found on disk")
            return
        parsed = email.message_from_bytes(raw)
        header_lines = []
        for key in parsed.keys():
            header_lines.append(f"{key}: {parsed[key]}")
        await self.send("+OK")
        for line in header_lines:
            await self.send(line)
        await self.send("")
        body = parsed.get_payload(decode=True)
        if body:
            body_text = body.decode("utf-8", errors="replace")
            body_lines = body_text.split("\n")
            for line in body_lines[:n]:
                line = line.rstrip("\r")
                if line.startswith("."):
                    await self.send("." + line)
                else:
                    await self.send(line)
        await self.send(".")

    async def _cmd_uidl(self, arg: str):
        if not self.authenticated:
            await self.send("-ERR Not authenticated")
            return
        if arg:
            msg = self._get_msg(arg)
            if msg is None:
                await self.send("-ERR No such message")
                return
            seq = self._messages.index(msg) + 1
            await self.send(f"+OK {seq} {msg['uid']}")
            return

        await self.send("+OK")
        for i, msg in enumerate(self._messages):
            if msg["uid"] not in self._deleted_uids:
                await self.send(f"{i + 1} {msg['uid']}")
        await self.send(".")

    async def _cmd_quit(self, arg: str):
        if self.authenticated and self.state == self.TRANSACTION:
            self._update_state()
        await self.send("+OK Bye")
        self._closed = True

    async def _cmd_capa(self, arg: str):
        await self.send("+OK Capability list follows")
        await self.send("USER")
        await self.send("PIPELINING")
        await self.send("TOP")
        await self.send("UIDL")
        await self.send(".")

    async def _cmd_apop(self, arg: str):
        await self.send("-ERR APOP not supported, use USER/PASS")


class POP3Server:
    def __init__(self, mailbox_store: MailboxStore):
        self.mailbox_store = mailbox_store
        self._server = None
        self._semaphore = asyncio.Semaphore(config.MAX_POP3_SESSIONS)

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_client,
            config.POP3_HOST,
            config.POP3_PORT,
        )
        logger.info("POP3 server listening on %s:%d", config.POP3_HOST, config.POP3_PORT)

    async def _handle_client(self, reader, writer):
        async with self._semaphore:
            session = POP3Session(reader, writer, self.mailbox_store)
            await session.handle()

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()
