import asyncio
import logging

from mailserver import config
from mailserver.models import Envelope, MailMessage
from mailserver.utils import parse_email_address

logger = logging.getLogger("mailserver.smtp")


class SMTPSession:
    def __init__(self, reader: asyncio.StreamReader,
                 writer: asyncio.StreamWriter, queue, router):
        self.reader = reader
        self.writer = writer
        self.queue = queue
        self.router = router
        self.envelope: Envelope | None = None
        self.data_mode = False
        self.peer = writer.get_extra_info("peername")
        self.hostname = list(config.LOCAL_DOMAINS)[0] if config.LOCAL_DOMAINS else "localhost"
        self._closed = False

    async def send(self, code: int, message: str):
        line = f"{code} {message}\r\n"
        self.writer.write(line.encode("utf-8"))
        await self.writer.drain()

    async def send_multiline(self, code: int, lines: list[str]):
        for i, line in enumerate(lines):
            if i < len(lines) - 1:
                self.writer.write(f"{code}-{line}\r\n".encode("utf-8"))
            else:
                self.writer.write(f"{code} {line}\r\n".encode("utf-8"))
        await self.writer.drain()

    async def handle(self):
        try:
            await self.send(220, f"{self.hostname} ESMTP MailServer")
            while not self._closed:
                try:
                    line_raw = await asyncio.wait_for(
                        self.reader.readline(), timeout=300
                    )
                except asyncio.TimeoutError:
                    await self.send(421, "Timeout. Closing connection.")
                    break
                except ConnectionResetError:
                    break

                if not line_raw:
                    break

                line = line_raw.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    continue

                if self.data_mode:
                    await self._handle_data_line(line)
                else:
                    await self._handle_command(line)
        except Exception as e:
            logger.error("SMTP session error from %s: %s", self.peer, e)
        finally:
            self._close()

    def _close(self):
        if not self._closed:
            self._closed = True
            try:
                self.writer.close()
            except Exception:
                pass

    async def _handle_command(self, line: str):
        parts = line.split(None, 1)
        if not parts:
            await self.send(500, "Syntax error, command unrecognized")
            return

        cmd = parts[0].upper()
        arg = parts[1] if len(parts) > 1 else ""

        handler = {
            "HELO": self._cmd_helo,
            "EHLO": self._cmd_ehlo,
            "MAIL": self._cmd_mail,
            "RCPT": self._cmd_rcpt,
            "DATA": self._cmd_data,
            "RSET": self._cmd_rset,
            "NOOP": self._cmd_noop,
            "QUIT": self._cmd_quit,
            "VRFY": self._cmd_vrfy,
        }.get(cmd)

        if handler:
            await handler(arg)
        else:
            await self.send(500, "Command not recognized")

    async def _cmd_helo(self, arg: str):
        if not arg:
            await self.send(501, "Syntax: HELO hostname")
            return
        self.envelope = Envelope()
        await self.send(250, f"{self.hostname} Hello {arg}")

    async def _cmd_ehlo(self, arg: str):
        if not arg:
            await self.send(501, "Syntax: EHLO hostname")
            return
        self.envelope = Envelope()
        lines = [
            f"{self.hostname} Hello {arg}",
            "SIZE 35840000",
            "8BITMIME",
            "PIPELINING",
            "HELP",
        ]
        await self.send_multiline(250, lines)

    async def _cmd_mail(self, arg: str):
        if self.envelope is None:
            await self.send(503, "Bad sequence of commands - send EHLO/HELO first")
            return

        upper_arg = arg.upper()
        if not upper_arg.startswith("FROM:"):
            await self.send(501, "Syntax: MAIL FROM:<address>")
            return

        addr_part = arg[5:].strip()
        sender = parse_email_address(addr_part)

        if sender and not self._is_sender_allowed(sender):
            await self.send(550, "Sender address rejected")
            return

        self.envelope.sender = sender
        self.envelope.recipients = []
        await self.send(250, "OK")

    async def _cmd_rcpt(self, arg: str):
        if self.envelope is None or self.envelope.sender is None:
            await self.send(503, "Bad sequence of commands - send MAIL first")
            return

        upper_arg = arg.upper()
        if not upper_arg.startswith("TO:"):
            await self.send(501, "Syntax: RCPT TO:<address>")
            return

        addr_part = arg[3:].strip()
        recipient = parse_email_address(addr_part)

        if not recipient:
            await self.send(501, "Syntax: RCPT TO:<address>")
            return

        if not self.router.is_relay_allowed(self.envelope.sender, recipient):
            await self.send(550, "Relay access denied")
            return

        self.envelope.recipients.append(recipient)
        await self.send(250, "OK")

    async def _cmd_data(self, arg: str):
        if self.envelope is None:
            await self.send(503, "Bad sequence of commands")
            return
        if not self.envelope.recipients:
            await self.send(503, "Bad sequence of commands - need RCPT first")
            return
        self.data_mode = True
        self._data_lines = []
        await self.send(354, "Start mail input; end with <CRLF>.<CRLF>")

    async def _handle_data_line(self, line: str):
        if line == ".":
            self.data_mode = False
            raw_data = "\r\n".join(self._data_lines).encode("utf-8")

            if len(raw_data) > config.MAX_MESSAGE_SIZE:
                await self.send(552, "Message size exceeds maximum")
                self.envelope = None
                return

            msg = MailMessage(
                envelope=self.envelope,
                raw_data=raw_data,
            )
            await self.queue.enqueue(msg)
            logger.info(
                "Accepted message %s from=%s to=%s size=%d",
                msg.id, self.envelope.sender,
                ",".join(self.envelope.recipients), len(raw_data),
            )
            await self.send(250, f"OK queued as {msg.id}")
            self.envelope = None
            del self._data_lines
        else:
            if line.startswith(".."):
                line = line[1:]
            self._data_lines.append(line)

    async def _cmd_rset(self, arg: str):
        self.envelope = None
        self.data_mode = False
        await self.send(250, "OK")

    async def _cmd_noop(self, arg: str):
        await self.send(250, "OK")

    async def _cmd_quit(self, arg: str):
        await self.send(221, f"{self.hostname} closing connection")
        self._closed = True

    async def _cmd_vrfy(self, arg: str):
        await self.send(252, "Cannot VRFY user, but will accept message")

    def _is_sender_allowed(self, sender: str) -> bool:
        return True


class SMTPServer:
    def __init__(self, queue, router):
        self.queue = queue
        self.router = router
        self._server = None
        self._semaphore = asyncio.Semaphore(config.MAX_SMTP_SESSIONS)
        self._active_sessions = set()

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_client,
            config.SMTP_HOST,
            config.SMTP_PORT,
        )
        logger.info("SMTP server listening on %s:%d", config.SMTP_HOST, config.SMTP_PORT)

    async def _handle_client(self, reader, writer):
        async with self._semaphore:
            session = SMTPSession(reader, writer, self.queue, self.router)
            self._active_sessions.add(session)
            try:
                await session.handle()
            finally:
                self._active_sessions.discard(session)

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()
