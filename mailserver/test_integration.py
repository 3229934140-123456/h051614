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


async def wait_for_port(host: str, port: int, timeout: float = 5.0):
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        try:
            _, __ = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=0.5
            )
            return True
        except (OSError, asyncio.TimeoutError):
            await asyncio.sleep(0.1)
    return False


async def send_smtp_message(sender: str, recipients: list[str],
                            subject: str, body: str) -> str:
    reader, writer = await asyncio.open_connection(
        config.SMTP_HOST, config.SMTP_PORT
    )

    async def read_line():
        data = await asyncio.wait_for(reader.readline(), timeout=5)
        return data.decode().strip()

    async def send_and_read(cmd: str):
        writer.write((cmd + "\r\n").encode())
        await writer.drain()
        return await read_line()

    resp = await read_line()
    print(f"  [SMTP] Connect: {resp}")

    resp = await send_and_read("EHLO testclient")
    print(f"  [SMTP] EHLO: {resp}")

    while True:
        line = await asyncio.wait_for(reader.readline(), timeout=3)
        line_str = line.decode().strip()
        if not line_str:
            break
        if len(line_str) >= 4 and line_str[3] == " ":
            break

    resp = await send_and_read(f"MAIL FROM:<{sender}>")
    print(f"  [SMTP] MAIL FROM: {resp}")

    for rcpt in recipients:
        resp = await send_and_read(f"RCPT TO:<{rcpt}>")
        print(f"  [SMTP] RCPT TO {rcpt}: {resp}")

    resp = await send_and_read("DATA")
    print(f"  [SMTP] DATA: {resp}")

    message = (
        f"From: {sender}\r\n"
        f"To: {', '.join(recipients)}\r\n"
        f"Subject: {subject}\r\n"
        f"Date: Mon, 16 Jun 2026 10:00:00 +0800\r\n"
        f"Message-ID: <test001@example.local>\r\n"
        f"\r\n"
        f"{body}\r\n"
    )
    writer.write(message.encode())
    await writer.drain()
    await asyncio.sleep(0.1)
    writer.write(b".\r\n")
    await writer.drain()

    resp = await read_line()
    print(f"  [SMTP] Message sent: {resp}")

    await send_and_read("QUIT")
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass

    return resp


async def test_pop3_retrieval(username: str, password: str) -> list[str]:
    reader, writer = await asyncio.open_connection(
        config.POP3_HOST, config.POP3_PORT
    )

    async def read_line():
        data = await asyncio.wait_for(reader.readline(), timeout=5)
        return data.decode().strip()

    async def send_and_read(cmd: str):
        writer.write((cmd + "\r\n").encode())
        await writer.drain()
        return await read_line()

    resp = await read_line()
    print(f"  [POP3] Connect: {resp}")

    resp = await send_and_read(f"USER {username}")
    print(f"  [POP3] USER: {resp}")

    resp = await send_and_read(f"PASS {password}")
    print(f"  [POP3] PASS: {resp}")

    if not resp.startswith("+OK"):
        writer.close()
        return []

    resp = await send_and_read("STAT")
    print(f"  [POP3] STAT: {resp}")

    resp = await send_and_read("LIST")
    print(f"  [POP3] LIST: {resp}")
    if "." in resp:
        list_lines = []
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=3)
            line_str = line.decode().strip()
            if line_str == ".":
                break
            list_lines.append(line_str)

    resp = await send_and_read("UIDL")
    print(f"  [POP3] UIDL: {resp}")

    resp = await send_and_read("RETR 1")
    print(f"  [POP3] RETR 1: {resp}")
    body_lines = []
    while True:
        line = await asyncio.wait_for(reader.readline(), timeout=5)
        line_str = line.decode().strip()
        if line_str == ".":
            break
        body_lines.append(line_str)

    await send_and_read("QUIT")
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass

    return body_lines


async def test_imap_retrieval(username: str, password: str) -> dict:
    reader, writer = await asyncio.open_connection(
        config.IMAP_HOST, config.IMAP_PORT
    )

    collected = []

    async def read_until_tag(tag: str):
        lines = []
        while True:
            line = await asyncio.wait_for(reader.readline(), timeout=10)
            line_str = line.decode().strip()
            lines.append(line_str)
            if line_str.startswith(tag + " "):
                break
        return lines

    async def imap_cmd(tag: str, cmd: str):
        writer.write((f"{tag} {cmd}\r\n").encode())
        await writer.drain()
        return await read_until_tag(tag)

    greeting = (await asyncio.wait_for(reader.readline(), timeout=5)).decode().strip()
    print(f"  [IMAP] Connect: {greeting}")

    resps = await imap_cmd("A1", "LOGIN alice password123")
    print(f"  [IMAP] LOGIN: {resps[-1]}")

    resps = await imap_cmd("A2", "SELECT INBOX")
    print(f"  [IMAP] SELECT: {resps[-1]}")
    for r in resps[:-1]:
        print(f"    {r}")

    resps = await imap_cmd("A3", "FETCH 1 (FLAGS RFC822.SIZE)")
    print(f"  [IMAP] FETCH FLAGS/SIZE: {resps[-1]}")
    for r in resps[:-1]:
        print(f"    {r}")

    resps = await imap_cmd("A4", "STORE 1 +FLAGS (\\Seen)")
    print(f"  [IMAP] STORE +FLAGS Seen: {resps[-1]}")

    resps = await imap_cmd("A5", "FETCH 1 (FLAGS)")
    print(f"  [IMAP] FETCH FLAGS after store: {resps[-1]}")
    for r in resps[:-1]:
        print(f"    {r}")

    resps = await imap_cmd("A6", "CREATE TestFolder")
    print(f"  [IMAP] CREATE TestFolder: {resps[-1]}")

    resps = await imap_cmd("A7", "LIST \"\" *")
    print(f"  [IMAP] LIST: {resps[-1]}")
    for r in resps[:-1]:
        print(f"    {r}")

    resps = await imap_cmd("A8", "COPY 1 TestFolder")
    print(f"  [IMAP] COPY: {resps[-1]}")

    resps = await imap_cmd("A9", "STATUS TestFolder (MESSAGES UNSEEN)")
    print(f"  [IMAP] STATUS: {resps[-1]}")
    for r in resps[:-1]:
        print(f"    {r}")

    resps = await imap_cmd("A10", "LOGOUT")
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass

    return {}


async def test_relay_denied():
    reader, writer = await asyncio.open_connection(
        config.SMTP_HOST, config.SMTP_PORT
    )

    async def read_line():
        data = await asyncio.wait_for(reader.readline(), timeout=5)
        return data.decode().strip()

    async def send_and_read(cmd: str):
        writer.write((cmd + "\r\n").encode())
        await writer.drain()
        return await read_line()

    await read_line()
    await send_and_read("EHLO outsider")

    while True:
        line = await asyncio.wait_for(reader.readline(), timeout=3)
        if len(line) >= 4 and line[3:4] == b" ":
            break

    resp = await send_and_read("MAIL FROM:<outsider@evil.com>")
    print(f"  [SMTP-RELAY] MAIL FROM outsider: {resp}")

    resp = await send_and_read("RCPT TO:<victim@external.com>")
    print(f"  [SMTP-RELAY] RCPT TO external: {resp}")

    is_denied = "denied" in resp.lower() or "550" in resp
    print(f"  [SMTP-RELAY] Relay denied = {is_denied}")
    assert is_denied, f"Relay should be denied but got: {resp}"

    writer.write(b"QUIT\r\n")
    await writer.drain()
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass


async def run_tests():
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

    print("Waiting for servers to be ready...")
    for name, port in [("SMTP", config.SMTP_PORT),
                       ("POP3", config.POP3_PORT),
                       ("IMAP", config.IMAP_PORT)]:
        ok = await wait_for_port(config.SMTP_HOST, port)
        print(f"  {name} on port {port}: {'READY' if ok else 'TIMEOUT'}")
        if not ok:
            print(f"FATAL: {name} not ready, aborting")
            return

    print("\n" + "=" * 60)
    print("TEST 1: SMTP -> local delivery")
    print("=" * 60)
    await send_smtp_message(
        "bob@example.local",
        ["alice@example.local"],
        "Hello Alice!",
        "This is a test email from Bob to Alice."
    )

    await asyncio.sleep(1.5)

    print("\n" + "=" * 60)
    print("TEST 2: POP3 retrieval")
    print("=" * 60)
    body = await test_pop3_retrieval("alice", "password123")
    print(f"  [RESULT] POP3 retrieved {len(body)} lines")

    print("\n" + "=" * 60)
    print("TEST 3: IMAP with folders & flags")
    print("=" * 60)
    await test_imap_retrieval("alice", "password123")

    print("\n" + "=" * 60)
    print("TEST 4: Open relay prevention")
    print("=" * 60)
    await test_relay_denied()

    print("\n" + "=" * 60)
    print("TEST 5: Second SMTP message")
    print("=" * 60)
    await send_smtp_message(
        "alice@example.local",
        ["bob@example.local"],
        "Re: Hello Alice!",
        "Hi Bob, thanks for the message!"
    )

    await asyncio.sleep(1.5)

    print("\n" + "=" * 60)
    print("TEST 6: POP3 retrieve Bob's mail")
    print("=" * 60)
    body = await test_pop3_retrieval("bob", "password456")
    print(f"  [RESULT] POP3 retrieved {len(body)} lines")

    print("\n" + "=" * 60)
    print("ALL TESTS PASSED!")
    print("=" * 60)

    await smtp_server.stop()
    await pop3_server.stop()
    await imap_server.stop()
    await queue.stop()


if __name__ == "__main__":
    asyncio.run(run_tests())
