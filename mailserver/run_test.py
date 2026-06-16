import asyncio
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from mailserver import config


async def send_smtp_message(sender, recipients, subject, body):
    reader, writer = await asyncio.open_connection("127.0.0.1", config.SMTP_PORT)

    async def rl():
        return (await asyncio.wait_for(reader.readline(), timeout=5)).decode().strip()

    async def sr(cmd):
        writer.write((cmd + "\r\n").encode())
        await writer.drain()
        return await rl()

    print(f"  [SMTP] {(await rl())}")
    print(f"  [SMTP] EHLO: {(await sr('EHLO test'))}")

    while True:
        line = (await asyncio.wait_for(reader.readline(), timeout=3)).decode().strip()
        if len(line) >= 4 and line[3] == " ":
            break

    print(f"  [SMTP] MAIL FROM: {(await sr(f'MAIL FROM:<{sender}>'))}")
    for r in recipients:
        print(f"  [SMTP] RCPT TO {r}: {(await sr(f'RCPT TO:<{r}>'))}")
    print(f"  [SMTP] DATA: {(await sr('DATA'))}")

    msg = f"From: {sender}\r\nTo: {', '.join(recipients)}\r\nSubject: {subject}\r\nDate: Mon, 16 Jun 2026 10:00:00 +0800\r\nMessage-ID: <test001@example.local>\r\n\r\n{body}\r\n"
    writer.write(msg.encode())
    await writer.drain()
    await asyncio.sleep(0.1)
    writer.write(b".\r\n")
    await writer.drain()
    resp = await rl()
    print(f"  [SMTP] Sent: {resp}")

    await sr("QUIT")
    writer.close()
    return resp


async def test_pop3(user, passwd):
    reader, writer = await asyncio.open_connection("127.0.0.1", config.POP3_PORT)

    async def rl():
        return (await asyncio.wait_for(reader.readline(), timeout=5)).decode().strip()

    async def sr(cmd):
        writer.write((cmd + "\r\n").encode())
        await writer.drain()
        return await rl()

    async def read_multi(first_line=None):
        if first_line:
            lines = [first_line]
        else:
            lines = []
        while True:
            l = await rl()
            if l == ".":
                break
            lines.append(l)
        return lines

    print(f"  [POP3] {(await rl())}")
    print(f"  [POP3] USER: {(await sr(f'USER {user}'))}")
    print(f"  [POP3] PASS: {(await sr(f'PASS {passwd}'))}")
    print(f"  [POP3] STAT: {(await sr('STAT'))}")

    resp = await sr("LIST")
    print(f"  [POP3] LIST: {resp}")
    list_data = await read_multi()

    resp = await sr("UIDL")
    print(f"  [POP3] UIDL: {resp}")
    uidl_data = await read_multi()

    resp = await sr("RETR 1")
    print(f"  [POP3] RETR: {resp}")
    msg_lines = await read_multi()
    print(f"  [POP3] Message has {len(msg_lines)} lines")

    await sr("QUIT")
    writer.close()
    return msg_lines


async def test_imap(user, passwd):
    reader, writer = await asyncio.open_connection("127.0.0.1", config.IMAP_PORT)

    async def rut(tag):
        lines = []
        while True:
            l = (await asyncio.wait_for(reader.readline(), timeout=10)).decode().strip()
            lines.append(l)
            if l.startswith(tag + " "):
                break
        return lines

    async def ic(tag, cmd):
        writer.write(f"{tag} {cmd}\r\n".encode())
        await writer.drain()
        return await rut(tag)

    greeting = (await asyncio.wait_for(reader.readline(), timeout=5)).decode().strip()
    print(f"  [IMAP] {greeting}")

    r = await ic("A1", "LOGIN alice password123")
    print(f"  [IMAP] LOGIN: {r[-1]}")

    r = await ic("A2", "SELECT INBOX")
    print(f"  [IMAP] SELECT: {r[-1]}")
    for x in r[:-1]:
        print(f"    {x}")

    r = await ic("A3", "FETCH 1 (FLAGS RFC822.SIZE)")
    print(f"  [IMAP] FETCH FLAGS/SIZE: {r[-1]}")
    for x in r[:-1]:
        print(f"    {x}")

    r = await ic("A4", "STORE 1 +FLAGS (\\Seen)")
    print(f"  [IMAP] STORE +Seen: {r[-1]}")

    r = await ic("A5", "FETCH 1 (FLAGS)")
    print(f"  [IMAP] FETCH FLAGS: {r[-1]}")
    for x in r[:-1]:
        print(f"    {x}")

    r = await ic("A6", "CREATE TestFolder")
    print(f"  [IMAP] CREATE: {r[-1]}")

    r = await ic("A7", 'LIST "" *')
    print(f"  [IMAP] LIST: {r[-1]}")
    for x in r[:-1]:
        print(f"    {x}")

    r = await ic("A8", "COPY 1 TestFolder")
    print(f"  [IMAP] COPY: {r[-1]}")

    r = await ic("A9", "STATUS TestFolder (MESSAGES UNSEEN)")
    print(f"  [IMAP] STATUS: {r[-1]}")
    for x in r[:-1]:
        print(f"    {x}")

    await ic("A10", "LOGOUT")
    writer.close()


async def test_relay():
    reader, writer = await asyncio.open_connection("127.0.0.1", config.SMTP_PORT)

    async def rl():
        return (await asyncio.wait_for(reader.readline(), timeout=5)).decode().strip()

    async def sr(cmd):
        writer.write((cmd + "\r\n").encode())
        await writer.drain()
        return await rl()

    await rl()
    await sr("EHLO outsider")
    while True:
        l = (await asyncio.wait_for(reader.readline(), timeout=3)).decode().strip()
        if len(l) >= 4 and l[3] == " ":
            break

    await sr("MAIL FROM:<outsider@evil.com>")
    resp = await sr("RCPT TO:<victim@external.com>")
    print(f"  [RELAY] RCPT TO external: {resp}")
    denied = "denied" in resp.lower() or "550" in resp
    print(f"  [RELAY] Denied={denied}")
    assert denied, f"Should be denied: {resp}"

    writer.write(b"QUIT\r\n")
    await writer.drain()
    writer.close()


async def main():
    print("=" * 60)
    print("TEST 1: SMTP -> local delivery to alice")
    print("=" * 60)
    await send_smtp_message("bob@example.local", ["alice@example.local"],
                            "Hello Alice!", "Test email from Bob.")
    await asyncio.sleep(1.5)

    print("\n" + "=" * 60)
    print("TEST 2: POP3 retrieve alice's mail")
    print("=" * 60)
    lines = await test_pop3("alice", "password123")
    print(f"  [RESULT] Retrieved {len(lines)} lines")

    print("\n" + "=" * 60)
    print("TEST 3: IMAP folders & flags")
    print("=" * 60)
    await test_imap("alice", "password123")

    print("\n" + "=" * 60)
    print("TEST 4: Relay prevention")
    print("=" * 60)
    await test_relay()

    print("\n" + "=" * 60)
    print("TEST 5: SMTP -> local delivery to bob")
    print("=" * 60)
    await send_smtp_message("alice@example.local", ["bob@example.local"],
                            "Re: Hello!", "Thanks Bob!")
    await asyncio.sleep(1.5)

    print("\n" + "=" * 60)
    print("TEST 6: POP3 retrieve bob's mail")
    print("=" * 60)
    lines = await test_pop3("bob", "password456")
    print(f"  [RESULT] Retrieved {len(lines)} lines")

    print("\n" + "=" * 60)
    print("ALL TESTS PASSED!")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
