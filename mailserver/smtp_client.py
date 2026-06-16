import asyncio
import logging

from mailserver.utils import get_domain_from_address

logger = logging.getLogger("mailserver.smtp_client")


class SMTPClient:
    def __init__(self, router):
        self.router = router

    async def send(self, sender: str, recipient: str,
                   raw_data: bytes) -> tuple[bool, str]:
        domain = get_domain_from_address(recipient)
        if not domain:
            return False, f"Invalid recipient domain: {recipient}"

        mx_hosts = self.router.get_mx_hosts(domain)
        if not mx_hosts:
            return False, f"No MX records found for domain {domain}"

        last_error = ""
        for mx_host in mx_hosts:
            try:
                success, msg = await self._send_to_host(
                    mx_host, 25, sender, recipient, raw_data
                )
                if success:
                    return True, msg
                last_error = msg
            except Exception as e:
                last_error = str(e)
                logger.warning("Failed to deliver to %s: %s", mx_host, e)
                continue

        return False, last_error

    async def _send_to_host(self, host: str, port: int, sender: str,
                            recipient: str, raw_data: bytes) -> tuple[bool, str]:
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=30
            )
        except (asyncio.TimeoutError, OSError) as e:
            return False, f"Connection to {host}:{port} failed: {e}"

        try:
            greeting = await asyncio.wait_for(reader.readline(), timeout=30)
            if not greeting.startswith(b"2"):
                return False, f"Greeting rejected: {greeting.decode().strip()}"

            local_hostname = "localhost"
            writer.write(f"EHLO {local_hostname}\r\n".encode())
            await writer.drain()

            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=30)
                if not line:
                    return False, "Connection closed during EHLO"
                if line[3:4] == b" ":
                    break

            if not line.startswith(b"2"):
                writer.write(b"HELO localhost\r\n")
                await writer.drain()
                resp = await asyncio.wait_for(reader.readline(), timeout=30)
                if not resp.startswith(b"2"):
                    return False, f"HELO rejected: {resp.decode().strip()}"

            writer.write(f"MAIL FROM:<{sender}>\r\n".encode())
            await writer.drain()
            resp = await asyncio.wait_for(reader.readline(), timeout=30)
            if not resp.startswith(b"2"):
                return False, f"MAIL FROM rejected: {resp.decode().strip()}"

            writer.write(f"RCPT TO:<{recipient}>\r\n".encode())
            await writer.drain()
            resp = await asyncio.wait_for(reader.readline(), timeout=30)
            if not resp.startswith(b"2"):
                code = resp[:3].decode()
                if code.startswith("5"):
                    return False, f"Permanent RCPT rejection: {resp.decode().strip()}"
                return False, f"Temporary RCPT rejection: {resp.decode().strip()}"

            writer.write(b"DATA\r\n")
            await writer.drain()
            resp = await asyncio.wait_for(reader.readline(), timeout=30)
            if not resp.startswith(b"3"):
                return False, f"DATA rejected: {resp.decode().strip()}"

            for line in raw_data.split(b"\r\n"):
                if line.startswith(b"."):
                    writer.write(b"." + line + b"\r\n")
                else:
                    writer.write(line + b"\r\n")
            writer.write(b".\r\n")
            await writer.drain()

            resp = await asyncio.wait_for(reader.readline(), timeout=60)
            if resp.startswith(b"2"):
                return True, f"Delivered to {host}"
            else:
                return False, f"Message rejected: {resp.decode().strip()}"

        finally:
            try:
                writer.write(b"QUIT\r\n")
                await writer.drain()
                await asyncio.wait_for(reader.readline(), timeout=5)
            except Exception:
                pass
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
