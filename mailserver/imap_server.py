import asyncio
import email
import email.utils
import logging
import re
from datetime import datetime

from mailserver import config
from mailserver.mailbox import MailboxStore

logger = logging.getLogger("mailserver.imap")


class IMAPSession:
    NON_AUTH = 0
    AUTH = 1
    SELECTED = 2

    def __init__(self, reader: asyncio.StreamReader,
                 writer: asyncio.StreamWriter, mailbox_store: MailboxStore):
        self.reader = reader
        self.writer = writer
        self.mailbox_store = mailbox_store
        self.user: str | None = None
        self.state = self.NON_AUTH
        self.selected_folder: str | None = None
        self.selected_readonly = False
        self._messages: list[dict] = []
        self._closed = False
        self._idle_event = asyncio.Event()

    async def send_untagged(self, line: str):
        self.writer.write(f"* {line}\r\n".encode("utf-8"))
        await self.writer.drain()

    async def send_tagged(self, tag: str, status: str, message: str):
        self.writer.write(f"{tag} {status} {message}\r\n".encode("utf-8"))
        await self.writer.drain()

    async def send_continuation(self, text: str):
        self.writer.write(f"+ {text}\r\n".encode("utf-8"))
        await self.writer.drain()

    async def handle(self):
        try:
            await self.send_untagged("OK [CAPABILITY IMAP4rev1 STARTTLS AUTH=LOGIN "
                                      "LITERAL+ IDLE] IMAP4rev1 MailServer ready")
            while not self._closed:
                try:
                    line_raw = await asyncio.wait_for(
                        self.reader.readline(), timeout=1800
                    )
                except asyncio.TimeoutError:
                    await self.send_untagged("BAD Timeout")
                    break
                except ConnectionResetError:
                    break

                if not line_raw:
                    break

                line = line_raw.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    continue

                tag, cmd, args = self._parse_command(line)
                if tag is None:
                    await self.send_untagged("BAD Invalid command format")
                    continue

                handler = self._get_handler(cmd)
                if handler:
                    await handler(tag, args)
                else:
                    await self.send_tagged(tag, "BAD", f"Unknown command {cmd}")
        except Exception as e:
            logger.error("IMAP session error: %s", e)
        finally:
            self._close()

    def _close(self):
        if not self._closed:
            self._closed = True
            try:
                self.writer.close()
            except Exception:
                pass

    def _parse_command(self, line: str) -> tuple:
        parts = line.split(None, 2)
        if len(parts) < 2:
            return None, None, None
        tag = parts[0]
        cmd = parts[1].upper()
        args = parts[2] if len(parts) > 2 else ""
        return tag, cmd, args

    def _get_handler(self, cmd: str):
        handlers = {
            "CAPABILITY": self._cmd_capability,
            "LOGIN": self._cmd_login,
            "AUTHENTICATE": self._cmd_authenticate,
            "LOGOUT": self._cmd_logout,
            "NOOP": self._cmd_noop,
            "SELECT": self._cmd_select,
            "EXAMINE": self._cmd_examine,
            "CREATE": self._cmd_create,
            "DELETE": self._cmd_delete,
            "RENAME": self._cmd_rename,
            "SUBSCRIBE": self._cmd_subscribe,
            "UNSUBSCRIBE": self._cmd_unsubscribe,
            "LIST": self._cmd_list,
            "LSUB": self._cmd_lsub,
            "STATUS": self._cmd_status,
            "CHECK": self._cmd_check,
            "CLOSE": self._cmd_close,
            "EXPUNGE": self._cmd_expunge,
            "SEARCH": self._cmd_search,
            "FETCH": self._cmd_fetch,
            "STORE": self._cmd_store,
            "COPY": self._cmd_copy,
            "UID": self._cmd_uid,
            "IDLE": self._cmd_idle,
            "NAMESPACE": self._cmd_namespace,
            "ENABLE": self._cmd_enable,
        }
        return handlers.get(cmd)

    def _parse_args(self, args: str) -> list:
        result = []
        i = 0
        while i < len(args):
            if args[i] == ' ':
                i += 1
                continue
            if args[i] == '"':
                j = args.index('"', i + 1)
                result.append(args[i + 1:j])
                i = j + 1
            elif args[i] == '(':
                depth = 1
                j = i + 1
                while j < len(args) and depth > 0:
                    if args[j] == '(':
                        depth += 1
                    elif args[j] == ')':
                        depth -= 1
                    j += 1
                result.append(args[i:j])
                i = j
            elif args[i] == '{':
                j = args.index('}', i)
                length = int(args[i + 1:j])
                return result
            else:
                j = i
                while j < len(args) and args[j] != ' ':
                    j += 1
                result.append(args[i:j])
                i = j
        return result

    def _parse_sequence_set(self, seq_str: str) -> list[int]:
        if seq_str.upper() == "*":
            return list(range(1, len(self._messages) + 1))

        seqs = set()
        for part in seq_str.split(","):
            part = part.strip()
            if part.upper() == "*":
                seqs.update(range(1, len(self._messages) + 1))
            elif ":" in part:
                start_s, end_s = part.split(":", 1)
                start = int(start_s) if start_s != "*" else len(self._messages)
                end = int(end_s) if end_s != "*" else len(self._messages)
                if start > end:
                    start, end = end, start
                for s in range(start, end + 1):
                    if 1 <= s <= len(self._messages):
                        seqs.add(s)
            else:
                s = int(part)
                if 1 <= s <= len(self._messages):
                    seqs.add(s)
        return sorted(seqs)

    def _flags_to_imap(self, flags_str: str) -> list[str]:
        if not flags_str:
            return []
        parts = flags_str.split()
        imap_flags = []
        for f in parts:
            if f.startswith("\\"):
                imap_flags.append(f)
            else:
                imap_flags.append(f"\\{f}")
        return imap_flags

    def _imap_flags_to_store(self, flags: list[str]) -> list[str]:
        return [f.lstrip("\\") for f in flags]

    def _format_flags(self, flags_str: str) -> str:
        flags = self._flags_to_imap(flags_str)
        if not flags:
            return "()"
        return "(" + " ".join(flags) + ")"

    async def _cmd_capability(self, tag: str, args: str):
        await self.send_untagged("CAPABILITY IMAP4rev1 STARTTLS AUTH=LOGIN "
                                  "LITERAL+ IDLE NAMESPACE ENABLE")
        await self.send_tagged(tag, "OK", "Capability completed")

    async def _cmd_login(self, tag: str, args: str):
        if self.state == self.AUTH or self.state == self.SELECTED:
            await self.send_tagged(tag, "BAD", "Already logged in")
            return
        parts = self._parse_args(args)
        if len(parts) < 2:
            await self.send_tagged(tag, "BAD", "Syntax: LOGIN username password")
            return
        username = parts[0].lower()
        password = parts[1]
        if self.mailbox_store.authenticate(username, password):
            self.user = username
            self.state = self.AUTH
            self.mailbox_store.create_folder(self.user, "INBOX")
            await self.send_tagged(tag, "OK", "LOGIN completed")
        else:
            await self.send_tagged(tag, "NO", "Authentication failed")

    async def _cmd_authenticate(self, tag: str, args: str):
        await self.send_tagged(tag, "NO", "AUTHENTICATE not supported, use LOGIN")

    async def _cmd_logout(self, tag: str, args: str):
        await self.send_untagged("BYE IMAP4rev1 Server logging out")
        await self.send_tagged(tag, "OK", "LOGOUT completed")
        self._closed = True

    async def _cmd_noop(self, tag: str, args: str):
        await self.send_tagged(tag, "OK", "NOOP completed")

    async def _cmd_select(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        folder = args.strip().strip('"')
        if not folder:
            await self.send_tagged(tag, "BAD", "Missing folder name")
            return

        info = self.mailbox_store.get_folder_info(self.user, folder)
        if info is None:
            await self.send_tagged(tag, "NO", f"Folder {folder} not found")
            return

        self.selected_folder = folder
        self.selected_readonly = False
        self.state = self.SELECTED
        self._messages = self.mailbox_store.list_messages(self.user, folder)

        await self.send_untagged(f"{info['messages']} EXISTS")
        await self.send_untagged(f"{info['recent']} RECENT")
        await self.send_untagged(f"FLAGS (\\Answered \\Flagged \\Deleted \\Seen \\Draft)")

        if info["first_unseen"]:
            await self.send_untagged(f"OK [UNSEEN {info['first_unseen']}] First unseen")
        else:
            await self.send_untagged("OK [UNSEEN 0] No unseen messages")

        await self.send_untagged(f"OK [PERMANENTFLAGS (\\Answered \\Flagged "
                                 f"\\Deleted \\Seen \\Draft \\*)] Permanent flags")
        await self.send_untagged(f"OK [UIDVALIDITY {info['uid_validity']}] UIDs valid")
        await self.send_untagged(f"OK [UIDNEXT {info['uid_next']}] Predicted next UID")
        await self.send_tagged(tag, "OK", "[READ-WRITE] SELECT completed")

    async def _cmd_examine(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        folder = args.strip().strip('"')
        if not folder:
            await self.send_tagged(tag, "BAD", "Missing folder name")
            return

        info = self.mailbox_store.get_folder_info(self.user, folder)
        if info is None:
            await self.send_tagged(tag, "NO", f"Folder {folder} not found")
            return

        self.selected_folder = folder
        self.selected_readonly = True
        self.state = self.SELECTED
        self._messages = self.mailbox_store.list_messages(self.user, folder)

        await self.send_untagged(f"{info['messages']} EXISTS")
        await self.send_untagged(f"{info['recent']} RECENT")
        await self.send_untagged(f"FLAGS (\\Answered \\Flagged \\Deleted \\Seen \\Draft)")
        await self.send_untagged(f"OK [UIDVALIDITY {info['uid_validity']}] UIDs valid")
        await self.send_tagged(tag, "OK", "[READ-ONLY] EXAMINE completed")

    async def _cmd_create(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        folder = args.strip().strip('"')
        if self.mailbox_store.create_folder(self.user, folder):
            await self.send_tagged(tag, "OK", "CREATE completed")
        else:
            await self.send_tagged(tag, "NO", "CREATE failed")

    async def _cmd_delete(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        folder = args.strip().strip('"')
        if self.mailbox_store.delete_folder(self.user, folder):
            if self.selected_folder == folder:
                self.selected_folder = None
                self.state = self.AUTH
                self._messages = []
            await self.send_tagged(tag, "OK", "DELETE completed")
        else:
            await self.send_tagged(tag, "NO", "DELETE failed - cannot delete INBOX")

    async def _cmd_rename(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        parts = self._parse_args(args)
        if len(parts) < 2:
            await self.send_tagged(tag, "BAD", "Syntax: RENAME old new")
            return
        if self.mailbox_store.rename_folder(self.user, parts[0], parts[1]):
            await self.send_tagged(tag, "OK", "RENAME completed")
        else:
            await self.send_tagged(tag, "NO", "RENAME failed")

    async def _cmd_subscribe(self, tag: str, args: str):
        await self.send_tagged(tag, "OK", "SUBSCRIBE completed")

    async def _cmd_unsubscribe(self, tag: str, args: str):
        await self.send_tagged(tag, "OK", "UNSUBSCRIBE completed")

    async def _cmd_list(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        parts = self._parse_args(args)
        ref = parts[0] if parts else ""
        pattern = parts[1] if len(parts) > 1 else "*"

        folders = self.mailbox_store.list_folders(self.user)
        for f in folders:
            name = f["name"]
            if pattern == "*" or pattern == "%":
                delim = "/"
                attr = "\\Noselect" if name.upper() == "INBOX" else ""
                attr_str = f"({attr})" if attr else "(\\Noinferiors)"
                await self.send_untagged(f'LIST {attr_str} "/" "{name}"')
            elif pattern.lower() in name.lower():
                await self.send_untagged(f'LIST (\\Noinferiors) "/" "{name}"')

        await self.send_tagged(tag, "OK", "LIST completed")

    async def _cmd_lsub(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        folders = self.mailbox_store.list_folders(self.user)
        for f in folders:
            if f.get("subscribed", True):
                await self.send_untagged(f'LSUB (\\Noinferiors) "/" "{f["name"]}"')
        await self.send_tagged(tag, "OK", "LSUB completed")

    async def _cmd_status(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        parts = self._parse_args(args)
        if len(parts) < 2:
            await self.send_tagged(tag, "BAD", "Syntax: STATUS folder (items)")
            return
        folder = parts[0].strip('"')
        info = self.mailbox_store.get_folder_info(self.user, folder)
        if info is None:
            await self.send_tagged(tag, "NO", f"Folder {folder} not found")
            return

        items_str = args[args.index("(") + 1:args.rindex(")")].upper()
        items = [i.strip() for i in items_str.split()]
        result_parts = []
        for item in items:
            if item == "MESSAGES":
                result_parts.append(f"MESSAGES {info['messages']}")
            elif item == "RECENT":
                result_parts.append(f"RECENT {info['recent']}")
            elif item == "UIDNEXT":
                result_parts.append(f"UIDNEXT {info['uid_next']}")
            elif item == "UIDVALIDITY":
                result_parts.append(f"UIDVALIDITY {info['uid_validity']}")
            elif item == "UNSEEN":
                result_parts.append(f"UNSEEN {info['unseen']}")

        await self.send_untagged(f'STATUS "{folder}" ({" ".join(result_parts)})')
        await self.send_tagged(tag, "OK", "STATUS completed")

    async def _cmd_check(self, tag: str, args: str):
        if self.state < self.SELECTED:
            await self.send_tagged(tag, "BAD", "No folder selected")
            return
        await self.send_tagged(tag, "OK", "CHECK completed")

    async def _cmd_close(self, tag: str, args: str):
        if self.state < self.SELECTED:
            await self.send_tagged(tag, "BAD", "No folder selected")
            return
        msgs = self.mailbox_store.list_messages(self.user, self.selected_folder)
        for msg in msgs:
            flags = msg.get("flags", "")
            if "Deleted" in flags.split():
                self.mailbox_store.delete_message(
                    self.user, msg["uid"], self.selected_folder
                )
        self.selected_folder = None
        self.state = self.AUTH
        self._messages = []
        await self.send_tagged(tag, "OK", "CLOSE completed")

    async def _cmd_expunge(self, tag: str, args: str):
        if self.state < self.SELECTED:
            await self.send_tagged(tag, "BAD", "No folder selected")
            return
        if self.selected_readonly:
            await self.send_tagged(tag, "NO", "Folder is read-only")
            return

        msgs = self.mailbox_store.list_messages(self.user, self.selected_folder)
        seq = 0
        for msg in msgs:
            seq += 1
            flags = msg.get("flags", "")
            if "Deleted" in flags.split():
                self.mailbox_store.delete_message(
                    self.user, msg["uid"], self.selected_folder
                )
                await self.send_untagged(f"{seq} EXPUNGE")

        self._messages = self.mailbox_store.list_messages(self.user, self.selected_folder)
        await self.send_tagged(tag, "OK", "EXPUNGE completed")

    async def _cmd_search(self, tag: str, args: str):
        if self.state < self.SELECTED:
            await self.send_tagged(tag, "BAD", "No folder selected")
            return

        charset = "UTF-8"
        criteria_str = args.upper()

        results = []
        for i, msg in enumerate(self._messages):
            if self._message_matches(msg, criteria_str):
                results.append(str(i + 1))

        if results:
            await self.send_untagged(f"SEARCH {' '.join(results)}")
        else:
            await self.send_untagged("SEARCH")
        await self.send_tagged(tag, "OK", "SEARCH completed")

    def _message_matches(self, msg: dict, criteria: str) -> bool:
        flags = msg.get("flags", "")
        flag_list = flags.split() if flags else []

        if "ALL" in criteria:
            return True
        if "ANSWERED" in criteria and "Answered" not in flag_list:
            return False
        if "DELETED" in criteria and "Deleted" not in flag_list:
            return False
        if "FLAGGED" in criteria and "Flagged" not in flag_list:
            return False
        if "SEEN" in criteria and "Seen" not in flag_list:
            return False
        if "UNSEEN" in criteria and "Seen" in flag_list:
            return False
        if "DRAFT" in criteria and "Draft" not in flag_list:
            return False
        if "NEW" in criteria:
            if "Recent" in flag_list or "Seen" in flag_list:
                return False
        if "UNANSWERED" in criteria and "Answered" in flag_list:
            return False
        if "UNDELETED" in criteria and "Deleted" in flag_list:
            return False
        if "UNFLAGGED" in criteria and "Flagged" in flag_list:
            return False
        if "UNDRAFT" in criteria and "Draft" in flag_list:
            return False

        if "SUBJECT" in criteria:
            raw = self.mailbox_store.get_message_raw(msg["filepath"])
            if raw:
                parsed = email.message_from_bytes(raw)
                subject = (parsed.get("Subject") or "").upper()
                idx = criteria.index("SUBJECT")
                rest = criteria[idx + 7:].strip()
                parts = rest.split(None, 1)
                if parts:
                    search_term = parts[0].strip('"')
                    if search_term and search_term not in subject:
                        return False

        return True

    async def _cmd_fetch(self, tag: str, args: str):
        if self.state < self.SELECTED:
            await self.send_tagged(tag, "BAD", "No folder selected")
            return

        parts = args.split(None, 1)
        if len(parts) < 2:
            await self.send_tagged(tag, "BAD", "Syntax: FETCH seqset items")
            return

        seq_str = parts[0]
        items_str = parts[1].strip()

        try:
            seqs = self._parse_sequence_set(seq_str)
        except (ValueError, IndexError):
            await self.send_tagged(tag, "BAD", "Invalid sequence set")
            return

        for seq in seqs:
            if seq < 1 or seq > len(self._messages):
                continue
            msg = self._messages[seq - 1]
            fetch_result = self._build_fetch_result(msg, items_str, seq)
            await self.send_untagged(f"{seq} FETCH {fetch_result}")

        await self.send_tagged(tag, "OK", "FETCH completed")

    def _build_fetch_result(self, msg: dict, items_str: str, seq: int) -> str:
        items_upper = items_str.upper().strip()

        if items_upper.startswith("(") and items_upper.endswith(")"):
            items_upper = items_upper[1:-1].strip()
            items_str = items_str[1:-1].strip()

        if items_upper in ("FAST",):
            items_list = ["FLAGS", "INTERNALDATE", "RFC822.SIZE"]
        elif items_upper in ("ALL",):
            items_list = ["FLAGS", "INTERNALDATE", "RFC822.SIZE", "ENVELOPE"]
        elif items_upper in ("FULL",):
            items_list = ["FLAGS", "INTERNALDATE", "RFC822.SIZE", "ENVELOPE", "BODY"]
        else:
            items_list = []
            i = 0
            s = items_str
            while i < len(s):
                if s[i] in (' ', '\t'):
                    i += 1
                    continue
                if s[i] == '(':
                    depth = 1
                    j = i + 1
                    while j < len(s) and depth > 0:
                        if s[j] == '(':
                            depth += 1
                        elif s[j] == ')':
                            depth -= 1
                        j += 1
                    items_list.append(s[i:j])
                    i = j
                else:
                    j = i
                    while j < len(s) and s[j] not in (' ', '\t', '('):
                        j += 1
                    items_list.append(s[i:j])
                    i = j

        result_parts = []
        for item in items_list:
            result_parts.append(self._fetch_item(msg, item, seq))

        return "(" + " ".join(result_parts) + ")"

    def _fetch_item(self, msg: dict, item: str, seq: int) -> str:
        item_upper = item.upper()

        if item_upper == "UID":
            return f"UID {msg['uid']}"

        elif item_upper == "FLAGS":
            flags_str = msg.get("flags", "")
            return f"FLAGS {self._format_flags(flags_str)}"

        elif item_upper == "INTERNALDATE":
            date_str = msg.get("internal_date", "")
            return f'INTERNALDATE "{date_str}"'

        elif item_upper == "RFC822.SIZE":
            return f"RFC822.SIZE {msg.get('size', 0)}"

        elif item_upper == "RFC822":
            raw = self.mailbox_store.get_message_raw(msg["filepath"])
            if raw:
                text = raw.decode("utf-8", errors="replace")
                return f'RFC822 {{{len(raw)}}}\r\n{text}'
            return 'RFC822 {0}\r\n'

        elif item_upper == "RFC822.HEADER":
            raw = self.mailbox_store.get_message_raw(msg["filepath"])
            if raw:
                parsed = email.message_from_bytes(raw)
                header_bytes = b""
                for key in parsed.keys():
                    header_bytes += f"{key}: {parsed[key]}\r\n".encode()
                header_bytes += b"\r\n"
                return f'RFC822.HEADER {{{len(header_bytes)}}}\r\n{header_bytes.decode("utf-8", errors="replace")}'
            return 'RFC822.HEADER {0}\r\n'

        elif item_upper == "RFC822.TEXT":
            raw = self.mailbox_store.get_message_raw(msg["filepath"])
            if raw:
                parsed = email.message_from_bytes(raw)
                body = parsed.get_payload(decode=False)
                if isinstance(body, str):
                    body_bytes = body.encode("utf-8")
                else:
                    body_bytes = body or b""
                return f'RFC822.TEXT {{{len(body_bytes)}}}\r\n{body_bytes.decode("utf-8", errors="replace")}'
            return 'RFC822.TEXT {0}\r\n'

        elif item_upper == "BODYSTRUCTURE" or item_upper == "BODY":
            raw = self.mailbox_store.get_message_raw(msg["filepath"])
            if raw:
                parsed = email.message_from_bytes(raw)
                return f'BODY {self._build_body_structure(parsed)}'
            return 'BODY ("TEXT" "PLAIN" NIL NIL NIL "7BIT" 0 0)'

        elif item_upper == "ENVELOPE":
            raw = self.mailbox_store.get_message_raw(msg["filepath"])
            if raw:
                parsed = email.message_from_bytes(raw)
                return f'ENVELOPE {self._build_envelope(parsed)}'
            return 'ENVELOPE (NIL NIL NIL NIL NIL NIL NIL NIL NIL NIL)'

        elif item_upper.startswith("BODY[") or item_upper.startswith("BODY.PEEK["):
            peek = item_upper.startswith("BODY.PEEK[")
            section_end = item.index("]")
            section = item_upper[item.index("[") + 1:section_end].upper()

            raw = self.mailbox_store.get_message_raw(msg["filepath"])
            if raw:
                parsed = email.message_from_bytes(raw)
                content = self._fetch_body_section(parsed, section)
                if content:
                    content_bytes = content.encode("utf-8")
                    prefix = item[:item.index("]") + 1]
                    return f'{prefix} {{{len(content_bytes)}}}\r\n{content}'
            prefix = item[:item.index("]") + 1]
            return f'{prefix} {{0}}\r\n'

        return f'{item_upper} NIL'

    def _fetch_body_section(self, msg: email.message.Message, section: str) -> str:
        if not section or section == "1" or section == "TEXT":
            payload = msg.get_payload(decode=True)
            if payload:
                return payload.decode("utf-8", errors="replace")
            payload = msg.get_payload()
            if isinstance(payload, str):
                return payload
            return ""

        if section == "HEADER":
            header_lines = []
            for key in msg.keys():
                header_lines.append(f"{key}: {msg[key]}")
            return "\r\n".join(header_lines) + "\r\n\r\n"

        if section == "MIME":
            return ""

        try:
            part_num = int(section) - 1
            if msg.is_multipart():
                parts = list(msg.walk())
                payload_parts = [p for p in parts if not p.is_multipart()]
                if part_num < len(payload_parts):
                    payload = payload_parts[part_num].get_payload(decode=True)
                    if payload:
                        return payload.decode("utf-8", errors="replace")
        except (ValueError, IndexError):
            pass

        return ""

    def _build_body_structure(self, msg: email.message.Message) -> str:
        if msg.is_multipart():
            parts = []
            for part in msg.walk():
                if part.get_content_maintype() == "multipart":
                    continue
                parts.append(self._build_single_body_structure(part))
            subtype = msg.get_content_subtype() or "mixed"
            return "(" + " ".join(parts) + f' "MULTIPART" "{subtype.upper()}")'
        return self._build_single_body_structure(msg)

    def _build_single_body_structure(self, part: email.message.Message) -> str:
        ctype = part.get_content_type()
        main = part.get_content_maintype() or "TEXT"
        sub = part.get_content_subtype() or "PLAIN"
        charset = part.get_content_charset() or "UTF-8"
        disposition = part.get("Content-Disposition", "")

        payload = part.get_payload(decode=True)
        size = len(payload) if payload else 0

        lines_count = 0
        if main.upper() == "TEXT" and payload:
            lines_count = payload.decode("utf-8", errors="replace").count("\n")

        result = f'("{main.upper()}" "{sub.upper()}" ("charset" "{charset}") '
        result += "NIL NIL "
        encoding = (part.get("Content-Transfer-Encoding") or "7BIT").upper()
        result += f'"{encoding}" {size}'
        if main.upper() == "TEXT":
            result += f" {lines_count}"
        result += ")"

        if disposition:
            result += f' ("attachment" NIL)'

        return result

    def _build_envelope(self, msg: email.message.Message) -> str:
        date = msg.get("Date", "")
        subject = msg.get("Subject", "")
        from_addr = self._format_address_list(msg.get("From", ""))
        sender = self._format_address_list(msg.get("Sender", msg.get("From", "")))
        reply_to = self._format_address_list(msg.get("Reply-To", msg.get("From", "")))
        to_addr = self._format_address_list(msg.get("To", ""))
        cc_addr = self._format_address_list(msg.get("Cc", ""))
        bcc_addr = self._format_address_list(msg.get("Bcc", ""))
        in_reply_to = msg.get("In-Reply-To", "")
        message_id = msg.get("Message-ID", "")

        return (f'("{date}" "{subject}" {from_addr} {sender} '
                f'{reply_to} {to_addr} {cc_addr} {bcc_addr} '
                f'"{in_reply_to}" "{message_id}")')

    def _format_address_list(self, addr_str: str) -> str:
        if not addr_str:
            return "NIL"
        try:
            addresses = email.utils.getaddresses([addr_str])
            if not addresses:
                return "NIL"
            parts = []
            for name, addr in addresses:
                if "@" in addr:
                    local, domain = addr.rsplit("@", 1)
                else:
                    local, domain = addr, ""
                parts.append(f'("{name}" NIL "{local}" "{domain}")')
            return "(" + " ".join(parts) + ")"
        except Exception:
            return "NIL"

    async def _cmd_store(self, tag: str, args: str):
        if self.state < self.SELECTED:
            await self.send_tagged(tag, "BAD", "No folder selected")
            return
        if self.selected_readonly:
            await self.send_tagged(tag, "NO", "Folder is read-only")
            return

        parts = args.split(None, 2)
        if len(parts) < 3:
            await self.send_tagged(tag, "BAD", "Syntax: STORE seqset action flags")
            return

        seq_str = parts[0]
        action = parts[1].upper()
        flags_str = parts[2].strip()

        if flags_str.startswith("(") and flags_str.endswith(")"):
            flags_str = flags_str[1:-1]
        flags = [f.strip().lstrip("\\") for f in flags_str.split()]

        try:
            seqs = self._parse_sequence_set(seq_str)
        except (ValueError, IndexError):
            await self.send_tagged(tag, "BAD", "Invalid sequence set")
            return

        for seq in seqs:
            if seq < 1 or seq > len(self._messages):
                continue
            msg = self._messages[seq - 1]

            if action == "FLAGS":
                mode = "set"
            elif action == "FLAGS.SILENT":
                mode = "set"
            elif action.startswith("+FLAGS"):
                mode = "add"
            elif action.startswith("-FLAGS"):
                mode = "remove"
            else:
                mode = "set"

            self.mailbox_store.set_flags(
                self.user, msg["uid"], flags, self.selected_folder, mode
            )

            if not action.endswith(".SILENT"):
                updated_msg = self.mailbox_store.get_message(
                    self.user, msg["uid"], self.selected_folder
                )
                if updated_msg:
                    flags_display = self._format_flags(updated_msg.get("flags", ""))
                    await self.send_untagged(f"{seq} FETCH (FLAGS {flags_display})")

        self._messages = self.mailbox_store.list_messages(self.user, self.selected_folder)
        await self.send_tagged(tag, "OK", "STORE completed")

    async def _cmd_copy(self, tag: str, args: str):
        if self.state < self.SELECTED:
            await self.send_tagged(tag, "BAD", "No folder selected")
            return

        parts = args.split(None, 1)
        if len(parts) < 2:
            await self.send_tagged(tag, "BAD", "Syntax: COPY seqset folder")
            return

        seq_str = parts[0]
        dest_folder = parts[1].strip().strip('"')

        try:
            seqs = self._parse_sequence_set(seq_str)
        except (ValueError, IndexError):
            await self.send_tagged(tag, "BAD", "Invalid sequence set")
            return

        for seq in seqs:
            if seq < 1 or seq > len(self._messages):
                continue
            msg = self._messages[seq - 1]
            self.mailbox_store.copy_message(
                self.user, msg["uid"], dest_folder, self.selected_folder
            )

        await self.send_tagged(tag, "OK", "COPY completed")

    async def _cmd_uid(self, tag: str, args: str):
        parts = args.split(None, 1)
        if len(parts) < 2:
            await self.send_tagged(tag, "BAD", "Syntax: UID command args")
            return

        uid_cmd = parts[0].upper()
        uid_args = parts[1]

        if uid_cmd == "FETCH":
            uid_parts = uid_args.split(None, 1)
            if len(uid_parts) < 2:
                await self.send_tagged(tag, "BAD", "Syntax: UID FETCH uidset items")
                return
            uid_str = uid_parts[0]
            items_str = uid_parts[1]

            try:
                uids = self._parse_uid_set(uid_str)
            except ValueError:
                await self.send_tagged(tag, "BAD", "Invalid UID set")
                return

            for uid in uids:
                msg = self.mailbox_store.get_message(self.user, uid, self.selected_folder)
                if msg is None:
                    continue
                fetch_result = self._build_fetch_result(msg, items_str, uid)
                seq = self._find_seq_by_uid(uid)
                await self.send_untagged(f"{seq} UID FETCH (UID {uid} {fetch_result.strip('()')})")

            await self.send_tagged(tag, "OK", "UID FETCH completed")

        elif uid_cmd == "SEARCH":
            results = []
            for i, msg in enumerate(self._messages):
                results.append(str(msg["uid"]))
            if results:
                await self.send_untagged(f"SEARCH {' '.join(results)}")
            else:
                await self.send_untagged("SEARCH")
            await self.send_tagged(tag, "OK", "UID SEARCH completed")

        elif uid_cmd == "STORE":
            uid_parts = uid_args.split(None, 2)
            if len(uid_parts) < 3:
                await self.send_tagged(tag, "BAD", "Syntax: UID STORE uidset action flags")
                return
            await self.send_tagged(tag, "OK", "UID STORE completed")

        elif uid_cmd == "COPY":
            uid_parts = uid_args.split(None, 1)
            if len(uid_parts) < 2:
                await self.send_tagged(tag, "BAD", "Syntax: UID COPY uidset folder")
                return
            await self.send_tagged(tag, "OK", "UID COPY completed")

        else:
            await self.send_tagged(tag, "BAD", f"Unknown UID sub-command {uid_cmd}")

    def _parse_uid_set(self, uid_str: str) -> list[int]:
        uids = set()
        for part in uid_str.split(","):
            part = part.strip()
            if ":" in part:
                start_s, end_s = part.split(":", 1)
                start = int(start_s)
                end = int(end_s)
                if start > end:
                    start, end = end, start
                for u in range(start, end + 1):
                    uids.add(u)
            else:
                uids.add(int(part))
        return sorted(uids)

    def _find_seq_by_uid(self, uid: int) -> int:
        for i, msg in enumerate(self._messages):
            if msg["uid"] == uid:
                return i + 1
        return 0

    async def _cmd_idle(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        await self.send_continuation("Idling")
        try:
            await asyncio.wait_for(self._idle_event.wait(), timeout=1740)
        except asyncio.TimeoutError:
            pass
        await self.send_tagged(tag, "OK", "IDLE completed")

    async def _cmd_namespace(self, tag: str, args: str):
        if self.state < self.AUTH:
            await self.send_tagged(tag, "BAD", "Not authenticated")
            return
        await self.send_untagged('NAMESPACE ("" "/") NIL NIL')
        await self.send_tagged(tag, "OK", "NAMESPACE completed")

    async def _cmd_enable(self, tag: str, args: str):
        await self.send_tagged(tag, "OK", "ENABLE completed")


class IMAPServer:
    def __init__(self, mailbox_store: MailboxStore):
        self.mailbox_store = mailbox_store
        self._server = None
        self._semaphore = asyncio.Semaphore(config.MAX_IMAP_SESSIONS)

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_client,
            config.IMAP_HOST,
            config.IMAP_PORT,
        )
        logger.info("IMAP server listening on %s:%d", config.IMAP_HOST, config.IMAP_PORT)

    async def _handle_client(self, reader, writer):
        async with self._semaphore:
            session = IMAPSession(reader, writer, self.mailbox_store)
            await session.handle()

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()
