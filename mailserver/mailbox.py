import asyncio
import os
import sqlite3
import time
import threading
import logging

from mailserver import config
from mailserver.utils import ensure_dirs, format_rfc2822_date

logger = logging.getLogger("mailserver.mailbox")

_db_lock = threading.Lock()


class MailboxStore:
    def __init__(self):
        ensure_dirs()
        self._init_db()

    def _get_db(self):
        conn = sqlite3.connect(config.DB_PATH)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        return conn

    def _init_db(self):
        conn = self._get_db()
        try:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS folders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user TEXT NOT NULL,
                    name TEXT NOT NULL,
                    uid_validity INTEGER NOT NULL DEFAULT 1,
                    uid_next INTEGER NOT NULL DEFAULT 1,
                    subscribed INTEGER NOT NULL DEFAULT 1,
                    UNIQUE(user, name)
                );

                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user TEXT NOT NULL,
                    folder TEXT NOT NULL DEFAULT 'INBOX',
                    message_id TEXT NOT NULL,
                    uid INTEGER NOT NULL,
                    flags TEXT NOT NULL DEFAULT '',
                    internal_date TEXT NOT NULL,
                    size INTEGER NOT NULL DEFAULT 0,
                    filepath TEXT NOT NULL,
                    UNIQUE(user, folder, uid)
                );

                CREATE INDEX IF NOT EXISTS idx_messages_user_folder
                    ON messages(user, folder);
                CREATE INDEX IF NOT EXISTS idx_messages_user_folder_uid
                    ON messages(user, folder, uid);
            """)
            conn.commit()
        finally:
            conn.close()

    def _ensure_user_dirs(self, user: str):
        user_dir = os.path.join(config.MAILBOX_DIR, user)
        for subdir in ["new", "cur", "tmp"]:
            os.makedirs(os.path.join(user_dir, subdir), exist_ok=True)

    def _ensure_folder(self, conn, user: str, folder: str):
        row = conn.execute(
            "SELECT uid_next FROM folders WHERE user=? AND name=?",
            (user, folder)
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO folders (user, name, uid_validity, uid_next, subscribed) "
                "VALUES (?, ?, ?, 1, 1)",
                (user, folder, int(time.time()))
            )
            conn.commit()

    def deliver_message(self, user: str, raw_data: bytes,
                        folder: str = "INBOX") -> int:
        if user.lower() not in config.USERS:
            logger.warning("Delivery rejected: unknown user %s", user)
            return -1

        self._ensure_user_dirs(user)
        ts = time.time()
        filename = f"{int(ts)}.{os.urandom(4).hex()}.mailserver"

        user_dir = os.path.join(config.MAILBOX_DIR, user)
        tmp_path = os.path.join(user_dir, "tmp", filename)
        new_path = os.path.join(user_dir, "new", filename)

        with open(tmp_path, "wb") as f:
            f.write(raw_data)

        try:
            os.rename(tmp_path, new_path)
        except OSError:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
            raise

        with _db_lock:
            conn = self._get_db()
            try:
                self._ensure_folder(conn, user, folder)
                row = conn.execute(
                    "SELECT uid_next FROM folders WHERE user=? AND name=?",
                    (user, folder)
                ).fetchone()
                uid = row["uid_next"]
                conn.execute(
                    "UPDATE folders SET uid_next = uid_next + 1 WHERE user=? AND name=?",
                    (user, folder)
                )
                conn.execute(
                    "INSERT INTO messages (user, folder, message_id, uid, flags, "
                    "internal_date, size, filepath) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (user, folder, filename, uid, "",
                     format_rfc2822_date(ts), len(raw_data), new_path)
                )
                conn.commit()
                return uid
            finally:
                conn.close()

    def list_messages(self, user: str, folder: str = "INBOX") -> list[dict]:
        with _db_lock:
            conn = self._get_db()
            try:
                rows = conn.execute(
                    "SELECT id, message_id, uid, flags, internal_date, size, filepath "
                    "FROM messages WHERE user=? AND folder=? ORDER BY uid",
                    (user, folder)
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def get_message(self, user: str, uid: int,
                    folder: str = "INBOX") -> dict | None:
        with _db_lock:
            conn = self._get_db()
            try:
                row = conn.execute(
                    "SELECT id, message_id, uid, flags, internal_date, size, filepath "
                    "FROM messages WHERE user=? AND folder=? AND uid=?",
                    (user, folder, uid)
                ).fetchone()
                return dict(row) if row else None
            finally:
                conn.close()

    def get_message_by_seq(self, user: str, seq: int,
                           folder: str = "INBOX") -> dict | None:
        messages = self.list_messages(user, folder)
        if 1 <= seq <= len(messages):
            return messages[seq - 1]
        return None

    def get_message_raw(self, filepath: str) -> bytes | None:
        if not os.path.exists(filepath):
            return None
        with open(filepath, "rb") as f:
            return f.read()

    def delete_message(self, user: str, uid: int,
                       folder: str = "INBOX") -> bool:
        with _db_lock:
            conn = self._get_db()
            try:
                row = conn.execute(
                    "SELECT filepath FROM messages WHERE user=? AND folder=? AND uid=?",
                    (user, folder, uid)
                ).fetchone()
                if row is None:
                    return False
                filepath = row["filepath"]
                conn.execute(
                    "DELETE FROM messages WHERE user=? AND folder=? AND uid=?",
                    (user, folder, uid)
                )
                conn.commit()
                if filepath and os.path.exists(filepath):
                    os.remove(filepath)
                return True
            finally:
                conn.close()

    def set_flags(self, user: str, uid: int, flags: list[str],
                  folder: str = "INBOX", mode: str = "set") -> bool:
        with _db_lock:
            conn = self._get_db()
            try:
                row = conn.execute(
                    "SELECT flags FROM messages WHERE user=? AND folder=? AND uid=?",
                    (user, folder, uid)
                ).fetchone()
                if row is None:
                    return False
                current = set(row["flags"].split()) if row["flags"] else set()
                new_flags = set(flags)
                if mode == "set":
                    current = new_flags
                elif mode == "add":
                    current |= new_flags
                elif mode == "remove":
                    current -= new_flags
                flag_str = " ".join(sorted(current))
                conn.execute(
                    "UPDATE messages SET flags=? WHERE user=? AND folder=? AND uid=?",
                    (flag_str, user, folder, uid)
                )
                conn.commit()
                return True
            finally:
                conn.close()

    def get_flags(self, user: str, uid: int,
                  folder: str = "INBOX") -> list[str]:
        with _db_lock:
            conn = self._get_db()
            try:
                row = conn.execute(
                    "SELECT flags FROM messages WHERE user=? AND folder=? AND uid=?",
                    (user, folder, uid)
                ).fetchone()
                if row is None:
                    return []
                return row["flags"].split() if row["flags"] else []
            finally:
                conn.close()

    def list_folders(self, user: str) -> list[dict]:
        with _db_lock:
            conn = self._get_db()
            try:
                rows = conn.execute(
                    "SELECT name, uid_validity, uid_next, subscribed FROM folders "
                    "WHERE user=? ORDER BY name",
                    (user,)
                ).fetchall()
                result = []
                for r in rows:
                    msg_count = conn.execute(
                        "SELECT COUNT(*) as cnt FROM messages WHERE user=? AND folder=?",
                        (user, r["name"])
                    ).fetchone()["cnt"]
                    unseen_count = conn.execute(
                        "SELECT COUNT(*) as cnt FROM messages WHERE user=? AND folder=? "
                        "AND (flags NOT LIKE '%Seen%' OR flags = '')",
                        (user, r["name"])
                    ).fetchone()["cnt"]
                    result.append({
                        "name": r["name"],
                        "uid_validity": r["uid_validity"],
                        "uid_next": r["uid_next"],
                        "subscribed": bool(r["subscribed"]),
                        "messages": msg_count,
                        "unseen": unseen_count,
                    })
                return result
            finally:
                conn.close()

    def create_folder(self, user: str, folder: str) -> bool:
        with _db_lock:
            conn = self._get_db()
            try:
                self._ensure_folder(conn, user, folder)
                return True
            except Exception:
                return False
            finally:
                conn.close()

    def delete_folder(self, user: str, folder: str) -> bool:
        if folder.upper() == "INBOX":
            return False
        with _db_lock:
            conn = self._get_db()
            try:
                rows = conn.execute(
                    "SELECT filepath FROM messages WHERE user=? AND folder=?",
                    (user, folder)
                ).fetchall()
                for r in rows:
                    if r["filepath"] and os.path.exists(r["filepath"]):
                        os.remove(r["filepath"])
                conn.execute(
                    "DELETE FROM messages WHERE user=? AND folder=?",
                    (user, folder)
                )
                conn.execute(
                    "DELETE FROM folders WHERE user=? AND name=?",
                    (user, folder)
                )
                conn.commit()
                return True
            finally:
                conn.close()

    def rename_folder(self, user: str, old_name: str, new_name: str) -> bool:
        if old_name.upper() == "INBOX":
            return False
        with _db_lock:
            conn = self._get_db()
            try:
                conn.execute(
                    "UPDATE folders SET name=? WHERE user=? AND name=?",
                    (new_name, user, old_name)
                )
                conn.execute(
                    "UPDATE messages SET folder=? WHERE user=? AND folder=?",
                    (new_name, user, old_name)
                )
                conn.commit()
                return True
            finally:
                conn.close()

    def copy_message(self, user: str, uid: int,
                     dest_folder: str, src_folder: str = "INBOX") -> bool:
        msg = self.get_message(user, uid, src_folder)
        if msg is None:
            return False
        raw = self.get_message_raw(msg["filepath"])
        if raw is None:
            return False
        self.deliver_message(user, raw, dest_folder)
        return True

    def get_folder_info(self, user: str, folder: str) -> dict | None:
        with _db_lock:
            conn = self._get_db()
            try:
                row = conn.execute(
                    "SELECT name, uid_validity, uid_next, subscribed FROM folders "
                    "WHERE user=? AND name=?",
                    (user, folder)
                ).fetchone()
                if row is None:
                    return None
                msg_count = conn.execute(
                    "SELECT COUNT(*) as cnt FROM messages WHERE user=? AND folder=?",
                    (user, folder)
                ).fetchone()["cnt"]
                unseen = conn.execute(
                    "SELECT COUNT(*) as cnt FROM messages WHERE user=? AND folder=? "
                    "AND (flags NOT LIKE '%Seen%' OR flags = '')",
                    (user, folder)
                ).fetchone()["cnt"]
                recent = conn.execute(
                    "SELECT COUNT(*) as cnt FROM messages WHERE user=? AND folder=? "
                    "AND flags NOT LIKE '%Recent%'",
                    (user, folder)
                ).fetchone()["cnt"]
                first_unseen = conn.execute(
                    "SELECT MIN(uid) as uid FROM messages WHERE user=? AND folder=? "
                    "AND (flags NOT LIKE '%Seen%' OR flags = '')",
                    (user, folder)
                ).fetchone()["uid"]
                return {
                    "name": row["name"],
                    "uid_validity": row["uid_validity"],
                    "uid_next": row["uid_next"],
                    "messages": msg_count,
                    "unseen": unseen,
                    "recent": recent,
                    "first_unseen": first_unseen,
                }
            finally:
                conn.close()

    def authenticate(self, user: str, password: str) -> bool:
        return config.USERS.get(user.lower()) == password
