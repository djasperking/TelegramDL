# /saveall     — copy every file from a group/channel into this bot chat (oldest first).
# /stopall     — stop it. Progress is remembered per chat, so /saveall resumes.
# /retryfailed — try again every file that failed before.
#
# Unprotected chats are copied server-side by Telegram (instant).
# Protected chats must be downloaded and re-uploaded; several downloads run ahead of the upload.
import asyncio
import json
import logging
import math
import mimetypes
import os
import time
import re
import shutil
import sys
from datetime import datetime, timedelta
from pathlib import Path

from ftmgram import filters, raw
from ftmgram.errors import FloodWait
from ftmgram.handlers import CallbackQueryHandler
from ftmgram.types import (
    BotCommand, CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message, ReplyKeyboardMarkup,
)

from bot import bot
from config import ADMINS

logger = logging.getLogger(__name__)


# --- Upload timeouts -------------------------------------------------------------------------
# The library uploads big files as 512 KB pieces, 8 at once, and gives each piece only 15 s.
# On a busy connection 8 queued pieces take longer than that, so pieces time out and get
# re-sent, which makes the connection busier still ("Failed to invoke upload.SaveBigFilePart
# after 10 retries"). Give upload pieces more time so slow-but-working uploads finish.
from ftmgram.session import Session  # noqa: E402

UPLOAD_TIMEOUT = int(os.environ.get("SAVEALL_UPLOAD_TIMEOUT", "60"))  # seconds per piece
UPLOAD_RETRIES = 5
_UPLOAD_QUERIES = (raw.functions.upload.SaveBigFilePart, raw.functions.upload.SaveFilePart)

if not getattr(Session.invoke, "_saveall_patched", False):
    _original_invoke = Session.invoke

    async def _invoke(self, query, *args, **kwargs):
        if isinstance(query, _UPLOAD_QUERIES) and not args:
            kwargs["timeout"] = max(kwargs.get("timeout") or 0, UPLOAD_TIMEOUT)
            kwargs.setdefault("retries", UPLOAD_RETRIES)
        return await _original_invoke(self, query, *args, **kwargs)

    _invoke._saveall_patched = True
    Session.invoke = _invoke


class _ShortUploadErrors(logging.Filter):
    """A piece that still fails is re-sent when Telegram asks for it, so the file is not lost:
    log one short line instead of a full traceback per piece."""

    def filter(self, record):
        if record.exc_info and isinstance(record.exc_info[1], TimeoutError):
            record.msg, record.args, record.exc_info, record.exc_text = (
                "Upload piece timed out; it will be sent again automatically", None, None, None)
            record.levelno, record.levelname = logging.WARNING, "WARNING"
        return True


logging.getLogger("ftmgram.methods.advanced.save_file").addFilter(_ShortUploadErrors())

# SAVEALL_DIR lets Colab keep progress on Google Drive between sessions
STATE_DIR = Path(os.environ.get("SAVEALL_DIR", "."))
STATE_DIR.mkdir(parents=True, exist_ok=True)
STATE_FILE = STATE_DIR / "cloud_progress.json"
LIST_FILE = STATE_DIR / "cloud_chat_list.json"
FAILED_FILE = STATE_DIR / "cloud_failed.json"
TOOBIG_FILE = STATE_DIR / "cloud_toobig.json"
DEDUPE_MIN_SIZE = 1024 * 1024  # only match files 1 MB+ by size (small photos get recompressed)
TMP_DIR = Path("downloads") / "_tmp"
DOWNLOADS = int(os.environ.get("SAVEALL_DOWNLOADS", "6"))  # files downloading at once
BOT_UPLOAD_LIMIT = 2000 * 1024 * 1024  # bots can't send files bigger than 2 GB
ATTEMPTS = 3
TOO_BIG = "too_big"
KINDS = ("video", "document", "photo", "audio", "voice", "animation", "video_note")

RUNNING = {}  # user_id -> asyncio.Task
STATUS_EVERY_SECONDS = 20  # editing too often makes Telegram block edits for hours
_edit_blocked_until = [0.0]  # monotonic time until which Telegram refuses our edits

# Buttons, so nothing has to be typed
BTN_SAVE, BTN_STOP, BTN_RETRY = "📂 Save a group", "⏹ Stop", "🔁 Retry failed"
BTN_SCAN = "🔎 Find missing files"
MENU_KB = ReplyKeyboardMarkup([[BTN_SAVE], [BTN_SCAN], [BTN_STOP, BTN_RETRY]], resize_keyboard=True, is_persistent=True)
STOP_KB = InlineKeyboardMarkup([[InlineKeyboardButton("⏹ Stop", callback_data="sa_stop")]])
DONE_KB = InlineKeyboardMarkup([[InlineKeyboardButton("🔁 Retry failed", callback_data="sa_retry"),
                                 InlineKeyboardButton("📂 Save another", callback_data="sa_list")]])
COMMANDS = [
    BotCommand("menu", "Show the buttons"),
    BotCommand("saveall", "Pick a group and save all its files"),
    BotCommand("stopall", "Stop the current transfer"),
    BotCommand("retryfailed", "Try failed files again"),
]
_commands_set = False


def _user_client():
    main = sys.modules.get("__main__")
    return getattr(main, "user_client", None)


def _load_json(path):
    return json.loads(path.read_text()) if path.exists() else {}


def _save_json(path, data):
    path.write_text(json.dumps(data))


def _parse_target(text):
    m = re.search(r"t\.me/c/(\d+)", text)
    if m:
        return int("-100" + m.group(1))
    if re.search(r"t\.me/(\+|joinchat/)", text):
        return text
    m = re.search(r"t\.me/([A-Za-z0-9_]+)", text)
    if m:
        return m.group(1)
    if re.fullmatch(r"-?\d+", text):
        return int(text)
    return text.lstrip("@")


def _link(chat, msg_id):
    if chat.username:
        return f"https://t.me/{chat.username}/{msg_id}"
    return f"https://t.me/c/{str(chat.id).removeprefix('-100')}/{msg_id}"


def _media(msg):
    for kind in KINDS:
        obj = getattr(msg, kind, None)
        if obj:
            return kind, obj
    return None, None


def _mb(n):
    return f"{(n or 0) / 1048576:.1f} MB"


def _name(msg, kind, obj):
    return getattr(obj, "file_name", None) or f"{kind} #{msg.id}"


async def _send(client, chat_id, kind, obj, path, caption, progress):
    common = dict(caption=caption, progress=progress)
    file_name = getattr(obj, "file_name", None)
    if kind == "photo":
        return await client.send_photo(chat_id, path, **common)
    if kind == "video":
        return await client.send_video(
            chat_id, path, duration=obj.duration or 0, width=obj.width or 0, height=obj.height or 0,
            file_name=file_name, supports_streaming=True, **common)
    if kind == "audio":
        return await client.send_audio(chat_id, path, duration=obj.duration or 0, file_name=file_name, **common)
    if kind == "voice":
        return await client.send_voice(chat_id, path, **common)
    if kind == "animation":
        return await client.send_animation(chat_id, path, **common)
    if kind == "video_note":
        return await client.send_video_note(chat_id, path, progress=progress)
    return await client.send_document(chat_id, path, file_name=file_name, **common)


async def _with_floodwait(fn):
    while True:
        try:
            return await fn()
        except FloodWait as e:
            await asyncio.sleep(e.value + 1)


FAST_PARTS = int(os.environ.get("SAVEALL_PARTS", "4"))  # pieces per big file
CHUNK = 1024 * 1024  # Telegram serves files in 1 MB chunks
_CONNECT_LOCK = asyncio.Lock()  # only one download may open a new server connection at a time


def _file_path(folder, msg, kind, obj):
    name = getattr(obj, "file_name", None)
    if not name:
        ext = mimetypes.guess_extension(getattr(obj, "mime_type", "") or "") or (".jpg" if kind == "photo" else "")
        name = f"{kind}_{msg.id}{ext}"
    return str(folder / re.sub(r'[<>:"/\\|?*]', "_", name))


async def _fast_download(acc, msg, path, size, progress):
    """Download a big file as FAST_PARTS pieces at the same time instead of 1 MB after 1 MB."""
    total_chunks = math.ceil(size / CHUNK)
    with open(path, "wb") as f:
        f.truncate(size)
    got = [0]

    # Fetch the first 1 MB on its own (one download at a time). That makes the library open and
    # log into the file's server once; the parallel pieces then reuse that connection. Starting
    # them all at once makes each one log in at the same moment -> AUTH_BYTES_INVALID.
    async with _CONNECT_LOCK:
        with open(path, "r+b") as f:
            async for chunk in acc.stream_media(msg, limit=1, offset=0):
                f.write(chunk)
                got[0] += len(chunk)
    if got[0] != min(CHUNK, size):
        raise RuntimeError(f"first piece incomplete ({got[0]} bytes)")
    progress(got[0], size)

    rest = total_chunks - 1
    per_part = math.ceil(rest / FAST_PARTS) if rest else 0

    async def part(first_chunk):
        count = min(per_part, total_chunks - first_chunk)
        if count <= 0:
            return
        with open(path, "r+b") as f:
            f.seek(first_chunk * CHUNK)
            written = 0
            async for chunk in acc.stream_media(msg, limit=count, offset=first_chunk):
                f.write(chunk)
                written += len(chunk)
                got[0] += len(chunk)
                progress(got[0], size)
        expected = min(count * CHUNK, size - first_chunk * CHUNK)
        if written != expected:
            raise RuntimeError(f"piece at chunk {first_chunk} incomplete ({written}/{expected} bytes)")

    if rest:
        await asyncio.gather(*(part(1 + i * per_part) for i in range(FAST_PARTS)))
    return path


async def _edit_or_reply(msg, text, **kwargs):
    """Edit msg; if Telegram is blocking edits, send a new message instead. Returns the shown message."""
    if time.monotonic() >= _edit_blocked_until[0]:
        try:
            return await msg.edit_text(text, **kwargs)
        except FloodWait as e:
            _edit_blocked_until[0] = time.monotonic() + e.value
        except Exception:
            pass
    return await msg.reply(text, **kwargs)


def _record_failed(key, msg_id, add=True):
    failed = _load_json(FAILED_FILE)
    ids = set(failed.get(key, []))
    if add:
        ids.add(msg_id)
    else:
        ids.discard(msg_id)
    if ids:
        failed[key] = sorted(ids)
    else:
        failed.pop(key, None)
    _save_json(FAILED_FILE, failed)


class Status:
    """One status message, edited every few seconds with live progress."""

    def __init__(self, msg, title, total):
        self.msg, self.title, self.total = msg, title, total
        self.done = self.sent = self.failed = self.too_big = 0
        self.mode = ""
        self.active = {}  # msg_id -> progress line
        self._last = ""
        self._last_post = 0.0

    def text(self):
        lines = [f"📦 **{self.title}**", self.mode,
                 f"Progress: {self.done}/{self.total}   ✅ {self.sent}   ❌ {self.failed}   ⚠️ {self.too_big}", ""]
        lines += list(self.active.values())[:DOWNLOADS + 1]
        return "\n".join(lines)

    async def refresh(self, finished=False):
        t = self.text()
        if t == self._last:
            return
        markup = None if finished else STOP_KB
        now = time.monotonic()
        if now < _edit_blocked_until[0]:
            # Telegram is blocking edits: post a fresh status instead, at most every 5 min
            if finished or now - self._last_post >= 300:
                try:
                    self.msg = await self.msg.reply(t, reply_markup=markup)
                    self._last, self._last_post = t, now
                except Exception:
                    pass
            return
        try:
            await self.msg.edit_text(t, reply_markup=markup)
            self._last = t
        except FloodWait as e:
            _edit_blocked_until[0] = now + e.value
            logger.warning(f"Telegram blocked message edits for {e.value}s; posting new status messages instead")
        except Exception:
            pass

    async def ticker(self):
        while True:
            await self.refresh()
            await asyncio.sleep(STATUS_EVERY_SECONDS)

    def tracker(self, msg_id, verb, name):
        started = time.monotonic()

        def cb(current, total):
            pct = current * 100 // total if total else 0
            speed = current / 1048576 / max(time.monotonic() - started, 0.1)
            self.active[msg_id] = (f"{verb} {name}\n      {pct}%  ({_mb(current)} / {_mb(total)})"
                                   f"  •  {speed:.1f} MB/s")
        return cb


async def _copy_fast(acc, client, chat, ids, status, state, key):
    """Unprotected chat: Telegram copies server-side, 100 messages per request."""
    target = client.me.username
    status.mode = "⚡ Fast mode: copying directly on Telegram's servers"
    for i in range(0, len(ids), 100):
        batch = ids[i:i + 100]
        status.active = {0: f"⚡ Copying files {i + 1}–{i + len(batch)}..."}
        try:
            await _with_floodwait(lambda: acc.forward_messages(target, chat.id, batch, send_copy=True))
            status.sent += len(batch)
        except Exception as e:
            logger.warning(f"saveall fast copy failed at #{batch[0]}: {e}")
            status.failed += len(batch)
            for msg_id in batch:
                _record_failed(key, msg_id)
        status.done += len(batch)
        if state is not None:
            state[key] = batch[-1]
            _save_json(STATE_FILE, state)
        await asyncio.sleep(2)


async def _copy_slow(acc, client, chat, ids, status, state, key, dest_chat):
    """Protected chat: download + re-upload. DOWNLOADS files download at the same time, but
    files are sent one after another in the group's order (each waits for the previous one).
    The resume point only moves past a file once it and every file before it are finished.
    state=None means a retry run: don't move the resume point."""
    status.mode = f"🔒 Protected group: {DOWNLOADS} downloads at a time, sending in order"
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    dl_slots = asyncio.Semaphore(DOWNLOADS)
    in_flight = asyncio.Semaphore(DOWNLOADS + 1)  # caps files sitting on disk
    turns = [asyncio.Event() for _ in ids]  # turns[i] is set once file i has been sent / given up

    async def download(msg_id):
        msg = await _with_floodwait(lambda: acc.get_messages(chat.id, msg_id))
        kind, obj = _media(msg)
        if not kind:
            return msg, None, None, None
        name = _name(msg, kind, obj)
        size = getattr(obj, "file_size", 0) or 0
        if size > BOT_UPLOAD_LIMIT:
            return msg, kind, obj, TOO_BIG
        status.active[msg_id] = f"⬇️ {name}\n      starting ({_mb(size)})"
        folder = TMP_DIR / str(msg_id)
        folder.mkdir(exist_ok=True)
        tracker = status.tracker(msg_id, "⬇️", name)
        if size > 20 * CHUNK and FAST_PARTS > 1:
            path = await _with_floodwait(lambda: _fast_download(
                acc, msg, _file_path(folder, msg, kind, obj), size, tracker))
        else:
            async with _CONNECT_LOCK:  # small file: keep it from racing a new server login
                path = await _with_floodwait(lambda: acc.download_media(
                    msg, file_name=str(folder) + os.sep, progress=tracker))
        if not path:
            raise RuntimeError("download returned nothing")
        status.active[msg_id] = f"⏳ {name}\n      downloaded, waiting for its turn to send"
        return msg, kind, obj, path

    def cleanup(path):
        if path and path != TOO_BIG and os.path.exists(path):
            os.remove(path)
            try:
                os.rmdir(os.path.dirname(path))
            except OSError:
                pass

    async def deliver(idx, msg_id):
        """Download + send one file in its turn, retrying up to ATTEMPTS times."""
        try:
            await _deliver(idx, msg_id)
        finally:
            turns[idx].set()  # let the next file send, whatever happened

    async def _deliver(idx, msg_id):
        name, size, error = f"file #{msg_id}", 0, None

        async def wait_turn():
            if idx:
                await turns[idx - 1].wait()

        for attempt in range(1, ATTEMPTS + 1):
            path = None
            try:
                if attempt > 1:
                    status.active[msg_id] = f"🔁 Retry {attempt}/{ATTEMPTS}: {name}"
                async with dl_slots:
                    msg, kind, obj, path = await download(msg_id)
                if not kind:
                    return
                name, size = _name(msg, kind, obj), getattr(obj, "file_size", 0) or 0

                await wait_turn()
                if path == TOO_BIG:
                    await _with_floodwait(lambda: client.send_message(
                        dest_chat,
                        f"⚠️ **Too big for the bot (over 2 GB)**\n\n"
                        f"📄 {name}\n📏 {size / 1073741824:.2f} GB\n🔗 {_link(chat, msg_id)}\n\n"
                        f"Open the link to watch or save it in the original group.",
                        disable_web_page_preview=True))
                    status.too_big += 1
                    known = _load_json(TOOBIG_FILE)
                    known["sizes"] = sorted(set(known.get("sizes", [])) | {size})
                    _save_json(TOOBIG_FILE, known)
                    return

                cb = status.tracker(msg_id, "⬆️", name)
                await _with_floodwait(lambda: _send(
                    client, dest_chat, kind, obj, path, (msg.caption or "")[:1000], cb))
                status.sent += 1
                _record_failed(key, msg_id, add=False)
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:
                error = e
                logger.warning(f"saveall: #{msg_id} attempt {attempt} failed: {e}")
                await asyncio.sleep(5 * attempt)
            finally:
                status.active.pop(msg_id, None)
                cleanup(path)

        status.failed += 1
        _record_failed(key, msg_id)
        await wait_turn()
        try:
            await client.send_message(
                dest_chat,
                f"❌ **Failed after {ATTEMPTS} tries**\n\n"
                f"📄 {name}\n📏 {_mb(size)}\n🔗 {_link(chat, msg_id)}\n"
                f"💬 Reason: `{str(error)[:200]}`\n\n"
                f"Tap 🔁 Retry failed later to try again.",
                disable_web_page_preview=True)
        except Exception:
            pass

    finished = set()
    next_resume = 0  # index into ids of the first file not yet finished

    async def worker(idx, msg_id):
        nonlocal next_resume
        try:
            await deliver(idx, msg_id)
        finally:
            in_flight.release()
        finished.add(msg_id)
        status.done += 1
        while next_resume < len(ids) and ids[next_resume] in finished:
            next_resume += 1
        if state is not None and next_resume:
            state[key] = ids[next_resume - 1]
            _save_json(STATE_FILE, state)

    tasks = []
    try:
        for idx, msg_id in enumerate(ids):
            await in_flight.acquire()
            tasks.append(asyncio.create_task(worker(idx, msg_id)))
            tasks = [t for t in tasks if not t.done()]
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if TMP_DIR.exists():
            shutil.rmtree(TMP_DIR, ignore_errors=True)


async def _open_chat(acc, target):
    try:
        return await acc.get_chat(target)
    except Exception:
        async for _ in acc.get_dialogs():  # load chat cache, then retry
            pass
        return await acc.get_chat(target)


async def _get_acc(message):
    acc = _user_client()
    if not acc:
        await message.reply("❌ No user session. Set STRING_SESSION and restart the bot.")
        return None
    if not acc.is_connected:
        await acc.start()
    return acc


async def _transfer(acc, client, message, chat, ids, state, key, resume_note=""):
    status_msg = await message.reply(f"📦 **{chat.title}**\n{len(ids)} files to save{resume_note}. Starting...")
    status = Status(status_msg, chat.title, len(ids))
    ticker = asyncio.create_task(status.ticker())
    try:
        if chat.has_protected_content:
            await _copy_slow(acc, client, chat, ids, status, state, key, message.chat.id)
        else:
            await _copy_fast(acc, client, chat, ids, status, state, key)
    finally:
        ticker.cancel()
        status.active.clear()
        status._last = ""
        await status.refresh(finished=True)
    return status


async def _known_sizes(acc, client, min_size=DEDUPE_MIN_SIZE):
    """Exact byte sizes of the files already in the bot chat, and of files reported as too big.
    A re-posted file has the same size, so this catches duplicates from a new/re-made group.
    Photos are left out: Telegram recompresses them when re-sent, so their size changes."""
    in_bot = set()
    async for m in acc.get_chat_history(client.me.username):
        kind, obj = _media(m)
        size = getattr(obj, "file_size", 0) or 0
        if kind and kind != "photo" and size >= min_size:
            in_bot.add(size)
    return in_bot, set(_load_json(TOOBIG_FILE).get("sizes", []))


async def _run(client, message: Message, target, full=False):
    """Send a group's files to the bot chat. Normal run: only files newer than the saved progress.
    full=True ("Find missing files"): scan the whole group and send anything not in the bot chat."""
    acc = await _get_acc(message)
    if not acc:
        return
    try:
        chat = await _open_chat(acc, target)
    except Exception as e:
        await message.reply(f"❌ Can't open that chat: {e}\n\nMake sure your account is a member.")
        return

    state = _load_json(STATE_FILE)
    key = str(chat.id)
    last_id = 0 if full else state.get(key, 0)
    min_size = 1 if full else DEDUPE_MIN_SIZE

    note = await message.reply(f"🔎 **{chat.title}**\nChecking which files you already have (can take a few minutes)...")
    in_bot, too_big_sizes = await _known_sizes(acc, client, min_size)

    note = await _edit_or_reply(note, f"🔎 **{chat.title}**\nScanning the group (can take a few minutes)...")
    ids, seen = [], set()
    counts = dict(total=0, videos=0, in_bot=0, repeats=0, too_big=0, photos=0)
    newest = 0
    async for m in acc.get_chat_history(chat.id):  # newest first
        if m.id <= last_id:
            break
        kind, obj = _media(m)
        if not kind:
            continue
        newest = max(newest, m.id)
        counts["total"] += 1
        counts["videos"] += kind == "video"
        size = getattr(obj, "file_size", 0) or 0
        if full and kind == "photo":
            counts["photos"] += 1  # can't tell which photos were sent before (sizes change)
            continue
        if kind != "photo" and size >= min_size:
            if size in in_bot:
                counts["in_bot"] += 1
                continue
            if size in too_big_sizes:
                counts["too_big"] += 1
                continue
            if size in seen:
                counts["repeats"] += 1  # same file posted more than once in this group
                continue
            seen.add(size)
        ids.append(m.id)
    ids.reverse()

    report = (f"📊 **Scan of {chat.title}**\n\n"
              f"🎞 {'Files in group' if full else 'New files since last time'}: {counts['total']}  (🎬 videos: {counts['videos']})\n"
              f"✅ Already in your bot chat: {counts['in_bot']}\n"
              f"🔁 Posted more than once in the group: {counts['repeats']}\n"
              f"⚠️ Over 2 GB (sent as links before): {counts['too_big']}\n")
    if full:
        report += f"🖼 Photos skipped in a full scan: {counts['photos']}\n"
    report += f"📤 Missing, sending now: {len(ids)}"
    if not ids:
        await _edit_or_reply(note, report.replace("📤 Missing, sending now: 0", "✅ Nothing missing!"))
        return
    await _edit_or_reply(note, report)

    if full:
        # Don't move the normal resume point backwards; resends are found by size if interrupted
        status = await _transfer(acc, client, message, chat, ids, None, key, " (missing files)")
        state = _load_json(STATE_FILE)
        state[key] = max(state.get(key, 0), newest)
        _save_json(STATE_FILE, state)
    else:
        resume = f" (resuming after #{last_id})" if last_id else ""
        status = await _transfer(acc, client, message, chat, ids, state, key, resume)
    await message.reply(f"🎉 **Done: {chat.title}**\n✅ Sent: {status.sent}   ❌ Failed: {status.failed}"
                        f"   ⚠️ Too big: {status.too_big}", reply_markup=DONE_KB)


async def _retry_failed(client, message: Message):
    acc = await _get_acc(message)
    if not acc:
        return
    failed = _load_json(FAILED_FILE)
    if not failed:
        await message.reply("✅ No failed files to retry.")
        return
    for key, ids in failed.items():
        try:
            chat = await _open_chat(acc, int(key))
        except Exception as e:
            await message.reply(f"❌ Can't open chat {key}: {e}")
            continue
        status = await _transfer(acc, client, message, chat, sorted(ids), None, key, " (retrying failed files)")
        await message.reply(f"🔁 **Retry done: {chat.title}**\n✅ Sent: {status.sent}   ❌ Still failing: {status.failed}",
                            reply_markup=DONE_KB)


def _busy(user_id):
    return user_id in RUNNING and not RUNNING[user_id].done()


def _allowed(user_id):
    return not ADMINS or user_id in ADMINS


async def _show_list(user_id, message: Message, full=False):
    """Reply with one button per group/channel. full=True: the buttons start a full scan."""
    acc = await _get_acc(message)
    if not acc:
        return
    wait = await message.reply("🔎 Loading your groups...")
    chats, buttons = [], []
    async for d in acc.get_dialogs():
        if d.chat.type.value in ("group", "supergroup", "channel"):
            chats.append(d.chat.id)
            lock = "🔒 " if d.chat.has_protected_content else ""
            buttons.append([InlineKeyboardButton(f"{lock}{d.chat.title}"[:60], callback_data=f"{'sa_scan' if full else 'sa_go'}:{len(chats)}")])
        if len(chats) >= 50:
            break
    lists = _load_json(LIST_FILE)
    lists[str(user_id)] = chats
    _save_json(LIST_FILE, lists)
    title = ("**🔎 Tap the group to check for missing files**\n\nScans the whole group and sends anything "
             "that is not in this chat yet." if full else "**📂 Tap the group to save**")
    await message.reply(
        title + "\n\n🔒 = protected (download → upload)\nNo lock = instant copy",
        reply_markup=InlineKeyboardMarkup(buttons))
    try:
        await wait.delete()
    except Exception:
        pass


async def _start_save(client, user_id, message: Message, target, full=False):
    if _busy(user_id):
        await message.reply("⏳ Already running. Tap ⏹ Stop first.", reply_markup=MENU_KB)
        return
    RUNNING[user_id] = asyncio.create_task(_run(client, message, target, full))


async def _start_retry(client, user_id, message: Message):
    if _busy(user_id):
        await message.reply("⏳ Something is already running. Tap ⏹ Stop first, or wait until it's done.")
        return
    RUNNING[user_id] = asyncio.create_task(_retry_failed(client, message))


async def _stop(user_id, message: Message):
    task = RUNNING.pop(user_id, None)
    if task and not task.done():
        task.cancel()
        await message.reply("⏹ Stopped. Tap 📂 Save a group and pick the same group to continue.",
                            reply_markup=MENU_KB)
    else:
        await message.reply("Nothing is running.", reply_markup=MENU_KB)


@bot.on_message(filters.private, group=-1)
async def _setup_commands(client, message: Message):
    """Once per run: fill the bot's ☰ Menu with our commands."""
    global _commands_set
    if not _commands_set:
        _commands_set = True
        try:
            await client.set_bot_commands(COMMANDS)
        except Exception as e:
            logger.warning(f"set_bot_commands failed: {e}")


@bot.on_message(filters.command("menu") & filters.private)
async def menu_cmd(client, message: Message):
    if not _allowed(message.from_user.id):
        return
    await message.reply("👇 Use the buttons below — no typing needed.", reply_markup=MENU_KB)
    message.stop_propagation()


@bot.on_message(filters.private & filters.regex(f"^({re.escape(BTN_SAVE)}|{re.escape(BTN_SCAN)}|{re.escape(BTN_STOP)}|{re.escape(BTN_RETRY)})$"))
async def menu_buttons(client, message: Message):
    user_id = message.from_user.id
    if not _allowed(user_id):
        return
    if message.text == BTN_SAVE:
        await _show_list(user_id, message)
    elif message.text == BTN_SCAN:
        await _show_list(user_id, message, full=True)
    elif message.text == BTN_STOP:
        await _stop(user_id, message)
    else:
        await _start_retry(client, user_id, message)
    message.stop_propagation()


def _on_callback(flt, group=0):
    """bot.on_callback_query registers on an unused copy of the bot (bot.py is run as __main__),
    so tag the function for plugin discovery instead, like Bot.on_message does."""
    def decorator(func):
        func.handlers = [(CallbackQueryHandler(func, flt), group)]
        return func
    return decorator


@_on_callback(filters.regex("^sa_"))
async def saveall_buttons(client, callback: CallbackQuery):
    user_id = callback.from_user.id
    if not _allowed(user_id):
        await callback.answer("Not allowed", show_alert=True)
        return
    data = callback.data
    message = callback.message

    if data.startswith(("sa_go:", "sa_scan:")):
        n = int(data.split(":")[1])
        listed = _load_json(LIST_FILE).get(str(user_id), [])
        if not 1 <= n <= len(listed):
            await callback.answer("List is out of date — tap 📂 Save a group again.", show_alert=True)
            return
        await callback.answer("Starting…")
        try:
            await message.edit_reply_markup(None)  # hide the list buttons
        except Exception:
            pass  # e.g. Telegram blocking edits - not important
        await _start_save(client, user_id, message, listed[n - 1], full=data.startswith("sa_scan:"))
    elif data == "sa_stop":
        await callback.answer("Stopping…")
        await _stop(user_id, message)
    elif data == "sa_retry":
        await callback.answer("Retrying failed files…")
        await _start_retry(client, user_id, message)
    elif data == "sa_list":
        await callback.answer()
        await _show_list(user_id, message)


@bot.on_message(filters.command("saveall") & filters.private)
async def saveall_cmd(client, message: Message):
    user_id = message.from_user.id
    if not _allowed(user_id):
        return
    args = message.text.split(maxsplit=1)
    if len(args) < 2:
        await _show_list(user_id, message)
        message.stop_propagation()

    arg = args[1].strip()
    listed = _load_json(LIST_FILE).get(str(user_id), [])
    target = listed[int(arg) - 1] if arg.isdigit() and 1 <= int(arg) <= len(listed) else _parse_target(arg)
    await _start_save(client, user_id, message, target)
    message.stop_propagation()


@bot.on_message(filters.command("retryfailed") & filters.private)
async def retryfailed_cmd(client, message: Message):
    if not _allowed(message.from_user.id):
        return
    await _start_retry(client, message.from_user.id, message)
    message.stop_propagation()


@bot.on_message(filters.command("stopall") & filters.private)
async def stopall_cmd(client, message: Message):
    if not _allowed(message.from_user.id):
        return
    await _stop(message.from_user.id, message)
    message.stop_propagation()


# ---------------------------------------------------------------------------
# Disconnect alert: keep a Telegram reminder scheduled ~10 min ahead in Saved Messages and keep
# pushing it back. If Colab dies, nothing pushes it back and Telegram delivers it to you.
# ---------------------------------------------------------------------------
ALERT_MARK = "TelegramDL bot has stopped"
ALERT_TEXT = (f"⚠️ **Your {ALERT_MARK}!**\n\n"
              "Colab disconnected. To restart:\n"
              "1. Open Colab\n2. Runtime → Run all\n3. In the bot, tap 📂 Save a group and pick your group")
ALERT_AFTER = timedelta(minutes=10)
ALERT_REFRESH_SECONDS = 180


async def _watchdog():
    while True:
        try:
            acc = _user_client()
            if acc and acc.is_connected:
                old = [m.id for m in await acc.get_scheduled_messages("me") if ALERT_MARK in (m.text or "")]
                await acc.send_message("me", ALERT_TEXT, schedule_date=datetime.now() + ALERT_AFTER)
                if old:
                    await acc.invoke(raw.functions.messages.DeleteScheduledMessages(
                        peer=await acc.resolve_peer("me"), id=old))
        except Exception as e:
            logger.warning(f"watchdog: {e}")
        await asyncio.sleep(ALERT_REFRESH_SECONDS)


try:  # plugins are imported while the bot is starting, inside its running event loop
    _WATCHDOG = asyncio.get_running_loop().create_task(_watchdog())
except RuntimeError:
    _WATCHDOG = None
