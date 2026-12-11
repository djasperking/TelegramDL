# Downloads every photo/video/file from a Telegram group or channel, oldest first.
# Uses your account (STRING_SESSION in .env). Safe to stop and re-run: it resumes.
import asyncio
import json
import re
import sys
from pathlib import Path

from ftmgram import Client
from ftmgram.errors import FloodWait

ROOT = Path(__file__).parent
DELAY_SECONDS = 2  # pause between files, keeps Telegram happy


def load_env():
    lines = (ROOT / ".env").read_text().splitlines()
    return {k.strip(): v.strip() for k, v in (l.split("=", 1) for l in lines if "=" in l and not l.lstrip().startswith("#"))}


def parse_target(text):
    """Turn a link / @username / numeric ID into something get_chat accepts."""
    text = text.strip()
    m = re.search(r"t\.me/c/(\d+)", text)
    if m:
        return int("-100" + m.group(1))
    if re.search(r"t\.me/(\+|joinchat/)", text):
        return text  # invite link
    m = re.search(r"t\.me/([A-Za-z0-9_]+)", text)
    if m:
        return m.group(1)
    if re.fullmatch(r"-?\d+", text):
        return int(text)
    return text.lstrip("@")


def safe_name(name):
    return re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name).strip(" .") or "chat"


def media_of(msg):
    for kind in ("video", "document", "photo", "audio", "voice", "animation", "video_note"):
        obj = getattr(msg, kind, None)
        if obj:
            return kind, obj
    return None, None


async def pick_chat(app):
    print("\nYour groups and channels:")
    chats = []
    async for d in app.get_dialogs():
        if d.chat.type.value in ("group", "supergroup", "channel"):
            chats.append(d.chat)
            print(f"  {len(chats):>3}. {d.chat.title}")
        if len(chats) >= 50:
            break
    choice = input("\nType the NUMBER from the list, or paste a link, then press Enter: ").strip()
    if choice.isdigit() and 1 <= int(choice) <= len(chats):
        return chats[int(choice) - 1].id
    return parse_target(choice)


async def main():
    env = load_env()
    if not env.get("STRING_SESSION"):
        sys.exit("STRING_SESSION is empty in .env - run make_session.py first.")

    async with Client("downloader", api_id=int(env["API_ID"]), api_hash=env["API_HASH"],
                      session_string=env["STRING_SESSION"], in_memory=True) as app:
        target = parse_target(sys.argv[1]) if len(sys.argv) > 1 else await pick_chat(app)
        chat = await app.get_chat(target)
        folder = ROOT / "downloads" / safe_name(chat.title or str(chat.id))
        folder.mkdir(parents=True, exist_ok=True)

        state_file = folder / ".progress.json"
        last_id = json.loads(state_file.read_text())["last_id"] if state_file.exists() else 0

        print(f"\nChat:   {chat.title}")
        print(f"Saving: {folder}")
        if last_id:
            print(f"Resuming after message #{last_id}")
        print("Collecting message list...")

        msgs = []
        async for msg in app.get_chat_history(chat.id):
            if msg.id <= last_id:
                break
            if media_of(msg)[0]:
                msgs.append(msg.id)
        msgs.reverse()  # oldest first
        print(f"{len(msgs)} files to download. Press Ctrl+C any time to stop (progress is saved).\n")

        done = 0
        for msg_id in msgs:
            while True:
                try:
                    msg = await app.get_messages(chat.id, msg_id)  # fresh file reference
                    kind, obj = media_of(msg)
                    if kind:
                        name = getattr(obj, "file_name", None) or ""
                        dest = str(folder / f"{msg_id}_{safe_name(name)}") if name else str(folder) + "/"
                        size_mb = (getattr(obj, "file_size", 0) or 0) / 1048576
                        print(f"[{done + 1}/{len(msgs)}] #{msg_id} {kind} {size_mb:.1f} MB ... ", end="", flush=True)
                        await app.download_media(msg, file_name=dest)
                        print("ok")
                    break
                except FloodWait as e:
                    print(f"\nTelegram asked to wait {e.value}s, waiting...")
                    await asyncio.sleep(e.value + 1)
                except Exception as e:
                    print(f"FAILED ({e}) - skipping")
                    break
            done += 1
            state_file.write_text(json.dumps({"last_id": msg_id}))
            await asyncio.sleep(DELAY_SECONDS)

        print(f"\nFinished! {done} files saved in:\n{folder}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped. Run it again to continue where it left off.")
