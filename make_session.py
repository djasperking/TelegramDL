# Logs into your Telegram account once and saves STRING_SESSION into .env
import re
from pathlib import Path

from ftmgram import Client

env_path = Path(__file__).parent / ".env"
env = dict(
    line.split("=", 1) for line in env_path.read_text().splitlines()
    if "=" in line and not line.lstrip().startswith("#")
)

print("Log in with YOUR Telegram account (not the bot).")
print("Telegram will send a code to your Telegram app.\n")

with Client("tmp", api_id=int(env["API_ID"]), api_hash=env["API_HASH"].strip(), in_memory=True) as app:
    me = app.get_me()
    session = app.export_session_string()

text = env_path.read_text()
text = re.sub(r"(?m)^STRING_SESSION=.*$", lambda _: f"STRING_SESSION={session}", text)
env_path.write_text(text)

print(f"\nDone! Logged in as {me.first_name}. Session saved to .env")
print("You can close this window and go back to Claude.")
