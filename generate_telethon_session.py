"""
generate_telethon_session.py — One-time helper to generate TG_STRING_SESSION for .env.

This enables read-only Telegram MTProto checking (`CheckChatInviteRequest` /
`ResolveUsernameRequest`) so the bot extracts exact Channel Names and checks private
`t.me/+...` invite links natively WITHOUT `t.me` web preview IP throttling and WITHOUT
joining or leaving any channels.

Usage:
  1. Get your API ID and API Hash from https://my.telegram.org (API development tools).
  2. Run:  python generate_telethon_session.py
  3. Paste the printed TG_API_ID, TG_API_HASH, TG_STRING_SESSION, and TELETHON_COUNT_MEDIA
     lines into your server's `.env` file and restart the bot.
"""

import os
from dotenv import load_dotenv

load_dotenv()


def main() -> None:
    try:
        from telethon.sync import TelegramClient
        from telethon.sessions import StringSession
    except ImportError:
        print("Telethon is not installed. Run:  pip install telethon")
        return

    api_id_str = os.getenv("TG_API_ID", "").strip() or input("Enter TG_API_ID (from https://my.telegram.org): ").strip()
    api_hash = os.getenv("TG_API_HASH", "").strip() or input("Enter TG_API_HASH: ").strip()

    if not api_id_str.isdigit() or not api_hash:
        print("Invalid TG_API_ID or TG_API_HASH.")
        return

    api_id = int(api_id_str)
    print("\nSigning in to Telegram to create a reusable StringSession...")
    with TelegramClient(StringSession(), api_id, api_hash) as client:
        session_str = client.session.save()
        me = client.get_me()
        print("\n✅ Session generated successfully!")
        print(f"Account: {me.first_name} (@{me.username or 'no_username'}, id={me.id})")
        print("\nAdd these lines to your .env file (keep them secret!):\n")
        print(f"TG_API_ID={api_id}")
        print(f"TG_API_HASH={api_hash}")
        print(f"TG_STRING_SESSION={session_str}")
        print("TELETHON_COUNT_MEDIA=false\n")


if __name__ == "__main__":
    main()
