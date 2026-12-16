# 📡 Channel Link Provider Bot (Batch Queue + 3-Hour Auto-Poster + VPLinks & AroLinks)

An automated Telegram bot that queues batches of channel links via `/add_links`, automatically extracts each channel's **Channel Name**, posts them one by one every **3 hours** into your Main Channel with a standout spotlight Channel Name design, and delivers every final link inside the bot via **BOTH VPLinks and AroLinks** buttons.

---

## ✨ Key Features

| Feature | Details |
|---|---|
| 📥 **Batch Link Queue (`/add_links`)** | Send a batch of channel links in one shot at any time; saved one by one in SQLite with sequential numbering (`#1`, `#2`, `#3`…) |
| ⏱️ **3-Hour Auto-Poster** | Automatically posts one queued link every **3 hours** (`AUTO_POST_INTERVAL_MINUTES=180`, configurable via `/setinterval`) |
| 🔍 **Automatic Channel Metadata Inspector** | Scrapes `t.me/s/<username>` for public channels and uses an optional **Telethon MTProto user session** to open private `t.me/+...` links and copy exact **Channel Name**, **Videos**, and **Photos** counts (then leaves cleanly) |
| 🔗 **Dual Shorteners (VPLinks + AroLinks)** | Every channel unlocked in the bot shows **2 shortener buttons** — one via `vplink.in` and one via `arolinks.com` — cached in SQLite for instant clicks |
| 🔒 **Force-Subscribe Mandatory Channels** | Verifies user membership in configured mandatory channels before showing the VPLinks & AroLinks buttons |
| 🛡️ **10-Minute Link Health Monitor** | Periodically checks active channels and alerts admins if any link expires or is ToS-banned (while treating 18+/sensitive warnings as active) |

---

## 🔄 End-to-End Flow

```
Admin runs /add_links and pastes batch of channel links
       │
       ▼
Links saved sequentially in SQLite (#1, #2, #3...)
       │
       ▼  (Every 3 hours automatically — or anytime via /postnow)
Bot opens next channel (#N) -> extracts Channel Name
       │
       ▼
Bot shortens final channel link via BOTH VPLinks & AroLinks
       │
       ▼
Bot publishes Main Channel post (unique spotlight Channel Name + #N)
with 1 button: [🔓 Get Channel #N Link Now 🚀] -> t.me/<Bot>?start=q_<N>
       │
       ▼
User taps button -> Bot verifies mandatory channels -> shows 2 buttons:
  • [🔗 Get Final Link — VPLinks 🚀]
  • [🔗 Get Final Link — AroLinks 🚀]
```

---

## 🗂️ File Structure

```
Channel link provider/
├── bot.py                        ← Main bot entry point, /add_links, 3-hour auto-poster & handlers
├── database.py                   ← SQLite layer (`link_queue`, `channels`, `users`, `posts`, `settings`)
├── shorteners.py                 ← Async VPLinks & AroLinks API client
├── channel_inspector.py          ← Automatic Channel Name, Videos & Photos extractor (t.me/s/ + Telethon)
├── generate_telethon_session.py  ← One-time helper to create TG_STRING_SESSION for private links
├── broadcast.py                  ← Rate-limit-safe broadcaster for bot users
├── requirements.txt
├── .env.example
└── README.md
```

---

## ⚙️ Setup & Installation

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

### 2. Configure `.env`
Copy `.env.example` to `.env` and fill in your credentials:
```env
BOT_TOKEN=your_main_bot_token
ADMIN_IDS=your_numeric_telegram_user_id

VPLINK_API_TOKEN=your_vplinks_api_token
VPLINK_API_URL=https://vplink.in/api
AROLINK_API_TOKEN=your_arolinks_api_token
AROLINK_API_URL=https://arolinks.com/api

AUTO_POST_INTERVAL_MINUTES=180
MAIN_CHANNEL_ID=-100...
```

### 3. Enable Exact Videos & Photos Counts for Private (`t.me/+...`) Links (Recommended)
1. Get `TG_API_ID` and `TG_API_HASH` from [https://my.telegram.org](https://my.telegram.org).
2. Run:
   ```bash
   python generate_telethon_session.py
   ```
3. Paste the printed `TG_API_ID`, `TG_API_HASH`, and `TG_STRING_SESSION` into `.env` and restart the bot.

---

## 🤖 Commands

### Admin Queue Commands
| Command | Description |
|---|---|
| `/add_links` | Send a batch of channel links in one shot (saved numbered `#1, #2, #3...`) |
| `/queue` | View pending/posted numbered links & Pause/Resume/Post Now controls |
| `/postnow [num]` | Immediately inspect & post the next queued link (or specific `#num`) |
| `/dellink <num>` | Remove a numbered link from the queue |
| `/setinterval <min>` | Set auto-post interval in minutes (default: `180` = 3 hours) |
| `/stats` | View bot users, active channels, queue counts & shortener/inspector status |
| `/checklinks` | Validate channel links & detect duplicates |
| `/editchannel` / `/delchannel` / `/channels` | Manage active channels in `/menu` |

### User Commands
| Command | Description |
|---|---|
| `/start` | Welcome portal or deep-link handler (`q_<id>`, `c_<id>`, `buy_<id>`) |
| `/menu` | Browse all active channels and unlock final links via VPLinks & AroLinks |
| `/help` | Instructions & FAQ guide |
