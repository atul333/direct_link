# 📡 Channel Link Provider Bot (Batch Queue + IST Day/Night Auto-Poster + AroLinks)

An automated Telegram bot that queues batches of channel links via `/add_links`, automatically extracts each channel's **Channel Name**, posts them one by one using an **India Time (IST) Day/Night schedule** (**every 1 hour in daytime**, **every 3 hours at night**) into your Main Channel with a standout spotlight Channel Name design, and delivers every final link inside the bot via **AroLinks** (clearly informing users that **only 1 page ad** is there before getting the required link).

---

## ✨ Key Features

| Feature | Details |
|---|---|
| 📥 **Batch Link Queue (`/add_links`)** | Send a batch of channel links in one shot at any time; saved one by one in SQLite with sequential numbering (`#1`, `#2`, `#3`…) |
| ⏱️ **IST Day/Night Auto-Poster** | Posts every **1 hour** during daytime IST (`07:00–22:59 IST`, `AUTO_POST_DAY_INTERVAL_MINUTES=60`) and every **3 hours** at night IST (`23:00–06:59 IST`, `AUTO_POST_NIGHT_INTERVAL_MINUTES=180`), configurable via `/setinterval` |
| 🔍 **Automatic Channel Metadata Inspector** | Extracts **Channel Name** cleanly from public `t.me/s/<username>` previews and private `t.me/+...` invite links |
| 🔗 **AroLinks Shortener (1 Page Ad)** | Every unlocked channel shows a single **AroLinks** button (`arolinks.com`), cached in SQLite for instant clicks, with a clear notice that only 1 page ad appears before the final link |
| 🔒 **Force-Subscribe Mandatory Channels** | Verifies user membership in configured mandatory channels before showing the AroLinks button |
| 🛡️ **10-Minute Link Health Monitor** | Periodically scans pending queue links (auto-deletes expired) and posted channels (alerts admin with post details) |

---

## 🔄 End-to-End Flow

```
Admin runs /add_links and pastes batch of channel links
       │
       ▼
Links saved sequentially in SQLite (#1, #2, #3...)
       │
       ▼  (IST Day: every 1h [07:00–23:00] • IST Night: every 3h [23:00–07:00] — or /postnow)
Bot opens next channel (#N) -> extracts Channel Name
       │
       ▼
Bot shortens final channel link via AroLinks (1 page ad)
       │
       ▼
Bot publishes Main Channel post (unique spotlight Channel Name + #N + "only 1 page ad" note)
with 2 buttons:
  • [🔓 Get Channel #N Link Now 🚀] -> t.me/<Bot>?start=c_<channel_id>
  • [📖 How to Get Link (Guide)]    -> https://t.me/+m4DXG87dAow2MWQ1
       │
       ▼
User taps button -> Bot verifies mandatory channels -> shows 1 button:
  • [🔗 Get Final Link (1 Page Ad) 🚀] -> AroLinks
```

---

## 🗂️ File Structure

```
Channel link provider/
├── bot.py                        ← Main bot entry point, /add_links, IST Day/Night auto-poster & handlers
├── database.py                   ← SQLite layer (`link_queue`, `channels`, `users`, `posts`, `settings`)
├── shorteners.py                 ← Async AroLinks API client
├── channel_inspector.py          ← Automatic Channel Name extractor (t.me/s/ + Telethon)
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

AROLINK_API_TOKEN=your_arolinks_api_token
AROLINK_API_URL=https://arolinks.com/api

AUTO_POST_DAY_INTERVAL_MINUTES=60
AUTO_POST_NIGHT_INTERVAL_MINUTES=180
AUTO_POST_DAY_START_HOUR=7
AUTO_POST_NIGHT_START_HOUR=23
MAIN_CHANNEL_ID=-100...
```

---

## 🤖 Commands

### Admin Queue Commands
| Command | Description |
|---|---|
| `/add_links` | Send a batch of channel links in one shot (saved numbered `#1, #2, #3...`) |
| `/queue` | View pending/posted numbered links, current IST Day/Night mode & controls |
| `/postnow [num]` | Immediately inspect & post the next queued link (or specific `#num`) |
| `/checkexpired` | Scan pending queue (auto-delete expired) & posted channels (alert with post details) |
| `/dellink <num>` | Remove a queue slot from the pending queue |
| `/setinterval <day> <night>` | Configure IST Day/Night intervals (e.g. `/setinterval 60 180`, `/setinterval 45`, or `/setinterval default`) |
| `/freshstart` | Reset channels, queue & post `#` tags cleanly from `#1` (preserves users & settings) |
| `/stats` | View bot users, active channels, next `#` tag, queue counts, IST schedule & AroLinks status |
| `/checklinks` | Validate channel links & detect duplicates |
| `/editchannel` / `/delchannel` / `/channels` | Manage active channels in `/menu` |

### User Commands
| Command | Description |
|---|---|
| `/start` | Welcome portal or deep-link handler (`q_<id>`, `c_<id>`, `buy_<id>`) |
| `/menu` | Browse all active channels and unlock final links via AroLinks (1 page ad) |
| `/help` | Instructions & FAQ guide |
