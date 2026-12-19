# 📡 Channel Link Provider Bot (100% Free Private Protected Access + IST Auto-Poster)

An automated Telegram bot that queues batches of channel links via `/add_links`, automatically extracts each channel's **Channel Name**, posts them one by one using an **India Time (IST) Day/Night schedule** (**every 1 hour in daytime**, **every 3 hours at night**) into your Main Channel with a standout spotlight Channel Name design, and delivers every channel link **100% Free & Ad-Free** strictly inside the bot with **`protect_content=True`** (non-forwardable, non-copiable, bot users only).

---

## ✨ Key Features

| Feature | Details |
|---|---|
| 🆓 **100% Free & Ad-Free Private Delivery** | Zero URL shorteners, zero ads — verified bot users unlock private channel links directly inside the bot |
| 🔒 **Anti-Forward / Anti-Copy Protection** | Bot delivery cards & `/menu` are sent with Telegram `protect_content=True`, `disable_web_page_preview=True`, and zero plaintext URLs in message text |
| 🛡️ **Bot-Users-Only Access Control** | Requires private DM, non-banned user status, and Mandatory Channel verification; supports per-user expiring Join-Request links (`creates_join_request=True`) when `chat_id` is linked |
| 📥 **Batch Link Queue (`/add_links`)** | Send a batch of channel links in one shot at any time; saved sequentially in SQLite (`Q#1`, `Q#2`…) and posted with unified `#1`, `#2`, `#3`… tags matching Bot & Posts 1:1 |
| ⏱️ **IST Day/Night Auto-Poster** | Posts every **1 hour** during daytime IST (`07:00–22:59 IST`, `AUTO_POST_DAY_INTERVAL_MINUTES=60`) and every **3 hours** at night IST (`23:00–06:59 IST`, `AUTO_POST_NIGHT_INTERVAL_MINUTES=180`), configurable via `/setinterval` |
| 🛡️ **10-Minute Link Health Monitor** | Periodically scans pending queue links (auto-deletes expired) and posted channels (alerts admin with post details) |

---

## 🔄 End-to-End Flow

```
Admin runs /add_links and pastes batch of channel links
       │
       ▼
Links saved in queue (Q#1, Q#2, ...)
       │
       ▼  (IST Day: every 1h [07:00–23:00] • IST Night: every 3h [23:00–07:00] — or /postnow)
Bot opens next channel -> verifies alive & extracts Channel Name -> assigns canonical #N
       │
       ▼
Bot publishes Main Channel post (unique spotlight Channel Name + #N + 100% Free notice)
with 2 buttons (NO destination link exposed in Main Channel):
  • [🔓 Get Channel #N Link Now 🚀] -> t.me/<Bot>?start=c_<channel_id>
  • [📖 How to Get Link (Guide)]    -> https://t.me/+m4DXG87dAow2MWQ1
       │
       ▼
User opens bot in DM -> Bot verifies not banned + mandatory channels -> sends protect_content=True card:
  • [🔒 Join Private Channel #N Now 🔓] (private protected, cannot be forwarded or copied)
```

---

## 🗂️ File Structure

```
Channel link provider/
├── bot.py                        ← Main bot entry point, /add_links, IST Day/Night auto-poster & protected delivery
├── database.py                   ← SQLite layer (`link_queue`, `channels`, `users`, `posts`, `settings`)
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

AUTO_POST_DAY_INTERVAL_MINUTES=60
AUTO_POST_NIGHT_INTERVAL_MINUTES=180
AUTO_POST_DAY_START_HOUR=7
AUTO_POST_NIGHT_START_HOUR=23
MAIN_CHANNEL_ID=-100...
HOW_TO_GET_LINK_GUIDE_URL=https://t.me/+m4DXG87dAow2MWQ1
```

---

## 🤖 Commands

### Admin Queue Commands
| Command | Description |
|---|---|
| `/add_links` | Send a batch of channel links in one shot |
| `/queue` | View pending/posted links, current IST Day/Night mode & controls |
| `/postnow [num]` | Immediately inspect & post the next queued link (or `Q#num`) |
| `/checkexpired` | Scan pending queue (auto-delete expired) & posted channels (alert with post details) |
| `/dellink <num>` | Remove a queue slot from the pending queue |
| `/setinterval <day> <night>` | Configure IST Day/Night intervals (e.g. `/setinterval 60 180`, `/setinterval 45`, or `/setinterval default`) |
| `/freshstart` | Reset channels, queue & post `#` tags cleanly from `#1` (preserves users & settings) |
| `/stats` | View bot users, active channels, next `#` tag, queue counts & IST schedule |
| `/checklinks` | Validate channel links & detect duplicates |
| `/editchannel` / `/delchannel` / `/channels` | Manage active channels in `/menu` |

### User Commands
| Command | Description |
|---|---|
| `/start` | Welcome portal or deep-link handler (`q_<id>`, `c_<id>`, `buy_<id>`) |
| `/menu` | Browse all active private channels (100% Free, protected delivery) |
| `/help` | Instructions & FAQ guide |
