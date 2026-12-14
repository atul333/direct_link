# 📡 Channel Link Provider Bot

A high-performance, security-focused Telegram bot that allows channel administrators to sell access to private Telegram channels with **Anti-Leak Join Protection** and automated **Telegram Stars (`XTR`) Payments** collected in a dedicated Stars Wallet Bot (`@Stars_wallet1_bot`).

The bot enables admins to publish broadcast announcements directly into public/main channels (showing the channel's native branding) with an inline **"⭐ Unlock Instant Access"** deep-link button. The private channel link is **never exposed publicly**; users are redirected to the bot, complete 1-tap Telegram Stars checkout, and receive a cryptographically locked, non-transferable access link with join-request verification and content protection.

---

## ✨ Key Features

| Feature | Details |
|---|---|
| 📢 **Channel Broadcast Wizard (`/post`)** | Post image, text, price & buy button to your Main Channel with live preview before sending |
| 🛡️ **Anti-Leak Join Protection** | Links use `creates_join_request=True`. The bot auto-approves paying users and **declines all unauthorized users** if a link is shared publicly |
| 🔒 **Telegram Content Protection** | Messages are sent with `protect_content=True` to block forwarding, copying text, and taking screenshots |
| 🔗 **Deep-Link Redirection** | Channel posts contain deep-links (`t.me/Bot?start=buy_{post_id}`) that seamlessly open the bot with the exact offer pre-loaded |
| ⭐ **Automated Telegram Stars Payments** | Native 1-tap Telegram Stars (`XTR`) checkout with all Stars stored directly in your dedicated Stars Wallet Bot (`@Stars_wallet1_bot`) |
| 🗄️ **Multi-Channel Management** | Add unlimited channels with individual pricing, descriptions, and custom chat IDs |
| 📊 **Admin Dashboard (`/stats`)** | Real-time stats on users, sales, revenue per channel, and transaction counts |
| 🔍 **Chat ID Discovery (`/getid`)** | Forward any post to the bot to quickly discover channel chat IDs |
| ⚡ **Rate-Limit Safe Broadcaster** | Rate-limiting safe message broadcasting to all registered users with exponential back-off |

---

## 🔒 How Anti-Leak Link Protection Works

When access to a private channel is sold, standard static links can easily be leaked, forwarded, or shared in public groups. This bot solves that problem through a 3-layer security system:

```
[Main Channel Post]
       │  (Contains Image + Description + Price)
       │  (Private channel link is NEVER exposed here)
       ▼
User taps [⭐ Unlock Instant Access — 15 Stars]
       │
       ▼
Redirected to Bot (/start buy_{post_id})
       │
       ▼
User Pays via Telegram Stars → Stars credited to @Stars_wallet1_bot
       │
       ▼
Bot generates Join-Request Link (creates_join_request=True)
and delivers it with protect_content=True (Copying & Forwarding blocked)
       │
       ▼
User taps [🚀 Join Channel Now] → Submits Join Request to Telegram
       │
       ▼
Bot intercepts ChatJoinRequest update:
  ├─ User ID in paid database? ──► ✅ AUTO-APPROVED INSTANTLY!
  └─ User ID NOT in database? ──► 🚫 DECLINED & BLOCKED! (Leaked link is useless)
```

1. **Hidden Links**: Private links are never posted in your public/main channel.
2. **Content Protection (`protect_content=True`)**: Users cannot forward the bot message, select text, copy the link, or screenshot it on Android.
3. **Join Request Firewall**: Even if someone manually types out or shares the link, Telegram routes all join attempts through the bot's `handle_chat_join_request`. Only the verified buyer's Telegram User ID is admitted.

---

## 🗂️ File Structure

```
Channel link provider/
├── bot.py           ← Main bot entry point (handlers, deep-linking, join firewall)
├── database.py      ← SQLite layer (users, channels, payments, posts, settings)
├── payments.py      ← Telegram Stars (XTR) Wallet Bot client (@Stars_wallet1_bot)
├── broadcast.py     ← Rate-limit-safe broadcaster for bot users
├── requirements.txt
├── .env.example     ← Environment variables template
└── README.md
```

---

## ⚙️ Setup & Installation

### 1. Clone / Download the Project

### 2. Create and Activate Virtual Environment
```bash
python -m venv venv

# Windows (PowerShell):
.\venv\Scripts\Activate.ps1

# Windows (CMD):
.\venv\Scripts\activate.bat

# Linux/Mac:
source venv/bin/activate
```

### 3. Install Dependencies
```bash
pip install -r requirements.txt
```

### 4. Configure Environment Variables
Copy `.env.example` to `.env`:
```bash
cp .env.example .env
```

Edit `.env`:
```env
BOT_TOKEN=your_main_bot_token_from_botfather
ADMIN_IDS=your_numeric_telegram_user_id
STARS_WALLET_BOT_TOKEN=your_stars_wallet_bot_token_from_botfather
STARS_WALLET_BOT_USERNAME=Stars_wallet1_bot
DATABASE_PATH=bot_data.db
BROADCAST_DELAY=0.05
MAIN_CHANNEL_ID=@your_main_channel_username
```

> 💡 **Tip:** Get your numeric Telegram User ID by messaging [@userinfobot](https://t.me/userinfobot).

---

## 📢 Channel Admin Permissions Setup

To enable automated channel posting and the join request firewall:

### 1. Main Channel (Public Broadcast Channel)
- Add your bot to your Main Channel as an **Administrator**.
- Grant the **"Post Messages"** permission.
- *(Telegram channel posts will automatically appear with the channel's name and icon, with no bot badge).*

### 2. Private Channel (Product Channel)
- Add your bot to your Private Channel as an **Administrator**.
- Grant:
  - **"Invite Users via Link"**
  - **"Manage Chat"**
- In the channel settings, you can also enable **"Restrict saving content"** so members inside the private channel cannot copy or forward media out of it.

---

## 🤖 Bot Commands

### User Commands
| Command | Description |
|---|---|
| `/start` | Start bot, view welcome message or process deep-link offer (`/start buy_{id}`) |
| `/menu` | Browse all active available channels and pricing |
| `/mypurchases` | View purchased channels and retrieve protected access buttons |
| `/verify` | Manually verify a Telegram Stars payment by Charge/Order ID |

### Admin Commands
| Command | Description |
|---|---|
| `/post` | **Interactive Channel Broadcast Wizard** (Image, text, price & preview) |
| `/posts` | List recently published broadcast posts |
| `/setmainchannel` | Set or update default Main Channel for broadcasts |
| `/addchannel` | Add a new private channel (Name, link, price, description, chat ID) |
| `/editchannel` | Edit existing channel details or toggle active status |
| `/delchannel` | Deactivate a channel |
| `/channels` | List all channels with prices, links, and Anti-Leak status |
| `/getid` | Get numeric Chat ID of current chat or forwarded channel message |
| `/grantaccess <user_id> <ch_id>` | Grant free lifetime access to a user |
| `/broadcast` | Broadcast a message to all registered bot users |
| `/stats` | View Stars revenue, wallet balance, total users, active channels, and sales breakdown |
| `/wallet` | View dedicated Stars Wallet Bot balance & recent incoming Star transactions |
| `/users` | List the 20 most recent users |
| `/payments <channel_id>` | View all confirmed Star transactions for a specific channel |
| `/check <ref_or_charge_id>` | Inspect any Star Order Ref or Charge ID live against the wallet ledger |
| `/ban <user_id>` | Ban a user from the bot |
| `/unban <user_id>` | Unban a user |

---

## 🚀 Step-by-Step Usage Guide

### Step 1: Add a Channel
1. Run `/addchannel` in private chat with your bot.
2. Enter Name, Invite Link, and Price in ⭐ Telegram Stars (whole integer).
3. Enter the **Channel Chat ID** (e.g. `-1001234567890`). *(Use `/getid` or forward a message to find it).*
4. Join-Request Anti-Leak Protection is now active for this channel!

### Step 2: Set your Default Main Channel
Run:
```
/setmainchannel @MyMainCommunity
```

### Step 3: Publish a Broadcast Post to your Main Channel
1. Run `/post` in the bot.
2. Send an **Image/Photo** (or type `skip`).
3. Enter the **Text / Caption** for the announcement.
4. Select the private channel being sold from the inline buttons.
5. Enter the **Price** (or `skip` to use default).
6. Target channel confirms your default (type `use` or enter a specific channel).
7. Review the **Live Preview**.
8. Tap **"🚀 Publish to Main Channel"**.

The post appears in your public channel natively, complete with the image, formatted text, Star price, and an inline **"⭐ Unlock Instant Access — XX Stars 🔓"** button!

---

## ⭐ Automated Telegram Stars Payment & Wallet Flow

1. Subscriber sees the announcement in your main channel and taps **"⭐ Unlock Instant Access — 15 Stars 🔓"**.
2. Telegram opens the main bot with the exact offer pre-loaded.
3. The bot generates a Telegram Stars (`XTR`) invoice link via the dedicated **Stars Wallet Bot** (`@Stars_wallet1_bot`).
4. User taps **"⭐ Pay 15 Stars Now"** and confirms 1-tap checkout inside Telegram.
5. **Instant Auto-Approval & Stars Storage**:
   - **100% of collected Stars** are deposited directly into **`@Stars_wallet1_bot`'s** Telegram Stars wallet.
   - The built-in wallet listener instantly answers `pre_checkout_query` and receives `successful_payment`.
   - A **10-second backup reconciler** (`getStarTransactions`) ensures zero missed deliveries even across restarts.
   - User also has a **"🔄 I've Paid — Check Status"** button for instant on-demand refresh.
6. **Buyer Access Delivery**: The main bot immediately deletes the checkout card and sends a protected message (`protect_content=True`) containing the **Join Link**.
7. **Instant Admin Alert**: Every admin in `ADMIN_IDS` receives a sale alert containing:
   - User ID, Username, and Full Name
   - Channel Name & Channel ID (`#ID`)
   - Stars Paid, Star Charge ID, Order Ref ID, and Stars Wallet (`@Stars_wallet1_bot`)
8. Use `/wallet` or `/stats` anytime to view the live Stars balance in `@Stars_wallet1_bot`.

---

## 📦 Tech Stack

- **Python 3.12+**
- **python-telegram-bot v21.6** (Async architecture, `ChatJoinRequestHandler`, `protect_content`)
- **httpx** (Async Telegram Stars Bot API wallet client)
- **SQLite** with Write-Ahead Logging (WAL mode)
- **python-dotenv**
