# BigBasket Telegram Bot

A Telegram shopping bot with per-user BigBasket sessions, product search, cart
management, delivery addresses, checkout, UPI payment handoff, order history,
and a mobile-friendly web interface.

## Install and run

Requires Python 3.11+ and a Telegram bot token from BotFather.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
export BOT_TOKEN="YOUR_TELEGRAM_BOT_TOKEN"
python bot.py
```

Windows PowerShell:
```powershell
.venv\\Scripts\\Activate.ps1
$env:BOT_TOKEN = "YOUR_TELEGRAM_BOT_TOKEN"
python bot.py
```

Alternatively, put `BOT_TOKEN=...` in a `.env` file beside `bot.py`.

## Configuration

| Variable | Default | Purpose |
|---|---:|---|
| `BOT_TOKEN` | required | Telegram bot token |
| `OWNER_CHAT_ID` | `0` | Optional Telegram user ID for initial session seeding |
| `WEB_PORT` | `8088` | Embedded web server port; set `0` to disable |
| `WEB_BASE` | localhost URL | Public base URL used in links |
| `DB_PATH` | `./bb.db` | SQLite database path |
| `SESSION_FILE` | `./session.json` | Optional session seed file |
| `PRODUCTS_FILE` | `./products.json` | Product cache path |

## Important operations

- Keep `.env`, `session.json`, `bb.db`, and exported session JSON files private.
- Never commit Telegram bot tokens or account session cookies to Git.
- The included GitHub Actions workflow is a scheduled/manual runner, not
  always-on hosting. It stops at its job timeout. For continuous availability,
  use a persistent VPS or container host with a persistent disk.
- The workflow searches the repository for exactly one `bot.py`, so the bot
  can live in the repository root or a project subfolder. Put `requirements.txt`
  at the repository root or beside `bot.py`. If multiple `bot.py` files exist,
  the workflow stops with a clear diagnostic instead of launching the wrong one.
- Add the Telegram token in GitHub: **Settings → Secrets and variables →
  Actions → New repository secret**, name it `BOT_TOKEN`. Never paste the token
  into the workflow or commit it to Git.
- Checkout and payment logic is preserved from the supplied source. Verify
  current API compatibility and test the complete flow before live orders.
