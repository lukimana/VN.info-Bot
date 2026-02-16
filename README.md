# VN.info Bot

Automation bot for Visual-Novel.info with two independent publishing pipelines:

1. **Steam Curator Pipeline**
   - Fetches Steam curator recommendations.
   - Stores incremental data in `recommendations.json`.
   - Posts unposted recommendations to Discord.

2. **WordPress Pipeline**
   - Fetches latest posts from a WordPress REST API endpoint.
   - Tracks posted post IDs in `wordpress_posted.json`.
   - Posts unposted WordPress entries to a dedicated Discord channel.

The bot runs once at startup, then repeats every **8 hours**.

## Architecture

Main components in `bot.py`:

- `AppConfig`: runtime configuration container.
- `SteamFetcher`: Steam API/HTML ingestion + parsing.
- `Storage`: JSON persistence helpers for recommendation and posted-state files.
- `DiscordGateway`: one shared `discord.py` client (presence + message sending).
- `ReviewPublisher`: Steam recommendation -> Discord formatting and posting.
- `WordPressFetcher`: WordPress REST API fetch + text normalization.
- `WordPressPublisher`: WordPress post -> Discord formatting and posting.
- `BotApp`: top-level orchestration/scheduler.

## Requirements

- Python 3.10+ recommended
- `discord.py`

Install dependency:

```bash
pip install discord.py
```

## Configuration

Create `.env` in project root:

```bash
DISCORD_BOT_TOKEN=your_bot_token_here
DISCORD_CHANNEL_ID=your_steam_reviews_channel_id_here

# Optional WordPress relay (set both or none)
WORDPRESS_POSTS_API_URL=https://your-site.com/wp-json/wp/v2/posts
WORDPRESS_DISCORD_CHANNEL_ID=your_wordpress_posts_channel_id_here

# Optional override (default: wordpress_posted.json)
# WORDPRESS_POSTED_PATH=wordpress_posted.json
```

### Required variables

- `DISCORD_BOT_TOKEN`
- `DISCORD_CHANNEL_ID`

### Optional variables

- `WORDPRESS_POSTS_API_URL`
- `WORDPRESS_DISCORD_CHANNEL_ID`
- `WORDPRESS_POSTED_PATH`

If one WordPress variable (`WORDPRESS_POSTS_API_URL` or `WORDPRESS_DISCORD_CHANNEL_ID`) is set, the other must also be set.

## Runtime Behavior

### Startup

1. Loads config from CLI + `.env` + process environment.
2. Starts the Discord gateway client (bot appears online).
3. Executes one full cycle immediately.

### One full cycle

1. **Steam update**
   - Loads existing `recommendations.json`.
   - Fetches Steam recommendations.
   - Adds only unseen `app_id` entries.
   - Saves merged results back to `recommendations.json`.

2. **Steam publish**
   - Loads `posted.json`.
   - Posts only entries whose `app_id` is missing from `posted.json`.
   - Appends posted IDs to `posted.json`.

3. **WordPress publish** (if enabled)
   - Fetches latest WordPress posts (currently up to 50 per run).
   - Loads `wordpress_posted.json`.
   - Posts only entries whose `post_id` is missing.
   - Appends posted IDs to `wordpress_posted.json`.

4. Sleeps 8 hours and repeats.

## Discord Output

### Steam post format

- Content:
  - `# <Title>`
  - optional `## [Full Review](...)`
  - `[Steam Store](...) - [Steam Curator Review](...)`
- Embed:
  - title + blurb
  - fields: `Verdict`, `Reviewed`
  - image: Steam header image (if available)

### WordPress post format

- Content:
  - `# <Post title>`
  - `## [Read Post](...)`
- Embed:
  - title
  - preview/excerpt text (truncated)
  - fields: `Author`, `Published` (date only)
  - image: featured/header image (if available)

## Data Files

- `recommendations.json`: cached Steam recommendation objects.
- `posted.json`: Steam post tracking (`app_id`).
- `wordpress_posted.json`: WordPress post tracking (`post_id`).

All posted-state files are append-only tracking stores used to prevent duplicate posts.

## CLI Options

```bash
python bot.py --out recommendations.json --posted posted.json --sleep 0.2 --discord-sleep 1.0 --max 0 --env .env
```

- `--out`: recommendations JSON path (default: `recommendations.json`)
- `--posted`: Steam posted-state file path (default: `posted.json`)
- `--sleep`: delay between Steam page requests (default: `0.2`)
- `--discord-sleep`: delay between Discord messages (default: `1.0`)
- `--max`: max new Steam items per run, `0` = all
- `--env`: path to `.env` file (default: `.env`)

## Systemd Setup (Linux)

Run the bot as a persistent background service with automatic restart.

### 1. Create virtual environment and install dependencies

```bash
cd /home/VNInfoBot
sudo apt update
sudo apt install -y python3-venv
python3 -m venv .venv
/home/VNInfoBot/.venv/bin/python -m pip install --upgrade pip
/home/VNInfoBot/.venv/bin/python -m pip install discord.py
```

### 2. Create systemd unit file

Create `/etc/systemd/system/vninfo-bot.service`:

```ini
[Unit]
Description=VN.info Steam+WordPress Discord Bot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=VNInfoBot
WorkingDirectory=/home/VNInfoBot
ExecStart=/home/VNInfoBot/.venv/bin/python /home/VNInfoBot/bot.py --env /home/VNInfoBot/.env --log-file /home/VNInfoBot/bot.log
Restart=always
RestartSec=10
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
```

### 3. Enable and start service

```bash
sudo systemctl daemon-reload
sudo systemctl enable vninfo-bot
sudo systemctl restart vninfo-bot
```

### 4. Verify service and logs

```bash
sudo systemctl status vninfo-bot
journalctl -u vninfo-bot -f
tail -f /home/VNInfoBot/bot.log
```

### Common service errors

- `status=203/EXEC`: wrong path in `ExecStart` (Python or script missing).
- `No module named 'discord'`: dependency installed for different Python interpreter.
- `externally-managed-environment`: install in venv, not system Python.

## Typical Troubleshooting

- **Bot is offline in Discord**
  - Ensure `discord.py` is installed and process is running.
  - Check token validity and bot permissions.

- **No WordPress image in embed**
  - Ensure post has featured media set in WordPress.
  - Verify endpoint supports `_embed` data.

- **No new posts are sent**
  - Check `posted.json` / `wordpress_posted.json` entries.
  - IDs already recorded are intentionally skipped.

- **403 / permission errors on Discord send**
  - Verify bot has access to target channel and permission to send embeds.

## Security Notes

- Keep `.env` out of version control.
- Never commit bot tokens.
- Rotate token immediately if exposed.

## License

MIT. See `LICENSE`.
