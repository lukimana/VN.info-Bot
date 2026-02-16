"""VN.info Bot

End-to-end automation for:
1) Steam curator recommendation ingestion + Discord posting.
2) WordPress post ingestion + Discord posting.

Runtime model:
- One long-running process.
- One shared discord.py gateway client (presence + sends).
- One cycle at startup, then every 8 hours.
"""

import argparse
import asyncio
import datetime
import html as html_lib
import io
import json
import os
import re
import threading
import sys
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any


# Steam endpoints
BASE_URL = "https://steamcommunity.com/groups/visual-novel-info/ajaxgetrecommendations"
APPDETAILS_URL = "https://store.steampowered.com/api/appdetails"

# Shared HTTP UA for non-Discord requests
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"

# Scheduler interval: one cycle every 8 hours
LOOP_INTERVAL_SECONDS = 8 * 60 * 60

# Steam HTML extraction patterns
RE_REVIEWED = re.compile(r"Reviewed\s*([A-Za-z]{3}\s+\d{1,2},\s+\d{4})")
RE_APP_LINK = re.compile(r"https://steamcommunity.com/groups/visual-novel-info/curation/app/(\d+)/")
RE_TITLE_VERDICT = re.compile(r"class=\"title\"[^>]*>\s*<a[^>]*>\s*([^<]+?)\s*-\s*(Recommended|Not Recommended)\s*</a>")
RE_BLURB = re.compile(r"class=\"curation_app_block_blurb\"[^>]*>\s*\"(.*?)\"\s*</div>", re.DOTALL)
RE_FULL_REVIEW = re.compile(r"<a[^>]+href=\"([^\"]+)\"[^>]*>\s*Read the full review\s*</a>", re.DOTALL)
RE_IMG_SRC = re.compile(r"<img[^>]+src=\"([^\"]+)\"", re.IGNORECASE)


@dataclass
class AppConfig:
    """Centralized runtime configuration for all features."""

    out_path: str
    posted_path: str
    steam_sleep: float
    max_new_per_run: int
    discord_sleep: float
    discord_token: str
    discord_channel_id: str
    wordpress_posts_api_url: str | None
    wordpress_discord_channel_id: str | None
    wordpress_posted_path: str


class TeeStream(io.TextIOBase):
    """Mirror stream writes to both terminal and a file."""

    def __init__(self, primary: io.TextIOBase, secondary: io.TextIOBase):
        self.primary = primary
        self.secondary = secondary

    def write(self, s: str) -> int:
        self.primary.write(s)
        self.secondary.write(s)
        return len(s)

    def flush(self) -> None:
        self.primary.flush()
        self.secondary.flush()


def setup_file_logging(log_path: str) -> io.TextIOBase:
    """Append all stdout/stderr output to log_path."""
    log_dir = os.path.dirname(log_path)
    if log_dir:
        os.makedirs(log_dir, exist_ok=True)
    log_file = open(log_path, "a", encoding="utf-8", buffering=1)
    sys.stdout = TeeStream(sys.stdout, log_file)
    sys.stderr = TeeStream(sys.stderr, log_file)
    print(f"Logging to {os.path.abspath(log_path)}")
    return log_file


def load_env_file(path: str) -> dict[str, str]:
    """Minimal .env loader (KEY=VALUE, quotes supported)."""
    env: dict[str, str] = {}
    if not os.path.exists(path):
        return env

    with open(path, "r", encoding="utf-8") as f:
        for raw_line in f:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip()
            if (value.startswith("'") and value.endswith("'")) or (value.startswith('"') and value.endswith('"')):
                value = value[1:-1]
            env[key] = value
    return env


class SteamFetcher:
    """Fetches Steam curator data and returns only app_ids not seen before."""

    def __init__(self, sleep_seconds: float):
        self.sleep_seconds = sleep_seconds
        self._header_cache: dict[str, str | None] = {}

    def fetch_incremental(self, known_ids: set[str], max_new: int) -> list[dict[str, Any]]:
        """Page through Steam endpoint and collect unseen recommendations only."""
        new_items: list[dict[str, Any]] = []
        start = 0
        total_count: int | None = None

        while True:
            data = self._fetch_page(start)
            if not data.get("success") and data.get("success") is not None:
                raise RuntimeError("Request failed")

            if total_count is None:
                total_count = int(data.get("total_count", 0))

            html = data.get("results_html", "")
            items = self._parse_blocks(html)

            for item in items:
                app_id = str(item.get("app_id") or "").strip()
                if not app_id or app_id in known_ids:
                    continue

                # Prefer Steam header image over small capsule when available.
                header_image = self._fetch_header_image(app_id)
                if header_image:
                    item["capsule_image"] = header_image

                new_items.append(item)
                known_ids.add(app_id)

                if max_new and len(new_items) >= max_new:
                    return new_items

            start += int(data.get("pagesize", 0) or 0)
            if start >= total_count:
                break

            if self.sleep_seconds:
                time.sleep(self.sleep_seconds)

        return new_items

    def _fetch_page(self, start: int) -> dict[str, Any]:
        params = urllib.parse.urlencode({"start": start})
        req = urllib.request.Request(f"{BASE_URL}?{params}", headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req) as resp:
            raw = resp.read().decode("utf-8")
        return json.loads(raw)

    def _fetch_header_image(self, app_id: str) -> str | None:
        """Lookup appdetails header_image with in-memory caching."""
        if app_id in self._header_cache:
            return self._header_cache[app_id]

        params = urllib.parse.urlencode({"appids": app_id, "l": "english"})
        req = urllib.request.Request(f"{APPDETAILS_URL}?{params}", headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read().decode("utf-8")
            data = json.loads(raw)
            entry = data.get(app_id, {})
            if entry.get("success"):
                header = entry.get("data", {}).get("header_image")
                self._header_cache[app_id] = header
                return header
        except Exception:
            pass

        self._header_cache[app_id] = None
        return None

    @staticmethod
    def _decode_linkfilter(url: str) -> str:
        """Steam may wrap external links through /linkfilter/?u=..."""
        parsed = urllib.parse.urlparse(url)
        if parsed.netloc.endswith("steamcommunity.com") and parsed.path.startswith("/linkfilter/"):
            qs = urllib.parse.parse_qs(parsed.query)
            if "u" in qs and qs["u"]:
                return urllib.parse.unquote(qs["u"][0])
        return url

    def _parse_blocks(self, results_html: str) -> list[dict[str, Any]]:
        """Parse Steam HTML snippets into normalized recommendation objects."""
        blocks: list[dict[str, Any]] = []
        parts = results_html.split('<div class="curation_app_block">')

        for part in parts[1:]:
            block_html = part
            reviewed_match = RE_REVIEWED.search(block_html)
            app_link_match = RE_APP_LINK.search(block_html)
            tv_match = RE_TITLE_VERDICT.search(block_html)
            blurb_match = RE_BLURB.search(block_html)
            fr_match = RE_FULL_REVIEW.search(block_html)

            reviewed = reviewed_match.group(1) if reviewed_match else None
            app_id = app_link_match.group(1) if app_link_match else None
            steam_curation_page = app_link_match.group(0) if app_link_match else None

            title = html_lib.unescape(tv_match.group(1).strip()) if tv_match else None
            verdict = tv_match.group(2).strip() if tv_match else None
            blurb = html_lib.unescape(blurb_match.group(1).strip()) if blurb_match else None
            full_review_link = self._decode_linkfilter(fr_match.group(1).strip()) if fr_match else None

            capsule_image = None
            img_srcs = RE_IMG_SRC.findall(block_html)
            for src in img_srcs:
                if "store_item_assets/steam/apps/" in src and "capsule_" in src:
                    capsule_image = src
                    break

            if app_id or title or reviewed:
                blocks.append(
                    {
                        "reviewed": reviewed,
                        "app_id": app_id,
                        "title": title,
                        "verdict": verdict,
                        "blurb": blurb,
                        "full_review_link": full_review_link,
                        "steam_curation_page": steam_curation_page,
                        "capsule_image": capsule_image,
                    }
                )

        return blocks


class Storage:
    """All JSON persistence helpers (recommendations + posted-state files)."""

    @staticmethod
    def load_recommendations(path: str) -> tuple[list[dict[str, Any]], set[str]]:
        if not os.path.exists(path):
            return [], set()

        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        if not isinstance(data, list):
            raise RuntimeError(f"{path} must be a JSON array")

        known_ids: set[str] = set()
        normalized: list[dict[str, Any]] = []
        for item in data:
            if isinstance(item, dict):
                normalized.append(item)
                app_id = str(item.get("app_id") or "").strip()
                if app_id:
                    known_ids.add(app_id)

        return normalized, known_ids

    @staticmethod
    def save_recommendations(path: str, items: list[dict[str, Any]]) -> None:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(items, f, ensure_ascii=False, indent=2)

    @staticmethod
    def load_posted(path: str) -> tuple[list[dict[str, Any]], set[str]]:
        """Legacy helper specialized for Steam app_id tracking."""
        if not os.path.exists(path):
            return [], set()

        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        if isinstance(data, dict) and isinstance(data.get("posted"), list):
            entries = data["posted"]
        elif isinstance(data, list):
            if all(isinstance(x, str) for x in data):
                entries = [{"app_id": x} for x in data]
            else:
                entries = data
        else:
            return [], set()

        posted_ids: set[str] = set()
        normalized: list[dict[str, Any]] = []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            app_id = str(entry.get("app_id", "")).strip()
            if not app_id:
                continue
            posted_ids.add(app_id)
            normalized.append({"app_id": app_id})

        normalized.sort(key=lambda x: x["app_id"])
        return normalized, posted_ids

    @staticmethod
    def save_posted(path: str, entries: list[dict[str, Any]]) -> None:
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"posted": entries}, f, ensure_ascii=False, indent=2)

    @staticmethod
    def load_posted_ids(path: str, id_key: str) -> tuple[list[dict[str, Any]], set[str]]:
        """Generic posted-state loader (used by WordPress post_id tracking)."""
        if not os.path.exists(path):
            return [], set()

        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        if isinstance(data, dict) and isinstance(data.get("posted"), list):
            entries = data["posted"]
        elif isinstance(data, list):
            if all(isinstance(x, str) for x in data):
                entries = [{id_key: x} for x in data]
            else:
                entries = data
        else:
            return [], set()

        ids: set[str] = set()
        normalized: list[dict[str, Any]] = []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            value = str(entry.get(id_key, "")).strip()
            if not value:
                continue
            ids.add(value)
            normalized.append({id_key: value})

        normalized.sort(key=lambda x: x[id_key])
        return normalized, ids

    @staticmethod
    def save_posted_ids(path: str, entries: list[dict[str, Any]]) -> None:
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"posted": entries}, f, ensure_ascii=False, indent=2)


class DiscordGateway:
    """Single shared discord.py gateway client for presence and sends."""

    def __init__(self, token: str):
        self.token = token
        self._client = None
        self._loop = None
        self._ready = threading.Event()
        self._thread = None

    def start(self) -> None:
        """Start gateway in a daemon thread; no-op if already started."""
        if self._thread is not None:
            return

        try:
            import discord
        except Exception as exc:
            raise RuntimeError("discord.py is required. Install with: pip install discord.py") from exc

        def runner() -> None:
            intents = discord.Intents.none()
            self._client = discord.Client(intents=intents)

            @self._client.event
            async def on_ready() -> None:
                self._loop = asyncio.get_running_loop()
                self._ready.set()
                print(f"Presence connected as {self._client.user}")
                activity = discord.Activity(type=discord.ActivityType.watching, name="https://visual-novel.info")
                await self._client.change_presence(status=discord.Status.online, activity=activity)

            @self._client.event
            async def on_disconnect() -> None:
                self._ready.clear()

            self._client.run(self.token)

        self._thread = threading.Thread(target=runner, name="discord-gateway", daemon=True)
        self._thread.start()

    async def _send(self, channel_id: str, payload: dict[str, Any]) -> None:
        import discord

        if self._client is None:
            raise RuntimeError("Discord client not initialized")

        await self._client.wait_until_ready()
        channel = self._client.get_channel(int(channel_id))
        if channel is None:
            channel = await self._client.fetch_channel(int(channel_id))

        embed_dicts = payload.get("embeds") or []
        embeds = [discord.Embed.from_dict(e) for e in embed_dicts]

        await channel.send(
            content=payload.get("content"),
            embeds=embeds,
            allowed_mentions=discord.AllowedMentions.none(),
        )

    def send(self, channel_id: str, payload: dict[str, Any]) -> None:
        """Thread-safe sync wrapper around async discord send."""
        if not self._ready.wait(timeout=60):
            raise RuntimeError("Discord client did not become ready within 60 seconds")
        if self._loop is None:
            raise RuntimeError("Discord event loop is not available")

        fut = asyncio.run_coroutine_threadsafe(self._send(channel_id, payload), self._loop)
        fut.result(timeout=45)


class ReviewPublisher:
    """Publishes Steam recommendations that are missing in posted.json."""

    def __init__(self, config: AppConfig, gateway: DiscordGateway):
        self.config = config
        self.gateway = gateway

    @staticmethod
    def _truncate(value: str, limit: int) -> str:
        text = (value or "").strip()
        if len(text) <= limit:
            return text
        return text[: limit - 3].rstrip() + "..."

    def build_payload(self, item: dict[str, Any]) -> dict[str, Any]:
        """Build Discord markdown content + embed for one Steam recommendation."""
        title = item.get("title") or "Untitled"
        app_id = str(item.get("app_id") or "").strip()
        reviewed = item.get("reviewed") or "Unknown"
        verdict = item.get("verdict") or "Unknown"
        blurb = self._truncate(item.get("blurb") or "", 1000)
        full_review = item.get("full_review_link")
        steam_page = f"https://store.steampowered.com/app/{app_id}/" if app_id else None
        curation_page = item.get("steam_curation_page")
        image_url = item.get("capsule_image")

        lines = [f"# {title}"]
        if full_review:
            lines.append(f"## [Full Review]({full_review})")

        link_parts = []
        if steam_page:
            link_parts.append(f"[Steam Store]({steam_page})")
        if curation_page:
            link_parts.append(f"[Steam Curator Review]({curation_page})")
        if link_parts:
            lines.append(" - ".join(link_parts))

        embed = {
            "title": self._truncate(title, 256),
            "description": self._truncate(blurb, 2048) if blurb else "No blurb provided.",
            "fields": [
                {"name": "Verdict", "value": self._truncate(verdict, 1024), "inline": True},
                {"name": "Reviewed", "value": self._truncate(reviewed, 1024), "inline": True},
            ],
        }
        if steam_page:
            embed["url"] = steam_page
        if image_url:
            embed["image"] = {"url": image_url}

        return {
            "content": "\n".join(lines),
            "embeds": [embed],
            "allowed_mentions": {"parse": []},
        }

    def post_unposted_reviews(self) -> int:
        """Read recommendations.json and post items not present in posted.json."""
        if not os.path.exists(self.config.out_path):
            print(f"{self.config.out_path} not found. Skipping Discord posting.")
            return 0

        with open(self.config.out_path, "r", encoding="utf-8") as f:
            items = json.load(f)
        if not isinstance(items, list):
            raise RuntimeError(f"{self.config.out_path} must be a JSON array")

        posted_entries, posted_ids = Storage.load_posted(self.config.posted_path)
        posted_count = 0

        for item in reversed(items):
            app_id = str(item.get("app_id") or "").strip()
            if not app_id or app_id in posted_ids:
                continue

            payload = self.build_payload(item)
            self.gateway.send(self.config.discord_channel_id, payload)

            posted_entries.append(
                {
                    "app_id": app_id,
                    "posted_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                }
            )
            posted_ids.add(app_id)
            posted_count += 1
            Storage.save_posted(self.config.posted_path, posted_entries)

            if self.config.discord_sleep:
                time.sleep(self.config.discord_sleep)

        print(f"Posted {posted_count} new reviews to Discord")
        return posted_count


class WordPressFetcher:
    """Fetch latest WordPress posts from WP REST API."""

    TAG_RE = re.compile(r"<[^>]+>")

    def __init__(self, posts_api_url: str):
        self.posts_api_url = posts_api_url

    def fetch_posts(self, limit: int = 50) -> list[dict[str, Any]]:
        """Fetch newest N posts with _embed to access author + featured image."""
        sep = "&" if "?" in self.posts_api_url else "?"
        url = (
            f"{self.posts_api_url}{sep}per_page={limit}"
            "&orderby=date&order=desc"
            "&_embed"
        )
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
        data = json.loads(raw)
        if not isinstance(data, list):
            return []
        return [x for x in data if isinstance(x, dict)]

    @classmethod
    def normalize_title(cls, raw_title: str) -> str:
        text = html_lib.unescape(raw_title or "")
        text = cls.TAG_RE.sub("", text)
        return " ".join(text.split()).strip() or "Untitled"

    @classmethod
    def normalize_text_preview(cls, raw_html: str) -> str:
        text = html_lib.unescape(raw_html or "")
        text = cls.TAG_RE.sub(" ", text)
        return " ".join(text.split()).strip()


class WordPressPublisher:
    """Publishes WordPress posts not present in wordpress_posted.json."""

    def __init__(self, config: AppConfig, gateway: DiscordGateway):
        self.config = config
        self.gateway = gateway
        self.fetcher = WordPressFetcher(config.wordpress_posts_api_url or "")

    @staticmethod
    def _truncate(value: str, limit: int) -> str:
        text = (value or "").strip()
        if len(text) <= limit:
            return text
        return text[: limit - 3].rstrip() + "..."

    @staticmethod
    def _date_only(value: str) -> str:
        raw = (value or "").strip()
        if not raw:
            return "Unknown"
        return raw.split("T", 1)[0]

    @staticmethod
    def _extract_featured_image(post: dict[str, Any]) -> str | None:
        embedded = post.get("_embedded")
        if not isinstance(embedded, dict):
            return None
        media = embedded.get("wp:featuredmedia")
        if not isinstance(media, list) or not media:
            return None
        first = media[0]
        if not isinstance(first, dict):
            return None
        source_url = first.get("source_url")
        if isinstance(source_url, str) and source_url.strip():
            return source_url.strip()
        return None

    @staticmethod
    def _extract_author(post: dict[str, Any]) -> str:
        embedded = post.get("_embedded")
        if isinstance(embedded, dict):
            authors = embedded.get("author")
            if isinstance(authors, list) and authors and isinstance(authors[0], dict):
                name = str(authors[0].get("name") or "").strip()
                if name:
                    return name
        author_id = str(post.get("author") or "").strip()
        return author_id or "Unknown"

    def _build_payload(self, post: dict[str, Any]) -> dict[str, Any]:
        """Build Discord payload with WP title, preview, author, date, featured image."""
        link = str(post.get("link") or "").strip()
        title_raw = ""
        if isinstance(post.get("title"), dict):
            title_raw = str(post["title"].get("rendered") or "")
        title = self.fetcher.normalize_title(title_raw)

        excerpt_html = ""
        if isinstance(post.get("excerpt"), dict):
            excerpt_html = str(post["excerpt"].get("rendered") or "")
        content_html = ""
        if isinstance(post.get("content"), dict):
            content_html = str(post["content"].get("rendered") or "")

        preview = self.fetcher.normalize_text_preview(excerpt_html) or self.fetcher.normalize_text_preview(content_html)
        preview = self._truncate(preview, 450) if preview else "No preview available."

        published = self._date_only(str(post.get("date") or ""))
        featured_image = self._extract_featured_image(post)
        author = self._extract_author(post)

        content_lines = [f"# {title}"]
        if link:
            content_lines.append(f"## [Read Post]({link})")

        embed: dict[str, Any] = {
            "title": self._truncate(title, 256),
            "description": preview,
            "fields": [
                {"name": "Author", "value": self._truncate(author, 1024), "inline": True},
                {"name": "Published", "value": self._truncate(published, 1024), "inline": True},
            ],
        }
        if link:
            embed["url"] = link
        if featured_image:
            embed["image"] = {"url": featured_image}

        return {
            "content": "\n".join(content_lines),
            "embeds": [embed],
            "allowed_mentions": {"parse": []},
        }

    def post_new_posts(self) -> int:
        """Fetch latest posts and publish only post_ids not yet tracked."""
        if not self.config.wordpress_posts_api_url or not self.config.wordpress_discord_channel_id:
            return 0

        posts = self.fetcher.fetch_posts()
        if not posts:
            print("WordPress: no posts returned.")
            return 0

        posted_entries, posted_ids = Storage.load_posted_ids(self.config.wordpress_posted_path, "post_id")
        posted_count = 0

        for post in reversed(posts):
            post_id = str(post.get("id") or "").strip()
            if not post_id or post_id in posted_ids:
                continue

            payload = self._build_payload(post)
            self.gateway.send(self.config.wordpress_discord_channel_id, payload)

            posted_entries.append(
                {
                    "post_id": post_id,
                    "posted_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                }
            )
            posted_ids.add(post_id)
            posted_count += 1
            Storage.save_posted_ids(self.config.wordpress_posted_path, posted_entries)

            if self.config.discord_sleep:
                time.sleep(self.config.discord_sleep)

        print(f"WordPress: posted {posted_count} new posts to Discord")
        return posted_count


class BotApp:
    """High-level orchestration of fetch/store/publish cycle."""

    def __init__(self, config: AppConfig):
        self.config = config
        self.fetcher = SteamFetcher(config.steam_sleep)
        self.gateway = DiscordGateway(config.discord_token)
        self.publisher = ReviewPublisher(config, self.gateway)
        self.wordpress_publisher = WordPressPublisher(config, self.gateway)

    def update_recommendations_json(self) -> int:
        """Incrementally update recommendations.json with unseen app_ids."""
        existing_items, known_ids = Storage.load_recommendations(self.config.out_path)
        new_items = self.fetcher.fetch_incremental(known_ids, self.config.max_new_per_run)

        if new_items:
            merged_items = new_items + existing_items
            Storage.save_recommendations(self.config.out_path, merged_items)
            print(f"Added {len(new_items)} new items to {self.config.out_path} (total {len(merged_items)})")
        else:
            print(f"No new items found. {self.config.out_path} unchanged.")

        return len(new_items)

    def run_cycle(self) -> None:
        """One full cycle: Steam update, Steam Discord publish, WP Discord publish."""
        self.update_recommendations_json()
        self.publisher.post_unposted_reviews()
        self.wordpress_publisher.post_new_posts()

    def run_forever(self) -> None:
        """Run once immediately, then sleep until next cycle."""
        self.gateway.start()
        while True:
            try:
                self.run_cycle()
            except Exception as exc:
                print(f"Run failed: {exc}", file=sys.stderr)
            print(f"Next run in {LOOP_INTERVAL_SECONDS // 3600} hours...")
            time.sleep(LOOP_INTERVAL_SECONDS)


def build_config(args: argparse.Namespace) -> AppConfig:
    """Resolve runtime config from CLI args + .env + OS env vars."""
    env = load_env_file(args.env)
    token = env.get("DISCORD_BOT_TOKEN") or os.getenv("DISCORD_BOT_TOKEN")
    channel_id = env.get("DISCORD_CHANNEL_ID") or os.getenv("DISCORD_CHANNEL_ID")
    wp_posts_api_url = env.get("WORDPRESS_POSTS_API_URL") or os.getenv("WORDPRESS_POSTS_API_URL")
    wp_channel_id = env.get("WORDPRESS_DISCORD_CHANNEL_ID") or os.getenv("WORDPRESS_DISCORD_CHANNEL_ID")
    wp_posted_path = env.get("WORDPRESS_POSTED_PATH") or os.getenv("WORDPRESS_POSTED_PATH") or "wordpress_posted.json"

    if not token:
        raise RuntimeError(f"Missing DISCORD_BOT_TOKEN in {args.env}")
    if not channel_id:
        raise RuntimeError(f"Missing DISCORD_CHANNEL_ID in {args.env}")
    if (wp_posts_api_url and not wp_channel_id) or (wp_channel_id and not wp_posts_api_url):
        raise RuntimeError("Set both WORDPRESS_POSTS_API_URL and WORDPRESS_DISCORD_CHANNEL_ID, or neither.")

    return AppConfig(
        out_path=args.out,
        posted_path=args.posted,
        steam_sleep=args.sleep,
        max_new_per_run=args.max,
        discord_sleep=args.discord_sleep,
        discord_token=token,
        discord_channel_id=channel_id,
        wordpress_posts_api_url=wp_posts_api_url,
        wordpress_discord_channel_id=wp_channel_id,
        wordpress_posted_path=wp_posted_path,
    )


def parse_args() -> argparse.Namespace:
    """CLI flags for runtime behavior and file paths."""
    parser = argparse.ArgumentParser(description="Fetch Steam curator recommendations and post new entries to Discord.")
    parser.add_argument("--out", default="recommendations.json", help="Output JSON file")
    parser.add_argument("--sleep", type=float, default=0.2, help="Sleep between Steam page requests")
    parser.add_argument("--max", type=int, default=0, help="Maximum number of new items to fetch (0 = all)")
    parser.add_argument("--env", default=".env", help="Path to .env file with Discord credentials")
    parser.add_argument("--posted", default="posted.json", help="Path to posted state JSON file")
    parser.add_argument("--discord-sleep", type=float, default=1.0, help="Delay between Discord messages")
    parser.add_argument("--log-file", default="bot.log", help="Path to log file (captures stdout/stderr)")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    _log_handle = setup_file_logging(args.log_file)
    config = build_config(args)
    app = BotApp(config)
    app.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
