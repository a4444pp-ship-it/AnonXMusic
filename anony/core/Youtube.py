import asyncio
import logging
import os
import re
import time

import aiohttp
from async_lru import alru_cache
from py_yt import VideosSearch
from pyrogram.enums import MessageEntityType
from pyrogram.types import Message

from config import MEDIA_API_KEY, MEDIA_API_URL
from AoiMusic.utils.formatters import seconds_to_min, time_to_seconds
from AoiMusic.utils.notify import notify_owner

# --- API Configuration (imported once from config) ---
API_URL = (MEDIA_API_URL or "https://www.aoinetwork.in").strip().rstrip("/")
API_KEY = (MEDIA_API_KEY or "").strip()

_LOG_TAG = "Youtube"
_LOGGER = logging.getLogger("AoiMusic.platforms.Youtube")
_YT_SEARCH_TIMEOUT = 10
_INNERTUBE_NEXT_URL = "https://www.youtube.com/youtubei/v1/next?prettyPrint=false"
_INNERTUBE_BROWSE_URL = "https://www.youtube.com/youtubei/v1/browse?prettyPrint=false"


def _log(level: str, msg: str, *args, **kwargs) -> None:
    getattr(_LOGGER, level)(f"[{_LOG_TAG}] {msg}", *args, **kwargs)


def _query_variants(q: str) -> list[str]:
    """Rephrase a misremembered/lyric-style title into progressively broader searches."""
    words = q.split()
    if len(words) < 3:
        return [q]
    n = len(words)
    seen: set[str] = set()
    out: list[str] = []
    for cut in range(1, n):
        if n - cut >= 2:
            v = " ".join(words[cut:])
            if v not in seen:
                seen.add(v)
                out.append(v)
        if n - cut >= 2:
            v = " ".join(words[: n - cut])
            if v not in seen:
                seen.add(v)
                out.append(v)
    return [q] + out


class YouTube:
    def __init__(self):
        self.base = "https://www.youtube.com/watch?v="
        self.regex = r"(?:youtube\.com|youtu\.be)"
        self.status = "https://www.youtube.com/oembed?url="
        self.listbase = "https://youtube.com/playlist?list="
        self.reg = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
        # Short-TTL cache & per-track locks for Music API URLs/downloads so
        # fallback (stream -> download) and prefetch never double-charge quota.
        self._media_url_cache: dict[tuple[str, str], tuple[str, float]] = {}
        self._media_url_locks: dict[tuple[str, str], asyncio.Lock] = {}
        self._download_locks: dict[tuple[str, str], asyncio.Lock] = {}
        self._http_session: aiohttp.ClientSession | None = None
        self._api_search_disabled: bool = False

    async def exists(self, link: str, videoid: bool | str = None) -> bool:
        if videoid:
            link = self.base + link
        return bool(re.search(self.regex, link))

    async def url(self, message_1: Message) -> str | None:
        messages = [message_1]
        if message_1.reply_to_message:
            messages.append(message_1.reply_to_message)
        text = ""
        offset = None
        length = None
        for message in messages:
            if offset is not None:
                break
            if message.entities:
                for entity in message.entities:
                    if entity.type == MessageEntityType.URL:
                        text = message.text or message.caption or ""
                        offset, length = entity.offset, entity.length
                        break
            elif message.caption_entities:
                for entity in message.caption_entities:
                    if entity.type == MessageEntityType.TEXT_LINK:
                        return entity.url
        if offset is None or length is None:
            return None
        return text[offset : offset + length]

    @staticmethod
    def _extract_video_id(link: str) -> str | None:
        """Extract an 11-character YouTube video ID from a URL or raw ID."""
        if not link:
            return None
        s = str(link).strip()
        if re.fullmatch(r"[A-Za-z0-9_-]{11}", s):
            return s
        m = re.search(
            r"(?:v=|/v/|/embed/|/shorts/|/live/|youtu\.be/)([A-Za-z0-9_-]{11})",
            s,
        )
        return m.group(1) if m else None

    async def _get_http_session(self) -> aiohttp.ClientSession:
        """Return a shared keep-alive aiohttp session (avoids per-request TLS handshakes)."""
        if self._http_session is None or self._http_session.closed:
            connector = aiohttp.TCPConnector(
                limit=64,
                ttl_dns_cache=300,
                keepalive_timeout=60,
            )
            self._http_session = aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=120, connect=10, sock_read=60),
            )
        return self._http_session

    async def _oembed_info(self, vid: str) -> dict:
        """Fetch lightweight title/thumbnail/author metadata via YouTube oEmbed."""
        try:
            session = await self._get_http_session()
            oembed_url = f"{self.status}{self.base}{vid}&format=json"
            async with session.get(
                oembed_url, timeout=aiohttp.ClientTimeout(total=6)
            ) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    return data if isinstance(data, dict) else {}
        except Exception:
            pass
        return {}

    @alru_cache(maxsize=128)
    async def details(self, link: str, videoid: bool | str = None):
        _log("info", "details() link=%s videoid=%s", link[:80], videoid)
        t0 = time.monotonic()
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        try:
            results = VideosSearch(link, limit=1, timeout=_YT_SEARCH_TIMEOUT)
            search_result = await asyncio.wait_for(
                results.next(), timeout=_YT_SEARCH_TIMEOUT + 5
            )
            items = search_result.get("result", [])
            if not items:
                _log("warning", "details() empty results for: %s", link[:80])
                raise Exception("no search results")
            result = items[0]
            title = result["title"]
            duration_min = result["duration"]
            thumbnail = result["thumbnails"][0]["url"].split("?")[0]
            vidid = result["id"]
            if str(duration_min) == "None":
                duration_sec = 0
            else:
                duration_sec = int(time_to_seconds(duration_min))
            _log(
                "info",
                "details() OK in %.1fs title=%s vidid=%s",
                time.monotonic() - t0,
                title[:40],
                vidid,
            )
            return title, duration_min, duration_sec, thumbnail, vidid
        except asyncio.TimeoutError:
            _log(
                "error",
                "details() TIMEOUT after %.1fs for: %s",
                time.monotonic() - t0,
                link[:80],
            )
            raise
        except Exception as e:
            _log(
                "error",
                "details() FAILED after %.1fs for: %s err=%s",
                time.monotonic() - t0,
                link[:80],
                e,
            )
            raise

    @alru_cache(maxsize=64)
    async def title(self, link: str, videoid: bool | str = None):
        _log("info", "title() link=%s videoid=%s", link[:80], videoid)
        t0 = time.monotonic()
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        try:
            results = VideosSearch(link, limit=1, timeout=_YT_SEARCH_TIMEOUT)
            search_result = await asyncio.wait_for(
                results.next(), timeout=_YT_SEARCH_TIMEOUT + 5
            )
            items = search_result.get("result", [])
            if not items:
                raise Exception("no search results")
            title = items[0]["title"]
            _log("info", "title() OK in %.1fs: %s", time.monotonic() - t0, title[:50])
            return title
        except asyncio.TimeoutError:
            _log(
                "error",
                "title() TIMEOUT after %.1fs for: %s",
                time.monotonic() - t0,
                link[:80],
            )
            raise
        except Exception as e:
            _log("error", "title() FAILED for: %s err=%s", link[:80], e)
            raise

    @alru_cache(maxsize=64)
    async def duration(self, link: str, videoid: bool | str = None):
        _log("info", "duration() link=%s videoid=%s", link[:80], videoid)
        t0 = time.monotonic()
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        try:
            results = VideosSearch(link, limit=1, timeout=_YT_SEARCH_TIMEOUT)
            search_result = await asyncio.wait_for(
                results.next(), timeout=_YT_SEARCH_TIMEOUT + 5
            )
            items = search_result.get("result", [])
            if not items:
                raise Exception("no search results")
            duration = items[0]["duration"]
            _log("info", "duration() OK in %.1fs: %s", time.monotonic() - t0, duration)
            return duration
        except asyncio.TimeoutError:
            _log("error", "duration() TIMEOUT for: %s", link[:80])
            raise
        except Exception as e:
            _log("error", "duration() FAILED for: %s err=%s", link[:80], e)
            raise

    @alru_cache(maxsize=64)
    async def thumbnail(self, link: str, videoid: bool | str = None):
        _log("info", "thumbnail() link=%s videoid=%s", link[:80], videoid)
        t0 = time.monotonic()
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        try:
            results = VideosSearch(link, limit=1, timeout=_YT_SEARCH_TIMEOUT)
            search_result = await asyncio.wait_for(
                results.next(), timeout=_YT_SEARCH_TIMEOUT + 5
            )
            items = search_result.get("result", [])
            if not items:
                raise Exception("no search results")
            thumbnail = items[0]["thumbnails"][0]["url"].split("?")[0]
            _log("info", "thumbnail() OK in %.1fs", time.monotonic() - t0)
            return thumbnail
        except asyncio.TimeoutError:
            _log("error", "thumbnail() TIMEOUT for: %s", link[:80])
            raise
        except Exception as e:
            _log("error", "thumbnail() FAILED for: %s err=%s", link[:80], e)
            raise

    async def get_live_url(self, link_or_id: str, mode: str = "video") -> tuple[int, str]:
        """Fetch direct MP3 (audio) or MP4 (video) live stream URL from /api/live/{video_id}."""
        vid = self._extract_video_id(link_or_id)
        if not vid:
            return 0, "invalid_video_id"
        if not API_URL:
            return 0, "media_api_not_configured"
        mode = "audio" if str(mode or "").strip().lower() == "audio" else "video"
        endpoint = f"{API_URL}/api/live/{vid}?mode={mode}"
        headers = {}
        if API_KEY:
            headers["X-API-Key"] = API_KEY
            headers["X-Backend-Secret"] = API_KEY
        t0 = time.monotonic()
        try:
            sess = await self._get_http_session()
            async with sess.get(
                endpoint,
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=40),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    if isinstance(data, dict):
                        if mode == "audio":
                            url = (
                                data.get("audio_url")
                                or data.get("stream_url")
                                or data.get("url")
                                or ""
                            )
                        else:
                            url = (
                                data.get("video_url")
                                or data.get("stream_url")
                                or data.get("url")
                                or ""
                            )
                        if url:
                            _log(
                                "info",
                                "get_live_url() OK mode=%s vid=%s in %.1fs (src=%s)",
                                mode,
                                vid,
                                time.monotonic() - t0,
                                data.get("source"),
                            )
                            return 1, str(url)
                else:
                    body = (await resp.text())[:180]
                    _log(
                        "warning",
                        "get_live_url() HTTP %s for %s: %s",
                        resp.status,
                        vid,
                        body,
                    )
        except Exception as exc:
            _log("warning", "get_live_url() error for %s: %s", vid, exc)
        return 0, "live_api_failed"

    async def get_media_url(self, video_id: str, media_type: str = "audio") -> str:
        """Fetch a unique MP3/MP4 stream URL from the Music API.

        Endpoints:
            GET {API_URL}/api/audio/{video_id}  (MP3)
            GET {API_URL}/api/video/{video_id}  (MP4)
        Auth: X-API-Key header (API_KEY).
        """
        if not API_URL or not API_KEY:
            raise RuntimeError("MEDIA_API_URL or MEDIA_API_KEY is not configured")

        vid = self._extract_video_id(video_id) or str(video_id).strip()
        mtype = "video" if str(media_type).lower() == "video" else "audio"
        cache_key = (vid, mtype)

        now = time.monotonic()
        cached = self._media_url_cache.get(cache_key)
        if cached and cached[1] > now:
            return cached[0]

        lock = self._media_url_locks.setdefault(cache_key, asyncio.Lock())
        async with lock:
            now = time.monotonic()
            cached = self._media_url_cache.get(cache_key)
            if cached and cached[1] > now:
                return cached[0]

            if len(self._media_url_cache) > 128:
                self._media_url_cache = {
                    k: v for k, v in self._media_url_cache.items() if v[1] > now
                }
                for k in list(self._media_url_locks.keys()):
                    if (
                        k != cache_key
                        and not self._media_url_locks[k].locked()
                        and k not in self._media_url_cache
                    ):
                        self._media_url_locks.pop(k, None)

            url = f"{API_URL}/api/{mtype}/{vid}"
            session = await self._get_http_session()
            last_err = None
            for attempt in range(3):
                try:
                    async with session.get(
                        url,
                        headers={"X-API-Key": API_KEY},
                        timeout=aiohttp.ClientTimeout(total=65),
                    ) as resp:
                        if resp.status == 401:
                            raise RuntimeError("Invalid or missing Music API key (HTTP 401)")
                        if resp.status == 402:
                            raise RuntimeError(
                                "Music API balance below 0.001 Coins (HTTP 402)"
                            )
                        if resp.status == 429:
                            last_err = RuntimeError("Music API rate-limited (HTTP 429)")
                            if attempt < 2:
                                await asyncio.sleep(1.0 * (attempt + 1))
                                continue
                            raise last_err
                        if resp.status in (408, 500, 502, 503, 504):
                            last_err = RuntimeError(
                                f"Music API backend transient error (HTTP {resp.status})"
                            )
                            if attempt < 2:
                                await asyncio.sleep(0.8 * (attempt + 1))
                                continue
                            raise last_err
                        data = await resp.json(content_type=None)
                        if not isinstance(data, dict) or not data.get("ok") or not data.get("url"):
                            last_err = RuntimeError(
                                (data.get("error") if isinstance(data, dict) else None)
                                or f"Music API unexpected response (HTTP {resp.status})"
                            )
                            if attempt < 2 and resp.status >= 500:
                                await asyncio.sleep(0.8 * (attempt + 1))
                                continue
                            raise last_err
                        stream_url = str(data["url"])
                        try:
                            expires_in = int(data.get("expires_in") or 300)
                        except (TypeError, ValueError):
                            expires_in = 300
                        ttl = max(30, min(expires_in - 15, 300))
                        self._media_url_cache[cache_key] = (
                            stream_url,
                            time.monotonic() + ttl,
                        )
                        return stream_url
                except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                    last_err = exc
                    if attempt < 2:
                        await asyncio.sleep(0.8 * (attempt + 1))
                        continue
                    raise
            raise last_err or RuntimeError("Music API request failed")

    def invalidate_media_url(self, video_id: str, media_type: str = "audio") -> None:
        """Evict a stale or broken stream URL from the in-memory cache."""
        vid = self._extract_video_id(video_id) or str(video_id).strip()
        mtype = "video" if str(media_type).lower() == "video" else "audio"
        self._media_url_cache.pop((vid, mtype), None)

    async def _api_download(self, link: str, media_type: str = "audio") -> str | None:
        """Download MP3/MP4 directly via the Music API into downloads/."""
        if not API_URL or not API_KEY:
            _log("error", "MEDIA_API_URL or MEDIA_API_KEY is not configured")
            return None
        vid = self._extract_video_id(link)
        if not vid:
            return None
        mtype = "video" if str(media_type).lower() == "video" else "audio"
        ext = "mp4" if mtype == "video" else "mp3"
        os.makedirs("downloads", exist_ok=True)
        out_path = os.path.join("downloads", f"{vid}.{ext}")
        if os.path.exists(out_path) and os.path.getsize(out_path) >= 10240:
            return out_path

        cache_key = (vid, mtype)
        lock = self._download_locks.setdefault(cache_key, asyncio.Lock())
        async with lock:
            if os.path.exists(out_path) and os.path.getsize(out_path) >= 10240:
                return out_path
            part_path = f"{out_path}.part"
            try:
                session = await self._get_http_session()
                for attempt in range(3):
                    try:
                        now = time.monotonic()
                        cached = self._media_url_cache.get(cache_key)
                        used_cache = bool(cached and cached[1] > now)
                        if used_cache:
                            req_url = cached[0]
                            req_headers = {}
                        elif attempt == 2:
                            req_url = await self.get_media_url(vid, media_type=mtype)
                            req_headers = {}
                        else:
                            req_url = f"{API_URL}/api/{mtype}/{vid}?redirect=1"
                            req_headers = {"X-API-Key": API_KEY}

                        async with session.get(
                            req_url,
                            headers=req_headers,
                            allow_redirects=True,
                            timeout=aiohttp.ClientTimeout(total=120),
                        ) as resp:
                            if resp.status not in (200, 206):
                                if resp.status >= 400:
                                    self._media_url_cache.pop(cache_key, None)
                                _log(
                                    "warning",
                                    "Music API file fetch HTTP %s for %s (attempt=%d/3 cached=%s)",
                                    resp.status,
                                    vid,
                                    attempt + 1,
                                    used_cache,
                                )
                                if resp.status in (401, 402):
                                    return None
                                if attempt < 2:
                                    await asyncio.sleep(0.8 * (attempt + 1))
                                    continue
                                return None
                            final_url = str(resp.url)
                            if final_url and final_url != req_url:
                                self._media_url_cache[cache_key] = (
                                    final_url,
                                    time.monotonic() + 240,
                                )
                            with open(part_path, "wb") as f:
                                async for chunk in resp.content.iter_chunked(131072):
                                    if chunk:
                                        f.write(chunk)
                        if os.path.exists(part_path) and os.path.getsize(part_path) >= 10240:
                            os.replace(part_path, out_path)
                            _log("info", "Music API downloaded %s -> %s", vid, out_path)
                            return out_path
                        _log(
                            "warning",
                            "Music API incomplete file for %s (attempt=%d/3), retrying",
                            vid,
                            attempt + 1,
                        )
                        self._media_url_cache.pop(cache_key, None)
                        try:
                            if os.path.exists(part_path):
                                os.remove(part_path)
                        except OSError:
                            pass
                        if attempt < 2:
                            await asyncio.sleep(0.8 * (attempt + 1))
                            continue
                    except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as net_exc:
                        _log(
                            "warning",
                            "Music API download retry %d/3 for %s: %s: %s",
                            attempt + 1,
                            vid,
                            type(net_exc).__name__,
                            net_exc,
                        )
                        self._media_url_cache.pop(cache_key, None)
                        try:
                            if os.path.exists(part_path):
                                os.remove(part_path)
                        except OSError:
                            pass
                        if attempt < 2:
                            await asyncio.sleep(0.8 * (attempt + 1))
                            continue
                        break
                try:
                    if os.path.exists(part_path):
                        os.remove(part_path)
                except OSError:
                    pass
            except Exception as e:
                _log("warning", "Music API download failed (%s): %s", vid, e)
                try:
                    if os.path.exists(part_path):
                        os.remove(part_path)
                except OSError:
                    pass
            return None

    async def video(self, link: str, videoid: bool | str = None, mode: str = "video"):
        """Fetch playable video/live stream URL exclusively via Music API."""
        _log("info", "video() link=%s videoid=%s mode=%s", link[:80], videoid, mode)
        t0 = time.monotonic()
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]

        vid = self._extract_video_id(link)
        if not vid:
            return 0, "invalid_video_id"

        is_audio = str(mode or "").strip().lower() == "audio"
        mtype = "audio" if is_audio else "video"

        if not API_URL or not API_KEY:
            return 0, "MEDIA_API_URL or MEDIA_API_KEY is not configured"

        # 1) Try Live endpoint (/api/live/{vid}) first
        ok_live, live_url = await self.get_live_url(vid, mode=mtype)
        if ok_live and live_url:
            return 1, live_url

        # 2) Standard Music API (/api/video/{vid} or /api/audio/{vid})
        try:
            api_url = await self.get_media_url(vid, media_type=mtype)
            _log(
                "info",
                "video() OK via Music API in %.1fs (%s)",
                time.monotonic() - t0,
                vid,
            )
            return 1, api_url
        except Exception as e:
            _log("error", "video() Music API failed for %s: %s", vid, e)
            return 0, str(e)

    async def stream_url(
        self,
        link: str,
        videoid: bool | str = None,
        video: bool = False,
        use_api: bool = True,
    ):
        """Get a direct playable URL exclusively via the Music API."""
        _log("info", "stream_url() link=%s videoid=%s video=%s", link[:80], videoid, video)
        t0 = time.monotonic()
        if not use_api:
            return 0, "api_only_mode"
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]

        if not API_URL or not API_KEY:
            return 0, "MEDIA_API_URL or MEDIA_API_KEY is not configured"

        vid = self._extract_video_id(link)
        if not vid:
            return 0, "invalid_video_id"

        try:
            api_url = await self.get_media_url(
                vid, media_type="video" if video else "audio"
            )
            _log(
                "info",
                "stream_url() OK via Music API in %.1fs (%s)",
                time.monotonic() - t0,
                vid,
            )
            return 1, api_url
        except Exception as e:
            _log("error", "stream_url() Music API failed for %s: %s", vid, e)
            return 0, str(e)

    @alru_cache(maxsize=64)
    async def playlist(self, link, limit, videoid: bool | str = None):
        _log("info", "playlist() link=%s limit=%s videoid=%s", link[:80], limit, videoid)
        t0 = time.monotonic()
        if videoid:
            link = self.listbase + link
        match = re.search(r"[?&]list=([\w-]+)", link)
        if not match:
            match = re.search(r"youtube\.com/playlist\?([\w-]+)", link)
        if match:
            link = f"https://www.youtube.com/playlist?list={match.group(1)}"
        if "&" in link:
            link = link.split("&")[0]

        list_id = str(match.group(1)) if match else None
        if not list_id:
            return []

        # 1) Primary: Media API playlist endpoint
        result = await self._api_playlist(list_id, limit)
        if result:
            return result

        # 2) Fallback: Pure HTTP InnerTube JSON API (no cookies, no yt-dlp)
        if list_id.startswith("RD"):
            result = await self._mix_tracks(list_id, limit)
        else:
            result = await self._innertube_playlist(list_id, limit)

        _log(
            "info",
            "playlist() OK in %.1fs got %d items",
            time.monotonic() - t0,
            len(result),
        )
        return result

    async def _mix_tracks(self, plist_id: str, limit: int) -> list[str]:
        """Enumerate a YouTube Mix/radio playlist through the InnerTube next API."""
        payload = {
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20260101.00.00",
                    "hl": "en",
                }
            },
            "playlistId": plist_id,
        }
        try:
            session = await self._get_http_session()
            async with session.post(
                _INNERTUBE_NEXT_URL,
                json=payload,
                headers={"content-type": "application/json"},
                timeout=aiohttp.ClientTimeout(total=12),
            ) as resp:
                data = await resp.json(content_type=None)
        except Exception as e:
            _log("warning", "playlist() mix API failed: %s", e)
            return []

        ids: list[str] = []

        def _walk(node):
            if isinstance(node, dict):
                panel = node.get("playlistPanelVideoRenderer")
                if isinstance(panel, dict) and panel.get("videoId"):
                    ids.append(panel["videoId"])
                for value in node.values():
                    _walk(value)
            elif isinstance(node, list):
                for value in node:
                    _walk(value)

        _walk(data)
        return ids[:limit]

    async def _innertube_playlist(self, plist_id: str, limit: int) -> list[str]:
        """Enumerate a standard YouTube playlist via InnerTube browse API (no cookies/yt-dlp)."""
        payload = {
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20260101.00.00",
                    "hl": "en",
                }
            },
            "browseId": f"VL{plist_id}",
        }
        try:
            session = await self._get_http_session()
            async with session.post(
                _INNERTUBE_BROWSE_URL,
                json=payload,
                headers={"content-type": "application/json"},
                timeout=aiohttp.ClientTimeout(total=12),
            ) as resp:
                data = await resp.json(content_type=None)
        except Exception as e:
            _log("warning", "playlist() InnerTube browse failed: %s", e)
            return []

        ids: list[str] = []

        def _walk(node):
            if isinstance(node, dict):
                renderer = node.get("playlistVideoRenderer")
                if isinstance(renderer, dict) and renderer.get("videoId"):
                    ids.append(renderer["videoId"])
                for value in node.values():
                    _walk(value)
            elif isinstance(node, list):
                for value in node:
                    _walk(value)

        _walk(data)
        return ids[:limit]

    async def _api_playlist(self, list_id: str, limit: int) -> list[str]:
        """Enumerate a playlist through the Media API (/v1/playlist/*)."""
        if not API_URL:
            return []
        t0 = time.monotonic()
        headers = {"accept": "application/json"}
        if API_KEY:
            headers["x-api-key"] = API_KEY
        ids: list[str] = []
        cursor = None
        try:
            session = await self._get_http_session()
            while len(ids) < limit:
                if cursor:
                    payload = {"cursor": cursor, "limit": min(100, limit - len(ids))}
                    path = "/v1/playlist/items"
                else:
                    payload = {"id": list_id, "limit": min(100, limit)}
                    path = "/v1/playlist/info"
                async with session.post(
                    API_URL + path,
                    json=payload,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    if resp.status != 200:
                        _log("debug", "playlist API %s answered %d", path, resp.status)
                        return []
                    data = await resp.json(content_type=None)
                if not isinstance(data, dict):
                    return []
                for item in data.get("videos") or data.get("items") or []:
                    if item.get("id") and item.get("available", True):
                        ids.append(item["id"])
                pg = data.get("pagination") or {}
                cursor = pg.get("next_cursor")
                if not (cursor and pg.get("has_more")):
                    break
        except Exception as e:
            _log("warning", "playlist API failed: %s: %s", type(e).__name__, e)
            return []
        if not ids:
            return []
        _log(
            "info",
            "playlist() OK via media API in %.1fs got %d items (%s)",
            time.monotonic() - t0,
            len(ids),
            list_id,
        )
        return ids[:limit]

    async def _api_search(self, query: str, t0: float):
        """Resolve a search query through the Media API (/v1/search)."""
        if self._api_search_disabled or not API_URL:
            return None
        try:
            headers = {"accept": "application/json"}
            if API_KEY:
                headers["x-api-key"] = API_KEY
            session = await self._get_http_session()
            async with session.post(
                f"{API_URL}/v1/search",
                json={"q": query, "limit": 5},
                headers=headers,
                timeout=aiohttp.ClientTimeout(total=6),
            ) as resp:
                if resp.status == 404:
                    self._api_search_disabled = True
                    return None
                if resp.status != 200:
                    _log("warning", "media API search HTTP %s: falling back", resp.status)
                    return None
                payload = await resp.json(content_type=None)
        except Exception as e:
            _log("warning", "media API search failed: %s: %s", type(e).__name__, e)
            return None

        results = (payload.get("results") if isinstance(payload, dict) else None) or []
        if not results:
            return None
        item = results[0]
        vidid = item.get("id")
        if not vidid:
            return None
        duration_sec = item.get("duration") or 0
        track_details = {
            "title": item.get("title") or vidid,
            "link": item.get("url") or f"{self.base}{vidid}",
            "vidid": vidid,
            "duration_min": seconds_to_min(duration_sec) if duration_sec else None,
            "thumb": (
                item.get("thumbnail") or f"https://i.ytimg.com/vi/{vidid}/hq720.jpg"
            ).split("?")[0],
            "uploader": item.get("channel"),
        }
        _log(
            "info",
            "track() OK via media API in %.1fs title=%s vidid=%s",
            time.monotonic() - t0,
            track_details["title"][:40],
            vidid,
        )
        return track_details, vidid

    @alru_cache(maxsize=128)
    async def track(self, link: str, videoid: bool | str = None):
        _log("info", "track() link=%s videoid=%s", link[:80], videoid)
        t0 = time.monotonic()
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]

        def _item_is_live(item: dict) -> bool:
            dur = str(item.get("duration") or "").strip().lower()
            if (not dur) or dur in ("none", "live", "0:00", "00:00"):
                return True
            vc = str(item.get("viewCount") or "").lower()
            return "watching" in vc

        if link.startswith("http://") or link.startswith("https://"):
            vid = self._extract_video_id(link)
            is_live_url = "/live/" in link.lower()
            if vid:
                # 1) Exact-ID metadata lookup via VideosSearch
                try:
                    results = VideosSearch(vid, limit=3, timeout=_YT_SEARCH_TIMEOUT)
                    search_result = await asyncio.wait_for(
                        results.next(), timeout=_YT_SEARCH_TIMEOUT + 5
                    )
                    items = search_result.get("result", [])
                    exact = next((it for it in items if it.get("id") == vid), None)
                    if exact:
                        _chan = exact.get("channel")
                        _live = is_live_url or _item_is_live(exact)
                        track_details = {
                            "title": exact["title"],
                            "link": f"{self.base}{vid}",
                            "vidid": vid,
                            "duration_min": None if _live else exact.get("duration"),
                            "is_live": _live,
                            "thumb": exact["thumbnails"][0]["url"].split("?")[0],
                            "uploader": (
                                _chan.get("name") if isinstance(_chan, dict) else _chan
                            ),
                        }
                        _log(
                            "info",
                            "track() URL exact OK vidid=%s live=%s in %.1fs",
                            vid,
                            _live,
                            time.monotonic() - t0,
                        )
                        return track_details, vid
                except Exception as url_err:
                    _log(
                        "warning",
                        "track() URL VideosSearch failed for %s: %s",
                        vid,
                        url_err,
                    )

                # 2) Fallback via YouTube oEmbed (no cookies, no yt-dlp)
                odata = await self._oembed_info(vid)
                track_details = {
                    "title": odata.get("title")
                    or (f"Live Stream ({vid})" if is_live_url else vid),
                    "link": f"{self.base}{vid}",
                    "vidid": vid,
                    "duration_min": None,
                    "is_live": is_live_url,
                    "thumb": odata.get("thumbnail_url")
                    or f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
                    "uploader": odata.get("author_name"),
                }
                _log("info", "track() URL resolved via oEmbed vidid=%s", vid)
                return track_details, vid

            raise ValueError(f"Could not extract YouTube video ID from URL: {link[:80]}")

        # Search query: try Media API first, then VideosSearch
        api_details = await self._api_search(link, t0)
        if api_details:
            return api_details

        try:
            _log("info", "track() search query, trying VideosSearch...")
            wants_live = bool(
                re.search(r"\b(live|24/7|24x7|livestream|radio)\b", link, re.I)
            )
            search_limit = 8 if wants_live else 1
            items = []
            for variant in _query_variants(link):
                results = VideosSearch(
                    variant, limit=search_limit, timeout=_YT_SEARCH_TIMEOUT
                )
                search_result = await asyncio.wait_for(
                    results.next(), timeout=_YT_SEARCH_TIMEOUT + 5
                )
                items = search_result.get("result", [])
                if items:
                    if variant != link:
                        _log(
                            "info",
                            "track() VideosSearch recovered after trim %r -> %r",
                            link[:60],
                            variant[:60],
                        )
                    break
            if not items:
                raise Exception(f"no search results found for: {link[:80]}")

            result = items[0]
            if wants_live:
                live_hit = next((it for it in items if _item_is_live(it)), None)
                if live_hit:
                    result = live_hit
            _is_live = _item_is_live(result)
            title = result["title"]
            duration_min = None if _is_live else result.get("duration")
            vidid = result["id"]
            yturl = result["link"]
            thumbnail = result["thumbnails"][0]["url"].split("?")[0]
            _chan = result.get("channel")
            track_details = {
                "title": title,
                "link": yturl,
                "vidid": vidid,
                "duration_min": duration_min,
                "is_live": _is_live,
                "thumb": thumbnail,
                "uploader": _chan.get("name") if isinstance(_chan, dict) else _chan,
            }
            _log(
                "info",
                "track() OK via VideosSearch in %.1fs title=%s vidid=%s",
                time.monotonic() - t0,
                title[:40],
                vidid,
            )
            return track_details, vidid
        except Exception as e:
            _log(
                "error",
                "track() FAILED after %.1fs for: %s err=%s",
                time.monotonic() - t0,
                link[:80],
                e,
            )
            try:
                await notify_owner("Youtube.track", e, f"query={link[:80]}")
            except Exception:
                pass
            raise

    @alru_cache(maxsize=64)
    async def formats(self, link: str, videoid: bool | str = None):
        """API-only mode does not enumerate local yt-dlp formats."""
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        return [], link

    @alru_cache(maxsize=64)
    async def slider(
        self,
        link: str,
        query_type: int,
        videoid: bool | str = None,
    ):
        _log(
            "info",
            "slider() link=%s query_type=%s videoid=%s",
            link[:80],
            query_type,
            videoid,
        )
        t0 = time.monotonic()
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        try:
            a = VideosSearch(link, limit=10, timeout=_YT_SEARCH_TIMEOUT)
            search_result = await asyncio.wait_for(
                a.next(), timeout=_YT_SEARCH_TIMEOUT + 5
            )
            result = search_result.get("result")
            if not result or len(result) <= query_type:
                raise Exception("insufficient search results for slider")
            title = result[query_type]["title"]
            duration_min = result[query_type]["duration"]
            vidid = result[query_type]["id"]
            thumbnail = result[query_type]["thumbnails"][0]["url"].split("?")[0]
            _log("info", "slider() OK in %.1fs title=%s", time.monotonic() - t0, title[:40])
            return title, duration_min, thumbnail, vidid
        except asyncio.TimeoutError:
            _log("error", "slider() TIMEOUT after %.1fs", time.monotonic() - t0)
            raise
        except Exception as e:
            _log("error", "slider() FAILED: %s", e)
            raise

    async def download(
        self,
        link: str,
        mystic,
        video: bool | str = None,
        videoid: bool | str = None,
        songaudio: bool | str = None,
        songvideo: bool | str = None,
        format_id: bool | str = None,
        title: bool | str = None,
    ) -> tuple[str, bool]:
        """Download audio (MP3) or video (MP4) exclusively via the Music API."""
        _log(
            "info",
            "download() link=%s videoid=%s video=%s songaudio=%s songvideo=%s",
            link[:80],
            videoid,
            video,
            songaudio,
            songvideo,
        )
        t0 = time.monotonic()
        if videoid:
            link = self.base + link

        try:
            if not API_URL or not API_KEY:
                raise RuntimeError("MEDIA_API_URL or MEDIA_API_KEY is not configured")

            api_mtype = "video" if (video or songvideo) else "audio"
            api_file = await self._api_download(link, media_type=api_mtype)
            if not api_file:
                raise RuntimeError(f"Music API {api_mtype} download failed for {link[:80]}")

            _log(
                "info",
                "download() COMPLETED via Music API in %.1fs -> %s",
                time.monotonic() - t0,
                api_file,
            )
            return api_file, True
        except Exception as e:
            elapsed = time.monotonic() - t0
            _log("error", "download() FAILED after %.1fs err=%s", elapsed, e)
            try:
                asyncio.get_running_loop().create_task(
                    notify_owner(
                        "Youtube.download",
                        e,
                        f"link={link[:80]} elapsed={elapsed:.1f}s video={video}",
                    )
                )
            except Exception:
                pass
            raise