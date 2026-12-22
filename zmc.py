import asyncio
import json
import logging
import os
import signal
import sys
import time
import io
import socket
import aiohttp
import urllib.parse
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
import pychromecast

load_dotenv()
logging.basicConfig(level=logging.WARNING)
logger = logging.getLogger("ZazzConsole")

app = FastAPI()
app.mount("/receiver", StaticFiles(directory="receiver"), name="receiver")
app.mount("/static", StaticFiles(directory="static"), name="static")

# --- CONFIGURATION ---
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ZMC_APP_ID = os.getenv("ZMC_APP_ID", "")
LOCAL_SXM_PROXY = os.getenv("LOCAL_SXM_PROXY", "http://127.0.0.1:9999")
SERVER_IP = os.getenv("SERVER_IP", "127.0.0.1")
FASTAPI_PORT = int(os.getenv("FASTAPI_PORT", "8080"))
SXM_PROXY_HOST = os.getenv("SXM_PROXY_HOST", "127.0.0.1")
SXM_PROXY_PORT = os.getenv("SXM_PROXY_PORT", "9999")
ZMS2_LOCK_URL = os.getenv("ZMS2_LOCK_URL", "")
DEFAULT_CHANNEL = os.getenv("DEFAULT_CHANNEL", "")
CHANNELS_FILE = os.getenv("CHANNELS_FILE", os.path.join(BASE_DIR, "channels.json"))
FAVORITES_FILE = os.getenv("FAVORITES_FILE", os.path.join(BASE_DIR, "favorites.json"))
IDLE_IMAGE = os.getenv("IDLE_IMAGE", "/static/zmc.ico")
IGNORED_DEVICES = [d.strip() for d in os.getenv("IGNORED_DEVICES", "").split(",") if d.strip()]
NO_VOLUME_MODELS = [m.strip() for m in os.getenv("NO_VOLUME_MODELS", "Google TV Streamer").split(",") if m.strip()]
METADATA_LAG_SEC = int(os.getenv("METADATA_LAG_SEC", "27"))
# ---------------------

class ZmcStatusListener:
    def new_cast_status(self, status):
        pass

class ZazzOrchestrator:
    def __init__(self):
        self.loop = None
        self.devices = {}
        self.channels = []
        self.favorites = []
        self.active_channel = DEFAULT_CHANNEL
        self.is_playing = False 
        self.current_target = None
        self.metadata = {
            "title": "Idle", "artist": "", "album": "",
            "release_year": "", "author": "",
            "art_url": IDLE_IMAGE, "show_title": "", "channel_name": "Ready to Stream",
            "channel_number": "", "is_playing": False,
            "target": ""
        }
        self.connected_clients = set()
        self.proxy_process = None
        self.proxy_lock = asyncio.Lock()
        self.pending_metadata = None
        self.last_metadata_update = 0
        self.error_registry = {}
        self.failure_threshold = 3
        self.active_streams = {}  # Tracks background ffmpeg handles per target device

    async def toggle_zms2_home_mode(self, active: bool):
        if not ZMS2_LOCK_URL:
            return
        async with aiohttp.ClientSession() as session:
            try:
                async with session.post(ZMS2_LOCK_URL, json={"active": active}, timeout=3) as resp:
                    if resp.status == 200:
                        logger.warning(f"ZMS2 Home Mode synchronized: {active}")
            except Exception as e:
                logger.warning(f"Failed to sync state with ZMS2: {e}")

    def load_channels(self):
        try:
            if os.path.exists(CHANNELS_FILE):
                with open(CHANNELS_FILE, "r") as f:
                    self.channels = json.load(f)
                    logger.info(f"Loaded {len(self.channels)} channels.")
        except Exception:
            logger.error("Channel load failed.")

    def load_favorites(self):
        try:
            if os.path.exists(FAVORITES_FILE):
                with open(FAVORITES_FILE, "r") as f:
                    data = json.load(f)
                if isinstance(data, list):
                    self.favorites = [
                        {
                            "id": str(item["id"]).strip(),
                            "label": str(item.get("label") or item["id"]).strip(),
                            "icon": str(item.get("icon") or IDLE_IMAGE).strip(),
                        }
                        for item in data
                        if isinstance(item, dict) and item.get("id")
                    ]
                    logger.info(f"Loaded {len(self.favorites)} favorites.")
                else:
                    logger.error("Favorites file must contain a JSON array.")
            else:
                self.favorites = []
                logger.info(f"No favorites file found at {FAVORITES_FILE}; Favorites grid will be empty.")
        except Exception as e:
            self.favorites = []
            logger.error(f"Favorites load failed: {e}")

    async def _wait_for_wan_dns(self, max_wait: float = 60.0, interval: float = 2.0) -> bool:
        """Polls WAN DNS / connectivity before launching upstream proxy."""
        start = time.time()
        while time.time() - start < max_wait:
            try:
                # Resolve SiriusXM endpoint via thread to avoid blocking loop
                await asyncio.to_thread(socket.getaddrinfo, "player.siriusxm.com", 443)
                return True
            except Exception as e:
                logger.warning(f"ZMC: Waiting for WAN DNS resolution (player.siriusxm.com): {e}")
                await asyncio.sleep(interval)
        logger.error(f"ZMC: DNS resolution timed out after {max_wait}s")
        return False

    async def _stop_proxy_process(self):
        if self.proxy_process:
            pid = self.proxy_process.pid
            try:
                try:
                    pgid = os.getpgid(pid)
                except ProcessLookupError:
                    pgid = None

                if pgid is not None:
                    os.killpg(pgid, signal.SIGTERM)
                elif self.proxy_process.returncode is None:
                    self.proxy_process.terminate()

                if self.proxy_process.returncode is None:
                    try:
                        await asyncio.wait_for(self.proxy_process.wait(), timeout=3.0)
                    except asyncio.TimeoutError:
                        if pgid is not None:
                            try:
                                os.killpg(pgid, signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                        else:
                            self.proxy_process.kill()
                        await self.proxy_process.wait()
                elif pgid is not None:
                    # Parent exited early; ensure any child workers in its group are dead
                    await asyncio.sleep(0.2)
                    try:
                        os.killpg(pgid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
            except ProcessLookupError:
                pass
            except Exception as e:
                logger.error(f"ZMC: Error stopping SXM proxy process: {e}")
            finally:
                self.proxy_process = None

    async def start_proxy(self):
        async with self.proxy_lock:
            await self._stop_proxy_process()

            # Ensure WAN DNS is ready before spawning proxy
            dns_ok = await self._wait_for_wan_dns(max_wait=30.0)
            if not dns_ok:
                logger.error("ZMC: Outbound DNS not ready; attempting proxy launch anyway.")

            env = os.environ.copy()
            env["PYTHONUNBUFFERED"] = "1"
            env["SXM_USERNAME"] = os.getenv("SXM_USER", "")
            env["SXM_PASSWORD"] = os.getenv("SXM_PASS", "")
            venv_sxm = os.path.join(os.path.dirname(sys.executable), "sxm")
            sxm_bin = os.getenv("SXM_BIN") or (venv_sxm if os.path.exists(venv_sxm) else "sxm")
            self.proxy_process = await asyncio.create_subprocess_exec(
                sxm_bin, "server", "--port", SXM_PROXY_PORT, "--host", SXM_PROXY_HOST,
                env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                start_new_session=True
            )

            async def pipe_logs(stream):
                while True:
                    line = await stream.readline()
                    if not line:
                        break
                    msg = line.decode("utf-8", errors="replace").rstrip()
                    if not msg:
                        continue
                    lower = msg.lower()
                    if any(k in lower for k in ("error", "warning", "warn", "critical", "traceback", "exception", "already in use", "failed", "listening", "running on", "started", "auth", "login", "shutdown", "exiting")):
                        logger.warning(f"SXM: {msg}")
                    else:
                        logger.info(f"SXM: {msg}")
            asyncio.create_task(pipe_logs(self.proxy_process.stdout))

            # Wait for proxy to authenticate and bind port 9999 instead of a fixed 3s sleep
            ready = await self.check_proxy_health(channel=self.active_channel, retries=15, delay=1.0)
            if ready:
                logger.warning("ZMC: sxm-server proxy is ready on port 9999.")
            else:
                logger.error("ZMC: sxm-server proxy failed to become ready during startup wait window.")

    async def restart_proxy(self):
        logger.warning("ZMC: Restarting sxm-server proxy...")
        await self.start_proxy()
        # Verify proxy recovery
        return await self.check_proxy_health(channel=self.active_channel, retries=5, delay=2.0)

    def _get_probe_channel(self, channel: str = None) -> str:
        if channel:
            return channel
        if self.active_channel:
            return self.active_channel
        if self.channels and self.channels[0].get("id"):
            return self.channels[0]["id"]
        return ""

    async def check_proxy_health(self, channel: str = None, retries: int = 1, delay: float = 1.0) -> bool:
        test_channel = self._get_probe_channel(channel)
        if test_channel:
            url = f"{LOCAL_SXM_PROXY}/api/channels/{test_channel}/live.m3u8"
            probe_path = f"/api/channels/{test_channel}/live.m3u8"
        else:
            url = f"{LOCAL_SXM_PROXY}/api/channels/"
            probe_path = "/api/channels/"
        for attempt in range(1, retries + 1):
            if not self.proxy_process or self.proxy_process.returncode is not None:
                logger.warning(f"ZMC: sxm-server process is not running (attempt {attempt}/{retries})")
                return False
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url, timeout=4.0) as resp:
                        if resp.status == 200:
                            return True
                        logger.warning(f"ZMC: Proxy probe returned status {resp.status} for {probe_path} (attempt {attempt}/{retries})")
            except Exception as e:
                logger.warning(f"ZMC: Proxy probe failed ({e}) (attempt {attempt}/{retries})")

            if attempt < retries:
                await asyncio.sleep(delay)
        return False

    async def ensure_proxy_ready(self, channel: str = None) -> bool:
        """Verifies upstream proxy is healthy; auto-restarts proxy if failing or unauthenticated."""
        test_channel = self._get_probe_channel(channel)
        if await self.check_proxy_health(channel=test_channel, retries=1):
            return True

        logger.warning("ZMC: Upstream SXM proxy unhealthy or returning 5xx. Triggering auto-recovery...")
        recovered = await self.restart_proxy()
        if recovered:
            logger.warning("ZMC: Upstream SXM proxy auto-recovery successful.")
            return True
        else:
            logger.error("ZMC: Upstream SXM proxy auto-recovery failed.")
            return False

    def get_sorted_device_names(self):
        groups = sorted([name for name, c in self.devices.items() if getattr(c, 'cast_type', '') == 'group'])
        singles = sorted([name for name, c in self.devices.items() if getattr(c, 'cast_type', '') != 'group'])
        return groups + singles

    def _connect_device(self, cast):
        try:
            cast.wait(timeout=5)
        except Exception:
            logger.warning(f"Initial background connection to {cast.name} timed out.")

    def add_cast(self, cast):
        if cast.name in IGNORED_DEVICES:
            return
            
        if cast.name not in self.devices: 
            self.devices[cast.name] = cast
            if cast.name not in self.error_registry:
                self.error_registry[cast.name] = 0
            
            listener = ZmcStatusListener()
            cast.register_status_listener(listener)
            
            if self.loop and not self.loop.is_closed():
                asyncio.run_coroutine_threadsafe(asyncio.to_thread(self._connect_device, cast), self.loop)
                asyncio.run_coroutine_threadsafe(self.broadcast_device_list(), self.loop)

    async def discover_devices(self):
        pychromecast.get_chromecasts(blocking=False, callback=lambda c: self.add_cast(c))

    async def device_pruner(self):
        while True:
            await asyncio.sleep(60)
            removed = False
            for name in list(self.devices.keys()):
                if self.error_registry.get(name, 0) >= self.failure_threshold:
                    self.devices.pop(name, None)
                    removed = True
            if removed:
                await self.broadcast_device_list()
        
    async def play_sxm(self, target_name, channel_id=None):
        if channel_id:
            self.active_channel = channel_id
        cast = self.devices.get(target_name)
        
        error_count = self.error_registry.get(target_name, 0)
        if error_count >= self.failure_threshold:
            logger.error(f"Execution aborted: {target_name} is quarantined with {error_count} faults.")
            return False

        if not cast:
            return False

        # Pre-stream auto-healing check: guarantee sxm-server proxy is healthy & authenticated
        proxy_ready = await self.ensure_proxy_ready(self.active_channel)
        if not proxy_ready:
            logger.error(f"Execution aborted: SXM proxy not ready for channel {self.active_channel}.")
            return False
        
        try:
            await asyncio.to_thread(cast.wait)
            cast.socket_client.receiver_controller.launch_app(ZMC_APP_ID)
            
            for _ in range(15):
                await asyncio.sleep(1)
                if cast.app_id == ZMC_APP_ID:
                    break
            await asyncio.sleep(2)
            
            self.is_playing = True
            self.current_target = target_name
            self.metadata["is_playing"] = True
            self.metadata["target"] = target_name
            await self.broadcast_metadata() 
            
            # Explicitly append target name as a query param so the streaming route maps the socket back to the device
            stream_url = f"http://{SERVER_IP}:{FASTAPI_PORT}/stream.aac?target={urllib.parse.quote(target_name)}"
            load_msg = {
                "type": "LOAD", "requestId": int(time.time()), "autoplay": True, "currentTime": 0,
                "media": {
                    "contentId": stream_url, "streamType": "LIVE", "contentType": "application/x-mpegurl",
                    "metadata": {
                        "metadataType": 3, "title": self.metadata['title'], "artist": self.metadata['artist'],
                        "images": [{"url": self.metadata['art_url']}]
                    }
                }
            }
            await asyncio.to_thread(cast.media_controller.send_message, load_msg)
            
            self.error_registry[target_name] = 0
            await self.toggle_zms2_home_mode(True)
            return True

        except Exception as e:
            self.error_registry[target_name] = error_count + 1
            logger.error(f"Fault recorded on {target_name} ({self.error_registry[target_name]}/{self.failure_threshold}): {e}")
            return False

    async def stop_sxm(self, target_name):
        # 1. Instantly update state to block any incoming reconnect requests at /stream.aac
        self.is_playing = False
        target_to_stop = target_name or self.current_target
        self.current_target = None
        self.metadata = {
            "title": "Idle", "artist": "", "album": "", "release_year": "", "author": "", "art_url": IDLE_IMAGE, 
            "show_title": "", "channel_name": "Ready to Stream", "channel_number": "", "is_playing": False,
            "target": ""
        }
        await self.broadcast_metadata()
        await self.broadcast_volumes([])
        await self.toggle_zms2_home_mode(False)

        # 2. Issue formal protocol STOP and QUIT commands before severing the audio pipe
        targets_to_stop = set()
        for t in [target_name, target_to_stop, getattr(self, 'current_target', None)]:
            if t:
                targets_to_stop.add(t)
                targets_to_stop.add(t.strip())

        for t in targets_to_stop:
            cast = self.devices.get(t)
            if cast: 
                try:
                    await asyncio.to_thread(cast.media_controller.stop)
                    await asyncio.to_thread(cast.quit_app)
                except Exception as e:
                    error_count = self.error_registry.get(t, 0)
                    self.error_registry[t] = error_count + 1
                    logger.warning(f"Fault recorded on teardown for {t}: {e}")

        # 3. Force terminate any dangling stream transcoder bound to this device layout cleanly
        procs_to_terminate = []
        for t in targets_to_stop:
            if t in self.active_streams:
                procs_to_terminate.append(self.active_streams.pop(t))
        for t, p in list(self.active_streams.items()):
            procs_to_terminate.append(self.active_streams.pop(t))

        for proc in procs_to_terminate:
            if proc:
                try:
                    proc.terminate()
                    await proc.wait()
                    logger.warning(f"Forcefully terminated background media stream process")
                except Exception as e:
                    logger.error(f"Failed to cleanly terminate stream process: {e}")

        return True

    async def _fetch_deep_metadata(self, session: aiohttp.ClientSession, artist: str, title: str):
        if not artist or not title or artist.lower() == "unknown" or title.lower() == "unknown":
            return "", ""
            
        try:
            headers = {"User-Agent": "ZazzBotMediaConsole/0.72.0 ( https://github.com/Wraithage/zazzbot-media-console )"}
            query = f'artist:"{artist}" AND recording:"{title}"'
            url_search = f"https://musicbrainz.org/ws/2/recording/?query={urllib.parse.quote(query)}&fmt=json"
            
            mbid = None
            year = ""
            
            async with session.get(url_search, headers=headers, timeout=4) as resp:
                if resp.status == 200:
                    res = await resp.json()
                    recordings = res.get("recordings", [])
                    if recordings:
                        match = recordings[0]
                        mbid = match.get("id")
                        
                        rel_date = match.get("first-release-date") or ""
                        if rel_date and len(rel_date) >= 4:
                            year = rel_date[:4]
            
            if not mbid:
                return year, ""
                
            await asyncio.sleep(1.1)
            
            url_lookup = f"https://musicbrainz.org/ws/2/recording/{mbid}?inc=artist-rels+work-rels+work-level-rels&fmt=json"
            async with session.get(url_lookup, headers=headers, timeout=4) as resp:
                if resp.status == 200:
                    lookup_res = await resp.json()
                    author_set = set()
                    valid_types = ["writer", "composer", "lyricist"]
                    
                    relations = lookup_res.get("relations", [])
                    for rel in relations:
                        if rel.get("target-type") == "artist" and rel.get("type") in valid_types:
                            artist_name = rel.get("artist", {}).get("name")
                            if artist_name:
                                author_set.add(artist_name)
                                
                        elif rel.get("target-type") == "work":
                            work = rel.get("work", {})
                            work_rels = work.get("relations", [])
                            
                            for w_rel in work_rels:
                                if w_rel.get("target-type") == "artist":
                                    w_type = w_rel.get("type", "")
                                    if w_type in valid_types:
                                        artist_name = w_rel.get("artist", {}).get("name")
                                        if artist_name:
                                            author_set.add(artist_name)
                    
                    author = ", ".join(sorted(list(author_set)))
                    return year, author
                    
        except Exception as e:
            logger.warning(f"MusicBrainz extraction error: {e}")
            
        return "", ""

    async def metadata_poller(self):
        await asyncio.sleep(5) 
        async with aiohttp.ClientSession() as session:
            while True:
                if self.is_playing:
                    try:
                        url = f"{LOCAL_SXM_PROXY}/api/channels/{self.active_channel}/now-playing/"
                        async with session.get(url, timeout=5) as resp:
                            if resp.status == 200:
                                data = await resp.json()
                                new_title = data.get('title')
                                if new_title and new_title != self.metadata.get('title'):
                                    should_update = False
                                    played_at_ms = data.get('played_at_ms')
                                    if isinstance(played_at_ms, (int, float)):
                                        should_update = (time.time() * 1000) - played_at_ms >= METADATA_LAG_SEC * 1000
                                    else:
                                        if self.pending_metadata != new_title:
                                            self.pending_metadata = new_title
                                            self.last_metadata_update = time.time()
                                        elif time.time() - self.last_metadata_update >= 5.0:
                                            should_update = True
                                    if should_update:
                                        self.pending_metadata = new_title
                                        self.last_metadata_update = time.time()
                                        images = data.get('images') or []
                                        if images:
                                            best_img = max(images, key=lambda img: (img.get('width') or 0) * (img.get('height') or 0))
                                            raw_art = best_img.get('url')
                                        else:
                                            raw_art = data.get('art_url')
                                        proxied_art = f"http://{SERVER_IP}:{FASTAPI_PORT}/proxy_art?url={raw_art}" if raw_art else IDLE_IMAGE
                                        
                                        artist = data.get('artist', "SiriusXM")
                                        album = data.get('album', "")
                                        
                                        year, author = await self._fetch_deep_metadata(session, artist, new_title)
                                        
                                        self.metadata = {
                                            "title": new_title, 
                                            "artist": artist, 
                                            "album": album,
                                            "release_year": year,
                                            "author": author,
                                            "art_url": proxied_art, 
                                            "show_title": data.get('show_title') or "", 
                                            "channel_name": data.get('channel_name') or next((c.get('name', "") for c in self.channels if c.get('id') == self.active_channel), ""), 
                                            "channel_number": data.get('channel_number') or next((c.get('num', "") for c in self.channels if c.get('id') == self.active_channel), ""),
                                            "is_playing": True,
                                            "target": self.current_target or ""
                                        }
                                        await self.broadcast_metadata()
                    except Exception:
                        pass
                await asyncio.sleep(3)

    async def volume_poller(self):
        while True:
            await asyncio.sleep(2)
            if not self.is_playing:
                continue

            target_cast = self.devices.get(self.current_target)
            is_group_cast = getattr(target_cast, 'cast_type', '') == 'group' if target_cast else False

            active_vols = []
            for name, cast in self.devices.items():
                model_name = ""
                try:
                    if hasattr(cast, 'cast_info') and cast.cast_info:
                        model_name = cast.cast_info.model_name
                    else:
                        model_name = getattr(cast, 'model_name', '')
                except Exception:
                    pass

                if any(forbidden in model_name for forbidden in NO_VOLUME_MODELS): 
                    continue

                is_group = getattr(cast, 'cast_type', '') == 'group'
                if is_group and name == self.current_target:
                    continue

                should_show = False
                if self.current_target == name:
                    should_show = True
                elif cast.app_id == ZMC_APP_ID:
                    should_show = True
                elif is_group_cast and not cast.is_idle:
                    should_show = True

                if should_show:
                    try:
                        vol = cast.status.volume_level if cast.status else None
                        if vol is not None:
                            active_vols.append({"name": name, "level": vol})
                    except Exception:
                        pass

            await self.broadcast_volumes(active_vols)

    async def broadcast_metadata(self):
        if self.connected_clients:
            payload = json.dumps({"type": "metadata", "data": self.metadata})
            clients = list(self.connected_clients)
            await asyncio.gather(*[c.send_text(payload) for c in clients], return_exceptions=True)

    async def broadcast_device_list(self):
        if self.connected_clients:
            payload = json.dumps({"type": "devices", "data": self.get_sorted_device_names()})
            clients = list(self.connected_clients)
            await asyncio.gather(*[c.send_text(payload) for c in clients], return_exceptions=True)

    async def broadcast_volumes(self, vols):
        if self.connected_clients:
            payload = json.dumps({"type": "volumes", "data": vols})
            clients = list(self.connected_clients)
            await asyncio.gather(*[c.send_text(payload) for c in clients], return_exceptions=True)

orchestrator = ZazzOrchestrator()

@app.on_event("startup")
async def startup_event():
    orchestrator.loop = asyncio.get_running_loop()
    orchestrator.load_channels()
    orchestrator.load_favorites()
    await orchestrator.start_proxy()
    asyncio.create_task(orchestrator.discover_devices())
    asyncio.create_task(orchestrator.metadata_poller())
    asyncio.create_task(orchestrator.volume_poller())
    asyncio.create_task(orchestrator.device_pruner())

@app.on_event("shutdown")
async def shutdown_event():
    await orchestrator._stop_proxy_process()

# --- PWA SUPPORT ROUTES ---
@app.get("/manifest.json")
async def get_manifest():
    return FileResponse(os.path.join(BASE_DIR, "static", "manifest.json"))

@app.get("/sw.js")
async def get_sw():
    return FileResponse(os.path.join(BASE_DIR, "static", "sw.js"))

@app.get("/favicon.ico")
async def get_favicon():
    return FileResponse(os.path.join(BASE_DIR, "static", "zmc.ico"))
# --------------------------

@app.get("/api/channels")
async def get_channels():
    return JSONResponse(orchestrator.channels)

@app.get("/api/favorites")
async def get_favorites():
    return JSONResponse(orchestrator.favorites)

@app.get("/proxy_art")
async def proxy_art(url: str):
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(url, ssl=False, timeout=10) as resp:
                if resp.status != 200:
                    return JSONResponse({"status": "error"}, status_code=resp.status)
                return StreamingResponse(io.BytesIO(await resp.read()), media_type=resp.content_type)
        except Exception as e:
            return JSONResponse({"status": "error", "message": str(e)}, status_code=500)

@app.get("/stream.aac")
async def stream_audio(request: Request):
    # Gatekeeper: Immediately reject reconnect attempts if playback was explicitly stopped
    if not orchestrator.is_playing:
        return JSONResponse({"status": "error", "message": "Playback is stopped"}, status_code=403)

    target = request.query_params.get("target", orchestrator.current_target or "unknown")

    # Ensure proxy is alive and serving before spawning ffmpeg
    proxy_ok = await orchestrator.ensure_proxy_ready(orchestrator.active_channel)
    if not proxy_ok:
        logger.error("ZMC: Stream handler cannot start ffmpeg: upstream SXM proxy not available.")
        return JSONResponse({"status": "error", "message": "SXM proxy unavailable"}, status_code=503)

    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-i", f"{LOCAL_SXM_PROXY}/api/channels/{orchestrator.active_channel}/live.m3u8",
        "-c:a", "copy",
        "-flush_packets", "1",
        "-f", "adts",
        "pipe:1"
    ]
    proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    
    # Store the tracking reference inside our orchestrator list map
    orchestrator.active_streams[target] = proc

    async def generate():
        try:
            while True:
                if await request.is_disconnected():
                    break
                chunk = await proc.stdout.read(8192)
                if not chunk:
                    break
                yield chunk
        finally:
            # Clean context verification block with aggressive reaping
            orchestrator.active_streams.pop(target, None)
            if proc.returncode is None:
                try:
                    logger.warning(f"ZMC: Tearing down ffmpeg stream (PID {proc.pid})")
                    proc.terminate()
                    # Give ffmpeg 2 seconds to close its loops gracefully
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    logger.error(f"ZMC: ffmpeg (PID {proc.pid}) refused to exit via SIGTERM. Issuing SIGKILL.")
                    try:
                        proc.kill()
                        await proc.wait()
                    except Exception as e:
                        logger.error(f"ZMC: Failed to kill process: {e}")
                except Exception as e:
                    logger.error(f"ZMC: Exception during stream process cleanup: {e}")

    headers = {
        "Accept-Ranges": "none",
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Connection": "keep-alive"
    }
    return StreamingResponse(generate(), media_type="audio/aac", headers=headers)

@app.post("/api/zmc/notify")
async def receive_zms2_notification(request: Request):
    data = await request.json()
    if orchestrator.connected_clients:
        payload = json.dumps({"type": "discord_alert", "data": data})
        clients = list(orchestrator.connected_clients)
        await asyncio.gather(*[c.send_text(payload) for c in clients], return_exceptions=True)
    return {"status": "received"}

@app.get("/")
async def get():
    return HTMLResponse(dashboard_html)

@app.get("/devices")
async def get_devices():
    return JSONResponse(content=orchestrator.get_sorted_device_names())

@app.get("/current_metadata")
async def current_metadata():
    return JSONResponse(content=orchestrator.metadata)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    orchestrator.connected_clients.add(websocket)
    try:
        await websocket.send_text(json.dumps({"type": "metadata", "data": orchestrator.metadata}))
        await websocket.send_text(json.dumps({"type": "devices", "data": orchestrator.get_sorted_device_names()}))
        while True: 
            data = await websocket.receive_text()
            try:
                msg = json.loads(data)
                if msg.get("type") == "set_volume":
                    target = msg.get("target")
                    level = msg.get("level")
                    cast = orchestrator.devices.get(target)
                    if cast:
                        await asyncio.to_thread(cast.set_volume, float(level))
            except Exception as e:
                logger.error(f"WS receive error: {e}")
    except Exception:
        pass
    finally:
        if websocket in orchestrator.connected_clients:
            orchestrator.connected_clients.remove(websocket)

@app.post("/play")
async def play(data: dict):
    await orchestrator.play_sxm(data.get("target"), data.get("channel"))
    return {"status": "success"}

@app.post("/stop")
async def stop(data: dict):
    await orchestrator.stop_sxm(data.get("target"))
    return {"status": "success"}

dashboard_html = """<!DOCTYPE html><html><head><title>ZazzBot Media Console</title>
<link rel="manifest" href="/manifest.json">
<meta name="theme-color" content="#00aaff">
<link rel="icon" href="/favicon.ico" type="image/x-icon">
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin><link href="https://fonts.googleapis.com/css2?family=Michroma&display=swap" rel="stylesheet"><style>body{background:#0c0c0c;color:#e0e0e0;font-family:'Segoe UI',sans-serif;margin:0;min-height:100vh;display:flex;flex-direction:column;align-items:center;padding-top:40px}.main-branding{font-family:'Michroma',sans-serif;color:#555;font-size:28px;margin-bottom:40px;text-transform:uppercase;letter-spacing:4px}#mainContainer{width:95%;max-width:2300px;border:2px solid #333;border-radius:20px;padding:50px;position:relative;background:#111;box-sizing:border-box}.global-legend{position:absolute;top:-12px;left:50%;transform:translateX(-50%);background:#0c0c0c;padding:0 20px;font-size:12px;color:#555;letter-spacing:2px;text-transform:uppercase;font-weight:bold}h2.section-header{color:#555;text-transform:uppercase;font-size:12px;letter-spacing:2px;margin-bottom:25px;text-align:center}hr{border:0;border-top:1px solid #222;margin:40px 0}.player-wrapper{display:flex;justify-content:center;align-items:center;gap:60px;margin-bottom:20px;width:100%}.text-block{display:flex;flex-direction:column;width:550px;box-sizing:border-box}.left-align{text-align:left}.right-align{text-align:right}#channel_name{font-size:18px;font-weight:800;color:#00aaff;margin-bottom:15px;text-transform:uppercase;letter-spacing:1px}#title, #album_title{font-size:36px;font-weight:bold;margin:0;color:#fff;line-height:1.2;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}#artist{font-size:22px;color:#ccc;margin-top:8px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.deep-sub{font-size:22px;color:#ccc;margin-top:8px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}#song_author{font-size:16px;color:#888;margin-top:8px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.art-block{width:260px;height:260px;background:#000;border-radius:12px;border:1px solid #333;display:flex;overflow:hidden;flex-shrink:0}#art{width:100%;height:100%;object-fit:cover}.stop-btn{margin-top:25px;padding:10px 25px;border-radius:6px;cursor:pointer;border:1px solid #6d2a2a;color:#fff;background:#4d1a1a;transition:.3s;align-self:flex-start}.volume-grid{display:flex;flex-wrap:wrap;justify-content:center;gap:15px;width:100%;margin:0 auto}.vol-row{width:260px;flex:0 0 auto;display:flex;flex-direction:column;gap:8px;background:#1a1a1a;padding:15px;border-radius:8px;border:1px solid #333;box-sizing:border-box}.vol-label{font-size:13px;color:#aaa;width:100%;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-weight:bold;text-align:left}.vol-controls{display:flex;align-items:center;gap:10px;width:100%}.vol-slider{flex-grow:1;cursor:pointer}.vol-number{width:45px;background:#0c0c0c;color:#fff;border:1px solid #333;border-radius:4px;padding:6px;text-align:center;font-family:inherit;font-size:13px} input[type=\"number\"]::-webkit-outer-spin-button, input[type=\"number\"]::-webkit-inner-spin-button { -webkit-appearance: none; margin: 0; } input[type=\"number\"] { -moz-appearance: textfield; }.source-bar{margin:0 auto;max-width:400px}.favorites-grid{display:flex;justify-content:center;flex-wrap:wrap;gap:20px;margin-bottom:40px}.tile{width:120px;height:120px;background:#0c0c0c;border:1px solid #333;border-radius:12px;cursor:pointer;transition:.3s;overflow:hidden;position:relative;flex-shrink:0}.tile:hover{border-color:#00aaff;transform:translateY(-4px)}.tile img{width:100%;height:100%;object-fit:cover}.tile-label{position:absolute;bottom:0;left:0;right:0;background:rgba(0,0,0,.8);padding:8px;font-size:11px;font-weight:bold;text-transform:uppercase;color:#aaa;pointer-events:none;text-align:center}.dropdown-stack{display:grid;grid-template-columns:1fr 1fr;gap:15px;max-width:600px;margin:0 auto}select{background:#0c0c0c;color:#fff;border:1px solid #333;padding:12px;border-radius:6px;width:100%;cursor:pointer}</style></head><body>

<div onclick="resetNotification()" style="position: fixed; top: 20px; right: 20px; border: 2px solid #333; border-radius: 12px; padding: 15px 20px; background: #111; z-index: 1000; cursor: pointer;">
    <div class="global-legend" style="top: -10px; font-size: 10px;">Notifications</div>
    <div id="notificationText" style="font-size: 13px; font-weight: bold; color: #aaa; margin-top: 5px;">🟢 No Notifications</div>
</div>

<div class="main-branding">ZazzBot Media Console</div><div id="mainContainer">

<div class="global-legend">Streaming Audio</div><h2 class="section-header">Now Playing</h2><div class="player-wrapper">
  <div class="text-block left-align">
    <div id="channel_name">Ready to Stream</div>
    <h1 id="title">Idle</h1>
    <div id="artist"></div>
    <button id="stopBtn" class="stop-btn" style="display:none" onclick="handleStop()">Stop</button>
  </div>
  
  <div class="art-block">
    <img id="art" src="/static/zmc.ico">
  </div>
  
  <div class="text-block right-align">
    <div id="album_title"></div>
    <div class="deep-sub" id="release_year"></div>
    <div id="song_author"></div>
  </div>
</div><hr><h2 class="section-header">Volume Control</h2><div id="volumeContainer" class="volume-grid"><div style="width: 100%; text-align: center; color: #888;">Idle</div></div><hr><h2 class="section-header">Select Source</h2><div class="source-bar"><select id="deviceSelect"></select></div><hr><h2 id="favoritesHeader" class="section-header" style="display:none">Favorites</h2><div id="favoritesGrid" class="favorites-grid" style="display:none"></div><h2 class="section-header">Browse Channels</h2><div class="dropdown-stack"><select id="genreSelect" onchange="filterChannels()"><option value="">Select Genre</option></select><select id="channelSelect" onchange="handleDropdownPlay()"><option value="">Select Channel</option></select></div></div><script>let allChannels=[];let lastArtUrl="";let isSliding=false;let notificationTimeout=null;let currentActiveTarget="";function updateUI(d){document.getElementById('channel_name').innerText=d.channel_name;document.getElementById('title').innerText=d.title;document.getElementById('artist').innerText=d.artist;if(d.is_playing){currentActiveTarget=d.target||"";if(currentActiveTarget){const dSel=document.getElementById('deviceSelect');if(dSel&&dSel.options.length>0&&Array.from(dSel.options).some(o=>o.value===currentActiveTarget)){dSel.value=currentActiveTarget;localStorage.setItem('zmc_last_device',currentActiveTarget);}}document.getElementById('album_title').innerText=d.album?d.album:"";document.getElementById('release_year').innerText=d.release_year?d.release_year:"";if(d.author && d.author.trim() !== "" && d.author.toLowerCase() !== d.artist.toLowerCase()){document.getElementById('song_author').innerText=d.author;}else{document.getElementById('song_author').innerText="";}}else{currentActiveTarget="";document.getElementById('album_title').innerText="";document.getElementById('release_year').innerText="";document.getElementById('song_author').innerText="";}const img=document.getElementById('art');if(d.art_url){if(d.art_url!==lastArtUrl){img.src=d.art_url;lastArtUrl=d.art_url;}}document.getElementById('stopBtn').style.display=d.is_playing?'block':'none';}function updateDeviceList(devices){const dSel=document.getElementById('deviceSelect');const currentVal=dSel.value;dSel.innerHTML=devices.map(d=>`<option value="${d}">${d}</option>`).join('');if(currentActiveTarget&&devices.includes(currentActiveTarget)){dSel.value=currentActiveTarget;localStorage.setItem('zmc_last_device',currentActiveTarget);}else if(currentVal&&devices.includes(currentVal)){dSel.value=currentVal;}else{const savedDevice=localStorage.getItem('zmc_last_device');if(savedDevice&&devices.includes(savedDevice)) dSel.value=savedDevice;}dSel.onchange=()=>localStorage.setItem('zmc_last_device',dSel.value);}function renderVolumes(vols){const container=document.getElementById('volumeContainer');if(!vols||vols.length===0){container.innerHTML='<div style="width: 100%; text-align: center; color: #888;">Idle</div>';return;}if(container.querySelector('div[style]')){container.innerHTML='';}const existing=Array.from(container.children).reduce((acc,row)=>{if(row.dataset.name) acc[row.dataset.name]=row;return acc;},{});vols.forEach(v=>{if(existing[v.name]){if(!isSliding){existing[v.name].querySelector('.vol-slider').value=v.level;if(document.activeElement!==existing[v.name].querySelector('.vol-number')){existing[v.name].querySelector('.vol-number').value=Math.round(v.level*100);}}delete existing[v.name];}else{const row=document.createElement('div');row.className='vol-row';row.dataset.name=v.name;const safeName=v.name.replace(/\"/g,'&quot;');const volPercent=Math.round(v.level*100);row.innerHTML=`<div class="vol-label" title="${safeName}">${v.name}</div><div class="vol-controls"><input type="range" class="vol-slider" min="0" max="1" step="0.01" value="${v.level}" data-target="${safeName}" onmousedown="isSliding=true" ontouchstart="isSliding=true" oninput="this.nextElementSibling.value=Math.round(this.value*100)" onchange="setVolume(this.dataset.target, this.value)" onmouseup="isSliding=false; setVolume(this.dataset.target, this.value)" ontouchend="isSliding=false; setVolume(this.dataset.target, this.value)"><input type="number" class="vol-number" min="0" max="100" value="${volPercent}" data-target="${safeName}" onfocus="isSliding=true" onblur="isSliding=false" oninput="this.previousElementSibling.value=this.value/100" onchange="let v=this.value/100; this.previousElementSibling.value=v; setVolume(this.dataset.target, v);"></div>`;container.appendChild(row);}});Object.values(existing).forEach(row=>row.remove());}function setVolume(target,level){ws.send(JSON.stringify({type:'set_volume',target:target,level:parseFloat(level)}));}function renderFavorites(favs){const hdr=document.getElementById('favoritesHeader');const grid=document.getElementById('favoritesGrid');if(!hdr||!grid)return;grid.innerHTML='';if(!favs||favs.length===0){hdr.style.display='none';grid.style.display='none';return;}hdr.style.display='';grid.style.display='';favs.forEach(f=>{const tile=document.createElement('div');tile.className='tile';tile.onclick=()=>handleDirectPlay(f.id);const img=document.createElement('img');img.src=f.icon||'/static/zmc.ico';img.alt=f.label||f.id;const lbl=document.createElement('div');lbl.className='tile-label';lbl.innerText=f.label||f.id;tile.appendChild(img);tile.appendChild(lbl);grid.appendChild(tile);});}async function init(){const mResp=await fetch('/current_metadata');const currentMeta=await mResp.json();updateUI(currentMeta);const fResp=await fetch('/api/favorites');const favs=await fResp.json();renderFavorites(favs);const resp=await fetch('/api/channels');allChannels=await resp.json();const genres=[...new Set(allChannels.map(c=>c.genre))].sort();const gSel=document.getElementById('genreSelect');genres.forEach(g=>{let opt=document.createElement('option');opt.value=g;opt.innerText=g;gSel.appendChild(opt);});const dResp=await fetch('/devices');const devices=await dResp.json();updateDeviceList(devices);}function filterChannels(){const genre=document.getElementById('genreSelect').value;const cSel=document.getElementById('channelSelect');cSel.innerHTML='<option value="">Select Channel</option>';allChannels.filter(c=>c.genre===genre).forEach(c=>{let opt=document.createElement('option');opt.value=c.id;opt.innerText=`${c.num} - ${c.name}`;cSel.appendChild(opt);});}async function handleDirectPlay(id){const device=document.getElementById('deviceSelect').value;if(!device) return alert("Select source");await fetch('/play',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({target:device,channel:id})});}async function handleDropdownPlay(){const device=document.getElementById('deviceSelect').value;const channel=document.getElementById('channelSelect').value;if(device&&channel) await fetch('/play',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({target:device,channel})});}async function handleStop(){const dSel=document.getElementById('deviceSelect');const device=currentActiveTarget||(dSel?dSel.value:"");await fetch('/stop',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({target:device})});resetUI();}function resetUI(){currentActiveTarget="";document.getElementById('channel_name').innerText="Ready to Stream";document.getElementById('title').innerText="Idle";document.getElementById('artist').innerText="";document.getElementById('album_title').innerText="";document.getElementById('release_year').innerText="";document.getElementById('song_author').innerText="";document.getElementById('art').src="/static/zmc.ico";document.getElementById('stopBtn').style.display="none";document.getElementById('volumeContainer').innerHTML='<div style="width: 100%; text-align: center; color: #888;">Idle</div>';}function resetNotification(){const note = document.getElementById('notificationText');note.innerText = '🟢 No Notifications';if(notificationTimeout){clearTimeout(notificationTimeout);notificationTimeout=null;}}const ws=new WebSocket(`ws://${window.location.host}/ws`);ws.onmessage=(e)=>{const msg=JSON.parse(e.data);if(msg.type==='metadata'){updateUI(msg.data);}else if(msg.type==='devices'){updateDeviceList(msg.data);}else if(msg.type==='volumes'){renderVolumes(msg.data);}else if(msg.type==='discord_alert'){const note = document.getElementById('notificationText');const capUser = msg.data.user.charAt(0).toUpperCase() + msg.data.user.slice(1);const serverName = msg.data.server || "Discord";note.innerText = `🔴 ${capUser} on ${serverName} is trying to listen to SXM`;if(notificationTimeout) clearTimeout(notificationTimeout);notificationTimeout = setTimeout(() => {resetNotification();}, 30000);}};if('serviceWorker' in navigator){navigator.serviceWorker.register('/sw.js');}init();</script></body></html>
"""