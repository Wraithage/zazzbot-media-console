# ZMC (ZazzBot Media Console)

A lightweight, self-hosted web controller for streaming SiriusXM to Google Cast devices and speaker groups on your local network. Built on FastAPI and [AngellusMortis/sxm-player](https://github.com/AngellusMortis/sxm-player).

**Current version:** `0.72.0`

> **Personal Use Notice:** ZMC is intended solely for personal, private listening on your own local network using your own active SiriusXM subscription. It is not affiliated with, endorsed by, or supported by SiriusXM or Google.

## Why ZMC?

Casting SiriusXM natively from a phone, tablet, or browser to Google Cast devices is notoriously flaky: on continuous live streams, Google Cast's Default Media Receiver frequently leaves displays frozen on the first song's title and artwork long after the track has moved on, and some Cast receivers also suffer from stuttering or disconnects.

ZMC works around this by running a local backend and custom Cast receiver that:

- Stream the channel locally via `sxm-player` and FFmpeg instead of relying on a mobile device's cast session
- Poll live track, show, and artwork metadata independently from the audio stream
- Align metadata and artwork changes with the live audio buffer using `played_at_ms` (`METADATA_LAG_SEC`)
- Push fresh now-playing info and album/show artwork to Cast displays on every track change

## Features

- Web dashboard (with basic PWA support) for controlling playback on local Google Cast devices and speaker groups
- Live metadata display (channel name, title, artist, album, show title, release year, songwriter via MusicBrainz, and album/show artwork)
- Configurable favorites grid (`favorites.json`) and genre/channel browser (`channels.json`)
- Per-speaker volume controls over WebSocket
- Configurable `METADATA_LAG_SEC` using `played_at_ms` so track info and artwork stay aligned with the live audio buffer
- Optional webhook notification (`ZMS2_LOCK_URL`) for coordinating playback state with an external controller

## Prerequisites

- **Python 3.10+** (tested on Python 3.13)
- **ffmpeg** installed and available in `PATH`
- **Active SiriusXM subscription** (username and password)
- **Google Cast custom receiver App ID** (optional, registered in the [Google Cast SDK Developer Console](https://cast.google.com/publish/) pointing to `http://<YOUR_SERVER_IP>:8080/receiver/index.html`)
- **patch** utility (only if applying the included `sxm-player` patch to commit `4bfe32533b8d`)

## Installation

1. **Clone the repository:**

   ```bash
   git clone https://github.com/Wraithage/zazzbot-media-console.git
   cd zazzbot-media-console
   ```

2. **Create and activate a virtual environment:**

   ```bash
   python3 -m venv venv
   source venv/bin/activate
   ```

3. **Install Python dependencies:**

   ```bash
   pip install -r requirements.txt
   ```

4. **Install `sxm-player` (with the `[player]` extra):**

   At the time of ZMC `0.72.0`, PyPI still hosts an older archived release (`0.2.9`), so `sxm-player` must be installed directly from GitHub with the `[player]` extra:

   ```bash
   pip install "sxm[player] @ git+https://github.com/AngellusMortis/sxm-player.git@4bfe32533b8d"
   ```

   ### Applying the `now-playing` metadata patch

   ZMC expects `show_title` and `images` from `/api/channels/{id}/now-playing/`. On commit `4bfe32533b8d`, apply the included patch inside your virtual environment:

   ```bash
   SITE_PACKAGES=$(python3 -c "import site; print(site.getsitepackages()[0])")
   patch -p1 -d "$SITE_PACKAGES" < patches/sxm_payloads_art_show.patch
   ```

   **Upstream status:** This patch was merged into `AngellusMortis/sxm-player` in [PR #21](https://github.com/AngellusMortis/sxm-player/pull/21) (commit `80f3702`, closing [issue #20](https://github.com/AngellusMortis/sxm-player/issues/20)). Once upstream publishes a new tagged release on PyPI (or if you choose to install commit `80f3702` or newer directly), this patch is no longer needed.

## Configuration

### 1. Environment variables (`.env`)

Copy the example file and fill in your values:

```bash
cp .env.example .env
```

| Variable | Default | Description |
| --- | --- | --- |
| `SXM_USER` | *(required)* | Your SiriusXM account username |
| `SXM_PASS` | *(required)* | Your SiriusXM account password |
| `ZMC_APP_ID` | `""` | Google Cast custom receiver App ID |
| `SERVER_IP` | `127.0.0.1` | LAN IP/hostname of the host running ZMC (must be reachable by Cast devices) |
| `FASTAPI_PORT` | `8080` | Port for the ZMC web UI and stream endpoint |
| `SXM_PROXY_HOST` | `127.0.0.1` | Bind host for the managed `sxm server` subprocess |
| `SXM_PROXY_PORT` | `9999` | Port for the managed `sxm server` subprocess |
| `LOCAL_SXM_PROXY` | `http://127.0.0.1:9999` | Base URL ZMC uses to query `sxm server` |
| `SXM_BIN` | *(auto)* | Optional override path to the `sxm` executable |
| `DEFAULT_CHANNEL` | `""` | Optional channel slug used for startup health checks |
| `CHANNELS_FILE` | `./channels.json` | Path to the synced channel list JSON file |
| `FAVORITES_FILE` | `./favorites.json` | Path to your favorites tile configuration JSON file |
| `IDLE_IMAGE` | `/static/zmc.ico` | Image shown when playback is idle or no artwork is available |
| `IGNORED_DEVICES` | `""` | Comma-separated Cast device names to hide from the UI |
| `NO_VOLUME_MODELS` | `Google TV Streamer` | Comma-separated Cast model names excluded from volume sliders |
| `METADATA_LAG_SEC` | `27` | Delay (in seconds) using `played_at_ms` to align metadata/art with buffered audio |
| `ZMS2_LOCK_URL` | `""` | Optional HTTP endpoint notified on play/stop (disabled when blank) |

### 2. Custom Cast Receiver (`receiver/index.html`)

If you use a custom Google Cast receiver, edit `receiver/index.html` and replace `YOUR_SERVER_IP` with the LAN IP or hostname of the machine running ZMC:

```js
const ZMC_BASE = "http://YOUR_SERVER_IP:8080";
```

Then register `http://<YOUR_SERVER_IP>:8080/receiver/index.html` in the Google Cast SDK Developer Console and set `ZMC_APP_ID` in `.env`.

### 3. Favorites (`favorites.json`)

Copy the example file and add your preferred channels:

```bash
cp favorites.example.json favorites.json
```

Each entry is an object with:

- `id` *(required)*: The `sxm-player` channel slug (e.g., `liquid-metal`). You can find valid slugs in `channels.json` after running `sync_channels.py`.
- `label` *(optional)*: Display label shown on the tile (defaults to `id`).
- `icon` *(optional)*: URL or path under `/static/` for the tile image (defaults to `/static/zmc.ico`).

Example:

```json
[
    {
        "id": "example-channel-slug",
        "label": "Example Station",
        "icon": "/static/zmc.ico"
    }
]
```

If `favorites.json` is missing or empty, the Favorites section is hidden automatically and you can still browse all channels via the Genre/Channel dropdowns.

## Syncing Channels

Generate `channels.json` before starting ZMC (and periodically via cron if you want fresh channel listings):

```bash
source venv/bin/activate
python sync_channels.py
```

Example daily cron entry (runs at 8:15 AM):

```cron
15 8 * * * cd /path/to/zmc && /path/to/zmc/venv/bin/python sync_channels.py
```

## Running ZMC

Start the server manually to verify everything works:

```bash
source venv/bin/activate
uvicorn zmc:app --host 0.0.0.0 --port 8080 --timeout-graceful-shutdown 5
```

Then open `http://<YOUR_SERVER_IP>:8080` in your browser.

### Example systemd service

To run ZMC as a background service (`/etc/systemd/system/zmc.service`):

```ini
[Unit]
Description=ZazzBot Media Console (ZMC)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/path/to/zmc
ExecStart=/path/to/zmc/venv/bin/uvicorn zmc:app --host 0.0.0.0 --port 8080 --timeout-graceful-shutdown 5
Restart=on-failure
RestartSec=5
TimeoutStopSec=10

[Install]
WantedBy=multi-user.target
```

Enable and start it:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now zmc.service
```

## Dependencies & Attributions

- **[AngellusMortis/sxm-player](https://github.com/AngellusMortis/sxm-player)** — SiriusXM client and local HLS/metadata proxy daemon (for personal use only).
- **[FastAPI](https://fastapi.tiangolo.com/)** & **[Uvicorn](https://www.uvicorn.org/)** — Web framework and ASGI server.
- **[pychromecast](https://github.com/home-assistant-libs/pychromecast)** — Google Cast device discovery and control.
- **[aiohttp](https://docs.aiohttp.org/)** — Async HTTP client used for proxy polling and artwork/metadata requests.
- **[python-dotenv](https://github.com/theskumar/python-dotenv)** — Environment variable loading from `.env`.
- **[MusicBrainz API](https://musicbrainz.org/doc/MusicBrainz_API)** — Optional release year and songwriter metadata lookups.
- **[FFmpeg](https://ffmpeg.org/)** — Live HLS-to-ADTS AAC remuxing for Cast playback.

No copyrighted station logos or third-party artwork are bundled in this repository.
