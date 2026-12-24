# TG Archiver · Media Studio

A self-hosted workspace for collecting media, searching an archive and keeping encrypted backups in a Telegram channel. Import a folder from a laptop, watch the first batch upload while the next one arrives, then find the collection by creator, caption or tag.

**Python 3.11 · FastAPI · SQLite FTS5 · Telethon · Playwright · WebSockets · Docker Compose**

## Explore the studio

| Workspace | What you can do |
| --- | --- |
| Archive Browser | Search captions and filenames, group multipart sets, edit tags and aliases, mark favorites, and inspect media in the lightbox. |
| Live Job Queue | Track two concurrent lanes, live logs, file activity and the Down & Up graph. Pause, resume, cancel or retry jobs. |
| File Drop & Host | Hold on Server, Pack .7z → Telegram, Archive Locally or Bulk Folder → Telegram. Manage visibility, expiration, downloads and promotions in Stored File Vault. |
| Telegram Channels | Discover channels, sync posts and discussions, fetch individual post links and albums, configure parsing rules, mirror volumes and backfill links. |
| Sources | Use Twitter/X, Reddit, MEGA and MediaFire, or add a custom site with gallery, video, selector or AI extraction. |
| Reading Tracker | Track chapters, ratings and notes, import lists, export JSON and optionally look up covers and publication data. |
| AI Importer | Preview media from a page or paginated gallery, refine instructions, select results and review proposed metadata changes. |

Studio uses a collapsible sidebar. Classic uses horizontal tabs. Both layouts share the same archive, six palettes, keyboard controls and mobile views.

## First run

Use a private, single-operator installation. Start with a new data directory and at least **15 GiB free plus space for the current work**. Use only material you own or have permission to archive and share. Remote sources can return arbitrary content. Review files before making links public.

### Docker Compose

Install Docker with Compose and Python 3.11 on the host. The setup command uses only the Python standard library. Run these commands in the repository root.

```sh
python3 -m app.setup
docker compose up -d --build
docker compose ps
```

Open [the dashboard](http://127.0.0.1:8000) and sign in as `admin` (http://127.0.0.1:8000) with the password you chose. Setup writes a private `.env` with a salted password hash, session secret, encryption key and unique archive password. It refuses to overwrite an existing file. Keep a separate, secure copy of these values.

**Try it without any external accounts.** In File Drop & Host, choose Archive Locally, select a small photo, add the tag `#travel` and submit. Follow the job in Live Job Queue. Search for `#travel` in Archive Browser and open the preview.

Both containers bind to loopback. The dashboard and worker run together on port 8000. A separate service on port 8001 serves public media only. The named volume `studio-data` persists at `/data`. Run `docker compose up -d` after editing `.env`. Use `docker compose down` to stop the stack and retain data.

### Native Python

Linux is the reference host. Use Docker Desktop on macOS or Windows, or WSL2 with a Linux filesystem. The worker uses POSIX file locks, hard links and filesystem statistics.

Install Python 3.11 with venv and SQLite FTS5, 7-Zip (`7zz` or `7z`), FFmpeg and FFprobe. Install `megatools` for MEGA and UnRAR for RAR features that your 7-Zip build cannot handle. The Docker image includes 7-Zip, FFmpeg and megatools. For example, on Debian with Python 3.11 available, run the following.

```sh
sudo apt-get install python3.11-venv 7zip ffmpeg megatools libatomic1
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python -m playwright install --with-deps chromium firefox
python -m app.setup
python -m app.server
```

To serve public links, start `.venv/bin/python -m app.share_server` in a second terminal from the same directory. Native installs default to `./data` after setup. Use a process supervisor if the dashboard's restart control should relaunch the process. Run **one dashboard worker per data directory**. Multiple workers would compete for the Telegram session and maintain separate disk reservations.

## Connect integrations

### Telegram

1. Create your own API application at [Telegram's developer portal](https://my.telegram.org/apps).
2. Open **Telegram Channels → Connect Telegram**. Enter the API ID, API hash and phone in international format. Choose Send code, enter the code from Telegram and complete two-step verification if prompted. Use Check existing session after a restart.
3. Choose Refresh from Telegram. Select a source channel, or use Download Individual Post Links. A local destination works without a backup channel.
4. For encrypted uploads, create a private destination channel where you can post. Copy its numeric channel ID from the channel list into `BACKUP_CHANNEL` in `.env`. Restart the dashboard or run `docker compose up -d`. Keep source and destination separate.

The API pair can also be supplied through `API_ID` and `API_HASH`. Leave both form fields blank when using that pair. UI credentials are encrypted in SQLite. The phone challenge expires after five minutes and stays in memory. Protect the Telethon session file like an account credential. Never send a code to another person or enter it on someone else's instance.

### Sources, AI and reading lists

Source credentials are optional until a site requires them. Configure your own credentials in the provider panel. Some services limit automated access or require an account. Site changes can affect extraction.

The core workflows require no AI keys. AI Settings supports Gemini, OpenAI, Anthropic, OpenRouter and Ollama. For a local model, set the Ollama URL to an endpoint reachable from the dashboard process. Inside a container, loopback refers to that container. Reading Tracker's optional AI text importer reads `AI_PROVIDER` and its matching key or local model settings from the environment. Remote AI requests can include selected text, page content and enabled image inputs. Set `READING_AUTO_COVERS=false` to disable automatic cover lookups.

### Custom domain and HTTPS

`PUBLIC_URL` is the externally reachable origin for generated share links and preview metadata. Set it to the share host, for example `https://media.example.org`. The dashboard uses relative HTTP requests and a same-origin WebSocket. Keep its hostname private or restrict it to trusted operators.

For a host-installed Caddy proxy, point DNS at the server, replace both example hostnames, and allow ports 80 and 443. Keep 8000 and 8001 bound to loopback. Caddy handles TLS and WebSocket upgrades.

```caddyfile
studio.example.org {
    reverse_proxy 127.0.0.1:8000
}

media.example.org {
    reverse_proxy 127.0.0.1:8001
}
```

Use HTTPS or localhost for browser hashing and resumable uploads. With other proxies, forward the original host and protocol, support WebSocket upgrades on `/ws/jobs`, and allow uploads larger than an 8 MiB chunk. Keep the dashboard behind authentication. Only the share service should be reachable by public link recipients.

## Architecture and recovery

```mermaid
flowchart LR
  UI[Studio and Classic] <-->|HTTP and WebSocket| API[FastAPI dashboard]
  API <--> DB[(SQLite and FTS5)]
  API --> TG[Telegram lane]
  API --> EXT[External lane]
  TG --> ST[Reserved staging]
  EXT --> ST
  ST --> LOCAL[Local collections]
  ST --> PACK[Encrypted 7-Zip volumes]
  PACK --> LOCK[Serialized uploads]
  LOCK --> CLIENT[Shared Telethon client]
  TG --> CLIENT
  API --> VAULT[Hosted files]
  SHARE[Public share service] --> VAULT
  SHARE --> DB
```

- **Bounded storage.** The worker accounts for outstanding writes before admitting new work. A 15 GiB reserve protects shared disks. Low space pauses work, rejects oversized uploads with HTTP 507 and can trigger a Discord alert.
- **Durable transfers.** File Drop verifies saved 8 MiB blocks. Bulk Folder saves a downloadable inventory and allows one batch to overlap an active Telegram upload. Reselect the unchanged folder after a disconnect. Inventories contain paths and metadata only.
- **Archive integrity.** The default batch target is 1,750 MiB, with an 11,000 MiB bundle limit and 1,000 MiB split volumes. Packing uses store mode, AES-256 and encrypted headers. Disposable staging is cleared before upload. An encrypted journal tracks multipart receipts so retries can reuse confirmed sends.
- **Recovery.** Committed Telegram message IDs prevent duplicate work. An interrupted running job is marked failed for manual retry. Gracefully paused restart jobs can resume. Failed File Drop inputs and pending encrypted parts may still occupy space.
- **Restore.** Keep every volume of a batch together. Open its first `.001` part with 7-Zip and the original archive password. Extract all batches from one folder inventory into the same destination. Retain the source until you verify the restore.

Back up the data volume and `.env` separately with both services stopped. SQLite contains the archive index, queue, reading list and encrypted settings. `master_index.csv` is a plain-text index backup. It contains private metadata and cannot reconstruct missing media. Keep logs, thumbnails, inventories, sessions and exports private.

## Development

```sh
. .venv/bin/activate
python -B -m pytest -q
```

Tests use temporary databases, synthetic account data and simulated network providers. Browser tests launch local Chromium and ephemeral HTTP servers. The suite exercises real encrypted 7-Zip round trips, interrupted uploads, disk pressure, concurrent worker lanes, Telegram retries, both layouts and the sign-in flow.

Start with `app/server.py` for dashboard routes, `app/worker.py` for scheduling, `app/providers/registry.py` for source adapters, `app/archiver_core.py` for packing and uploads, and `app/share_routes.py` for public media. The frontend in `app/static/` runs directly without a JavaScript build step.
