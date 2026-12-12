# Live Streaming Setup (OBS Studio + YouTube Live + `mediamtx`)

This guide captures the complete workflow for compositing **X-Plane 12** and the live **MonsterXt / MonsterFt HUD** in **OBS Studio** on `mac2`, and streaming either to **YouTube Live** or to a local/Tailscale browser preview via **`mediamtx`** on `mac1`.

---

## 1. Build, Sync & Start the Demo on `mac2`

From `mac1` (in the `monsterxt` repo root), with **X-Plane 12** open on `mac2`, build all demo binaries (`step.wasm`, `xt-node`, `ft-node`, `demo`, `super-node`, `flight-bridge`), clear old `log.txt` / `error.txt`, sync to `mac2`, and start the demo under `caffeinate -dimsu` (defaults to `--chaos`, teeing output to `log.txt` and logging anomalies to `error.txt`):

```bash
./demo/run-mac2.sh
```

What happens automatically on boot:
- Teleports the F-14 over SF Bay (`9,000 ft` / `350 kt`, clear afternoon light, `Shift+4` Circle view) and auto-unpauses once both MonsterFt and MonsterXt elect leaders (auto-pauses on `Ctrl+C`).
- Starts the embedded **HUD HTTP/SSE server** at `http://127.0.0.1:49400/` (change with `--hud-port PORT`, disable with `--hud-port 0`).
- Offline HUD preview (no live cluster needed): open `http://127.0.0.1:49400/?preview=1`.

---

## 2. Configure OBS Studio on `mac2`

### Video Resolution (Important!)
Stop streaming/recording first so Video settings unlock, then open **Settings → Video**:
- **Base (Canvas) Resolution:** `1920×1080`
- **Output (Scaled) Resolution:** **`1920×1080`**
- **Common FPS Values:** `30`

> **Watch out:** OBS's Auto-Configuration Wizard often leaves **Output (Scaled) Resolution** at `1280×720` (`OutputCX=1280, OutputCY=720` in `~/Library/Application Support/obs-studio/basic/profiles/*/basic.ini`), which blurs fine HUD text. Keep Canvas, Output, and Browser Source locked 1:1 at `1920×1080`.

### Scene Sources (Bottom-to-Top Layering)
1. **Bottom layer — X-Plane 12:**
   - Click **+** → **macOS Screen Capture**
   - **Method:** `Window Capture` → select **X-Plane**
   - Hold **Option** and drag the top edge down to crop off the macOS title bar and X-Plane menu bar (or run X-Plane fullscreen), then right-click the source → **Transform → Fit to Screen** (`Cmd+F`).
2. **Top layer — Live HUD Overlay:**
   - Click **+** → **Browser**
   - **URL:** `http://127.0.0.1:49400/`
   - **Width:** `1920`
   - **Height:** `1080`
   - **Custom CSS:** leave empty (background is already transparent).
   - The HUD automatically reconnects SSE if `demo` restarts and auto-reloads the page whenever `hud.html` changes across builds. (To force a manual reload anytime: select the Browser source → **Properties → Refresh cache of current page**.)

### Output / Encoder Settings
Open **Settings → Output**:
- **Video Encoder:** `Apple VT H264 Hardware Encoder`
- **Rate Control:** `CBR`
- **Bitrate:** `9000 Kbps` (sharp HUD text + SF Bay terrain at 1080p30; well within YouTube's 1080p30 range)
- **Keyframe Interval:** `2 s` (required by YouTube Live)
- *(Local recording format, if recording samples: `Hybrid MP4` or `MKV`.)*

---

## 3A. Stream to YouTube Live

> **First-time accounts:** YouTube requires a one-time **24-hour wait** after requesting Live streaming access in YouTube Studio.

1. In **YouTube Studio → Go Live**, copy your **Stream Key** (recommended: `1080p`, `Normal` or `Low` latency, DVR on).
2. In OBS on `mac2` → **Settings → Stream**:
   - **Service:** `YouTube - RTMPS`
   - Paste your **Stream Key** (or click **Connect Account**).
3. Click **OK** → **Start Streaming**.

---

## 3B. Local & Tailscale Live Preview (`mediamtx` on `mac1`)

Use **`mediamtx`** on `mac1` to test the exact same RTMP streaming pipeline from OBS without going live on YouTube, and watch the composited X-Plane + HUD + audio feed in any browser on `mac1` or on a phone over Tailscale.

### 1. Install & Run `mediamtx` on `mac1`
```bash
brew install mediamtx
mediamtx /opt/homebrew/etc/mediamtx/mediamtx.yml
```

> **Note:** Always pass `/opt/homebrew/etc/mediamtx/mediamtx.yml` (which enables `all_others:`). Running bare `mediamtx` without a `./mediamtx.yml` in the current directory rejects pushes with `closed: path 'live/demo' is not configured`.

### 2. Point OBS on `mac2` at `mac1`
In OBS on `mac2` → **Settings → Stream**:
- **Service:** `Custom...`
- **Server:** `rtmp://mac1:1935/live`
- **Stream Key:** `demo`

Click **OK** → **Start Streaming**.

### 3. Watch Live in a Browser
- **HLS viewer (recommended — works everywhere with audio):**
  - On `mac1`: `http://127.0.0.1:8888/live/demo`
  - From phone / other Tailscale device: `http://mac1:8888/live/demo`
- **WebRTC viewer (sub-second latency, optional):**
  - `http://127.0.0.1:8889/live/demo`
  - Requires disabling H.264 B-frames in OBS (**Settings → Output → Output Mode: Advanced → Apple VT H264 Hardware Encoder → uncheck `Use B-Frames`**).

Switching from `mediamtx` to YouTube later only requires changing **Settings → Stream → Service** from `Custom...` back to `YouTube - RTMPS` — all scene, audio, and encoder settings stay identical.

---

## Troubleshooting

| Symptom | Cause & Fix |
|---|---|
| Blurry HUD text on stream | OBS **Output (Scaled) Resolution** was left at `1280×720` instead of `1920×1080`, or bitrate is too low (`< 6000 Kbps`). Set Output to `1920×1080` @ `9000 Kbps`. |
| `mediamtx`: `closed: path 'live/demo' is not configured` | Start with Homebrew's config: `mediamtx /opt/homebrew/etc/mediamtx/mediamtx.yml`. |
| `:8889` WebRTC player error (`frame ... not supported`) | H.264 B-frames are enabled. Use HLS on `:8888/live/demo`, or uncheck **Use B-Frames** in OBS Advanced Output. |
| HUD looks stale after updating `hud.html` | Normally auto-reloads via SSE `version` hash; if stuck on an older build, click **Refresh cache of current page** in the OBS Browser Source properties once. |
| Brief cluster failovers overnight on macOS | macOS overnight background jobs (Spotlight/Time Machine/APFS snapshots) can stall all local processes on `mac2` briefly; running the 3 Xt nodes on dedicated Raspberry Pis (`--external-xt`) eliminates laptop CPU contention. |
