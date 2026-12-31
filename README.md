# QuantLens for Android

The same engine as the Windows app (matching + training), running on the phone, with a
phone-sized UI. NSE is the only data source; Dhan, auto-trading and the Qt UI are not included.

## Get the APK (GitHub does the build)
1. Create a new GitHub repository and upload everything in this folder (keep `.github/`).
2. Open the **Actions** tab -> **Build Android APK** -> **Run workflow** (it also runs on every push).
3. When it finishes, download the **QuantLens-debug-apk** artifact, unzip, copy `app-debug.apk` to the phone, install
   (allow "install unknown apps" once).
The workflow first runs the parity check and the end-to-end smoke test; the APK is only built if both pass.

## Using it
- **Phone folder**: on first launch the app creates `Android/data/com.quantlens.app/files/QuantLens/` with `Import/`,
  `Export/` and a README. Copy your PC `.db` files into `Import/` (USB cable), then Data tab -> **Import from folder**
  (your files are only copied, never changed). **Export databases now** writes consistent copies into `Export/` for the PC
  (safe while live is running). The working databases stay in the app's private storage on purpose: faster, and they
  cannot be deleted or half-copied by accident. Android 11+ hides `Android/data` from many file apps; from a PC over USB it
  normally shows.
- **Data tab -> Import (file picker)**: pick your PC's `.db` files (`market_raw.db`, `event_raw.db`, `forensic_relationship.db`).
  Same merge as the desktop app: only adds rows, safe to repeat, safety backup first. Close QuantLens on the PC before copying.
- **Signals tab**: every signal ever stored (newest first, grouped by date) with date, time, instrument, strike, side, match %, type, stage, entry/SL/target, outcome and reason (tap a row for all details). Filter by date range, side, type or search text; **Export CSV / JSON** saves the filtered list to `Export/` and to the phone's `Downloads/QuantLens` folder; **Share** opens the share sheet. Read-only: it never changes the engine or your data. (`python tests/signals_test.py`)
- **Comments + attachments**: add a comment and attachments (images, PDFs, any file up to 25 MB) when recording an event, or later with *Comment / attach* on any event or signal. A signal's details show its own comment plus the comments of the events it matched (also on the Live tab and in the phone notification). In the Signals tab, *Record as event* turns a signal into a trained event in one step, carrying the comment and attachments. They are stored in their own small store (`notes/`), never read by the engine, and travel with *Export databases* as `quantlens_notes.zip` (put it in Import/ with the databases to restore). (`python tests/notes_test.py`)
- **Train tab**: record an event (date, move start/end) to train, exactly like RECORD EVENT on Windows.
- **Live tab**: pick symbol, expiry (load with the refresh button) and interval, then flip the **LIVE OFF / LIVE ON** switch. Shows the last 5 signals with their time (tap one for the reason and Correct/Wrong; "show 30" for more). Alerts also arrive as phone notifications.
- **EOD tab**: end-of-day review and auto-score.
- **Settings tab**: **screen theme (Auto / Night / White)**, alert notifications on/off, minimum match % to notify, sound, vibration, a TEST NOTIFICATION button,
  default symbol / interval (0.5-60 s) and fingerprint alerts. These only change how alerts are delivered; they never
  change what the engine matches. A "This phone" box shows notification-permission and battery status and opens the
  Android pages where you pick the actual sound and set battery to Unrestricted.
  - **Alert tone**: choose any audio file (up to 15 MB) from the phone; the app copies it and plays it when an alert
    arrives (notification volume or alarm volume, stops after N seconds). Remove it to go back to the phone's default sound.
  - **Locked phone**: live matching runs in a foreground service that holds the CPU and Wi-Fi awake while live is on.
    Alerts appear on the lock screen, and "wake the screen" lights the screen up (the phone stays locked).
    If Android restarts the app, live matching resumes by itself (only if it was running, within 8 hours, contract not expired;
    never after you press STOP).
- For all-day live matching, set the app's battery usage to **Unrestricted**; a notification shows while it runs.

## "No rule changed" - how that is checked
- `python tools/verify_unchanged.py <original folder>`: 48 logic files byte-identical to the original; only
  `app_paths.py` (storage location) and `parser.py` (no pandas) differ.
- `python tools/parity_check.py`: the new parser equals the original pandas parser on the saved NSE response and
  3,078 randomized chains - same columns, rows, values and Python types (nan vs None, int vs float).
- `node tests/ui_test.js`: Live screen: last 5 signals newest first with times, ON/OFF switch behaviour.
- `python tests/folder_test.py`: Import/Export folder: files recognised, originals untouched, round trip keeps events.
- `python tests/lock_test.py`: tone flags on alerts, wake-screen flag, and live matching resuming after a simulated kill.
- `python tests/settings_test.py`: settings are saved, validated, survive restart, and never alter engine output.
- `python tests/smoke_test.py`: real engine, fake NSE feed: import -> train -> live ticks -> alert -> API, no pandas/Qt loaded.

## Not verified / not included
- The APK itself was not built or run on a phone here (no Android SDK). Gradle/Chaquopy versions are pinned
  (AGP 8.5.2, Kotlin 1.9.24, Chaquopy 16.0.0, Python 3.12); if the first GitHub build fails, the log names the version to bump.
- **Locked-phone behaviour is the least certain part.** Android's battery rules differ by maker (Samsung, Xiaomi, Oppo and
  others kill background apps harder than stock Android). Set battery to Unrestricted; if alerts still stop with the screen
  off, tell me the phone model. Nothing here can promise delivery if the maker's battery manager force-stops the app.
- Needs a 64-bit (arm64) phone: Python 3.12 is not available for 32-bit Android in this toolchain.
- Live NSE access from a phone network is untested; NSE's bot protection can behave differently there.
- **Not ported yet:** the TRADE READY / entry-check layer (candle book, arrow + breakout confirmation, levels, hedge advice,
  paper trades, Telegram/sound). It is wired inside the Windows `app.py`, not the engine. The modules it uses are
  already included unchanged; only its glue still needs porting. Engine alerts (forensic, FIX8, dual-engine, fingerprint) are included.

## PC trading desk (Windows)

- Download the `QuantLens-Windows` build from GitHub Actions, unzip it and run `QuantLens\QuantLens.exe` (keep the folder together). Or run `windows\start.bat`.
- The small window holds capital, max loss, PIN, Dhan setup, Auto and chart lock. **Open Live Desk** shows the built-in chart.
- Chart without Live Desk: load `windows/extension` in Chrome or Edge. Use one of the two, never both.
- TradingView script: `pine/QT_AUTO.pine`.
- Orders start in practice mode. Dhan client ID, token, PIN and phone keys are stored in `%LOCALAPPDATA%\QuantLens` or in memory, never in this repository.
- A banner on the chart confirms each switch, or says that it did not happen.
- One window: the desk opens at start with Chart, QuantLens and Dhan account tabs. **Controls** brings up capital, PIN, Dhan setup, Auto and rotation.
- Rotation cycles the chart through today's signals every N seconds, and pauses for an open trade or BUY window.
- Replay testing: tick **REPLAY TEST** in QT_AUTO on both panes. It places practice orders only.
- Controls also sets the daily loss and order limits, Auto without PIN, and Telegram watchlist and BUY messages (`telegram.json` stays on the PC).
- Controls has two boxes. Simulation acts on Replay BUYs (off at each start). Broker sends orders to Dhan; with both ticked, Replay orders are real.
