# LOTA

> Real-time log tail monitoring system

A web interface that displays real-time logs from Redpanda in a terminal style (`xterm.js` + WebGL) over an SSE (Server-Sent Events) stream, built for live demos and visual monitoring.

![LOTA tailing several topics live and cycling through the Formatted, Fields, JSON and JSON pretty views](docs/media/lota-demo.gif)

▶ **[Watch the full demo video (MP4, 44 s)](docs/media/lota-demo.mp4)**: picking topics, filtering, appearance settings, presentation mode, the field picker and all four view modes.

![LOTA main screen: four topics tailed at once, colorized by topic, HTTP status and latency](docs/media/01-overview.png)

## Key Features
- **Safe (read-only):** No web shell / PTY is exposed; only topics on the allowlist (`ALLOWED_TOPICS`) can be read.
- **No impact on ClickHouse:** Reads partitions directly from the latest offset (`AtEnd`), without creating a consumer group or committing offsets.
- **Optimized for presentation:** ANSI colorization by HTTP status / latency / topic, selectable display speed (20/60/150/Full lines/s), quick filtering (`/` to focus the filter box, `Esc` to clear), Pause (`Space`), Clear (`C`), and full-screen Presentation mode (`F`).
- **JSON log views (`V`):** 4 view modes that switch instantly (recent logs are redrawn, no reconnect needed):
  - `Formatted`: log lines pre-formatted per topic type (as before).
  - `Fields`: aligned `key=value` columns, colored by data type (status code, level, IP, numbers...).
  - `JSON`: one JSON line per record, with syntax highlighting.
  - `JSON pretty`: multi-line, indented JSON.
- **Choose fields to watch (`S`):** The *Fields* panel auto-detects fields from the live log stream (including nested fields such as `extra.host`) and is configured per topic: tick to select, reorder, search, or type a path and press `Enter` to add a field that hasn't appeared yet. Applies to the `Fields`, `JSON`, and `JSON pretty` modes; if no field is selected, all fields are shown. Selections are saved in the browser.
- **Filter on any value:** The filter box searches all values of the JSON record (including nested or hidden fields).
- **Appearance customization (`T`):** 16 dark themes (default LOTA Graphite; plus Tabby Default, Dracula, One Dark, Monokai, Nord, Solarized Dark, Gruvbox Dark, Tokyo Night, Catppuccin Mocha, GitHub Dark, Material, Night Owl, Ayu Dark, Cobalt2, Tomorrow Night...), 12 monospace fonts (default IBM Plex Mono; JetBrains Mono, Fira Code...), font size (`+` / `-`, `0` to reset) and line spacing. Preferences are saved in the browser (localStorage).

## Screenshots

<table>
  <tr>
    <td width="50%"><img src="docs/media/02-topics.png" alt="Topic picker with several allowed topics selected" /><br /><b>Topic picker</b>: tail several allowed topics at once.</td>
    <td width="50%"><img src="docs/media/07-filter.png" alt="Logs filtered live by the value 500" /><br /><b>Live filter</b> (<code>/</code>): matches any value in the record, here <code>500</code>.</td>
  </tr>
  <tr>
    <td><img src="docs/media/03-fields-view.png" alt="Fields view with aligned key=value columns" /><br /><b>Fields view</b>: aligned <code>key=value</code> columns, colored by type.</td>
    <td><img src="docs/media/04-json-view.png" alt="JSON view with one syntax-highlighted record per line" /><br /><b>JSON view</b>: one syntax-highlighted record per line.</td>
  </tr>
  <tr>
    <td><img src="docs/media/05-json-pretty.png" alt="JSON pretty view with indented multi-line records" /><br /><b>JSON pretty</b>: indented, multi-line records.</td>
    <td><img src="docs/media/06-field-picker.png" alt="Fields panel with auto-discovered fields selected and ordered per topic" /><br /><b>Field picker</b> (<code>S</code>): auto-discovered fields, chosen and ordered per topic.</td>
  </tr>
  <tr>
    <td><img src="docs/media/08-appearance.png" alt="Appearance panel with theme, font, font size and line height" /><br /><b>Appearance</b> (<code>T</code>): themes, fonts, font size and line height.</td>
    <td><img src="docs/media/09-presentation.png" alt="Full-screen presentation mode showing only the log stream" /><br /><b>Presentation mode</b> (<code>F</code>): full screen, logs only.</td>
  </tr>
</table>

> Screenshots and video were captured in demo mode (`DEMO_MODE=true`), so all data shown is synthetic.

## Quick Start with Docker Compose

```bash
cd lota
docker compose up -d --build
```

Then open your browser at: `http://<server-ip>:8080`

## Try It in Demo Mode (no Redpanda connection required)

```bash
docker run --rm -p 8080:8080 -e DEMO_MODE=true lota:latest
```

## Environment Variables
| Variable | Default | Description |
| :--- | :--- | :--- |
| `LISTEN_ADDR` | `:8080` | HTTP listen address |
| `REDPANDA_BROKERS` | `11.12.13.44:9092,...` | List of Redpanda brokers |
| `ALLOWED_TOPICS` | `vgca_ads_logs,va.nginx.*,...` | Topics allowed to be viewed |
| `DEFAULT_TOPIC` | `vgca_ads_logs` | Topic shown by default when the page opens |
| `DEFAULT_RATE` | `60` | Default lines-per-second limit (`0` = Full) |
| `DEMO_MODE` | `false` | Set to `true` to generate sample logs for UI testing |
