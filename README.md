# Fusion Downloader

A stable and fully featured multi-download GUI application written in Python using Tkinter.  
This project is a major evolution of the original **File-Downloader** repository and replaces the
console-based workflow with a responsive graphical interface, safe concurrency, and advanced
download management.

The original repository is preserved for history and attribution:
https://github.com/Cr0mb/File-Downloader/

* Replaced argparse + console workflow with a GUI
* Removed blocking input prompts
* Added safe concurrency using a worker pool
* Added resume, retry backoff, and atomic file writes
* Added queue management, progress tracking, and persistence
* Improved stability, performance, and usability

---

## Features

- Graphical user interface (Tkinter)
- Paste multiple URLs (one per line or comma-separated)
- Automatic filename detection from:
  - Content-Disposition headers
  - Final redirected URL
- Output directory picker with quick open
- Parallel downloads using a worker pool
- Graceful stop and cancellation
- Per-file progress, speed, and ETA
- Overall progress bar with finished count
- Resume support using HTTP Range and `.part` files
- Automatic filename collision handling (file (1).ext, file (2).ext, etc.)
- Retry system with exponential backoff and jitter
- Persistent settings saved to `~/.gui_downloader.json`
- Right-click context menu:
  - Open downloaded file
  - Open output folder
  - Copy URL
  - Remove selected
  - Clear finished
- Double-click to open completed downloads
- Detailed logging to `download_log.txt`

---

## Screenshots

<img width="1150" height="795" alt="image" src="https://github.com/user-attachments/assets/70c053bc-acb0-4f09-9abc-f9419fa709fb" />


---

## Installation

### Requirements

- Python 3.9+
- `requests`

Install dependencies:

```bash
pip install requests
````

---

## Usage

Run the application:

```bash
python downloader.py
```

### Basic workflow

1. Paste one or more download URLs into the URL box.
2. Click **Add to Queue**.
3. Choose your output directory if needed.
4. Adjust retries, parallel downloads, or timeout.
5. Click **Download**.
6. Monitor progress, speed, and ETA in real time.
7. Double-click a completed file to open it.

---

## Settings

The following settings are persisted automatically between runs:

* Output directory
* Retry count
* Parallel download count
* Timeout (seconds)

Settings are stored in:

```
~/.gui_downloader.json
```

---

## Resume Support

If a download is interrupted:

* Partial data is saved as `.part`
* If the server supports HTTP Range requests, the download resumes automatically
* If Range is ignored, the download safely restarts from the beginning

---

## Error Handling

* Network and filesystem errors are caught and logged
* Failed downloads retry automatically using exponential backoff
* Errors do not crash the application
* Status messages are shown per file

---

## Logging

All activity is logged to:

```
download_log.txt
```

Logs:

* Successful downloads
* Retry attempts
* Network failures
* Final failure reasons

