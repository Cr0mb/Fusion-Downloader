from __future__ import annotations

import os
import re
import sys
import time
import json
import math
import queue
import random
import logging
import threading
import subprocess
import uuid
from dataclasses import dataclass
from typing import Optional, Dict, Any, List, Tuple
from urllib.parse import urlparse, unquote

import requests
from requests.exceptions import RequestException, Timeout

import tkinter as tk
from tkinter import ttk, filedialog, messagebox

# -------------------------
# Logging
# -------------------------
logging.basicConfig(
    filename="download_log.txt",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

# -------------------------
# Tunables / Defaults
# -------------------------
APP_TITLE = "Fusion Downloader"
DEFAULT_OUTPUT_DIR = os.path.abspath("./downloads")
DEFAULT_RETRIES = 3
DEFAULT_PARALLEL = 2
DEFAULT_TIMEOUT = 30
CHUNK_SIZE = 1024 * 256  # KB
UI_TICK_MS = 80

SETTINGS_PATH = os.path.join(os.path.expanduser("~"), ".fusion_downloader.json")

FINISHED_STATUSES = {"DONE", "FAILED", "SKIP (exists)", "CANCELLED"}

DEFAULT_THEME = "clam"
THEME_DARK = "Fusion Dark"
THEME_RED = "Fusion Red"

DEFAULT_MENU = {
    "menu_open_file": True,
    "menu_open_folder": True,
    "menu_copy_url": True,
    "menu_remove_selected": True,
    "menu_clear_finished": True,
}

# -------------------------
# Helpers
# -------------------------
def _ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def _safe_filename(name: str) -> str:
    name = (name or "").strip().strip('"').strip("'").replace("\0", "")
    name = re.sub(r"[<>:\"/\\|?*\x00-\x1F]", "_", name)
    name = re.sub(r"\s+", " ", name).strip()
    return name or "download.bin"


def _format_bytes(n: float) -> str:
    if n is None or (isinstance(n, float) and math.isnan(n)):
        return "-"
    n = float(max(0.0, n))
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if n < 1024.0:
            return f"{n:.1f} {unit}"
        n /= 1024.0
    return f"{n:.1f} PB"


def _format_eta(seconds: Optional[float]) -> str:
    if seconds is None or seconds <= 0 or math.isinf(seconds) or math.isnan(seconds):
        return "-"
    s = int(seconds)
    h, rem = divmod(s, 3600)
    m, s = divmod(rem, 60)
    if h > 0:
        return f"{h:d}:{m:02d}:{s:02d}"
    return f"{m:d}:{s:02d}"


def _open_path(path: str) -> None:
    try:
        if sys.platform.startswith("win"):
            os.startfile(path)
        elif sys.platform == "darwin":
            subprocess.Popen(["open", path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        else:
            subprocess.Popen(["xdg-open", path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except Exception:
        pass


def _is_probably_url(s: str) -> bool:
    try:
        u = urlparse(s.strip())
        return u.scheme in ("http", "https") and bool(u.netloc)
    except Exception:
        return False


def _extract_filename_from_cd(cd: str) -> Optional[str]:
    if not cd:
        return None

    m = re.search(r'filename\*\s*=\s*([^;]+)', cd, flags=re.I)
    if m:
        val = m.group(1).strip().strip('"')
        parts = val.split("''", 1)
        if len(parts) == 2:
            return _safe_filename(unquote(parts[1]))
        return _safe_filename(unquote(val))

    m = re.search(r'filename\s*=\s*([^;]+)', cd, flags=re.I)
    if m:
        return _safe_filename(m.group(1).strip().strip('"'))

    return None


def _filename_from_url(url: str) -> str:
    try:
        parsed = urlparse(url)
        base = unquote(os.path.basename(parsed.path) if parsed.path else "")
        if not base or "." not in base:
            qs = parsed.query or ""
            m = re.search(r"(?:^|&)(?:filename|file)=([^&]+)", qs, flags=re.I)
            if m:
                base = unquote(m.group(1))
        if base:
            return _safe_filename(base)
    except Exception:
        pass
    return "download.bin"


def _head_or_probe(sess: requests.Session, url: str, timeout: int) -> Tuple[Optional[int], Optional[str], bool, str]:
    try:
        r = sess.head(url, allow_redirects=True, timeout=timeout)
        r.raise_for_status()
        cl = r.headers.get("Content-Length")
        cd = r.headers.get("Content-Disposition")
        ar = (r.headers.get("Accept-Ranges") or "").lower()
        accepts_ranges = "bytes" in ar
        size = int(cl) if cl and cl.isdigit() else None
        final_url = r.url or url
        return size, cd, accepts_ranges, final_url
    except Exception:
        try:
            r = sess.get(url, allow_redirects=True, stream=True, timeout=timeout, headers={"Range": "bytes=0-0"})
            r.raise_for_status()
            cl = r.headers.get("Content-Length")
            cd = r.headers.get("Content-Disposition")
            ar = (r.headers.get("Accept-Ranges") or "").lower()
            accepts_ranges = "bytes" in ar
            final_url = r.url or url
            size = int(cl) if cl and cl.isdigit() else None
            r.close()
            return size, cd, accepts_ranges, final_url
        except Exception:
            return None, None, False, url


def _unique_path(base_path: str) -> str:
    if not os.path.exists(base_path):
        return base_path

    root, ext = os.path.splitext(base_path)
    for i in range(1, 10_000):
        candidate = f"{root} ({i}){ext}"
        if not os.path.exists(candidate):
            return candidate
    return f"{root} ({uuid.uuid4().hex[:8]}){ext}"


# -------------------------
# Data
# -------------------------
@dataclass
class Job:
    key: str
    url: str
    output_dir: str
    retries: int
    timeout: int
    filename: Optional[str] = None
    final_path: Optional[str] = None
    total: Optional[int] = None
    downloaded: int = 0


@dataclass
class SpeedAverager:
    alpha: float = 0.25
    value: float = 0.0
    has_value: bool = False

    def update(self, sample: float) -> float:
        if sample <= 0:
            return self.value
        if not self.has_value:
            self.value = sample
            self.has_value = True
        else:
            self.value = self.alpha * sample + (1.0 - self.alpha) * self.value
        return self.value


# -------------------------
# Worker Pool
# -------------------------
class DownloaderPool:
    def __init__(self, ui_queue: "queue.Queue[Dict[str, Any]]", stop_event: threading.Event):
        self.ui_queue = ui_queue
        self.stop_event = stop_event

    def _emit(self, msg: Dict[str, Any]) -> None:
        self.ui_queue.put(msg)

    def _download_once(self, job: Job, sess: requests.Session) -> None:
        size, cd, accepts_ranges, final_url = _head_or_probe(sess, job.url, job.timeout)

        filename = (
            job.filename
            or _extract_filename_from_cd(cd or "")
            or _filename_from_url(final_url)
            or _filename_from_url(job.url)
        )
        filename = _safe_filename(filename)
        job.filename = filename

        _ensure_dir(job.output_dir)

        base_final = os.path.join(job.output_dir, filename)
        final_path = _unique_path(base_final)
        part_path = final_path + ".part"
        job.final_path = final_path

        if os.path.exists(final_path):
            self._emit({
                "type": "init",
                "key": job.key,
                "filename": os.path.basename(final_path),
                "total": size or 0,
                "downloaded": 0,
                "status": "SKIP (exists)",
                "url": job.url,
                "path": final_path,
            })
            self._emit({"type": "progress", "key": job.key, "downloaded": 0, "total": size or 0, "speed": 0.0, "eta": None})
            self._emit({"type": "status", "key": job.key, "status": "SKIP (exists)"})
            return

        resume_from = 0
        headers: Dict[str, str] = {}
        if accepts_ranges and os.path.exists(part_path):
            try:
                resume_from = os.path.getsize(part_path)
                if resume_from > 0:
                    headers["Range"] = f"bytes={resume_from}-"
            except OSError:
                resume_from = 0

        job.total = size
        job.downloaded = resume_from

        self._emit({
            "type": "init",
            "key": job.key,
            "filename": os.path.basename(final_path),
            "total": size or 0,
            "downloaded": resume_from,
            "status": "Starting...",
            "url": job.url,
            "path": final_path,
        })

        last_tick = time.time()
        last_bytes = resume_from
        speed_ema = SpeedAverager(alpha=0.22)

        self._emit({"type": "status", "key": job.key, "status": "Downloading..."})

        with sess.get(job.url, stream=True, timeout=job.timeout, headers=headers, allow_redirects=True) as r:
            r.raise_for_status()

            if resume_from and r.status_code == 200:
                try:
                    os.remove(part_path)
                except OSError:
                    pass
                resume_from = 0
                job.downloaded = 0
                last_bytes = 0

            if job.total is None:
                cl = r.headers.get("Content-Length")
                if cl and cl.isdigit() and r.status_code == 200:
                    job.total = int(cl)

            mode = "ab" if resume_from else "wb"
            with open(part_path, mode) as f:
                for chunk in r.iter_content(chunk_size=CHUNK_SIZE):
                    if self.stop_event.is_set():
                        self._emit({"type": "status", "key": job.key, "status": "CANCELLED"})
                        return
                    if not chunk:
                        continue

                    f.write(chunk)
                    job.downloaded += len(chunk)

                    now = time.time()
                    if now - last_tick >= 0.15:
                        dt = max(now - last_tick, 1e-6)
                        db = job.downloaded - last_bytes
                        last_bytes = job.downloaded
                        last_tick = now

                        inst_speed = db / dt
                        speed = speed_ema.update(inst_speed)

                        eta = None
                        if job.total and job.total > 0 and speed > 1:
                            eta = (job.total - job.downloaded) / speed

                        self._emit({
                            "type": "progress",
                            "key": job.key,
                            "downloaded": job.downloaded,
                            "total": int(job.total or 0),
                            "speed": speed,
                            "eta": eta,
                        })

        os.replace(part_path, final_path)
        self._emit({"type": "progress", "key": job.key, "downloaded": job.downloaded, "total": int(job.total or 0), "speed": 0.0, "eta": 0.0})
        self._emit({"type": "status", "key": job.key, "status": "DONE"})
        logging.info("Downloaded: %s", final_path)

    def start_pool(self, jobs: List[Job], parallel: int) -> None:
        q_jobs: "queue.Queue[Optional[Job]]" = queue.Queue()
        for j in jobs:
            q_jobs.put(j)
        for _ in range(parallel):
            q_jobs.put(None)

        def worker_loop(worker_id: int) -> None:
            sess = requests.Session()
            sess.headers.update({"User-Agent": f"{APP_TITLE}/1.1 (+requests)"})

            while not self.stop_event.is_set():
                j = q_jobs.get()
                if j is None:
                    return

                last_err: Optional[BaseException] = None
                for attempt in range(j.retries + 1):
                    if self.stop_event.is_set():
                        self._emit({"type": "status", "key": j.key, "status": "CANCELLED"})
                        return
                    try:
                        self._download_once(j, sess)
                        last_err = None
                        break
                    except (RequestException, Timeout, OSError, ValueError) as e:
                        last_err = e
                        msg = f"{type(e).__name__}: {e}".strip()
                        logging.error("Download error url=%s attempt=%d/%d err=%s", j.url, attempt + 1, j.retries + 1, msg)
                        self._emit({"type": "status", "key": j.key, "status": f"ERROR: {type(e).__name__}"})

                        if attempt >= j.retries:
                            break

                        backoff = min(2 ** attempt, 12) + random.uniform(0.0, 0.6)
                        self._emit({"type": "status", "key": j.key, "status": f"Retrying in {backoff:.1f}s..."})

                        end = time.time() + backoff
                        while time.time() < end:
                            if self.stop_event.is_set():
                                self._emit({"type": "status", "key": j.key, "status": "CANCELLED"})
                                return
                            time.sleep(0.1)

                if last_err is not None:
                    self._emit({"type": "status", "key": j.key, "status": f"FAILED: {last_err}"})

        threads = []
        for i in range(max(1, parallel)):
            t = threading.Thread(target=worker_loop, args=(i,), daemon=True)
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        self._emit({"type": "all_done"})


# -------------------------
# GUI
# -------------------------
class DownloaderApp(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title(APP_TITLE)
        self.minsize(1020, 680)

        self.ui_queue: "queue.Queue[Dict[str, Any]]" = queue.Queue()
        self.stop_event = threading.Event()

        self.jobs: List[Job] = []
        self.key_to_job: Dict[str, Job] = {}

        self.key_to_iid: Dict[str, str] = {}
        self.iid_to_key: Dict[str, str] = {}

        self.row_state: Dict[str, Dict[str, Any]] = {}

        settings = self._load_settings()
        self.output_dir = tk.StringVar(value=settings.get("output_dir", DEFAULT_OUTPUT_DIR))
        self.retries = tk.IntVar(value=int(settings.get("retries", DEFAULT_RETRIES)))
        self.parallel = tk.IntVar(value=int(settings.get("parallel", DEFAULT_PARALLEL)))
        self.timeout = tk.IntVar(value=int(settings.get("timeout", DEFAULT_TIMEOUT)))

        self.theme = tk.StringVar(value=settings.get("theme", DEFAULT_THEME))

        self.menu_open_file = tk.BooleanVar(value=bool(settings.get("menu_open_file", DEFAULT_MENU["menu_open_file"])))
        self.menu_open_folder = tk.BooleanVar(value=bool(settings.get("menu_open_folder", DEFAULT_MENU["menu_open_folder"])))
        self.menu_copy_url = tk.BooleanVar(value=bool(settings.get("menu_copy_url", DEFAULT_MENU["menu_copy_url"])))
        self.menu_remove_selected = tk.BooleanVar(value=bool(settings.get("menu_remove_selected", DEFAULT_MENU["menu_remove_selected"])))
        self.menu_clear_finished = tk.BooleanVar(value=bool(settings.get("menu_clear_finished", DEFAULT_MENU["menu_clear_finished"])))

        self._build_ui()
        self._poll_ui_queue()

        self.protocol("WM_DELETE_WINDOW", self._on_close)

    def _load_settings(self) -> Dict[str, Any]:
        try:
            with open(SETTINGS_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}

    def _save_settings(self) -> None:
        data = {
            "output_dir": self.output_dir.get(),
            "retries": int(self.retries.get()),
            "parallel": int(self.parallel.get()),
            "timeout": int(self.timeout.get()),
            "theme": self.theme.get(),
            "menu_open_file": bool(self.menu_open_file.get()),
            "menu_open_folder": bool(self.menu_open_folder.get()),
            "menu_copy_url": bool(self.menu_copy_url.get()),
            "menu_remove_selected": bool(self.menu_remove_selected.get()),
            "menu_clear_finished": bool(self.menu_clear_finished.get()),
        }
        try:
            with open(SETTINGS_PATH, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
        except Exception:
            pass

    def _build_ui(self) -> None:
        self.style = ttk.Style(self)
        self._register_custom_themes()

        try:
            themes = set(self.style.theme_names() or [])
            chosen = self.theme.get()
            if chosen not in themes:
                chosen = DEFAULT_THEME

            if chosen in (THEME_DARK, THEME_RED):
                self._apply_custom_theme(chosen)
            else:
                self.style.theme_use(chosen)

            self.theme.set(chosen)
        except Exception:
            pass

        root = ttk.Frame(self, padding=12)
        root.pack(fill="both", expand=True)

        header = ttk.Frame(root)
        header.pack(fill="x")

        ttk.Button(header, text="⚙", width=3, command=self._open_settings_dialog).pack(side="left")
        ttk.Label(header, text=APP_TITLE, font=("Segoe UI", 18, "bold")).pack(side="left", padx=(8, 0))
        ttk.Label(header, text="Paste URLs → Add → Download", font=("Segoe UI", 10)).pack(side="left", padx=12)

        # Settings
        settings = ttk.LabelFrame(root, text="Settings", padding=12)
        settings.pack(fill="x", pady=(12, 10))

        ttk.Label(settings, text="Output folder:").grid(row=0, column=0, sticky="w")
        out_entry = ttk.Entry(settings, textvariable=self.output_dir)
        out_entry.grid(row=0, column=1, sticky="we", padx=(8, 8))
        ttk.Button(settings, text="Browse…", command=self._browse_output).grid(row=0, column=2, sticky="e")
        ttk.Button(settings, text="Open", command=lambda: _open_path(self.output_dir.get())).grid(row=0, column=3, sticky="e", padx=(8, 0))

        ttk.Label(settings, text="Retries:").grid(row=1, column=0, sticky="w", pady=(10, 0))
        ttk.Spinbox(settings, from_=0, to=50, textvariable=self.retries, width=6).grid(row=1, column=1, sticky="w", padx=(8, 0), pady=(10, 0))

        ttk.Label(settings, text="Parallel:").grid(row=1, column=1, sticky="w", padx=(130, 0), pady=(10, 0))
        ttk.Spinbox(settings, from_=1, to=32, textvariable=self.parallel, width=6).grid(row=1, column=1, sticky="w", padx=(195, 0), pady=(10, 0))

        ttk.Label(settings, text="Timeout (s):").grid(row=1, column=1, sticky="w", padx=(280, 0), pady=(10, 0))
        ttk.Spinbox(settings, from_=5, to=600, textvariable=self.timeout, width=7).grid(row=1, column=1, sticky="w", padx=(365, 0), pady=(10, 0))

        settings.columnconfigure(1, weight=1)

        input_frame = ttk.LabelFrame(root, text="URLs (one per line)", padding=12)
        input_frame.pack(fill="x", pady=(0, 10))

        self.url_text = tk.Text(input_frame, height=6, wrap="none", font=("Consolas", 10))
        self.url_text.pack(fill="x", expand=False)

        btns = ttk.Frame(root)
        btns.pack(fill="x", pady=(0, 10))

        ttk.Button(btns, text="Add to Queue", command=self._add_to_queue).pack(side="left")
        ttk.Button(btns, text="Clear URLs", command=lambda: self.url_text.delete("1.0", "end")).pack(side="left", padx=8)

        ttk.Separator(btns, orient="vertical").pack(side="left", fill="y", padx=10)

        ttk.Button(btns, text="Remove Selected", command=self._remove_selected).pack(side="left")
        ttk.Button(btns, text="Clear Finished", command=self._clear_finished).pack(side="left", padx=8)

        self.download_btn = ttk.Button(btns, text="Download", command=self._start_downloads)
        self.download_btn.pack(side="right")

        self.stop_btn = ttk.Button(btns, text="Stop", command=self._stop_downloads, state="disabled")
        self.stop_btn.pack(side="right", padx=8)

        table_frame = ttk.LabelFrame(root, text="Queue", padding=12)
        table_frame.pack(fill="both", expand=True)

        cols = ("file", "status", "progress", "speed", "eta", "downloaded", "total")
        self.tree = ttk.Treeview(table_frame, columns=cols, show="headings", height=14)
        for c, label, w, anchor in [
            ("file", "File", 360, "w"),
            ("status", "Status", 220, "w"),
            ("progress", "Progress", 85, "center"),
            ("speed", "Speed", 100, "e"),
            ("eta", "ETA", 80, "center"),
            ("downloaded", "Downloaded", 120, "e"),
            ("total", "Total", 120, "e"),
        ]:
            self.tree.heading(c, text=label)
            self.tree.column(c, width=w, anchor=anchor)

        vsb = ttk.Scrollbar(table_frame, orient="vertical", command=self.tree.yview)
        self.tree.configure(yscrollcommand=vsb.set)
        self.tree.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")

        self.tree.bind("<Double-1>", self._on_double_click)
        self.tree.bind("<Button-3>", self._on_right_click)

        self.menu = tk.Menu(self, tearoff=0)
        self._rebuild_context_menu()

        footer = ttk.Frame(root)
        footer.pack(fill="x", pady=(10, 0))

        self.overall_label = ttk.Label(footer, text="Overall: 0 / 0 finished")
        self.overall_label.pack(side="left")

        self.overall_bar = ttk.Progressbar(footer, length=260, mode="determinate", maximum=100)
        self.overall_bar.pack(side="left", padx=10)

        self.overall_bytes = ttk.Label(footer, text="0 B / 0 B")
        self.overall_bytes.pack(side="left", padx=(10, 0))

        self._update_overall()

    def _rebuild_context_menu(self) -> None:
        try:
            self.menu.delete(0, "end")
        except Exception:
            self.menu = tk.Menu(self, tearoff=0)

        added_any = False

        if self.menu_open_file.get():
            self.menu.add_command(label="Open file (DONE)", command=self._menu_open_file)
            added_any = True

        if self.menu_open_folder.get():
            self.menu.add_command(label="Open output folder", command=self._menu_open_folder)
            added_any = True

        if self.menu_copy_url.get():
            if added_any:
                self.menu.add_separator()
            self.menu.add_command(label="Copy URL", command=self._menu_copy_url)
            added_any = True

        if self.menu_remove_selected.get() or self.menu_clear_finished.get():
            if added_any:
                self.menu.add_separator()

            if self.menu_remove_selected.get():
                self.menu.add_command(label="Remove selected", command=self._remove_selected)

            if self.menu_clear_finished.get():
                self.menu.add_command(label="Clear finished", command=self._clear_finished)

        if self.menu.index("end") is None:
            self.menu.add_command(label="(Menu disabled)", command=lambda: None)

    def _open_settings_dialog(self) -> None:
        win = tk.Toplevel(self)
        win.title("Settings")
        win.resizable(False, False)
        win.transient(self)
        win.grab_set()

        outer = ttk.Frame(win, padding=12)
        outer.pack(fill="both", expand=True)

        nb = ttk.Notebook(outer)
        nb.pack(fill="both", expand=True)

        # ---------------------------
        # Tab: Download Settings
        # ---------------------------
        tab_dl = ttk.Frame(nb, padding=12)
        nb.add(tab_dl, text="Downloads")

        ttk.Label(tab_dl, text="Output folder:").grid(row=0, column=0, sticky="w")
        ttk.Entry(tab_dl, textvariable=self.output_dir, width=52).grid(row=0, column=1, sticky="we", padx=(8, 8))
        ttk.Button(tab_dl, text="Browse…", command=self._browse_output).grid(row=0, column=2, sticky="e")

        ttk.Label(tab_dl, text="Retries:").grid(row=1, column=0, sticky="w", pady=(10, 0))
        ttk.Spinbox(tab_dl, from_=0, to=50, textvariable=self.retries, width=8).grid(row=1, column=1, sticky="w", padx=(8, 0), pady=(10, 0))

        ttk.Label(tab_dl, text="Parallel:").grid(row=2, column=0, sticky="w", pady=(10, 0))
        ttk.Spinbox(tab_dl, from_=1, to=32, textvariable=self.parallel, width=8).grid(row=2, column=1, sticky="w", padx=(8, 0), pady=(10, 0))

        ttk.Label(tab_dl, text="Timeout (s):").grid(row=3, column=0, sticky="w", pady=(10, 0))
        ttk.Spinbox(tab_dl, from_=5, to=600, textvariable=self.timeout, width=8).grid(row=3, column=1, sticky="w", padx=(8, 0), pady=(10, 0))

        tab_dl.columnconfigure(1, weight=1)

        # ---------------------------
        # Tab: Menu + Theme
        # ---------------------------
        tab_menu = ttk.Frame(nb, padding=12)
        nb.add(tab_menu, text="Menu")

        ttk.Label(tab_menu, text="Right-click menu items:").grid(row=0, column=0, sticky="w", pady=(0, 6))

        ttk.Checkbutton(tab_menu, text="Open file (DONE)", variable=self.menu_open_file).grid(row=1, column=0, sticky="w")
        ttk.Checkbutton(tab_menu, text="Open output folder", variable=self.menu_open_folder).grid(row=2, column=0, sticky="w")
        ttk.Checkbutton(tab_menu, text="Copy URL", variable=self.menu_copy_url).grid(row=3, column=0, sticky="w")
        ttk.Checkbutton(tab_menu, text="Remove selected", variable=self.menu_remove_selected).grid(row=4, column=0, sticky="w")
        ttk.Checkbutton(tab_menu, text="Clear finished", variable=self.menu_clear_finished).grid(row=5, column=0, sticky="w")

        ttk.Separator(tab_menu).grid(row=6, column=0, sticky="we", pady=10)

        ttk.Label(tab_menu, text="Theme:").grid(row=7, column=0, sticky="w")

        themes = list(self.style.theme_names() or [])
        if THEME_DARK not in themes:
            themes.append(THEME_DARK)
        if THEME_RED not in themes:
            themes.append(THEME_RED)

        ttk.Combobox(
            tab_menu,
            values=themes,
            textvariable=self.theme,
            state="readonly",
            width=22,
        ).grid(row=8, column=0, sticky="w", pady=(6, 0))

        def _apply() -> None:
            try:
                chosen = self.theme.get()
                if chosen in (THEME_DARK, THEME_RED):
                    self._apply_custom_theme(chosen)
                else:
                    if chosen in set(self.style.theme_names() or []):
                        self.style.theme_use(chosen)
            except Exception:
                pass

            self._save_settings()
            self._rebuild_context_menu()

        btns = ttk.Frame(outer)
        btns.pack(fill="x", pady=(12, 0))

        ttk.Button(btns, text="Apply", command=_apply).pack(side="right")
        ttk.Button(btns, text="Close", command=lambda: (_apply(), win.destroy())).pack(side="right", padx=(0, 8))

    def _register_custom_themes(self) -> None:
        try:
            base = "clam"
            names = set(self.style.theme_names() or [])
            if base not in names:
                base = self.style.theme_use()

            if THEME_DARK not in names:
                self.style.theme_create(THEME_DARK, parent=base, settings={})
            if THEME_RED not in names:
                self.style.theme_create(THEME_RED, parent=base, settings={})
        except Exception:
            pass

    def _apply_custom_theme(self, name: str) -> None:
        try:
            self.style.theme_use(name)
        except Exception:
            return

        if name == THEME_DARK:
            bg = "#121212"
            panel = "#1b1b1b"
            panel2 = "#202020"
            fg = "#e6e6e6"
            muted = "#b6b6b6"
            border = "#2c2c2c"
            accent = "#3a7bd5"
            select = "#2a2f3a"
        elif name == THEME_RED:
            bg = "#140606"
            panel = "#1b0a0a"
            panel2 = "#220d0d"
            fg = "#f2eaea"
            muted = "#d6bcbc"
            border = "#3a1414"
            accent = "#d12b2b"
            select = "#2a0f10"
        else:
            return

        s = self.style

        s.configure(".", background=bg, foreground=fg)

        s.configure("TFrame", background=bg)
        s.configure("TLabelframe", background=bg, foreground=fg, bordercolor=border)
        s.configure("TLabelframe.Label", background=bg, foreground=fg)

        s.configure("TLabel", background=bg, foreground=fg)

        s.configure(
            "TButton",
            background=panel,
            foreground=fg,
            bordercolor=border,
            focusthickness=0,
            padding=(10, 6),
        )
        s.map(
            "TButton",
            background=[("active", panel2), ("pressed", panel2), ("disabled", bg)],
            foreground=[("disabled", muted)],
            bordercolor=[("active", border)],
        )

        s.configure(
            "TEntry",
            fieldbackground=panel,
            background=panel,
            foreground=fg,
            bordercolor=border,
            insertcolor=fg,
        )
        s.map("TEntry", fieldbackground=[("disabled", bg)], foreground=[("disabled", muted)])

        s.configure(
            "TSpinbox",
            fieldbackground=panel,
            background=panel,
            foreground=fg,
            bordercolor=border,
            insertcolor=fg,
        )

        s.configure(
            "TCombobox",
            fieldbackground=panel,
            background=panel,
            foreground=fg,
            bordercolor=border,
            arrowsize=14,
        )
        s.map(
            "TCombobox",
            fieldbackground=[("readonly", panel), ("disabled", bg)],
            foreground=[("disabled", muted)],
            background=[("active", panel2)],
        )

        s.configure("TNotebook", background=bg, bordercolor=border)
        s.configure("TNotebook.Tab", background=panel, foreground=fg, padding=(10, 6))
        s.map("TNotebook.Tab", background=[("selected", panel2), ("active", panel2)], foreground=[("disabled", muted)])

        s.configure("Treeview", background=panel, fieldbackground=panel, foreground=fg, bordercolor=border, rowheight=22)
        s.map("Treeview", background=[("selected", select)], foreground=[("selected", fg)])

        s.configure("Treeview.Heading", background=panel2, foreground=fg, bordercolor=border)
        s.map("Treeview.Heading", background=[("active", panel2)])

        s.configure("TProgressbar", background=accent, troughcolor=panel, bordercolor=border, lightcolor=accent, darkcolor=accent)

        s.configure("Vertical.TScrollbar", background=panel, troughcolor=bg, bordercolor=border, arrowcolor=fg)
        s.map("Vertical.TScrollbar", background=[("active", panel2)], arrowcolor=[("disabled", muted)])


    def _browse_output(self) -> None:
        d = filedialog.askdirectory(initialdir=self.output_dir.get() or os.getcwd(), title="Select output folder")
        if d:
            self.output_dir.set(d)
            self._save_settings()

    def _parse_urls(self, raw: str) -> List[str]:
        raw = (raw or "").strip()
        if not raw:
            return []

        urls: List[str] = []
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            if "," in line and "http" in line:
                urls.extend([u.strip() for u in line.split(",") if u.strip()])
            else:
                urls.append(line)

        seen = set()
        out = []
        for u in urls:
            u2 = u.strip()
            if not u2:
                continue
            if u2 in seen:
                continue
            seen.add(u2)
            out.append(u2)
        return out

    def _add_to_queue(self) -> None:
        raw = self.url_text.get("1.0", "end")
        urls = self._parse_urls(raw)
        if not urls:
            messagebox.showinfo("No URLs", "Paste at least one URL.")
            return

        good: List[str] = []
        bad: List[str] = []
        for u in urls:
            (good if _is_probably_url(u) else bad).append(u)

        if not good:
            messagebox.showerror("Invalid URLs", "No valid http/https URLs found.")
            return

        existing_urls = {j.url for j in self.jobs}
        deduped = [u for u in good if u not in existing_urls]

        if not deduped and not bad:
            messagebox.showinfo("Nothing to add", "All URLs are already in the queue.")
            return

        outdir = self.output_dir.get()
        r = int(self.retries.get())
        t = int(self.timeout.get())

        added = 0
        for u in deduped:
            key = uuid.uuid4().hex
            j = Job(key=key, url=u, output_dir=outdir, retries=r, timeout=t)
            self.jobs.append(j)
            self.key_to_job[key] = j
            self._insert_row(j)
            added += 1

        self._save_settings()
        self._update_overall()

        msg = f"Added {added} URL(s) to the queue."
        if bad:
            msg += f"\nSkipped {len(bad)} invalid line(s)."
        if good and not deduped:
            msg += "\n(All valid URLs were already queued.)"
        messagebox.showinfo("Queue updated", msg)

    def _insert_row(self, job: Job) -> None:
        iid = job.key
        self.tree.insert(
            "",
            "end",
            iid=iid,
            values=(
                "(resolving…)",
                "Queued",
                "0%",
                "-",
                "-",
                "0 B",
                "-",
            ),
        )
        self.key_to_iid[job.key] = iid
        self.iid_to_key[iid] = job.key
        self.row_state[job.key] = {"status": "Queued", "downloaded": 0, "total": 0, "pct": 0}

    def _selected_keys(self) -> List[str]:
        keys: List[str] = []
        for iid in self.tree.selection():
            if iid in self.iid_to_key:
                keys.append(self.iid_to_key[iid])
        return keys

    def _remove_selected(self) -> None:
        if self.stop_btn["state"] == "normal":
            messagebox.showinfo("Busy", "Stop downloads before removing items.")
            return

        keys = set(self._selected_keys())
        if not keys:
            return

        self.jobs = [j for j in self.jobs if j.key not in keys]
        for k in keys:
            self.key_to_job.pop(k, None)
            self.row_state.pop(k, None)

        for k in keys:
            iid = self.key_to_iid.pop(k, None)
            if iid:
                self.iid_to_key.pop(iid, None)
                try:
                    self.tree.delete(iid)
                except Exception:
                    pass

        self._update_overall()

    def _clear_finished(self) -> None:
        if self.stop_btn["state"] == "normal":
            messagebox.showinfo("Busy", "Stop downloads before clearing items.")
            return

        to_remove: List[str] = []
        for k, st in self.row_state.items():
            if st.get("status") in FINISHED_STATUSES:
                to_remove.append(k)

        if not to_remove:
            return

        keep_jobs: List[Job] = []
        for j in self.jobs:
            if j.key not in set(to_remove):
                keep_jobs.append(j)
        self.jobs = keep_jobs

        for k in to_remove:
            self.key_to_job.pop(k, None)
            self.row_state.pop(k, None)
            iid = self.key_to_iid.pop(k, None)
            if iid:
                self.iid_to_key.pop(iid, None)
                try:
                    self.tree.delete(iid)
                except Exception:
                    pass

        self._update_overall()

    def _start_downloads(self) -> None:
        if not self.jobs:
            messagebox.showinfo("Queue empty", "Add URLs to the queue first.")
            return

        out = self.output_dir.get()
        r = int(self.retries.get())
        p = max(1, int(self.parallel.get()))
        t = int(self.timeout.get())

        for j in self.jobs:
            j.output_dir = out
            j.retries = r
            j.timeout = t

        self._save_settings()

        self.stop_event.clear()
        self.download_btn.config(state="disabled")
        self.stop_btn.config(state="normal")

        pool = DownloaderPool(self.ui_queue, self.stop_event)
        threading.Thread(target=pool.start_pool, args=(self.jobs[:], p), daemon=True).start()

    def _stop_downloads(self) -> None:
        self.stop_event.set()
        self.stop_btn.config(state="disabled")

    def _on_double_click(self, _evt) -> None:
        keys = self._selected_keys()
        if not keys:
            return
        k = keys[0]
        job = self.key_to_job.get(k)
        if not job or not job.final_path:
            return
        st = self.row_state.get(k, {}).get("status", "")
        if st == "DONE" and os.path.exists(job.final_path):
            _open_path(job.final_path)

    def _on_close(self) -> None:
        if self.stop_btn["state"] == "normal":
            if not messagebox.askyesno("Quit", "Downloads are running. Stop and quit?"):
                return
            self.stop_event.set()
        self._save_settings()
        self.destroy()

    def _on_right_click(self, event) -> None:
        try:
            iid = self.tree.identify_row(event.y)
            if iid:
                self.tree.selection_set(iid)
            self.menu.tk_popup(event.x_root, event.y_root)
        finally:
            try:
                self.menu.grab_release()
            except Exception:
                pass

    def _menu_open_file(self) -> None:
        keys = self._selected_keys()
        if not keys:
            return
        k = keys[0]
        job = self.key_to_job.get(k)
        if not job or not job.final_path:
            return
        st = self.row_state.get(k, {}).get("status", "")
        if st == "DONE" and os.path.exists(job.final_path):
            _open_path(job.final_path)

    def _menu_open_folder(self) -> None:
        _open_path(self.output_dir.get())

    def _menu_copy_url(self) -> None:
        keys = self._selected_keys()
        if not keys:
            return
        k = keys[0]
        job = self.key_to_job.get(k)
        if not job:
            return
        self.clipboard_clear()
        self.clipboard_append(job.url)

    def _poll_ui_queue(self) -> None:
        try:
            while True:
                msg = self.ui_queue.get_nowait()
                self._handle_ui_msg(msg)
        except queue.Empty:
            pass

        self._update_overall()
        self.after(UI_TICK_MS, self._poll_ui_queue)

    def _handle_ui_msg(self, msg: Dict[str, Any]) -> None:
        t = msg.get("type")
        key = msg.get("key")

        if t == "init" and key:
            iid = self.key_to_iid.get(key)
            if not iid:
                return
            filename = msg.get("filename", "(file)")
            total = int(msg.get("total", 0) or 0)
            downloaded = int(msg.get("downloaded", 0) or 0)
            status = msg.get("status", "Starting...")

            self.tree.item(
                iid,
                values=(
                    filename,
                    status,
                    "0%",
                    "-",
                    "-",
                    _format_bytes(downloaded),
                    _format_bytes(total) if total else "-",
                ),
            )

            self.row_state[key] = {"status": status, "downloaded": downloaded, "total": total, "pct": 0}

            job = self.key_to_job.get(key)
            if job:
                job.final_path = msg.get("path") or job.final_path
                job.filename = filename

        elif t == "status" and key:
            iid = self.key_to_iid.get(key)
            if not iid:
                return

            status = msg.get("status", "")
            vals = list(self.tree.item(iid, "values"))
            vals[1] = status or vals[1]
            self.tree.item(iid, values=tuple(vals))

            st = self.row_state.get(key, {})
            st["status"] = vals[1]
            self.row_state[key] = st

        elif t == "progress" and key:
            iid = self.key_to_iid.get(key)
            if not iid:
                return

            downloaded = int(msg.get("downloaded", 0) or 0)
            total = int(msg.get("total", 0) or 0)
            speed = float(msg.get("speed", 0.0) or 0.0)
            eta = msg.get("eta", None)

            pct = 0
            if total > 0:
                pct = max(0, min(100, int(downloaded * 100 / total)))

            vals = list(self.tree.item(iid, "values"))
            vals[2] = f"{pct}%"
            vals[3] = f"{_format_bytes(speed)}/s" if speed > 1 else "-"
            vals[4] = _format_eta(float(eta)) if eta is not None else "-"
            vals[5] = _format_bytes(downloaded)
            if total > 0:
                vals[6] = _format_bytes(total)
            self.tree.item(iid, values=tuple(vals))

            st = self.row_state.get(key, {})
            st["downloaded"] = downloaded
            st["total"] = total
            st["pct"] = pct
            self.row_state[key] = st

        elif t == "all_done":
            self.download_btn.config(state="normal")
            self.stop_btn.config(state="disabled")
            if self.stop_event.is_set():
                messagebox.showinfo("Stopped", "Downloads stopped.")
            else:
                messagebox.showinfo("Done", "All downloads finished.")

    def _update_overall(self) -> None:
        total_rows = len(self.row_state)
        if total_rows == 0:
            self.overall_label.config(text="Overall: 0 / 0 finished")
            self.overall_bar["value"] = 0
            self.overall_bytes.config(text="0 B / 0 B")
            return

        finished = 0
        bytes_done = 0
        bytes_total = 0
        pct_sum = 0

        for st in self.row_state.values():
            status = st.get("status", "")
            d = int(st.get("downloaded", 0) or 0)
            tot = int(st.get("total", 0) or 0)
            pct = int(st.get("pct", 0) or 0)

            if status in FINISHED_STATUSES:
                finished += 1

            bytes_done += max(0, d)
            if tot > 0:
                bytes_total += tot
            pct_sum += max(0, min(100, pct))

        avg_pct = pct_sum / max(1, total_rows)
        self.overall_bar["value"] = avg_pct
        self.overall_label.config(text=f"Overall: {finished} / {total_rows} finished")
        if bytes_total > 0:
            self.overall_bytes.config(text=f"{_format_bytes(bytes_done)} / {_format_bytes(bytes_total)}")
        else:
            self.overall_bytes.config(text=f"{_format_bytes(bytes_done)} / -")


if __name__ == "__main__":
    app = DownloaderApp()
    app.mainloop()
