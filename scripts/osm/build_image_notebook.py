"""Embed the existing crawler in a self-contained CPU Kaggle notebook."""

import ast
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CORE = ROOT / "src/travel_intelligence/ingestion/osm_images.py"
PIPELINE = ROOT / "src/travel_intelligence/ingestion/osm_maps_images.py"


def runtime_sources():
    tree = ast.parse(CORE.read_text())
    names = {
        "Paused",
        "now",
        "atomic",
        "normalize",
        "Network",
        "robots_allowed",
        "image_limits",
        "validate_image",
        "encode_jpeg",
    }
    selected = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.ClassDef))
        and node.name in names
        or isinstance(node, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == "FORMATS" for t in node.targets)
    ]
    core = """from __future__ import annotations
import io, os, re, time, json, html, warnings, unicodedata, logging
from pathlib import Path
from contextlib import contextmanager
from datetime import datetime, timezone
import httpx
import yaml
from PIL import Image, ImageOps
REPOSITORY_ROOT = Path.cwd()
LOG = logging.getLogger(__name__)
def load_yaml(path):
    return yaml.safe_load(Path(path).read_text())
def source_places():
    raise RuntimeError("Standalone runtime requires --input-csv")
"""
    core += "\n\n".join(ast.unparse(node) for node in selected) + "\n"
    tree = ast.parse(PIPELINE.read_text())
    stripped = []
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith(
            "travel_intelligence"
        ):
            continue
        stripped.append(node)
    pipeline = ast.unparse(ast.Module(body=stripped, type_ignores=[]))
    imports = """from _osm_core import (REPOSITORY_ROOT, load_yaml, Network, Paused,
    atomic, encode_jpeg, normalize, now, source_places)
"""
    marker = "from __future__ import annotations"
    pipeline = pipeline.replace(marker, marker + "\n" + imports, 1)
    pipeline += '\nif __name__ == "__main__":\n    raise SystemExit(main())\n'
    return {"_osm_core.py": core, "_maps_pipeline.py": pipeline}


def build():
    cells = []

    def cell(kind, text):
        item = {
            "cell_type": kind,
            "id": f"cell-{len(cells):02d}",
            "metadata": {},
            "source": text,
        }
        if kind == "code":
            item.update(execution_count=None, outputs=[])
        cells.append(item)

    cell(
        "markdown",
        """# OSM attraction images on Kaggle CPU

Use five copies with BATCH_ID 0, 1, 2, 3 or 4. Attach the fixed exported input dataset.
Enable Internet and select Accelerator None. No Trino, Iceberg, Docker, systemd, GPU,
captioning or embedding is used. The current crawler code is embedded below.
Permission covers the collection scope confirmed by the operator. CAPTCHA/403/429 pauses
the current run. Do not rotate batches or accounts to bypass a refusal.

Use Save Version with Run All to persist Notebook Output. Attach saved output as
Input to resume a later session. This notebook stops cooperatively before a 10-hour wall
budget and retains checkpoint intent records even if a final forced stop is necessary.
""",
    )
    cell(
        "code",
        """import os, sys, time, json, csv, shutil
import subprocess, threading, signal, zipfile
from pathlib import Path
_SESSION_START = globals().setdefault("_SESSION_START", time.monotonic())
BATCH_ID = 0                     # Change only this value in the five notebook copies.
BATCH_SIZE = 2000
INPUT_DIR = None                  # Optional folder containing attractions.csv.
RESUME_DIR = None                 # Optional saved batch_N/attraction_images directory.
MAX_SESSION_SECONDS = 10 * 3600
STOP_MARGIN_SECONDS = 180
PERMISSION_CONFIRMED = True       # Rights confirmed by the operator.
assert BATCH_ID in range(5) and BATCH_SIZE == 2000
assert PERMISSION_CONFIRMED
os.environ["CUDA_VISIBLE_DEVICES"] = ""
os.environ["PLAYWRIGHT_BROWSERS_PATH"] = "/tmp/osm-playwright-browsers"
WORKING = Path("/kaggle/working")
WORKING.mkdir(parents=True, exist_ok=True)
print("CPU batch", BATCH_ID, "of 5; at most", BATCH_SIZE, "places")
""",
    )
    cell(
        "code",
        """def setup_command(command):
    elapsed = time.monotonic() - _SESSION_START
    budget = MAX_SESSION_SECONDS - elapsed - STOP_MARGIN_SECONDS
    if budget <= 0:
        raise RuntimeError("Session budget exhausted before crawler setup")
    subprocess.run(command, check=True, timeout=budget)
setup_command([sys.executable, "-m", "pip", "install", "--quiet",
               "playwright==1.66.0", "httpx==0.28.1", "Pillow==13.0.0",
               "PyYAML==6.0.2", "tqdm==4.70.1"])
setup_command([sys.executable, "-m", "playwright", "install",
               "--with-deps", "chromium"])
""",
    )
    cell(
        "markdown",
        (
            "This cell materializes the existing crawler without Lakehouse imports. "
            "Rebuild using build_image_notebook.py after changing shared code."
        ),
    )
    cell(
        "code",
        "RUNTIME_SOURCES = "
        + repr(runtime_sources())
        + """
RUNTIME = WORKING / "_crawler_runtime"
RUNTIME.mkdir(exist_ok=True)
for filename, content in RUNTIME_SOURCES.items():
    compile(content, filename, "exec")
    (RUNTIME / filename).write_text(content)
print("Embedded crawler ready")
""",
    )
    cell(
        "code",
        """if INPUT_DIR is None:
    matches = list(Path("/kaggle/input").rglob("attractions.csv"))
    if len(matches) != 1:
        raise ValueError("Set INPUT_DIR to the intended frozen input dataset")
    INPUT = matches[0].parent
else:
    INPUT = Path(INPUT_DIR)
manifest = json.loads((INPUT / "manifest.json").read_text())
assert manifest["batch_size"] == BATCH_SIZE and manifest["batch_count"] == 5
with (INPUT / "attractions.csv").open(encoding="utf-8", newline="") as stream:
    rows = list(csv.DictReader(stream))
ids = [row["place_id"] for row in rows]
assert ids == sorted(ids) and len(ids) == len(set(ids))
assert len(rows) == manifest["remaining_count"]
selected = rows[BATCH_ID * BATCH_SIZE:(BATCH_ID + 1) * BATCH_SIZE]
LABEL = f"batch_{BATCH_ID}"
assert len(selected) == manifest["batches"][LABEL]["count"]
BATCH_ROOT = WORKING / LABEL
BATCH_ROOT.mkdir(exist_ok=True)
OUTPUT = BATCH_ROOT / "attraction_images"
if not (OUTPUT / "checkpoint.jsonl").exists():
    seed = INPUT / "seeds" / LABEL / "attraction_images"
    if RESUME_DIR:
        resume = Path(RESUME_DIR)
    else:
        previous = [p for p in Path("/kaggle/input").rglob("attraction_images")
                    if p.parent.name == LABEL and INPUT not in p.parents]
        if len(previous) > 1:
            raise ValueError("Set RESUME_DIR to the intended saved batch output")
        resume = previous[0] if previous else seed
    info = json.loads((resume / "batch_info.json").read_text())
    assert info["export_id"] == manifest["export_id"] and info["batch_id"] == LABEL
    shutil.copytree(resume, OUTPUT, dirs_exist_ok=True)
    for copied in OUTPUT.rglob("*"):
        mode = 0o700 if copied.is_dir() else 0o600
        copied.chmod(copied.stat().st_mode | mode)
info = json.loads((OUTPUT / "batch_info.json").read_text())
assert info["export_id"] == manifest["export_id"] and info["batch_id"] == LABEL
assert info["place_ids"] == [r["place_id"] for r in selected]
CSV_PATH = BATCH_ROOT / "input.csv"
with CSV_PATH.open("w", encoding="utf-8", newline="") as stream:
    writer = csv.DictWriter(stream, fieldnames=rows[0].keys() if rows else ["place_id"])
    writer.writeheader(); writer.writerows(selected)
config = json.loads((INPUT / "image_config.json").read_text())
config.update(output_dir=str(OUTPUT), headless=True, max_width=700, jpeg_quality=75,
              images_per_place=3, max_image_bytes=30*1024*1024)
config["browser_executable_env"] = "OSM_KAGGLE_BROWSER_EXECUTABLE"
os.environ.pop("OSM_KAGGLE_BROWSER_EXECUTABLE", None)
CONFIG_PATH = BATCH_ROOT / "config.yaml"
# JSON is valid YAML and does not require another configuration parser here.
CONFIG_PATH.write_text(json.dumps(config, ensure_ascii=False, indent=2))
print("Selected", len(selected), "places; output", OUTPUT)
""",
    )
    cell(
        "code",
        """remaining = MAX_SESSION_SECONDS - (time.monotonic() - _SESSION_START)
soft_budget = remaining - STOP_MARGIN_SECONDS
command = [sys.executable, "-u", str(RUNTIME / "_maps_pipeline.py"), "--all",
           "--confirmed-permission", "--config", str(CONFIG_PATH),
           "--input-csv", str(CSV_PATH), "--output-dir", str(OUTPUT),
           "--max-runtime-seconds", str(max(0.01, soft_budget))]
returncode = None
if soft_budget > 0 and selected:
    process = subprocess.Popen(command, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT,
                               text=True, bufsize=1, start_new_session=True)
    def forward_output():
        for line in process.stdout:
            print(line, end="", flush=True)
    reader = threading.Thread(target=forward_output, daemon=True)
    reader.start()
    try:
        process.wait(timeout=max(1, remaining - 60))
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        process.send_signal(signal.SIGINT)
        try:
            budget = MAX_SESSION_SECONDS - (time.monotonic()-_SESSION_START)-10
            process.wait(timeout=min(45, max(1, budget)))
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            summary_path = OUTPUT / "summary.json"
            summary = (json.loads(summary_path.read_text())
                       if summary_path.exists() else {})
            summary.update(status="paused_notebook_deadline",
                           note="Checkpoint intent recovery applies on resume")
            summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    finally:
        returncode = process.returncode
        reader.join(timeout=2)
else:
    print("No new crawler process started: empty batch or session budget exhausted")
print("Crawler exit", returncode, "elapsed session seconds",
      round(time.monotonic()-_SESSION_START))
# An access pause is preserved as Notebook Output, never automatically restarted.
""",
    )
    cell(
        "code",
        """summary_path = OUTPUT / "summary.json"
summary = (json.loads(summary_path.read_text())
           if summary_path.exists() else {"status":"not_started"})
print(json.dumps(summary, ensure_ascii=False, indent=2))
archive = WORKING / f"{LABEL}-images.zip"
left = MAX_SESSION_SECONDS - (time.monotonic() - _SESSION_START)
if left >= 60:
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_STORED) as bundle:
        for path in sorted(BATCH_ROOT.rglob("*")):
            excluded = (path.name.endswith(".part")
                        or path.name in {"crawler.pid","crawler.lock"})
            if path.is_file() and not excluded:
                bundle.write(path, path.relative_to(WORKING))
    print("Notebook Output archive", archive, "bytes", archive.stat().st_size)
else:
    print("Zip skipped near deadline. Batch files remain in Notebook Output.")
print("Keep Save Version / Run All output to resume. Draft files are not a backup.")
""",
    )
    notebook = {
        "cells": cells,
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {"name": "python"},
            "kaggle": {
                "accelerator": "none",
                "isInternetEnabled": True,
                "isGpuEnabled": False,
                "language": "python",
                "sourceType": "notebook",
            },
        },
    }
    path = ROOT / "notebooks/osm_attraction_images_kaggle.ipynb"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(notebook, ensure_ascii=False, indent=2) + "\n")
    print(path)
    return notebook


if __name__ == "__main__":
    build()
