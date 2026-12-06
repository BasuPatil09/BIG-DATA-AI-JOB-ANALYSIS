from __future__ import annotations

import re
import sys
from pathlib import Path

import nbformat
from nbconvert import HTMLExporter, MarkdownExporter
from nbconvert.preprocessors import ExecutePreprocessor
from nbconvert.writers import FilesWriter
from traitlets.config import Config

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "notebooks" / "04_ai_job_market_dashboard.ipynb"
CSS_FILE = ROOT / "scripts" / "dashboard.css"
TIMEOUT_SECONDS = 1800
PAGE_TITLE = "AI Job Market Intelligence: dashboard"


def exporter_config() -> Config:
    cfg = Config()
    cfg.TagRemovePreprocessor.enabled = True
    cfg.TagRemovePreprocessor.remove_all_outputs_tags = {"hide-output"}
    return cfg


def style_page(body: str) -> str:
    """Add the stylesheet to nbconvert's HTML and drop its scripts. Fails loudly if its structure ever changes."""
    css = CSS_FILE.read_text(encoding="utf-8")
    steps = [
        (r"</head>", f'<meta name="viewport" content="width=device-width, initial-scale=1">\n<style id="dashboard-css">\n{css}\n</style>\n</head>'),
        (r'<body class="jp-Notebook"', '<body class="jp-Notebook dashboard"'),
    ]
    # nbconvert adds require.js, MathJax and a Mermaid loader from a CDN. This page has no formulas, diagrams or widgets,
    # so they are removed: the page needs no internet, no script runs, and MathJax cannot misread "$" amounts as formulas.
    body = re.sub(r"<script\b.*?</script>", "", body, flags=re.S)
    for pattern, repl in steps:
        body, count = re.subn(pattern, repl, body, count=1)
        if count != 1:
            raise RuntimeError(f"Could not apply the page styling: pattern {pattern!r} not found in nbconvert's HTML "
                               "(did a new nbconvert version change its template?)")
    return body


def main() -> None:
    if not NOTEBOOK.exists():
        sys.exit(f"Notebook not found: {NOTEBOOK}")
    if not CSS_FILE.exists():
        sys.exit(f"Stylesheet not found: {CSS_FILE}")
    nb = nbformat.read(NOTEBOOK, as_version=4)
    print(f"[INFO] executing {NOTEBOOK.name} once ...", flush=True)
    ExecutePreprocessor(timeout=TIMEOUT_SECONDS).preprocess(nb, {"metadata": {"path": str(NOTEBOOK.parent)}})

    options = {"exclude_input": True, "exclude_input_prompt": True, "exclude_output_prompt": True}

    body, resources = HTMLExporter(config=exporter_config(), **options).from_notebook_node(
        nb, resources={"metadata": {"name": PAGE_TITLE}})
    FilesWriter(build_directory=str(ROOT / "reports")).write(style_page(body), resources, notebook_name=NOTEBOOK.stem)
    print(f"[OK]   reports/{NOTEBOOK.stem}.html")

    body, resources = MarkdownExporter(config=exporter_config(), **options).from_notebook_node(
        nb, resources={"unique_key": "results", "output_files_dir": "results_files"})
    FilesWriter(build_directory=str(ROOT / "docs")).write(body, resources, notebook_name="results")
    print("[OK]   docs/results.md")


if __name__ == "__main__":
    main()
