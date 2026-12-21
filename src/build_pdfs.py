"""Convert report Markdown files to styled HTML and PDF using wkhtmltopdf.

Usage:
    python src/build_pdfs.py                 # builds default report list
    python src/build_pdfs.py reports/Week3_BI_Report_Draft.md
"""
import re
import subprocess
import sys
from pathlib import Path

import markdown

BASE_DIR = Path(r"C:\HTSA")
REPORTS_DIR = BASE_DIR / "reports"
WKHTMLTOPDF = Path(r"C:\Program Files\wkhtmltopdf\bin\wkhtmltopdf.exe")

DEFAULT_FILES = [
    REPORTS_DIR / "Week2_Submission_Report.md",
    REPORTS_DIR / "Week3_BI_Report_Draft.md",
    REPORTS_DIR / "week3_eda_report.md",
]

CSS = """
@page { size: A4; margin: 16mm 14mm; }
body { font-family: 'Segoe UI', Arial, sans-serif; color: #1c2733; font-size: 10.5pt; line-height: 1.45; }
h1 { color: #14324f; font-size: 21pt; border-bottom: 3px solid #1d4e89; padding-bottom: 6px; margin-top: 0; }
h2 { color: #1d4e89; font-size: 14pt; margin-top: 20px; border-bottom: 1px solid #dbe3ea; padding-bottom: 3px; }
h3 { color: #14324f; font-size: 11.5pt; margin-top: 14px; }
table { border-collapse: collapse; width: 100%; margin: 8px 0 12px; font-size: 9pt; page-break-inside: avoid; }
th { background: #1d4e89; color: white; padding: 5px 6px; text-align: left; border: 1px solid #c9d4de; }
td { padding: 4px 6px; border: 1px solid #d5dde5; vertical-align: top; }
tr:nth-child(even) td { background: #f5f8fb; }
code { background: #eef2f6; padding: 1px 4px; border-radius: 3px; font-size: 9pt; }
pre { background: #f2f5f8; border: 1px solid #d9e1e8; padding: 8px; border-radius: 5px; font-size: 8.5pt; white-space: pre-wrap; }
img { max-width: 100%; height: auto; border: 1px solid #d9e1e8; margin: 6px 0; }
blockquote { border-left: 4px solid #1d4e89; margin-left: 0; padding-left: 10px; color: #4a5a69; }
ul, ol { margin-top: 4px; }
a { color: #1d4e89; }
.page-break { page-break-before: always; }
"""


def md_to_html(md_text: str) -> str:
    return markdown.markdown(
        md_text,
        extensions=["tables", "fenced_code", "sane_lists", "toc", "attr_list"],
    )


def build_one(md_path: Path):
    if not md_path.exists():
        print(f"SKIP (missing): {md_path}")
        return None
    md_text = md_path.read_text(encoding="utf-8")
    # Convert Markdown image/link paths that are relative to repo root or reports/ into valid relative paths.
    md_text = re.sub(r"(!?\[[^\]]*\])\(reports/([^)]+)\)", r"\1(\2)", md_text)
    body = md_to_html(md_text)
    # avoid wkhtmltopdf issues with flex/grid; basic CSS is enough
    title = md_path.stem
    html = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>{title}</title>
<style>{CSS}</style></head><body>{body}</body></html>"""
    html_path = md_path.with_suffix(".html")
    html_path.write_text(html, encoding="utf-8")

    if not WKHTMLTOPDF.exists():
        print(f"HTML written but wkhtmltopdf not found: {html_path}")
        return html_path

    pdf_path = md_path.with_suffix(".pdf")
    cmd = [
        str(WKHTMLTOPDF),
        "--quiet",
        "--enable-local-file-access",
        "--page-size", "A4",
        "--margin-top", "14mm",
        "--margin-bottom", "14mm",
        "--margin-left", "12mm",
        "--margin-right", "12mm",
        "--footer-center", "[page] / [topage]",
        "--footer-font-size", "8",
        "--footer-spacing", "4",
        str(html_path),
        str(pdf_path),
    ]
    res = subprocess.run(cmd, cwd=str(REPORTS_DIR), capture_output=True, text=True)
    if res.returncode != 0:
        print(f"wkhtmltopdf failed for {md_path}: {res.stderr[:500]}")
        return html_path
    print(f"Built {pdf_path} ({pdf_path.stat().st_size:,} bytes) + {html_path.name}")
    return pdf_path


def main():
    if len(sys.argv) > 1:
        files = [Path(a) if Path(a).is_absolute() else (BASE_DIR / a) for a in sys.argv[1:]]
    else:
        files = DEFAULT_FILES
    for f in files:
        build_one(f)


if __name__ == "__main__":
    main()
