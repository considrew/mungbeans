#!/usr/bin/env python3
"""Import filing-sourced "The Business" HTML research summaries into Hugo data.

Reads a directory of `<TICKER>-business.html` fragments (exported from Google
Drive's `Mungbeans business section backlog/html/`), validates and normalizes
the HTML, and writes `below-the-line/data/business_research.json` so Hugo loads
all summaries once at build time via `site.Data.business_research`.

Usage:
    python scripts/import_business_research.py --input-dir /path/to/html \
        [--index-xlsx /path/to/backlog_index.xlsx] \
        [--output data/business_research.json]
"""
from __future__ import annotations

import argparse
import glob
import html.parser
import json
import os
import re
import sys
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path

FORBIDDEN_TAGS = {"script", "style", "iframe", "object", "embed", "html", "head", "body"}
ALLOWED_TAGS = {"h2", "h3", "h4", "p", "b", "strong", "em", "i", "a", "table", "thead", "tbody", "tr", "th", "td", "ul", "ol", "li", "br"}


def read_xlsx_sheet(path: str, sheet_index: int = 0, sheet_name: str | None = None) -> list[list[str]]:
    ns = {
        "m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
        "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
    }
    with zipfile.ZipFile(path) as z:
        sst: list[str] = []
        if "xl/sharedStrings.xml" in z.namelist():
            root = ET.fromstring(z.read("xl/sharedStrings.xml"))
            for si in root.findall("m:si", ns):
                sst.append("".join(t.text or "" for t in si.iter("{http://schemas.openxmlformats.org/spreadsheetml/2006/main}t")))
        wb = ET.fromstring(z.read("xl/workbook.xml"))
        rels = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
        rel_map = {el.attrib["Id"]: el.attrib["Target"] for el in rels}
        sheets = wb.findall(".//m:sheet", ns)
        chosen = None
        if sheet_name is not None:
            for sh in sheets:
                if sh.attrib["name"] == sheet_name:
                    chosen = sh
                    break
        else:
            chosen = sheets[sheet_index]
        if chosen is None:
            return []
        rid = chosen.attrib["{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"]
        target = "xl/" + rel_map[rid].lstrip("/")
        if target.startswith("xl/xl/"):
            target = target[3:]
        sroot = ET.fromstring(z.read(target))
        rows: list[list[str]] = []
        for row in sroot.findall(".//m:sheetData/m:row", ns):
            cmap: dict[int, str] = {}
            max_col = 0
            for c in row.findall("m:c", ns):
                ref = c.attrib.get("r", "")
                col_idx = 0
                for ch in ref:
                    if ch.isalpha():
                        col_idx = col_idx * 26 + (ord(ch.upper()) - ord("A") + 1)
                col_idx -= 1
                max_col = max(max_col, col_idx)
                t = c.attrib.get("t")
                v = c.find("m:v", ns)
                is_el = c.find("m:is", ns)
                if t == "s" and v is not None:
                    val = sst[int(v.text)]
                elif t == "inlineStr" and is_el is not None:
                    val = "".join(x.text or "" for x in is_el.iter("{http://schemas.openxmlformats.org/spreadsheetml/2006/main}t"))
                elif v is not None:
                    val = v.text or ""
                else:
                    val = ""
                cmap[col_idx] = val
            rows.append([cmap.get(i, "") for i in range(max_col + 1)])
        return rows


class HtmlValidator(html.parser.HTMLParser):
    VOID = {"br", "hr", "img", "input", "meta", "link", "col"}

    def __init__(self) -> None:
        super().__init__()
        self.stack: list[str] = []
        self.errors: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in FORBIDDEN_TAGS:
            self.errors.append(f"forbidden tag <{tag}>")
        elif tag not in ALLOWED_TAGS:
            self.errors.append(f"unexpected tag <{tag}>")
        if tag == "a":
            href = dict(attrs).get("href") or ""
            if not href.startswith(("http://", "https://", "/")):
                self.errors.append(f"bad href {href!r}")
        if tag not in self.VOID:
            self.stack.append(tag)

    def handle_endtag(self, tag: str) -> None:
        if tag in self.VOID:
            return
        if not self.stack or self.stack[-1] != tag:
            self.errors.append(f"mismatched </{tag}>")
        else:
            self.stack.pop()


def normalize_html(raw: str) -> tuple[str, str]:
    """Normalize heading level, negative-number class, and external link attributes."""
    txt = raw.strip()
    # Extract title from leading <h3>...</h3> and promote to <h2> for clean H1 -> H2 hierarchy
    title = ""
    m = re.match(r"^<h3>(.*?)</h3>", txt, flags=re.S)
    if m:
        title = re.sub(r"<[^>]+>", "", m.group(1)).strip()
        txt = f"<h2>{m.group(1)}</h2>" + txt[m.end():]
    # Normalize `class="r r"` (right-aligned red/negative) -> `class="r neg"`
    txt = txt.replace('class="r r"', 'class="r neg"')
    # Open external filing links in a new tab safely
    txt = re.sub(
        r'<a href="(https?://[^"]+)">',
        r'<a href="\1" target="_blank" rel="noopener noreferrer">',
        txt,
    )
    return title, txt


def main() -> None:
    ap = argparse.ArgumentParser(description="Import business research HTML fragments into Hugo data JSON.")
    ap.add_argument("--input-dir", required=True, help="Directory containing <TICKER>-business.html files")
    ap.add_argument("--index-xlsx", default=None, help="Optional backlog_index.xlsx for latest_period & cleanup exclusions")
    ap.add_argument("--output", default="data/business_research.json", help="Output JSON path (default: data/business_research.json)")
    ap.add_argument("--merge", action="store_true", help="Merge into existing output JSON instead of replacing")
    args = ap.parse_args()

    period_map: dict[str, str] = {}
    gone_set: set[str] = set()
    rename_map: dict[str, list[str]] = {}

    if args.index_xlsx and os.path.exists(args.index_xlsx):
        brows = read_xlsx_sheet(args.index_xlsx, sheet_index=0)
        for r in brows[1:]:
            if len(r) > 7 and r[1]:
                period_map[r[1].strip().upper()] = r[7].strip()
        crows = read_xlsx_sheet(args.index_xlsx, sheet_name="Cleanup suggestions")
        for r in crows[1:]:
            if len(r) > 5 and r[0]:
                sym = r[0].strip().upper()
                cat = r[5].strip()
                if cat.startswith("Gone"):
                    gone_set.add(sym)
                elif cat == "Ticker changed" and r[4].strip():
                    rename_map[sym] = [s.strip().upper() for s in r[4].split(",") if s.strip()]

    records: dict[str, dict] = {}
    if args.merge and os.path.exists(args.output):
        with open(args.output, encoding="utf-8") as f:
            records = json.load(f)

    files = sorted(glob.glob(os.path.join(args.input_dir, "*-business.html")))
    imported = 0
    skipped_gone = 0
    aliases_added = 0
    bad_files: list[tuple[str, list[str]]] = []

    for fp in files:
        sym = os.path.basename(fp).replace("-business.html", "").strip().upper()
        if sym in gone_set:
            skipped_gone += 1
            continue
        raw = Path(fp).read_text(encoding="utf-8", errors="replace")
        title, norm_html = normalize_html(raw)
        val = HtmlValidator()
        val.feed(norm_html)
        if val.errors or val.stack:
            bad_files.append((sym, val.errors + ([f"unclosed {val.stack}"] if val.stack else [])))
            continue
        entry = {
            "title": title,
            "latest_period": period_map.get(sym, ""),
            "html": norm_html,
        }
        records[sym] = entry
        imported += 1
        # Also mirror under successor ticker(s) so renamed stocks render immediately after refresh
        for succ in rename_map.get(sym, []):
            if succ not in records:
                records[succ] = entry
                aliases_added += 1

    if bad_files:
        print(f"ERROR: {len(bad_files)} files failed HTML validation:", file=sys.stderr)
        for sym, errs in bad_files[:20]:
            print(f"  {sym}: {errs}", file=sys.stderr)
        sys.exit(1)

    out_path = Path(args.output)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(dict(sorted(records.items())), f, separators=(",", ":"), ensure_ascii=False)

    size_mb = out_path.stat().st_size / (1024 * 1024)
    print(f"Imported {imported} summaries (+{aliases_added} successor aliases, skipped {skipped_gone} gone) -> {out_path} ({len(records)} total keys, {size_mb:.2f} MB)")


if __name__ == "__main__":
    main()
