import os
import json
from datetime import datetime
from pathlib import Path
from typing import List, Optional, Dict, Any

import yaml
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from markdown import markdown


ARTICLES_ROOT = Path(os.environ.get("ARTICLES_DIR", "/app/articles"))


def parse_front_matter(md_text: str) -> (Dict[str, Any], str):
    if md_text.startswith("---\n"):
        end = md_text.find("\n---\n", 4)
        if end != -1:
            fm_text = md_text[4:end]
            body = md_text[end + 5 :]
            try:
                data = yaml.safe_load(fm_text) or {}
            except Exception:
                data = {}
            return data, body
    return {}, md_text


def read_article(slug: str) -> Dict[str, Any]:
    article_dir = ARTICLES_ROOT / slug
    md_path = article_dir / "article.md"
    if not md_path.exists():
        raise FileNotFoundError
    text = md_path.read_text(encoding="utf-8")
    fm, body = parse_front_matter(text)

    created_raw = fm.get("created")
    created_dt: Optional[datetime] = None
    if isinstance(created_raw, str):
        try:
            created_dt = datetime.fromisoformat(created_raw.replace("Z", "+00:00"))
        except Exception:
            created_dt = None
    if created_dt is None:
        created_dt = datetime.fromtimestamp(md_path.stat().st_mtime)

    html = markdown(
        body,
        extensions=[
            "fenced_code",
            "codehilite",
            "tables",
            "toc",
            "sane_lists",
            "smarty",
        ],
        extension_configs={
            "codehilite": {
                "guess_lang": False,
                "noclasses": False,
                "pygments_style": "dracula",
            }
        },
        output_format="html5",
    )

    return {
        "slug": slug,
        "title": fm.get("title") or slug.replace("-", " ").title(),
        "subtitle": fm.get("subtitle"),
        "description": fm.get("description"),
        "tags": fm.get("tags", []),
        "authors": fm.get("authors", []),
        "created": created_dt.isoformat(),
        "reading_time": fm.get("reading_time"),
        "complexity": fm.get("complexity"),
        "accessibility": fm.get("accessibility"),
        "social_image": fm.get("social_image"),
        "html": html,
    }


def list_articles() -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    if not ARTICLES_ROOT.exists():
        return items
    for child in ARTICLES_ROOT.iterdir():
        if not child.is_dir():
            continue
        md_path = child / "article.md"
        if not md_path.exists():
            continue
        text = md_path.read_text(encoding="utf-8")
        fm, _ = parse_front_matter(text)
        created_raw = fm.get("created")
        created_dt: Optional[datetime] = None
        if isinstance(created_raw, str):
            try:
                created_dt = datetime.fromisoformat(created_raw.replace("Z", "+00:00"))
            except Exception:
                created_dt = None
        if created_dt is None:
            created_dt = datetime.fromtimestamp(md_path.stat().st_mtime)
        items.append(
            {
                "slug": child.name,
                "title": fm.get("title") or child.name.replace("-", " ").title(),
                "subtitle": fm.get("subtitle"),
                "description": fm.get("description"),
                "tags": fm.get("tags", []),
                "created": created_dt.isoformat(),
                "reading_time": fm.get("reading_time"),
            }
        )
    # Sort newest first
    items.sort(key=lambda x: x.get("created") or "", reverse=True)
    return items


app = FastAPI(title="Articles Viewer")

# Static files (frontend)
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/", response_class=HTMLResponse)
def root_page():
    return FileResponse("static/index.html")


@app.get("/api/articles")
def api_list_articles():
    return list_articles()


@app.get("/api/articles/{slug}")
def api_get_article(slug: str):
    try:
        return read_article(slug)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Article not found")

