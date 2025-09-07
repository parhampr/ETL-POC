import json, logging, os, re, hashlib, subprocess, sys, time
from datetime import datetime, timedelta
from typing import Dict, Any, List

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from jinja2 import Environment, FileSystemLoader

# ----------------- constants -----------------
log = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "zara-etl",
    "depends_on_past": False,
    "start_date": datetime(2025, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}

ARXIV_MAX_RESULTS = int(os.getenv("ARXIV_MAX_RESULTS", 10))
ARXIV_CATEGORIES = [c.strip() for c in os.getenv("ARXIV_CATEGORIES", "cs.AI,cs.CL").split(",")]
QUALITY_THRESHOLD = float(os.getenv("QUALITY_THRESHOLD", 0.7))
DEFAULT_MODEL = os.getenv("DEFAULT_MODEL", "gpt-4o-mini")

BASE = "/opt/airflow/data"
PROC = f"{BASE}/processed"
OUT = f"{BASE}/output"
METRICS = f"{BASE}/metrics"
LOGS = f"{BASE}/logs"
DOCETL_JSON = f"{PROC}/docetl_output.json"
DOCETL_INT = f"{PROC}/intermediate"
TPL_DIR = "/opt/airflow/docetl/config"
TPL_NAME = "article_pipeline.yaml.j2"
PLAN_DIR = f"{PROC}/_plans"  # cached *.opt.yaml lives here

os.makedirs(PROC, exist_ok=True)
os.makedirs(OUT, exist_ok=True)
os.makedirs(METRICS, exist_ok=True)
os.makedirs(LOGS, exist_ok=True)
os.makedirs(DOCETL_INT, exist_ok=True)
os.makedirs(PLAN_DIR, exist_ok=True)

# ----------------- utils -----------------
def parse_docetl_costs(lines: List[str]) -> Dict[str, Any]:
    op_cost_re = re.compile(r"✓\s+([A-Za-z0-9_/\-\.]+)\s+\(Cost:\s*\$([0-9.]+)\)")
    summary_cost_re = re.compile(r"(?:Total\s+)?Cost:\s*\$\s*([0-9.]+)")
    time_re = re.compile(r"(?:Total\s+)?Time:\s*([0-9.]+(?:\.[0-9]+)?)s")
    cache_re = re.compile(r"\bCache(?:\s+dir)?:\s*(\S+)")
    output_re = re.compile(r"\bOutput:\s*(\S+)")
    tokens_re = re.compile(r"Tokens:\s*(\d+)(?:\s*\(input:\s*(\d+),\s*output:\s*(\d+)\))?")

    ops, total_cost, total_time = {}, None, None
    cache_dir = output_path = None
    total_tokens = input_tokens = output_tokens = 0

    for ln in lines:
        m = op_cost_re.search(ln)
        if m:
            ops[m.group(1).strip()] = float(m.group(2))
        m = summary_cost_re.search(ln)
        if m:
            if "Total" in ln or total_cost is None:
                total_cost = float(m.group(1))
        m = time_re.search(ln)
        if m:
            total_time = float(m.group(1))
        m = cache_re.search(ln)
        if m:
            cache_dir = m.group(1)
        m = output_re.search(ln)
        if m:
            output_path = m.group(1)
        m = tokens_re.search(ln)
        if m:
            if m.group(2) and m.group(3):
                input_tokens += int(m.group(2))
                output_tokens += int(m.group(3))
                total_tokens += int(m.group(1))
            else:
                total_tokens += int(m.group(1))

    final_cost = total_cost if total_cost is not None else sum(ops.values())
    return {
        "total_cost_usd": final_cost or 0.0,
        "cost_per_operation": ops,
        "total_time_s": total_time or 0.0,
        "token_usage": {
            "total_tokens": total_tokens,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cost_per_1k_tokens": (final_cost / (total_tokens / 1000)) if total_tokens > 0 else 0.0,
        },
        "infrastructure": {"cache_dir": cache_dir, "output_path": output_path},
        "operations_count": len(ops),
    }

def load_and_normalize_docetl_output(path: str) -> Dict[str, Any]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
    except FileNotFoundError:
        log.warning("DocETL output not found: %s", path)
        return {"articles": [], "processing_stats": {}}
    except Exception as e:
        log.error("Failed to read DocETL output: %s", e)
        return {"articles": [], "processing_stats": {}}
    if isinstance(raw, list):
        return {"articles": raw, "processing_stats": {}}
    if isinstance(raw, dict):
        return {"articles": raw.get("articles") or raw.get("data") or [], "processing_stats": raw.get("processing_stats", {})}
    return {"articles": [], "processing_stats": {}}

def slugify(text: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "-", (text or "").lower())
    s = re.sub(r"-{2,}", "-", s).strip("-")
    return s or "untitled"

def write_article_markdown(article: Dict[str, Any], folder: str) -> str:
    import yaml
    os.makedirs(folder, exist_ok=True)

    # Enhanced front matter with better metadata
    word_count = article.get("word_count", 0)
    if isinstance(word_count, str):
        try:
            word_count = int(word_count)
        except (ValueError, TypeError):
            word_count = 0
    reading_time = max(1, (word_count // 200))
    fm = {
        "title": article.get("headline", "") or article.get("title", ""),
        "subtitle": article.get("subtitle", ""),
        "description": article.get("meta_description", ""),
        "tags": article.get("topic_tags", []) or [],
        "authors": article.get("authors", []) or [],
        "arxiv_id": article.get("arxiv_id", ""),
        "word_count": article.get("word_count", 0),
        "reading_time": f"{reading_time} min read",
        "complexity": article.get("technical_complexity", "intermediate"),
        "accessibility": article.get("accessibility_score", 0.7),
        "social_image": f"https://arxiv.org/pdf/{article.get('arxiv_id', 'default')}.pdf",
        "created": datetime.utcnow().isoformat() + "Z",
        "featured": True,
        "layout": "research-article"
    }
    front = "---\n" + yaml.safe_dump(fm, sort_keys=False, allow_unicode=True) + "---\n\n"

    # Build engaging article body with visual hierarchy
    body_parts = []

    # Eye-catching lead with visual emphasis
    if article.get("lead_paragraph"):
        body_parts.append(f"**{article['lead_paragraph']}**\n")
        body_parts.append("---\n")  # Visual separator

    # Pull quotes prominently placed early for engagement
    if article.get("pull_quotes") and len(article["pull_quotes"]) > 0:
        main_quote = article["pull_quotes"][0]
        body_parts.append(f"> 🔬 **\"{main_quote}\"**\n")

    # Dynamic section headers with emojis and better titles
    if article.get("technical_context"):
        body_parts.append(f"## 🔍 **The Science Behind It**\n\n{article['technical_context']}\n")

    if article.get("approach_section"):
        body_parts.append(f"## ⚙️ **How They Did It**\n\n{article['approach_section']}\n")

    if article.get("discovery_section"):
        body_parts.append(f"## 💡 **The Breakthrough**\n\n{article['discovery_section']}\n")

    # Highlight box for key insights
    if article.get("key_takeaways") and len(article["key_takeaways"]) > 0:
        body_parts.append("### 🎯 **Key Insights**\n")
        body_parts.append("```markdown")
        for takeaway in article["key_takeaways"][:3]:  # Limit to top 3
            body_parts.append(f"✅ {takeaway}")
        body_parts.append("```\n")

    if article.get("impact_analysis"):
        body_parts.append(f"## 🚀 **Why This Matters**\n\n{article['impact_analysis']}\n")

    if article.get("future_outlook"):
        body_parts.append(f"## 🔮 **What's Next**\n\n{article['future_outlook']}\n")

    # Additional pull quotes as visual breaks
    if article.get("pull_quotes") and len(article["pull_quotes"]) > 1:
        body_parts.append("\n---\n")
        for quote in article["pull_quotes"][1:]:
            body_parts.append(f"> *\"{quote}\"*\n")

    # Remaining takeaways in a more visual format
    if article.get("key_takeaways") and len(article["key_takeaways"]) > 3:
        body_parts.append("\n### 📋 **Additional Takeaways**\n")
        for takeaway in article["key_takeaways"][3:]:
            body_parts.append(f"- 🔸 {takeaway}")
        body_parts.append("")

    # Technical specs in a collapsible section
    if article.get("technical_complexity"):
        body_parts.append("\n<details>")
        body_parts.append("<summary><strong>📊 Technical Details</strong></summary>\n")
        body_parts.append(f"**Complexity Level:** {article.get('technical_complexity', 'N/A')}")
        body_parts.append(f"**Accessibility Score:** {article.get('accessibility_score', 'N/A')}")
        if article.get("research_categories"):
            body_parts.append(f"**Research Categories:** {', '.join(article['research_categories'])}")
        body_parts.append("</details>\n")

    # Call-to-action footer
    body_parts.append("---\n")
    body_parts.append("### 🔗 **Explore More**\n")
    if article.get("arxiv_id"):
        body_parts.append(f"📄 [Read the Full Paper](https://arxiv.org/abs/{article['arxiv_id']})")
    body_parts.append("🔔 Subscribe for more cutting-edge research insights")
    body_parts.append("💬 Join the discussion in our community")

    body = "\n".join(body_parts)

    # Write enhanced files
    md_path = os.path.join(folder, "article.md")
    with open(md_path, "w", encoding="utf-8") as f:
        f.write(front + body)

    # Create a companion JSON with structured data for frontend
    # Ensure word_count is integer for comparison
    feature_word_count = article.get("word_count", 0)
    if isinstance(feature_word_count, str):
        try:
            feature_word_count = int(feature_word_count)
        except (ValueError, TypeError):
            feature_word_count = 0
    
    enhanced_json = {
        **article,
        "frontend_metadata": {
            "reading_time": reading_time,
            "social_ready": bool(article.get("social_teaser") and article.get("meta_description")),
            "feature_worthy": bool(len(article.get("pull_quotes", [])) >= 2 and feature_word_count >= 800)
        }
    }

    with open(os.path.join(folder, "article.json"), "w", encoding="utf-8") as f:
        json.dump(enhanced_json, f, indent=2, ensure_ascii=False)

    return md_path

# ----------------- DAG task functions -----------------
def extract_arxiv_papers(**context) -> Dict[str, Any]:
    try:
        from plugins.arxiv_hook import ArxivHook
    except ImportError:
        import sys as _sys; _sys.path.append("/opt/airflow/plugins"); from arxiv_hook import ArxivHook  # type: ignore
    hook = ArxivHook()
    papers = []
    for cat in ARXIV_CATEGORIES:
        try:
            papers.extend(hook.search_papers(
                query=f"cat:{cat}",
                max_results=max(1, ARXIV_MAX_RESULTS // max(1, len(ARXIV_CATEGORIES))),
                sort_by="submittedDate", sort_order="descending"
            ))
        except Exception as e:
            log.error("arXiv fetch error %s: %s", cat, e)
    downloaded = []
    for p in papers[:ARXIV_MAX_RESULTS]:
        try:
            path = hook.download_paper(p)
            if path:
                p["pdf_path"] = path
                downloaded.append(p)
        except Exception as e:
            log.warning("download failed: %s", e)
    with open(f"{PROC}/arxiv_paths.json", "w", encoding="utf-8") as f:
        json.dump([
            {"arxiv_id": p.get("id") or p.get("arxiv_id"), "title": p.get("title"),
             "authors": p.get("authors", []), "pdf_path": p["pdf_path"]}
            for p in downloaded
        ], f, indent=2, ensure_ascii=False)
    return {"total_papers": len(downloaded), "dataset_json": f"{PROC}/arxiv_paths.json"}

def _render_docetl_config(dataset_json: str) -> str:
    env = Environment(loader=FileSystemLoader(TPL_DIR), autoescape=False,
                      variable_start_string="[[", variable_end_string="]]",
                      trim_blocks=True, lstrip_blocks=True)
    tpl = env.get_template(TPL_NAME)
    rendered = tpl.render(
        default_model=DEFAULT_MODEL,
        dataset_json=dataset_json,
        output_json=DOCETL_JSON,
        intermediate_dir=DOCETL_INT,
        max_threads=int(os.getenv("DOCETL_MAX_THREADS", "4")),
        cache_enabled=os.getenv("DOCETL_CACHE_ENABLED", "true").lower() == "true",
    )
    conf_path = f"{PROC}/docetl_config.yaml"
    with open(conf_path, "w", encoding="utf-8") as f:
        f.write(rendered)
    return conf_path

def _fingerprint_for_plan(conf_path: str) -> str:
    import hashlib
    try:
        # Prefer importlib.metadata, fall back if unavailable
        from importlib.metadata import version as _pkg_version
        docetl_ver = _pkg_version("docetl")
    except Exception:
        docetl_ver = "unknown"

    yaml_bytes = open(conf_path, "rb").read()
    material = b"||".join([yaml_bytes, docetl_ver.encode(), DEFAULT_MODEL.encode()])
    return hashlib.sha256(material).hexdigest()


def _ensure_opt_plan(conf_path: str) -> str:
    fp = _fingerprint_for_plan(conf_path)
    cached_opt = os.path.join(PLAN_DIR, f"{fp}.opt.yaml")
    if os.path.exists(cached_opt):
        log.info("Reusing cached optimized plan: %s", cached_opt)
        return cached_opt

    log.info("Building optimized pipeline (no --out supported)")
    # Run build (no --out)
    subprocess.check_call([sys.executable, "-m", "docetl.cli", "build", conf_path])

    # DocETL writes an optimized file next to the input. Accept both patterns.
    candidates = [
        conf_path.replace(".yaml", "_opt.yaml"),
        conf_path.replace(".yaml", ".opt.yaml"),
    ]
    src_opt = next((p for p in candidates if os.path.exists(p)), None)
    if not src_opt:
        # As a last resort, scan the directory for a fresh *_opt.yaml
        import glob
        pattern = os.path.join(os.path.dirname(conf_path), "*_opt.yaml")
        newest = sorted(glob.glob(pattern), key=os.path.getmtime, reverse=True)
        src_opt = newest[0] if newest else None

    if not src_opt:
        raise RuntimeError("DocETL build did not produce an *_opt.yaml file.")

    # Move to cache path keyed by fingerprint
    os.replace(src_opt, cached_opt)
    log.info("Cached optimized plan at %s", cached_opt)
    return cached_opt


def _run_docetl(opt_config: str) -> Dict[str, Any]:
    max_threads = int(os.getenv("DOCETL_MAX_THREADS", "4"))
    env = {
        **os.environ,
        "PYTHONUNBUFFERED": "1",
        "DOCETL_CACHE_DIR": f"{DOCETL_INT}/.cache",
        "OPENAI_API_KEY": os.getenv("OPENAI_API_KEY", ""),
    }
    cmd = [sys.executable, "-m", "docetl.cli", "run", opt_config, "--max-threads", str(max_threads)]
    log.info("Running DocETL: %s", " ".join(cmd))
    start = time.time()
    all_lines = []

    # Create dedicated log file for docETL output
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    docetl_log_path = f"{LOGS}/docetl_run_{ts}.log"

    # Lightweight log filter to avoid dumping huge prompt inputs/outputs
    important_re = re.compile(r"(ERROR|Exception|Traceback|\bCost:|\bTokens:|\bTime:|\bOutput:|^✓|^✗|Completed|Failed|Running|Building|Cache|Saving)", re.IGNORECASE)

    def _log_filtered_to_airflow(line: str) -> None:
        """Only log important messages to Airflow CLI"""
        try:
            if important_re.search(line):
                log.info("[docetl] %s", line)
        except Exception:
            # Fallback: never break the runner due to logging
            log.info("[docetl] %s", line[:300])
    log.info("DocETL logs will be written to: %s", docetl_log_path)

    with open(docetl_log_path, "w", encoding="utf-8") as log_file:
        log_file.write(f"DocETL Run Log - Started at {datetime.now().isoformat()}\n")
        log_file.write(f"Command: {' '.join(cmd)}\n")
        log_file.write(f"Config: {opt_config}\n")
        log_file.write("=" * 80 + "\n\n")
        with subprocess.Popen(cmd, cwd="/opt/airflow", stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, bufsize=1, env=env) as proc:
            for line in iter(proc.stdout.readline, ""):
                line = line.rstrip("\n")
                log_file.write(f"{datetime.now().strftime('%H:%M:%S')} | {line}\n")
                log_file.flush()

                if len(line) <= 300 or important_re.search(line):
                    all_lines.append(line)
                else:
                    all_lines.append(line[:300] + " …")

                _log_filtered_to_airflow(line)
            rc = proc.wait()
            log_file.write(f"\nProcess completed with return code: {rc}\n")
            log_file.write(f"Finished at {datetime.now().isoformat()}\n")
            if rc != 0:
                raise RuntimeError(f"DocETL run failed: rc={rc}. Check logs at {docetl_log_path}")

    dur = time.time() - start
    cost = parse_docetl_costs(all_lines)
    cost["pipeline_duration_s"] = dur
    cost["timestamp"] = datetime.utcnow().isoformat() + "Z"
    cost["log_file"] = docetl_log_path
    path = f"{METRICS}/docetl_cost_{int(start)}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump(cost, f, indent=2, ensure_ascii=False)
    log.info("DocETL completed in %.2fs. Full logs: %s", dur, docetl_log_path)
    return {"metrics_path": path, "duration_s": dur, "cost": cost, "log_file": docetl_log_path}

def render_and_run_docetl(**context) -> Dict[str, Any]:
    ti = context["task_instance"]
    payload = ti.xcom_pull(task_ids="data_ingestion.extract_arxiv_papers") or {}
    dataset_json = payload.get("dataset_json")
    if not dataset_json:
        raise ValueError("dataset_json missing")
    conf = _render_docetl_config(dataset_json)
    opt = _ensure_opt_plan(conf)
    run_meta = _run_docetl(opt)

    norm = load_and_normalize_docetl_output(DOCETL_JSON)
    articles_count = len(norm["articles"])
    total_cost = run_meta["cost"]["total_cost_usd"]
    avg_cost = (total_cost / max(1, articles_count)) if articles_count else 0.0

    return {
        "opt_config": opt,
        "output_path": DOCETL_JSON,
        "articles_generated": articles_count,
        "cost_metrics_path": run_meta["metrics_path"],
        "docetl_log_path": run_meta.get("log_file"),
        "cost_summary": {
            "total_cost_usd": total_cost,
            "avg_cost_per_article": round(avg_cost, 4),
            "processing_time_s": run_meta["duration_s"],
            "operations_completed": run_meta["cost"].get("operations_count", 0),
        },
        "token_summary": run_meta["cost"]["token_usage"],
    }

def calculate_quality_score(article: Dict[str, Any]) -> float:
    score=maxs=0.0
    h=article.get("headline","")
    if h: maxs+=0.2; score+=0.2 if 10<=len(h)<=60 else (0.1 if h else 0.0)
    
    # Calculate word count from content sections (matching our flattened schema)
    content_sections = ["lead_paragraph", "technical_context", "approach_section", "discovery_section", "impact_analysis", "future_outlook"]
    wc = sum(len(str(article.get(section, "")).split()) for section in content_sections)
    maxs+=0.2; score+=0.2 if 700<=wc<=1000 else (0.15 if 500<=wc<=1200 else (0.1 if wc>200 else 0))
    
    # Check required fields - use flattened schema fields
    req=["headline","subtitle","lead_paragraph","meta_description"]
    maxs+=0.3; score+=(sum(1 for k in req if str(article.get(k,"")).strip())/len(req))*0.3
    pq=article.get("pull_quotes",[]); maxs+=0.15; score+=0.15 if isinstance(pq,list) and len(pq)>=2 else (0.1 if isinstance(pq,list) and len(pq)>=1 else 0)
    kt=article.get("key_takeaways",[]); maxs+=0.15; score+=0.15 if isinstance(kt,list) and len(kt)>=3 else (0.1 if isinstance(kt,list) and len(kt)>=1 else 0)
    return score/maxs if maxs>0 else 0.0

def validate_article_quality(**context) -> Dict[str, Any]:
    meta = context["task_instance"].xcom_pull(task_ids="docetl.render_and_run_docetl") or {}
    data = load_and_normalize_docetl_output(meta.get("output_path", DOCETL_JSON))
    articles = data["articles"]
    if not articles:
        return {"high_quality_path": None, "failed_path": None, "stats": {}}
    hi, lo = [], []
    for a in articles:
        q = calculate_quality_score(a); a["quality_score"]=q
        (hi if q>=QUALITY_THRESHOLD else lo).append(a)
    stats = {
        "total_articles": len(articles),
        "passed_quality": len(hi),
        "failed_quality": len(lo),
        "pass_rate": len(hi)/len(articles) if articles else 0,
        "avg_quality": sum(x.get("quality_score",0) for x in articles)/len(articles) if articles else 0,
    }
    ts=datetime.now().strftime("%Y%m%d_%H%M%S")
    hp=f"{OUT}/articles_high_quality_{ts}.json"; fp=f"{OUT}/articles_failed_quality_{ts}.json"
    with open(hp,"w",encoding="utf-8") as f: json.dump(hi,f,indent=2,ensure_ascii=False)
    with open(fp,"w",encoding="utf-8") as f: json.dump(lo,f,indent=2,ensure_ascii=False)
    return {"high_quality_path": hp, "failed_path": fp, "stats": stats, "timestamp": ts}

def materialize_articles(**context) -> Dict[str, Any]:
    meta = context["task_instance"].xcom_pull(task_ids="quality_control.validate_article_quality") or {}
    hp = meta.get("high_quality_path")
    if not hp or not os.path.exists(hp):
        return {"article_dirs": [], "written": []}
    articles = json.load(open(hp, "r", encoding="utf-8"))
    written, dirs = [], []
    for a in articles:
        base_slug = slugify(a.get("headline") or a.get("title") or a.get("arxiv_id",""))
        adir = os.path.join(OUT, "articles", base_slug)
        path = write_article_markdown(a, adir)
        written.append(path); dirs.append(adir)
    return {"article_dirs": dirs, "written": written}

def save_final_outputs(**context) -> Dict[str, Any]:
    ti = context["task_instance"]
    ingestion = ti.xcom_pull(task_ids="data_ingestion.extract_arxiv_papers") or {}
    run_meta = ti.xcom_pull(task_ids="docetl.render_and_run_docetl") or {}
    quality = ti.xcom_pull(task_ids="quality_control.validate_article_quality") or {}
    material = ti.xcom_pull(task_ids="output_preparation.materialize_articles") or {}
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    summary = {
        "timestamp": ts,
        "total_papers_processed": ingestion.get("total_papers", 0),
        "articles_generated": run_meta.get("articles_generated", 0),
        "quality_stats": quality.get("stats", {}),
        "artifacts": {
            "docetl_output_path": run_meta.get("output_path", DOCETL_JSON),
            "high_quality_path": quality.get("high_quality_path"),
            "failed_path": quality.get("failed_path"),
            "article_dirs": material.get("article_dirs", []),
            "written_markdown": material.get("written", []),
        },
        "config": {
            "arxiv_categories": ARXIV_CATEGORIES,
            "quality_threshold": QUALITY_THRESHOLD,
            "default_model": DEFAULT_MODEL,
            "opt_config": run_meta.get("opt_config"),
        },
        "cost_summary": run_meta.get("cost_summary"),
        "token_summary": run_meta.get("token_summary"),
    }
    sp = f"{OUT}/pipeline_summary_{ts}.json"
    with open(sp, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    return {"saved_files": [sp] + material.get("written", []), "summary_path": sp}

# ----------------- DAG -----------------
with DAG(
        "zara_hybrid_etl",
        default_args=DEFAULT_ARGS,
        schedule="@daily",
        max_active_runs=1,
        catchup=False,
        tags=["zara","etl","docetl","arxiv","llm"],
) as dag:

    health_check = BashOperator(task_id="health_check", bash_command="echo ok")

    with TaskGroup("data_ingestion") as ingestion_group:
        extract_papers = PythonOperator(
            task_id="extract_arxiv_papers",
            python_callable=extract_arxiv_papers,
        )

    with TaskGroup("docetl") as docetl_group:
        render_and_run = PythonOperator(
            task_id="render_and_run_docetl",
            python_callable=render_and_run_docetl,
        )

    with TaskGroup("quality_control") as quality_group:
        validate_quality = PythonOperator(
            task_id="validate_article_quality",
            python_callable=validate_article_quality,
        )

    with TaskGroup("output_preparation") as output_group:
        materialize = PythonOperator(
            task_id="materialize_articles",
            python_callable=materialize_articles,
        )
        save_outputs = PythonOperator(
            task_id="save_final_outputs",
            python_callable=save_final_outputs,
        )
        materialize >> save_outputs

    health_check >> ingestion_group >> docetl_group >> quality_group >> output_group
