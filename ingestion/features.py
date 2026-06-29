"""
ingestion/features.py

Rule-based feature extraction from job posting title + description.
Runs as part of the dbt transformation pipeline and also inline during ingestion.

Extracts:
  - seniority_level:  intern | junior | mid | senior | staff | principal | lead
  - tech_stack:       list of recognized technologies mentioned
  - salary_band:      (min_k, max_k, currency) parsed from salary_raw
  - role_category:    backend | frontend | data | ml | devops | mobile | security | fullstack

Why rule-based over ML here:
  - Zero latency, zero dependencies, 100% reproducible
  - Job titles follow very consistent patterns — regex beats a model
  - ML NLP (spaCy NER) added in Phase 4 embeddings for semantic search
  - This runs inside dbt macros too, so must be pure SQL-translatable logic

Usage:
    from ingestion.features import extract_features
    features = extract_features(title="Senior Backend Engineer", description="...")
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any


# ── Seniority patterns (ordered — most specific first) ───────────────────

SENIORITY_PATTERNS: list[tuple[str, str]] = [
    (r"\b(principal|distinguished|fellow)\b", "principal"),
    (r"\b(staff)\b",                           "staff"),
    (r"\b(senior|sr\.?|lead|architect)\b",     "senior"),
    (r"\b(junior|jr\.?|associate|entry.?level|new.?grad)\b", "junior"),
    (r"\b(intern(ship)?|co.?op|apprentice)\b", "intern"),
    (r"\b(mid|intermediate|ii|iii)\b",          "mid"),
]

# ── Tech stack dictionary ─────────────────────────────────────────────────

TECH_STACK: dict[str, list[str]] = {
    # Languages
    "python":      [r"\bpython\b", r"\bpython3\b"],
    "go":          [r"\bgolang\b", r"\b(?<![a-z])go(?![a-z])\b"],
    "rust":        [r"\brust\b"],
    "java":        [r"\bjava(?!script)\b"],
    "scala":       [r"\bscala\b"],
    "kotlin":      [r"\bkotlin\b"],
    "typescript":  [r"\btypescript\b", r"\bts\b"],
    "javascript":  [r"\bjavascript\b", r"\bnode\.?js\b"],
    "cpp":         [r"\bc\+\+\b", r"\bcpp\b"],
    "sql":         [r"\bsql\b"],

    # Data / stream
    "kafka":       [r"\bkafka\b"],
    "flink":       [r"\bflink\b"],
    "spark":       [r"\bspark\b", r"\bpyspark\b"],
    "airflow":     [r"\bairflow\b"],
    "dbt":         [r"\bdbt\b", r"\bdata build tool\b"],
    "iceberg":     [r"\biceberg\b"],
    "parquet":     [r"\bparquet\b"],
    "duckdb":      [r"\bduckdb\b"],
    "snowflake":   [r"\bsnowflake\b"],
    "databricks":  [r"\bdatabricks\b"],
    "bigquery":    [r"\bbigquery\b", r"\bbq\b"],
    "redshift":    [r"\bredshift\b"],

    # Infra / cloud
    "kubernetes":  [r"\bkubernetes\b", r"\bk8s\b"],
    "docker":      [r"\bdocker\b"],
    "terraform":   [r"\bterraform\b"],
    "aws":         [r"\baws\b", r"\bamazon web services\b"],
    "gcp":         [r"\bgcp\b", r"\bgoogle cloud\b"],
    "azure":       [r"\bazure\b"],

    # Databases
    "postgres":    [r"\bpostgres(?:ql)?\b"],
    "mysql":       [r"\bmysql\b"],
    "redis":       [r"\bredis\b"],
    "cassandra":   [r"\bcassandra\b"],
    "elasticsearch": [r"\belasticsearch\b", r"\belastic\b"],
    "mongodb":     [r"\bmongodb\b", r"\bmongo\b"],

    # Frameworks
    "fastapi":     [r"\bfastapi\b"],
    "django":      [r"\bdjango\b"],
    "flask":       [r"\bflask\b"],
    "react":       [r"\breact\.?js\b", r"\breact\b"],
    "pytorch":     [r"\bpytorch\b"],
    "tensorflow":  [r"\btensorflow\b"],
    "llm":         [r"\bllms?\b", r"\blarge language model\b", r"\bgpt\b", r"\bclaude\b"],
}

# ── Role category patterns ────────────────────────────────────────────────

ROLE_PATTERNS: list[tuple[str, str]] = [
    (r"\b(data engineer|analytics engineer|data platform|etl|elt|pipeline|lakehouse|warehouse)\b", "data"),
    (r"\b(machine learning|ml engineer|mlops|ai engineer|llm|model|nlp|computer vision)\b", "ml"),
    (r"\b(backend|back.?end|api|server.?side|infrastructure|platform engineer|sre|site reliability)\b", "backend"),
    (r"\b(frontend|front.?end|ui engineer|react|vue|angular|web)\b", "frontend"),
    (r"\b(devops|devsecops|sre|cloud engineer|kubernetes|infra|infrastructure)\b", "devops"),
    (r"\b(mobile|ios|android|react native|flutter|swift|kotlin)\b", "mobile"),
    (r"\b(security|appsec|seceng|cryptography|pentest)\b", "security"),
    (r"\b(fullstack|full.?stack|full stack)\b", "fullstack"),
]


# ── Salary parser ─────────────────────────────────────────────────────────

@dataclass
class SalaryBand:
    min_k:    float | None = None
    max_k:    float | None = None
    currency: str = "USD"
    midpoint_k: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "min_k":       self.min_k,
            "max_k":       self.max_k,
            "midpoint_k":  self.midpoint_k,
            "currency":    self.currency,
        }


def parse_salary(salary_raw: str | None) -> SalaryBand:
    """
    Parse a salary string into a structured SalaryBand.
    Handles: "$120k–$160k", "120000-160000", "$200k+", "EUR 80k-100k"
    """
    if not salary_raw:
        return SalaryBand()

    text = salary_raw.lower().strip()

    # Detect currency
    currency = "USD"
    if re.search(r"\beur\b|€", text):
        currency = "EUR"
    elif re.search(r"\bgbp\b|£", text):
        currency = "GBP"
    elif re.search(r"\bcad\b", text):
        currency = "CAD"

    # Strip non-numeric noise
    text = re.sub(r"[€£$,]", "", text)
    text = re.sub(r"\b(usd|eur|gbp|cad)\b", "", text)

    # Extract all numeric values with optional 'k' suffix
    numbers = re.findall(r"(\d+(?:\.\d+)?)(k?)", text)
    values = []
    for num_str, suffix in numbers:
        val = float(num_str)
        if suffix == "k":
            val *= 1000
        if 20_000 <= val <= 1_500_000:
            values.append(round(val / 1000, 1))  # store in thousands

    if not values:
        return SalaryBand(currency=currency)
    elif len(values) == 1:
        # Could be "min+" or single value
        v = values[0]
        mid = v * 1.15 if "+" in salary_raw else v
        return SalaryBand(min_k=v, max_k=None, currency=currency, midpoint_k=round(mid, 1))
    else:
        lo, hi = min(values[:2]), max(values[:2])
        return SalaryBand(
            min_k=lo, max_k=hi,
            currency=currency,
            midpoint_k=round((lo + hi) / 2, 1),
        )


# ── Feature extraction ────────────────────────────────────────────────────

@dataclass
class JobFeatures:
    seniority:     str = "mid"
    role_category: str = "backend"
    tech_stack:    list[str] = field(default_factory=list)
    salary:        SalaryBand = field(default_factory=SalaryBand)

    def to_dict(self) -> dict[str, Any]:
        return {
            "seniority":     self.seniority,
            "role_category": self.role_category,
            "tech_stack":    self.tech_stack,
            "salary":        self.salary.to_dict(),
        }


def extract_features(
    title: str,
    description: str | None = None,
    salary_raw: str | None = None,
) -> JobFeatures:
    """
    Extract structured features from a job posting.
    Uses title (primary) + description (secondary, lower weight).
    """
    # Combine text: title repeated 3x for higher weight
    title_lower = (title or "").lower()
    desc_lower  = (description or "").lower()[:2000]   # cap description length
    combined    = f"{title_lower} {title_lower} {title_lower} {desc_lower}"

    # ── Seniority ─────────────────────────────────────────────────────
    seniority = "mid"
    for pattern, level in SENIORITY_PATTERNS:
        if re.search(pattern, combined, re.IGNORECASE):
            seniority = level
            break

    # ── Role category ──────────────────────────────────────────────────
    role_category = "backend"   # default
    role_scores: dict[str, int] = {}
    for pattern, category in ROLE_PATTERNS:
        matches = len(re.findall(pattern, combined, re.IGNORECASE))
        if matches:
            role_scores[category] = role_scores.get(category, 0) + matches
    if role_scores:
        role_category = max(role_scores, key=lambda k: role_scores[k])

    # ── Tech stack ─────────────────────────────────────────────────────
    tech_found: list[str] = []
    for tech, patterns in TECH_STACK.items():
        for pattern in patterns:
            if re.search(pattern, combined, re.IGNORECASE):
                tech_found.append(tech)
                break

    # ── Salary ─────────────────────────────────────────────────────────
    salary = parse_salary(salary_raw)

    return JobFeatures(
        seniority=seniority,
        role_category=role_category,
        tech_stack=sorted(tech_found),
        salary=salary,
    )
