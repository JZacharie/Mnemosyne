#!/usr/bin/env python3
"""Mini-benchmark (issue #73): recall@k, latency and token cost of Mnemosyne /api/search.

Usage: MNEMOSYNE_URL=http://... python3 scripts/memory_benchmark.py [queries.json] [--k 5]
queries.json: [{"query": "...", "expected": ["substring", ...]}, ...]
"""
import json, os, statistics, sys, time, urllib.request

DEFAULT_QUERIES = [
    {"query": "Amaraki QA namespace RBAC", "expected": ["amaraki-qa"]},
    {"query": "Mnemosyne Qdrant collection embeddings", "expected": ["qdrant"]},
    {"query": "ArgoCD dev POC deployment convention", "expected": ["dev"]},
    {"query": "Infisical vs Vault secrets", "expected": ["infisical"]},
    {"query": "Prometheus scrapeInterval rate window", "expected": ["scrape"]},
    {"query": "SSH Ed25519 rotation", "expected": ["ed25519"]},
    {"query": "Kyverno policy restrictions pods", "expected": ["kyverno"]},
    {"query": "OpenObserve logs verification", "expected": ["openobserve"]},
    {"query": "secret_guard PEM scan", "expected": ["secret"]},
    {"query": "issue delivery agent memory compaction", "expected": ["memory"]},
]


def estimate_tokens(text: str) -> int:
    """Rough token estimate (~4 chars/token)."""
    return (len(text) + 3) // 4


def recall_at_k(texts, expected, k):
    """Fraction of expected substrings found in the top-k texts (case-insensitive)."""
    if not expected:
        return 1.0
    blob = " ".join(texts[:k]).lower()
    return sum(1 for e in expected if e.lower() in blob) / len(expected)


def extract_texts(payload):
    results = payload.get("results", payload) if isinstance(payload, dict) else payload
    out = []
    for r in results or []:
        out.append(r if isinstance(r, str) else json.dumps(r, ensure_ascii=False))
    return out


def percentile(values, pct):
    """Computes nearest-rank percentile for latency metrics (e.g., p95 < 180 ms)."""
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return round(ordered[idx], 1)


def summarize(rows):
    if not rows:
        return {"queries": 0, "recall": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "max_ms": 0.0, "tokens_avg": 0.0}
    lat = [r["latency_ms"] for r in rows]
    return {
        "queries": len(rows),
        "recall": round(statistics.mean(r["recall"] for r in rows), 3),
        "p50_ms": round(statistics.median(lat), 1),
        "p95_ms": percentile(lat, 95),
        "max_ms": round(max(lat), 1),
        "tokens_avg": round(statistics.mean(r["tokens"] for r in rows), 1),
    }


def build_acl_headers(tenant_id="section9", mission_id="m-bench-0001", acl_roles="standard,public"):
    return {
        "Content-Type": "application/json",
        "X-S9-Tenant-Id": tenant_id,
        "X-S9-Mission-Id": mission_id,
        "X-S9-Acl-Roles": acl_roles,
    }


def run(base_url, queries, k, acl_headers=None):
    rows = []
    headers = acl_headers or build_acl_headers()
    for q in queries:
        body = json.dumps({"query": q["query"], "limit": k}).encode()
        req = urllib.request.Request(base_url.rstrip("/") + "/api/search", body, headers)
        t0 = time.perf_counter()
        with urllib.request.urlopen(req, timeout=30) as resp:
            payload = json.load(resp)
        ms = (time.perf_counter() - t0) * 1000
        texts = extract_texts(payload)[:k]
        rows.append({"query": q["query"], "latency_ms": ms,
                     "recall": recall_at_k(texts, q.get("expected", []), k),
                     "tokens": sum(estimate_tokens(t) for t in texts)})
    return rows


def verify_acl_isolation(base_url, query, forbidden_token, limit=10):
    """T-P3-01: Ensures a `standard` query never returns content containing `forbidden_token`."""
    rows = run(
        base_url,
        [{"query": query, "expected": []}],
        limit,
        acl_headers=build_acl_headers(acl_roles="standard,public"),
    )
    body = json.dumps({"query": query, "limit": limit}).encode()
    req = urllib.request.Request(
        base_url.rstrip("/") + "/api/search",
        body,
        build_acl_headers(acl_roles="standard,public"),
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        payload = json.load(resp)
    blob = " ".join(extract_texts(payload)).lower()
    return {
        "isolated": forbidden_token.lower() not in blob,
        "latency_ms": rows[0]["latency_ms"] if rows else 0.0,
    }


if __name__ == "__main__":
    args = sys.argv[1:]
    k = int(args[args.index("--k") + 1]) if "--k" in args else 5
    files = [a for a in args if a.endswith(".json")]
    queries = json.load(open(files[0])) if files else DEFAULT_QUERIES
    url = os.environ.get("MNEMOSYNE_URL")
    if not url:
        sys.exit("MNEMOSYNE_URL is required")
    rows = run(url, queries, k)
    print(json.dumps({"summary": summarize(rows), "rows": rows}, indent=2))
