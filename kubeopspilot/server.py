"""
KubeOpsPilot — OpsPilot for Kubernetes microservices.

Same philosophy as OpsPilot (Jarvis/SSH), but talks kubectl instead of SSH.
Built for the ecomm-kafka order-saga project with OpenTelemetry + Jaeger.

Run:
    uvicorn server:app --host 127.0.0.1 --port 9091
"""
import asyncio
import json
import re
import subprocess
from pathlib import Path
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi import Request as FastAPIRequest
from pydantic import BaseModel
import traceback

app = FastAPI(title="KubeOpsPilot", version="2.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.exception_handler(Exception)
async def global_exception_handler(request: FastAPIRequest, exc: Exception):
    tb = traceback.format_exc()
    return JSONResponse(
        status_code=500,
        content={"detail": f"{type(exc).__name__}: {exc}", "traceback": tb[-2000:]},
    )


# ── Service registry ──────────────────────────────────────────────────────────
# Maps service name -> K8s deployment label (app=<label>)
# Jaeger service name may differ from K8s label — set "jaeger_name" if different.
SERVICES = {
    "order-service":     {"label": "order-service",     "lang": "java",     "port": 8080, "jaeger_name": "Kafka-demo"},
    "inventory-service": {"label": "inventory-service", "lang": "java",     "port": 8081, "jaeger_name": "inventory-service"},
    "payment-service":   {"label": "payment-service",   "lang": "java",     "port": 8082, "jaeger_name": "payment-service"},
    "kafka":             {"label": "kafka",              "lang": "jvm",      "port": 9092, "jaeger_name": None},
    "postgres":          {"label": "postgres",           "lang": "postgres", "port": 5432, "jaeger_name": None},
}

# Service context for AI analysis — what each service does
SERVICE_CONTEXT = {
    "order-service": {
        "role": "HTTP entry point. Accepts POST /orders, saves to Postgres (orders DB), publishes order-created to Kafka. Consumes payment-processed, payment-failed, inventory-failed to update order status.",
        "known_issues": "GET /orders/<even_id> simulates DB timeout (intentional). GET /orders/slow adds 5s delay. GET /orders/fail-kafka publishes to dead-letter topic.",
        "dependencies": ["postgres:orders DB", "kafka:order-created topic"],
    },
    "inventory-service": {
        "role": "Consumes order-created from Kafka, checks stock in Postgres (inventory DB), publishes inventory-reserved or inventory-failed. Also consumes payment-failed to release stock.",
        "known_issues": "GET /inventory/status throws NullPointerException intentionally. GET /inventory/<id>/reserve throws if product not found.",
        "dependencies": ["postgres:inventory DB", "kafka:order-created, payment-failed topics"],
    },
    "payment-service": {
        "role": "Consumes inventory-reserved from Kafka, processes payment, publishes payment-processed or payment-failed. Payment fails if productName contains 'FAIL'.",
        "known_issues": "Payment always fails for products with 'FAIL' in name — intentional demo rule.",
        "dependencies": ["postgres:payment_db", "kafka:inventory-reserved topic"],
    },
    "kafka": {
        "role": "Single-node Kafka broker (KRaft mode). Carries order-created, inventory-reserved, inventory-failed, payment-processed, payment-failed topics.",
        "known_issues": "TOPIC_ALREADY_EXISTS warnings are harmless — Kafka logs them on reconnect.",
        "dependencies": [],
    },
    "postgres": {
        "role": "Single Postgres instance hosting 3 databases: orders, inventory, payment_db.",
        "known_issues": "No replication — single point of failure. OOMKilled risk if memory limit is too low.",
        "dependencies": [],
    },
}

DEFAULT_NAMESPACE = "order-saga"

# Jaeger endpoint — port-forwarded locally or in-cluster
JAEGER_URL = "http://localhost:16686"


# ── JaegerClient ─────────────────────────────────────────────────────────────

class JaegerClient:
    """Queries Jaeger HTTP API for distributed traces."""

    def __init__(self, base_url: str = JAEGER_URL):
        self.base_url = base_url

    async def get_services(self) -> list[str]:
        """List all services that have reported traces to Jaeger."""
        try:
            async with httpx.AsyncClient(timeout=5) as client:
                r = await client.get(f"{self.base_url}/api/services")
                if r.status_code == 200:
                    return r.json().get("data", [])
        except Exception:
            pass
        return []

    async def get_trace(self, trace_id: str) -> dict:
        """Fetch a full trace by traceId."""
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                r = await client.get(f"{self.base_url}/api/traces/{trace_id}")
                if r.status_code == 200:
                    data = r.json().get("data", [])
                    return data[0] if data else {}
        except Exception:
            pass
        return {}

    async def search_traces(self, service: str, lookback: str = "15m", limit: int = 5) -> list[dict]:
        """Search recent traces for a service."""
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                r = await client.get(
                    f"{self.base_url}/api/traces",
                    params={"service": service, "lookback": lookback, "limit": limit}
                )
                if r.status_code == 200:
                    return r.json().get("data", [])
        except Exception:
            pass
        return []

    def format_trace(self, trace: dict) -> str:
        """Format a trace into human-readable text for AI analysis."""
        if not trace:
            return "(no trace data)"

        spans = trace.get("spans", [])
        processes = trace.get("processes", {})
        trace_id = trace.get("traceID", "?")

        lines = [f"=== Distributed Trace: {trace_id} ==="]
        lines.append(f"Total spans: {len(spans)}")

        # Sort by start time
        sorted_spans = sorted(spans, key=lambda s: s.get("startTime", 0))

        for span in sorted_spans:
            pid = span.get("processID", "")
            svc = processes.get(pid, {}).get("serviceName", "?")
            op = span.get("operationName", "?")
            dur_ms = span.get("duration", 0) / 1000
            refs = span.get("references", [])
            parent = refs[0].get("spanID", "")[:8] if refs else "root"
            tags = {t["key"]: t["value"] for t in span.get("tags", [])}

            # Highlight errors
            is_error = tags.get("error", False) or tags.get("otel.status_code") == "ERROR"
            error_marker = " ❌ ERROR" if is_error else ""

            lines.append(f"  [{svc}] {op} ({dur_ms:.1f}ms) parent={parent}{error_marker}")

            # Add error message if present
            if is_error:
                for log in span.get("logs", []):
                    for field in log.get("fields", []):
                        if field.get("key") == "message":
                            lines.append(f"    → {field['value']}")

        return "\n".join(lines)


_jaeger = JaegerClient()


# ── GitHubClient ──────────────────────────────────────────────────────────────

# Repo config — update if you fork or add more repos
GITHUB_REPOS = {
    # Maps service name → (github_owner, github_repo, branch)
    "order-service":     ("chaitanyamean", "ecomm-kafka", "main"),
    "inventory-service": ("chaitanyamean", "ecomm-kafka", "main"),
    "payment-service":   ("chaitanyamean", "ecomm-kafka", "main"),
}

# Maps Java package prefix → Maven source root in the repo
# e.g. com.example.Kafka.demo → order-service/src/main/java
PACKAGE_TO_MODULE = {
    "com.example.Kafka.demo":        "order-service/src/main/java",
    "com.example.inventory_service": "inventory-service/src/main/java",
    "com.example.payment_service":   "payment-service/src/main/java",
}

GITHUB_TOKEN = ""   # leave empty for public repos; set for private repos


class GitHubClient:
    """Fetches source code from GitHub to give AI real code context."""

    BASE = "https://api.github.com"

    def __init__(self, token: str = GITHUB_TOKEN):
        self.headers = {"Accept": "application/vnd.github.v3+json"}
        if token:
            self.headers["Authorization"] = f"token {token}"

    def _java_class_to_path(self, class_name: str) -> tuple[str, str] | None:
        """
        Convert a Java fully-qualified class name to (repo_path, service).
        e.g. com.example.Kafka.demo.controller.OrderController
             → (order-service/src/main/java/com/example/Kafka/demo/controller/OrderController.java,
                order-service)
        """
        for pkg_prefix, src_root in PACKAGE_TO_MODULE.items():
            if class_name.startswith(pkg_prefix):
                rel_path = class_name.replace(".", "/") + ".java"
                full_path = f"{src_root}/{rel_path}"
                # Determine service from src_root
                service = src_root.split("/")[0]
                return full_path, service
        return None

    async def fetch_code_at_line(
        self,
        class_name: str,
        line_number: int,
        context_lines: int = 10,
        service: str = None,
    ) -> dict:
        """
        Fetch source code around a specific line in a Java class.
        Returns dict with file_path, url, snippet, lines.
        """
        result = self._java_class_to_path(class_name)
        if not result:
            return {"error": f"Cannot resolve class {class_name} to a repo path"}

        file_path, detected_service = result
        svc = service or detected_service
        repo_info = GITHUB_REPOS.get(svc)
        if not repo_info:
            return {"error": f"No GitHub repo configured for service {svc}"}

        owner, repo, branch = repo_info
        api_url = f"{self.BASE}/repos/{owner}/{repo}/contents/{file_path}?ref={branch}"
        file_url = f"https://github.com/{owner}/{repo}/blob/{branch}/{file_path}#L{line_number}"

        try:
            async with httpx.AsyncClient(timeout=10, headers=self.headers) as client:
                r = await client.get(api_url)
                if r.status_code == 404:
                    return {"error": f"File not found: {file_path}"}
                if r.status_code != 200:
                    return {"error": f"GitHub API returned {r.status_code}"}

                import base64
                data = r.json()
                content = base64.b64decode(data["content"]).decode("utf-8")
                lines = content.split("\n")
                total_lines = len(lines)

                # Extract window around the error line
                start = max(0, line_number - context_lines - 1)
                end = min(total_lines, line_number + context_lines)
                snippet_lines = lines[start:end]

                # Number the lines
                numbered = []
                for i, l in enumerate(snippet_lines, start=start + 1):
                    marker = "→ " if i == line_number else "  "
                    numbered.append(f"{marker}{i:4}: {l}")

                return {
                    "file": file_path,
                    "url": file_url,
                    "line": line_number,
                    "total_lines": total_lines,
                    "snippet": "\n".join(numbered),
                    "class": class_name,
                    "service": svc,
                }

        except Exception as e:
            return {"error": f"Failed to fetch from GitHub: {e}"}

    async def fetch_recent_commits(self, service: str, limit: int = 10) -> list[dict]:
        """Fetch recent commits that touched a service's files."""
        repo_info = GITHUB_REPOS.get(service)
        if not repo_info:
            return []
        owner, repo, branch = repo_info
        # Get commits that touched the service directory
        service_path = service  # e.g. order-service
        api_url = f"{self.BASE}/repos/{owner}/{repo}/commits?sha={branch}&path={service_path}&per_page={limit}"
        try:
            async with httpx.AsyncClient(timeout=10, headers=self.headers) as client:
                r = await client.get(api_url)
                if r.status_code != 200:
                    return []
                commits = r.json()
                return [
                    {
                        "sha": c["sha"][:8],
                        "message": c["commit"]["message"].split("\n")[0],
                        "author": c["commit"]["author"]["name"],
                        "date": c["commit"]["author"]["date"],
                        "url": c["html_url"],
                    }
                    for c in commits
                ]
        except Exception:
            return []


def parse_stack_frames(log_text: str) -> list[dict]:
    """
    Extract Java stack trace frames from log output.
    Returns list of {class_name, method, file, line} dicts.
    Only returns frames from our own code (com.example.*).
    Also detects endpoint paths and maps them to known controller methods.
    """
    frames = []
    seen = set()

    # Match: at com.example.Foo.bar(Foo.java:42)
    pattern = r'at (com\.example\.[^\(]+)\(([^:]+):(\d+)\)'
    for match in re.finditer(pattern, log_text):
        fqn = match.group(1)
        line = int(match.group(3))
        parts = fqn.rsplit(".", 1)
        class_fqn = parts[0] if len(parts) == 2 else fqn
        key = f"{class_fqn}:{line}"
        if key not in seen:
            seen.add(key)
            frames.append({
                "class": class_fqn,
                "method": parts[1] if len(parts) == 2 else "",
                "file": match.group(2),
                "line": line,
            })

    # If no com.example frames found, try to infer from keywords in log text
    if not frames:
        KEYWORD_MAP = [
            # (keyword_to_match_in_logs, class_fqn, approx_line)
            ("slow-db",        "com.example.Kafka.demo.controller.OrderController", 83),
            ("orders/slow-db", "com.example.Kafka.demo.controller.OrderController", 83),
            ("slow query",     "com.example.Kafka.demo.controller.OrderController", 50),
            ("orders/slow",    "com.example.Kafka.demo.controller.OrderController", 50),
            ("fail-kafka",     "com.example.Kafka.demo.controller.OrderController", 65),
            ("orders/fail-kafka","com.example.Kafka.demo.controller.OrderController", 65),
            ("poison-kafka",   "com.example.Kafka.demo.controller.OrderController", 103),
            ("database connection timeout",
                               "com.example.Kafka.demo.controller.OrderController", 40),
            ("inventory/status","com.example.inventory_service.controller.InventoryController", 30),
            ("NullPointerException",
                               "com.example.inventory_service.controller.InventoryController", 30),
        ]
        for keyword, class_fqn, approx_line in KEYWORD_MAP:
            if keyword.lower() in log_text.lower():
                key = f"{class_fqn}:{approx_line}"
                if key not in seen:
                    seen.add(key)
                    frames.append({
                        "class": class_fqn,
                        "method": "",
                        "file": class_fqn.split(".")[-1] + ".java",
                        "line": approx_line,
                        "inferred": True,
                    })
                break  # only infer one frame
    return frames


_github = GitHubClient()


# ── KubeExecutor ─────────────────────────────────────────────────────────────

class KubeExecutor:
    """Runs kubectl commands as subprocesses."""

    def __init__(self, namespace: str = DEFAULT_NAMESPACE, kubeconfig: str = None):
        self.namespace = namespace
        self.kubeconfig = kubeconfig
        self._base_cmd = ["kubectl", f"--namespace={namespace}"]
        if kubeconfig:
            self._base_cmd += [f"--kubeconfig={kubeconfig}"]

    def _run(self, args: list[str], timeout: int = 15) -> tuple[str, str]:
        cmd = self._base_cmd + args
        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            return result.stdout.strip(), result.stderr.strip()
        except subprocess.TimeoutExpired:
            return "", f"Command timed out after {timeout}s"
        except FileNotFoundError:
            return "", "kubectl not found. Is it installed and in PATH?"

    async def run_async(self, args: list[str], timeout: int = 15) -> tuple[str, str]:
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, lambda: self._run(args, timeout))

    async def get_pods(self, service: str) -> list[str]:
        label = SERVICES.get(service, {}).get("label", service)
        stdout, _ = await self.run_async([
            "get", "pods", "-l", f"app={label}",
            "-o", "jsonpath={.items[*].metadata.name}"
        ])
        return stdout.split() if stdout else []

    async def get_logs(self, pod: str, tail: int = 200, grep: str = None, since: str = "15m") -> str:
        stdout, stderr = await self.run_async(
            ["logs", pod, f"--tail={tail}", f"--since={since}"], timeout=20
        )
        if stderr and not stdout:
            return f"[Error] {stderr}"
        if grep:
            lines = [l for l in stdout.splitlines() if grep.lower() in l.lower()]
            return "\n".join(lines) or f"No lines matching '{grep}'"
        return stdout or "(no log output)"

    async def get_pod_status(self, service: str) -> str:
        label = SERVICES.get(service, {}).get("label", service)
        stdout, stderr = await self.run_async(["get", "pods", "-l", f"app={label}", "-o", "wide"])
        return stdout or stderr or "No pods found"

    async def get_all_pods_status(self) -> str:
        stdout, stderr = await self.run_async(["get", "pods", "-o", "wide"])
        return stdout or stderr or "No pods found"

    async def get_resource_usage(self, pod: str) -> str:
        stdout, stderr = await self.run_async(["top", "pod", pod])
        return stdout or stderr or "Metrics not available (is metrics-server installed?)"

    async def describe_pod(self, pod: str) -> str:
        stdout, stderr = await self.run_async(["describe", "pod", pod], timeout=15)
        return stdout or stderr

    async def get_events(self, service: str = None) -> str:
        stdout, stderr = await self.run_async(
            ["get", "events", "--sort-by=.lastTimestamp"], timeout=15
        )
        if service and stdout:
            lines = [l for l in stdout.splitlines()
                     if service.lower() in l.lower() or l.startswith("LAST")]
            return "\n".join(lines) or stdout
        return stdout or stderr

    async def restart_deployment(self, service: str) -> str:
        label = SERVICES.get(service, {}).get("label", service)
        stdout, stderr = await self.run_async(["rollout", "restart", f"deployment/{label}"])
        return stdout or stderr


# ── Shared instances ──────────────────────────────────────────────────────────
_executor: Optional[KubeExecutor] = None

def get_executor() -> KubeExecutor:
    global _executor
    if _executor is None:
        _executor = KubeExecutor(namespace=DEFAULT_NAMESPACE)
    return _executor


# ── Request / Response models ─────────────────────────────────────────────────

class ConfigRequest(BaseModel):
    namespace: str = DEFAULT_NAMESPACE
    kubeconfig: Optional[str] = None
    jaeger_url: Optional[str] = None


class CommandRequest(BaseModel):
    service: str
    command: str           # errors | logs | metrics | events | status | grep | describe | trace
    pattern: Optional[str] = None
    tail: int = 200
    since: str = "15m"


class AnalyzeRequest(BaseModel):
    output: str
    context: str = ""
    service: str = ""
    trace_id: Optional[str] = None   # if set, fetch full distributed trace for AI context


# ── Helpers ───────────────────────────────────────────────────────────────────

def extract_trace_ids(log_text: str) -> list[str]:
    """Extract traceIds from log lines like [traceId=abc123 spanId=...]"""
    # Matches: traceId=<32 hex chars>
    pattern = r'traceId=([a-f0-9]{32})'
    ids = re.findall(pattern, log_text)
    # Deduplicate while preserving order
    seen = set()
    unique = []
    for tid in ids:
        if tid not in seen:
            seen.add(tid)
            unique.append(tid)
    return unique


# ── Routes ────────────────────────────────────────────────────────────────────

@app.get("/api/services")
async def get_services():
    return {
        "services": [
            {"id": k, "label": k.title(), "lang": v["lang"], "port": v["port"]}
            for k, v in SERVICES.items()
        ],
        "namespace": DEFAULT_NAMESPACE,
    }


@app.post("/api/configure")
async def configure(req: ConfigRequest):
    global _executor, DEFAULT_NAMESPACE, _jaeger
    DEFAULT_NAMESPACE = req.namespace
    _executor = KubeExecutor(namespace=req.namespace, kubeconfig=req.kubeconfig)
    if req.jaeger_url:
        _jaeger = JaegerClient(base_url=req.jaeger_url)
    return {"status": "configured", "namespace": req.namespace}


@app.get("/api/cluster/status")
async def cluster_status():
    ex = get_executor()
    output = await ex.get_all_pods_status()
    return {"output": output}


@app.get("/api/jaeger/services")
async def jaeger_services():
    """List services registered in Jaeger."""
    services = await _jaeger.get_services()
    return {"services": services, "jaeger_url": _jaeger.base_url}


@app.get("/api/jaeger/trace/{trace_id}")
async def get_jaeger_trace(trace_id: str):
    """Fetch and format a full distributed trace from Jaeger."""
    trace = await _jaeger.get_trace(trace_id)
    if not trace:
        raise HTTPException(404, f"Trace {trace_id} not found in Jaeger")
    formatted = _jaeger.format_trace(trace)
    spans = trace.get("spans", [])
    processes = trace.get("processes", {})
    services_in_trace = list({processes.get(s.get("processID",""), {}).get("serviceName","?") for s in spans})
    return {
        "trace_id": trace_id,
        "spans": len(spans),
        "services": services_in_trace,
        "formatted": formatted,
    }


@app.get("/api/jaeger/recent/{service}")
async def get_recent_traces(service: str, lookback: str = "15m"):
    """Get recent traces for a service from Jaeger."""
    jaeger_name = SERVICES.get(service, {}).get("jaeger_name") or service
    if not jaeger_name:
        raise HTTPException(400, f"Service {service} has no Jaeger instrumentation")
    traces = await _jaeger.search_traces(jaeger_name, lookback=lookback, limit=5)
    result = []
    for t in traces:
        spans = t.get("spans", [])
        processes = t.get("processes", {})
        svc_names = list({processes.get(s.get("processID",""), {}).get("serviceName","?") for s in spans})
        result.append({
            "trace_id": t.get("traceID"),
            "spans": len(spans),
            "services": svc_names,
            "duration_ms": max((s.get("duration",0) for s in spans), default=0) / 1000,
        })
    return {"service": service, "jaeger_name": jaeger_name, "traces": result}


@app.post("/api/command")
async def run_command(req: CommandRequest):
    ex = get_executor()
    service = req.service

    if service not in SERVICES:
        raise HTTPException(400, f"Unknown service: {service}. Known: {list(SERVICES.keys())}")

    pods = await ex.get_pods(service)
    if not pods:
        return {
            "service": service,
            "command": req.command,
            "results": [{"pod": "none", "output": f"No pods found for '{service}'", "error": "No pods found"}]
        }

    async def run_on_pod(pod: str):
        try:
            if req.command == "errors":
                logs = await ex.get_logs(pod, tail=500, since=req.since)
                error_lines = [
                    l for l in logs.splitlines()
                    if any(kw in l.upper() for kw in ["ERROR", "EXCEPTION", "FATAL", "PANIC", "CRITICAL"])
                ]
                # Also extract traceIds from error lines for Jaeger lookup
                trace_ids = extract_trace_ids("\n".join(error_lines))
                output = "\n".join(error_lines[-100:]) if error_lines else f"✅ No errors found in last {req.since}"
                return {"pod": pod, "output": output, "error": None, "trace_ids": trace_ids}

            elif req.command == "logs":
                output = await ex.get_logs(pod, tail=req.tail, since=req.since)
                trace_ids = extract_trace_ids(output)
                return {"pod": pod, "output": output, "error": None, "trace_ids": trace_ids}

            elif req.command == "metrics":
                output = await ex.get_resource_usage(pod)
            elif req.command == "events":
                output = await ex.get_events(service)
            elif req.command == "status":
                output = await ex.get_pod_status(service)
            elif req.command == "describe":
                output = await ex.describe_pod(pod)
            elif req.command == "grep":
                pattern = req.pattern or "ERROR"
                output = await ex.get_logs(pod, tail=1000, grep=pattern, since=req.since)
                trace_ids = extract_trace_ids(output)
                return {"pod": pod, "output": output, "error": None, "trace_ids": trace_ids}
            elif req.command == "restart":
                output = await ex.restart_deployment(service)
            else:
                output = f"Unknown command: {req.command}"

            return {"pod": pod, "output": output, "error": None}

        except Exception as e:
            return {"pod": pod, "output": "", "error": str(e)}

    results = await asyncio.gather(*[run_on_pod(p) for p in pods])

    return {
        "service": service,
        "command": req.command,
        "namespace": ex.namespace,
        "results": list(results),
    }


@app.get("/api/github/code")
async def get_code_at_line(class_name: str, line: int, service: str = None):
    """Fetch source code from GitHub around a specific line."""
    result = await _github.fetch_code_at_line(class_name, line, service=service)
    if "error" in result:
        raise HTTPException(404, result["error"])
    return result


@app.get("/api/github/commits/{service}")
async def get_recent_commits(service: str, limit: int = 10):
    """Get recent Git commits for a service."""
    commits = await _github.fetch_recent_commits(service, limit=limit)
    return {"service": service, "commits": commits}


@app.post("/api/analyze")
async def analyze(req: AnalyzeRequest):
    """Send log output + distributed trace + source code to LLM for analysis."""
    service_info = SERVICES.get(req.service, {})
    lang = service_info.get("lang", "unknown")
    ctx = SERVICE_CONTEXT.get(req.service, {})

    service_role = ctx.get("role", f"Microservice: {req.service}")
    known_issues = ctx.get("known_issues", "No known simulated issues.")
    dependencies = ", ".join(ctx.get("dependencies", [])) or "none documented"

    # ── 1. Fetch distributed trace from Jaeger ────────────────────────────────
    trace_section = ""
    if req.trace_id:
        trace = await _jaeger.get_trace(req.trace_id)
        if trace:
            trace_section = f"""
DISTRIBUTED TRACE (traceId={req.trace_id}):
{_jaeger.format_trace(trace)}

The trace above shows the full saga flow across all services for this request.
"""

    # ── 2. Fetch source code from GitHub for each stack frame ─────────────────
    code_section = ""
    frames = parse_stack_frames(req.output)
    if frames:
        code_snippets = []
        # Fetch top 3 frames (most relevant — first frame is deepest)
        for frame in frames[:3]:
            snippet = await _github.fetch_code_at_line(
                frame["class"], frame["line"], service=req.service
            )
            if "error" not in snippet:
                code_snippets.append(
                    f"FILE: {snippet['file']} (line {snippet['line']})\n"
                    f"URL:  {snippet['url']}\n"
                    f"```java\n{snippet['snippet']}\n```"
                )

        if code_snippets:
            code_section = f"""
SOURCE CODE FROM GITHUB (fetched live):
{chr(10).join(code_snippets)}

The → marker shows the exact line referenced in the stack trace.
Use this code to determine the REAL root cause — not just the error message.
"""

    # ── 3. Fetch recent commits for regression detection ─────────────────────
    commits_section = ""
    if req.service in GITHUB_REPOS:
        commits = await _github.fetch_recent_commits(req.service, limit=5)
        if commits:
            commit_lines = [
                f"  {c['sha']} | {c['date'][:10]} | {c['author']} | {c['message']}"
                for c in commits
            ]
            commits_section = f"""
RECENT GIT COMMITS ({req.service}):
{chr(10).join(commit_lines)}

If the error appeared recently, check if any of these commits changed the failing file.
"""

    prompt = f"""You are a senior DevOps/SRE engineer with access to the actual source code and Git history.
You are analyzing a Kubernetes microservice in a choreography saga system.

=== SERVICE CONTEXT ===
Service: {req.service} ({lang})
Role: {service_role}
Known simulated issues: {known_issues}
Dependencies: {dependencies}

Architecture: 3 Spring Boot microservices (order-service, inventory-service, payment-service)
communicating exclusively via Kafka topics.
Saga flow: POST /orders → order-created → inventory-reserved → payment-processed/failed

{trace_section}
{code_section}
{commits_section}

=== DIAGNOSTIC OUTPUT (logs/errors) ===
{req.output[:5000]}

=== ANALYSIS REQUIRED ===
You have the ACTUAL SOURCE CODE above. Use it to give a precise, code-aware diagnosis.

1. **Summary**: What is happening? Is this a real error or a simulated/intentional one?
   Reference the specific code line if relevant.

2. **Root Cause**: The REAL root cause based on the source code (not just the error message).
   If the code shows an intentional check (like `if (id % 2 == 0)`), say so explicitly.

3. **Error Classification**: Real bug / Intentional simulation / Configuration issue / Infrastructure issue

4. **Saga Impact**: Which saga path is affected? Are orders getting stuck in PENDING?

5. **Recommended Action**: 
   - If intentional: "No action needed — this is a chaos engineering scenario"
   - If real: specific fix with file name and line number

Be precise. Reference the actual code lines. Format with bullet points.
"""

    try:
        async with httpx.AsyncClient(timeout=120) as client:
            response = await client.post(
                "http://localhost:11434/api/generate",
                json={
                    "model": "qwen2.5:14b",
                    "prompt": prompt,
                    "stream": False,
                    "options": {"temperature": 0.1, "num_predict": 900}
                }
            )
            if response.status_code == 200:
                data = response.json()
                return {
                    "analysis": data.get("response", "No response from model"),
                    "code_context": {
                        "frames_found": len(frames),
                        "snippets_fetched": len(code_snippets) if frames else 0,
                    },
                    "trace_used": bool(req.trace_id and trace_section),
                    "commits_shown": len(commits) if commits_section else 0,
                }
            else:
                raise HTTPException(500, f"Ollama returned {response.status_code}")
    except httpx.ConnectError:
        raise HTTPException(503, "Ollama not running. Start with: ollama serve")


@app.get("/api/health")
async def health():
    import os
    ex = get_executor()
    stdout, stderr = await ex.run_async(["version", "--client"])
    mode = "in-cluster" if os.environ.get("KUBERNETES_SERVICE_HOST") else "local"
    jaeger_services = await _jaeger.get_services()
    return {
        "status": "ok",
        "kubectl": stdout or stderr,
        "namespace": ex.namespace,
        "mode": mode,
        "jaeger": {
            "url": _jaeger.base_url,
            "connected": len(jaeger_services) > 0,
            "services": jaeger_services,
        }
    }


# ── Static files ──────────────────────────────────────────────────────────────
static_dir = Path(__file__).parent / "static"
app.mount("/", StaticFiles(directory=str(static_dir), html=True), name="static")
