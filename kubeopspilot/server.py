"""
KubeOpsPilot — OpsPilot for Kubernetes microservices.

Same philosophy as OpsPilot (Jarvis/SSH), but talks kubectl instead of SSH.
Built for the devops-rcaagent-demo OTel microservices project.

Run:
    python server.py
    # or
    uvicorn server:app --host 127.0.0.1 --port 9091
"""
import asyncio
import json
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

app = FastAPI(title="KubeOpsPilot", version="1.0")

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


# ── Service registry ─────────────────────────────────────────────────────────
# Maps service name -> K8s deployment label (app=<label>)
SERVICES = {
    "frontend":        {"label": "frontend",        "lang": "nodejs",  "port": 8080},
    "checkout":        {"label": "checkout",         "lang": "go",      "port": 5050},
    "payment":         {"label": "payment",          "lang": "nodejs",  "port": 50051},
    "cart":            {"label": "cart",             "lang": "dotnet",  "port": 7070},
    "shipping":        {"label": "shipping",         "lang": "rust",    "port": 50051},
    "recommendation":  {"label": "recommendation",   "lang": "python",  "port": 9001},
    "ad":              {"label": "ad",               "lang": "java",    "port": 9555},
    "fraud-detection": {"label": "frauddetection",   "lang": "java",    "port": 8080},
    "product-catalog": {"label": "product-catalog",  "lang": "go",      "port": 3550},
    "currency":        {"label": "currency",         "lang": "cpp",     "port": 7001},
    "email":           {"label": "email",            "lang": "ruby",    "port": 6060},
    "accounting":      {"label": "accounting",       "lang": "dotnet",  "port": 0},
    "kafka":           {"label": "kafka",            "lang": "jvm",     "port": 9092},
    "load-generator":  {"label": "loadgenerator",    "lang": "python",  "port": 8089},
}

DEFAULT_NAMESPACE = "default"


# ── KubeExecutor ─────────────────────────────────────────────────────────────

class KubeExecutor:
    """Runs kubectl commands as subprocesses. No SSH, no credentials needed."""

    def __init__(self, namespace: str = DEFAULT_NAMESPACE, kubeconfig: str = None):
        self.namespace = namespace
        self.kubeconfig = kubeconfig
        self._base_cmd = ["kubectl", f"--namespace={namespace}"]
        if kubeconfig:
            self._base_cmd += [f"--kubeconfig={kubeconfig}"]

    def _run(self, args: list[str], timeout: int = 15) -> tuple[str, str]:
        """Run kubectl command, return (stdout, stderr).
        
        Works in two modes:
        - Local: uses ~/.kube/config (mounted as volume in Docker)
        - In-cluster (EKS pod): uses the pod's ServiceAccount token automatically
          kubectl detects this via KUBERNETES_SERVICE_HOST env var
        """
        cmd = self._base_cmd + args
        try:
            result = subprocess.run(
                cmd, capture_output=True, text=True, timeout=timeout
            )
            return result.stdout.strip(), result.stderr.strip()
        except subprocess.TimeoutExpired:
            return "", f"Command timed out after {timeout}s"
        except FileNotFoundError:
            return "", "kubectl not found. Is it installed and in PATH?"

    async def run_async(self, args: list[str], timeout: int = 15) -> tuple[str, str]:
        """Async wrapper around _run so FastAPI stays non-blocking."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, lambda: self._run(args, timeout))

    async def get_pods(self, service: str) -> list[str]:
        """Get pod names for a service's deployment label."""
        label = SERVICES.get(service, {}).get("label", service)
        # Pods use opentelemetry.io/name label, not app=
        stdout, _ = await self.run_async([
            "get", "pods",
            "-l", f"opentelemetry.io/name=opentelemetry-demo-{label}",
            "-o", "jsonpath={.items[*].metadata.name}"
        ])
        if not stdout:
            return []
        return stdout.split()

    async def get_logs(self, pod: str, tail: int = 200, grep: str = None) -> str:
        """Get logs from a pod, with optional grep filter."""
        stdout, stderr = await self.run_async(
            ["logs", pod, f"--tail={tail}"], timeout=20
        )
        if stderr and not stdout:
            return f"[Error] {stderr}"
        if grep:
            lines = [l for l in stdout.splitlines() if grep.lower() in l.lower()]
            return "\n".join(lines) or f"No lines matching '{grep}'"
        return stdout or "(no log output)"

    async def get_pod_status(self, service: str) -> str:
        """Get pod status table for a service."""
        label = SERVICES.get(service, {}).get("label", service)
        stdout, stderr = await self.run_async([
            "get", "pods", "-l", f"opentelemetry.io/name=opentelemetry-demo-{label}", "-o", "wide"
        ])
        return stdout or stderr or "No pods found"

    async def get_all_pods_status(self) -> str:
        """Get all pods status in the namespace."""
        stdout, stderr = await self.run_async(["get", "pods", "-o", "wide"])
        return stdout or stderr or "No pods found"

    async def get_resource_usage(self, pod: str) -> str:
        """Get CPU/memory usage for a pod."""
        stdout, stderr = await self.run_async(["top", "pod", pod])
        return stdout or stderr or "Metrics not available (is metrics-server installed?)"

    async def describe_pod(self, pod: str) -> str:
        """Describe a pod — events, restarts, conditions."""
        stdout, stderr = await self.run_async(["describe", "pod", pod], timeout=15)
        return stdout or stderr

    async def get_events(self, service: str = None) -> str:
        """Get K8s events, optionally filtered by service name."""
        stdout, stderr = await self.run_async(
            ["get", "events", "--sort-by=.lastTimestamp"], timeout=15
        )
        if service and stdout:
            lines = [l for l in stdout.splitlines()
                     if service.lower() in l.lower() or l.startswith("LAST")]
            return "\n".join(lines) or stdout
        return stdout or stderr

    async def exec_command(self, pod: str, command: str) -> str:
        """Exec a shell command inside a pod."""
        stdout, stderr = await self.run_async(
            ["exec", pod, "--", "sh", "-c", command], timeout=20
        )
        return stdout or stderr or "(no output)"

    async def restart_deployment(self, service: str) -> str:
        """Rollout restart a deployment."""
        label = SERVICES.get(service, {}).get("label", service)
        stdout, stderr = await self.run_async(
            ["rollout", "restart", f"deployment/opentelemetry-demo-{label}service"]
        )
        return stdout or stderr


# ── Shared executor instance ─────────────────────────────────────────────────
_executor: Optional[KubeExecutor] = None


def get_executor() -> KubeExecutor:
    global _executor
    if _executor is None:
        _executor = KubeExecutor(namespace=DEFAULT_NAMESPACE)
    return _executor


# ── Request / Response models ────────────────────────────────────────────────

class ConfigRequest(BaseModel):
    namespace: str = DEFAULT_NAMESPACE
    kubeconfig: Optional[str] = None   # path to kubeconfig, None = use default ~/.kube/config


class CommandRequest(BaseModel):
    service: str           # e.g. "checkout"
    command: str           # errors | logs | metrics | events | status | grep | describe
    pattern: Optional[str] = None    # for grep
    tail: int = 200


class AnalyzeRequest(BaseModel):
    output: str
    context: str = ""
    service: str = ""


# ── Routes ───────────────────────────────────────────────────────────────────

@app.get("/api/services")
async def get_services():
    """List all known services and their metadata."""
    return {
        "services": [
            {"id": k, "label": k.title(), "lang": v["lang"], "port": v["port"]}
            for k, v in SERVICES.items()
        ],
        "namespace": DEFAULT_NAMESPACE,
    }


@app.post("/api/configure")
async def configure(req: ConfigRequest):
    """Update namespace / kubeconfig at runtime."""
    global _executor, DEFAULT_NAMESPACE
    DEFAULT_NAMESPACE = req.namespace
    _executor = KubeExecutor(namespace=req.namespace, kubeconfig=req.kubeconfig)
    return {"status": "configured", "namespace": req.namespace}


@app.get("/api/cluster/status")
async def cluster_status():
    """Get all pods status across the namespace."""
    ex = get_executor()
    output = await ex.get_all_pods_status()
    return {"output": output}


@app.post("/api/command")
async def run_command(req: CommandRequest):
    """Run a diagnostic command on a service."""
    ex = get_executor()
    service = req.service

    if service not in SERVICES:
        raise HTTPException(400, f"Unknown service: {service}. Known: {list(SERVICES.keys())}")

    # Get pods for this service
    pods = await ex.get_pods(service)
    if not pods:
        return {
            "service": service,
            "command": req.command,
            "results": [{
                "pod": "none",
                "output": f"No pods found for service '{service}' in namespace '{ex.namespace}'.\n"
                          f"Check: kubectl get pods -n {ex.namespace} -l opentelemetry.io/name=opentelemetry-demo-{SERVICES[service]['label']}",
                "error": "No pods found",
            }]
        }

    # Run command on all pods in parallel
    async def run_on_pod(pod: str):
        try:
            if req.command == "errors":
                # Get logs and filter for errors
                logs = await ex.get_logs(pod, tail=500)
                error_lines = [
                    l for l in logs.splitlines()
                    if any(kw in l.upper() for kw in ["ERROR", "EXCEPTION", "FATAL", "PANIC", "CRITICAL"])
                ]
                output = "\n".join(error_lines[-100:]) if error_lines else "✅ No errors found in last 500 lines"

            elif req.command == "logs":
                output = await ex.get_logs(pod, tail=req.tail)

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
                output = await ex.get_logs(pod, tail=1000, grep=pattern)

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


@app.post("/api/analyze")
async def analyze(req: AnalyzeRequest):
    """Send log output to local LLM (qwen2.5:14b via Ollama) for analysis."""
    service_info = SERVICES.get(req.service, {})
    lang = service_info.get("lang", "unknown")

    prompt = f"""You are a DevOps/SRE engineer analyzing a Kubernetes microservice.

Service: {req.service or 'unknown'} ({lang})
Context: {req.context or f'Diagnostic output from {req.service} pod'}

Analyze the following output and provide:
1. **Summary**: What is happening in 1-2 sentences.
2. **Error Patterns**: List distinct error patterns (group similar ones). For each: what it means, severity (Low/Medium/High).
3. **Root Cause**: Most likely root cause.
4. **Recommended Action**: What to do next (check another service? restart? config issue?).

Be concise. Use plain English. Format with bullet points.

OUTPUT:
{req.output[:8000]}
"""

    try:
        async with httpx.AsyncClient(timeout=120) as client:
            response = await client.post(
                "http://localhost:11434/api/generate",
                json={
                    "model": "qwen2.5:14b",
                    "prompt": prompt,
                    "stream": False,
                    "options": {"temperature": 0.1, "num_predict": 600}
                }
            )
            if response.status_code == 200:
                data = response.json()
                return {"analysis": data.get("response", "No response from model")}
            else:
                raise HTTPException(500, f"Ollama returned {response.status_code}")
    except httpx.ConnectError:
        raise HTTPException(503, "Ollama not running. Start with: ollama serve")


@app.get("/api/health")
async def health():
    import os
    ex = get_executor()
    stdout, stderr = await ex.run_async(["version", "--client"])
    # Detect if running inside a Kubernetes pod (in-cluster) or locally
    mode = "in-cluster" if os.environ.get("KUBERNETES_SERVICE_HOST") else "local"
    return {
        "status": "ok",
        "kubectl": stdout or stderr,
        "namespace": ex.namespace,
        "mode": mode,
    }


# ── Static files (the HTML UI) ───────────────────────────────────────────────
static_dir = Path(__file__).parent / "static"
app.mount("/", StaticFiles(directory=str(static_dir), html=True), name="static")
