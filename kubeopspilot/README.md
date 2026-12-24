# KubeOpsPilot

OpsPilot for Kubernetes — same diagnostic philosophy as the Jarvis/SSH OpsPilot,
but talks `kubectl` instead of SSH. Built for the devops-rcaagent-demo OTel microservices project.

## Quick Start

```bash
cd /Users/Krishna.Vulchi/Documents/kubeopspilot

# 1. Install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Make sure your cluster context is set
kubectl config current-context    # should point to your EKS cluster or local k8s
kubectl get pods -n otel-demo     # should show your services

# 3. Start
./start.sh
# or: uvicorn server:app --host 127.0.0.1 --port 9091

# 4. Open http://127.0.0.1:9091
```

## Features

| Button | What it does |
|--------|-------------|
| **Errors** | `kubectl logs <pod> --tail=500` filtered for ERROR/EXCEPTION/FATAL |
| **Logs** | `kubectl logs <pod> --tail=200` |
| **Metrics** | `kubectl top pod <pod>` (requires metrics-server) |
| **Events** | `kubectl get events` filtered by service |
| **Status** | `kubectl get pods -l app=<service> -o wide` |
| **Describe** | `kubectl describe pod <pod>` — shows restarts, events, conditions |
| **Grep** | `kubectl logs <pod>` filtered by your pattern |
| **AI Analyze** | Sends output to qwen2.5:14b via Ollama for plain English analysis |
| **Restart** | `kubectl rollout restart deployment/<service>` |
| **All Pods** | `kubectl get pods -o wide` for the whole namespace |

## Namespace

Default namespace: `otel-demo` (matches the OTel demo docker-compose project name).  
Change it in the UI's Namespace input and click Apply, or if your K8s uses `default`:

```
Namespace: default
```

## Compared to Jarvis OpsPilot

| Jarvis OpsPilot | KubeOpsPilot |
|----------------|--------------|
| asyncssh → VM | subprocess → kubectl |
| Fixed node IPs | Dynamic pod names |
| `/home/pg/.../root.log` | `kubectl logs <pod>` |
| `free -m`, `top` | `kubectl top pod` |
| Env → India Gate/Dublin/US | Namespace → otel-demo |
| Jarvis-specific log paths | Generic K8s log streaming |

## AI Analyze

Requires Ollama running locally:
```bash
ollama serve          # in another terminal
ollama pull qwen2.5:14b
```

## Running with EKS

Make sure your kubeconfig points to EKS:
```bash
aws eks update-kubeconfig --region <region> --name <cluster-name>
kubectl config current-context   # should show EKS ARN
```

Then open the UI — it uses your current kubectl context automatically.
