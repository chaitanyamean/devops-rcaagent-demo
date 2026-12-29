# EKS Deployment Runbook

Quick reference for spinning the OpenTelemetry Astronomy Shop up and down on AWS EKS.

---

## Cluster Details

| Property | Value |
|---|---|
| Cluster name | `my-eks-cluster` |
| Region | `ap-south-1` |
| Node group | `general` |
| Instance type | `t3.small` |
| Node count | 4 |
| Node role | `arn:aws:iam::527197124832:role/my-eks-cluster-node-role` |
| Subnets | `subnet-04600052348152f30`, `subnet-08f5dff43a6d61e9c`, `subnet-041aaa0719744be56` |
| vCPU quota | 8 (Free Tier account limit) |

---

## End of Class — Destroy

> ⚠️ **Do NOT run `terraform destroy` directly.** The AWS Load Balancer Controller and ELB controller create AWS resources (ALBs, Classic ELBs, Security Groups, EIPs) outside Terraform's state. If these are not cleaned up first, `terraform destroy` will fail with `DependencyViolation` errors on the VPC, subnets, and IGW.

### Automated teardown (recommended)

Use the `teardown.sh` script at the repo root. It handles all steps automatically:

```bash
# Full automated teardown (prompts for confirmation before terraform destroy)
./teardown.sh

# Dry-run: see what would happen without making any changes
./teardown.sh --dry-run

# Run pre-checks and verification only, skip the terraform destroy step
./teardown.sh --skip-tf-destroy
```

The script: deletes all Ingress resources → waits for ALB Controller finalizers → verifies no AWS load balancers remain → runs `terraform destroy` only after a clean bill of health.

### Manual teardown (reference)

### Manual teardown (reference)

### Step 1 — Delete Kubernetes Ingress and LoadBalancer services

```bash
# Delete all ingresses (removes ALBs created by ALB controller)
kubectl delete ingress --all -A

# Find and delete LoadBalancer services (removes Classic ELBs)
kubectl get svc -A | grep LoadBalancer
kubectl delete svc <name> -n <namespace>
```

### Step 2 — Wait for AWS to release resources (~60 seconds)

```bash
# Confirm no load balancers remain in the VPC
aws elbv2 describe-load-balancers \
  --query 'LoadBalancers[*].[LoadBalancerArn,VpcId,State.Code]' \
  --output table

aws elb describe-load-balancers \
  --query 'LoadBalancerDescriptions[*].[LoadBalancerName,VPCId]' \
  --output table
```

Both should return empty tables before proceeding.

### Step 3 — Destroy infrastructure

```bash
terraform destroy
```

---

### Manual cleanup (if `terraform destroy` still fails)

Run this diagnostic to find whatever is still blocking:

```bash
# EIPs
aws ec2 describe-addresses \
  --filters "Name=domain,Values=vpc" \
  --query 'Addresses[?AssociationId!=`null`].[PublicIp,AllocationId,AssociationId]' \
  --output table

# ALBs in VPC
aws elbv2 describe-load-balancers \
  --query 'LoadBalancers[?VpcId==`<VPC_ID>`].[LoadBalancerArn,Type,State.Code]' \
  --output table

# Classic ELBs in VPC
aws elb describe-load-balancers \
  --query 'LoadBalancerDescriptions[?VPCId==`<VPC_ID>`].[LoadBalancerName]' \
  --output table

# Security groups left by k8s controllers
aws ec2 describe-security-groups \
  --filters "Name=vpc-id,Values=<VPC_ID>" \
  --query 'SecurityGroups[?GroupName!=`default`].[GroupId,GroupName]' \
  --output table

# ENIs still attached
aws ec2 describe-network-interfaces \
  --filters "Name=vpc-id,Values=<VPC_ID>" \
  --query 'NetworkInterfaces[*].[NetworkInterfaceId,Status,Description]' \
  --output table
```

Then delete whatever shows up:

```bash
# Delete EIPs
aws ec2 disassociate-address --association-id <eipassoc-xxx>
aws ec2 release-address --allocation-id <eipalloc-xxx>

# Delete ALB
aws elbv2 delete-load-balancer --load-balancer-arn <arn>

# Delete Classic ELB
aws elb delete-load-balancer --load-balancer-name <name>

# Delete security groups
aws ec2 delete-security-group --group-id <sg-xxx>
```

Then retry `terraform destroy`.

---

## Start of Class — Bring It Back Up

### Step 1 — Recreate infrastructure

```bash
terraform apply
```

Wait ~10-15 minutes for the EKS cluster and node group to be ready.

---

### Step 2 — Update kubeconfig

```bash
aws eks update-kubeconfig --region ap-south-1 --name my-eks-cluster
```

---

### Step 3 — Verify nodes are Ready

```bash
kubectl get nodes
```

Wait until all nodes show `Ready` before proceeding.

---

### Step 4 — Create the service account

```bash
kubectl apply -f kubernetes/serviceaccount.yaml
```

---

### Step 5 — Deploy all services

```bash
kubectl apply -f kubernetes/
```

---

### Step 6 — Wait for pods to come up

```bash
kubectl get pods -w
```

Wait until all pods show `Running`. This takes 3-5 minutes for image pulls on fresh nodes.

Expected: 19 pods all `1/1 Running` (flagd shows `2/2`).

---

### Step 7 — Get the app URL

```bash
kubectl get svc opentelemetry-demo-frontendproxy
```

Copy the `EXTERNAL-IP` value and open in your browser:

```
http://<EXTERNAL-IP>:8080
```

> ⚠️ The LoadBalancer DNS changes every time you recreate the cluster. Always get it fresh with the command above.

---

## Observability URLs

Once the app is running, all observability tools are accessible via the same LoadBalancer:

| Tool | URL |
|---|---|
| Astronomy Shop UI | `http://<EXTERNAL-IP>:8080` |
| Grafana dashboards | `http://<EXTERNAL-IP>:8080/grafana` |
| Jaeger traces | `http://<EXTERNAL-IP>:8080/jaeger` |
| Load generator UI | `http://<EXTERNAL-IP>:8080/loadgen` |
| Feature flags | `http://<EXTERNAL-IP>:8080/feature` |

---

## Troubleshooting

### Pods stuck in Pending

```bash
kubectl describe pod <pod-name> | grep -A5 "Events:"
```

Common causes:
- `Insufficient memory` or `Too many pods` → node group needs more/larger nodes
- `no such host` on kubectl → run Step 2 (update kubeconfig)

### Check node resource limits

```bash
kubectl get nodes -o custom-columns="NAME:.metadata.name,MAX-PODS:.status.allocatable.pods,MEMORY:.status.allocatable.memory"
```

### Check node group status

```bash
aws eks describe-nodegroup \
  --cluster-name my-eks-cluster \
  --nodegroup-name general \
  --region ap-south-1 \
  --query "nodegroup.{status:status,health:health}"
```

### Delete duplicate pods (from failed rollouts)

```bash
kubectl delete pods --all
```

Deployments will recreate exactly one pod each.

### Recreate node group manually (if Terraform doesn't manage it)

```bash
# Delete existing
aws eks delete-nodegroup \
  --cluster-name my-eks-cluster \
  --nodegroup-name general \
  --region ap-south-1

# Wait until ResourceNotFoundException, then create
aws eks create-nodegroup \
  --cluster-name my-eks-cluster \
  --nodegroup-name general \
  --scaling-config minSize=2,maxSize=4,desiredSize=4 \
  --instance-types t3.small \
  --node-role arn:aws:iam::527197124832:role/my-eks-cluster-node-role \
  --subnets subnet-04600052348152f30 subnet-08f5dff43a6d61e9c subnet-041aaa0719744be56 \
  --region ap-south-1
```

> ⚠️ **Free Tier restriction**: Only `t3.small`, `t3.micro`, `t3.nano`, `t4g.micro`, `t4g.small` are eligible. `t3.medium` and above will fail with `InvalidParameterCombination`.

---

## Notes

- `kubernetes/frontendproxy/svc.yaml` is set to `type: LoadBalancer` — no manual `kubectl patch` needed
- `kubernetes/complete-deploy.yaml` also has `type: LoadBalancer` for the frontendproxy service
- The CI/CD pipeline (`.github/workflows/ci.yaml`) only targets the `product-catalog` service
