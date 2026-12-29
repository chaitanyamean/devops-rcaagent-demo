#!/usr/bin/env bash
# teardown.sh — Safe EKS infrastructure teardown script
#
# WHAT THIS DOES:
#   1. Deletes all Kubernetes Ingress resources (triggers ALB deletion via finalizers)
#   2. Deletes all LoadBalancer-type Services (triggers Classic ELB / NLB deletion)
#   3. Waits for the AWS Load Balancer Controller finalizer to delete the ALB
#   4. Verifies all ALBs, ELBs, security groups, and ENIs are gone from the VPC
#   5. Runs `terraform destroy` only after a clean bill of health
#
# WHY THIS ORDER MATTERS:
#   The AWS Load Balancer Controller watches Kubernetes Ingress objects. When you
#   create an Ingress with `ingressClassName: alb`, the controller provisions an
#   ALB, target groups, listeners, rules, and security groups in AWS — none of which
#   appear in Terraform state. These resources live *inside* the same VPC that
#   Terraform manages. If you run `terraform destroy` while they still exist,
#   AWS refuses to delete the VPC, subnets, internet gateway, and NAT gateways with
#   a DependencyViolation error because other resources still reference them.
#
# HOW FINALIZERS WORK:
#   The ALB controller adds the finalizer `ingress.k8s.aws/resources` to every
#   Ingress it manages. When you `kubectl delete ingress`, Kubernetes sets the
#   deletion timestamp but does NOT remove the object immediately. Instead it waits
#   for all finalizers to be cleared. The controller sees the deletion timestamp,
#   calls the ELBv2 API to delete the ALB, target groups, listeners, and security
#   groups, then removes the finalizer — only then does Kubernetes delete the object.
#   This script polls the Ingress object until it disappears, confirming the whole
#   AWS cleanup chain completed successfully.
#
# USAGE:
#   cd /path/to/repo
#   chmod +x teardown.sh
#   ./teardown.sh [--dry-run] [--skip-tf-destroy]
#
# PREREQUISITES:
#   - kubectl configured and pointing at the target cluster
#   - aws CLI configured with credentials for ap-south-1
#   - terraform CLI installed and `terraform/` directory initialized
#   - jq installed (brew install jq)
#
# FLAGS:
#   --dry-run         Print what would happen without deleting or destroying anything
#   --skip-tf-destroy Run all pre-checks but skip the final terraform destroy

set -euo pipefail

# ── Colour helpers ────────────────────────────────────────────────────────────
RED='\033[0;31m'; YELLOW='\033[1;33m'; GREEN='\033[0;32m'
CYAN='\033[0;36m'; BOLD='\033[1m'; RESET='\033[0m'

info()    { echo -e "${CYAN}[INFO]${RESET}  $*"; }
ok()      { echo -e "${GREEN}[OK]${RESET}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${RESET}  $*"; }
error()   { echo -e "${RED}[ERROR]${RESET} $*" >&2; }
header()  { echo -e "\n${BOLD}${CYAN}══════════════════════════════════════════${RESET}"; \
            echo -e "${BOLD}${CYAN}  $*${RESET}"; \
            echo -e "${BOLD}${CYAN}══════════════════════════════════════════${RESET}"; }
fatal()   { error "$*"; exit 1; }

# ── Argument parsing ──────────────────────────────────────────────────────────
DRY_RUN=false
SKIP_TF_DESTROY=false

for arg in "$@"; do
  case "$arg" in
    --dry-run)         DRY_RUN=true ;;
    --skip-tf-destroy) SKIP_TF_DESTROY=true ;;
    --help|-h)
      grep -A 100 '^# USAGE' "$0" | grep -B 100 '^# PREREQUISITES' | grep -v '^# PREREQUISITES' | sed 's/^# //'
      exit 0
      ;;
    *) fatal "Unknown argument: $arg. Use --dry-run or --skip-tf-destroy." ;;
  esac
done

# ── Configuration ─────────────────────────────────────────────────────────────
# Match the values in terraform/variables.tf and RUNBOOK.md
AWS_REGION="ap-south-1"
CLUSTER_NAME="my-eks-cluster"
TF_DIR="$(cd "$(dirname "$0")/terraform" && pwd)"

# How long to wait for the ALB controller to delete AWS resources after each
# kubectl delete call before we start polling.
INITIAL_WAIT_SECONDS=15

# Maximum total seconds to wait for all load balancers to disappear from the VPC.
MAX_WAIT_SECONDS=300   # 5 minutes is generous; real cleanup usually takes <60s

POLL_INTERVAL=10       # seconds between each poll attempt

# ── Prerequisite checks ───────────────────────────────────────────────────────
header "Step 0 — Prerequisite Checks"

check_binary() {
  command -v "$1" &>/dev/null || fatal "'$1' not found in PATH. Please install it."
}

check_binary kubectl
check_binary aws
check_binary jq
check_binary terraform

ok "kubectl, aws, jq, terraform all present"

# Verify kubectl can reach the cluster
if ! kubectl cluster-info --request-timeout=10s &>/dev/null; then
  fatal "kubectl cannot reach the cluster. Run: aws eks update-kubeconfig --region $AWS_REGION --name $CLUSTER_NAME"
fi
ok "kubectl cluster connectivity confirmed"

# Confirm we're pointing at the right cluster (shows context name so user can verify)
CURRENT_CONTEXT=$(kubectl config current-context)
info "Active kubectl context: ${BOLD}${CURRENT_CONTEXT}${RESET}"
if [[ "$CURRENT_CONTEXT" != *"$CLUSTER_NAME"* ]]; then
  warn "Context name does not contain '$CLUSTER_NAME'. Make sure you are targeting the right cluster."
  read -rp "Continue anyway? [y/N] " confirm
  [[ "${confirm,,}" == "y" ]] || fatal "Aborted by user."
fi

# Verify AWS credentials and confirm region
if ! aws sts get-caller-identity --region "$AWS_REGION" &>/dev/null; then
  fatal "AWS credentials not configured or expired. Run 'aws configure' or refresh your session."
fi
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text --region "$AWS_REGION")
ok "AWS credentials valid — account: $AWS_ACCOUNT_ID, region: $AWS_REGION"

# Confirm Terraform directory exists
[[ -d "$TF_DIR" ]] || fatal "Terraform directory not found at: $TF_DIR"
ok "Terraform directory found: $TF_DIR"

# Discover the VPC ID managed by Terraform (needed for verification queries later)
info "Resolving VPC ID from Terraform state..."
VPC_ID=$(cd "$TF_DIR" && terraform output -raw vpc_id 2>/dev/null) || true
if [[ -z "$VPC_ID" ]]; then
  # Fallback: discover by tag if terraform output isn't available
  VPC_ID=$(aws ec2 describe-vpcs \
    --region "$AWS_REGION" \
    --filters "Name=tag:kubernetes.io/cluster/${CLUSTER_NAME},Values=shared" \
    --query 'Vpcs[0].VpcId' \
    --output text 2>/dev/null || echo "")
fi

[[ -z "$VPC_ID" || "$VPC_ID" == "None" ]] && fatal \
  "Cannot determine VPC ID. Run 'terraform output vpc_id' in $TF_DIR or check AWS console."

ok "VPC ID resolved: ${BOLD}${VPC_ID}${RESET}"

if [[ "$DRY_RUN" == "true" ]]; then
  warn "DRY-RUN mode: no changes will be made."
fi

# ── Helper: list resources for a final summary ────────────────────────────────

# Returns a list of ALB ARNs that live in our VPC
albs_in_vpc() {
  aws elbv2 describe-load-balancers \
    --region "$AWS_REGION" \
    --query "LoadBalancers[?VpcId=='${VPC_ID}'].[LoadBalancerArn,LoadBalancerName,Type,State.Code]" \
    --output text
}

# Returns a list of Classic ELB names that live in our VPC
elbs_in_vpc() {
  aws elb describe-load-balancers \
    --region "$AWS_REGION" \
    --query "LoadBalancerDescriptions[?VPCId=='${VPC_ID}'].[LoadBalancerName]" \
    --output text
}

# Returns non-default security groups in our VPC (created by ALB controller)
sgs_in_vpc() {
  aws ec2 describe-security-groups \
    --region "$AWS_REGION" \
    --filters "Name=vpc-id,Values=${VPC_ID}" \
    --query "SecurityGroups[?GroupName!='default'].[GroupId,GroupName]" \
    --output text
}

# Returns ENIs in our VPC that are still attached/in-use
enis_in_vpc() {
  aws ec2 describe-network-interfaces \
    --region "$AWS_REGION" \
    --filters "Name=vpc-id,Values=${VPC_ID}" \
    --query "NetworkInterfaces[?Status!='available'].[NetworkInterfaceId,Status,Description]" \
    --output text
}

# ── Step 1 — Delete all Kubernetes Ingress resources ─────────────────────────
header "Step 1 — Delete Kubernetes Ingress Resources"
#
# The Ingress `frontend-proxy` in kubernetes/frontendproxy/ingress.yaml carries
# these annotations:
#   alb.ingress.kubernetes.io/scheme: internet-facing
#   alb.ingress.kubernetes.io/target-type: ip
# and uses `ingressClassName: alb`.
#
# When we delete this Ingress, the AWS Load Balancer Controller (which watches
# Ingress objects cluster-wide) triggers its cleanup handler:
#   1. Calls ELBv2 DeleteLoadBalancer for the ALB
#   2. Calls ELBv2 DeleteTargetGroup for each target group
#   3. Calls EC2 DeleteSecurityGroup for the ALB's managed security group
#   4. Removes the finalizer `ingress.k8s.aws/resources` from the Ingress
#   5. Kubernetes garbage-collects the Ingress object
#
# We delete ALL ingresses cluster-wide (-A) to catch any ingress in any
# namespace (e.g. if the same cluster was reused for other namespaces).

INGRESSES=$(kubectl get ingress --all-namespaces \
  -o jsonpath='{range .items[*]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}' 2>/dev/null || echo "")

if [[ -z "$INGRESSES" ]]; then
  ok "No Ingress resources found — nothing to delete."
else
  info "Found the following Ingress resources:"
  while IFS='/' read -r ns name; do
    echo "    namespace=${ns}  name=${name}"
    # Also print the ALB ARN from status annotation if present (informational)
    ALB_ARN=$(kubectl get ingress "$name" -n "$ns" \
      -o jsonpath='{.metadata.annotations.kubernetes\.io/ingress\.class}' 2>/dev/null || echo "")
    ALB_HOSTNAME=$(kubectl get ingress "$name" -n "$ns" \
      -o jsonpath='{.status.loadBalancer.ingress[0].hostname}' 2>/dev/null || echo "")
    [[ -n "$ALB_HOSTNAME" ]] && echo "    └─ ALB DNS: ${ALB_HOSTNAME}"
  done <<< "$INGRESSES"

  if [[ "$DRY_RUN" == "true" ]]; then
    warn "DRY-RUN: would run: kubectl delete ingress --all --all-namespaces"
  else
    info "Deleting all Ingress resources (this triggers ALB Controller finalizer cleanup)..."
    kubectl delete ingress --all --all-namespaces
    ok "kubectl delete ingress completed. Finalizer cleanup is now running asynchronously in AWS."
  fi
fi

# ── Step 2 — Delete all LoadBalancer-type Services ───────────────────────────
header "Step 2 — Delete Kubernetes LoadBalancer Services"
#
# kubernetes/complete-deploy.yaml contains the frontendproxy Service with
# type: LoadBalancer. The in-tree cloud controller manager provisions a Classic
# ELB (or NLB on newer clusters) for each such service. These must be deleted
# before the VPC, subnets, and security groups can be destroyed.
#
# Note: kubernetes/frontendproxy/svc.yaml uses type: ClusterIP (Ingress-backed),
# so only services actually of type LoadBalancer need deleting here.

LB_SVCS=$(kubectl get svc --all-namespaces \
  -o jsonpath='{range .items[?(@.spec.type=="LoadBalancer")]}{.metadata.namespace}/{.metadata.name}{"\n"}{end}' \
  2>/dev/null || echo "")

if [[ -z "$LB_SVCS" ]]; then
  ok "No LoadBalancer-type Services found — nothing to delete."
else
  info "Found the following LoadBalancer services:"
  while IFS='/' read -r ns name; do
    HOSTNAME=$(kubectl get svc "$name" -n "$ns" \
      -o jsonpath='{.status.loadBalancer.ingress[0].hostname}' 2>/dev/null || echo "")
    echo "    namespace=${ns}  name=${name}  hostname=${HOSTNAME:-<pending>}"
  done <<< "$LB_SVCS"

  if [[ "$DRY_RUN" == "true" ]]; then
    warn "DRY-RUN: would delete each LoadBalancer service listed above."
  else
    info "Deleting LoadBalancer services..."
    while IFS='/' read -r ns name; do
      info "  Deleting svc/${name} in namespace ${ns}..."
      kubectl delete svc "$name" -n "$ns"
    done <<< "$LB_SVCS"
    ok "LoadBalancer service deletion complete."
  fi
fi

# ── Step 3 — Wait for ALB Controller finalizers and AWS resource deletion ─────
header "Step 3 — Wait for ALB and ELB Cleanup"
#
# After `kubectl delete ingress`, the ALB controller runs synchronously in the
# background. The Ingress object itself won't disappear until the finalizer
# `ingress.k8s.aws/resources` is removed — which only happens after the ALB,
# target groups, and security groups are all deleted in AWS.
#
# We first poll the Kubernetes API to confirm the Ingress objects are gone
# (proving the finalizer ran to completion), then we independently verify
# in the AWS API that no load balancers remain in the VPC.

if [[ "$DRY_RUN" != "true" ]]; then
  # 3a. Poll Ingress objects until they all disappear (finalizer completion signal)
  info "Polling for Ingress objects to disappear (finalizer completion)..."
  ELAPSED=0
  while true; do
    REMAINING=$(kubectl get ingress --all-namespaces --no-headers 2>/dev/null | wc -l | tr -d ' ')
    if [[ "$REMAINING" -eq 0 ]]; then
      ok "All Ingress objects deleted — ALB Controller finalizer completed."
      break
    fi
    if [[ "$ELAPSED" -ge "$MAX_WAIT_SECONDS" ]]; then
      warn "Timed out waiting for Ingress finalizers after ${MAX_WAIT_SECONDS}s."
      warn "Remaining Ingress objects:"
      kubectl get ingress --all-namespaces
      warn "The ALB Controller may be unhealthy. Check its logs:"
      warn "  kubectl logs -n kube-system -l app.kubernetes.io/name=aws-load-balancer-controller --tail=50"
      warn "Continuing anyway — verification step will catch lingering AWS resources."
      break
    fi
    info "  ${REMAINING} Ingress object(s) still present (finalizer running)... ${ELAPSED}s elapsed"
    sleep "$POLL_INTERVAL"
    (( ELAPSED += POLL_INTERVAL ))
  done

  # 3b. Give ELB (classic) deletions a moment to propagate — they're not finalizer-gated
  if [[ -n "$LB_SVCS" ]]; then
    info "Waiting ${INITIAL_WAIT_SECONDS}s for Classic ELB deletions to propagate..."
    sleep "$INITIAL_WAIT_SECONDS"
  fi
fi

# ── Step 4 — Verify all AWS load balancers are gone ──────────────────────────
header "Step 4 — Verify AWS Resource Cleanup"

VERIFICATION_FAILED=false

# 4a. ALBs (ELBv2 / Application and Network Load Balancers)
info "Checking for ALBs / NLBs in VPC ${VPC_ID}..."
ALB_LIST=$(albs_in_vpc)
if [[ -z "$ALB_LIST" ]]; then
  ok "No ALBs/NLBs found in VPC — clear."
else
  error "ALBs/NLBs still present in VPC:"
  echo "$ALB_LIST" | while IFS=$'\t' read -r arn name type state; do
    echo "  ARN:   $arn"
    echo "  Name:  $name  Type: $type  State: $state"
  done
  VERIFICATION_FAILED=true
fi

# 4b. Classic ELBs
info "Checking for Classic ELBs in VPC ${VPC_ID}..."
ELB_LIST=$(elbs_in_vpc)
if [[ -z "$ELB_LIST" ]]; then
  ok "No Classic ELBs found in VPC — clear."
else
  error "Classic ELBs still present in VPC:"
  echo "$ELB_LIST"
  VERIFICATION_FAILED=true
fi

# 4c. Non-default Security Groups (created by the ALB controller for each ALB)
#     The ALB controller creates 2 security groups per ALB:
#       - one named like `k8s-<namespace>-<ingressname>-<hash>` on the ALB itself
#       - one named like `k8s-traffic-<clusterName>-<hash>` on the backend nodes
#     If these linger, `terraform destroy` will fail because VPC deletion requires
#     all SGs to be deleted first.
info "Checking for non-default security groups in VPC ${VPC_ID}..."
SG_LIST=$(sgs_in_vpc)
if [[ -z "$SG_LIST" ]]; then
  ok "No non-default security groups found — clear."
else
  warn "Non-default security groups still present in VPC (may be EKS-managed or ALB residue):"
  echo "$SG_LIST"
  # This is a warning, not a hard failure — EKS itself creates security groups that
  # the EKS terraform resource will clean up. We only fail if names look ALB-related.
  ALB_SG=$(echo "$SG_LIST" | grep -E "k8s-|elb-|eks-.*alb" || echo "")
  if [[ -n "$ALB_SG" ]]; then
    error "ALB-related security groups detected:"
    echo "$ALB_SG"
    VERIFICATION_FAILED=true
  else
    warn "Security groups above look EKS-managed (normal). Terraform will handle them."
  fi
fi

# 4d. ENIs in non-available state (attached to ALBs / ELBs)
info "Checking for in-use ENIs in VPC ${VPC_ID}..."
ENI_LIST=$(enis_in_vpc)
if [[ -z "$ENI_LIST" ]]; then
  ok "No in-use ENIs found — clear."
else
  warn "Some ENIs are still in-use. If these belong to EKS nodes, they will be cleaned up"
  warn "when the node group is deleted during terraform destroy. If they belong to ALBs/ELBs"
  warn "you should investigate before proceeding."
  echo "$ENI_LIST" | head -20
  # Non-fatal: EKS nodes naturally have in-use ENIs at this point.
fi

# 4e. EIPs that might be orphaned (NAT gateway EIPs are managed by Terraform;
#     any others could be from ALBs or manual allocation)
info "Checking for Elastic IPs..."
EIP_LIST=$(aws ec2 describe-addresses \
  --region "$AWS_REGION" \
  --filters "Name=domain,Values=vpc" \
  --query 'Addresses[*].[PublicIp,AllocationId,AssociationId]' \
  --output text 2>/dev/null || echo "")
if [[ -z "$EIP_LIST" ]]; then
  ok "No EIPs found — clear."
else
  info "EIPs present (NAT gateway EIPs are Terraform-managed and expected at this point):"
  echo "$EIP_LIST"
fi

# ── Decide whether to proceed ─────────────────────────────────────────────────
if [[ "$VERIFICATION_FAILED" == "true" ]]; then
  echo ""
  error "Verification failed — AWS resources still exist that will block terraform destroy."
  echo ""
  echo -e "${YELLOW}Manual cleanup options:${RESET}"
  echo ""
  echo "  # List and delete remaining ALBs"
  echo "  aws elbv2 describe-load-balancers \\"
  echo "    --region $AWS_REGION \\"
  echo "    --query \"LoadBalancers[?VpcId=='${VPC_ID}'].[LoadBalancerArn,LoadBalancerName]\" \\"
  echo "    --output table"
  echo "  aws elbv2 delete-load-balancer --region $AWS_REGION --load-balancer-arn <arn>"
  echo ""
  echo "  # Delete ALB Controller security groups"
  echo "  aws ec2 delete-security-group --region $AWS_REGION --group-id <sg-id>"
  echo ""
  echo "  # Check ALB Controller logs for errors"
  echo "  kubectl logs -n kube-system -l app.kubernetes.io/name=aws-load-balancer-controller --tail=100"
  echo ""
  echo -e "${YELLOW}After manual cleanup, re-run this script with --skip-tf-destroy to re-verify,"
  echo -e "then run 'terraform destroy' manually.${RESET}"
  exit 1
fi

ok "All verification checks passed — safe to proceed with terraform destroy."

# ── Step 5 — terraform destroy ───────────────────────────────────────────────
header "Step 5 — Terraform Destroy"

if [[ "$SKIP_TF_DESTROY" == "true" ]]; then
  warn "--skip-tf-destroy flag set. Skipping terraform destroy."
  warn "To complete teardown, run: cd $TF_DIR && terraform destroy"
  exit 0
fi

if [[ "$DRY_RUN" == "true" ]]; then
  warn "DRY-RUN: would run: cd $TF_DIR && terraform destroy"
  warn "Infrastructure that would be destroyed:"
  (cd "$TF_DIR" && terraform plan -destroy -no-color 2>/dev/null | grep -E '^\s*(#|-)' | head -40) || true
  exit 0
fi

info "Starting terraform destroy in $TF_DIR ..."
info "This will destroy: EKS cluster, node groups, IAM roles, VPC, subnets, NAT gateways, EIPs, IGW."
echo ""
echo -e "${RED}${BOLD}WARNING: This is irreversible. All infrastructure will be deleted.${RESET}"
read -rp "Type 'yes' to confirm terraform destroy: " tf_confirm
if [[ "$tf_confirm" != "yes" ]]; then
  warn "Aborted. Infrastructure was NOT destroyed."
  exit 0
fi

echo ""
info "Running terraform destroy..."
if (cd "$TF_DIR" && terraform destroy -auto-approve); then
  echo ""
  ok "terraform destroy completed successfully."
  ok "All infrastructure has been torn down."
else
  TF_EXIT=$?
  echo ""
  error "terraform destroy exited with code $TF_EXIT."
  error "Check the output above for DependencyViolation or other AWS API errors."
  echo ""
  echo -e "${YELLOW}Common causes and fixes:${RESET}"
  echo ""
  echo "  DependencyViolation on VPC/Subnet/IGW:"
  echo "    → A load balancer, ENI, or security group is still attached to the VPC."
  echo "    → Re-run this script with --skip-tf-destroy to verify which resource remains,"
  echo "      delete it manually, then retry terraform destroy."
  echo ""
  echo "  ResourceInUseException on EKS node group:"
  echo "    → Wait 2-3 minutes and retry. EKS takes time to drain nodes."
  echo ""
  echo "  Orphaned security group rules blocking SG deletion:"
  echo "    → Run the diagnostic in RUNBOOK.md → 'Manual cleanup' section."
  exit $TF_EXIT
fi
