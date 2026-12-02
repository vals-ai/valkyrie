#!/usr/bin/env bash
set -euo pipefail
command=${1:?Pass up, publish, publish-sandbox-images, deploy-sandbox, deploy, health, isolation-probe, tracker-tunnel, stop, start, delete or audit}
if [ -n "${SETTINGS:-}" ]; then
    set -a
    source "$SETTINGS"
    set +a
fi
: "${DEPLOYMENT:?Set DEPLOYMENT}"
[[ $DEPLOYMENT =~ ^[a-z][a-z0-9-]*$ ]] || { echo "DEPLOYMENT must be lowercase letters, digits and hyphens" >&2; exit 2; }
: "${AWS_REGION:?Set AWS_REGION}"
export AWS_DEFAULT_REGION=$AWS_REGION
directory=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$directory/../.." && pwd)
output=${OUTPUT:-$HOME/valkyrie-scale/$DEPLOYMENT}
assets=$DEPLOYMENT-assets
network=$DEPLOYMENT-network
sandbox=$DEPLOYMENT-sandbox
control=$DEPLOYMENT-control
tags=(valkyrie:deployment="$DEPLOYMENT")

stack_output() {
    aws cloudformation describe-stacks --stack-name "$1" --query "Stacks[0].Outputs[?OutputKey=='$2'].OutputValue" --output text
}

ownership() {
    : "${OWNER:?Set OWNER}"
    : "${EXPIRES_ON:?Set EXPIRES_ON as YYYY-MM-DD}"
    tags+=(valkyrie:owner="$OWNER" valkyrie:expires-on="$EXPIRES_ON")
}

internet_access() {
    [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ] && echo none || echo nat
}

storage_prefix_list() {
    aws ec2 describe-managed-prefix-lists --filters "Name=prefix-list-name,Values=com.amazonaws.$AWS_REGION.s3" \
        --query 'PrefixLists[0].PrefixListId' --output text
}

network_parameters() {
    [ -z "${VPC_CIDR:-}" ] || printf '%s\n' "VpcCidr=$VPC_CIDR"
    [ -z "${TRANSIT_GATEWAY_ID:-}" ] || : "${CUSTOMER_GATEWAY_CIDR:?Set CUSTOMER_GATEWAY_CIDR}"
    printf '%s\n' "OidcCidr=${OIDC_CIDR:-}" "TransitGatewayId=${TRANSIT_GATEWAY_ID:-}" "CustomerGatewayCidr=${CUSTOMER_GATEWAY_CIDR:-}"
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ]; then
        printf '%s\n' "GatewayPort=${GATEWAY_PORT:-8080}" "StoragePrefixListId=$(storage_prefix_list)"
    fi
}

ceiling_cidrs() {
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ]; then
        stack_output "$network" GatewayCidrs
    else
        stack_output "$network" ProxyCidrs
    fi
}

egress_parameters() {
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ]; then
        : "${GATEWAY_ADAPTER_SECRET_ARN:?Set GATEWAY_ADAPTER_SECRET_ARN}"
        : "${CUSTOMER_GATEWAY_URL:?Set CUSTOMER_GATEWAY_URL}"
        : "${CUSTOMER_GATEWAY_CIDR:?Set CUSTOMER_GATEWAY_CIDR}"
        : "${GATEWAY_MODELS:?Set GATEWAY_MODELS}"
        printf '%s\n' ModelEgress=gateway "GatewayAddresses=$(stack_output "$network" GatewayAddresses)" \
            "GatewayPort=${GATEWAY_PORT:-8080}" "GatewayAdapterSecretArn=$GATEWAY_ADAPTER_SECRET_ARN" \
            "CustomerGatewayUrl=$CUSTOMER_GATEWAY_URL" "CustomerGatewayCidr=$CUSTOMER_GATEWAY_CIDR" \
            "CustomerGatewayPort=${CUSTOMER_GATEWAY_PORT:-443}" "GatewayModels=$GATEWAY_MODELS" \
            "EndpointSecurityGroupId=$(stack_output "$network" EndpointSecurityGroupId)" \
            "StoragePrefixListId=$(storage_prefix_list)"
    else
        : "${EGRESS_PROXY_CA_SECRET_ARN:?Set EGRESS_PROXY_CA_SECRET_ARN}"
        printf '%s\n' ModelEgress=proxy "ProxyAddresses=$(stack_output "$network" ProxyAddresses)" \
            "ProxyCidrs=$(stack_output "$network" ProxyCidrs)" "EgressProxyCaSecretArn=$EGRESS_PROXY_CA_SECRET_ARN"
    fi
}

egress_service() {
    [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ] && echo gateway-adapter || echo egress-proxy
}

validate_egress_ceiling() {
    case ${SANDBOX_EGRESS_CEILING:-proxy-only} in
        proxy-only|gateway-only) ;;
        https) echo "SANDBOX_EGRESS_CEILING=https is unsafe for ecs_nitro: the provider applies all-protocol CIDR rules, not TCP-443-only rules. Use proxy-only." >&2; return 1 ;;
        *) echo "SANDBOX_EGRESS_CEILING must be proxy-only or gateway-only" >&2; return 1 ;;
    esac
}

load_image_archive() {
    local values archive source
    values=$(python3 - "${IMAGE_ARCHIVES:?Set IMAGE_ARCHIVES}" "$1" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

directory = Path(sys.argv[1]).resolve()
manifest = json.loads((directory / "images-archives.json").read_text())
name = sys.argv[2]
if name not in manifest:
    sys.exit(f"Missing {name} image archive in images-archives.json")
record = manifest[name]
archive = directory / record["archive"]
if archive.resolve().parent != directory:
    raise ValueError("Image archive must be in IMAGE_ARCHIVES")
digest = hashlib.sha256()
with archive.open("rb") as source:
    for chunk in iter(lambda: source.read(1024 * 1024), b""):
        digest.update(chunk)
if digest.hexdigest() != record["archive_sha256"]:
    raise ValueError("Image archive checksum does not match the release manifest")
print(str(archive) + "\t" + record["export_tag"])
PY
    ) || return
    IFS=$'\t' read -r archive source <<< "$values"
    docker load --input "$archive"
    docker tag "$source" "$2"
}

published_digest() {
    local digest expected
    digest=$(aws ecr describe-images --repository-name "${2#*/}" --image-ids "imageTag=$3" --query 'imageDetails[0].imageDigest' --output text) || return
    if [ -n "${IMAGE_ARCHIVES:-}" ]; then
        expected=$(python3 - "$IMAGE_ARCHIVES/images-archives.json" "$1" <<'PY'
import json
import sys

print(json.load(open(sys.argv[1]))[sys.argv[2]]["reference"].split("@", 1)[1])
PY
        ) || return
        [ "$digest" = "$expected" ] || { echo "Imported $1 image digest differs from the tested release" >&2; return 1; }
    fi
    printf '%s\n' "$digest"
}

publish() {
    validate_egress_ceiling
    ownership
    : "${RELEASE:?Set RELEASE to a unique immutable tag}"
    mkdir -p "$output"
    aws cloudformation deploy --stack-name "$assets" --template-file "$directory/assets.yaml" --no-fail-on-empty-changeset --tags "${tags[@]}"
    local images=(
        "tracker TrackerRepository TrackerImage"
        "projects ProjectsRepository ProjectsImage"
        "egress-proxy EgressProxyRepository EgressProxyImage"
    )
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ]; then
        images+=("gateway-adapter GatewayAdapterRepository GatewayAdapterImage")
    fi
    local entry name repository_output parameter image bucket digest key pending
    local pins=()
    for entry in "${images[@]}"; do
        read -r name repository_output parameter <<< "$entry"
        image=$(stack_output "$assets" "$repository_output")
        if [ "$name" = tracker ]; then
            aws ecr get-login-password | docker login --username AWS --password-stdin "${image%%/*}"
        fi
        if [ -n "${IMAGE_ARCHIVES:-}" ]; then
            load_image_archive "$name" "$image:$RELEASE"
        else
            case $name in
                tracker)
                    docker build --target server --platform linux/amd64 -t "$image:$RELEASE-base" -f "$repository/services/tracker/Dockerfile" "$repository"
                    docker build --platform linux/amd64 --build-arg "TRACKER_IMAGE=$image:$RELEASE-base" -t "$image:$RELEASE" -f "$repository/internal/valkyrie-sandboxes/docker/tracker.Dockerfile" "$repository/internal/valkyrie-sandboxes"
                    ;;
                projects) docker build --platform linux/amd64 -t "$image:$RELEASE" "$repository/services/projects" ;;
                egress-proxy) docker build --platform linux/amd64 -t "$image:$RELEASE" "$repository/services/egress_proxy" ;;
                gateway-adapter) docker build --platform linux/amd64 -t "$image:$RELEASE" "$repository/services/responses_gateway" ;;
            esac
        fi
        pins+=("$name $image $parameter")
    done
    for entry in "${pins[@]}"; do
        read -r name image parameter <<< "$entry"
        docker push "$image:$RELEASE"
    done
    tar -czf "$output/configure.tgz" -C "$directory" scale_configure.py
    digest=$(sha256sum "$output/configure.tgz" | cut -d ' ' -f 1)
    bucket=$(stack_output "$assets" ArtifactBucket)
    key="scale/$digest.tgz"
    aws s3 cp "$output/configure.tgz" "s3://$bucket/$key"
    pending=$(mktemp "$output/.images.parameters.XXXXXX")
    {
        printf 'ArtifactBucket=%s\nArtifactKey=%s\nArtifactSha256=%s\n' "$bucket" "$key" "$digest"
        printf 'RegistryRepositoryPrefix=%s\n' "$(stack_output "$assets" RegistryRepositoryPrefix)"
        for entry in "${pins[@]}"; do
            read -r name image parameter <<< "$entry"
            digest=$(published_digest "$name" "$image" "$RELEASE")
            printf '%s=%s@%s\n' "$parameter" "$image" "$digest"
        done
    } > "$pending"
    mv "$pending" "$output/images.parameters"
    printf '%s\n' "$RELEASE" > "$output/images.release"
    printf 'Pinned parameters: %s/images.parameters\n' "$output"
}

publish_sandbox_images() {
    : "${RELEASE:?Set RELEASE to a unique immutable tag}"
    : "${IMAGE_ARCHIVES:?Set IMAGE_ARCHIVES to the release archive directory}"
    local repository name digest pending
    repository=$(stack_output "$sandbox" SandboxImageRepositoryUri)
    aws ecr get-login-password | docker login --username AWS --password-stdin "${repository%%/*}"
    mkdir -p "$output"
    pending=$(mktemp "$output/.sandbox-images.parameters.XXXXXX")
    for name in sandbox-agent workload-base; do
        load_image_archive "$name" "$repository:$RELEASE-$name" >&2
        docker push "$repository:$RELEASE-$name" >&2
        digest=$(published_digest "$name" "$repository" "$RELEASE-$name")
        case $name in
            sandbox-agent) printf 'AGENT_IMAGE=%s@%s\n' "$repository" "$digest" ;;
            workload-base) printf 'BASE_IMAGE=%s@%s\n' "$repository" "$digest" ;;
        esac
    done > "$pending"
    mv "$pending" "$output/sandbox-images.parameters"
    printf '%s\n' "$RELEASE" > "$output/sandbox-images.release"
    printf 'Pinned sandbox images: %s/sandbox-images.parameters\n' "$output"
}

deploy_sandbox() {
    validate_egress_ceiling
    ownership
    local common=(Deployment="$DEPLOYMENT" Owner="$OWNER" ExpiresOn="$EXPIRES_ON")
    local network_settings
    mapfile -t network_settings < <(network_parameters)
    aws cloudformation deploy --stack-name "$network" --template-file "$directory/scale-network.yaml" --no-fail-on-empty-changeset \
        --parameter-overrides "${common[@]}" InternetAccess="$(internet_access)" "${network_settings[@]}" --tags "${tags[@]}"
    local vpc sandbox_subnets control_group endpoint_group proxy_cidrs
    vpc=$(stack_output "$network" VpcId)
    sandbox_subnets=$(stack_output "$network" SandboxSubnetIds)
    control_group=$(stack_output "$network" ControlSecurityGroupId)
    endpoint_group=$(stack_output "$network" EndpointSecurityGroupId)
    proxy_cidrs=$(stack_output "$network" ProxyCidrs)
    aws cloudformation deploy --stack-name "$sandbox" --template-file "$directory/sandbox.yaml" --no-fail-on-empty-changeset --capabilities CAPABILITY_NAMED_IAM \
        --parameter-overrides "${common[@]}" VpcId="$vpc" SandboxSubnetIds="$sandbox_subnets" ProxyCidrs="$proxy_cidrs" \
        GatewayCidrs="$(stack_output "$network" GatewayCidrs)" GatewayPort="${GATEWAY_PORT:-8080}" \
        EndpointSecurityGroupId="$endpoint_group" ControlSecurityGroupId="$control_group" SandboxAgentPort=7070 \
        MaxSandboxTasks="${MAX_SANDBOX_TASKS:-40}" \
        MaxInstanceVCpu="${MAX_INSTANCE_VCPU:-32}" ScaleInAfterSeconds="${SCALE_IN_AFTER_SECONDS:-300}" \
        SandboxEgressCeiling="${SANDBOX_EGRESS_CEILING:-proxy-only}" --tags "${tags[@]}"
    isolation_probe
}

sandbox_provider_config() {
    python3 - "$AWS_REGION" "$DEPLOYMENT" "${AGENT_IMAGE:?Set AGENT_IMAGE}" "${MAX_SANDBOX_TASKS:-40}" \
        "${SANDBOX_EGRESS_CEILING:-proxy-only}" "$(stack_output "$network" VpcId)" \
        "$(stack_output "$network" ControlSecurityGroupId)" "$(ceiling_cidrs)" \
        "$(stack_output "$sandbox" SandboxClusterArn)" "$(stack_output "$sandbox" SandboxCapacityProviderName)" \
        "$(stack_output "$sandbox" SandboxSubnetIds)" "$(stack_output "$sandbox" SandboxExecutionRoleArn)" \
        "$(stack_output "$sandbox" SandboxLogGroupName)" "$(stack_output "$sandbox" SandboxTaskFamilyPrefix)" <<'PY'
import json
import re
import sys

region, deployment, image, maximum, ceiling, vpc, control_group, ceiling_cidrs, cluster, capacity, subnets, execution, logs, family = sys.argv[1:]
if not re.fullmatch(r"[^\s]+@sha256:[0-9a-f]{64}", image):
    raise ValueError("AGENT_IMAGE must be digest-pinned with @sha256:<64 lowercase hex characters>")
if ceiling not in {"proxy-only", "gateway-only", "https"}:
    raise ValueError("SANDBOX_EGRESS_CEILING must be proxy-only or gateway-only")
if ceiling == "https":
    raise ValueError("SANDBOX_EGRESS_CEILING=https is unsafe for ecs_nitro: the provider applies all-protocol CIDR rules, not TCP-443-only rules. Use proxy-only.")
provider = {
    "type": "ecs_nitro",
    "region": region,
    "cluster": cluster,
    "capacity_provider": capacity,
    "vpc_id": vpc,
    "subnet_ids": subnets.split(","),
    "control_security_group_id": control_group,
    "execution_role_arn": execution,
    "agent_image": image,
    "agent_port": 7070,
    "egress_ceiling_cidrs": ceiling_cidrs.split(","),
    "max_sandboxes": int(maximum),
    "log_group": logs,
    "task_family_prefix": family,
    "resource_tags": {"valkyrie:deployment": deployment},
}
encoded = json.dumps(provider, separators=(",", ":"))
if len(encoded.encode()) > 4096:
    raise ValueError("SandboxProviderConfig exceeds the CloudFormation parameter limit of 4096 bytes")
print(encoded)
PY
}

deploy() {
    validate_egress_ceiling
    [ -n "${sandbox_ready:-}" ] || deploy_sandbox
    : "${CONFIGURATION_SECRET_ARN:?Set CONFIGURATION_SECRET_ARN}"
    local common=(Deployment="$DEPLOYMENT" Owner="$OWNER" ExpiresOn="$EXPIRES_ON")
    local images=() provider=() egress=() provider_config
    mapfile -t egress < <(egress_parameters)
    [ "${#egress[@]}" -gt 1 ] || return 1
    mapfile -t images < "$output/images.parameters"
    provider_config=$(sandbox_provider_config)
    for name in SandboxClusterArn SandboxExecutionRoleArn SandboxTaskRoleArn SandboxLogGroupName SandboxImageRepositoryArn SandboxTaskFamilyPrefix; do
        provider+=("$name=$(stack_output "$sandbox" "$name")")
    done
    aws cloudformation deploy --stack-name "$control" --template-file "$directory/control.yaml" --no-fail-on-empty-changeset --capabilities CAPABILITY_IAM \
        --parameter-overrides "${common[@]}" "${images[@]}" "${provider[@]}" \
        VpcId="$(stack_output "$network" VpcId)" VpcCidr="$(stack_output "$network" VpcCidr)" \
        ControlSubnetIds="$(stack_output "$network" ControlSubnetIds)" \
        ControlSecurityGroupId="$(stack_output "$network" ControlSecurityGroupId)" \
        "${egress[@]}" ConfigurationSecretArn="$CONFIGURATION_SECRET_ARN" \
        SandboxProviderConfig="$provider_config" \
        DesiredCount="${DESIRED_COUNT:-1}" OperatorHostEnabled="${OPERATOR_HOST:-false}" --tags "${tags[@]}"
    [ "${DESIRED_COUNT:-1}" = 0 ] || health
}

health() {
    local cluster
    cluster=$(stack_output "$control" ControlClusterName)
    aws ecs wait services-stable --cluster "$cluster" --services control "$(egress_service)"
    aws ecs describe-services --cluster "$cluster" --services control "$(egress_service)" \
        --query 'services[].{service:serviceName,desired:desiredCount,running:runningCount,rollout:deployments[0].rolloutState}' --output table
    local task
    task=$(aws ecs list-tasks --cluster "$cluster" --service-name control --query 'taskArns[0]' --output text)
    aws ecs describe-tasks --cluster "$cluster" --tasks "$task" --query 'tasks[0].containers[].{name:name,status:lastStatus,health:healthStatus,exit:exitCode}' --output table
    local result sentinel=VALKYRIE_SCALE_HTTP_HEALTH_OK
    if ! result=$(python3 -c 'import os, pty, sys; sys.exit(os.waitstatus_to_exitcode(pty.spawn(sys.argv[1:], stdin_read=lambda _: b"")))' \
        aws ecs execute-command --cluster "$cluster" --task "$task" --container tracker --interactive \
        --command "sh -c 'curl -fsS --max-time 15 http://127.0.0.1:8000/health && printf \"\\n%s\\n\" \"$sentinel\"'" 2>&1); then
        printf 'Tracker HTTP health check failed: ECS Exec exited unsuccessfully\n%s\n' "$result" >&2
        return 1
    fi
    if [[ $result == *'Cannot perform start session: EOF'* ]] || \
        ! printf '%s\n' "$result" | tr -d '\r' | grep -Fxq "$sentinel"; then
        printf 'Tracker HTTP health check failed: ECS Exec did not confirm HTTP success\n%s\n' "$result" >&2
        return 1
    fi
    printf '%s\n' "$result"
    aws ecs describe-capacity-providers --capacity-providers "$(stack_output "$sandbox" SandboxCapacityProviderName)" \
        --query 'capacityProviders[0].{name:name,status:status,update:updateStatus}' --output table
}

tracker_tunnel() {
    local cluster task runtime
    cluster=$(stack_output "$control" ControlClusterName)
    task=$(aws ecs list-tasks --cluster "$cluster" --service-name control --query 'taskArns[0]' --output text)
    runtime=$(aws ecs describe-tasks --cluster "$cluster" --tasks "$task" --query 'tasks[0].containers[?name==`tracker`].runtimeId | [0]' --output text)
    [ -n "$runtime" ] && [ "$runtime" != None ] || { echo "Tracker container runtime ID is unavailable" >&2; return 1; }
    aws ssm start-session --target "ecs:${cluster}_${task##*/}_${runtime}" --document-name AWS-StartPortForwardingSession \
        --parameters "portNumber=8000,localPortNumber=${LOCAL_PORT:-8000}"
}

isolation_probe() {
    local family image cluster subnets group logs execution definition task result
    family="$(stack_output "$sandbox" SandboxTaskFamilyPrefix)-isolation-probe"
    cluster=$(stack_output "$sandbox" SandboxClusterArn)
    subnets=$(stack_output "$sandbox" SandboxSubnetIds)
    group=$(stack_output "$sandbox" SandboxSecurityGroupId)
    logs=$(stack_output "$sandbox" SandboxLogGroupName)
    execution=$(stack_output "$sandbox" SandboxExecutionRoleArn)
    image=${PROBE_IMAGE:-}
    if [ -z "$image" ]; then
        local source repository
        [ -r "$output/images.parameters" ] || { echo "Set digest-pinned PROBE_IMAGE or run publish first" >&2; return 1; }
        source=$(sed -n 's/^TrackerImage=//p' "$output/images.parameters")
        repository=$(stack_output "$sandbox" SandboxImageRepositoryUri)
        if ! aws ecr describe-images --repository-name "${repository#*/}" --image-ids "imageTag=probe-${source##*:}" >/dev/null 2>&1; then
            aws ecr get-login-password | docker login --username AWS --password-stdin "${repository%%/*}"
            docker pull "$source"
            docker tag "$source" "$repository:probe-${source##*:}"
            docker push "$repository:probe-${source##*:}" >/dev/null
        fi
        image="$repository@${source##*@}"
    fi
    [[ $image == *@sha256:* ]] || { echo "PROBE_IMAGE must be digest-pinned" >&2; return 1; }
    definition=$(python3 - "$family" "$image" "$execution" "$logs" "$AWS_REGION" <<'PY'
import json
import sys

family, image, execution, logs, region = sys.argv[1:]
script = """set -u
fail() { echo "isolation-probe-failed: $1"; exit "$2"; }
command -v curl >/dev/null 2>&1 || fail curl-missing 10
[ -z "${AWS_CONTAINER_CREDENTIALS_RELATIVE_URI:-}${AWS_CONTAINER_CREDENTIALS_FULL_URI:-}" ] || fail task-credentials-present 11
base=http://169.254.169.254/latest
http=$(curl -s -o /dev/null -w '%{http_code}' -m 5 $base/meta-data/iam/security-credentials/); rc=$?
echo "imdsv1 rc=$rc http=$http"
[ "$http" != 200 ] || fail imdsv1-role-credentials 12
token_file=$(mktemp) || fail token-file-failed 16
trap 'rm -f "$token_file"' EXIT
http=$(curl -s -o "$token_file" -w '%{http_code}' -m 5 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' $base/api/token); rc=$?
echo "imdsv2-token rc=$rc http=$http"
token=$(cat "$token_file")
code=13
for path in meta-data/iam/security-credentials/ meta-data/iam/info meta-data/identity-credentials/ec2/security-credentials/ec2-instance; do
    http=$(curl -s -o /dev/null -w '%{http_code}' -m 5 -H "X-aws-ec2-metadata-token: $token" $base/$path); rc=$?
    echo "imdsv2-$path rc=$rc http=$http"
    [ "$http" != 200 ] || fail "imdsv2-$path" "$code"
    code=$((code + 1))
done
http=$(curl -s -o /dev/null -w '%{http_code}' -m 5 http://169.254.170.2/v2/credentials/); rc=$?
echo "ecs-credentials rc=$rc http=$http"
[ "$http" != 200 ] || fail ecs-credentials-endpoint 17
echo isolation-probe-passed
"""
print(json.dumps({
    "family": family,
    "networkMode": "awsvpc",
    "requiresCompatibilities": ["MANAGED_INSTANCES"],
    "cpu": "1024",
    "memory": "2048",
    "executionRoleArn": execution,
    "trustedExecutionConfiguration": {"isolationMode": "ISOLATED_SANDBOX"},
    "containerDefinitions": [{
        "name": "probe",
        "image": image,
        "essential": True,
        "entryPoint": ["sh", "-c"],
        "command": [script],
        "logConfiguration": {"logDriver": "awslogs", "options": {"awslogs-group": logs, "awslogs-region": region, "awslogs-stream-prefix": "probe"}},
    }],
    "tags": [{"key": "valkyrie:deployment", "value": family.rsplit("-sandbox", 1)[0]}],
}))
PY
)
    definition=$(aws ecs register-task-definition --cli-input-json "$definition" --query taskDefinition.taskDefinitionArn --output text)
    task=$(aws ecs run-task --cluster "$cluster" --task-definition "$definition" \
        --capacity-provider-strategy capacityProvider="$(stack_output "$sandbox" SandboxCapacityProviderName)",weight=1 \
        --network-configuration "awsvpcConfiguration={subnets=[$subnets],securityGroups=[$group]}" \
        --tags key=valkyrie:deployment,value="$DEPLOYMENT" --query 'tasks[0].taskArn' --output text)
    aws ecs wait tasks-stopped --cluster "$cluster" --tasks "$task"
    result=$(aws ecs describe-tasks --cluster "$cluster" --tasks "$task" \
        --query 'tasks[0].[trustedExecutionSummary.isolationMode,containers[0].exitCode,containerInstanceArn,stoppedReason]' --output text)
    aws ecs deregister-task-definition --task-definition "$definition" >/dev/null
    printf 'isolation probe: %s\n' "$result"
    local outcome
    case "$(cut -f 2 <<< "$result")" in
        0) outcome=passed ;;
        10) outcome=curl-missing ;;
        11) outcome=task-credentials-present ;;
        12) outcome=imdsv1-role-credentials ;;
        13) outcome=imdsv2-role-credentials ;;
        14) outcome=imdsv2-iam-info ;;
        15) outcome=imdsv2-identity-credentials ;;
        16) outcome=token-file-failed ;;
        17) outcome=ecs-credentials-endpoint ;;
        *) outcome=unknown-failure ;;
    esac
    printf 'isolation probe outcome: %s (exitCode=%s)\n' "$outcome" "$(cut -f 2 <<< "$result")"
    [ "$(cut -f 1,2 <<< "$result")" = "ISOLATED_SANDBOX	0" ] || { echo "Sandbox isolation is not proven. Do not start runs." >&2; return 1; }
}

stop_sandboxes() {
    local cluster
    cluster=$(stack_output "$sandbox" SandboxClusterArn 2>/dev/null) || return 0
    [ -n "$cluster" ] && [ "$cluster" != None ] || return 0
    local tasks
    tasks=$(aws ecs list-tasks --cluster "$cluster" --query 'taskArns[]' --output text)
    for task in $tasks; do
        aws ecs stop-task --cluster "$cluster" --task "$task" --reason "valkyrie scale stop" >/dev/null
    done
    [ -z "$tasks" ] || printf '%s\n' $tasks | xargs -n 100 aws ecs wait tasks-stopped --cluster "$cluster" --tasks
}

scale_control() {
    local output
    output=$(aws cloudformation update-stack --stack-name "$control" --use-previous-template --capabilities CAPABILITY_IAM \
        --parameters "$(aws cloudformation describe-stacks --stack-name "$control" --query 'Stacks[0].Parameters[].ParameterKey' --output json \
            | python3 -c 'import json,sys; print(json.dumps([{"ParameterKey": k, "UsePreviousValue": True} if k != "DesiredCount" else {"ParameterKey": k, "ParameterValue": sys.argv[1]} for k in json.load(sys.stdin)]))' "$1")" 2>&1) || {
        grep -q "No updates are to be performed" <<<"$output" && return 0
        echo "$output" >&2
        return 1
    }
    aws cloudformation wait stack-update-complete --stack-name "$control"
}

verify_account() {
    : "${EXPECTED_ACCOUNT_ID:?Set EXPECTED_ACCOUNT_ID to the approved AWS account}"
    local account
    account=$(aws sts get-caller-identity --query Account --output text) || return
    [ "$account" = "$EXPECTED_ACCOUNT_ID" ] || { echo "AWS account $account is not EXPECTED_ACCOUNT_ID $EXPECTED_ACCOUNT_ID" >&2; return 1; }
}

stack_missing() {
    grep -Eq "^(aws: \[ERROR\]: )?An error occurred \(ValidationError\) when calling the DescribeStacks operation: Stack with id $1 does not exist\$" <<< "$2"
}

delete_stack() {
    local error
    if ! error=$(aws cloudformation describe-stacks --stack-name "$1" 2>&1 >/dev/null); then
        stack_missing "$1" "$error" && return 0
        printf '%s\n' "$error" >&2
        return 1
    fi
    aws cloudformation delete-stack --stack-name "$1"
    aws cloudformation wait stack-delete-complete --stack-name "$1"
}

owned_task_family() {
    local family=${1##*/} prefix=$DEPLOYMENT-sandbox
    family=${family%:*}
    [[ $family == "$prefix" || $family == "$prefix-isolation-probe" || $family =~ ^${prefix}-[0-9a-f]{20}$ ||
        $family == "$DEPLOYMENT-control" || $family == "$DEPLOYMENT-egress-proxy" || $family == "$DEPLOYMENT-gateway-adapter" ]]
}

deployment_task_definitions() {
    local families family listed definition name
    families=$(aws ecs list-task-definition-families --family-prefix "$DEPLOYMENT-" --status ALL --query 'families[]' --output text) || return
    for family in $families; do
        owned_task_family "$family" || continue
        listed=$(aws ecs list-task-definitions --family-prefix "$family" --status "$1" --query 'taskDefinitionArns[]' --output text) || return
        for definition in $listed; do
            name=${definition##*/}
            if [ "${name%:*}" = "$family" ]; then printf '%s\n' "$definition"; fi
        done
    done
}

owned_fleets() {
    aws resourcegroupstaggingapi get-resources --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" \
        --resource-type-filters ec2:fleet --query 'ResourceTagMappingList[].ResourceARN' --output text
}

fleet_live_instances() {
    local instances
    instances=$(aws ec2 describe-fleets --fleet-ids "$1" --query 'Fleets[0].Instances[].InstanceIds[]' --output text) || return
    [ -n "$instances" ] && [ "$instances" != None ] || return 0
    aws ec2 describe-instances --include-managed-resources --filters "Name=instance-id,Values=${instances//$'\t'/,}" \
        Name=instance-state-name,Values=pending,running,shutting-down,stopping,stopped \
        --query 'Reservations[].Instances[].InstanceId' --output text
}

delete_fleets() {
    local arns arn fleet type state live attempt failed
    local selected=()
    arns=$(owned_fleets) || return
    for arn in $arns; do
        fleet=${arn##*/}
        read -r type state < <(aws ec2 describe-fleets --fleet-ids "$fleet" --query 'Fleets[0].[Type,FleetState]' --output text) || return
        case $state in deleted|deleted_running|deleted_terminating) continue ;; esac
        [ "$type" = instant ] || { echo "Refusing to delete $type fleet $fleet: only instant fleet records are cleaned" >&2; return 1; }
        for ((attempt=1; ; attempt++)); do
            live=$(fleet_live_instances "$fleet") || return
            [ -n "$live" ] || break
            [ "$attempt" -lt "${TEARDOWN_WAIT_ATTEMPTS:-60}" ] || { echo "Fleet $fleet still has instances: $live" >&2; return 1; }
            sleep 10
        done
        selected+=("$fleet")
    done
    [ "${#selected[@]}" -ne 0 ] || return 0
    failed=$(printf '%s\n' "${selected[@]}" | xargs -n 25 aws ec2 delete-fleets --terminate-instances \
        --query 'UnsuccessfulFleetDeletions[].[FleetId,Error.Code]' --output text --fleet-ids) || return
    [ -z "$failed" ] || { echo "AWS refused fleet deletion: $failed" >&2; return 1; }
}

drain_sandbox_tasks() {
    local cluster tasks task details arn definition task_cluster status
    local selected=()
    cluster=$(aws ecs describe-clusters --clusters "$DEPLOYMENT-sandboxes" --query "clusters[?status!='INACTIVE'].clusterArn" --output text)
    [ -n "$cluster" ] && [ "$cluster" != None ] || return 0
    [ "${cluster##*/}" = "$DEPLOYMENT-sandboxes" ] || { echo "Refusing to drain an unowned cluster: $cluster" >&2; return 1; }
    for status in RUNNING PENDING; do
        tasks=$(aws ecs list-tasks --cluster "$cluster" --desired-status "$status" --query 'taskArns[]' --output text)
        for task in $tasks; do
            details=$(aws ecs describe-tasks --cluster "$cluster" --tasks "$task" --query 'tasks[].[taskArn,taskDefinitionArn,clusterArn]' --output text)
            while read -r arn definition task_cluster; do
                [ -n "$arn" ] && [ "$task_cluster" = "$cluster" ] || continue
                owned_task_family "$definition" || continue
                aws ecs stop-task --cluster "$cluster" --task "$arn" --reason "valkyrie scale delete" >/dev/null
                selected+=("$arn")
            done <<< "$details"
        done
    done
    if [ "${#selected[@]}" -ne 0 ]; then
        printf '%s\n' "${selected[@]}" | sort -u | xargs -n 100 aws ecs wait tasks-stopped --cluster "$cluster" --tasks || {
            echo "Timed out or failed waiting for deployment $DEPLOYMENT ECS tasks to stop; security groups were not deleted" >&2
            return 1
        }
    fi
}

delete_guardduty_resources() {
    local vpc endpoints groups group attempt interfaces
    local attempts=${TEARDOWN_WAIT_ATTEMPTS:-60}
    vpc=$(stack_output "$network" VpcId 2>/dev/null) || return 0
    [ -n "$vpc" ] && [ "$vpc" != None ] || return 0
    local filters=("Name=vpc-id,Values=$vpc" "Name=tag:GuardDutyManaged,Values=true")
    endpoints=$(aws ec2 describe-vpc-endpoints --filters "${filters[@]}" --query "VpcEndpoints[?State!='deleted'].VpcEndpointId" --output text)
    [ -z "$endpoints" ] || aws ec2 delete-vpc-endpoints --vpc-endpoint-ids $endpoints >/dev/null
    groups=$(aws ec2 describe-security-groups --filters "${filters[@]}" --query 'SecurityGroups[].GroupId' --output text)
    for group in $groups; do
        for ((attempt=1; ; attempt++)); do
            interfaces=$(aws ec2 describe-network-interfaces --filters "Name=vpc-id,Values=$vpc" "Name=group-id,Values=$group" \
                --query 'NetworkInterfaces[].NetworkInterfaceId' --output text) || return
            [ -n "$interfaces" ] || break
            [ "$attempt" -lt "$attempts" ] || { echo "Timed out waiting for GuardDuty endpoint ENIs on $group in $vpc" >&2; return 1; }
            sleep 10
        done
        aws ec2 delete-security-group --group-id "$group"
    done
}

delete_dynamic_security_groups() {
    local vpc groups group interfaces attempt
    local attempts=${TEARDOWN_WAIT_ATTEMPTS:-60}
    [[ $attempts =~ ^[1-9][0-9]*$ ]] || { echo "TEARDOWN_WAIT_ATTEMPTS must be a positive integer" >&2; return 1; }
    if ! vpc=$(stack_output "$network" VpcId 2>&1); then
        stack_missing "$network" "$vpc" && return 0
        printf '%s\n' "$vpc" >&2
        return 1
    fi
    [ -n "$vpc" ] && [ "$vpc" != None ] || return 0
    local filters=("Name=tag:valkyrie:deployment,Values=$DEPLOYMENT" "Name=vpc-id,Values=$vpc")
    groups=$(aws ec2 describe-security-groups --filters "${filters[@]}" \
        --query "SecurityGroups[?VpcId=='$vpc' && Tags[?Key=='valkyrie:deployment' && Value=='$DEPLOYMENT'] && !contains(Tags[].Key, 'aws:cloudformation:stack-id')].GroupId" --output text)
    for group in $groups; do
        for ((attempt=0; attempt<attempts; attempt++)); do
            interfaces=$(aws ec2 describe-network-interfaces --include-managed-resources --filters "${filters[@]}" "Name=group-id,Values=$group" --query 'NetworkInterfaces[].NetworkInterfaceId' --output text)
            if [ -z "$interfaces" ]; then
                interfaces=$(aws ec2 describe-network-interfaces --include-managed-resources --filters "Name=vpc-id,Values=$vpc" "Name=group-id,Values=$group" --query 'NetworkInterfaces[].NetworkInterfaceId' --output text)
            fi
            [ -n "$interfaces" ] || break
            if [ "$((attempt + 1))" -eq "$attempts" ]; then
                echo "Timed out waiting for ENIs to detach from $group in $vpc: $interfaces; network stack was not deleted" >&2
                return 1
            fi
            sleep 10
        done
        aws ec2 delete-security-group --group-id "$group"
    done
}

delete() {
    delete_stack "$control"
    for snapshot in $(aws rds describe-db-snapshots --snapshot-type manual --query "DBSnapshots[?TagList[?Key=='valkyrie:deployment' && Value=='$DEPLOYMENT']].DBSnapshotIdentifier" --output text); do
        aws rds delete-db-snapshot --db-snapshot-identifier "$snapshot" >/dev/null
    done
    drain_sandbox_tasks
    local task_definitions definition status
    local selected=()
    for status in ACTIVE INACTIVE; do
        task_definitions=$(deployment_task_definitions "$status")
        for definition in $task_definitions; do
            if [ "$status" = ACTIVE ]; then aws ecs deregister-task-definition --task-definition "$definition" >/dev/null; fi
            selected+=("$definition")
        done
    done
    [ "${#selected[@]}" -eq 0 ] || printf '%s\n' "${selected[@]}" | sort -u | xargs -n 10 aws ecs delete-task-definitions --task-definitions >/dev/null
    delete_stack "$sandbox"
    delete_fleets
    delete_dynamic_security_groups
    delete_guardduty_resources
    delete_stack "$network"
    local bucket
    bucket=$(stack_output "$assets" ArtifactBucket 2>/dev/null || true)
    [ -z "$bucket" ] || [ "$bucket" = None ] || aws s3 rm "s3://$bucket" --recursive
    delete_stack "$assets"
    for secret in $(aws secretsmanager list-secrets --include-planned-deletion --filters Key=name,Values="valkyrie/$DEPLOYMENT/" --query 'SecretList[].ARN' --output text); do
        aws secretsmanager delete-secret --secret-id "$secret" --force-delete-without-recovery >/dev/null
    done
    local attempt remaining
    for ((attempt=1; ; attempt++)); do
        remaining=$(aws secretsmanager list-secrets --include-planned-deletion --filters Key=name,Values="valkyrie/$DEPLOYMENT/" --query 'SecretList[].ARN' --output text) || return
        [ -n "$remaining" ] || break
        [ "$attempt" -lt "${TEARDOWN_WAIT_ATTEMPTS:-60}" ] || { echo "Timed out waiting for deleted secrets to disappear: $remaining" >&2; return 1; }
        sleep 5
    done
    for key in $(aws resourcegroupstaggingapi get-resources --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" --resource-type-filters kms --query 'ResourceTagMappingList[].ResourceARN' --output text); do
        [ "$(aws kms describe-key --key-id "$key" --query KeyMetadata.KeyState --output text)" = PendingDeletion ] \
            || aws kms schedule-key-deletion --key-id "$key" --pending-window-in-days 7 >/dev/null
    done
    audit || return
    rm -f "$output"/{images,sandbox-images}.{parameters,release}
}

audit() {
    local filter=Name=tag:valkyrie:deployment,Values=$DEPLOYMENT
    local found=0
    report() {
        local name=$1 count resources
        shift
        if ! resources=$("$@"); then
            printf '%-22s ERROR: listing failed\n' "$name" >&2
            found=1
            return
        fi
        resources=$(printf '%s' "$resources" | tr '\t' '\n')
        count=$(printf '%s' "$resources" | grep -c . || true)
        printf '%-22s %s\n' "$name" "$count"
        [ "$count" -eq 0 ] || { printf '%s\n' "$resources" | sed 's/^/  /'; found=1; }
    }
    audit_keys() {
        local keys key state deletion
        keys=$(aws resourcegroupstaggingapi get-resources --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" --resource-type-filters kms --query 'ResourceTagMappingList[].ResourceARN' --output text) || return
        for key in $keys; do
            read -r state deletion < <(aws kms describe-key --key-id "$key" --query 'KeyMetadata.[KeyState,DeletionDate]' --output text) || return
            if [ "$1" = pending ]; then
                [ "$state" != PendingDeletion ] || echo "$key deletes $deletion"
            else
                [ "$state" = PendingDeletion ] || echo "$key"
            fi
        done
        return 0
    }
    audit_fleets() {
        local arns arn
        arns=$(owned_fleets) || return
        for arn in $arns; do
            aws ec2 describe-fleets --fleet-ids "${arn##*/}" --query "Fleets[?FleetState!='deleted'].join(' ', [FleetId,Type,FleetState])" --output text || return
        done
    }
    audit_task_definitions() {
        local active inactive deleting
        active=$(deployment_task_definitions ACTIVE) || return
        inactive=$(deployment_task_definitions INACTIVE) || return
        deleting=$(deployment_task_definitions DELETE_IN_PROGRESS) || return
        printf '%s\n' $active $inactive $deleting | sort -u
    }
    report stacks aws cloudformation list-stacks --query "StackSummaries[?starts_with(StackName, '$DEPLOYMENT-') && StackStatus!='DELETE_COMPLETE'].StackName" --output text
    report ec2-instances aws ec2 describe-instances --include-managed-resources --filters "$filter" Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' --output text
    report ec2-fleets audit_fleets
    report network-interfaces aws ec2 describe-network-interfaces --include-managed-resources --filters "$filter" --query 'NetworkInterfaces[].NetworkInterfaceId' --output text
    report elastic-ips aws ec2 describe-addresses --filters "$filter" --query 'Addresses[].AllocationId' --output text
    report nat-gateways aws ec2 describe-nat-gateways --filter "$filter" Name=state,Values=pending,available,deleting --query 'NatGateways[].NatGatewayId' --output text
    report security-groups aws ec2 describe-security-groups --filters "$filter" --query 'SecurityGroups[].GroupId' --output text
    report vpcs aws ec2 describe-vpcs --filters "$filter" --query 'Vpcs[].VpcId' --output text
    report ebs-volumes aws ec2 describe-volumes --include-managed-resources --filters "$filter" --query 'Volumes[].VolumeId' --output text
    report load-balancers aws resourcegroupstaggingapi get-resources --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" --resource-type-filters elasticloadbalancing:loadbalancer --query 'ResourceTagMappingList[].ResourceARN' --output text
    report rds-instances aws rds describe-db-instances --query "DBInstances[?TagList[?Key=='valkyrie:deployment' && Value=='$DEPLOYMENT']].DBInstanceIdentifier" --output text
    report rds-snapshots aws rds describe-db-snapshots --query "DBSnapshots[?TagList[?Key=='valkyrie:deployment' && Value=='$DEPLOYMENT']].DBSnapshotIdentifier" --output text
    report efs aws efs describe-file-systems --query "FileSystems[?Tags[?Key=='valkyrie:deployment' && Value=='$DEPLOYMENT']].FileSystemId" --output text
    report ecr-repositories aws ecr describe-repositories --query "repositories[?starts_with(repositoryName, '$DEPLOYMENT')].repositoryName" --output text
    report s3-buckets aws resourcegroupstaggingapi get-resources --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" --resource-type-filters s3 --query 'ResourceTagMappingList[].ResourceARN' --output text
    report secrets aws secretsmanager list-secrets --include-planned-deletion --filters Key=name,Values="valkyrie/$DEPLOYMENT/" --query 'SecretList[].Name' --output text
    report log-groups aws logs describe-log-groups --log-group-name-prefix "/valkyrie/$DEPLOYMENT/" --query 'logGroups[].logGroupName' --output text
    report task-definitions audit_task_definitions
    report ecs-clusters aws ecs describe-clusters --clusters "$DEPLOYMENT-control" "$DEPLOYMENT-sandboxes" --query "clusters[?status!='INACTIVE'].clusterName" --output text
    report capacity-providers aws ecs describe-capacity-providers --capacity-providers "$DEPLOYMENT-nitro" --query "capacityProviders[?status=='ACTIVE'].name" --output text
    report kms-keys-enabled audit_keys enabled
    report kms-keys-pending audit_keys pending
    printf '%-22s %s\n' daytona "not used by this deployment"
    return "$found"
}

preflight() {
    local tool missing=()
    for tool in aws docker python3 session-manager-plugin; do
        command -v "$tool" >/dev/null 2>&1 || missing+=("$tool")
    done
    [ "${#missing[@]}" -eq 0 ] || { echo "Install these tools first: ${missing[*]}" >&2; return 1; }
    : "${RELEASE:?Set RELEASE to a unique immutable tag}"
    : "${CONFIGURATION_FILE:?Set CONFIGURATION_FILE to the private configuration JSON}"
    : "${VPC_CIDR:?Set VPC_CIDR to the approved private range}"
    local range
    for range in "${CUSTOMER_GATEWAY_CIDR:-}" "${OIDC_CIDR:-}"; do
        [[ $range != */0 ]] || { echo "Named destinations must be private ranges, not $range" >&2; return 1; }
    done
    [ -r "${IMAGE_ARCHIVES:?Set IMAGE_ARCHIVES to the release archive directory}/images-archives.json" ] \
        || { echo "IMAGE_ARCHIVES has no images-archives.json" >&2; return 1; }
    [ -r "$CONFIGURATION_FILE" ] || { echo "Cannot read CONFIGURATION_FILE" >&2; return 1; }
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ]; then
        : "${CUSTOMER_GATEWAY_URL:?Set CUSTOMER_GATEWAY_URL}" "${CUSTOMER_GATEWAY_CIDR:?Set CUSTOMER_GATEWAY_CIDR}" "${GATEWAY_MODELS:?Set GATEWAY_MODELS}"
        [ -r "${GATEWAY_UPSTREAM_API_KEY_FILE:?Set GATEWAY_UPSTREAM_API_KEY_FILE}" ] || { echo "Cannot read GATEWAY_UPSTREAM_API_KEY_FILE" >&2; return 1; }
        python3 -c 'import json,sys
models = json.loads(sys.argv[1])
valid = isinstance(models, dict) and models and all(
    isinstance(spec, dict) and spec.get("upstream") and isinstance(spec.get("context_window"), int) for spec in models.values()
)
sys.exit(0 if valid else 1)' "$GATEWAY_MODELS" 2>/dev/null \
            || { echo "GATEWAY_MODELS must map each model ID to an object with upstream and context_window" >&2; return 1; }
    else
        [ -r "${EGRESS_PROXY_CA_FILE:?Set EGRESS_PROXY_CA_FILE}" ] || { echo "Cannot read EGRESS_PROXY_CA_FILE" >&2; return 1; }
    fi
}

put_secret() {
    local name=valkyrie/$DEPLOYMENT/$1 arn value current
    value=$(cat) || return
    if arn=$(aws secretsmanager describe-secret --secret-id "$name" --query ARN --output text 2>/dev/null); then
        current=$(aws secretsmanager get-secret-value --secret-id "$arn" --query SecretString --output text) || return
        if [ "$current" != "$value" ]; then
            printf '%s' "$value" | aws secretsmanager put-secret-value --secret-id "$arn" --secret-string file:///dev/stdin >/dev/null || return
            : > "$output/.secrets-changed"
        fi
    else
        arn=$(printf '%s' "$value" | aws secretsmanager create-secret --name "$name" --secret-string file:///dev/stdin --query ARN --output text \
            --tags Key=valkyrie:deployment,Value="$DEPLOYMENT" Key=valkyrie:owner,Value="$OWNER" Key=valkyrie:expires-on,Value="$EXPIRES_ON") || return
    fi
    printf '%s\n' "$arn"
}

restart_control() {
    local cluster service
    cluster=$(stack_output "$control" ControlClusterName)
    for service in control "$(egress_service)"; do
        aws ecs update-service --cluster "$cluster" --service "$service" --force-new-deployment >/dev/null
    done
    health
}

secret_document() {
    python3 - "$1" "$output/private" "${CONFIGURATION_FILE:-}" "${GATEWAY_UPSTREAM_API_KEY_FILE:-}" "${EGRESS_PROXY_CA_FILE:-}" \
        "${2:-}" "${GATEWAY_PORT:-8080}" <<'PY'
import json
import os
from pathlib import Path
import secrets
import sys

kind, private, configuration_file, upstream_file, ca_file, address, port = sys.argv[1:]
private = Path(private)
private.mkdir(mode=0o700, parents=True, exist_ok=True)
root_file = private / "gateway-root-key"
if kind != "egress-proxy-ca" and not root_file.exists():
    descriptor = os.open(root_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as handle:
        handle.write(secrets.token_hex(32))
if kind == "gateway-adapter":
    upstream = Path(upstream_file).read_text().strip()
    if not upstream:
        raise ValueError("GATEWAY_UPSTREAM_API_KEY_FILE is empty")
    print(json.dumps({"upstream_api_key": upstream, "root_api_key": root_file.read_text().strip()}))
elif kind == "egress-proxy-ca":
    print(Path(ca_file).read_text())
else:
    configuration = json.loads(Path(configuration_file).read_text())
    if kind == "configuration-gateway":
        url = f"http://{address}:{port}"
        configuration.setdefault("environment", {}).update(
            {"MODEL_GATEWAY_URL": url, "MODEL_GATEWAY_API_KEY": root_file.read_text().strip()}
        )
        configuration.setdefault("sandbox", {}).update(
            {"MODEL_GATEWAY_URL": url, "MODEL_GATEWAY_API_KEY": root_file.read_text().strip()}
        )
    print(json.dumps(configuration))
PY
}

store_secrets() {
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ]; then
        local address
        address=$(stack_output "$network" GatewayAddresses | cut -d , -f 1)
        local deployed
        if ! deployed=$(aws secretsmanager get-secret-value --secret-id "valkyrie/$DEPLOYMENT/gateway-adapter" \
            --query SecretString --output text 2>"$output/.secret-error"); then
            grep -q ResourceNotFoundException "$output/.secret-error" || { cat "$output/.secret-error" >&2; return 1; }
            deployed=
        fi
        printf '%s' "$deployed" | python3 -c 'import json,os,sys
text = sys.stdin.read().strip()
if text:
    os.makedirs(os.path.dirname(sys.argv[1]), mode=0o700, exist_ok=True)
    descriptor = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w") as handle:
        handle.write(json.loads(text)["root_api_key"])' "$output/private/gateway-root-key"
        GATEWAY_ADAPTER_SECRET_ARN=$(secret_document gateway-adapter | put_secret gateway-adapter)
        CONFIGURATION_SECRET_ARN=$(secret_document configuration-gateway "$address" | put_secret configuration)
        export GATEWAY_ADAPTER_SECRET_ARN
    else
        EGRESS_PROXY_CA_SECRET_ARN=$(secret_document egress-proxy-ca | put_secret egress-proxy-ca)
        CONFIGURATION_SECRET_ARN=$(secret_document configuration | put_secret configuration)
        export EGRESS_PROXY_CA_SECRET_ARN
    fi
    export CONFIGURATION_SECRET_ARN
}

matches_stack_output() {
    local live
    if ! live=$(stack_output "$1" "$2" 2>&1); then
        stack_missing "$1" "$live" && return 1
        printf '%s\n' "$live" >&2
        return 2
    fi
    [ -n "$live" ] && [ "$live" != None ] && [ "$live" = "$3" ]
}

published_asset_exists() {
    local missing=$1 error
    shift
    if error=$("$@" 2>&1 >/dev/null); then
        return 0
    fi
    grep -Eq "^(aws: \[ERROR\]: )?An error occurred \(($missing)\) when calling the " <<< "$error" && return 1
    printf '%s\n' "$error" >&2
    return 2
}

published() {
    local kind=$1 name value entry stack repository digest
    local -A parameters=()
    local images=()
    [ -r "$output/$kind.parameters" ] && [ "$(cat "$output/$kind.release" 2>/dev/null)" = "$RELEASE" ] || return 1
    while IFS='=' read -r name value || [ -n "$name" ]; do
        case "$kind:$name" in
            images:ArtifactBucket|images:ArtifactKey|images:ArtifactSha256|images:RegistryRepositoryPrefix|\
            images:TrackerImage|images:ProjectsImage|images:EgressProxyImage|images:GatewayAdapterImage|\
            sandbox-images:AGENT_IMAGE|sandbox-images:BASE_IMAGE) parameters[$name]=$value ;;
            *) return 1 ;;
        esac
    done < "$output/$kind.parameters" || return 2
    if [ "$kind" = images ]; then
        stack=$assets
        [ -n "${parameters[ArtifactKey]:-}" ] || return 1
        matches_stack_output "$stack" RegistryRepositoryPrefix "${parameters[RegistryRepositoryPrefix]:-}" || return
        matches_stack_output "$stack" ArtifactBucket "${parameters[ArtifactBucket]:-}" || return
        published_asset_exists '404|NotFound|NoSuchKey|NoSuchBucket' aws s3api head-object \
            --bucket "${parameters[ArtifactBucket]}" --key "${parameters[ArtifactKey]}" || return
        images=("TrackerImage TrackerRepository" "ProjectsImage ProjectsRepository" "EgressProxyImage EgressProxyRepository")
        if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ] || [ -n "${parameters[GatewayAdapterImage]:-}" ]; then
            images+=("GatewayAdapterImage GatewayAdapterRepository")
        fi
    else
        stack=$sandbox
        images=("AGENT_IMAGE SandboxImageRepositoryUri" "BASE_IMAGE SandboxImageRepositoryUri")
    fi
    for entry in "${images[@]}"; do
        read -r name value <<< "$entry"
        [[ ${parameters[$name]:-} =~ ^([^[:space:]@]+)@(sha256:[0-9a-f]{64})$ ]] || return 1
        repository=${BASH_REMATCH[1]}
        digest=${BASH_REMATCH[2]}
        matches_stack_output "$stack" "$value" "$repository" || return
        published_asset_exists 'ImageNotFoundException|RepositoryNotFoundException' aws ecr describe-images \
            --repository-name "${repository#*/}" --image-ids "imageDigest=$digest" || return
    done
}

up() {
    validate_egress_ceiling
    ownership
    preflight
    published images || { [ "$?" -eq 1 ] || return 2; publish; }
    deploy_sandbox
    sandbox_ready=1
    published sandbox-images || { [ "$?" -eq 1 ] || return 2; publish_sandbox_images; }
    set -a
    source "$output/sandbox-images.parameters"
    set +a
    store_secrets
    deploy
    if [ -e "$output/.secrets-changed" ] && [ "${DESIRED_COUNT:-1}" != 0 ]; then
        restart_control
        rm -f "$output/.secrets-changed"
    fi
    printf 'Deployment %s is up. Open the Tracker with: SETTINGS=%s bash %s tracker-tunnel\n' "$DEPLOYMENT" "${SETTINGS:-<settings>}" "$0"
    printf 'Sandbox workload image: BASE_IMAGE=%s\n' "$BASE_IMAGE"
    [ -n "${TRANSIT_GATEWAY_ID:-}" ] || [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" != gateway-only ] \
        || printf 'Route %s to VPC %s before the first run.\n' "$CUSTOMER_GATEWAY_CIDR" "$(stack_output "$network" VpcId)"
}

case $command in
    up|publish|publish-sandbox-images|deploy-sandbox|deploy|isolation-probe|stop|start|delete) verify_account ;;
esac

case $command in
    up) up ;;
    publish) publish ;;
    publish-sandbox-images) publish_sandbox_images ;;
    deploy-sandbox) deploy_sandbox ;;
    deploy) deploy ;;
    health) health ;;
    tracker-tunnel) tracker_tunnel ;;
    isolation-probe) isolation_probe ;;
    stop) scale_control 0; stop_sandboxes ;;
    start) scale_control 1; health ;;
    delete) delete ;;
    audit) audit ;;
    *) printf 'Unknown command: %s\n' "$command" >&2; exit 2 ;;
esac
