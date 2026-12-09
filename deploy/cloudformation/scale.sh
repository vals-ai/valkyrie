#!/usr/bin/env bash
set -euo pipefail
command=${1:?Pass up, publish, deploy-network, deploy, health, tracker-tunnel, stop, start, delete or audit}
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
control=$DEPLOYMENT-control
tags=(valkyrie:deployment="$DEPLOYMENT" valkyrie:managed-by=scale)
ownership_filter="(Key=='valkyrie:deployment' && Value=='$DEPLOYMENT') || (Key=='valkyrie:managed-by' && Value=='scale')"
cfn_role=()
boundary=()
if [[ -n ${CFN_EXECUTION_ROLE_ARN:-} ]]; then
    cfn_role=(--role-arn "$CFN_EXECUTION_ROLE_ARN")
fi
if [[ -n ${IAM_PERMISSIONS_BOUNDARY_ARN:-} ]]; then
    boundary=("PermissionsBoundaryArn=$IAM_PERMISSIONS_BOUNDARY_ARN")
fi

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

uses_existing_network() {
    [[ -n "${EXISTING_VPC_ID:-}${EXISTING_VPC_CIDR:-}${EXISTING_VPC_ADDITIONAL_CIDRS:-}${EXISTING_CONTROL_SUBNET_IDS:-}${EXISTING_CONTROL_SECURITY_GROUP_ID:-}${EXISTING_ENDPOINT_SECURITY_GROUP_ID:-}${EXISTING_GATEWAY_ADDRESSES:-}${EXISTING_PROXY_ADDRESSES:-}${EXISTING_SANDBOX_CIDRS:-}" ]]
}

network_input() {
    if uses_existing_network; then
        local value=${!2:-}
        [[ -n "$value" ]] || { echo "Set $2 for the existing VPC" >&2; return 1; }
        printf '%s\n' "$value"
    else
        stack_output "$network" "$1"
    fi
}

address_cidrs() {
    python3 -c 'from ipaddress import IPv4Address; import sys; a, b = map(IPv4Address, sys.argv[1].split(",")); assert a != b; print(f"{a}/32,{b}/32")' "$1"
}

additional_vpc_cidrs() {
    python3 - "$1" "$2" <<'PY'
import ipaddress
import sys

primary = ipaddress.IPv4Network(sys.argv[1])
secondary = [ipaddress.IPv4Network(value.strip()) for value in sys.argv[2].split(",")]
networks = [primary, *secondary]
if not all(network.prefixlen > 0 and not any(network.overlaps(other) for other in networks[:index]) for index, network in enumerate(networks)):
    sys.exit("EXISTING_VPC_ADDITIONAL_CIDRS must be nonoverlapping blocks outside EXISTING_VPC_CIDR")
keys = {}
for network in secondary:
    key = "".join(character for character in str(network) if character.isalnum())
    if key in keys:
        sys.exit(f"EXISTING_VPC_ADDITIONAL_CIDRS {keys[key]} and {network} give the same CloudFormation logical ID once punctuation is removed")
    keys[key] = network
print(",".join(map(str, secondary)))
PY
}

gateway_proxy_parameters() {
    if [[ ! -v CUSTOMER_PROXY_URL && ! -v CUSTOMER_PROXY_CIDR ]]; then
        return
    fi
    if [[ ! -v CUSTOMER_PROXY_URL || ! -v CUSTOMER_PROXY_CIDR ]]; then
        echo "Set both CUSTOMER_PROXY_URL and CUSTOMER_PROXY_CIDR, or leave both unset" >&2
        return 1
    fi
    if [[ -z ${CUSTOMER_PROXY_URL:-} && -z ${CUSTOMER_PROXY_CIDR:-} ]]; then
        printf '%s\n' CustomerProxyUrl= CustomerProxyCidr= CustomerProxyPort=3128
        return
    fi
    python3 - "${CUSTOMER_PROXY_URL:-}" "${CUSTOMER_PROXY_CIDR:-}" <<'PY'
import ipaddress
import sys
from urllib.parse import urlsplit

url, cidr = sys.argv[1:]
try:
    network = ipaddress.IPv4Network(cidr)
    proxy = urlsplit(url)
    if not (
        any(network.subnet_of(ipaddress.IPv4Network(block)) for block in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
        and proxy.scheme in {"http", "https"}
        and proxy.hostname
        and proxy.username is None
        and proxy.port
        and not any(character.isspace() or character in "?#\\" for character in url)
        and not proxy.path
    ):
        raise ValueError
    try:
        address = ipaddress.ip_address(proxy.hostname)
    except ValueError:
        pass
    else:
        if address not in network:
            raise ValueError
except ValueError:
    sys.exit("Set CUSTOMER_PROXY_URL to a credential-free HTTP(S) origin with a port and CUSTOMER_PROXY_CIDR to its private IPv4 range.")
print(f"CustomerProxyUrl={url}\nCustomerProxyCidr={network}\nCustomerProxyPort={proxy.port}")
PY
}

egress_parameters() {
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ]; then
        : "${GATEWAY_ADAPTER_SECRET_ARN:?Set GATEWAY_ADAPTER_SECRET_ARN}"
        : "${CUSTOMER_GATEWAY_URL:?Set CUSTOMER_GATEWAY_URL}"
        : "${CUSTOMER_GATEWAY_CIDR:?Set CUSTOMER_GATEWAY_CIDR}"
        : "${GATEWAY_MODELS:?Set GATEWAY_MODELS}"
        local gateway_addresses gateway_cidrs endpoint_group prefix_list
        gateway_addresses=$(network_input GatewayAddresses EXISTING_GATEWAY_ADDRESSES) || return
        endpoint_group=$(network_input EndpointSecurityGroupId EXISTING_ENDPOINT_SECURITY_GROUP_ID) || return
        if uses_existing_network; then
            gateway_cidrs=$(address_cidrs "$gateway_addresses") || return
        else
            gateway_cidrs=$(stack_output "$network" GatewayCidrs) || return
        fi
        prefix_list=$(storage_prefix_list) || return
        [[ $gateway_cidrs =~ ^[0-9.]+/32,[0-9.]+/32$ ]] || { echo "Missing GatewayCidrs from $network" >&2; return 1; }
        printf '%s\n' ModelEgress=gateway "GatewayAddresses=$gateway_addresses" \
            "ValsSandboxDefaultEgress=${EGRESS_DOMAINS:-github.com,*.jfrog.io},$gateway_cidrs" \
            "GatewayPort=${GATEWAY_PORT:-8080}" "GatewayAdapterSecretArn=$GATEWAY_ADAPTER_SECRET_ARN" \
            "CustomerGatewayUrl=$CUSTOMER_GATEWAY_URL" "CustomerGatewayCidr=$CUSTOMER_GATEWAY_CIDR" \
            "CustomerGatewayPort=${CUSTOMER_GATEWAY_PORT:-443}" "GatewayModels=$GATEWAY_MODELS" \
            "ResponsesUpstreamIssuerUrl=${RESPONSES_UPSTREAM_ISSUER_URL:-}" \
            "ResponsesUpstreamIssuerCidr=${RESPONSES_UPSTREAM_ISSUER_CIDR:-}" \
            "ResponsesUpstreamIssuerPort=${RESPONSES_UPSTREAM_ISSUER_PORT:-443}" \
            "EndpointSecurityGroupId=$endpoint_group" "StoragePrefixListId=$prefix_list"
        gateway_proxy_parameters
    else
        : "${EGRESS_PROXY_CA_SECRET_ARN:?Set EGRESS_PROXY_CA_SECRET_ARN}"
        local proxy_addresses proxy_cidrs sandbox_cidrs=
        proxy_addresses=$(network_input ProxyAddresses EXISTING_PROXY_ADDRESSES) || return
        if uses_existing_network; then
            proxy_cidrs=$(address_cidrs "$proxy_addresses") || return
            sandbox_cidrs=${EXISTING_SANDBOX_CIDRS:?Set EXISTING_SANDBOX_CIDRS for the existing VPC}
            python3 -c 'from ipaddress import IPv4Network; import sys; a, b = map(IPv4Network, sys.argv[1].split(",")); assert not a.overlaps(b) and a.prefixlen > 0 and b.prefixlen > 0' "$sandbox_cidrs" || return
        else
            proxy_cidrs=$(stack_output "$network" ProxyCidrs) || return
        fi
        printf '%s\n' ModelEgress=proxy "ProxyAddresses=$proxy_addresses" \
            "ProxyCidrs=$proxy_cidrs" "ProxySandboxCidrs=$sandbox_cidrs" "EgressProxyCaSecretArn=$EGRESS_PROXY_CA_SECRET_ARN" \
            CustomerProxyUrl= CustomerProxyCidr= CustomerProxyPort=3128
    fi
}

egress_service() {
    [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ] && echo gateway-adapter || echo egress-proxy
}

validate_egress_ceiling() {
    case ${SANDBOX_EGRESS_CEILING:-proxy-only} in
        proxy-only|gateway-only) ;;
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
    local asset_parameters=()
    if [[ ${CELL_SCOPED_ASSET_REPOSITORIES:-0} == 1 ]]; then
        uses_existing_network || { echo "Cell-scoped asset repositories require an existing VPC" >&2; return 1; }
        asset_parameters=(--parameter-overrides "CellRepositoryPrefix=$DEPLOYMENT")
    fi
    mkdir -p "$output"
    aws cloudformation deploy --stack-name "$assets" --template-file "$directory/assets.yaml" --no-fail-on-empty-changeset --tags "${tags[@]}" "${cfn_role[@]}" "${asset_parameters[@]}"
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
                    docker build --target server --platform linux/amd64 -t "$image:$RELEASE" -f "$repository/services/tracker/Dockerfile" "$repository"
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

deploy_network() {
    if uses_existing_network; then
        echo "Do not run deploy-network with an existing VPC" >&2
        return 1
    fi
    validate_egress_ceiling
    ownership
    owned_stack "$network" required >/dev/null || return
    verify_account
    local common=(Deployment="$DEPLOYMENT" Owner="$OWNER" ExpiresOn="$EXPIRES_ON")
    local network_settings
    mapfile -t network_settings < <(network_parameters)
    aws cloudformation deploy --stack-name "$network" --template-file "$directory/scale-network.yaml" --no-fail-on-empty-changeset "${cfn_role[@]}" \
        --parameter-overrides "${common[@]}" InternetAccess="$(internet_access)" "${network_settings[@]}" --tags "${tags[@]}" valkyrie:network-managed=true
}

sandbox_secret_version() {
    local stages
    stages=$(aws secretsmanager describe-secret --secret-id "$VALS_SANDBOX_SECRET_ARN" \
        --query 'VersionIdsToStages' --output json) || return
    python3 -c 'import json, sys
stages = json.loads(sys.argv[1])
if not isinstance(stages, dict):
    sys.exit("Vals Sandbox secret has no AWSCURRENT version")
current = [version for version, labels in stages.items() if isinstance(labels, list) and "AWSCURRENT" in labels]
if len(current) != 1 or not isinstance(current[0], str) or not current[0] or any(character.isspace() for character in current[0]):
    sys.exit("Vals Sandbox secret has no unique AWSCURRENT version")
print(current[0])' "$stages"
}

deploy() {
    local tenant_bucket_scope="${TENANT_BUCKET_SCOPE:-}" effective_identity="${TRACKER_INSTALL_IDENTITY:-}"
    if [[ ! -v TRACKER_INSTALL_IDENTITY && -v TENANT_BUCKET_SCOPE && $tenant_bucket_scope != '*' ]]; then
        if ! effective_identity=$(aws cloudformation describe-stacks --stack-name "$control" \
            --query "Stacks[0].Parameters[?ParameterKey=='InstallIdentityJson'].ParameterValue | [0]" \
            --output text 2>&1); then
            if ! stack_missing "$control" "$effective_identity"; then
                printf '%s\n' "$effective_identity" >&2
                return 1
            fi
            effective_identity=
        fi
    fi
    if [[ -n $effective_identity && $effective_identity != legacy && $effective_identity != None ]]; then
        local saas_multi_org
        saas_multi_org=$(TRACKER_INSTALL_IDENTITY="$effective_identity" python3 - <<'PY'
import json
import os

identity = json.loads(os.environ["TRACKER_INSTALL_IDENTITY"])
print(str(identity.get("saas_multi_org", False)).lower() in {"1", "on", "t", "true", "y", "yes"})
PY
        ) || return
        if [[ $saas_multi_org == True ]]; then
            if [[ -z $tenant_bucket_scope && ( ! -v TENANT_BUCKET_SCOPE || -v TRACKER_INSTALL_IDENTITY ) ]]; then
                if ! tenant_bucket_scope=$(aws cloudformation describe-stacks --stack-name "$control" \
                    --query "Stacks[0].Parameters[?ParameterKey=='TenantBucketScope'].ParameterValue | [0]" \
                    --output text 2>&1); then
                    if [[ $tenant_bucket_scope != "An error occurred (ValidationError) when calling the DescribeStacks operation: Stack with id $control does not exist" ]]; then
                        printf '%s\n' "$tenant_bucket_scope" >&2
                        return 1
                    fi
                    tenant_bucket_scope=
                fi
            fi
            [[ $tenant_bucket_scope == '*' ]] || { echo "Set TENANT_BUCKET_SCOPE=* for SaaS tenant storage" >&2; return 1; }
        fi
    fi
    validate_egress_ceiling
    ownership
    : "${CONFIGURATION_SECRET_ARN:?Set CONFIGURATION_SECRET_ARN}"
    : "${VALS_SANDBOX_SECRET_ARN:?Set VALS_SANDBOX_SECRET_ARN}"
    : "${VALS_SANDBOX_PROBE_IMAGE:?Set VALS_SANDBOX_PROBE_IMAGE}"
    local common=(Deployment="$DEPLOYMENT" Owner="$OWNER" ExpiresOn="$EXPIRES_ON")
    local images=() egress=() egress_output vpc_id vpc_cidr additional_cidrs=0.0.0.0/0 subnets control_group network_mode=managed
    if uses_existing_network; then network_mode=imported; fi
    local listener=(TrackerCertificateArn= TrackerHostname= TrackerPrivateZoneId= ValSmithTaskSecurityGroupId=)
    if [[ -v TRACKER_CERTIFICATE_ARN || -v TRACKER_HOSTNAME || -v TRACKER_PRIVATE_ZONE_ID || -v VALSMITH_TASK_SECURITY_GROUP_ID ]]; then
        [[ $network_mode == imported ]] || { echo "Tracker HTTPS requires imported networking" >&2; return 1; }
        : "${TRACKER_CERTIFICATE_ARN:?Set TRACKER_CERTIFICATE_ARN}"
        : "${TRACKER_HOSTNAME:?Set TRACKER_HOSTNAME}"
        : "${TRACKER_PRIVATE_ZONE_ID:?Set TRACKER_PRIVATE_ZONE_ID}"
        : "${VALSMITH_TASK_SECURITY_GROUP_ID:?Set VALSMITH_TASK_SECURITY_GROUP_ID}"
        local private_zone
        private_zone=$(aws route53 get-hosted-zone --id "$TRACKER_PRIVATE_ZONE_ID" --query 'HostedZone.Config.PrivateZone' --output text) || return
        [[ $private_zone == True ]] || { echo "Tracker HTTPS requires a private hosted zone" >&2; return 1; }
        listener=(TrackerCertificateArn="$TRACKER_CERTIFICATE_ARN" TrackerHostname="$TRACKER_HOSTNAME"
            TrackerPrivateZoneId="$TRACKER_PRIVATE_ZONE_ID" ValSmithTaskSecurityGroupId="$VALSMITH_TASK_SECURITY_GROUP_ID")
    fi
    vpc_id=$(network_input VpcId EXISTING_VPC_ID) || return
    vpc_cidr=$(network_input VpcCidr EXISTING_VPC_CIDR) || return
    if [ "$network_mode" = imported ] && [ -n "${EXISTING_VPC_ADDITIONAL_CIDRS:-}" ]; then
        additional_cidrs=$(additional_vpc_cidrs "$vpc_cidr" "$EXISTING_VPC_ADDITIONAL_CIDRS") || return
    fi
    subnets=$(network_input ControlSubnetIds EXISTING_CONTROL_SUBNET_IDS) || return
    control_group=$(network_input ControlSecurityGroupId EXISTING_CONTROL_SECURITY_GROUP_ID) || return
    if [ "$network_mode" = imported ]; then verify_account; fi
    if [[ $command != up ]]; then require_nitro_cutover || return; fi
    egress_output=$(egress_parameters) || return
    mapfile -t egress <<< "$egress_output"
    mapfile -t images < "$output/images.parameters"
    local identity=()
    if [[ -v TRACKER_INSTALL_IDENTITY ]]; then
        identity=("InstallIdentityJson=$TRACKER_INSTALL_IDENTITY")
    fi
    if [[ -n $tenant_bucket_scope || -v TENANT_BUCKET_SCOPE ]]; then
        identity+=("TenantBucketScope=$tenant_bucket_scope")
    fi
    local dependency_egress=()
    if [[ -v OWN_CONTROL_DEPENDENCY_EGRESS ]]; then
        [[ $OWN_CONTROL_DEPENDENCY_EGRESS == true || $OWN_CONTROL_DEPENDENCY_EGRESS == false ]] || {
            echo "OWN_CONTROL_DEPENDENCY_EGRESS must be true or false" >&2; return 1;
        }
        dependency_egress=("OwnControlDependencyEgress=$OWN_CONTROL_DEPENDENCY_EGRESS")
    fi
    local sandbox_version
    sandbox_version=$(sandbox_secret_version) || return
    aws cloudformation deploy --stack-name "$control" --template-file "$directory/control.yaml" --no-fail-on-empty-changeset --capabilities CAPABILITY_IAM "${cfn_role[@]}" \
        --parameter-overrides "${common[@]}" "${images[@]}" "${boundary[@]}" \
        VpcId="$vpc_id" VpcCidr="$vpc_cidr" AdditionalVpcCidrs="$additional_cidrs" NetworkMode="$network_mode" \
        ControlSubnetIds="$subnets" ControlSecurityGroupId="$control_group" \
        "${egress[@]}" ConfigurationSecretArn="$CONFIGURATION_SECRET_ARN" \
        "${identity[@]}" "${listener[@]}" "${dependency_egress[@]}" \
        ValsSandboxSecretArn="$VALS_SANDBOX_SECRET_ARN" ValsSandboxSecretVersionId="$sandbox_version" \
        ValsSandboxProbeImage="$VALS_SANDBOX_PROBE_IMAGE" \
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
        --command "sh -c 'python /app/health_probe.py 8000 && printf \"\\n%s\\n\" \"$sentinel\"'" 2>&1); then
        printf 'Tracker HTTP health check failed: ECS Exec exited unsuccessfully\n%s\n' "$result" >&2
        return 1
    fi
    if [[ $result == *'Cannot perform start session: EOF'* ]] || \
        ! printf '%s\n' "$result" | tr -d '\r' | grep -Fxq "$sentinel"; then
        printf 'Tracker HTTP health check failed: ECS Exec did not confirm HTTP success\n%s\n' "$result" >&2
        return 1
    fi
    printf '%s\n' "$result"
    sentinel=VALS_SANDBOX_API_AND_ENVD_OK
    if ! result=$(python3 -c 'import os, pty, sys; sys.exit(os.waitstatus_to_exitcode(pty.spawn(sys.argv[1:], stdin_read=lambda _: b"")))' \
        aws ecs execute-command --cluster "$cluster" --task "$task" --container tracker --interactive \
        --command "sh -c 'set -a && . /srv/valkyrie/private/tracker.env && set +a && python -m tracker.local.vals_sandbox_probe && printf \"\\n%s\\n\" \"$sentinel\"'" 2>&1) ||
        [[ $result == *'Cannot perform start session: EOF'* ]] ||
        ! printf '%s\n' "$result" | tr -d '\r' | grep -Fxq "$sentinel"; then
        printf 'Vals Sandbox API and envd probe failed\n' >&2
        return 1
    fi
    printf '%s\n' "$sentinel"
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

scale_control() {
    local output
    output=$(aws cloudformation update-stack --stack-name "$control" --use-previous-template --capabilities CAPABILITY_IAM "${cfn_role[@]}" \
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
    local missing="An error occurred (ValidationError) when calling the DescribeStacks operation: Stack with id $1 does not exist"
    local result=${2#$'\n'}
    [[ $result == "$missing" || $result == "aws: [ERROR]: $missing" ]]
}

require_nitro_cutover() {
    local marker_count
    if ! marker_count=$(aws cloudformation describe-stacks --stack-name "$control" \
        --query "Stacks[0].length(Parameters[?ParameterKey=='SandboxProviderConfig'])" --output text 2>&1); then
        stack_missing "$control" "$marker_count" && return 0
        marker_count=
    fi
    case "$marker_count" in
        0) return 0 ;;
        1) echo "Legacy Nitro control stack detected. Pause submissions, retries and resumes. Drain and clean up with the old release, then rerun." >&2 ;;
        *) echo "Cannot verify the existing control stack for Nitro cutover. Restore CloudFormation read access and rerun." >&2 ;;
    esac
    return 1
}

owned_stack() {
    local result identifier owned adopted_network conflicts
    local fields="StackId,length(not_null(Tags, \`[]\`)[?$ownership_filter])"
    if [[ ${2:-} == inspect ]]; then
        fields+=", Tags[?Key=='valkyrie:legacy-network'].Value | [0],length(not_null(Tags, \`[]\`)[?(Key=='valkyrie:deployment' && Value!='$DEPLOYMENT') || (Key=='valkyrie:managed-by' && Value!='scale')])"
    fi
    if ! result=$(aws cloudformation describe-stacks --stack-name "$1" \
        --query "Stacks[0].[$fields]" --output text 2>&1); then
        stack_missing "$1" "$result" && return 0
        printf '%s\n' "$result" >&2
        return 1
    fi
    IFS=$'\t' read -r identifier owned adopted_network conflicts <<< "$result"
    if [[ ${2:-} == inspect ]]; then
        if [[ -z $identifier || $identifier == None ]]; then
            printf 'Cannot delete: stack identity is unknown for %s.\n' "$1" >&2
            return 1
        fi
        [[ $adopted_network != None ]] || adopted_network=''
        if [[ -n $adopted_network && $conflicts != 0 ]]; then
            printf 'Cannot delete: stack %s has conflicting ownership tags.\n' "$1" >&2
            return 1
        fi
        printf '%s\t%s\t%s\n' "$identifier" "$owned" "$adopted_network"
    elif [[ -n $identifier && $identifier != None && $owned == 2 ]]; then
        printf '%s\n' "$identifier"
    elif [[ ${2:-} == required ]]; then
        printf 'Cannot delete: live stack %s does not have both deployment ownership tags.\n' "$1" >&2
        return 1
    fi
}

delete_stack() {
    local error
    if ! error=$(aws cloudformation describe-stacks --stack-name "$1" 2>&1 >/dev/null); then
        stack_missing "$1" "$error" && return 0
        printf '%s\n' "$error" >&2
        return 1
    fi
    aws cloudformation delete-stack --stack-name "$1" "${cfn_role[@]}" || return
    aws cloudformation wait stack-delete-complete --stack-name "$1"
}

owned_task_family() {
    local family=${1##*/}
    family=${family%:*}
    [[ $family == "$DEPLOYMENT-control" || $family == "$DEPLOYMENT-egress-proxy" || $family == "$DEPLOYMENT-gateway-adapter" ]]
}

deployment_task_definitions() {
    local families family listed definition name owned
    families=$(aws ecs list-task-definition-families --family-prefix "$DEPLOYMENT-" --status ALL --query 'families[]' --output text) || return
    for family in $families; do
        owned_task_family "$family" || continue
        listed=$(aws ecs list-task-definitions --family-prefix "$family" --status "$1" --query 'taskDefinitionArns[]' --output text) || return
        for definition in $listed; do
            name=${definition##*/}
            [[ ${name%:*} == "$family" ]] || continue
            owned=$(aws ecs list-tags-for-resource --resource-arn "$definition" \
                --query "length(not_null(tags, \`[]\`)[?(key=='valkyrie:deployment' && value=='$DEPLOYMENT') || (key=='valkyrie:managed-by' && value=='scale')])" --output text) || return
            if [[ $owned == 2 ]]; then
                printf '%s\n' "$definition"
            elif [[ ${2:-} == audit ]]; then
                printf '%s (not owned, left in place)\n' "$definition"
            fi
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

delete_guardduty_resources() {
    local vpc endpoints groups group attempt interfaces
    local attempts=${TEARDOWN_WAIT_ATTEMPTS:-60}
    vpc=$(stack_output "${1:-$network}" VpcId 2>/dev/null) || return 0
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
    local stack=${1:-$network} vpc groups group interfaces attempt
    local attempts=${TEARDOWN_WAIT_ATTEMPTS:-60}
    [[ $attempts =~ ^[1-9][0-9]*$ ]] || { echo "TEARDOWN_WAIT_ATTEMPTS must be a positive integer" >&2; return 1; }
    if ! vpc=$(stack_output "$stack" VpcId 2>&1); then
        stack_missing "$stack" "$vpc" && return 0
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

deployment_secrets() {
    aws secretsmanager list-secrets --include-planned-deletion \
        --query "SecretList[?length(not_null(Tags, \`[]\`)[?$ownership_filter]) == \`2\`].ARN" --output text
}

deployed_network_mode() {
    local query="Stacks[0].Parameters[?ParameterKey=='NetworkMode'].ParameterValue | [0]"
    local result
    result=$(aws cloudformation describe-stacks --stack-name "$1" --query "$query" --output text) || return
    if [[ $result == None && -n ${2:-} ]]; then result=managed; fi
    case "$result" in
        imported|managed) ;;
        *) printf 'Cannot delete: live control stack %s has no recognized NetworkMode.\n' "$1" >&2; return 1 ;;
    esac
    printf '%s\n' "$result"
}

adopt_legacy_network() {
    local arn=$1 control_id=$2 control_state control_vpc mode_conflicts deployment_matches tag_conflicts protected
    local arn_pattern='^arn:[a-z0-9-]+:cloudformation:([^:]+):([0-9]{12}):stack/([^/]+)/[0-9a-f-]+$'
    if ! [[ $arn =~ $arn_pattern && ${BASH_REMATCH[1]} == "$AWS_REGION" &&
        ${BASH_REMATCH[2]} == "$EXPECTED_ACCOUNT_ID" && ${BASH_REMATCH[3]} == "$network" ]]; then
        echo 'Cannot adopt: specify the exact network stack ARN in the verified account and region.' >&2
        return 1
    fi
    if [[ -z $control_id ]] || uses_existing_network; then
        echo 'Cannot adopt: a live control stack and managed network settings are required.' >&2
        return 1
    fi
    control_state=$(aws cloudformation describe-stacks --stack-name "$control_id" --query \
        "Stacks[0].[Parameters[?ParameterKey=='VpcId'].ParameterValue | [0], length(Parameters[?ParameterKey=='NetworkMode' && ParameterValue!='managed']), length(Parameters[?ParameterKey=='Deployment' && ParameterValue=='$DEPLOYMENT']), length(not_null(Tags, \`[]\`)[?(Key=='valkyrie:deployment' && Value!='$DEPLOYMENT') || (Key=='valkyrie:managed-by' && Value!='scale')]), EnableTerminationProtection]" --output text) || return
    IFS=$'\t' read -r control_vpc mode_conflicts deployment_matches tag_conflicts protected <<< "$control_state"
    if ! [[ $control_vpc =~ ^vpc-[0-9a-f]+$ && $mode_conflicts == 0 && $deployment_matches == 1 && $tag_conflicts == 0 ]]; then
        echo 'Cannot adopt: control stack VPC, network mode or deployment ownership cannot be verified.' >&2
        return 1
    fi
    if [[ $protected != False ]]; then
        echo 'Cannot adopt: control stack termination protection check failed.' >&2
        return 1
    fi
    local network_vpc output_vpc
    network_vpc=$(aws cloudformation describe-stack-resource --stack-name "$arn" --logical-resource-id Vpc \
        --query "[StackResourceDetail] | [?ResourceType=='AWS::EC2::VPC'].PhysicalResourceId | [0]" --output text) || return
    output_vpc=$(stack_output "$arn" VpcId) || return
    if [[ $network_vpc != "$control_vpc" || $output_vpc != "$network_vpc" ]]; then
        echo 'Cannot adopt: control and network do not refer to the VPC owned by the network stack.' >&2
        return 1
    fi
    persist_legacy_stack_tags "$network" "$arn" valkyrie:network-managed true
}

persist_legacy_stack_tags() {
    local stack=$1 arn=$2 marker=$3 value=$4 metadata update
    local capabilities=()
    if [[ $stack == "$control" ]]; then capabilities=(--capabilities CAPABILITY_IAM); fi
    metadata=$(aws cloudformation describe-stacks --stack-name "$stack" \
        --query 'Stacks[0].{Id:StackId,Protected:EnableTerminationProtection,Keys:Parameters[].ParameterKey,Tags:Tags}' --output json) || return
    update=$(python3 -c '
import json, sys
stack = json.load(sys.stdin)
arn, deployment, marker, value = sys.argv[1:]
if not stack or stack["Id"] != arn or stack["Protected"] is not False:
    sys.exit("Cannot adopt: stack ARN or termination protection check failed.")
tags = {entry["Key"]: entry["Value"] for entry in stack["Tags"] or [] if not entry["Key"].startswith("aws:")}
ownership = {"valkyrie:deployment": deployment, "valkyrie:managed-by": "scale", marker: value}
if any(key in tags and tags[key] != value for key, value in ownership.items()):
    sys.exit("Cannot adopt: stack has conflicting ownership tags.")
# CloudFormation propagates stack tags to resources, including secrets. Do not
# add the managed-by cleanup tag to control through this update.
if marker == "valkyrie:legacy-network":
    ownership = {marker: value}
if not ownership.items() <= tags.items():
    tags.update(ownership)
    print(json.dumps({
        "StackName": arn,
        "UsePreviousTemplate": True,
        "Parameters": [{"ParameterKey": key, "UsePreviousValue": True} for key in stack["Keys"] or []],
        "Tags": [{"Key": key, "Value": value} for key, value in tags.items()],
    }))
' "$arn" "$DEPLOYMENT" "$marker" "$value" <<< "$metadata") || return
    if [[ -n $update ]]; then
        aws cloudformation update-stack --cli-input-json "$update" "${capabilities[@]}" "${cfn_role[@]}" >/dev/null || return
        aws cloudformation wait stack-update-complete --stack-name "$arn" || return
    fi
}

adopt_legacy_control_data() {
    local resources database_id key_id database database_arn copies_tags db_conflicts key_conflicts
    resources=$(aws cloudformation describe-stack-resources --stack-name "$1" --query \
        "[(StackResources[?LogicalResourceId=='Database' && ResourceType=='AWS::RDS::DBInstance'].PhysicalResourceId | [0]), (StackResources[?LogicalResourceId=='DataKey' && ResourceType=='AWS::KMS::Key'].PhysicalResourceId | [0])]" --output text) || return
    IFS=$'\t' read -r database_id key_id <<< "$resources"
    if [[ -z $database_id || $database_id == None || -z $key_id || $key_id == None ]]; then
        echo 'Cannot adopt: the control stack does not identify its database and encryption key.' >&2
        return 1
    fi
    database=$(aws rds describe-db-instances --db-instance-identifier "$database_id" --query \
        "DBInstances[0].[DBInstanceArn, CopyTagsToSnapshot, length(not_null(TagList, \`[]\`)[?(Key=='valkyrie:deployment' && Value!='$DEPLOYMENT') || (Key=='valkyrie:managed-by' && Value!='scale')])]" --output text) || return
    IFS=$'\t' read -r database_arn copies_tags db_conflicts <<< "$database"
    key_conflicts=$(aws kms list-resource-tags --key-id "$key_id" --query \
        "length(not_null(Tags, \`[]\`)[?(TagKey=='valkyrie:deployment' && TagValue!='$DEPLOYMENT') || (TagKey=='valkyrie:managed-by' && TagValue!='scale')])" --output text) || return
    if [[ -z $database_arn || $database_arn == None || $copies_tags != True || $db_conflicts != 0 || $key_conflicts != 0 ]]; then
        echo 'Cannot adopt: database snapshot tagging or data resource ownership cannot be verified.' >&2
        return 1
    fi
    aws rds add-tags-to-resource --resource-name "$database_arn" \
        --tags "Key=valkyrie:deployment,Value=$DEPLOYMENT" Key=valkyrie:managed-by,Value=scale || return
    aws kms tag-resource --key-id "$key_id" \
        --tags "TagKey=valkyrie:deployment,TagValue=$DEPLOYMENT" TagKey=valkyrie:managed-by,TagValue=scale
}

delete() {
    local network_mode='' control_id control_stack control_owned assets_id network_id='' network_stack snapshots secrets keys network_delete=false legacy_network=''
    local adopted_network expected_network new_adoption=false
    if (( $# )); then
        if [[ $# != 2 || $1 != --adopt-legacy-network || -z $2 ]]; then
            echo 'Usage: scale.sh delete [--adopt-legacy-network <stack-arn>]' >&2
            return 2
        fi
        legacy_network=$2
    fi
    control_stack=$(owned_stack "$control" inspect) || return
    IFS=$'\t' read -r control_id control_owned adopted_network <<< "$control_stack"
    if [[ -n $legacy_network && -z $adopted_network && -n $control_id ]]; then
        adopt_legacy_network "$legacy_network" "$control_id" || return
        network_mode=managed
        network_id=$legacy_network
        new_adoption=true
    elif [[ -n $control_id ]]; then
        network_mode=$(deployed_network_mode "$control_id" "$adopted_network") || return
        if [[ $control_owned != 2 && -z $adopted_network ]]; then
            printf 'Cannot delete: live control stack %s does not have both deployment ownership tags.\n' "$control" >&2
            return 1
        fi
        if [[ -n $adopted_network && ( $network_mode != managed || ( -n $legacy_network && $legacy_network != "$adopted_network" ) ) ]]; then
            echo 'Cannot delete: the requested network or network mode conflicts with recorded legacy ownership.' >&2
            return 1
        fi
    fi
    if [[ -z $network_mode ]] && uses_existing_network; then
        network_mode=imported
    fi
    assets_id=$(owned_stack "$assets") || return
    if [[ -z $network_id && ( $network_mode != imported || -n $control_id ) ]]; then
        network_id=$(owned_stack "$network") || return
    fi
    expected_network=${adopted_network:-$legacy_network}
    if [[ -n $expected_network && $network_id != "$expected_network" ]]; then
        echo 'Cannot delete: a live control stack or the exact previously adopted network is required.' >&2
        return 1
    fi
    if [[ -n $network_id ]]; then
        local protected managed_marker matching_owner
        network_stack=$(aws cloudformation describe-stacks --stack-name "$network_id" \
            --query "Stacks[0].[EnableTerminationProtection, length(not_null(Tags, \`[]\`)[?$ownership_filter]), length(not_null(Tags, \`[]\`)[?Key=='valkyrie:network-managed' && Value=='true'])]" --output text) || return
        IFS=$'\t' read -r protected matching_owner managed_marker <<< "$network_stack"
        if [[ $matching_owner != 2 ]]; then
            printf 'Cannot delete: network stack %s no longer has both deployment ownership tags.\n' "$network" >&2
            return 1
        fi
        if [[ $protected != True && $protected != False ]]; then
            printf 'Cannot delete: termination protection is unknown for network stack %s.\n' "$network" >&2
            return 1
        fi
        if [[ -n $expected_network && ( $protected != False || $managed_marker != 1 ) ]]; then
            echo 'Cannot delete: legacy network adoption was not persisted on an unprotected stack.' >&2
            return 1
        fi
        if [[ $network_mode == imported && $protected == False ]]; then
            aws cloudformation update-termination-protection --stack-name "$network_id" --enable-termination-protection || return
        elif [[ $protected == False && ( $network_mode == managed || $managed_marker == 1 ) ]]; then
            network_delete=true
        fi
    fi
    if [[ $new_adoption == true ]]; then
        local persisted_id
        adopt_legacy_control_data "$control_id" || return
        persist_legacy_stack_tags "$control" "$control_id" valkyrie:legacy-network "$network_id" || return
        control_stack=$(owned_stack "$control_id" inspect) || return
        IFS=$'\t' read -r persisted_id control_owned adopted_network <<< "$control_stack"
        if [[ $persisted_id != "$control_id" || $adopted_network != "$network_id" ]]; then
            echo 'Cannot delete: legacy ownership was not persisted on the control stack.' >&2
            return 1
        fi
    fi
    if [[ -n $control_id ]]; then delete_stack "$control_id" || return; fi
    snapshots=$(aws rds describe-db-snapshots --snapshot-type manual \
        --query "DBSnapshots[?length(not_null(TagList, \`[]\`)[?$ownership_filter]) == \`2\`].DBSnapshotIdentifier" --output text) || return
    for snapshot in $snapshots; do
        aws rds delete-db-snapshot --db-snapshot-identifier "$snapshot" >/dev/null || return
    done
    local task_definitions definition status
    local selected=()
    local statuses=(ACTIVE)
    if [[ $network_mode != imported ]]; then statuses+=(INACTIVE); fi
    for status in "${statuses[@]}"; do
        task_definitions=$(deployment_task_definitions "$status") || return
        for definition in $task_definitions; do
            if [ "$status" = ACTIVE ]; then aws ecs deregister-task-definition --task-definition "$definition" >/dev/null || return; fi
            if [[ $network_mode != imported ]]; then selected+=("$definition"); fi
        done
    done
    [ "${#selected[@]}" -eq 0 ] || printf '%s\n' "${selected[@]}" | sort -u | xargs -n 10 aws ecs delete-task-definitions --task-definitions >/dev/null || return
    if [ "$network_delete" = true ]; then
        delete_fleets || return
        delete_dynamic_security_groups "$network_id" || return
        delete_guardduty_resources "$network_id" || return
        delete_stack "$network_id" || return
    fi
    if [[ -n $assets_id ]]; then
        local bucket
        bucket=$(stack_output "$assets_id" ArtifactBucket) || return
        [ -z "$bucket" ] || [ "$bucket" = None ] || aws s3 rm "s3://$bucket" --recursive || return
        delete_stack "$assets_id" || return
    fi
    secrets=$(deployment_secrets) || return
    local secret key state
    for secret in $secrets; do
        aws secretsmanager delete-secret --secret-id "$secret" --force-delete-without-recovery >/dev/null || return
    done
    local attempt remaining
    for ((attempt=1; ; attempt++)); do
        remaining=$(deployment_secrets) || return
        [ -n "$remaining" ] || break
        [ "$attempt" -lt "${TEARDOWN_WAIT_ATTEMPTS:-60}" ] || { echo "Timed out waiting for deleted secrets to disappear: $remaining" >&2; return 1; }
        sleep 5
    done
    keys=$(aws resourcegroupstaggingapi get-resources --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" \
        Key=valkyrie:managed-by,Values=scale --resource-type-filters kms --query 'ResourceTagMappingList[].ResourceARN' --output text) || return
    for key in $keys; do
        state=$(aws kms describe-key --key-id "$key" --query KeyMetadata.KeyState --output text) || return
        [ "$state" = PendingDeletion ] || aws kms schedule-key-deletion --key-id "$key" --pending-window-in-days 7 >/dev/null || return
    done
    audit "$network_mode" owned || return
    rm -f "$output"/images.{parameters,release}
}

audit() {
    local network_mode=${1:-}
    local scope=${2:-}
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
        active=$(deployment_task_definitions ACTIVE audit) || return
        if [[ $network_mode == imported ]]; then
            printf '%s\n' "$active"
            return
        fi
        inactive=$(deployment_task_definitions INACTIVE audit) || return
        deleting=$(deployment_task_definitions DELETE_IN_PROGRESS audit) || return
        printf '%s\n' "$active" "$inactive" "$deleting" | sed '/^$/d' | sort -u
    }
    audit_secrets() {
        local listed secret owned
        local matches="starts_with(Name, 'valkyrie/$DEPLOYMENT/')"
        local ownership="length(not_null(Tags, \`[]\`)[?$ownership_filter])"
        listed=$(aws secretsmanager list-secrets --include-planned-deletion \
            --query "SecretList[?$matches || $ownership == \`2\`].[Name,$ownership]" --output text) || return
        while IFS=$'\t' read -r secret owned; do
            [[ -n $secret ]] || continue
            if [[ $owned == 2 ]]; then
                printf '%s\n' "$secret"
            else
                printf '%s (not owned, left in place)\n' "$secret"
            fi
        done <<< "$listed"
    }
    audit_stacks() {
        local stacks arn name
        stacks=$(aws resourcegroupstaggingapi get-resources --resource-type-filters cloudformation:stack \
            --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" Key=valkyrie:managed-by,Values=scale \
            --query 'ResourceTagMappingList[].ResourceARN' --output text) || return
        for arn in $stacks; do
            name=${arn#*:stack/}
            name=${name%%/*}
            if [[ $network_mode != imported || $name != "$network" ]]; then
                printf '%s\n' "$name"
            fi
        done
    }
    audit_repositories() {
        if [[ $scope == owned ]]; then
            aws resourcegroupstaggingapi get-resources --resource-type-filters ecr:repository \
                --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" Key=valkyrie:managed-by,Values=scale \
                --query 'ResourceTagMappingList[].ResourceARN' --output text
        else
            aws ecr describe-repositories --query "repositories[?starts_with(repositoryName, '$DEPLOYMENT')].repositoryName" --output text
        fi
    }
    report stacks audit_stacks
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
    report ecr-repositories audit_repositories
    report s3-buckets aws resourcegroupstaggingapi get-resources --tag-filters Key=valkyrie:deployment,Values="$DEPLOYMENT" --resource-type-filters s3 --query 'ResourceTagMappingList[].ResourceARN' --output text
    report secrets audit_secrets
    report log-groups aws logs describe-log-groups --log-group-name-prefix "/valkyrie/$DEPLOYMENT/" --query 'logGroups[].logGroupName' --output text
    report task-definitions audit_task_definitions
    report ecs-clusters aws ecs describe-clusters --clusters "$DEPLOYMENT-control" --query "clusters[?status!='INACTIVE'].clusterName" --output text
    report kms-keys-enabled audit_keys enabled
    report kms-keys-pending audit_keys pending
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
    if ! uses_existing_network; then
        : "${VPC_CIDR:?Set VPC_CIDR to the approved private range}"
    fi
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
            --tags Key=valkyrie:deployment,Value="$DEPLOYMENT" Key=valkyrie:managed-by,Value=scale \
            Key=valkyrie:owner,Value="$OWNER" Key=valkyrie:expires-on,Value="$EXPIRES_ON") || return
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
            {"MODEL_GATEWAY_URL": url, "SELF_HOSTED_MODEL_GATEWAY_URL": url,
             "MODEL_GATEWAY_API_KEY": root_file.read_text().strip()}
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
        address=$(network_input GatewayAddresses EXISTING_GATEWAY_ADDRESSES) || return
        if uses_existing_network; then
            address_cidrs "$address" >/dev/null || return
        fi
        address=${address%%,*}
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
    local name value entry repository digest
    local -A parameters=()
    local images=()
    [ -r "$output/images.parameters" ] && [ "$(cat "$output/images.release" 2>/dev/null)" = "$RELEASE" ] || return 1
    while IFS='=' read -r name value || [ -n "$name" ]; do
        case "$name" in
            ArtifactBucket|ArtifactKey|ArtifactSha256|RegistryRepositoryPrefix|\
            TrackerImage|ProjectsImage|EgressProxyImage|GatewayAdapterImage) parameters[$name]=$value ;;
            *) return 1 ;;
        esac
    done < "$output/images.parameters" || return 2
    [ -n "${parameters[ArtifactKey]:-}" ] || return 1
    matches_stack_output "$assets" RegistryRepositoryPrefix "${parameters[RegistryRepositoryPrefix]:-}" || return
    matches_stack_output "$assets" ArtifactBucket "${parameters[ArtifactBucket]:-}" || return
    published_asset_exists '404|NotFound|NoSuchKey|NoSuchBucket' aws s3api head-object \
        --bucket "${parameters[ArtifactBucket]}" --key "${parameters[ArtifactKey]}" || return
    images=("TrackerImage TrackerRepository" "ProjectsImage ProjectsRepository" "EgressProxyImage EgressProxyRepository")
    if [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" = gateway-only ] || [ -n "${parameters[GatewayAdapterImage]:-}" ]; then
        images+=("GatewayAdapterImage GatewayAdapterRepository")
    fi
    for entry in "${images[@]}"; do
        read -r name value <<< "$entry"
        [[ ${parameters[$name]:-} =~ ^([^[:space:]@]+)@(sha256:[0-9a-f]{64})$ ]] || return 1
        repository=${BASH_REMATCH[1]}
        digest=${BASH_REMATCH[2]}
        matches_stack_output "$assets" "$value" "$repository" || return
        published_asset_exists 'ImageNotFoundException|RepositoryNotFoundException' aws ecr describe-images \
            --repository-name "${repository#*/}" --image-ids "imageDigest=$digest" || return
    done
}

up() {
    : "${VALS_SANDBOX_SECRET_ARN:?Set VALS_SANDBOX_SECRET_ARN}"
    : "${VALS_SANDBOX_PROBE_IMAGE:?Set VALS_SANDBOX_PROBE_IMAGE}"
    validate_egress_ceiling
    ownership
    preflight
    published || { [ "$?" -eq 1 ] || return 2; publish; }
    if ! uses_existing_network; then
        deploy_network
    fi
    store_secrets
    deploy
    if [ -e "$output/.secrets-changed" ] && [ "${DESIRED_COUNT:-1}" != 0 ]; then
        restart_control
        rm -f "$output/.secrets-changed"
    fi
    printf 'Deployment %s is up. Open the Tracker with: SETTINGS=%s bash %s tracker-tunnel\n' "$DEPLOYMENT" "${SETTINGS:-<settings>}" "$0"
    uses_existing_network || [ -n "${TRANSIT_GATEWAY_ID:-}" ] || [ "${SANDBOX_EGRESS_CEILING:-proxy-only}" != gateway-only ] \
        || printf 'Route %s to VPC %s before the first run.\n' "$CUSTOMER_GATEWAY_CIDR" "$(stack_output "$network" VpcId)"
}

case $command in
    up|publish|stop|start|delete) verify_account ;;
    deploy) if ! uses_existing_network; then verify_account; fi ;;
esac

case $command in
    up) require_nitro_cutover && up ;;
    publish) publish ;;
    deploy-network) deploy_network ;;
    deploy) deploy ;;
    health) health ;;
    tracker-tunnel) tracker_tunnel ;;
    stop) scale_control 0 ;;
    start) scale_control 1; health ;;
    delete) delete "${@:2}" ;;
    audit) if uses_existing_network; then audit imported; else audit; fi ;;
    *) printf 'Unknown command: %s\n' "$command" >&2; exit 2 ;;
esac
