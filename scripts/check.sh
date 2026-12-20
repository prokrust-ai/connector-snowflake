#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

# With no arguments, run the complete local suite.
if [ "$#" -eq 0 ]; then set -- rust crds chart reference admission; fi
rust=false crds=false chart=false reference=false admission=false
for check do
    case "$check" in
        syntax) sh -n scripts/check.sh ;;
        rust) rust=true ;;
        crds) crds=true ;;
        chart) chart=true ;;
        reference) reference=true ;;
        admission) admission=true ;;
        *) echo "Unknown check: $check" >&2; exit 2 ;;
    esac
done

if "$rust"; then
    cargo fmt -- --check
    cargo clippy --all-targets --all-features --locked -- -D warnings
    cargo test --all-targets --all-features --locked
fi
if "$crds"; then
    helm lint charts/prokrust-snowflake-crds --strict
    if ! "$reference"; then
        helm template connector-snowflake-crds charts/prokrust-snowflake-crds --namespace connector-check > /dev/null
    fi
fi
if ! "$chart" && ! "$reference" && ! "$admission"; then exit 0; fi

set --
if "$reference"; then set -- --check-reference; fi
if "$admission"; then set -- "$@" --check-admission; fi
output=$(mktemp -d)
trap 'rm -rf "$output"' 0
release=1.0.0-rc.1
image_digest=sha256:1111111111111111111111111111111111111111111111111111111111111111
image="ar.prokrust.io/prokrust/connector-snowflake@$image_digest"
descriptor_digest=$(python3 scripts/package-descriptor.py "$@" --release "$release" \
    --runtime-digest "$image_digest" --controller-digest "$image_digest" --output "$output")
if ! "$chart"; then exit 0; fi

set -- --set-string controllerImage="$image" --set-string runtimeImage="$image" \
    --set-string descriptorDigest="$descriptor_digest"
helm package charts/connector-snowflake --destination "$output" --version "$release" --app-version "$release"
helm lint "$output/connector-snowflake-$release.tgz" --strict "$@"
helm template connector-snowflake "$output/connector-snowflake-$release.tgz" \
    --namespace connector-check "$@" > "$output/controller.yaml"
# Exercise both the opted-in manager policy and its packaged values schema.
helm template connector-snowflake "$output/connector-snowflake-$release.tgz" \
    --namespace connector-check "$@" --set-json 'runtimeServiceAccountManagers={"workspace":["installer"]}' \
    --set-json 'workspaceRbacBindings=["workspace","another"]' > "$output/account-manager.yaml"
grep -Fq '\"workspaceRbacBindings\":[]' "$output/controller.yaml"
grep -Fq '\"workspaceRbacBindings\":[\"workspace\",\"another\"]' "$output/account-manager.yaml"
grep -Fq 'request.userInfo.username in variables.runtimeServiceAccountManagers[request.namespace]' "$output/account-manager.yaml"
if grep -Fq 'variables.runtimeServiceAccountManagers' "$output/controller.yaml"; then
    echo 'manager policy unexpectedly enabled by default' >&2
    exit 1
fi
if helm template connector-snowflake "$output/connector-snowflake-$release.tgz" \
    --namespace connector-check "$@" --set-string runtimeServiceAccountManagers.workspace=installer \
    > "$output/account-manager-invalid.yaml" 2> "$output/account-manager-invalid.log"; then
    echo 'expected a list of exact manager usernames per workspace' >&2
    exit 1
fi
grep -Fq "at '/runtimeServiceAccountManagers/workspace': got string, want array" "$output/account-manager-invalid.log" || {
    cat "$output/account-manager-invalid.log" >&2
    exit 1
}
cmp descriptor/connection-v1.json charts/connector-snowflake/files/registry/connection-v1.json
cmp descriptor/selector-v1.json charts/connector-snowflake/files/registry/selector-v1.json

for mode in federation token; do
    helm template connector-snowflake "$output/connector-snowflake-$release.tgz" --namespace connector-check \
        "$@" -f "examples/install-$mode.yaml" > "$output/$mode.yaml"
    python3 - "$output/$mode.yaml" "examples/retail-$mode.json" <<'PY'
from pathlib import Path
import json, sys
line, = [line for line in Path(sys.argv[1]).read_text().splitlines() if line.lstrip().startswith("settings.json: ")]
settings = json.loads(json.loads(line.split(": ", 1)[1]))
connection = json.loads(Path(sys.argv[2]).read_text())
binding, = settings["providerConfig"]["bindings"]
assert binding["workspace"] == connection["metadata"]["namespace"]
assert binding["spec"] == connection["spec"]
federated = connection["spec"]["authMode"] == "federation"
audience = "https://" + connection["spec"]["accountHost"] if federated else ""
assert settings.get("runtimeSourceTokenAudience", "") == settings["providerConfig"]["audience"] == audience
PY
done
if helm template connector-snowflake "$output/connector-snowflake-$release.tgz" \
    "$@" -f examples/install-federation.yaml --set-json 'runtimeTokenAudiences=[]' > /dev/null 2>&1; then
    echo "expected federation to require explicit token admission" >&2
    exit 1
fi
