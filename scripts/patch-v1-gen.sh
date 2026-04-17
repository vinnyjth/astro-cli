#!/usr/bin/env bash
# Post-processes astro-client-v1/api.gen.go to work around a spec/oapi-codegen mismatch.
#
# The v1 spec omits `type` from the `required` list on CreateDedicated/Hybrid/Standard
# DeploymentRequest and UpdateDedicatedClusterRequest. oapi-codegen still emits discriminator
# auto-setters that assign a plain string literal ("DEDICATED" / "HYBRID" / "STANDARD") to the
# now-pointer Type/ClusterType field, which does not compile.
#
# Drop those lines — callers are responsible for setting the discriminator value explicitly.
# TODO(v1-migration): remove this script once the upstream v1 spec marks `type` as required on
# those four schemas.

set -euo pipefail

FILE="$(dirname "$0")/../astro-client-v1/api.gen.go"
perl -i -ne 'print unless /^\tv\.(Type|ClusterType) = "(DEDICATED|HYBRID|STANDARD)"$/' "$FILE"
