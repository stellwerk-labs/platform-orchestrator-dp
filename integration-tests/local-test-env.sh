#!/usr/bin/env bash
# Source from this directory after generating compose.yaml. Values stay in the
# process environment; do not run with shell tracing enabled.
SERVER_URL="http://$(score-compose resources get-outputs 'dns.default#api-dns' -f '{{ .host }}'):${PUBLIC_PORT:-8080}"
OIDC_SERVER_URL="http://$(score-compose resources get-outputs 'dns.default#platform-orchestrator-dp.dns-oidc' -f '{{ .host }}'):${PUBLIC_PORT:-8080}"
export INTERNAL_CP_URL="http://localhost:${CP_PORT:-8081}"
export INTERNAL_DP_URL="http://localhost:${DP_PORT:-8082}"
export INTERNAL_IAM_URL="http://localhost:${IAM_PORT:-8083}"
DB_CONNECTION_STRING="$(score-compose resources get-outputs 'postgres.default#platform-orchestrator-dp.postgres' -f "host=localhost port=${DATABASE_PORT:-5432} dbname={{ .name }} user={{ .username }} password={{ .password }} connect_timeout=5 sslmode=disable")"
CP_DB_CONNECTION_STRING="$(score-compose resources get-outputs 'postgres.default#platform-orchestrator-cp.postgres' -f "host=localhost port=${DATABASE_PORT:-5432} dbname={{ .name }} user={{ .username }} password={{ .password }} connect_timeout=5 sslmode=disable")"
IAM_DB_CONNECTION_STRING="$(score-compose resources get-outputs 'postgres.default#platform-orchestrator-iam.postgres' -f "host=localhost port=${DATABASE_PORT:-5432} dbname={{ .name }} user={{ .username }} password={{ .password }} connect_timeout=5 sslmode=disable")"
export NATS_URL="nats://localhost:${NATS_PORT:-4222}"
export NATIVE_AGENT_GATEWAY_URL="http://localhost:${NATIVE_GATEWAY_PORT:-8084}/runner-gateway"
# hostaddr gives the commit-loss proxy test its literal loopback endpoint; host=localhost stays for check-test-env.py.
export MODEL_TEST_DB_CONNECTION_STRING="${MODEL_TEST_DB_CONNECTION_STRING:-$DB_CONNECTION_STRING hostaddr=127.0.0.1}"
export OUTCOME_ACK_TEST_NATS_URL="${OUTCOME_ACK_TEST_NATS_URL:-$NATS_URL}"
export COST_POLICY_TEST_VAULT_ADDR="${COST_POLICY_TEST_VAULT_ADDR:-http://localhost:${VAULT_PORT:-8200}}"
export COST_POLICY_TEST_VAULT_TOKEN="${COST_POLICY_TEST_VAULT_TOKEN:-mytoken}"
export RUNNER_TOKEN_SALT='vnXd0Ses8L1X0TGGcp+mf/V8dQs+L4/fWvijORwb7lI='
export TEST_USER_IDENTITY_RECIPIENT='age10hmkvsqfxr5ha05ay6pqj9zdtal7pw7x2r3t4n00rzucc3en3u9q3cycqm'

export SERVER_URL OIDC_SERVER_URL DB_CONNECTION_STRING CP_DB_CONNECTION_STRING IAM_DB_CONNECTION_STRING
