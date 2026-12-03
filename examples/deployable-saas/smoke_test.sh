#!/usr/bin/env bash
set -euo pipefail

BASE="${1:-http://127.0.0.1:8000}"

echo "=== 1. Public health check (no tenant) ==="
curl -fsS -H "Accept: application/json" "$BASE/health" | grep -q '"status":"ok"'
echo "OK"

echo "=== 2. Fail-closed check outside any tenant ==="
curl -fsS -H "Accept: application/json" "$BASE/api/fail-closed-check" | grep -q '"blocked":true'
echo "OK (blocked with NoTenant)"

echo "=== 3. Invalid tenant ID (path traversal) -> 400 ==="
code=$(curl -sS -o /dev/null -w '%{http_code}' -H "Accept: application/json" -H "X-Tenant-ID: ../etc/passwd" "$BASE/api/invoices")
test "$code" = "400"
echo "OK (HTTP 400)"

echo "=== 4. Unknown tenant with auto_create(false) -> 404 ==="
code=$(curl -sS -o /dev/null -w '%{http_code}' -H "Accept: application/json" -H "X-Tenant-ID: ghost-tenant" "$BASE/api/invoices")
test "$code" = "404"
echo "OK (HTTP 404)"

echo "=== 5. Provision tenant 'smoke' -> 201 ==="
code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Accept: application/json" -H "Content-Type: application/json" -d '{"tenant":"smoke"}' "$BASE/api/tenants")
test "$code" = "201"
echo "OK (HTTP 201)"

echo "=== 6. Create invoice in 'smoke' + verify per-tenant unique validation (422) ==="
code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Accept: application/json" -H "Content-Type: application/json" -H "X-Tenant-ID: smoke" -d '{"label":"SMOKE-1","cents":4200}' "$BASE/api/invoices")
test "$code" = "201"
code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Accept: application/json" -H "Content-Type: application/json" -H "X-Tenant-ID: smoke" -d '{"label":"SMOKE-1","cents":9999}' "$BASE/api/invoices")
test "$code" = "422"
echo "OK (201 then 422 duplicate)"

echo "=== 7. Same label 'SMOKE-1' allowed in 'acme' (isolated uniqueness!) ==="
code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Accept: application/json" -H "Content-Type: application/json" -H "X-Tenant-ID: acme" -d '{"label":"SMOKE-1","cents":1500}' "$BASE/api/invoices")
test "$code" = "201"
echo "OK (HTTP 201 in acme)"

echo "=== 8. Dispatch receipt job via TenantQueueMiddleware ==="
curl -fsS -X POST -H "Accept: application/json" -H "X-Tenant-ID: smoke" "$BASE/api/invoices/1/receipt" | grep -q '"receipt_sent":1'
echo "OK (receipt_sent=1)"

echo "=== 9. Tenant-scoped cache isolation ==="
curl -fsS -X POST -H "Accept: application/json" -H "Content-Type: application/json" -H "X-Tenant-ID: smoke" -d '{"value":"smoke-secret"}' "$BASE/api/cache" >/dev/null
curl -fsS -H "Accept: application/json" -H "X-Tenant-ID: smoke" "$BASE/api/cache" | grep -q '"smoke-secret"'
curl -fsS -H "Accept: application/json" -H "X-Tenant-ID: acme" "$BASE/api/cache" | grep -q '"value":null'
echo "OK (cache isolated)"

echo "=== 10. Cleanup 'smoke' tenant ==="
curl -fsS -X DELETE -H "Accept: application/json" "$BASE/api/tenants/smoke" | grep -q '"deleted":"smoke"'
echo "ALL 10 SMOKE TESTS PASSED!"
