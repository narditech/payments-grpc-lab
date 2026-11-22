#!/usr/bin/env bash
# Run after `make up`. Shows idempotency end to end.
set -euo pipefail
API=${API:-http://localhost:8080}
curl -s -X POST $API/accounts -H 'content-type: application/json' -d '{"account_id":"alice","initial":"100.00"}'; echo
curl -s -X POST $API/accounts -H 'content-type: application/json' -d '{"account_id":"bob","initial":"0.00"}'; echo
KEY=$(python3 -c "import uuid;print(uuid.uuid4())")
for i in 1 2 3; do
  echo "--- attempt $i with Idempotency-Key $KEY"
  curl -s -i -X POST $API/payments -H 'content-type: application/json' -H "Idempotency-Key: $KEY" \
       -d '{"from_account":"alice","to_account":"bob","amount":"12.34"}' | grep -E "HTTP/|Idempotent|payment_id"
done
echo "--- balances (alice must be 87.66, not 62.98)"
curl -s $API/accounts/alice; echo
curl -s $API/accounts/bob; echo
