#!/bin/sh
# End-to-end demo against the local stack: send an OTP over REST, read the
# code from the fake sender logs, then verify it.
set -eu

API="${API_URL:-http://localhost:${API_HTTP_PORT:-8780}}"
PHONE="+14155550100" # fictional number (555-01xx range)

post() { curl -fsS -X POST "$API$1" -H 'Content-Type: application/json' -d "$2"; }

echo "1. SendOTP    POST $API/v1/otp/send"
response=$(post /v1/otp/send "{\"phone\":\"$PHONE\",\"channel_preference\":\"CHANNEL_SMS\",\"client_id\":\"demo-client\"}")
echo "   response:  $response"
request_id=$(printf %s "$response" | jq -r .requestId)

echo "2. Waiting for the worker to deliver (reading the fake sender logs)"
code=""
for _ in $(seq 1 30); do
  code=$(docker compose logs worker --no-log-prefix 2>/dev/null |
    jq -Rr --arg id "$request_id" 'fromjson? | select(.msg == "fake message sent" and .request_id == $id) | .code' | head -n 1)
  [ -n "$code" ] && break
  sleep 1
done
if [ -z "$code" ]; then
  echo "   the code never showed up in the worker logs" >&2
  exit 1
fi
echo "   code read from logs: $code"

# A wrong code: flip the last digit.
last=$(printf %s "$code" | cut -c6)
if [ "$last" = "9" ]; then flipped=0; else flipped=$((last + 1)); fi
wrong="$(printf %s "$code" | cut -c1-5)$flipped"
echo "3. VerifyOTP with a wrong code ($wrong)"
response=$(post /v1/otp/verify "{\"request_id\":\"$request_id\",\"code\":\"$wrong\"}")
echo "   response:  $response"

echo "4. VerifyOTP with the right code"
result=$(post /v1/otp/verify "{\"request_id\":\"$request_id\",\"code\":\"$code\"}")
echo "   response:  $result"

echo "5. VerifyOTP again with the same code (single use)"
response=$(post /v1/otp/verify "{\"request_id\":\"$request_id\",\"code\":\"$code\"}")
echo "   response:  $response"

if [ "$(printf %s "$result" | jq -r .result)" = "VERIFY_RESULT_OK" ]; then
  echo "DEMO OK"
else
  echo "DEMO FAILED" >&2
  exit 1
fi
