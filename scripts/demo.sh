#!/usr/bin/env bash
# Demo and end-to-end test of the running stack.
#
# Funds one new account with a deposit, then walks the cases a payments
# system must survive, through the public API of payd only: a provider that
# declines, cannot take the payment, is down, answers too late, sends its
# webhook three times or in the wrong order, takes its word back, reports
# another amount, says nothing, or never finishes. Each case prints one
# line with what was expected and what happened. At the end it prints the
# balances, the ledger check and the payment events on Kafka. The script
# exits non-zero when anything is not as expected.
#
# Each run uses a new account, new idempotency keys and new instrument
# tokens, so it can be repeated against the same stack.
#
#   docker compose up -d --wait
#   scripts/demo.sh
#
# It takes a little longer than PAYD_PAYMENT_DEADLINE (30 seconds in the
# Compose stack), because one case waits for that deadline.
set -euo pipefail

cd "$(dirname "$0")/.."

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

for tool in curl jq docker; do
  command -v "$tool" >/dev/null 2>&1 || fail "$tool is required but was not found. Install $tool and run again."
done

# Read the .env file that Compose reads. A variable that is already set wins,
# as it does for Compose.
if [ -f .env ]; then
  while IFS='=' read -r key value || [ -n "$key" ]; do
    [[ "$key" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] || continue
    # Compose drops quotes around a value.
    case "$value" in
      \"*\") value=${value#\"} value=${value%\"} ;;
      \'*\') value=${value#\'} value=${value%\'} ;;
    esac
    if [ -z "${!key:-}" ]; then
      export "$key=$value"
    fi
  done < .env
fi

PAYD_URL="http://localhost:${PAYD_PORT:-8180}"
PSPGW_URL="http://localhost:${PSPGW_HTTP_PORT:-8181}"
PSPSIM_URL="http://localhost:${PSPSIM_PORT:-8190}"
PAYD_API_TOKEN="${PAYD_API_TOKEN:-demo-payd-token-not-a-secret}"

# How long one payment may take to reach its final state. The slowest
# healthy case (the provider is down, then the next one is tried) takes
# about five seconds.
WAIT_SECONDS="${DEMO_WAIT_SECONDS:-25}"
# How long to wait for the payment that only its deadline ends. Must be
# longer than PAYD_PAYMENT_DEADLINE.
DEADLINE_WAIT_SECONDS="${DEMO_DEADLINE_WAIT_SECONDS:-90}"

RUN_ID="$(date -u +%y%m%d%H%M%S)$(printf '%04d' $((RANDOM % 10000)))"
ACCOUNT_ID="acc_demo_${RUN_ID}"
CURRENCY=EUR

HTTP_STATUS=""
HTTP_BODY=""
PAYMENT_ID=""
PAYMENT_JSON=""
CHECKS=0
FAILURES=0
# What the account must hold, in minor units. Every case moves these
# numbers itself and compares them with what payd answers.
WANT_AVAILABLE=0
WANT_HELD=0

# request METHOD URL [IDEMPOTENCY_KEY] [JSON_BODY] sets HTTP_STATUS and HTTP_BODY.
request() {
  local method=$1 url=$2 key=${3:-} body=${4:-} out
  local args=(-sS --max-time 15 -X "$method" "$url" -H "Authorization: Bearer $PAYD_API_TOKEN" -w '\n%{http_code}')
  if [ -n "$key" ]; then
    args+=(-H "Idempotency-Key: $key")
  fi
  if [ -n "$body" ]; then
    args+=(-H 'Content-Type: application/json' -d "$body")
  fi
  out=$(curl "${args[@]}") || fail "$method $url did not answer"
  HTTP_STATUS=${out##*$'\n'}
  HTTP_BODY=${out%$'\n'*}
}

wait_until_ready() {
  local name=$1 url=$2
  for _ in $(seq 1 30); do
    if curl -fsS --max-time 3 -o /dev/null "$url" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  fail "$name is not ready at $url. Start the stack first: docker compose up -d --wait"
}

# money MINOR prints 12345 as 123.45.
money() {
  printf '%d.%02d' $(($1 / 100)) $(($1 % 100))
}

# check TITLE EXPECTED GOT prints the line of one case and counts it.
check() {
  CHECKS=$((CHECKS + 1))
  if [ "$2" = "$3" ]; then
    printf 'ok    %2d  %-38s expected and got: %s\n' "$CHECKS" "$1" "$3"
  else
    printf 'FAIL  %2d  %-38s expected: %s | got: %s\n' "$CHECKS" "$1" "$2" "$3"
    FAILURES=$((FAILURES + 1))
  fi
}

payment_body() {
  jq -cn --arg account "$ACCOUNT_ID" --arg direction "$1" --argjson amount "$2" --arg currency "$CURRENCY" --arg token "$3" \
    '{account_id: $account, direction: $direction, amount_minor: $amount, currency: $currency, method: "CARD", instrument_token: $token}'
}

# create NUMBER DIRECTION AMOUNT_MINOR SCENARIO starts a payment and sets
# PAYMENT_ID. The scenario is the prefix of the instrument token: it tells
# the fake provider how to behave. See pspsim/README.md.
create() {
  local key="demo-${RUN_ID}-$1"
  request POST "$PAYD_URL/v1/payments" "$key" "$(payment_body "$2" "$3" "tok_${4}_${RUN_ID}_$1")"
  [ "$HTTP_STATUS" = 202 ] || fail "creating payment $key ($2, tok_$4_): expected HTTP 202, got $HTTP_STATUS: $HTTP_BODY"
  PAYMENT_ID=$(jq -r '.id' <<<"$HTTP_BODY")
}

load_payment() {
  request GET "$PAYD_URL/v1/payments/$1"
  [ "$HTTP_STATUS" = 200 ] || fail "reading payment $1: expected HTTP 200, got $HTTP_STATUS: $HTTP_BODY"
  PAYMENT_JSON=$HTTP_BODY
}

# wait_final ID [SECONDS] waits until the payment is final and sets
# PAYMENT_JSON. After the time it returns with the payment as it is, and
# the comparison that follows shows the state it was left in.
wait_final() {
  local deadline=$((SECONDS + ${2:-$WAIT_SECONDS}))
  while :; do
    load_payment "$1"
    case "$(jq -r '.state' <<<"$PAYMENT_JSON")" in
      COMPLETED | FAILED | NEEDS_REVIEW) return 0 ;;
    esac
    [ "$SECONDS" -lt "$deadline" ] || return 0
    sleep 0.5
  done
}

# wait_history ID TYPE waits for a history line of that type.
wait_history() {
  local deadline=$((SECONDS + WAIT_SECONDS))
  while :; do
    load_payment "$1"
    if [ "$(history_count "$2")" -ge 1 ] || [ "$SECONDS" -ge "$deadline" ]; then
      return 0
    fi
    sleep 0.5
  done
}

history_count() {
  jq -r --arg type "$1" '[.history[] | select(.type == $type)] | length' <<<"$PAYMENT_JSON"
}

# outcome prints the payment in PAYMENT_JSON as one phrase:
# "COMPLETED via alpha FAILED (unsupported_instrument), then bravo SUCCEEDED".
outcome() {
  jq -r '
    def code: if .failure_code then " (\(.failure_code))" else "" end;
    "\(.state)\(code) via " + ([.attempts | sort_by(.created_at)[] | "\(.provider) \(.state)\(code)"] | join(", then "))
  ' <<<"$PAYMENT_JSON"
}

# balances prints "available 1000.00, held 0.00" for the account.
balances() {
  local available held
  request GET "$PAYD_URL/v1/accounts/$ACCOUNT_ID/balances"
  [ "$HTTP_STATUS" = 200 ] || fail "reading the balances of $ACCOUNT_ID: expected HTTP 200, got $HTTP_STATUS: $HTTP_BODY"
  available=$(jq -r --arg c "$CURRENCY" '.balances[] | select(.currency == $c) | .available_minor' <<<"$HTTP_BODY")
  held=$(jq -r --arg c "$CURRENCY" '.balances[] | select(.currency == $c) | .held_minor' <<<"$HTTP_BODY")
  echo "available $(money "${available:-0}"), held $(money "${held:-0}")"
}

want_balances() {
  echo "available $(money "$WANT_AVAILABLE"), held $(money "$WANT_HELD")"
}

# metric NAME prints the value of one series of payd, or 0 if it is not there.
metric() {
  local value
  value=$(curl -fsS --max-time 5 "$PAYD_URL/metrics" | awk -v name="$1" '$1 == name { print $2 }') || fail "payd did not answer at /metrics"
  echo "${value:-0}"
}

yes_no() {
  if [ "$1" -ge 1 ]; then echo yes; else echo no; fi
}

# payd answers /readyz before its Kafka consumer has been given its
# partitions. Until then provider events wait in the topic, and payd asks a
# provider for the status of an attempt it has heard nothing about after
# PAYD_STATUS_AFTER, which is three seconds in this stack. A status answer
# that gets ahead of the event changes cases below: it carries no amount,
# so the payment of case 10 would be completed instead of going to review,
# and case 9 can end differently too. That is how the system behaves when
# its consumer is behind; the demo does not hide it, it only starts once
# the consumer is there.
wait_for_consumer() {
  local deadline=$((SECONDS + 60)) assigned
  while :; do
    assigned=$(docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx96m kafka /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server kafka:29092 --describe --group "${PAYD_CONSUMER_GROUP:-payd}" 2>/dev/null |
      awk '$2 == "psp.events.v1" { total++; if ($7 != "-") owned++ } END { if (total > 0 && owned == total) print "yes" }') || true
    if [ "$assigned" = yes ]; then
      return 0
    fi
    [ "$SECONDS" -lt "$deadline" ] || fail "payd's consumer group has no partitions of psp.events.v1 after 60 seconds"
    sleep 1
  done
}

wait_until_ready payd "$PAYD_URL/readyz"
wait_until_ready pspgw "$PSPGW_URL/readyz"
wait_until_ready pspsim "$PSPSIM_URL/healthz"
wait_for_consumer

echo "Account $ACCOUNT_ID, all amounts in $CURRENCY. Routing for a card payment in $CURRENCY: alpha first, then bravo."
echo

# 1
create 01 DEPOSIT 100000 ok
FUNDING_ID=$PAYMENT_ID
FUNDING_BODY=$(payment_body DEPOSIT 100000 "tok_ok_${RUN_ID}_01")
wait_final "$PAYMENT_ID"
WANT_AVAILABLE=$((WANT_AVAILABLE + 100000))
check "deposit of 1000.00" \
  "COMPLETED via alpha SUCCEEDED; $(want_balances)" \
  "$(outcome); $(balances)"

# This one is started now and looked at last: the provider accepts the
# payout and never finishes it. Only the payment's deadline ends it.
create 12 WITHDRAWAL 7000 stuck
STUCK_ID=$PAYMENT_ID
WANT_AVAILABLE=$((WANT_AVAILABLE - 7000))
WANT_HELD=$((WANT_HELD + 7000))

# 2
create 02 WITHDRAWAL 5000 ok
wait_final "$PAYMENT_ID"
WANT_AVAILABLE=$((WANT_AVAILABLE - 5000))
check "withdrawal of 50.00" \
  "COMPLETED via alpha SUCCEEDED; $(want_balances)" \
  "$(outcome); $(balances)"

# 3. The provider refuses the payment itself, so no other provider is
# asked, and the funds held for the withdrawal go back.
create 03 WITHDRAWAL 3000 decline
wait_final "$PAYMENT_ID"
check "withdrawal declined, hold released" \
  "FAILED (insufficient_funds) via alpha FAILED (insufficient_funds); $(want_balances)" \
  "$(outcome); $(balances)"

# 4
create 04 DEPOSIT 2000 unsupported
wait_final "$PAYMENT_ID"
WANT_AVAILABLE=$((WANT_AVAILABLE + 2000))
check "alpha cannot take it, bravo does" \
  "COMPLETED via alpha FAILED (unsupported_instrument), then bravo SUCCEEDED; $(want_balances)" \
  "$(outcome); $(balances)"

# 5. alpha answers 503 four times; that is a "no", so the fallback is safe.
create 05 DEPOSIT 2000 down
wait_final "$PAYMENT_ID"
WANT_AVAILABLE=$((WANT_AVAILABLE + 2000))
check "alpha is down, bravo takes it" \
  "COMPLETED via alpha FAILED (provider_unavailable), then bravo SUCCEEDED; $(want_balances)" \
  "$(outcome); $(balances)"

# 6. alpha takes the payment and does not answer in time. That is not a
# "no": the money may have moved. No second provider is tried; payd asks
# alpha for the status and learns that the payment succeeded.
create 06 DEPOSIT 2000 hang
wait_final "$PAYMENT_ID"
WANT_AVAILABLE=$((WANT_AVAILABLE + 2000))
check "alpha hangs: unknown, then status" \
  "COMPLETED via alpha SUCCEEDED; outcome unknown at first: yes; $(want_balances)" \
  "$(outcome); outcome unknown at first: $(yes_no "$(history_count attempt.unknown)"); $(balances)"

# 7. The same success webhook arrives three times. It settles once.
DUPLICATES_BEFORE=$(metric 'payd_provider_events_total{result="duplicate"}')
create 07 DEPOSIT 2000 dup
wait_final "$PAYMENT_ID"
WANT_AVAILABLE=$((WANT_AVAILABLE + 2000))
dropped=0
deadline=$((SECONDS + WAIT_SECONDS))
while :; do
  dropped=$(awk -v a="$(metric 'payd_provider_events_total{result="duplicate"}')" -v b="$DUPLICATES_BEFORE" 'BEGIN { printf "%d", a - b }')
  if [ "$dropped" -ge 2 ] || [ "$SECONDS" -ge "$deadline" ]; then
    break
  fi
  sleep 0.5
done
check "webhook delivered three times" \
  "COMPLETED via alpha SUCCEEDED; two copies dropped: yes; $(want_balances)" \
  "$(outcome); two copies dropped: $(yes_no $((dropped / 2))); $(balances)"

# 8. "succeeded" arrives before "pending". The late "pending" is written
# down and moves nothing back.
create 08 DEPOSIT 2000 order
wait_final "$PAYMENT_ID"
wait_history "$PAYMENT_ID" provider_event.pending
WANT_AVAILABLE=$((WANT_AVAILABLE + 2000))
check "webhooks in the wrong order" \
  "COMPLETED via alpha SUCCEEDED; late \"pending\" recorded: yes; $(want_balances)" \
  "$(outcome); late \"pending\" recorded: $(yes_no "$(history_count provider_event.pending)"); $(balances)"

# 9. The provider says "succeeded" and then "failed". Nothing is reversed
# by a machine: the contradiction is recorded and counted for a person.
create 09 DEPOSIT 2000 late_fail
wait_final "$PAYMENT_ID"
wait_history "$PAYMENT_ID" provider_event.contradiction
WANT_AVAILABLE=$((WANT_AVAILABLE + 2000))
check "\"failed\" after \"succeeded\"" \
  "COMPLETED via alpha SUCCEEDED; contradiction recorded: yes; $(want_balances)" \
  "$(outcome); contradiction recorded: $(yes_no "$(history_count provider_event.contradiction)"); $(balances)"

# 10. The provider confirms 20.01 for a payment of 20.00. Nothing is
# settled; a person must look.
create 10 DEPOSIT 2000 amount
wait_final "$PAYMENT_ID"
check "provider confirms another amount" \
  "NEEDS_REVIEW via alpha SUCCEEDED; $(want_balances)" \
  "$(outcome); $(balances)"

# 11. The provider succeeds and sends no webhook. payd asks for the status
# after PAYD_STATUS_AFTER.
create 11 DEPOSIT 2000 silent
wait_final "$PAYMENT_ID"
WANT_AVAILABLE=$((WANT_AVAILABLE + 2000))
found_by=$(jq -r '[.history[] | select(.type == "attempt.succeeded") | .detail | select(startswith("status query"))] | length' <<<"$PAYMENT_JSON")
check "no webhook: found by status query" \
  "COMPLETED via alpha SUCCEEDED; found by a status query: yes; $(want_balances)" \
  "$(outcome); found by a status query: $(yes_no "$found_by"); $(balances)"

# 12. The withdrawal started at the top. The provider still says "pending"
# at the deadline, so the payment waits for a person and the funds stay held.
wait_final "$STUCK_ID" "$DEADLINE_WAIT_SECONDS"
check "provider never finishes a payout" \
  "NEEDS_REVIEW via alpha ACCEPTED; $(want_balances)" \
  "$(outcome); $(balances)"

# 13. The first request again, with the same key and body: the stored
# payment comes back and nothing new happens.
request POST "$PAYD_URL/v1/payments" "demo-${RUN_ID}-01" "$FUNDING_BODY"
same=no
if [ "$(jq -r '.id' <<<"$HTTP_BODY" 2>/dev/null)" = "$FUNDING_ID" ]; then
  same=yes
fi
check "same Idempotency-Key, same body" \
  "HTTP 200; the first payment again: yes; $(want_balances)" \
  "HTTP $HTTP_STATUS; the first payment again: $same; $(balances)"

# 14. The same key with another amount is refused.
request POST "$PAYD_URL/v1/payments" "demo-${RUN_ID}-01" "$(payment_body DEPOSIT 100001 "tok_ok_${RUN_ID}_01")"
check "same Idempotency-Key, other body" \
  "HTTP 409 IDEMPOTENCY_CONFLICT; $(want_balances)" \
  "HTTP $HTTP_STATUS $(jq -r '.error.code' <<<"$HTTP_BODY" 2>/dev/null); $(balances)"

# 15. One minor unit more than is available. Held funds do not count.
request POST "$PAYD_URL/v1/payments" "demo-${RUN_ID}-15" "$(payment_body WITHDRAWAL $((WANT_AVAILABLE + 1)) "tok_ok_${RUN_ID}_15")"
check "withdrawal above the balance" \
  "HTTP 422 INSUFFICIENT_FUNDS; $(want_balances)" \
  "HTTP $HTTP_STATUS $(jq -r '.error.code' <<<"$HTTP_BODY" 2>/dev/null); $(balances)"

echo
echo "Balances of $ACCOUNT_ID: $(balances)"

# 16. The sum of all ledger balances of a currency must be zero. payd adds
# them up itself, periodically, and reports the result as a metric.
imbalance=""
deadline=$((SECONDS + WAIT_SECONDS))
while :; do
  imbalance=$(curl -fsS --max-time 5 "$PAYD_URL/metrics" | awk '$1 ~ /^payd_ledger_imbalance_minor\{/ { print $1 " " $2 }' | sort | tr '\n' ';') ||
    fail "payd did not answer at /metrics"
  if [ -n "$imbalance" ] || [ "$SECONDS" -ge "$deadline" ]; then
    break
  fi
  sleep 1
done
nonzero=$(tr ';' '\n' <<<"$imbalance" | awk 'NF == 2 && $2 + 0 != 0' | wc -l | tr -d ' ')
this_currency=$(tr ';' '\n' <<<"$imbalance" | awk -v name="payd_ledger_imbalance_minor{currency=\"$CURRENCY\"}" '$1 == name { print $2 + 0 }')
check "ledger sums to zero" \
  "$CURRENCY imbalance 0; currencies out of balance: 0" \
  "$CURRENCY imbalance ${this_currency:-not reported}; currencies out of balance: $nonzero"

# 17. Every state change of a payment is one event on payments.events.v1,
# written through the outbox. Twelve payments were stored in this run; each
# has "created", "processing" and one final event, numbered 1, 2, 3.
deadline=$((SECONDS + WAIT_SECONDS))
while [ "$(metric payd_outbox_pending | awk '{ printf "%d", $1 }')" -gt 0 ] && [ "$SECONDS" -lt "$deadline" ]; do
  sleep 1
done
events_summary=""
events_total=0
for _ in 1 2 3; do
  # The consumer stops when no record came for five seconds. It is a second
  # Java process in the broker's container, so it gets a small heap.
  records=$(docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx96m kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka:29092 --topic payments.events.v1 --from-beginning --timeout-ms 5000 2>/dev/null || true)
  events_total=$(jq -Rn '[inputs | fromjson?] | length' <<<"$records")
  events_summary=$(jq -Rrn --arg account "$ACCOUNT_ID" '
    [inputs | fromjson? | select(.account_id == $account)]
    # At least once: a copy has the event id of its original. Keep the first.
    | reduce .[] as $e ({seen: {}, out: []};
        if .seen[$e.event_id] then . else .seen[$e.event_id] = true | .out += [$e] end)
    | .out | group_by(.payment_id)
    | {
        events: (map(length) | add // 0),
        payments: length,
        in_order: (length > 0 and (map(
          ([.[].sequence] == [1, 2, 3]) and ([.[0].type, .[1].type] == ["payment.created", "payment.processing"])
        ) | all)),
        last: (map(.[-1].type | sub("^payment\\."; "")) | group_by(.) | map("\(length) \(.[0])") | join(", "))
      }
    | "\(.events) events for \(.payments) payments; each numbered 1, 2, 3 in order: \(if .in_order then "yes" else "no" end); last events: \(.last)"
  ' <<<"$records")
  case "$events_summary" in
    "36 events for 12 payments;"*) break ;;
  esac
  sleep 2
done
check "payment events on Kafka" \
  "36 events for 12 payments; each numbered 1, 2, 3 in order: yes; last events: 9 completed, 1 failed, 2 needs_review" \
  "$events_summary"
echo
echo "Records on payments.events.v1 since the stack started: $events_total"
echo "Payments in NEEDS_REVIEW in the whole system: $(metric payd_payments_needs_review | awk '{ printf "%d", $1 }') (this run left two on purpose; the alert PaymentsNeedReview fires for them)"

echo
if [ "$FAILURES" -gt 0 ]; then
  echo "FAILED: $FAILURES of $CHECKS checks were not as expected."
  exit 1
fi
echo "OK: all $CHECKS checks were as expected."
