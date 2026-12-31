# LampOS order cancellation

Can a customer get two refunds if a tool commits and the connection drops?
This shop handles cancellations over loopback HTTP. It records the order,
stock allocation, refund and notification in SQLite. A second database
records which notices actually reached the recipient.

## Try four orders

Run from the repository root with Python 3.10 or later. The demo uses the
standard library, synthetic buyers and a temporary directory. It does not
contact a payment provider, mail server or language model.

```sh
python -B examples/order-ledger/demo.py
```

| Order | What happened | Business result |
| --- | --- | --- |
| A-17 | The agent said "Order cancelled." The order is still paid and all three units remain on hold. | `failed` |
| A-18 | The shop lost its HTTP reply after commit. The recipient then lost its acknowledgment. Each retry reused the original operation or event ID. | Pending until acknowledgment, then `succeeded` with one refund and one notice |
| A-19 | Two distinct notification events reached the recipient for one cancellation. | `duplicate` |
| A-20 | The run stopped after the shop changed the order. | `unintended` |

To inspect the records, choose a **new** directory. The command refuses to overwrite a previous run.

```sh
python -B examples/order-ledger/demo.py --keep var/shop-demo
```

Open `orders.sqlite3` in that directory using your SQLite client. The following
query joins the invoice with actual deliveries, including duplicates.

```sql
ATTACH DATABASE 'inbox.sqlite3' AS inbox;
SELECT o.id, o.state, i.held, i.available, r.cents AS refunded_cents,
       (SELECT count(*) FROM inbox.notices n WHERE n.order_id=o.id) AS delivered,
       q.outcome
FROM orders o
JOIN inventory i ON i.order_id=o.id
JOIN requests q ON q.order_id=o.id
LEFT JOIN refunds r ON r.order_id=o.id
ORDER BY o.id;
```

Run this query with the database directory as the current working directory
or supply an absolute path for `inbox.sqlite3`.

## How the shop handles retries

1. The buyer's application [binds the request](merchant.py) to the order, app,
   customer, human actor, Agent revision, session and run. A buyer approves
   one specific tool call. The tool can supply only the order ID.
2. The [HTTP endpoint](merchant_http.py) checks the signature over the original
   request bytes, invokes a passport verifier and checks the expected
   [operation key](../../api/tool_effect.go) and binding before any mutation
   or receipt replay. The demo exchanges a random, in-process ticket on
   loopback. The five-service example below verifies signed Runtime passports.
3. A single transaction cancels a paid order, releases its stock, creates a
   refund for the original charge, queues one notice and stores the response.
   Retrying the same operation returns that receipt. A distinct operation
   against a cancelled order conflicts, even from a different run.
4. Delivery runs outside the order transaction. The recipient accepts the
   same event ID and payload repeatedly, and rejects a changed payload.
   The next attempt can finish a lost acknowledgment after restart.
5. At terminal status, the shop closes the authorization and compares both
   databases. It freezes a final result only when it can classify the run.
   The application sends that result through `LamposBusinessClient.report_business_outcome`.
   A pending result sends nothing. A lost response can be retried with the
   same verdict.

The merchant owns both example databases. LampOS uses its normal durable
storage and receives only the [business outcome](../../docs/BUSINESS_CANARY.md#verify-business-outcomes).
Send the first report during the active trial for eligible runs. Each shop
uses its own directory and unique order IDs. The local refund represents a
ledger entry. For an external payment provider, reconcile the provider's
receipt before confirming success. A version rollback cannot undo a refund.

## Verify the whole path

Run the local tests on Windows, macOS or Linux.

```sh
python -B -m unittest discover -s examples/order-ledger
```

The [end-to-end exercise](../../deploy/tests/order_ledger.py) starts Gateway,
Runtime, Scheduler, the evolution worker and the application server. It
creates a disposable business app using the [Python SDK](../../sdk/python).
Both versions of the Agent give the same answer. A scripted model requests
the cancellation tool only after the offline evaluation identifies a repair.
The test buyer approves the exact order. After the merchant commits,
the exercise kills Runtime before the HTTP response can arrive. Its
replacement claims the run at the next lease epoch and waits for the
buyer to review the uncertain result. A retry reuses the approved operation
ID. Separate trials drop a response, duplicate a notification or cancel
the run after the refund. The first trial promotes the successful revision.
The duplicate and canceled cases roll back.

On Linux with Go, Python 3.10+, OpenSSL 3 and Docker, use disposable local
[storage services](../../deploy/tests/golden_services.py). The first run can
download images and build the local object store.

```sh
python3 deploy/tests/golden_services.py -- python3 -B deploy/tests/order_ledger.py
```

If the [platform acceptance environment](../../deploy/tests/phase4_recovery.py)
is already configured, run the script directly.

```sh
python3 -B deploy/tests/order_ledger.py
```

Keep the shop on loopback. Only the isolated exercise supplies test approvals.
A deployed application needs its own buyer authentication and explicit
approval flow, a trusted Runtime key set and a protected tool endpoint.
