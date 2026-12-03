# Broker Behavioral Contract (v1)

Status: Step 1 of the project. This document defines **observable behavior only**. It says nothing about file formats, libraries, wire protocol, APIs, or storage algorithms; those are decided in later steps and must satisfy this contract.

Readers: (a) the engineer implementing the broker, (b) the engineer writing tests to break it. Every rule is written so that, for any message at any failure point, both readers can predict the same outcome.

Assumptions that are my choices rather than given requirements are labeled **[Assumption An]** and collected in section 8.

---

## 1. The promise, in plain English

1. If the broker tells a producer **"confirmed"**, the message and the list of queues it was routed to are safely on disk. A broker crash and restart (with the same storage) will not lose it.
2. Every confirmed message is owed to **each queue it was routed to, independently**. A queue's copy is finished only when a worker **acknowledges** it and that acknowledgement is itself safely on disk.
3. Until then, the broker keeps trying to hand that queue's copy to a worker. **A message can be delivered more than once. A worker's side effect can therefore happen more than once.** The broker never promises "exactly once".
4. If a producer doesn't get an answer, the outcome is **unknown**. It is not "failed". The message may be durable and will be delivered; retrying may create a duplicate.
5. The only ordering you can count on is the weak one in section 7.

What the promise depends on is in section 6. What it does **not** cover is in section 9.

---

## 2. Scope

In scope for v1: one broker process; persistent local storage; many producers; many durable queues; many workers per queue. The process may be killed at any instruction and restarted on the same, intact storage.

Out of scope for v1: clustering, replication, recovery from disk loss or corruption, exactly-once delivery, RabbitMQ wire compatibility.

---

## 3. Glossary

Terms are used with exactly these meanings. In particular, **"sent" never means "durable"**.

| Term | Meaning |
|---|---|
| **Producer** | A client that publishes messages. |
| **Worker** | A client that consumes from one queue and acknowledges deliveries. Workers on the same queue compete. |
| **Connection** | One client's live link to the broker. Connections do not survive broker restart. |
| **Publish** | A producer asking the broker to accept a message. |
| **Sent** | Bytes left the client. Says nothing about whether the broker received, recorded, or will deliver the message. |
| **Durable** (durably recorded) | Will survive abrupt termination of the broker process followed by restart on the same storage **[Assumption A1]**. |
| **Confirmed** | The producer received an explicit *confirmed* result for a publish. Only then is the message known to be durable, together with its destination queues. |
| **Message** | The unit a producer publishes. |
| **Message ID** | Broker-assigned identifier, **stable for the life of the message**: same across every queue, every delivery attempt, and every restart. |
| **Matched queues** | The set of queues the broker routes a message to at publish time. Fixed when the message is recorded; queues created or re-bound later do not receive it. How matching works is out of scope for Step 1. |
| **Queue copy** | The obligation to deliver a message to one specific matched queue. A message routed to A and B has two queue copies with independent state. |
| **Dispatch** | The broker assigns a queue copy to a worker and transmits it. Dispatch does **not** complete anything. |
| **Delivery attempt** | One dispatch of one queue copy to one worker connection. |
| **Delivery ID** | Broker-assigned identifier of **one delivery attempt**. Unique, never reused for the life of the storage **[Assumption A2]**. Redelivery of the same message gets a new delivery ID. |
| **Current attempt** | The single delivery attempt that presently owns a queue copy. A queue copy has at most one. |
| **Owner** | The worker connection that received the current attempt. Only the owner, on that same connection, may acknowledge it. |
| **Acknowledge (ack)** | The owner telling the broker that this attempt's work is done. |
| **Ack accepted** | The broker received an ack and it was *valid* (see section 5). Not yet durable. |
| **Ack confirmed** | The worker received an explicit *ack-confirmed* result. The broker sends it only after the completion is durable. |
| **Complete** | A queue copy whose completion is durably recorded. Terminal. Never redelivered. |
| **Unknown outcome** | The client sent a request and lost the connection (or the broker) before any response. The request may or may not have taken effect. **This is not a failure result.** |
| **Unroutable** | Explicit publish result: no queue matched. Definitive; nothing was recorded. |
| **Rejected** | Explicit publish result: the broker refuses, and *knows* it recorded nothing. Definitive. |

Message IDs identify messages; delivery IDs identify attempts. Never use one in place of the other. Two publishes of "the same" payload are two messages with two message IDs (the broker does not deduplicate).

---

## 4. Producer-side behavior

**P1. Confirmation guarantee.** The broker sends *confirmed* only after the message and its full set of matched queues are durable. After *confirmed*, the message survives any number of abrupt restarts until every queue copy is Complete.

**P2. All-or-nothing across queues.** Recording a message for its matched queues is atomic **[Assumption A3]**. After any crash, the message exists for *all* its matched queues or for *none*. There is no state where it exists for A but not B.

**P3. No dispatch before durable.** The broker never dispatches a message that is not yet durable. Consequence: a worker never receives a message that a restart could erase.

**P4. Confirmation is not delivery.** *Confirmed* says nothing about whether any worker has seen, started, or finished the message.

**P5. Unroutable.** If no queue matches, the broker returns *unroutable*. No queue copy exists; no worker will ever see it. It is a definitive answer and is not retried by the broker.

**P6. Rejected vs. unknown.** The broker may return *rejected* only when it is certain nothing was recorded. If it cannot tell (for example a storage write failed midway), it must not send *confirmed* and must not claim *rejected*; it closes the connection, and the producer sees an unknown outcome.

**P7. Unknown outcome.** If the producer's connection drops before it gets any of *confirmed / unroutable / rejected*:
- the message **may** already be durable and will then be delivered normally;
- the message **may** be absent (broker crashed before recording it);
- the producer cannot tell which, and the broker will not tell it later.

Retrying publishes a **new message with a new message ID**. If the first attempt was in fact durable, both copies are delivered. That is a duplicate, and it is the producer's decision to accept. Putting an application-level idempotency key in the payload lets consumers detect it; the broker attaches no meaning to it.

**P8. Unroutable and lost response.** If an *unroutable* response is lost, the producer still sees an unknown outcome, but the message is certainly absent.

---

## 5. Worker-side behavior

**W1. Competing workers.** Within one queue, each queue copy has at most one current attempt at a time, so at most one worker owns it at a time. The broker makes no fairness promise.

**W2. Independent queue copies.** A message routed to A and B is dispatched, redelivered, acknowledged, and completed per queue. An ack in A has no effect on B and vice versa. A worker on A cannot acknowledge B's copy.

**W3. Dispatch is not completion.** After dispatch the queue copy is in flight, not done. It stays in flight until a valid ack is durable, the owner is detected as lost, or the broker restarts.

**W4. Ack validity.** An ack names a delivery ID and arrives on a connection. It is *valid* only if that delivery ID is the current attempt of its queue copy **and** the connection is its owner. A valid ack is the only thing that can move a queue copy toward Complete.

**W5. Ack results.** Every ack that receives a response gets exactly one of:
- **ack-confirmed**: valid, and the completion is now durable.
- **ack-confirmed (duplicate while Completing)**: a second ack for the same current attempt that arrives while the copy is Completing is not an error. It is answered with the same *ack-confirmed* once the completion is durable, and changes nothing.
- **already-complete**: this exact delivery ID's ack was previously made durable. No state change. The broker reports this at least while the owning connection is open **[Assumption A4]**.
- **stale**: the delivery ID is not the current attempt, or the connection is not its owner. **No state change at all**: the queue copy, its current attempt, and its owner are untouched.

**W6. Stale and repeated acks are harmless.** Neither can complete, revoke, or delay a *different* attempt. Example: attempt D1 was revoked and the message reassigned as D2; an ack for D1 is *stale*, and D2 remains in flight and ownable. Stale means "you no longer own this"; it does **not** mean the message was processed by someone else, and does **not** mean the message is lost.

**W7. Ack race rule.** The broker applies acks and disconnect detections for a queue copy in one serial order. An ack processed before the owner's loss is detected is valid; one processed after is stale. The broker may not apply both.

**W8. Ack durability.** The broker sends *ack-confirmed* only after the completion is durable. An ack that is accepted but not yet durable leaves the copy **not Complete**: if the broker dies at that point, the copy is redelivered after restart.

**W9. Unknown ack outcome.** If the worker loses its connection after sending an ack and before a response, it cannot know whether the completion became durable. Both outcomes are possible (section 10, rows F10 and F11), and both are safe: either the copy is Complete, or it is redelivered.

**W10. Worker loss.** When the broker **detects** that a worker connection is gone, every attempt owned by it is revoked: those queue copies return to Ready and become eligible for dispatch to any worker on that queue. The old delivery IDs are dead forever.
- Detection is the broker's act. Until it detects the loss (for example a half-open connection), the copies stay in flight and are not redelivered. **[Assumption A5]**: v1 does not promise any detection time and has no ack timeout; a connected-but-silent worker holds its deliveries indefinitely.
- A worker that was only presumed lost may still be running its handler. It can still finish a side effect for work now owned by someone else. This is the same duplicate as in section 10, row F9.

**W11. Redelivered hint.** Each dispatch carries a `redelivered` indicator. `true` guarantees a previous attempt existed. `false` guarantees nothing (after a broker restart the broker does not know whether an attempt was in progress) **[Assumption A6]**. Workers must not treat `false` as "first time".

**W12. What a worker may conclude.**
- Received a delivery ⇒ the message was already durable at the broker (P3). The producer may or may not have seen *confirmed* (P7).
- Received *ack-confirmed* ⇒ this queue copy is Complete and will never be redelivered. It says nothing about other queues.
- Received nothing after an ack ⇒ unknown (W9).

### What this means for worker authors

Delivery is **at-least-once per queue**. The window in section 10 row F9 cannot be closed by the broker: a worker can complete an external side effect (charge a card, send an email, write a row) and die before its ack is durable, either because the worker crashed, or because the broker crashed or did not record the ack. The broker only knows "no durable ack", so it redelivers. **Worker handlers must be idempotent**, or must deduplicate on message ID (stable across redelivery) with their own durable record. Delivery ID is the wrong key for this because it changes every attempt. The broker offers no help beyond providing the stable message ID and the `redelivered` hint.

---

## 6. Per-queue-copy state table

State belongs to **(message, queue)**, not to the message. A message is finished only when every one of its queue copies is Complete.

| State | Meaning | Visible to | Leaves via |
|---|---|---|---|
| **Unrecorded** | Publish in progress, or publish never durable. Not a stored state: no obligation exists. | Producer sees no result yet | Becomes Ready for *all* matched queues atomically (P2), then *confirmed* is sent. Or vanishes on crash (message absent after restart). |
| **Ready** | Durable, owed, waiting for a worker. | Nobody. Eligible for dispatch if a worker is consuming that queue. | Dispatch, which moves it to In flight. |
| **In flight** | Dispatched; one current attempt (delivery ID D, owner connection C). Not complete. | Worker C | Valid ack accepted ⇒ Completing. Loss of C detected ⇒ Ready. Broker restart ⇒ Ready. |
| **Completing** | A valid ack was accepted, but the completion is not yet durable. Not redispatched while here. | Worker C (still waiting) | Completion becomes durable ⇒ Complete, then *ack-confirmed* is sent. Broker dies first ⇒ Ready after restart. |
| **Complete** | Completion durable. Terminal. | Worker C, via *ack-confirmed* or *already-complete* | Never redelivered. |

| Event | From | To | Notes |
|---|---|---|---|
| Message recorded for its queues | Unrecorded | Ready (all matched queues together) | *confirmed* sent after this. |
| Dispatch | Ready | In flight | New delivery ID. Never before the message is durable (P3). |
| Valid ack accepted | In flight | Completing | Ack was for the current attempt, on the owner's connection. |
| Completion durable | Completing | Complete | Only now may *ack-confirmed* be sent. |
| Owner loss detected | In flight | Ready | Current attempt revoked; old delivery ID is dead. |
| Owner loss detected | Completing | Completing, then Complete | The accepted ack is still honored (W7). The ack-confirmed response will not reach the worker. |
| Broker abrupt restart | In flight, Completing | Ready | Dispatch state is not recovered. |
| Broker abrupt restart | Ready | Ready | |
| Broker abrupt restart | Complete | Complete | Complete survives. |
| Stale or repeated ack | any | unchanged | Response is *stale* or *already-complete*. |

Cross-queue rule: no transition in one queue copy may cause, prevent, or alter any transition in another queue copy of the same message.

---

## 7. Ordering

The weakest promise that keeps v1 useful:

**O1. Enqueue order per queue.** Each queue has an enqueue order, fixed when messages are recorded and unchanged by restart. If publish P1 was **confirmed before** publish P2 was sent, then in every queue they share, P1 precedes P2 in the enqueue order. Nothing is promised for overlapping publishes (from one producer without waiting for confirmation, or from different producers).

**O2. First dispatch follows enqueue order, absent failure.** Within one queue, while no worker has been lost and the broker has not restarted, messages are first dispatched in enqueue order.

**That is all.** Specifically, a consumer must **not** rely on any of the following:
- Order of *completion* or of *processing* with more than one worker. Worker 2 may finish message 2 before worker 1 finishes message 1.
- Order after any redelivery. A redelivered message may arrive after later messages, and later messages may be dispatched while it is outstanding.
- Order across restart.
- Any order across different queues, or across producers.
- Any relation between ack order and dispatch order.

---

## 8. Assumptions (labeled, consequential)

| ID | Assumption | Why it matters |
|---|---|---|
| **A1** | "Durable" means: survives abrupt termination of the broker process and restart on the same storage, **and** the broker only treats data as durable once the storage layer reports it is safely written. Power loss behavior is exactly as good as the storage's own guarantee. | Defines when *confirmed* and *ack-confirmed* may be sent. |
| **A2** | Delivery IDs are unique for the life of the storage (never reused, including across restarts). | Lets a stale ack never be mistaken for a current one. |
| **A3** | Recording a message for all matched queues is atomic. | Prevents "A has it, B lost it" after crash. Simplest consistent choice. |
| **A4** | `already-complete` is guaranteed only while the owning connection is open. Otherwise the broker may answer *stale* instead. Both mean "no state change". | Avoids requiring the broker to remember all past delivery IDs. |
| **A5** | No ack timeout, no promised failure-detection time, no explicit nack or requeue in v1. A worker that cannot finish gives up by disconnecting. | Keeps v1 free of retry and timeout machinery. A half-open connection can hold messages until detected. |
| **A6** | `redelivered=true` guarantees a prior attempt; `false` guarantees nothing. | Avoids requiring a durable record of every dispatch. |
| **A7** | Routing is evaluated once at publish time. Later queue or binding changes do not affect already-recorded messages. | Makes "who is owed this message" a fixed set. |
| **A8** | Queue deletion or purge discards that queue's copies; the broker owes nothing for them. Cross-queue effects are unspecified in v1. | Administrative operations are not part of this contract. |
| **A9** | Message payloads are opaque to the broker. A redelivered message carries a byte-identical payload and the same message ID. | Workers can deduplicate on message ID. |

---

## 9. Limits of the promise

**Eventual delivery.** A confirmed message in a queue is eventually dispatched **if all of these hold**:
1. The broker is running, or is restarted after any crash.
2. On restart, its storage is the same, intact storage (A1). Disk loss is out of scope.
3. At least one worker is connected and consuming that queue, and continues to be able to receive dispatches. With no worker, the message stays Ready and nothing is wrong.
4. The queue still exists (A8).

A confirmed message's queue copy **completes** only if additionally a worker acknowledges it and the broker records that. A worker that always crashes on a particular message causes redelivery indefinitely. v1 has no retry limit, back-off, or dead-letter queue, and therefore no promise that a poison message ever completes.

**Not promised, stated plainly:**
- Exactly-once delivery or exactly-once side effects.
- That an unknown publish outcome resolves in either direction.
- That an unconfirmed message is delivered, or that it is not.
- Deduplication of any kind.
- Any delivery or completion deadline.
- Anything in the out-of-scope list (section 2).

---

## 10. Failure matrix

"Producer / worker can know" is what the *client* can conclude from what it observed. "Broker must do next" is mandatory behavior.

| # | Failure point | Producer / worker can know | Broker must do next |
|---|---|---|---|
| F1 | Producer disconnects before the broker has the full publish | Producer: **unknown outcome**. | Discard the partial publish. Nothing recorded. |
| F2 | Broker crashes after receiving the publish, before it is durable | Producer: **unknown outcome**. Never saw *confirmed*. | After restart the message is absent for all queues (P2). No deliveries ever occur for it. |
| F3 | Message is durable; broker dies or connection drops **before** *confirmed* reaches the producer | Producer: **unknown outcome**. The message **is** durable. | Treat as an ordinary durable message: Ready, dispatch, deliver. Do not retract it because the producer never heard back. The producer's retry is a new message (duplicate). |
| F4 | *Unroutable* result lost in transit | Producer: unknown outcome. (Message is certainly absent.) | Nothing to do. No queue copy exists. |
| F5 | Storage write fails during publish | Producer: *rejected* only if broker is certain nothing was recorded, otherwise unknown outcome. | Never send *confirmed*. If certain nothing was recorded, send *rejected*. Otherwise close the connection. |
| F6 | Broker crashes **after** *confirmed* was sent | Producer: **confirmed**, so the message is durable. | After restart every non-Complete queue copy is Ready and recoverable. |
| F7 | Dispatch lost in transit; worker never received it (connection drops) | Worker: nothing. | On detecting the loss, copy goes In flight ⇒ Ready, then redispatch. |
| F8 | Worker receives the delivery, crashes **before** any side effect | Worker: nothing (it is dead). | On detecting the loss, revoke the attempt, copy ⇒ Ready, redispatch with a new delivery ID. |
| F9 | Worker completes an external side effect, crashes **before sending an ack** | Worker: nothing. The side effect **has happened**. | Identical to F8 because the broker cannot see side effects. Redispatch ⇒ **the side effect can occur again.** |
| F10 | Worker sends ack; broker crashes **before the completion is durable** | Worker: unknown outcome (no *ack-confirmed*). Side effect has happened. | After restart the copy is **Ready**, redispatched. Repeat processing is possible. |
| F11 | Completion is durable; ack-confirmed lost (broker crash or disconnect) | Worker: unknown outcome. | Copy is **Complete** and never redelivered. If the worker is still connected, a repeated ack gets *already-complete* or *stale* (A4). |
| F12 | Worker connection lost while In flight (any reason) | Worker (if reconnected): its old delivery ID is dead. | Revoke, copy ⇒ Ready, redispatch to any worker with a new delivery ID. Old connection can never complete it. |
| F13 | Owner presumed lost, copy reassigned, **old worker still running and later acks the old delivery ID** | Old worker: gets *stale*, so it no longer owns the message. Its side effect may have happened. | Respond *stale*. **No state change.** The current attempt (new delivery ID, new owner) is untouched. |
| F14 | Worker acks the same delivery twice | Second ack: *already-complete* or *stale*. | No state change. No effect on any other attempt. |
| F15 | Worker acks again while the copy is Completing (first ack not yet durable) | Worker: *ack-confirmed* only after durability, or unknown if the broker dies first. | Do not apply a second completion. Answer once durable (W5). If the broker dies first, the copy is Ready after restart. |
| F16 | Broker crashes while a message is routed to A and B, A's completion is durable and B's is not | Worker A: knows only what it observed (*ack-confirmed* or unknown). Worker B: unknown. | After restart, A is **Complete** and is not redelivered. B is **Ready** and is redispatched. B's payload and message ID are unchanged. |
| F17 | Broker restarts while a queue has no workers | Producers: unaffected. | All non-Complete copies are Ready. They wait. |
| F18 | Worker disconnect not yet detected by the broker (half-open connection) | Worker: may think it is connected, may be gone. | Keep the attempt In flight until detection (A5). No redelivery before detection. |
| F19 | Ack arrives on a connection that does not own that delivery ID (for example a reconnected worker with an old ID) | Worker: *stale*. | No state change (W4, W6). |

---

## 11. Acceptance scenarios

Each uses queues that already exist and are durable. "Restart" means the process is killed abruptly and started again on the same storage. "Worker" is always consuming its queue unless stated.

**1. Ordinary publish and acknowledgement**
- *Given* queue Q with worker W1 connected.
- *When* a producer publishes message M routed to Q and receives *confirmed*, W1 receives M with message ID `m1` and delivery ID `d1`, and W1 acknowledges `d1`.
- *Then* W1 receives *ack-confirmed*; the Q copy of M is Complete; M is never dispatched again, including after a restart.

**2. Unroutable publish**
- *Given* no queue matches message U.
- *When* a producer publishes U.
- *Then* the producer receives *unroutable*, no queue copy exists, no worker ever receives U, and a restart does not make it appear.

**3. Loss of a producer confirmation**
- *Given* queue Q with worker W1, and a broker that has durably recorded M.
- *When* the connection to the producer drops before *confirmed* arrives, and the producer then publishes the same payload again as M′.
- *Then* the producer's first attempt was an unknown outcome. M is delivered to W1 (durable, therefore owed). M′ is a separate message with a different message ID and is also delivered. W1 sees the payload twice (a duplicate the producer chose to risk).
- *And given instead* the broker crashed before recording M, *then* after restart M is absent and only M′ is delivered. The producer cannot distinguish these cases.

**4. Worker disconnect before acknowledgement**
- *Given* W1 and W2 on queue Q, and W1 holds delivery `d1` of M, not acknowledged.
- *When* the broker detects W1's disconnect.
- *Then* `d1` is revoked; M's Q copy becomes Ready; M is dispatched to a worker (W2) with a new delivery ID `d2` and the same message ID; `redelivered` is `true`.

**5. Stale acknowledgement after reassignment**
- *Given* the state at the end of scenario 4: `d2` of M is in flight at W2, and W1 has reconnected (or was only presumed lost).
- *When* W1 acknowledges `d1`.
- *Then* W1 receives *stale*; M's Q copy is still In flight with owner W2 and current attempt `d2`; M is not Complete.
- *When* W2 then acknowledges `d2`.
- *Then* W2 receives *ack-confirmed* and the Q copy is Complete. M is not dispatched again.

**6. Abrupt broker restart**
- *Given* queue Q holding confirmed messages M1 (Complete), M2 (In flight at W1, unacknowledged), M3 (Ready, never dispatched).
- *When* the broker is killed and restarted.
- *Then* M1 is not delivered again. M2 and M3 are both Ready and are dispatched once a worker connects, each with a new delivery ID. W1's old connection is gone and its old delivery ID cannot acknowledge anything.

**7. Cross-queue: A complete, B outstanding, broker crash**
- *Given* message M with message ID `m1` was confirmed and routed to queues A and B. Worker WA received M on A and acknowledged it, and WA's completion became durable. Worker WB received M on B but has not acknowledged it.
- *When* the broker crashes and restarts.
- *Then* A's copy of M is Complete and is never redelivered to A. B's copy of M is Ready, and is dispatched to a worker on B with message ID `m1`, an unchanged payload and a new delivery ID. When B's worker acknowledges and it becomes durable, M is finished for both queues.

**8. Side effect then crash before the ack is durable**
- *Given* W1 holds delivery `d1` of M (queue Q) and its handler performs an external side effect (for example, sends an email).
- *When* the broker crashes after W1 sent its ack but before the completion was durable (or W1 crashes before sending it).
- *Then* W1 never gets *ack-confirmed*. After restart (or on detecting W1's loss), M's Q copy is Ready and is dispatched again with a new delivery ID and the same message ID. The side effect can happen a second time. Nothing in the broker is wrong, and a handler that deduplicates on message ID makes the second run harmless.

**9. Crash before a publish is durable**
- *Given* a producer has sent message M and not yet received any result.
- *When* the broker is killed before it has durably recorded M.
- *Then* after restart M exists in no queue; no worker ever receives it; the producer's outcome was unknown, never *confirmed*.

**10. Ack durable, response lost**
- *Given* W1 acknowledged `d1` of M and the completion is durable.
- *When* the broker is killed before *ack-confirmed* reaches W1.
- *Then* after restart M's Q copy is Complete and is not redelivered. W1 saw an unknown outcome and could not tell this case from scenario 8.

**11. Repeated acknowledgement**
- *Given* W1 acknowledged `d1` of M and received *ack-confirmed*, and the connection is still open.
- *When* W1 acknowledges `d1` again.
- *Then* W1 receives *already-complete* (or *stale*, per A4); no state changes; no other message or attempt is affected.

**12. Independent queue copies, competing workers**
- *Given* M routed to queues A and B; A has workers WA1 and WA2; B has WB1.
- *When* M is dispatched.
- *Then* exactly one of WA1/WA2 holds A's attempt and WB1 holds B's, with different delivery IDs and the same message ID. WA1's ack completes only A's copy. If WB1 disconnects before acknowledging, only B's copy returns to Ready and A's stays Complete.

**13. Ordering limits**
- *Given* queue Q with workers W1 and W2; P1 is confirmed, then P2 is published and confirmed.
- *When* no failure occurs.
- *Then* P1 is first-dispatched before P2. *But when* W1's delivery of P1 is lost before acknowledgement, P1 may be redelivered after P2 has been dispatched and acknowledged. Tests must not assert completion order.
