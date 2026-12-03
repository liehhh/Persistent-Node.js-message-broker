// A producer or worker process for the recovery verifier. It does exactly what the verifier tells
// it over IPC, through the production SDK, and reports what the SDK returned. It keeps no
// expectations of its own: the verifier records everything.
//
// Commands (each reply carries the command's `id`):
//   connect {port}                      open an SDK connection
//   setup {routes}                      declare every queue and bind every routing key (producer)
//   publish {routingKey, payload}       -> {kind: "confirmed", messageId, queues} | {kind: "unknown-outcome"} | ...
//   claim {queue}                       -> {kind: "delivery", messageId, deliveryId, payload, redelivered} | {kind: "empty"} | ...
//   ack {queue, deliveryId}             -> {kind: "ack_confirmed"} | {kind: "stale"} | {kind: "unknown-outcome"}
//   exit                                close the connection and leave
import { BrokerClient, ConnectionClosedError } from "@broker/sdk";

interface Command {
  readonly id: number;
  readonly cmd: string;
  readonly [field: string]: unknown;
}

let client: BrokerClient | undefined;
const encoder = new TextEncoder();
const decoder = new TextDecoder();

const connected = (): BrokerClient => {
  if (client === undefined) throw new Error("not connected");
  return client;
};

async function handle(msg: Command): Promise<Record<string, unknown>> {
  switch (msg.cmd) {
    case "connect":
      client = await BrokerClient.connect({ port: msg["port"] as number });
      return { kind: "connected" };
    case "setup": {
      const routes = msg["routes"] as Record<string, string[]>;
      for (const [routingKey, queues] of Object.entries(routes)) {
        for (const queue of queues) {
          await connected().declareQueue(queue);
          await connected().bind({ queue, routingKey });
        }
      }
      return { kind: "ready" };
    }
    case "publish": {
      try {
        const result = await connected().publish({ routingKey: msg["routingKey"] as string, payload: encoder.encode(msg["payload"] as string) });
        return result.kind === "confirmed" ? { kind: "confirmed", messageId: result.messageId, queues: result.queues } : { ...result };
      } catch (err) {
        if (err instanceof ConnectionClosedError) return { kind: "unknown-outcome", outcome: err.outcome };
        throw err;
      }
    }
    case "claim": {
      const result = await connected().claim({ queue: msg["queue"] as string });
      return result.kind === "delivery"
        ? { kind: "delivery", messageId: result.messageId, deliveryId: result.deliveryId, payload: decoder.decode(result.payload), redelivered: result.redelivered }
        : { kind: result.kind };
    }
    case "ack": {
      try {
        const result = await connected().acknowledge({ queue: msg["queue"] as string, deliveryId: msg["deliveryId"] as string });
        return { kind: result.kind };
      } catch (err) {
        if (err instanceof ConnectionClosedError) return { kind: "unknown-outcome", outcome: err.outcome };
        throw err;
      }
    }
    case "exit":
      await client?.close();
      return { kind: "bye" };
    default:
      throw new Error(`unknown command ${msg.cmd}`);
  }
}

process.on("message", (msg: Command) => {
  handle(msg).then(
    (reply) => {
      process.send!({ id: msg.id, ...reply });
      if (msg.cmd === "exit") process.exit(0);
    },
    (err: unknown) => process.send!({ id: msg.id, kind: "error", message: err instanceof Error ? err.message : String(err) }),
  );
});
process.send!({ id: 0, kind: "ready" });
