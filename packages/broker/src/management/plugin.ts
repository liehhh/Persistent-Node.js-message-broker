// Extension seam for the management listener. An operator-supplied module (`--management-plugin`) can
// mount one handler under a path of the same public HTTP origin. The visitor walkthrough uses it.
// Types only: this file has no runtime code.
import type { IncomingMessage, ServerResponse } from "node:http";

export interface PluginContext {
  /** The broker's own TCP listener (loopback). Plugins use the public SDK against it. */
  readonly tcp: { readonly host: string; readonly port: number };
  /** True for an `Origin` header value this listener serves: the configured public origin and the loopback origins. */
  isAllowedOrigin(origin: string | undefined): boolean;
  readonly publicOrigin: string | undefined;
  log(message: string): void;
}

export interface ManagementPlugin {
  /** Path prefix served by `handler`, for example "/visit". Express strips it from `req.url`. */
  readonly mountPath: string;
  handler(req: IncomingMessage, res: ServerResponse, next: (error?: unknown) => void): void;
  /** Called on shutdown, before the broker closes. */
  close(): Promise<void>;
}

export type CreatePlugin = (context: PluginContext) => Promise<ManagementPlugin>;
