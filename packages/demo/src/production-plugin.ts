// Plugin for the production start command: the visitor walkthrough (/visit) plus, when its credentials are
// configured, the private InterviewerAI job API (/api/v1). Without INTERVIEWER_PRODUCER_TOKEN and
// INTERVIEWER_WORKER_TOKEN this is exactly the visitor plugin.
import type { ManagementPlugin, PluginContext } from "@broker/broker/plugin";
import { createInterviewerPlugin, readInterviewerConfig } from "./interviewer/plugin.ts";
import { createVisitorPlugin } from "./visitor/plugin.ts";

type Handler = ManagementPlugin["handler"];

/** Inside a dispatcher mounted at "/", serves `plugin` under `prefix`, stripping the prefix as Express does for a mount path. */
function route(prefix: string, plugin: ManagementPlugin, req: Parameters<Handler>[0], res: Parameters<Handler>[1], next: Parameters<Handler>[2]): boolean {
  const url = req.url ?? "/";
  if (url !== prefix && !url.startsWith(`${prefix}/`) && !url.startsWith(`${prefix}?`)) return false;
  req.url = url.slice(prefix.length) || "/";
  plugin.handler(req, res, (error) => {
    req.url = url;
    next(error);
  });
  return true;
}

export default async function create(context: PluginContext): Promise<ManagementPlugin> {
  const visitor = createVisitorPlugin(context);
  const config = readInterviewerConfig(process.env, context.log);
  if (config === undefined) return visitor;
  const interviewer = await createInterviewerPlugin(context, config);
  return {
    mountPath: "/",
    handler(req, res, next) {
      if (route("/visit", visitor, req, res, next)) return;
      if (route("/api/v1", interviewer, req, res, next)) return;
      next();
    },
    async close() {
      await Promise.allSettled([visitor.close(), interviewer.close()]);
    },
  };
}
