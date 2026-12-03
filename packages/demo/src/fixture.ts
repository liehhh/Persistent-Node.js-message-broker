// Business data for the demo workload. Nothing here knows about broker message IDs,
// delivery IDs, queues, routing, or connections.

export type CsvCell = string | number;

export interface ReportRequested {
  readonly type: "report.requested";
  /** Caller-supplied business identifier. Independent of any future broker ID. */
  readonly jobId: string;
  readonly columns: readonly string[];
  readonly rows: readonly (readonly CsvCell[])[];
}

export class FixtureError extends Error {}

const MAX_JOB_ID_LENGTH = 128;

export function parseReportRequested(value: unknown): ReportRequested {
  if (typeof value !== "object" || value === null) throw new FixtureError("fixture must be an object");
  const v = value as Record<string, unknown>;

  if (v["type"] !== "report.requested") throw new FixtureError('type must be "report.requested"');

  const jobId = v["jobId"];
  if (typeof jobId !== "string" || jobId.length === 0 || jobId.length > MAX_JOB_ID_LENGTH) {
    throw new FixtureError(`jobId must be a string of 1-${MAX_JOB_ID_LENGTH} characters`);
  }
  if (/[\u0000-\u001f\u007f]/.test(jobId)) throw new FixtureError("jobId must not contain control characters");

  const columns = v["columns"];
  if (!Array.isArray(columns) || columns.length === 0 || !columns.every((c) => typeof c === "string")) {
    throw new FixtureError("columns must be a non-empty array of strings");
  }

  const rows = v["rows"];
  if (!Array.isArray(rows)) throw new FixtureError("rows must be an array");
  rows.forEach((row: unknown, i) => {
    if (!Array.isArray(row) || row.length !== columns.length) {
      throw new FixtureError(`rows[${i}] must be an array with ${columns.length} cells`);
    }
    for (const cell of row as unknown[]) {
      const ok = typeof cell === "string" || (typeof cell === "number" && Number.isFinite(cell));
      if (!ok) throw new FixtureError(`rows[${i}] cells must be strings or finite numbers`);
    }
  });

  return { type: "report.requested", jobId, columns, rows } as ReportRequested;
}

/** Deterministic sample: the same job ID always yields the same fixture. */
export function buildSampleFixture(jobId: string): ReportRequested {
  return parseReportRequested({
    type: "report.requested",
    jobId,
    columns: ["order_id", "customer", "region", "amount_eur"],
    rows: [
      [1001, "Acme, Inc.", "EMEA", 1250.5],
      [1002, "Globex", "APAC", 310],
      [1003, 'Initech "East"', "AMER", 87.25],
      [1004, "Umbrella", "EMEA", 4200],
      [1005, "Hooli", "AMER", 15.75],
    ],
  });
}
