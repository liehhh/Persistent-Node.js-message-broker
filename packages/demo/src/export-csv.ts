import { createHash, randomUUID } from "node:crypto";
import { mkdir, rename, rm, writeFile } from "node:fs/promises";
import { basename, join } from "node:path";
import type { CsvCell, ReportRequested } from "./fixture.ts";

/** What a finished export reports. It means only that the CSV file was written. */
export interface ExportWritten {
  readonly path: string;
  readonly rows: number;
  readonly bytes: number;
}

function csvField(cell: CsvCell): string {
  const s = String(cell);
  return /[",\r\n]/.test(s) ? `"${s.replaceAll('"', '""')}"` : s;
}

/** RFC 4180 quoting, "\n" line endings, trailing newline. Pure and deterministic. */
export function toCsv(columns: readonly string[], rows: readonly (readonly CsvCell[])[]): string {
  const lines = [columns, ...rows].map((r) => r.map(csvField).join(","));
  return lines.join("\n") + "\n";
}

/**
 * Safe filename for a job ID: a readable slug plus a hash of the exact ID, so distinct
 * IDs never share a file (even on case-insensitive filesystems) and no ID can escape
 * the output directory or hit a reserved name.
 */
export function exportFileName(jobId: string): string {
  const slug = jobId.replace(/[^A-Za-z0-9_-]+/g, "_").slice(0, 48);
  const hash = createHash("sha256").update(jobId, "utf8").digest("hex").slice(0, 16);
  return `${slug}-${hash}.csv`;
}

/**
 * Writes the report to `<outDir>/<safe name>.csv`. The CSV is built in a uniquely named
 * temporary file in the same directory, then renamed over the final name, so readers see
 * either no file, the previous complete file, or the new complete file. Reprocessing the
 * same job writes the same bytes. This performs no flush (fsync): "written" here means
 * the final file is in place, not that it is crash-durable.
 */
export async function exportReport(job: ReportRequested, outDir: string): Promise<ExportWritten> {
  const csv = toCsv(job.columns, job.rows);
  await mkdir(outDir, { recursive: true });

  const finalPath = join(outDir, exportFileName(job.jobId));
  const tmpPath = join(outDir, `.${basename(finalPath)}.${process.pid}.${randomUUID()}.tmp`);
  try {
    await writeFile(tmpPath, csv, { encoding: "utf8", flag: "wx" });
    await renameWithRetry(tmpPath, finalPath);
  } catch (err) {
    await rm(tmpPath, { force: true });
    throw err;
  }
  return { path: finalPath, rows: job.rows.length, bytes: Buffer.byteLength(csv, "utf8") };
}

// On Windows, replacing a file another process is momentarily touching can fail transiently.
async function renameWithRetry(from: string, to: string): Promise<void> {
  for (let attempt = 0; ; attempt++) {
    try {
      await rename(from, to);
      return;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (attempt >= 5 || (code !== "EPERM" && code !== "EBUSY" && code !== "EACCES")) throw err;
      await new Promise((r) => setTimeout(r, 20 * (attempt + 1)));
    }
  }
}
