import { NextResponse } from "next/server";
import { execFile } from "child_process";
import { mkdir } from "fs/promises";
import path from "path";
import util from "util";
import { heavyJobs, QueueFullError } from "@/lib/job-queue";

const execFileAsync = util.promisify(execFile);

export const runtime = "nodejs";
export const maxDuration = 3600;

const PYTHON_BIN = process.env.PYTHON_BIN || (process.platform === "win32" ? "python" : "python3");
const ENGINE_DIR = process.env.HYPER_ENGINE_DIR || path.join(process.cwd(), "mini-services", "hyper-engine");
const OUTPUT_DIR = process.env.RENDER_OUTPUT_DIR || path.join(process.cwd(), "storage", "renders");

export async function POST(req: Request) {
  try {
    const { videoPath, styleId, outputFileName, brolls } = await req.json();

    if (typeof videoPath !== "string" || typeof styleId !== "string" || !videoPath || !styleId) {
      return NextResponse.json({ error: "Missing videoPath or styleId" }, { status: 400 });
    }

    // Keep only a plain file name so callers cannot write outside the output folder.
    const safeName = path.basename(String(outputFileName || "rendered_video.mp4")).replace(/[^\w.-]/g, "_");
    const outputPath = path.join(OUTPUT_DIR, safeName.endsWith(".mp4") ? safeName : `${safeName}.mp4`);
    await mkdir(OUTPUT_DIR, { recursive: true });

    // Arguments are passed straight to Python without a shell, so user input
    // cannot run extra commands. Rendering waits in the shared job line.
    const { stdout } = await heavyJobs.run(() =>
      execFileAsync(
        PYTHON_BIN,
        [
          path.join(ENGINE_DIR, "render_pipeline.py"),
          videoPath,
          styleId,
          outputPath,
          JSON.stringify(Array.isArray(brolls) ? brolls : []),
        ],
        {
          cwd: ENGINE_DIR,
          env: { ...process.env, PYTHONUNBUFFERED: "1" },
          maxBuffer: 20 * 1024 * 1024,
          timeout: 55 * 60 * 1000,
          killSignal: "SIGKILL",
        }
      )
    );

    return NextResponse.json({
      success: true,
      message: "Render completed successfully",
      path: outputPath,
      log: stdout,
    });
  } catch (error: any) {
    if (error instanceof QueueFullError) {
      return NextResponse.json(
        { error: error.message, busy: true },
        { status: 503, headers: { "Retry-After": String(error.retryAfterSeconds) } }
      );
    }
    console.error("API Render Error:", error);
    return NextResponse.json({ error: error?.stderr || error?.message || "Render failed" }, { status: 500 });
  }
}
