#!/usr/bin/env node

import { runCli } from "./cli.js";

function handleOutputError(error: NodeJS.ErrnoException): void {
  if (error.code === "EPIPE") process.exit(0);
  throw error;
}

process.stdout.on("error", handleOutputError);
process.stderr.on("error", handleOutputError);

process.exitCode = await runCli(process.argv.slice(2));
