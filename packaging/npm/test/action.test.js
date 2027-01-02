// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

// The steps of the GitHub Action in action.yml, github-action/main.js and
// github-action/post.js, run as the runner runs them, against a dev binary of
// this release named by EXTENDDB_BINARY:
//   EXTENDDB_BINARY=/path/to/extenddb node test/action.test.js
//
// What is asserted:
//   1. With no binary input, main.js downloads the platform package of this
//      release, checks it against the sha512 that the registry gives, and
//      starts the binary in it. A server on 127.0.0.1 stands in for
//      registry.npmjs.org and serves a package that holds EXTENDDB_BINARY.
//   2. main.js writes the endpoint, the port, the credential and the region
//      to GITHUB_OUTPUT. It writes the same values to GITHUB_ENV, with an
//      empty value for each session token that the job set, and the server's
//      pid, endpoint and log to GITHUB_STATE.
//   3. The server gets none of the job's variables in `hostile` below, and it
//      keeps RUNNER_TRACKING_ID. Linux shows the environment of a process in
//      /proc, so this check runs on Linux only.
//   4. post.js stops the server and prints its log between stop-commands
//      lines.

"use strict";

const assert = require("node:assert");
const { execFile } = require("node:child_process");
const crypto = require("node:crypto");
const fs = require("node:fs");
const http = require("node:http");
const os = require("node:os");
const path = require("node:path");
const { promisify } = require("node:util");
const zlib = require("node:zlib");
const { version } = require("../package.json");

const ACTION = path.join(__dirname, "..", "..", "github-action");

if (!process.env.EXTENDDB_BINARY) {
  console.error("EXTENDDB_BINARY must point at a dev-mode extenddb binary");
  process.exit(2);
}

// One entry of a ustar archive with the two header fields that main.js reads:
// the name, and the size in octal.
function tarEntry(name, data) {
  const header = Buffer.alloc(512);
  header.write(name, 0);
  header.write(data.length.toString(8), 124);
  return Buffer.concat([header, data, Buffer.alloc(Math.ceil(data.length / 512) * 512 - data.length)]);
}

// Run node with `args` and `env`, and resolve with its exit code and output.
const run = (args, env) =>
  promisify(execFile)(process.execPath, args, { env, encoding: "utf8", timeout: 60000 }).then(
    (out) => ({ code: 0, ...out }),
    (err) => err
  );

// The name=value lines that main.js appended to `file`.
function lines(file) {
  const entries = fs.readFileSync(file, "utf8").split("\n").filter(Boolean);
  return Object.fromEntries(entries.map((line) => [line.slice(0, line.indexOf("=")), line.slice(line.indexOf("=") + 1)]));
}

const answers = (endpoint) => fetch(`${endpoint}/health`).then((res) => res.status === 200, () => false);

async function main() {
  const name = process.platform === "win32" ? "extenddb.exe" : "extenddb";
  const tarball = zlib.gzipSync(
    Buffer.concat([
      tarEntry("package/package.json", Buffer.from("{}\n")),
      tarEntry(`package/${name}`, fs.readFileSync(process.env.EXTENDDB_BINARY)),
      Buffer.alloc(1024),
    ]),
    { level: 1 }
  );
  const integrity = `sha512-${crypto.createHash("sha512").update(tarball).digest("base64")}`;
  const metadata = `/@extenddb%2f${process.platform}-${process.arch}/${version}`;
  const requests = [];
  let served = tarball;
  const registry = http.createServer((req, res) => {
    requests.push(req.url);
    if (req.url === metadata) {
      res.end(JSON.stringify({ dist: { tarball: `http://${req.headers.host}/package.tgz`, integrity } }));
    } else if (req.url === "/package.tgz") {
      res.end(served);
    } else {
      res.writeHead(404).end();
    }
  });
  await new Promise((resolve) => registry.listen(0, "127.0.0.1", resolve));
  const origin = `http://127.0.0.1:${registry.address().port}`;

  // The files that the runner reads after the step, and the variables that
  // the server must not get.
  const temp = fs.mkdtempSync(path.join(os.tmpdir(), "extenddb-action-test-"));
  const files = Object.fromEntries(["GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_STATE"].map((f) => [f, path.join(temp, f)]));
  for (const file of Object.values(files)) fs.writeFileSync(file, "");
  const hostile = {
    GITHUB_TOKEN: "token-of-the-job",
    ACTIONS_RUNTIME_TOKEN: "token-of-the-runner",
    INPUT_X: "input-of-another-step",
    AWS_SESSION_TOKEN: "token-of-an-earlier-step",
    AWS_SECURITY_TOKEN: "token-of-an-earlier-step",
    EXTENDDB__SERVER__BIND_ADDR: "0.0.0.0",
  };
  const env = {
    ...process.env,
    ...files,
    ...hostile,
    RUNNER_TEMP: temp,
    RUNNER_TRACKING_ID: "github_action-test",
    "INPUT_EXPORT-ENV": "true",
  };
  // The server's binary can come only from the package that main.js downloads.
  delete env.EXTENDDB_BINARY;
  // main.js fetches from the stand-in in place of registry.npmjs.org.
  const viaStandIn =
    `const realFetch = fetch; globalThis.fetch = (url, options) => ` +
    `realFetch(String(url).replace("https://registry.npmjs.org", ${JSON.stringify(origin)}), options);`;

  let state = {};
  try {
    const started = await run(["-e", `${viaStandIn} require(${JSON.stringify(path.join(ACTION, "main.js"))});`], env);
    state = lines(files.GITHUB_STATE);
    assert.strictEqual(started.code, 0, `main.js failed:\n${started.stdout}${started.stderr}`);
    assert.deepStrictEqual(requests, [metadata, "/package.tgz"], "main.js must download the package");

    const outputs = lines(files.GITHUB_OUTPUT);
    const endpoint = `http://127.0.0.1:${outputs.port}`;
    assert.deepStrictEqual(outputs, {
      endpoint,
      port: outputs.port,
      "access-key-id": "AKIAIOSFODNN7EXAMPLE",
      "secret-access-key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
      region: "us-east-1",
    });
    assert.deepStrictEqual(lines(files.GITHUB_ENV), {
      AWS_ENDPOINT_URL_DYNAMODB: endpoint,
      AWS_ENDPOINT_URL_DYNAMODB_STREAMS: endpoint,
      AWS_ACCESS_KEY_ID: outputs["access-key-id"],
      AWS_SECRET_ACCESS_KEY: outputs["secret-access-key"],
      AWS_REGION: "us-east-1",
      AWS_DEFAULT_REGION: "us-east-1",
      AWS_SESSION_TOKEN: "",
      AWS_SECURITY_TOKEN: "",
    });
    assert.strictEqual(state.endpoint, endpoint);
    assert.ok(await answers(endpoint), "the server must answer on the endpoint that main.js wrote");

    if (process.platform === "linux") {
      const names = fs.readFileSync(`/proc/${state.pid}/environ`, "utf8").split("\0").map((v) => v.split("=")[0]);
      assert.deepStrictEqual(names.filter((n) => n in hostile), [], "the server must not get these variables");
      assert.ok(names.includes("RUNNER_TRACKING_ID"), "the server must keep RUNNER_TRACKING_ID");
    }

    const stopped = await run([path.join(ACTION, "post.js")], {
      ...process.env,
      STATE_pid: state.pid,
      STATE_endpoint: state.endpoint,
      STATE_log: state.log,
    });
    const deadline = Date.now() + 10000;
    while (await answers(endpoint)) {
      assert.ok(Date.now() < deadline, "post.js must stop the server");
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    assert.match(
      stopped.stdout,
      new RegExp(`^::stop-commands::(\\S+)\\n[\\s\\S]*127\\.0\\.0\\.1:${outputs.port}[\\s\\S]*\\n::\\1::\\n::endgroup::$`, "m"),
      "post.js must print the server's log between stop-commands lines"
    );

    // A package whose sha512 is not the one that the registry gives starts nothing.
    served = Buffer.from(tarball);
    served[served.length - 1] ^= 1;
    fs.writeFileSync(files.GITHUB_STATE, "");
    const refused = await run(["-e", `${viaStandIn} require(${JSON.stringify(path.join(ACTION, "main.js"))});`], env);
    assert.strictEqual(refused.code, 1, "main.js must refuse a package with another sha512");
    assert.match(refused.stdout, /^::error::\S+ has sha512-\S+, and the registry gives sha512-/m);
    assert.strictEqual(fs.readFileSync(files.GITHUB_STATE, "utf8"), "", "a refused package must start no server");
  } finally {
    // Kill the server by its pid only while it answers: the system can give
    // the pid of an exited server to another process.
    if (state.pid && (await answers(state.endpoint))) process.kill(Number(state.pid));
    registry.close();
    fs.rmSync(temp, { recursive: true, force: true, maxRetries: 5 });
  }
  console.log("action tests: main.js and post.js passed");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
