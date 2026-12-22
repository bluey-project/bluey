// Runs Bluey's GATT checks in Chrome. See README.md
//
// Usage: node run-gatt-test.mjs [--device [NAME]]
//
// This uses a simulated peripheral by default. With --device it connects to a
// nearby device that's running the ios-test-peripheral app. Chrome can list it
// by the name of the device instead of "BlueyTest", in which case give that name.
import { spawn, spawnSync } from "node:child_process";
import { createServer } from "node:http";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { extname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL(".", import.meta.url));
const deviceArg = process.argv.indexOf("--device");
const real = deviceArg !== -1;
const deviceName = process.argv[deviceArg + 1] ?? "BlueyTest";
const chrome = process.env.CHROME ?? [
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "/usr/bin/google-chrome",
  "/usr/bin/chromium",
].find(existsSync);
if (!chrome) throw new Error("Set CHROME to the path of Chrome");

function run(command, ...args) {
  const { status, error } = spawnSync(command, args, { cwd: root, stdio: "inherit" });
  if (error) throw error;
  if (status) process.exit(status);
}
run("cargo", "build", "--target", "wasm32-unknown-unknown");
run("wasm-bindgen", "--target", "web", "--out-dir", "dist-test/pkg",
  "target/wasm32-unknown-unknown/debug/bluey_web_test.wasm");

const types = { ".html": "text/html", ".js": "text/javascript", ".wasm": "application/wasm" };
const files = (path) => path.startsWith("/pkg/") ? join(root, "dist-test", path) : join(root, path);
const server = createServer((request, response) => {
  const { pathname } = new URL(request.url, "http://localhost");
  try {
    const body = readFileSync(files(pathname));
    response.writeHead(200, { "Content-Type": types[extname(pathname)] ?? "text/plain" }).end(body);
  } catch {
    response.writeHead(404).end();
  }
});
await new Promise((resolve) => server.listen(0, "localhost", resolve));

const profile = mkdtempSync(join(tmpdir(), "bluey-web-test-"));
const browser = spawn(chrome, [
  `--user-data-dir=${profile}`, "--remote-debugging-port=0", "--no-first-run",
  "--no-default-browser-check", "--disable-background-timer-throttling",
  "--disable-renderer-backgrounding", "--disable-backgrounding-occluded-windows",
  ...(real ? [] : ["--headless=new"]), "about:blank",
], { stdio: ["ignore", "ignore", "pipe"] });

// Make sure that Chrome never outlives this script, since the page could stay
// connected to the peripheral.
process.on("exit", () => browser.kill("SIGKILL"));
let fail;
const interrupted = new Promise((_, reject) => (fail = reject));
interrupted.catch(() => {});
for (const signal of ["SIGINT", "SIGTERM", "SIGHUP", "SIGALRM"]) {
  process.on(signal, () => fail(new Error(`Interrupted by ${signal}`)));
}

let failed = 0;
try {
  const endpoint = await new Promise((resolve, reject) => {
    let output = "";
    browser.on("exit", () => reject(new Error(`Chrome exited: ${output}`)));
    browser.stderr.on("data", (data) => {
      output += data;
      const match = output.match(/ws:\/\/\S+/);
      if (match) resolve(match[0]);
    });
  });
  const socket = new WebSocket(endpoint);
  await new Promise((resolve) => (socket.onopen = resolve));
  const pending = new Map();
  let nextId = 1;
  let sessionId;
  const listed = new Set();
  const selected = new Set();
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = nextId++;
    pending.set(id, { resolve, reject });
    socket.send(JSON.stringify({ id, method, params, sessionId }));
  });
  socket.onmessage = ({ data }) => {
    const { id, error, result, method, params } = JSON.parse(data);
    if (id) {
      const { resolve, reject } = pending.get(id);
      pending.delete(id);
      error ? reject(new Error(error.message)) : resolve(result);
    } else if (method === "Runtime.consoleAPICalled") {
      const text = params.args.map((arg) => arg.value ?? arg.description).join(" ");
      if (text.startsWith("CHECK ")) console.log(text.slice(6));
      else if (params.type === "error" || process.env.VERBOSE) console.log(text);
    } else if (method === "Runtime.exceptionThrown") {
      fail(new Error(`The page crashed: ${params.exceptionDetails.exception?.description}`));
    } else if (method === "DeviceAccess.deviceRequestPrompted") {
      for (const { name } of params.devices) listed.add(name);
      const device = params.devices.find(({ name }) => name === deviceName);
      // This is sent again each time the list changes
      if (device && !selected.has(params.id)) {
        selected.add(params.id);
        send("DeviceAccess.selectPrompt", { id: params.id, deviceId: device.id })
          .then(() => console.log(`Selected ${device.name}`), fail);
      }
    }
  };

  const { targetInfos } = await send("Target.getTargets");
  const { targetId } = targetInfos.find(({ type }) => type === "page");
  ({ sessionId } = await send("Target.attachToTarget", { targetId, flatten: true }));
  await send("Runtime.enable");
  await send("Page.enable");
  if (real) await send("DeviceAccess.enable");

  const evaluate = async (expression, seconds) => {
    let timer;
    const timeout = new Promise((_, reject) => {
      timer = setTimeout(async () => {
        const isResponsive = await Promise.race([
          send("Runtime.evaluate", { expression: "0" }).then(() => true),
          new Promise((resolve) => setTimeout(resolve, 2000)),
        ]);
        reject(new Error(isResponsive ? "Timed out" : "The page stopped responding"));
      }, seconds * 1000);
    });
    const evaluation = send("Runtime.evaluate", {
      expression, awaitPromise: true, returnByValue: true, userGesture: true,
    });
    const { result, exceptionDetails } = await Promise.race([evaluation, timeout, interrupted])
      .finally(() => clearTimeout(timer));
    if (exceptionDetails) throw new Error(exceptionDetails.exception?.description ?? result.value);
    return result.value;
  };
  const load = async () => {
    const query = real ? "" : "?fake";
    await send("Page.navigate", { url: `http://localhost:${server.address().port}/gatt-test.html${query}` });
    await evaluate("new Promise((done) => { const poll = () => window.bluey ? done() : setTimeout(poll, 50); poll(); })", 20);
  };
  const test = async (name, setup, expression, seconds) => {
    console.log(`${name}:`);
    try {
      await load();
      await evaluate(setup, 5);
      failed += await evaluate(expression, seconds);
    } catch (error) {
      failed++;
      console.log(`FAIL ${error.message}`);
      if (listed.size) console.log(`Chrome listed: ${[...listed].join(", ")}`);
      // The page can't be used again if it's stuck
      if (!error.message.startsWith("Found ")) throw error;
    }
  };

  if (!real) {
    await test("Lost connection", "fakeBluetooth.disconnectAfter = 200", "bluey.run_disconnect_check()", 15);
  }
  await test("GATT checks", "0", "bluey.run_gatt_checks()", 120);
} catch (error) {
  if (!failed) console.log(error.message);
  failed ||= 1;
} finally {
  browser.removeAllListeners("exit");
  const exited = new Promise((resolve) => browser.on("exit", resolve));
  browser.kill();
  const force = setTimeout(() => browser.kill("SIGKILL"), 5000);
  await exited;
  clearTimeout(force);
  rmSync(profile, { recursive: true, force: true, maxRetries: 5 });
  server.close();
}
console.log(failed ? `${failed} failed` : "All passed");
process.exit(failed ? 1 : 0);
