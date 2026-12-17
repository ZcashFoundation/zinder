import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import http from "node:http";
import http2 from "node:http2";
import net from "node:net";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";

const root = fileURLToPath(new URL("../", import.meta.url));
const pinnedImage = "nginx:stable-alpine@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce";
// CI may pull the same pinned image through a Docker Hub mirror, never another digest.
const image = process.env.ZINDER_TEST_NGINX_IMAGE || pinnedImage;
assert(image === pinnedImage || image.endsWith("/library/" + pinnedImage),
  "ZINDER_TEST_NGINX_IMAGE must name " + pinnedImage + " or a registry mirror of it");
const service = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/";
const rpc = service + "GetLightdInfo";
const proto = readFileSync(root + "crates/zinder-proto/proto/compat/lightwalletd/service.proto", "utf8");
const methods = [...proto.matchAll(/^\s*rpc (\w+)\(/gm)].map(match => match[1]).filter(name => name !== "Ping");
assert(methods.includes("GetLightdInfo"));
const probes = [];
const calls = [];
const heldResponses = [];
let ready = false;
let slowProbes = false;
const ops = http.createServer(async (request, response) => {
  probes.push([request.method, request.url]);
  if (slowProbes && request.url === "/readyz") await delay(100);
  response.writeHead(request.url === "/status" || ready ? 200 : 503);
  response.end();
});
const reader = http2.createServer((request, response) => {
  calls.push([request.method, request.url, request.headers["x-zinder-client-address"]]);
  if (request.headers["x-hold"] === "1") {
    heldResponses.push(response);
    return;
  }
  response.writeHead(200, { "content-type": "application/grpc", "grpc-status": "0" });
  response.end(Buffer.alloc(5));
});

async function listen(server) {
  await once(server.listen(0, "127.0.0.1"), "listening");
  return server.address().port;
}

async function connect(port, ca) {
  for (let attempt = 0; ; attempt++) {
    const client = http2.connect(`https://127.0.0.1:${port}`, { ca, servername: "localhost" });
    try {
      await once(client, "connect");
      assert.equal(client.alpnProtocol, "h2");
      return client;
    } catch (error) {
      client.destroy();
      if (error.code !== "ECONNREFUSED" || attempt >= 50) throw error;
      await delay(100);
    }
  }
}

mkdirSync(root + ".tmp", { recursive: true });
const dir = mkdtempSync(root + ".tmp/nginx-");
const tls = dir + "/tls";
let id, client;
try {
  const reservation = net.createServer();
  const port = await listen(reservation);
  const grpcPort = await listen(reader);
  const opsPort = await listen(ops);
  reservation.close();
  execFileSync("python3", [root + "scripts/prepare-wallet-tls-smoke.py", "--output", tls,
    "--port", String(port), "--grpc-port", String(grpcPort), "--ops-port", String(opsPort)]);
  id = execFileSync("docker", ["run", "-d", "--network", "host", "--user", process.getuid() + ":" + process.getgid(),
    "-v", tls + ":/fixture", "--entrypoint", "nginx", image, "-p", "/fixture/", "-c", "nginx.conf",
    "-e", "stderr", "-g", "daemon off;"]).toString().trim();
  client = await connect(port, readFileSync(tls + "/ca.pem"));

  async function check(method, path, status) {
    const request = client.request({ ":authority": "localhost", ":method": method, ":path": path,
      "content-type": "application/grpc", "x-zinder-client-address": "192.0.2.1:1234" });
    request.setTimeout(5000, () => request.destroy(new Error("wallet edge timed out")));
    request.end(method === "POST" ? Buffer.alloc(5) : undefined);
    const [headers] = await once(request, "response");
    assert.equal(headers[":status"], status, method + " " + path);
    request.resume();
    await once(request, "end");
  }

  await check("POST", rpc, 503);
  assert.deepEqual(calls, []);
  await check("GET", "/status", 200);
  ready = true;
  for (const method of methods) await check("POST", service + method, 200);
  await check("OPTIONS", rpc, 200);
  for (const path of ["/readyz", "/metrics", "/_ready", "/status/extra"]) await check("GET", path, 404);
  await check("POST", rpc + "Extra", 404);
  await check("POST", service + "Ping", 404);
  await check("POST", "/status", 404);
  const peer = "127.0.0.1:" + client.socket.localPort;
  assert.deepEqual(calls, [...methods.map(name => ["POST", service + name, peer]), ["OPTIONS", rpc, peer]]);
  assert.deepEqual(probes, [["HEAD", "/readyz"], ["GET", "/status"], ...calls.map(() => ["HEAD", "/readyz"])]);

  // Protective limits: hold 32 RPCs open, refuse the next one, then recover.
  calls.length = 0;
  probes.length = 0;
  const held = [];
  const refused = [];
  slowProbes = true;
  for (let index = 0; index < 32; index++) {
    const request = client.request({ ":authority": "localhost", ":method": "POST", ":path": rpc,
      "content-type": "application/grpc", "x-zinder-client-address": "192.0.2.1:1234", "x-hold": "1" });
    request.on("error", () => {});
    request.on("response", headers => { if (headers[":status"] === 503) refused.push(request); });
    request.end(Buffer.alloc(5));
    held.push(request);
  }
  for (let waited = 0; calls.length + refused.length < 32; waited++) {
    assert(waited < 250, "the reader did not settle the held calls");
    await delay(20);
  }
  assert(calls.length >= 20, `only ${calls.length} streams were admitted`);
  await check("POST", rpc, 503);
  for (const response of heldResponses.splice(0)) {
    response.writeHead(200, { "content-type": "application/grpc", "grpc-status": "0" });
    response.end(Buffer.alloc(5));
  }
  // A held stream may already be refused or reset; dropping it releases the
  // slot without waiting on a stream that will never end cleanly.
  for (const request of held) request.destroy();
  slowProbes = false;
  await delay(200);
  await check("POST", rpc, 200);

  // Rate limit: two waves exceed the burst, then the bucket refills.
  const call = async () => {
    const request = client.request({ ":authority": "localhost", ":method": "POST", ":path": rpc,
      "content-type": "application/grpc", "x-zinder-client-address": "192.0.2.1:1234" });
    request.on("error", () => {});
    request.end(Buffer.alloc(5));
    try {
      const [headers] = await once(request, "response");
      for await (const _chunk of request) { /* drain */ }
      return headers[":status"];
    } catch {
      return "reset";
    }
  };
  // Keep concurrency at the stream limit so every 503 here comes from the
  // request-rate limit, not from limit_conn.
  const burst = [];
  for (let wave = 0; wave < 10; wave++) {
    burst.push(...await Promise.all(Array.from({ length: 32 }, call)));
  }
  assert(burst.includes(503), "the call rate limit must refuse excess calls");
  assert(
    burst.every(status => status === 200 || status === 503),
    `unexpected stream outcome under load: ${burst.filter(status => status !== 200 && status !== 503)}`,
  );
  await delay(2000);
  await check("POST", rpc, 200);
  console.log("NGINX enforced the stream and call limits and recovered.");
} catch (error) {
  if (id) execFileSync("docker", ["logs", id], { stdio: "inherit" });
  throw error;
} finally {
  client?.destroy();
  if (id) execFileSync("docker", ["rm", "-f", id]);
  ops.close();
  reader.close();
  rmSync(dir, { recursive: true });
}
