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
const image = "nginx:stable-alpine@sha256:83cc137be6094da4a311e2882a048eb15d463ff06250f4c05dd611d27468bdce";
const service = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/";
const rpc = service + "GetLightdInfo";
const proto = readFileSync(root + "crates/zinder-proto/proto/compat/lightwalletd/service.proto", "utf8");
const methods = [...proto.matchAll(/^\s*rpc (\w+)\(/gm)].map(match => match[1]).filter(name => name !== "Ping");
assert(methods.includes("GetLightdInfo"));
const probes = [];
const calls = [];
let ready = false;
const ops = http.createServer((request, response) => {
  probes.push([request.method, request.url]);
  response.writeHead(request.url === "/status" || ready ? 200 : 503);
  response.end();
});
const reader = http2.createServer((request, response) => {
  calls.push([request.method, request.url, request.headers["x-zinder-client-address"]]);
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
  console.log(`NGINX routed ${methods.length} wallet methods and enforced readiness and client identity.`);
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
