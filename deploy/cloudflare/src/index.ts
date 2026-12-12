import { DurableObject } from "cloudflare:workers";

const COMPAT_PORT = 9067;
const OPS_PORT = 9108;
const DEFAULT_INSTANCE_NAME = "testnet-cloudsql-enam";
const DEFAULT_LOCATION_HINT: DurableObjectLocationHint = "enam";
const READYZ_CACHE_TTL_MS = 1000;
const GRPC_HEALTH_CHECK_PATH = "/grpc.health.v1.Health/Check";
const COMPAT_METHOD_PREFIX = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/";
const COMPAT_GET_METHOD_PREFIX = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/Get";

const VALID_LOCATION_HINTS = new Set<DurableObjectLocationHint>([
  "wnam",
  "enam",
  "sam",
  "weur",
  "eeur",
  "apac",
  "apac-ne",
  "apac-se",
  "oc",
  "afr",
  "me",
]);

// Matches production NGINX gateway allowlist (backend.nginx.conf.in).
const ALLOWED_COMPAT_METHODS = new Set([
  "GetLatestBlock",
  "GetBlock",
  "GetBlockNullifiers",
  "GetBlockRange",
  "GetBlockRangeNullifiers",
  "GetTransaction",
  "SendTransaction",
  "GetTaddressTxids",
  "GetTaddressTransactions",
  "GetTaddressBalance",
  "GetTaddressBalanceStream",
  "GetMempoolTx",
  "GetMempoolStream",
  "GetTreeState",
  "GetLatestTreeState",
  "GetSubtreeRoots",
  "GetAddressUtxos",
  "GetAddressUtxosStream",
  "GetLightdInfo",
  "GetStandardFee",
]);

const STARTUP_MAX_ATTEMPTS = 60;
const STARTUP_INITIAL_DELAY_MS = 200;
const STARTUP_MAX_DELAY_MS = 1000;

export interface Env {
  LIGHTWALLETD_CONTAINER: DurableObjectNamespace<ZinderLightwalletContainer>;

  // Worker Durable Object routing configuration (not forwarded to zinder container)
  CONTAINER_INSTANCE_NAME?: string;
  CONTAINER_LOCATION_HINT?: string;

  // Non-secret Zinder configuration (wrangler.jsonc vars)
  ZINDER_DEPLOYMENT__PRESET: string;
  ZINDER_NETWORK__NAME: string;
  ZINDER_STORAGE__ENGINE: string;
  ZINDER_STORAGE__POSTGRES__SSL_MODE: string;
  ZINDER_STORAGE__POSTGRES__MAX_CONNECTIONS: string;
  ZINDER_STORAGE__SEGMENT_STORE__BACKEND: string;
  ZINDER_STORAGE__SEGMENT_STORE__BUCKET: string;
  ZINDER_STORAGE__SEGMENT_STORE__REGION: string;
  ZINDER_STORAGE__SEGMENT_STORE__PREFIX: string;
  ZINDER_NODE__AUTH__METHOD: string;
  ZINDER_NODE__AUTH__USERNAME: string;
  ZINDER_SECURITY__ALLOW_PUBLIC_BIND: string;
  ZINDER_LIGHTWALLETD__LISTEN_ADDR: string;
  ZINDER_LIGHTWALLETD__GRPC_WEB: string;
  ZINDER_LIGHTWALLETD__CORS_ORIGINS: string;
  ZINDER_LIGHTWALLETD__TRUST_CLIENT_ADDRESS_HEADER: string;
  ZINDER_OPS__LISTEN_ADDR: string;

  // Worker secrets (`wrangler secret put`)
  ZINDER_STORAGE__POSTGRES__READ_URL: string;
  ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PEM: string;
  ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT: string;
  ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID: string;
  ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY: string;
  ZINDER_NODE__JSON_RPC_ADDR: string;
  ZINDER_NODE__AUTH__PASSWORD: string;
}

function buildContainerEnv(env: Env): Record<string, string> {
  const candidateEntries: Array<[string, string | undefined]> = [
    ["ZINDER_DEPLOYMENT__PRESET", env.ZINDER_DEPLOYMENT__PRESET],
    ["ZINDER_NETWORK__NAME", env.ZINDER_NETWORK__NAME],
    ["ZINDER_STORAGE__ENGINE", env.ZINDER_STORAGE__ENGINE],
    ["ZINDER_STORAGE__POSTGRES__READ_URL", env.ZINDER_STORAGE__POSTGRES__READ_URL],
    ["ZINDER_STORAGE__POSTGRES__SSL_MODE", env.ZINDER_STORAGE__POSTGRES__SSL_MODE],
    ["ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PEM", env.ZINDER_STORAGE__POSTGRES__SSL_ROOT_CERT_PEM],
    ["ZINDER_STORAGE__POSTGRES__MAX_CONNECTIONS", env.ZINDER_STORAGE__POSTGRES__MAX_CONNECTIONS],
    ["ZINDER_STORAGE__SEGMENT_STORE__BACKEND", env.ZINDER_STORAGE__SEGMENT_STORE__BACKEND],
    ["ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT", env.ZINDER_STORAGE__SEGMENT_STORE__ENDPOINT],
    ["ZINDER_STORAGE__SEGMENT_STORE__BUCKET", env.ZINDER_STORAGE__SEGMENT_STORE__BUCKET],
    ["ZINDER_STORAGE__SEGMENT_STORE__REGION", env.ZINDER_STORAGE__SEGMENT_STORE__REGION],
    ["ZINDER_STORAGE__SEGMENT_STORE__PREFIX", env.ZINDER_STORAGE__SEGMENT_STORE__PREFIX],
    ["ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID", env.ZINDER_STORAGE__SEGMENT_STORE__ACCESS_KEY_ID],
    [
      "ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY",
      env.ZINDER_STORAGE__SEGMENT_STORE__SECRET_ACCESS_KEY,
    ],
    ["ZINDER_NODE__JSON_RPC_ADDR", env.ZINDER_NODE__JSON_RPC_ADDR],
    ["ZINDER_NODE__AUTH__METHOD", env.ZINDER_NODE__AUTH__METHOD],
    ["ZINDER_NODE__AUTH__USERNAME", env.ZINDER_NODE__AUTH__USERNAME],
    ["ZINDER_NODE__AUTH__PASSWORD", env.ZINDER_NODE__AUTH__PASSWORD],
    ["ZINDER_SECURITY__ALLOW_PUBLIC_BIND", env.ZINDER_SECURITY__ALLOW_PUBLIC_BIND],
    ["ZINDER_LIGHTWALLETD__LISTEN_ADDR", env.ZINDER_LIGHTWALLETD__LISTEN_ADDR],
    ["ZINDER_LIGHTWALLETD__GRPC_WEB", env.ZINDER_LIGHTWALLETD__GRPC_WEB],
    ["ZINDER_LIGHTWALLETD__CORS_ORIGINS", env.ZINDER_LIGHTWALLETD__CORS_ORIGINS],
    ["ZINDER_LIGHTWALLETD__TRUST_CLIENT_ADDRESS_HEADER", env.ZINDER_LIGHTWALLETD__TRUST_CLIENT_ADDRESS_HEADER],
    ["ZINDER_OPS__LISTEN_ADDR", env.ZINDER_OPS__LISTEN_ADDR],
  ];

  const containerEnv: Record<string, string> = {};
  for (const [key, value] of candidateEntries) {
    if (typeof value === "string" && value.length > 0) {
      containerEnv[key] = value;
    }
  }
  return containerEnv;
}

function isPublicStatusRequest(request: Request, pathname: string): boolean {
  return (request.method === "GET" || request.method === "HEAD") && pathname === "/status";
}

function isAllowedCompatPath(pathname: string): boolean {
  if (pathname === GRPC_HEALTH_CHECK_PATH) {
    return true;
  }
  if (!pathname.startsWith(COMPAT_METHOD_PREFIX)) {
    return false;
  }
  const method = pathname.slice(COMPAT_METHOD_PREFIX.length);
  return ALLOWED_COMPAT_METHODS.has(method);
}

function buildGrpcWebTrailersFrame(trailerLines: string[]): Uint8Array {
  const encoded = new TextEncoder().encode(trailerLines.join("\r\n") + "\r\n");
  const frame = new Uint8Array(5 + encoded.byteLength);
  frame[0] = 0x80;
  new DataView(frame.buffer).setUint32(1, encoded.byteLength, false);
  frame.set(encoded, 5);
  return frame;
}

function buildUnavailableResponse(request: Request, pathname: string): Response {
  if (request.method === "OPTIONS") {
    return new Response("", { status: 503 });
  }

  const trailerLines = ["grpc-status: 14"];
  const isGetRead = pathname.startsWith(COMPAT_GET_METHOD_PREFIX);
  if (isGetRead) {
    trailerLines.push("grpc-retry-pushback-ms: 250");
  }

  const contentType = (request.headers.get("content-type") ?? "").toLowerCase();
  if (contentType.startsWith("application/grpc-web-text")) {
    const frame = buildGrpcWebTrailersFrame(trailerLines);
    const bodyText = btoa(String.fromCharCode(...frame));
    return new Response(bodyText, {
      status: 200,
      headers: {
        "content-type": "application/grpc-web-text+proto",
        "access-control-allow-origin": "*",
        "access-control-expose-headers": "grpc-status, grpc-message, grpc-retry-pushback-ms",
      },
    });
  }

  if (contentType.startsWith("application/grpc-web")) {
    const frame = buildGrpcWebTrailersFrame(trailerLines);
    return new Response(frame, {
      status: 200,
      headers: {
        "content-type": "application/grpc-web+proto",
        "access-control-allow-origin": "*",
        "access-control-expose-headers": "grpc-status, grpc-message, grpc-retry-pushback-ms",
      },
    });
  }

  const headers = new Headers({
    "content-type": "application/grpc",
    "grpc-status": "14",
  });
  if (isGetRead) {
    headers.set("grpc-retry-pushback-ms", "250");
  }
  return new Response("", { status: 200, headers });
}

function toContainerHttpUrl(requestUrl: URL): string {
  const containerUrl = new URL(requestUrl.toString());
  containerUrl.protocol = "http:";
  return containerUrl.toString();
}

function withForwardedClientAddress(request: Request, requestUrl: URL): Request {
  const headers = new Headers(request.headers);
  headers.delete("forwarded");
  headers.delete("x-forwarded-for");
  headers.delete("x-real-ip");
  headers.delete("x-zinder-client-address");
  const cfConnectingIp = request.headers.get("cf-connecting-ip")?.trim();
  if (cfConnectingIp && !cfConnectingIp.includes(",")) {
    headers.set("x-zinder-client-address", cfConnectingIp);
  }
  return new Request(toContainerHttpUrl(requestUrl), {
    method: request.method,
    headers,
    body: request.body,
  });
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export class ZinderLightwalletContainer extends DurableObject<Env> {
  private startupPromise: Promise<void> | null = null;
  private listenerReachable = false;
  private readyUntilMs = 0;

  private requireContainer(): Container {
    const container = this.ctx.container;
    if (!container) {
      throw new Error("Durable Object container runtime is unavailable in this environment");
    }
    return container;
  }

  private async ensureRunning(): Promise<Container> {
    const container = this.requireContainer();
    if (container.running && this.listenerReachable) {
      return container;
    }
    if (!this.startupPromise) {
      this.startupPromise = this.startAndWaitForHealth(container).finally(() => {
        this.startupPromise = null;
      });
    }
    await this.startupPromise;
    return container;
  }

  private async startAndWaitForHealth(container: Container): Promise<void> {
    if (!container.running) {
      container.start({
        enableInternet: true,
        entrypoint: ["/usr/local/bin/zinder", "run", "lightwalletd"],
        env: buildContainerEnv(this.env),
      });
    }

    const opsPort = container.getTcpPort(OPS_PORT);
    let backoffMs = STARTUP_INITIAL_DELAY_MS;
    let lastError: unknown = null;

    for (let attempt = 0; attempt < STARTUP_MAX_ATTEMPTS; attempt += 1) {
      try {
        const probe = await opsPort.fetch("http://container/healthz");
        if (probe.status < 500) {
          this.listenerReachable = true;
          return;
        }
        lastError = new Error(`/healthz returned HTTP ${probe.status}`);
      } catch (err) {
        lastError = err;
      }
      await delay(backoffMs);
      backoffMs = Math.min(backoffMs * 2, STARTUP_MAX_DELAY_MS);
    }

    throw new Error(
      `zinder run lightwalletd failed to answer on TCP ${OPS_PORT} after ${STARTUP_MAX_ATTEMPTS} attempts: ${String(lastError)}`,
    );
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (isPublicStatusRequest(request, url.pathname)) {
      const container = await this.ensureRunning();
      return container.getTcpPort(OPS_PORT).fetch(
        new Request(toContainerHttpUrl(url), {
          method: request.method,
          headers: request.headers,
        }),
      );
    }

    const isCompatMethod =
      (request.method === "OPTIONS" || request.method === "POST") &&
      isAllowedCompatPath(url.pathname);

    if (!isCompatMethod) {
      return new Response("", { status: 404 });
    }

    const container = await this.ensureRunning();
    if (Date.now() >= this.readyUntilMs) {
      try {
        const readyProbe = await container
          .getTcpPort(OPS_PORT)
          .fetch(new Request("http://container/readyz", { method: "HEAD" }));
        if (readyProbe.status < 200 || readyProbe.status >= 300) {
          this.readyUntilMs = 0;
          return buildUnavailableResponse(request, url.pathname);
        }
        this.readyUntilMs = Date.now() + READYZ_CACHE_TTL_MS;
      } catch (err) {
        this.readyUntilMs = 0;
        this.listenerReachable = false;
        throw err;
      }
    }

    try {
      const response = await container
        .getTcpPort(COMPAT_PORT)
        .fetch(withForwardedClientAddress(request, url));
      if (response.status >= 500) {
        this.readyUntilMs = 0;
      }
      return response;
    } catch (err) {
      this.readyUntilMs = 0;
      this.listenerReachable = false;
      throw err;
    }
  }
}

function resolveLocationHint(raw: string | undefined): DurableObjectLocationHint {
  if (raw && VALID_LOCATION_HINTS.has(raw as DurableObjectLocationHint)) {
    return raw as DurableObjectLocationHint;
  }
  return DEFAULT_LOCATION_HINT;
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const instanceName = env.CONTAINER_INSTANCE_NAME?.trim() || DEFAULT_INSTANCE_NAME;
    const locationHint = resolveLocationHint(env.CONTAINER_LOCATION_HINT?.trim());
    const id = env.LIGHTWALLETD_CONTAINER.idFromName(instanceName);
    const stub = env.LIGHTWALLETD_CONTAINER.get(id, { locationHint });
    return stub.fetch(request);
  },
} satisfies ExportedHandler<Env>;
