import http from "node:http";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { Readable } from "node:stream";
import process from "node:process";

const DEFAULT_CONFIG_PATH = "config.json";
const METHODS_WITHOUT_BODY = new Set(["GET", "HEAD"]);
const HOP_BY_HOP_REQUEST_HEADERS = new Set([
  "host",
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "content-length",
  "expect"
]);
const RESPONSE_HEADERS_TO_SKIP = new Set(["transfer-encoding", "content-length", "content-encoding"]);

function loadConfig() {
  const configPath = process.env.CONFIG_PATH
    ? resolve(process.cwd(), process.env.CONFIG_PATH)
    : resolve(process.cwd(), DEFAULT_CONFIG_PATH);

  try {
    return JSON.parse(readFileSync(configPath, "utf8"));
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`读取配置失败: ${configPath}, ${message}`);
  }
}

function createForwardHeaders(headers, extraHeaders = {}) {
  const forwardHeaders = new Headers();

  for (const [key, value] of Object.entries(headers)) {
    if (value === undefined) {
      continue;
    }

    if (HOP_BY_HOP_REQUEST_HEADERS.has(key.toLowerCase())) {
      continue;
    }

    if (Array.isArray(value)) {
      for (const item of value) {
        forwardHeaders.append(key, item);
      }
      continue;
    }

    forwardHeaders.set(key, value);
  }

  for (const [key, value] of Object.entries(extraHeaders)) {
    if (value === undefined || value === null) {
      continue;
    }
    forwardHeaders.set(key, String(value));
  }

  return forwardHeaders;
}

function applyResponseHeaders(res, upstreamHeaders) {
  const setCookieValues = upstreamHeaders.getSetCookie?.() ?? [];

  for (const [key, value] of upstreamHeaders.entries()) {
    const lowerKey = key.toLowerCase();
    if (RESPONSE_HEADERS_TO_SKIP.has(lowerKey)) {
      continue;
    }
    if (lowerKey === "set-cookie" && setCookieValues.length > 0) {
      continue;
    }
    res.setHeader(key, value);
  }

  if (setCookieValues.length > 0) {
    res.setHeader("set-cookie", setCookieValues);
  }
}

async function readRequestBody(req) {
  const chunks = [];
  for await (const chunk of req) {
    chunks.push(typeof chunk === "string" ? Buffer.from(chunk) : chunk);
  }
  return Buffer.concat(chunks);
}

function writeJson(res, statusCode, payload) {
  const body = JSON.stringify(payload);
  res.statusCode = statusCode;
  res.setHeader("content-type", "application/json; charset=utf-8");
  res.setHeader("content-length", Buffer.byteLength(body));
  res.end(body);
}

function writeMethodNotAllowed(res, allow) {
  res.statusCode = 405;
  res.setHeader("allow", allow.join(", "));
  writeJson(res, 405, {
    error: {
      type: "method_not_allowed",
      message: `仅支持 ${allow.join(", ")}`
    }
  });
}

function buildMessagesUpstreamUrl(requestUrl, upstreamBaseUrl, messagesPath) {
  const incomingUrl = new URL(requestUrl ?? "/v1/messages", "http://localhost");
  const upstreamUrl = new URL(messagesPath, upstreamBaseUrl);
  upstreamUrl.search = incomingUrl.search;
  return upstreamUrl.toString();
}

function createModelsResponse(defaultModel) {
  const createdAt = "1970-01-01T00:00:00Z";
  return {
    object: "list",
    type: "list",
    data: [
      {
        id: defaultModel,
        object: "model",
        type: "model",
        display_name: defaultModel,
        created_at: createdAt,
        owned_by: "anthropic"
      }
    ],
    first_id: defaultModel,
    last_id: defaultModel,
    has_more: false
  };
}

function writeHeadJson(res, statusCode, payload) {
  const body = JSON.stringify(payload);
  res.statusCode = statusCode;
  res.setHeader("content-type", "application/json; charset=utf-8");
  res.setHeader("content-length", Buffer.byteLength(body));
  res.end();
}

function writeNotFound(res) {
  writeJson(res, 404, {
    error: {
      type: "not_found_error",
      message: "未找到对应端点"
    }
  });
}

const config = loadConfig();
const serverHost = config?.server?.host ?? "0.0.0.0";
const serverPort = Number(config?.server?.port ?? 3800);
const upstreamBaseUrl = process.env.ANTHROPIC_BASE_URL?.trim();
const upstreamMessagesPath = config?.upstream?.messagesPath ?? "/v1/messages";
const upstreamHeaders = config?.upstream?.headers ?? {};
const anthropicApiKey = process.env.ANTHROPIC_API_KEY?.trim();
const defaultModel = config?.models?.defaultModel ?? "claude-opus-4-6";

if (!upstreamBaseUrl) {
  throw new Error("缺少环境变量 ANTHROPIC_BASE_URL");
}

if (!anthropicApiKey) {
  throw new Error("缺少环境变量 ANTHROPIC_API_KEY");
}

const server = http.createServer(async (req, res) => {
  const method = (req.method ?? "GET").toUpperCase();
  const requestUrl = new URL(req.url ?? "/", "http://localhost");

  if (requestUrl.pathname === "/v1/models") {
    if (!["GET", "HEAD"].includes(method)) {
      writeMethodNotAllowed(res, ["GET", "HEAD"]);
      return;
    }

    const payload = createModelsResponse(defaultModel);
    if (method === "HEAD") {
      writeHeadJson(res, 200, payload);
      return;
    }

    writeJson(res, 200, payload);
    return;
  }

  if (requestUrl.pathname === "/v1/messages") {
    let upstreamUrl = "<unresolved>";

    try {
      const requestBody = METHODS_WITHOUT_BODY.has(method) ? undefined : await readRequestBody(req);
      upstreamUrl = buildMessagesUpstreamUrl(req.url, upstreamBaseUrl, upstreamMessagesPath);
      const upstreamResponse = await fetch(upstreamUrl, {
        method,
        headers: createForwardHeaders(req.headers, {
          ...upstreamHeaders,
          "x-api-key": anthropicApiKey
        }),
        body: requestBody,
        redirect: "manual"
      });

      res.statusCode = upstreamResponse.status;
      applyResponseHeaders(res, upstreamResponse.headers);

      if (method === "HEAD" || !upstreamResponse.body) {
        res.end();
        return;
      }

      Readable.fromWeb(upstreamResponse.body).pipe(res);
      return;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      writeJson(res, 502, {
        error: {
          type: "bad_gateway",
          message,
          upstream: upstreamUrl
        }
      });
      return;
    }
  }

  writeNotFound(res);
});

server.listen(serverPort, serverHost, () => {
  process.stdout.write(`服务已启动: http://${serverHost}:${serverPort}\n`);
  process.stdout.write(`消息上游: ${new URL(upstreamMessagesPath, upstreamBaseUrl).toString()}\n`);
  process.stdout.write(`默认模型: ${defaultModel}\n`);
});
