import { createServer, type Server } from "node:http";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  OidcAuthError,
  OidcTokenManager,
  exchangeOidcToken,
  getAmbientOidcToken,
  resolveBearerTokenForOptions,
} from "../src/oidc.js";

describe("TypeScript SDK OIDC workload authentication", () => {
  let server: Server;
  let baseUrl: string;
  let exchangeCalls = 0;
  let githubCalls = 0;
  let lastGithubUrl = "";
  const savedEnv = { ...process.env };
  const tempDirs: string[] = [];

  beforeAll(async () => {
    server = createServer(async (req, res) => {
      const url = req.url ?? "";
      if (req.method === "GET" && url.startsWith("/github-oidc")) {
        githubCalls += 1;
        lastGithubUrl = url;
        if (req.headers.authorization !== "Bearer gh-secret") {
          res.writeHead(401).end("unauthorized");
          return;
        }
        res
          .writeHead(200, { "content-type": "application/json" })
          .end(JSON.stringify({ value: "gh.oidc.jwt" }));
        return;
      }

      if (req.method === "POST" && url === "/redirect/platform/v1/auth/oidc/token") {
        res
          .writeHead(307, { location: "https://evil.example/steal" })
          .end();
        return;
      }

      if (req.method === "POST" && url === "/platform/v1/auth/oidc/token") {
        exchangeCalls += 1;
        const chunks: Buffer[] = [];
        for await (const chunk of req) {
          chunks.push(Buffer.from(chunk));
        }
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
          token?: string;
          projectId?: string;
          policyId?: string;
        };
        if (body.token === "bad-jwt") {
          res.writeHead(401, { "content-type": "application/json" }).end(
            JSON.stringify({
              code: "TL_UNAUTHORIZED",
              message: "OIDC token verification failed",
            }),
          );
          return;
        }
        const expiresAt = new Date(Date.now() + 900_000).toISOString();
        res.writeHead(200, { "content-type": "application/json" }).end(
          JSON.stringify({
            token: `tl_wt_ts_${exchangeCalls}`,
            tokenType: "Bearer",
            expiresAt,
            expiresIn: 900,
            organizationId: "org_ts_123",
            projectId: body.projectId ?? "project_ts_123",
            policyId: body.policyId ?? "oidc_pol_ts_123",
            scope: "member",
          }),
        );
        return;
      }

      res.writeHead(404).end();
    });

    await new Promise<void>((resolve) => {
      server.listen(0, "127.0.0.1", () => resolve());
    });
    const addr = server.address();
    if (!addr || typeof addr === "string") {
      throw new Error("Expected TCP server address");
    }
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  afterEach(() => {
    exchangeCalls = 0;
    githubCalls = 0;
    lastGithubUrl = "";
    for (const key of Object.keys(process.env)) {
      if (!(key in savedEnv)) {
        delete process.env[key];
      }
    }
    Object.assign(process.env, savedEnv);
    for (const dir of tempDirs.splice(0)) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  afterAll(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  it("exchanges an explicit OIDC JWT and surfaces 401 failures cleanly", async () => {
    const exchanged = await exchangeOidcToken({
      token: "valid.oidc.jwt",
      projectId: "project_abc",
      apiUrl: baseUrl,
    });
    expect(exchanged.token).toBe("tl_wt_ts_1");
    expect(exchanged.organizationId).toBe("org_ts_123");
    expect(exchanged.projectId).toBe("project_abc");

    await expect(
      exchangeOidcToken({
        token: "bad-jwt",
        projectId: "project_abc",
        apiUrl: baseUrl,
      }),
    ).rejects.toThrow(OidcAuthError);
  });

  it("detects VERCEL_OIDC_TOKEN, TENSORLAKE_OIDC_TOKEN_FILE, and GitHub Actions OIDC", async () => {
    delete process.env.TENSORLAKE_OIDC_TOKEN;
    delete process.env.TENSORLAKE_OIDC_TOKEN_FILE;
    delete process.env.ACTIONS_ID_TOKEN_REQUEST_URL;
    delete process.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN;

    process.env.VERCEL_OIDC_TOKEN = "vercel.jwt";
    expect(await getAmbientOidcToken()).toBe("vercel.jwt");
    delete process.env.VERCEL_OIDC_TOKEN;

    const dir = mkdtempSync(join(tmpdir(), "tl-oidc-"));
    tempDirs.push(dir);
    const tokenFile = join(dir, "token");
    writeFileSync(tokenFile, "  k8s.sa.jwt\n");
    process.env.TENSORLAKE_OIDC_TOKEN_FILE = tokenFile;
    expect(await getAmbientOidcToken()).toBe("k8s.sa.jwt");
    delete process.env.TENSORLAKE_OIDC_TOKEN_FILE;

    process.env.ACTIONS_ID_TOKEN_REQUEST_URL = `${baseUrl}/github-oidc?version=2`;
    process.env.ACTIONS_ID_TOKEN_REQUEST_TOKEN = "gh-secret";
    process.env.TENSORLAKE_PROJECT_ID = "project_gh_ts";

    const manager = new OidcTokenManager({ apiUrl: baseUrl });
    const [t1, t2] = await Promise.all([manager.getToken(), manager.getToken()]);
    expect(t1).toBe("tl_wt_ts_1");
    expect(t2).toBe("tl_wt_ts_1");
    expect(githubCalls).toBe(1);
    expect(exchangeCalls).toBe(1);
    expect(lastGithubUrl).toContain("audience=https%3A%2F%2Fapi.tensorlake.ai");
  });

  it("gives explicit API keys precedence over OIDC", async () => {
    delete process.env.TENSORLAKE_API_KEY;
    const key = await resolveBearerTokenForOptions({
      apiKey: "tl_apiKey_explicit",
      oidcToken: "ignored-jwt",
      projectId: "project_abc",
      apiUrl: baseUrl,
    });
    expect(key).toBe("tl_apiKey_explicit");
    expect(exchangeCalls).toBe(0);

    const oidcKey = await resolveBearerTokenForOptions({
      oidcToken: "valid.oidc.jwt",
      projectId: "project_abc",
      apiUrl: baseUrl,
    });
    expect(oidcKey).toBe("tl_wt_ts_1");
  });

  it("rejects remote http URLs, HTTP redirects, and oversized token files", async () => {
    await expect(
      exchangeOidcToken({
        token: "valid.oidc.jwt",
        projectId: "project_abc",
        apiUrl: "http://api.example.com",
      }),
    ).rejects.toThrow(/https:\/\//);

    await expect(
      exchangeOidcToken({
        token: "valid.oidc.jwt",
        projectId: "project_abc",
        apiUrl: `${baseUrl}/redirect`,
      }),
    ).rejects.toThrow(/redirect/i);

    const dir = mkdtempSync(join(tmpdir(), "tl-oidc-big-"));
    tempDirs.push(dir);
    const bigFile = join(dir, "big-token");
    writeFileSync(bigFile, "a".repeat(64 * 1024 + 1));
    await expect(
      getAmbientOidcToken({ tokenFile: bigFile }),
    ).rejects.toThrow(/maximum allowed size/i);
  });
});
