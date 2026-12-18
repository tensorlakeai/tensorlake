import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const lifetime = spawnSync(process.execPath, [
  "--expose-gc", fileURLToPath(new URL("./test-native-client-lifetime.mjs", import.meta.url)),
], { stdio: "inherit", timeout: 30_000, killSignal: "SIGKILL" });
if (lifetime.status !== 0) process.exit(lifetime.status ?? 1);

const result = spawnSync(process.execPath, [
  fileURLToPath(new URL("../node_modules/vitest/vitest.mjs", import.meta.url)),
  "run", "tests/native-cloud.test.ts", "tests/native-image-builds.test.ts",
], {
  cwd: fileURLToPath(new URL("../", import.meta.url)),
  env: { ...process.env, TENSORLAKE_TEST_NATIVE_CLOUD: "1" },
  stdio: "inherit",
});
process.exit(result.status ?? 1);
