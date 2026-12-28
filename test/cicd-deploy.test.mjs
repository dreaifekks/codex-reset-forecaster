import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { projectRoot } from "../src/core/config.mjs";

const DEPLOY_GATE_SCRIPT = path.join(projectRoot, "scripts", "deploy-gate.sh");
const DEPLOY_SCRIPT = path.join(projectRoot, "scripts", "deploy.sh");
const CI_SSH_SCRIPT = path.join(projectRoot, "scripts", "ci-ssh.sh");

async function runCmd(command, args, { cwd, env, input } = {}) {
  return new Promise((resolve) => {
    const child = execFile(
      command,
      args,
      { cwd, env: env ?? process.env, encoding: "utf8" },
      (error, stdout, stderr) => {
        resolve({
          code: error ? (typeof error.code === "number" ? error.code : 1) : 0,
          stdout: stdout ?? "",
          stderr: stderr ?? "",
        });
      },
    );
    child.stdin.on("error", () => {});
    if (input !== undefined) {
      child.stdin.end(input);
    } else {
      child.stdin.end();
    }
  });
}

async function git(cwd, ...args) {
  const res = await runCmd("git", args, { cwd });
  if (res.code !== 0) {
    throw new Error(`git ${args.join(" ")} failed (${res.code}): ${res.stderr}`);
  }
  return res.stdout.trim();
}

async function createGateFixture(t) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "crf-gate-test-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));

  const originDir = path.join(root, "origin.git");
  const workDir = path.join(root, "work");
  const liveDir = path.join(root, "live");
  const captureFile = path.join(root, "captured.json");

  await fs.mkdir(originDir, { recursive: true });
  await git(originDir, "init", "--bare", "-b", "master");

  await git(root, "clone", originDir, workDir);
  await git(workDir, "config", "user.name", "Test User");
  await git(workDir, "config", "user.email", "test@example.invalid");

  await fs.mkdir(path.join(workDir, "scripts"), { recursive: true });
  await fs.copyFile(DEPLOY_GATE_SCRIPT, path.join(workDir, "scripts", "deploy-gate.sh"));
  await fs.chmod(path.join(workDir, "scripts", "deploy-gate.sh"), 0o755);

  // Commit 1 on master: older deploy.sh sentinel.
  await fs.writeFile(
    path.join(workDir, "scripts", "deploy.sh"),
    `#!/usr/bin/env bash\necho "OLD_DEPLOY_SCRIPT" >&2\nexit 99\n`,
    { mode: 0o755 },
  );
  await git(workDir, "add", ".");
  await git(workDir, "commit", "-m", "v1");
  const shaV1 = await git(workDir, "rev-parse", "HEAD");
  await git(workDir, "tag", "v0.8.0");
  await git(workDir, "push", "origin", "master", "v0.8.0");

  // Clone liveDir while origin/master is still at v1.
  await git(root, "clone", originDir, liveDir);

  // Commit 2 on master: target deploy.sh that records args, env, and version marker.
  const recorderScript = `#!/usr/bin/env bash
set -euo pipefail
node -e '
  const fs = require("node:fs");
  fs.writeFileSync(process.env.CAPTURE_FILE, JSON.stringify({
    marker: "TARGET_V090_DEPLOY",
    args: process.argv.slice(1),
    live_dir: process.env.CRF_LIVE_DIR,
  }));
' "$@"
`;
  await fs.writeFile(path.join(workDir, "scripts", "deploy.sh"), recorderScript, { mode: 0o755 });
  await git(workDir, "add", "scripts/deploy.sh");
  await git(workDir, "commit", "-m", "v2");
  const shaV2 = await git(workDir, "rev-parse", "HEAD");
  await git(workDir, "tag", "v0.9.0");
  await git(workDir, "push", "origin", "master", "v0.9.0");

  // Side-branch commit not reachable from origin/master.
  await git(workDir, "checkout", "-b", "rogue", shaV1);
  await fs.writeFile(path.join(workDir, "rogue.txt"), "not on master\n");
  await git(workDir, "add", "rogue.txt");
  await git(workDir, "commit", "-m", "rogue");
  const shaRogue = await git(workDir, "rev-parse", "HEAD");
  await git(workDir, "tag", "v0.9.1-rogue");
  await git(workDir, "push", "origin", "v0.9.1-rogue");

  return { liveDir, captureFile, shaV1, shaV2, shaRogue };
}

test("scripts/deploy-gate.sh enforces strict SSH command, ancestry, and tag boundaries", async (t) => {
  const { liveDir, captureFile, shaV1, shaV2, shaRogue } = await createGateFixture(t);
  const gatePath = path.join(liveDir, "scripts", "deploy-gate.sh");

  const runGate = (sshOriginalCommand, input = "") =>
    runCmd("bash", [gatePath], {
      cwd: liveDir,
      input,
      env: {
        ...process.env,
        SSH_ORIGINAL_COMMAND: sshOriginalCommand,
        CAPTURE_FILE: captureFile,
      },
    });

  // Reject empty command, shell injection, multiline, bad tag, short SHA.
  for (const badCmd of [
    "",
    `deploy v0.9.0 ${shaV2}; id`,
    `deploy v0.9.0 ${shaV2} && touch /tmp/pwn`,
    `deploy v0.9.0 ${shaV2}\nid`,
    `deploy 0.9.0 ${shaV2}`,
    `deploy v0.9 ${shaV2}`,
    `deploy v0.9.0 ${shaV2.slice(0, 7)}`,
    `deploy v0.9.0 ${shaV2} unknown`,
    `cat /etc/passwd`,
  ]) {
    const res = await runGate(badCmd);
    assert.equal(res.code, 2, `expected exit 2 for command: ${JSON.stringify(badCmd)}`);
  }

  // Reject tag/SHA mismatch and commits outside origin/master.
  const mismatch = await runGate(`deploy v0.9.0 ${shaV1}`);
  assert.equal(mismatch.code, 2);
  assert.match(mismatch.stderr, /does not match/);

  const rogue = await runGate(`deploy v0.9.1-rogue ${shaRogue}`);
  assert.equal(rogue.code, 2);
  assert.match(rogue.stderr, /not an ancestor of origin\/master/);

  // Allow valid deploy; must execute target commit's deploy.sh (not checked-out v1) with stdin closed.
  const okStandard = await runGate(`deploy v0.9.0 ${shaV2}`);
  assert.equal(okStandard.code, 0, okStandard.stderr);
  const capturedStandard = JSON.parse(await fs.readFile(captureFile, "utf8"));
  assert.equal(capturedStandard.marker, "TARGET_V090_DEPLOY");
  assert.deepEqual(capturedStandard.args, ["live", "v0.9.0", shaV2]);
  assert.equal(capturedStandard.live_dir, await fs.realpath(liveDir));

  // Allow valid deploy with reprocess flag.
  const okReprocess = await runGate(`deploy v0.9.0 ${shaV2} reprocess`);
  assert.equal(okReprocess.code, 0, okReprocess.stderr);
  const capturedReprocess = JSON.parse(await fs.readFile(captureFile, "utf8"));
  assert.deepEqual(capturedReprocess.args, ["live", "v0.9.0", shaV2, "reprocess"]);
});

async function createMockLiveFixture(t, { healthStatus = "healthy", failHealthEndpoint = false } = {}) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "crf-deploy-live-"));
  t.after(() => fs.rm(root, { recursive: true, force: true }));

  const repoDir = path.join(root, "repo");
  const binDir = path.join(root, "bin");
  const logFile = path.join(root, "mock-calls.log");
  await fs.mkdir(path.join(repoDir, "scripts"), { recursive: true });
  await fs.mkdir(binDir, { recursive: true });
  await fs.writeFile(logFile, "");

  await git(repoDir, "init", "-b", "master");
  await git(repoDir, "config", "user.name", "Test User");
  await git(repoDir, "config", "user.email", "test@example.invalid");

  await fs.copyFile(DEPLOY_SCRIPT, path.join(repoDir, "scripts", "deploy.sh"));
  await fs.chmod(path.join(repoDir, "scripts", "deploy.sh"), 0o755);
  await fs.writeFile(path.join(repoDir, "VERSION"), "0.8.0\n");
  await git(repoDir, "add", ".");
  await git(repoDir, "commit", "-m", "v0.8.0");
  const prevSha = await git(repoDir, "rev-parse", "HEAD");

  await fs.writeFile(path.join(repoDir, "VERSION"), "0.9.0\n");
  await git(repoDir, "add", "VERSION");
  await git(repoDir, "commit", "-m", "v0.9.0");
  const nextSha = await git(repoDir, "rev-parse", "HEAD");
  await git(repoDir, "tag", "v0.9.0");

  // Start repo at previous commit on master branch.
  await git(repoDir, "reset", "--hard", prevSha);

  // Untracked production files (.env includes shell-like metacharacters that must never be sourced).
  await fs.writeFile(
    path.join(repoDir, ".env"),
    [
      "# comment",
      'RESET_HOST_PORT="8811"',
      "S3_SYNC_ENABLED=true",
      "UNSAFE_CHECK=$(exit 99)",
    ].join("\n") + "\n",
  );
  await fs.writeFile(path.join(repoDir, "compose.override.yaml"), "services: {}\n");

  const mockDocker = `#!/usr/bin/env bash
set -euo pipefail
echo "DOCKER RESET_IMAGE=\${RESET_IMAGE:-} DOCKER_CONFIG=\${DOCKER_CONFIG:-} ARGS=$*" >> "$MOCK_LOG"
case "$1" in
  login)
    cat >/dev/null
    exit 0
    ;;
  pull)
    exit 0
    ;;
  image)
    exit 0
    ;;
  inspect)
    if [[ "$*" == *"State.Running"* ]]; then
      echo "true"
    elif [[ "$*" == *"{{.Image}}"* ]]; then
      echo "sha256:previmage123456"
    elif [[ "$*" == *"State.Health.Status"* ]]; then
      echo "${healthStatus}"
    fi
    exit 0
    ;;
  compose)
    if [[ "$*" == *" ps -q "* ]]; then
      echo "cid-mock-123"
    fi
    exit 0
    ;;
esac
exit 0
`;
  const mockCurl = `#!/usr/bin/env bash
set -euo pipefail
echo "CURL ARGS=$*" >> "$MOCK_LOG"
if [[ "${failHealthEndpoint ? "1" : "0"}" == "1" && "$*" == *"/api/health"* ]]; then
  exit 22
fi
exit 0
`;

  await fs.writeFile(path.join(binDir, "docker"), mockDocker, { mode: 0o755 });
  await fs.writeFile(path.join(binDir, "curl"), mockCurl, { mode: 0o755 });

  return { repoDir, binDir, logFile, prevSha, nextSha };
}

test("scripts/deploy.sh live performs S3 backup, dual-profile no-build cutover, health checks, and :latest tagging", async (t) => {
  const { repoDir, binDir, logFile, nextSha } = await createMockLiveFixture(t);

  const res = await runCmd("bash", [path.join(repoDir, "scripts", "deploy.sh"), "live", "v0.9.0", nextSha], {
    cwd: repoDir,
    env: {
      ...process.env,
      PATH: `${binDir}:${process.env.PATH}`,
      MOCK_LOG: logFile,
      CRF_LIVE_DIR: repoDir,
      CRF_HEALTH_TIMEOUT_SECONDS: "5",
      CRF_HEALTH_INTERVAL_SECONDS: "1",
    },
  });

  assert.equal(res.code, 0, res.stderr);
  assert.match(res.stdout, /deploy: ok tag=v0\.9\.0/);
  assert.equal(await git(repoDir, "rev-parse", "HEAD"), nextSha);
  assert.equal(await fs.readFile(path.join(repoDir, "compose.override.yaml"), "utf8"), "services: {}\n");

  const log = await fs.readFile(logFile, "utf8");
  assert.match(log, /DOCKER .*ARGS=pull ghcr\.io\/dreaifekks\/codex-reset-forecaster:v0\.9\.0/);
  assert.match(log, /ARGS=compose run --rm --no-deps -T forecaster-collector node --disable-warning=ExperimentalWarning src\/cli\.mjs batch s3-backup/);
  assert.match(log, /ARGS=image tag sha256:previmage123456 crf-rollback:previous/);
  assert.match(
    log,
    /RESET_IMAGE=ghcr\.io\/dreaifekks\/codex-reset-forecaster:v0\.9\.0 .*ARGS=compose --profile telegram --profile telegram-en up -d --no-build --remove-orphans/,
  );
  assert.match(log, /CURL ARGS=-fsS http:\/\/127\.0\.0\.1:8811\/api\/live/);
  assert.match(log, /CURL ARGS=-fsS http:\/\/127\.0\.0\.1:8811\/api\/health/);
  assert.match(
    log,
    /ARGS=image tag ghcr\.io\/dreaifekks\/codex-reset-forecaster:v0\.9\.0 ghcr\.io\/dreaifekks\/codex-reset-forecaster:latest/,
  );
  assert.match(log, /ARGS=image rm -f crf-rollback:previous/);
});

test("scripts/deploy.sh live reprocess mode runs baseline-notifications reprocess, optimize, and collector-once before cutover", async (t) => {
  const { repoDir, binDir, logFile, nextSha } = await createMockLiveFixture(t);

  const res = await runCmd(
    "bash",
    [path.join(repoDir, "scripts", "deploy.sh"), "live", "v0.9.0", nextSha, "reprocess"],
    {
      cwd: repoDir,
      env: {
        ...process.env,
        PATH: `${binDir}:${process.env.PATH}`,
        MOCK_LOG: logFile,
        CRF_LIVE_DIR: repoDir,
        CRF_HEALTH_TIMEOUT_SECONDS: "5",
        CRF_HEALTH_INTERVAL_SECONDS: "1",
      },
    },
  );

  assert.equal(res.code, 0, res.stderr);
  const log = await fs.readFile(logFile, "utf8");
  assert.match(log, /ARGS=compose stop forecaster-collector/);
  assert.match(log, /batch reprocess --apply --baseline-notifications/);
  assert.match(log, /batch optimize --publish/);
  assert.match(log, /collector-once --no-collect/);
});

test("scripts/deploy.sh live automatically rolls back git HEAD and restores crf-rollback:previous when health check fails", async (t) => {
  const { repoDir, binDir, logFile, prevSha, nextSha } = await createMockLiveFixture(t, {
    healthStatus: "unhealthy",
  });

  const res = await runCmd("bash", [path.join(repoDir, "scripts", "deploy.sh"), "live", "v0.9.0", nextSha], {
    cwd: repoDir,
    env: {
      ...process.env,
      PATH: `${binDir}:${process.env.PATH}`,
      MOCK_LOG: logFile,
      CRF_LIVE_DIR: repoDir,
      CRF_HEALTH_TIMEOUT_SECONDS: "1",
      CRF_HEALTH_INTERVAL_SECONDS: "1",
      CRF_ROLLBACK_TIMEOUT_SECONDS: "2",
    },
  });

  assert.notEqual(res.code, 0);
  assert.equal(await git(repoDir, "rev-parse", "HEAD"), prevSha);
  assert.equal(await git(repoDir, "symbolic-ref", "--short", "HEAD"), "master");

  const log = await fs.readFile(logFile, "utf8");
  assert.match(
    log,
    /RESET_IMAGE=crf-rollback:previous .*ARGS=compose --profile telegram --profile telegram-en up -d --no-build --remove-orphans/,
  );
  assert.equal(
    log.includes("ghcr.io/dreaifekks/codex-reset-forecaster:latest"),
    false,
    "failed deploy must never advance :latest tag",
  );
});

test("scripts/deploy.sh live aborts before pulling when tracked files are dirty", async (t) => {
  const { repoDir, binDir, logFile, nextSha } = await createMockLiveFixture(t);
  await fs.writeFile(path.join(repoDir, "VERSION"), "dirty\n");

  const res = await runCmd("bash", [path.join(repoDir, "scripts", "deploy.sh"), "live", "v0.9.0", nextSha], {
    cwd: repoDir,
    env: {
      ...process.env,
      PATH: `${binDir}:${process.env.PATH}`,
      MOCK_LOG: logFile,
      CRF_LIVE_DIR: repoDir,
    },
  });

  assert.notEqual(res.code, 0);
  assert.match(res.stderr, /dirty/);
  assert.equal(await fs.readFile(logFile, "utf8"), "");
});

test("scripts/ci-ssh.sh writes restricted SSH config and mode-0600 private key", async (t) => {
  const homeDir = await fs.mkdtemp(path.join(os.tmpdir(), "crf-cissh-"));
  t.after(() => fs.rm(homeDir, { recursive: true, force: true }));

  const res = await runCmd(
    "bash",
    [CI_SSH_SCRIPT, "deploy@hetz.example.invalid:2222", "hetz.example.invalid ssh-ed25519 AAAAC3Nza", "PRIVATE-KEY-BODY"],
    { env: { ...process.env, HOME: homeDir } },
  );
  assert.equal(res.code, 0, res.stderr);

  const sshConfig = await fs.readFile(path.join(homeDir, ".ssh", "config"), "utf8");
  assert.match(sshConfig, /Host crf-deploy-target/);
  assert.match(sshConfig, /HostName hetz\.example\.invalid/);
  assert.match(sshConfig, /User deploy/);
  assert.match(sshConfig, /Port 2222/);
  assert.match(sshConfig, /StrictHostKeyChecking yes/);
  assert.match(sshConfig, /IdentitiesOnly yes/);

  const keyStat = await fs.stat(path.join(homeDir, ".ssh", "deploy_key"));
  assert.equal(keyStat.mode & 0o777, 0o600);
});

test("compose.yaml and GitHub Actions workflows uphold CI/CD and image parameterization contracts", async () => {
  const [composeText, envExampleText, ciYaml, releaseYaml, dockerfile] = await Promise.all([
    fs.readFile(path.join(projectRoot, "compose.yaml"), "utf8"),
    fs.readFile(path.join(projectRoot, ".env.example"), "utf8"),
    fs.readFile(path.join(projectRoot, ".github", "workflows", "ci.yml"), "utf8"),
    fs.readFile(path.join(projectRoot, ".github", "workflows", "release.yml"), "utf8"),
    fs.readFile(path.join(projectRoot, "Dockerfile"), "utf8"),
  ]);

  // All 4 services in compose.yaml must declare the parameterized GHCR image + build: .
  const imageMatches = composeText.match(
    /image:\s*"\$\{RESET_IMAGE:-ghcr\.io\/dreaifekks\/codex-reset-forecaster:latest\}"\n\s+build:\s*\./g,
  );
  assert.equal(imageMatches?.length, 4, "all 4 compose services must have image + build: .");
  for (const svc of [
    "forecaster-web:",
    "forecaster-collector:",
    "reset-forecaster-bot:",
    "reset-forecaster-bot-en:",
  ]) {
    assert.ok(composeText.includes(svc), `compose.yaml missing service ${svc}`);
  }
  assert.match(composeText, /mem_limit:\s*"\$\{RESET_COLLECTOR_MEMORY_LIMIT:-1024m\}"/);
  assert.match(composeText, /COLLECTOR_NODE_OPTIONS:---max-old-space-size=768/);
  assert.match(envExampleText, /^RESET_COLLECTOR_MEMORY_LIMIT=1024m$/m);
  assert.match(envExampleText, /^COLLECTOR_NODE_OPTIONS="--max-old-space-size=768 --disable-warning=ExperimentalWarning"$/m);

  assert.match(dockerfile, /org\.opencontainers\.image\.source="https:\/\/github\.com\/dreaifekks\/codex-reset-forecaster"/);
  assert.match(dockerfile, /org\.opencontainers\.image\.licenses="Apache-2\.0"/);

  // CI workflow checks.
  assert.match(ciYaml, /branches:\s*\n\s*-\s*master/);
  assert.match(ciYaml, /workflow_dispatch:/);
  assert.match(ciYaml, /contents:\s*read/);
  assert.match(ciYaml, /npm run validate/);
  assert.match(ciYaml, /npm test/);
  assert.match(ciYaml, /git diff --check/);
  assert.match(ciYaml, /bash -n scripts\/ci-ssh\.sh scripts\/deploy-gate\.sh scripts\/deploy\.sh scripts\/container-smoke-test\.sh/);

  // Release workflow checks.
  assert.match(releaseYaml, /v\[0-9\]\+\.\[0-9\]\+\.\[0-9\]\*/);
  assert.match(releaseYaml, /workflow_dispatch:/);
  assert.match(releaseYaml, /reprocess:/);
  assert.match(releaseYaml, /^permissions:\s*\{\}/m);
  assert.match(releaseYaml, /git merge-base --is-ancestor/);
  assert.match(releaseYaml, /container-smoke-test\.sh/);
  assert.match(releaseYaml, /environments\/production/);
  assert.match(releaseYaml, /packages:\s*write/);
  assert.match(releaseYaml, /scripts\/ci-ssh\.sh/);
  assert.match(releaseYaml, /scripts\/deploy\.sh ci/);

  // Release CI reuse & parallel check-environment contracts.
  const verifyJobSection = releaseYaml.slice(
    releaseYaml.indexOf("  verify-and-publish:"),
    releaseYaml.indexOf("  check-environment:"),
  );
  assert.match(verifyJobSection, /actions:\s*read/);
  assert.match(verifyJobSection, /id:\s*ci-reuse/);
  assert.match(verifyJobSection, /if:\s*steps\.ci-reuse\.outputs\.reuse\s*!=\s*'true'/);
  const ciReuseIdx = releaseYaml.indexOf("id: ci-reuse");
  const fallbackValidateIdx = releaseYaml.indexOf("npm run validate && npm test");
  const loginIdx = releaseYaml.indexOf("docker/login-action@v3");
  const pushIdx = releaseYaml.indexOf("docker push");
  assert.ok(ciReuseIdx > 0 && fallbackValidateIdx > ciReuseIdx);
  assert.ok(loginIdx > fallbackValidateIdx && pushIdx > loginIdx);

  const checkEnvSection = releaseYaml.slice(
    releaseYaml.indexOf("  check-environment:"),
    releaseYaml.indexOf("  deploy:"),
  );
  assert.doesNotMatch(checkEnvSection, /needs:\s*verify-and-publish/);
  const deploySection = releaseYaml.slice(releaseYaml.indexOf("  deploy:"));
  assert.match(deploySection, /needs:\s*\n\s*-\s*verify-and-publish\s*\n\s*-\s*check-environment/);
});
