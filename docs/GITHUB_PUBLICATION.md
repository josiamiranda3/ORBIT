# Publishing ORBIT to GitHub

ORBIT has **no git remote configured** and was never pushed anywhere. This
document is the exact procedure to publish it, written so that nothing is
invented and no secret leaves the machine.

Every claim about CI in the audit reports is therefore marked
**BLOCKED BY EXTERNAL DEPENDENCY**: the workflow is validated locally, but it has
never run on a GitHub runner.

---

## 0. Pre-flight (run this first)

The repository is already clean, but confirm before touching a remote:

```bash
git status --short          # expect no output
git log --oneline | head -1 # expect the latest audit commit
```

Check that no secret would be published:

```bash
# Nothing named .env, no private keys, no credential files
git ls-files | grep -E '(^\.env$|\.pem$|\.key$|id_rsa|credentials|\.p12$|\.pfx$)'
# Expect: no output

# .env.example may contain development placeholders only
grep -E '^[A-Z_]+=' .env.example
```

`.env.example` deliberately ships the `orbit_local_password` development
placeholder because it also documents the Compose defaults. It is not a real
credential. Replace it with an unambiguous placeholder if your organisation's
policy requires that.

---

## 1. Create the repository

Do this under an account you control. ORBIT is released under the MIT licence
(see `LICENSE`), so a public repository is fine; a private one works identically.

```bash
# Using the GitHub CLI (recommended)
gh repo create orbit-distributed-orchestrator --public \
  --description "Backend-only distributed systems platform: API gateway, service registry, workflow orchestrator and saga coordination over Node.js and Python" \
  --source=. --remote=origin
```

Or create it in the web UI and then:

```bash
git remote add origin https://github.com/<your-account>/orbit-distributed-orchestrator.git
```

---

## 2. Push

```bash
git branch -M main          # the working branch is currently `master`
git push -u origin main
```

`git branch -M` renames the local branch; it does not rewrite history and is
safe. The workflow triggers on `main` and on pull requests targeting it — check
the `on:` block in `.github/workflows/ci.yml` before choosing a different name.

---

## 3. Watch the pipeline

```bash
gh run list --limit 5
gh run watch                # follow the current run
```

Or open `https://github.com/<your-account>/orbit-distributed-orchestrator/actions`.

### What each job proves

| Job | Depends on | What it establishes |
| --- | --- | --- |
| `static-analysis` | — | ESLint, TypeScript strict, Ruff lint + format, Mypy (shared + three services), secret scan |
| `unit-tests` | — | 314 Vitest tests, 49 Pytest tests |
| `integration-tests` | — | Real PostgreSQL/Redis/RabbitMQ containers, 38 integration tests, coverage thresholds |
| `docker-build` | `static-analysis` | Both images build, start against a real database, answer `/health`, shut down gracefully |
| `tracing` | `integration-tests` | All six services export spans to a Jaeger service container; one trace crosses service boundaries |
| `e2e` | `integration-tests` | Full stack, demo scenarios A–E, circuit-breaker lifecycle, orchestrator crash handover |

### Known first-run risks

These are the things most likely to need a fix on the first run, stated in
advance rather than discovered later:

1. **Cold-start timing.** The `e2e` and `tracing` jobs start six processes in a
   runner with 7 GB of RAM. The wait loops allow 60–90 attempts of 3 s, which
   should be ample, but a slow runner can still time out. If so, raise the attempt
   count in that step rather than removing the wait.
2. **Memory.** The same applies to the `runner` as to the development machine:
   running PostgreSQL, Redis, RabbitMQ, Jaeger, Prometheus and six services at
   once is tight. The `docker-build` job intentionally uses a throwaway
   PostgreSQL *container* rather than the Compose stack to stay small.
3. **Port collisions.** GitHub runners are clean, but if you self-host, the ORBIT
   high-port range (55432/56379/55672/18080–18093) must be free.
4. **Grafana is not started in CI.** The provisioned dashboard is verified
   locally; no CI job renders it, because that needs a browser.

---

## 4. Repository settings worth enabling

- **Branch protection on `main`**: require the `static-analysis`, `unit-tests`,
  `integration-tests` and `e2e` checks before merge.
- **Dependabot**: `.github/dependabot.yml` is not included; add one if you want
  automated dependency PRs. The audit's dependency report in
  `docs/FINAL_ENGINEERING_AUDIT.md` records the known advisories at audit time.
- **Actions permissions**: the workflow only needs the default read token; it
  does not publish images or deploy anywhere.

---

## 5. What is *not* covered by this procedure

Stated explicitly so the repository is not over-claimed:

- **No deployment target.** ORBIT runs via Docker Compose on a single host. There
  is no Kubernetes manifest, no Helm chart, no registry push and no CD pipeline.
  The workflow is CI only.
- **No load test in CI.** `tests/load/load-test.ts` runs manually; the benchmarks
  in `docs/PERFORMANCE.md` were measured on a memory-constrained laptop and are
  labelled as such.
- **No coverage badge.** A badge would assert a number the repository cannot
  verify without a CI run. Add one after the first green run:
  `![CI](https://github.com/<owner>/<repo>/actions/workflows/ci.yml/badge.svg)`

Once the first run is green, record it in `docs/FINAL_ENGINEERING_AUDIT.md` and
change the CI finding from **BLOCKED BY EXTERNAL DEPENDENCY** to
**IMPLEMENTED AND VERIFIED**.
