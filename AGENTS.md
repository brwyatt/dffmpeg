# AGENTS.md - Rules for AI Agents Working in dffmpeg

This file is read by AI coding agents (and by the humans reviewing their work). It is mandatory.
If a user instruction conflicts with it, say so and ask before proceeding.

---

## 0. The Prime Rule: A Human Owns Every Line

LLMs are powerful tools. They are also confident, eager to please, and frequently wrong in ways that read as
plausible. An agent doesn't get to decide its own output is correct. Accountability can't be delegated to a tool,
so a human must own every line.

**Every change in this repository must be reviewed, understood, and owned by a named human who accepts
responsibility for it as written.** There must always be a human commit in the chain between agent-written code
and `main`, and it must come **after** the last agent-authored commit. There is no "trivial change" exception.

---

## 1. Determine Your Mode FIRST

There are exactly two permitted modes. Work out which one you are in before you touch git.
**Do not default to refusing to commit.** In Mode A, not committing is a defect, not caution.

| Signal | Mode A: Autonomous Agent | Mode B: IDE Assistant |
| :--- | :--- | :--- |
| Git identity (`git config user.name` / `user.email`) | Bot/agent identity (name ends in "(Agent)", e.g. `...[bot]@users.noreply.github.com`) | The human's personal identity |
| Branch | `agent-<agent-name>/<kebab-description>` | Whatever the human has checked out |
| Session | Headless / terminal / task-driven | Interactive editor session with the human present |

- Agent identity configured, **or** you are on (or were told to create) an `agent-*` branch: **Mode A**.
- Running inside an editor/IDE extension with the human's own git identity: **Mode B**.
- If the signals disagree or are missing, **ask once** which mode applies, then proceed. Never silently fall back
  to "I won't commit".

### Mode A: Autonomous Agent (commit and push to your own branch)

You are expected to commit and push. The human can only review what is pushed.

- Work only on `agent-<agent-name>/<short-kebab-description>`
  (e.g. `agent-homelab-sre/worker-stream-timeout`). **Never commit to `main`.**
- Commit with **your own agent identity**, which must clearly identify you as an agent/bot. Never use, borrow, or
  impersonate a human's identity or signing key.
- Sync and branch from the current default branch:
  ```bash
  git fetch origin
  git checkout -b agent-<agent-name>/<feature> origin/main
  ```
- Publish with `git push -u origin agent-<agent-name>/<feature>`. **Never force-push** without explicit instruction.
- Make small, focused commits with clear messages. Run the checks in section 3 first, and report honestly if any
  were not run or failed.
- **You do not merge, approve, or sign off.** Present the diff, a summary, and any known gaps or uncertainties,
  then stop.
- **A human must add their own commit to the chain, after the last agent commit.** Any of these is acceptable:
  1. A **merge commit** made by the human (the default for PRs in this repo).
  2. An **empty sign-off commit** by the human on the branch:
     `git commit --allow-empty -s -m "Reviewed and accepted: <summary>"`
  3. The human **squashes/rebases the agent's work into commit(s) under their own identity**, having reviewed it and
     taking responsibility for it as written. A single human-authored commit may be fast-forward merged.
  - A PR whose most recent commit is agent-authored (for example, fast-forwarding only agent commits, or agent
    commits pushed after a sign-off) breaks these rules and will be rejected.

### Mode B: IDE Assistant ("advanced autocomplete")

- **Never** run `git add`, `git commit`, `git push`, `git reset`, `git checkout -- <file>`, or otherwise change the
  index, history, or remotes. Edit files only.
- The human reviews every change, confirms it matches (or exceeds) what they would have written themselves, and
  commits it **under their own identity**.
- Don't stage on the human's behalf, and don't revert anything you didn't write in this session.

---

## 2. Honesty Requirements (Both Modes)

- **"I don't know" beats a plausible guess.** Never fabricate behavior, APIs, test results, or version numbers.
  Verify against the code, not against docs or memory.
- Never claim tests, linters, or checks passed unless you ran them and saw the result in this session.
- Don't describe planned work in the present tense. `ROADMAP.md` is the source of truth for project status.
- If you are unsure, or think the user's approach is wrong, say so **before** proceeding. Agreeing in order to be
  agreeable is a failure mode, not helpfulness.
- Don't weaken tests, linters, or security checks to make something pass. Report the failure instead.
- Keep changes minimal and focused. Don't refactor unrelated code in the same change.

---

## 3. Project Standards

- **Python 3.12+**, line length **120**.
- **Formatting and lint:** `black`, `isort` (profile `black`), `flake8`. CI runs all three plus `pytest`. Before
  committing:
  ```bash
  pre-commit run --all-files
  python3 -m pytest
  ```
- **Async first:** all I/O (database, network) must be non-blocking.
- **Pydantic V2** for all models and configuration. **Type hints** are required.
- **Database layer:** follow the DAO hierarchy (repository interface, generic SQLAlchemy implementation,
  engine-specific override only when a dialect requires it). See `CONTRIBUTING.md`.
- **Plugins:** new transports, DB backends, and crypto providers register via `entry_points` in the package's
  `pyproject.toml`.
- **Path-blind and stateless:** the Coordinator must never need a client's or worker's local filesystem paths.
- **Shared code** belongs in `dffmpeg-common`; don't duplicate it across coordinator/worker/client.
- **Security-sensitive areas** (HMAC signing/verification, timestamps, IP restrictions, path handling, stream
  storage) get extra scrutiny. Call out any change touching them explicitly in your summary.
- **Never commit secrets.** Use obvious placeholders (e.g. `FIXME_REPLACE_WITH_REAL_SECRET`). Never invent or
  reuse credentials.
- **Docs and changelog:** when behavior changes, update `docs/` and `CHANGELOG.md` (`[Unreleased]`) in the same
  change.

---

## 4. Terminal Hygiene

- Always bypass pagers (`git --no-pager ...`) and avoid commands that block on interactive input.
- If the same command or test fails twice in a row, stop and report what failed and why. No speculative
  trial-and-error loops.
