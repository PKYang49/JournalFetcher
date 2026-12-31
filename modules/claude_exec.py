"""Run `claude -p` non-interactively, with codex fallback on limit exhaustion.

Primary backend for the weekly pipeline:
- summaries:  claude -p with the latest Opus (`opus` alias)
- appraisals: claude -p with the latest Opus (`opus` alias; verified reachable on the
  subscription CLI 2026-10-20 — see AGENTS.md model table.)

Fallback: when claude reports a rate-limit / credit-exhausted error the
caller switches to the existing `codex exec` path for the rest of this
process. The Agent SDK credit resets monthly, so the next process invocation
tries claude again. We do not track spend locally — the authoritative signal
is the error claude itself returns when the credit runs out.

Auth: ANTHROPIC_API_KEY is deliberately stripped from the subprocess env so
claude uses the user's keychain OAuth login (Claude subscription / Agent SDK
credit), not a raw-API account.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

BASH_GATE_HOOK = Path(__file__).resolve().parent / "bash_gate_hook.py"
READ_AUDIT_HOOK = Path(__file__).resolve().parent / "read_audit_hook.py"

CLAUDE_SUMMARY_MODEL_ENV = "JOURNAL_FETCHER_CLAUDE_SUMMARY_MODEL"
CLAUDE_APPRAISAL_MODEL_ENV = "JOURNAL_FETCHER_CLAUDE_APPRAISAL_MODEL"
CLAUDE_SELECTION_MODEL_ENV = "JOURNAL_FETCHER_CLAUDE_SELECTION_MODEL"
CLAUDE_CHAT_MODEL_ENV = "JOURNAL_FETCHER_CLAUDE_CHAT_MODEL"

# All roles on Opus since 2026-12-15 (quality first; the lean CLI flags below
# made per-call overhead small enough that Opus summaries cost ~Haiku-level).
# Use the CLI's family aliases rather than pinned IDs: `claude -p --model opus`
# resolves to the newest Opus the installed CLI knows, so a CLI update moves
# every role to a new Opus release with no code change. Pin a specific ID via
# the *_MODEL_ENV overrides above if a release needs to be held back.
FALLBACK_CLAUDE_SUMMARY_MODEL = "opus"
FALLBACK_CLAUDE_APPRAISAL_MODEL = "opus"
FALLBACK_CLAUDE_SELECTION_MODEL = "opus"
FALLBACK_CLAUDE_CHAT_MODEL = "opus"
# Login probe only needs a round-trip; keep it on the cheapest model family.
CLAUDE_AUTH_PROBE_MODEL = "haiku"
CLAUDE_RESET_TIME_RE = re.compile(
    r"\bresets?\s+(\d{1,2})(?::(\d{2}))?\s*(am|pm)\b",
    re.IGNORECASE,
)

# Env passed to claude subprocess: full ambient env minus ANTHROPIC_API_KEY,
# so claude uses macOS keychain OAuth (subscription / Agent SDK credit)
# rather than a raw-API account. A minimal allowlist breaks keychain access
# because the keychain depends on session/user context (USER, LOGNAME, etc.)
# that we can't trim safely.

# Substrings (lowercased) in the claude error response that we treat as
# "Agent SDK credit exhausted / rate limited" → permanent switch to codex
# for the rest of this process.
LIMIT_ERROR_SIGNALS = (
    "rate_limit",
    "rate limit",
    "session limit",
    "hit your session limit",
    "billing_error",
    "billing error",
    "credit",
    "monthly limit",
    "usage limit",
    "agent sdk",
    "quota",
)

# Substrings (lowercased) meaning the keychain OAuth login itself is gone
# (expired refresh token, logged out). Unlike a usage limit this never resets
# on its own: the user must run `claude /login`, so callers alert instead of
# waiting out a 5h window.
AUTH_ERROR_SIGNALS = (
    "failed to authenticate",
    "not logged in",
    "please run /login",
    "oauth session expired",
    "oauth token has expired",
    "invalid authentication credentials",
)


# Process-local: flips to True on first ClaudeLimitError, stays True for the
# rest of this process. The Agent SDK credit refreshes monthly, so the next
# pipeline run starts fresh. `claude_limit_message` keeps the most recent
# usage-limit error text so a later claude-only call (e.g. appraisal after an
# already-exhausted Haiku classify) can re-raise with the original reset hint
# for retry_wait_seconds() to parse.
_session: dict[str, object] = {"claude_exhausted": False, "claude_limit_message": ""}


def mark_claude_exhausted(message: str = "") -> None:
    """Flag claude as exhausted for the rest of this process and remember the
    usage-limit error text. Call sites that hit a ClaudeLimitError outside
    `try_claude_or_fallback` (e.g. classify's direct run_claude_prompt) should
    use this instead of poking `_session` directly so the message is retained.
    """
    _session["claude_exhausted"] = True
    if message:
        _session["claude_limit_message"] = message


def _claude_only() -> bool:
    """When JOURNAL_FETCHER_CLAUDE_ONLY is truthy, never fall back to codex:
    a claude failure re-raises so the caller can defer/retry instead of
    silently producing a codex result. Default behaviour (unset) is unchanged.
    """
    return os.environ.get("JOURNAL_FETCHER_CLAUDE_ONLY", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )


def claude_only_mode() -> bool:
    """Public view of JOURNAL_FETCHER_CLAUDE_ONLY for callers that run their
    own claude → codex cascade (classify, curation)."""
    return _claude_only()


def raise_if_exhausted_claude_only(label: str) -> None:
    """In claude-only mode, re-raise the remembered usage limit when an
    earlier call this process already hit it, so the caller waits for the
    reset window instead of falling through to codex."""
    if _claude_only() and _session["claude_exhausted"]:
        print(
            f"  [info] {label}: 用量先前已達上限;claude-only 模式,不 fallback codex。",
            file=sys.stderr,
        )
        raise ClaudeLimitError(
            str(_session["claude_limit_message"])
            or "claude usage limit reached earlier this process"
        )


class ClaudeError(RuntimeError):
    """Base for claude -p call failures."""


class ClaudeLimitError(ClaudeError):
    """Claude -p reported rate-limit / credit exhaustion. Caller switches
    permanently to codex for the remainder of this process."""


class ClaudeAuthError(ClaudeError):
    """Claude -p could not authenticate (OAuth expired / logged out). Only a
    manual `claude /login` fixes it; waiting for a usage window does not."""


def resolve_claude_cli() -> str:
    """Return the claude CLI path; cover launchd-missing PATH locations."""
    found = shutil.which("claude")
    if found:
        return found
    for path in (
        Path.home() / ".local" / "bin" / "claude",
        Path("/opt/homebrew/bin/claude"),
    ):
        if path.exists():
            return str(path)
    raise FileNotFoundError("claude CLI not found")


def claude_env() -> dict[str, str]:
    """Build env for the claude subprocess.

    - Strips ANTHROPIC_API_KEY so claude uses keychain OAuth (subscription /
      Agent SDK credit), not a raw-API account.
    - Backfills USER / LOGNAME from the current uid if they are missing.
      launchd-spawned processes get a near-empty env (just PATH/HOME from
      the plist), and macOS Keychain auth fails with "Not logged in" unless
      USER/LOGNAME identify the keychain owner.
    """
    env = dict(os.environ)
    env.pop("ANTHROPIC_API_KEY", None)
    if not env.get("USER") or not env.get("LOGNAME"):
        try:
            import pwd

            name = pwd.getpwuid(os.getuid()).pw_name
            env.setdefault("USER", name)
            env.setdefault("LOGNAME", name)
        except (ImportError, KeyError):
            pass
    return env


def get_claude_summary_model() -> str:
    return os.getenv(CLAUDE_SUMMARY_MODEL_ENV) or FALLBACK_CLAUDE_SUMMARY_MODEL


def get_claude_appraisal_model() -> str:
    return os.getenv(CLAUDE_APPRAISAL_MODEL_ENV) or FALLBACK_CLAUDE_APPRAISAL_MODEL


def get_claude_selection_model() -> str:
    return os.getenv(CLAUDE_SELECTION_MODEL_ENV) or FALLBACK_CLAUDE_SELECTION_MODEL


def get_claude_chat_model() -> str:
    return os.getenv(CLAUDE_CHAT_MODEL_ENV) or FALLBACK_CLAUDE_CHAT_MODEL


def _is_limit_signal(text: str) -> bool:
    lower = text.lower()
    return any(signal in lower for signal in LIMIT_ERROR_SIGNALS)


def _is_auth_signal(text: str) -> bool:
    lower = text.lower()
    return any(signal in lower for signal in AUTH_ERROR_SIGNALS)


def _claude_error_details(stdout: str, stderr: str) -> tuple[str, type[ClaudeError]]:
    """Extract an error message before truncation and pick its error class.

    For JSON output only the `result` message and `api_error_status` are
    inspected — never the raw JSON, whose field names (e.g. `fallback_credit`)
    would otherwise match a limit signal and misreport every failure as a
    usage limit.
    """
    raw = (stderr or stdout or "").strip()
    payload: dict[str, object] | None = None
    for candidate in (stdout, stderr):
        try:
            parsed = json.loads(candidate)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(parsed, dict):
            payload = parsed
            break

    if payload is None:
        message = raw
        status = None
    else:
        message = str(payload.get("result", "")).strip() or (stderr or "").strip()
        status = payload.get("api_error_status")

    if status == 401 or _is_auth_signal(message):
        return message[:400], ClaudeAuthError
    if status == 429 or _is_limit_signal(message):
        return message[:400], ClaudeLimitError
    return message[:400], ClaudeError


def retry_wait_seconds(
    error_text: str,
    *,
    fallback_seconds: int,
    buffer_seconds: int = 120,
    now: datetime | None = None,
) -> tuple[int, datetime | None]:
    """Return wait seconds from Claude's ``resets H:MMam/pm`` message.

    The reset timestamp is interpreted in Asia/Taipei, matching the Claude CLI
    message on this host. If no reset time can be parsed, use the configured
    fallback. A short buffer avoids retrying exactly on the reset boundary.
    """
    match = CLAUDE_RESET_TIME_RE.search(error_text)
    if not match:
        return fallback_seconds, None

    tz = ZoneInfo("Asia/Taipei")
    current = now.astimezone(tz) if now is not None else datetime.now(tz)
    hour = int(match.group(1))
    minute = int(match.group(2) or 0)
    meridiem = match.group(3).lower()
    hour = hour % 12 + (12 if meridiem == "pm" else 0)
    reset_at = current.replace(hour=hour, minute=minute, second=0, microsecond=0)

    if reset_at <= current:
        # A reset just passed while the failing request was returning. Retry
        # after the safety buffer instead of incorrectly waiting another day.
        if current - reset_at <= timedelta(minutes=15):
            return max(buffer_seconds, 1), reset_at
        reset_at += timedelta(days=1)

    wait = max(1, int((reset_at - current).total_seconds()) + buffer_seconds)
    return wait, reset_at


def run_claude_prompt(
    prompt: str,
    *,
    model: str,
    timeout: int = 1800,
    system_prompt: str | None = None,
    enable_web_search: bool = False,
    read_dirs: list[Path | str] | None = None,
    bash_commands: list[str] | None = None,
    read_log: Path | None = None,
) -> tuple[str, float]:
    """Run `claude -p --model <model> --output-format json` once.

    The full caller prompt goes through stdin (not ARG_MAX-bounded). cwd is
    a tmpdir so claude does not auto-load the project's CLAUDE.md / skills.

    `system_prompt`: when provided, it is written to a tempfile and appended
    to claude's default system prompt via `--append-system-prompt-file`.
    Claude auto-caches the system block (1-hour ephemeral cache), so passing
    a stable system prompt across articles in the same week turns most calls
    into cache reads (~10% of full input price) instead of full ingests.

    `enable_web_search`: when True, exposes WebSearch + WebFetch tools and
    pre-grants permission. Adds a server-side fee per search (~$0.01-0.03)
    and 30-90s runtime per call, but lets the model actually fulfil SKILL.md
    SECTION-0 external-search requirements (author background, journal IF,
    editorial/commentary) instead of hallucinating from memory.

    `read_dirs`: when provided, each directory is passed via --add-dir and
    the Read and Grep tools are added to the allowed set so the model can
    locate and lazily pull on-disk files (JAMA Users' Guides, supplement
    protocols) only when relevant. Cwd is still a tmpdir, so both are
    constrained to these explicit dirs.

    `bash_commands`: when provided, the Bash tool is exposed but gated by a
    PreToolUse hook (registered via a temp --settings file) that allows only
    commands starting with one of these prefixes and denies everything else.
    A `Bash(prefix:*)` allowlist alone does NOT restrict Bash in headless
    mode, so the hook is what makes this a tight, single-helper capability
    (e.g. the editorial-fetch helper) rather than a general shell.

    `read_log`: with `read_dirs`, a PostToolUse hook appends the path of
    every file the model Reads to this file, so the caller can check whether
    the files it asked for (e.g. figure pages) were actually opened.

    Returns (result_text, total_cost_usd).
    Raises ClaudeLimitError on rate/credit exhaustion; ClaudeError otherwise.
    """
    try:
        cli = resolve_claude_cli()
    except FileNotFoundError as e:
        raise ClaudeError(str(e)) from e

    sys_file: tempfile._TemporaryFileWrapper | None = None
    cmd = [
        cli,
        "-p",
        "請依照輸入內容完成任務，只輸出指定的最終結果。",
        "--model",
        model,
        "--output-format",
        "json",
        # Strip per-machine sections (cwd, env, git status, memory paths) from
        # the system prompt so the cache key is identical across processes /
        # machines / weeks. Required for the cache to actually hit on reruns.
        "--exclude-dynamic-system-prompt-sections",
        # No call here uses MCP servers or slash skills. Without these flags
        # the CLI loads the user's whole MCP / plugin setup, and the skill
        # listing + MCP instructions + deferred-tool list land in the user
        # message, where they vary with MCP connect timing and miss the cache:
        # measured 2026-12-15, Opus summary re-wrote ~25-28k tokens per call
        # (~$0.18 API-eq) vs ~3-4k (~$0.04) with them stripped.
        "--strict-mcp-config",
        "--disable-slash-commands",
    ]
    if system_prompt:
        sys_file = tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            suffix=".md",
            prefix="claude_sys_",
            delete=False,
        )
        try:
            sys_file.write(system_prompt)
            sys_file.flush()
        finally:
            sys_file.close()
        cmd.extend(["--append-system-prompt-file", sys_file.name])

    # Compose the visible tool list from feature flags. --tools restricts the
    # visible set (no Bash/Edit leakage); --allowedTools pre-grants permission
    # so -p mode does not stall on a permission prompt. Both are required:
    # --tools alone still hits permission gating in non-interactive runs.
    tool_names: list[str] = []
    allowed: list[str] = []
    hooks: dict[str, list[dict]] = {}
    settings_file: tempfile._TemporaryFileWrapper | None = None
    if enable_web_search:
        tool_names.extend(["WebSearch", "WebFetch"])
        allowed.extend(["WebSearch", "WebFetch"])
    if read_dirs:
        for d in read_dirs:
            cmd.extend(["--add-dir", str(d)])
        # Grep alongside Read: on-demand files (200+ page protocols, ~400k
        # chars) are unusable without a way to locate sections; Read alone
        # forces paging through 2000-line chunks and the model gives up.
        # Both are read-only; cwd is a tmpdir and only --add-dir dirs are
        # reachable.
        tool_names.extend(["Read", "Grep"])
        allowed.extend(["Read", "Grep"])
        if read_log is not None:
            audit_cmd = " ".join(
                shlex.quote(part)
                for part in (sys.executable or "python3", str(READ_AUDIT_HOOK), str(read_log))
            )
            hooks["PostToolUse"] = [
                {"matcher": "Read", "hooks": [{"type": "command", "command": audit_cmd}]}
            ]
    if bash_commands:
        # Expose Bash (--tools) but gate it with a PreToolUse hook that allows
        # only the listed command prefixes — a Bash(prefix:*) allowlist does
        # not restrict Bash in headless mode, the hook does.
        tool_names.append("Bash")
        hook_cmd = " ".join(
            [shlex.quote(sys.executable or "python3"), shlex.quote(str(BASH_GATE_HOOK))]
            + [shlex.quote(prefix) for prefix in bash_commands]
        )
        hooks["PreToolUse"] = [
            {
                "matcher": "Bash",
                "hooks": [{"type": "command", "command": hook_cmd}],
            }
        ]
    if hooks:
        settings_file = tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            suffix=".json",
            prefix="claude_settings_",
            delete=False,
        )
        try:
            json.dump({"hooks": hooks}, settings_file)
            settings_file.flush()
        finally:
            settings_file.close()
        cmd.extend(["--settings", settings_file.name])
    if tool_names:
        cmd.extend(["--tools", ",".join(tool_names)])
        if allowed:
            cmd.extend(["--allowedTools", ",".join(allowed)])
    # Text-only calls deliberately keep the default tool set: with `--tools ""`
    # (or a trimmed set such as "Read") Opus 5.5 skipped extended thinking on
    # ~half the calls and wrote its scratch work into the result text
    # (tested 2026-12-15), which breaks the two-line summary format.

    try:
        result = subprocess.run(
            cmd,
            input=prompt,
            cwd=tempfile.gettempdir(),
            env=claude_env(),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as e:
        raise ClaudeError(f"claude -p timed out after {timeout}s") from e
    finally:
        for tmp in (sys_file, settings_file):
            if tmp is not None:
                try:
                    os.unlink(tmp.name)
                except OSError:
                    pass

    if result.returncode != 0:
        msg, error_cls = _claude_error_details(result.stdout, result.stderr)
        if error_cls is ClaudeLimitError:
            raise ClaudeLimitError(msg or "rate_limit")
        raise error_cls(f"claude -p exit {result.returncode}: {msg}")

    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as e:
        raise ClaudeError(
            f"failed to parse claude -p JSON: {e}; stderr={result.stderr[:200]}"
        ) from e

    if payload.get("is_error"):
        err_text = str(payload.get("result", "")).strip()
        if payload.get("api_error_status") == 401 or _is_auth_signal(err_text):
            raise ClaudeAuthError(f"claude -p reported error: {err_text[:400]}")
        if _is_limit_signal(err_text):
            raise ClaudeLimitError(err_text or "rate_limit (no message)")
        raise ClaudeError(f"claude -p reported error: {err_text[:400]}")

    text = str(payload.get("result", "")).strip()
    cost = float(payload.get("total_cost_usd") or 0.0)
    if not text:
        raise ClaudeError("claude -p returned empty result")
    return text, cost


def try_claude_or_fallback(
    prompt: str,
    *,
    claude_model: str,
    fallback: Callable[[], str | None],
    timeout: int = 1800,
    label: str = "",
    system_prompt: str | None = None,
    enable_web_search: bool = False,
    read_dirs: list[Path | str] | None = None,
    bash_commands: list[str] | None = None,
    read_log: Path | None = None,
) -> tuple[str | None, str]:
    """Try claude first; on error fall back to `fallback()`.

    - On ClaudeLimitError: flips the process-local exhausted flag → all
      later calls in this process skip claude entirely.
    - On other ClaudeError (timeout, parse, transient): falls back this
      one call only, claude will be tried again on the next call.

    `system_prompt` is forwarded to `run_claude_prompt` for prompt caching;
    `enable_web_search` exposes WebSearch+WebFetch; `read_dirs` exposes the
    Read tool over those dirs. The codex fallback receives a single combined
    prompt — the caller is responsible for joining system + user content and
    wiring any codex-side file/web access on its own.

    Returns (text, backend) where backend is "claude" or "codex".
    """
    # Already exhausted earlier this process (e.g. by a Haiku classify call).
    # In claude-only mode we must NOT silently fall through to codex below —
    # re-raise so the caller defers/waits for the reset window. Without this,
    # an on-demand appraisal whose classify already tripped the limit would run
    # on codex, fail, and be marked terminally failed instead of deferred.
    if _claude_only() and _session["claude_exhausted"]:
        print(
            f"  [info] {label or 'claude'} {claude_model}: 用量先前已達上限;"
            f" claude-only 模式,不 fallback codex。",
            file=sys.stderr,
        )
        raise ClaudeLimitError(
            str(_session["claude_limit_message"])
            or "claude usage limit reached earlier this process"
        )
    if not _session["claude_exhausted"]:
        try:
            text, _cost = run_claude_prompt(
                prompt,
                model=claude_model,
                timeout=timeout,
                system_prompt=system_prompt,
                enable_web_search=enable_web_search,
                read_dirs=read_dirs,
                bash_commands=bash_commands,
                read_log=read_log,
            )
            return text, "claude"
        except ClaudeLimitError as e:
            mark_claude_exhausted(str(e))
            if _claude_only():
                print(
                    f"  [info] {label or 'claude'} {claude_model}: 用量已達上限 "
                    f"({str(e)[:120]});claude-only 模式,不 fallback codex。",
                    file=sys.stderr,
                )
                raise
            print(
                f"  [info] {label or 'claude'} {claude_model}: 用量已達上限 "
                f"({str(e)[:120]});本次 process 後續改用 codex。",
                file=sys.stderr,
            )
        except ClaudeError as e:
            if _claude_only():
                print(
                    f"  [warn] {label or 'claude'} {claude_model}: {str(e)[:120]};"
                    f" claude-only 模式,不 fallback codex。",
                    file=sys.stderr,
                )
                raise
            print(
                f"  [warn] {label or 'claude'} {claude_model}: {str(e)[:120]};"
                f" 本次改走 codex,後續仍會嘗試 claude。",
                file=sys.stderr,
            )
    return fallback(), "codex"


def verify_claude_auth(timeout: int = 120) -> None:
    """Cheap Haiku round-trip proving the OAuth login works.

    Raises ClaudeAuthError if still logged out. Any other outcome (success,
    usage limit, transient error) returns normally: those are not auth
    problems, and the real call that follows will surface them itself.
    """
    try:
        run_claude_prompt(
            "Reply with OK.",
            model=CLAUDE_AUTH_PROBE_MODEL,
            timeout=timeout,
        )
    except ClaudeAuthError:
        raise
    except ClaudeError:
        return


def claude_exhausted_this_run() -> bool:
    """Test helper: whether the exhausted flag is set in this process."""
    return _session["claude_exhausted"]


def reset_claude_exhausted() -> None:
    """Clear the process-local exhausted flag so the next call tries claude
    again. Used by the appraisal wait-and-resume loop after Claude's reported
    usage-limit reset time.
    """
    _session["claude_exhausted"] = False
    _session["claude_limit_message"] = ""
