// Clean-up applied to a finished Gemini answer before it is stored and shown.

const REDIRECT_RE = /https:\/\/vertexaisearch\.cloud\.google\.com\/grounding-api-redirect\/[\w-]+=*/g;
const LINK_TIMEOUT_MS = 4000;
// Keeps one answer well below the Worker's subrequest limit.
const MAX_RESOLVED_LINKS = 24;
const MAX_GROUNDING_SOURCES = 8;
const SOURCE_LABEL_MAX = 90;

// ── Formulas ─────────────────────────────────────────────────────────────
// The panel has no formula renderer, so `$P = .003$` would show its source.
const SYMBOLS = {
  ge: "≥", geq: "≥", le: "≤", leq: "≤", ne: "≠", neq: "≠", approx: "≈", sim: "~",
  pm: "±", times: "×", cdot: "·", div: "÷", infty: "∞", sqrt: "√", sum: "Σ",
  rightarrow: "→", to: "→", leftarrow: "←", uparrow: "↑", downarrow: "↓",
  alpha: "α", beta: "β", gamma: "γ", delta: "δ", Delta: "Δ", epsilon: "ε", kappa: "κ",
  lambda: "λ", mu: "μ", rho: "ρ", sigma: "σ", tau: "τ", chi: "χ", omega: "ω",
  quad: " ", ln: "ln", log: "log", exp: "exp", min: "min", max: "max",
};
const ACCENTS = { dot: "\u0307", bar: "\u0304", hat: "\u0302", overline: "\u0304" };
const SUPERSCRIPTS = { "-": "⁻", "+": "⁺", ...Object.fromEntries([..."⁰¹²³⁴⁵⁶⁷⁸⁹"].entries()) };
const SUBSCRIPTS = Object.fromEntries([..."₀₁₂₃₄₅₆₇₈₉"].entries());

function formulaToText(formula) {
  let out = formula;
  let before;
  do {
    before = out;
    out = out
      .replace(/\\(?:text|mathrm|mathbf|mathit|operatorname)\{([^{}]*)\}/g, "$1")
      .replace(/\\(dot|bar|hat|overline)\{([^{}])\}/g, (_m, name, letter) => letter + ACCENTS[name])
      .replace(/\\frac\{([^{}]*)\}\{([^{}]*)\}/g, "$1/$2");
  } while (out !== before);
  out = out
    .replace(/\\([%&#_$])/g, "$1")
    .replace(/\\[,;:! ]/g, " ")
    .replace(/\\([a-zA-Z]+)/g, (match, name) => SYMBOLS[name] ?? match)
    .replace(/\^(?:\{([-+\d]+)\}|(\d))/g, (_m, group, digit) => (
      [...(group ?? digit)].map((char) => SUPERSCRIPTS[char]).join("")
    ))
    .replace(/_(?:\{(\w+)\}|(\d))/g, (_m, group, digit) => (
      [...(group ?? digit)].map((char) => SUBSCRIPTS[char] ?? char).join("")
    ));
  // Anything still unknown: showing the source beats showing a wrong formula.
  return /[\\{}^]/.test(out) ? null : out.replace(/ {2,}/g, " ").trim();
}

/** Replace LaTeX formulas with plain text; code spans and prices stay as they are. */
export function plainFormulas(markdown) {
  const convert = (part) => part
    .replace(/\\\((.+?)\\\)|\\\[(.+?)\\\]|\$\$([^$\n]+)\$\$/g, (match, a, b, c) => (
      formulaToText(a ?? b ?? c) ?? match
    ))
    .replace(/\$(?!\s)([^$\n]+?)(?<!\s)\$(\d?)/g, (match, formula, digit) => {
      // "$5–$10": two prices, not a formula.
      if (digit && !formula.includes("\\")) return match;
      const plain = formulaToText(formula);
      return plain === null ? match : plain + digit;
    });
  return String(markdown ?? "")
    .split(/(```[\s\S]*?```|`[^`\n]*`)/)
    .map((part, index) => (index % 2 ? part : convert(part)))
    .join("");
}

// ── Source links ─────────────────────────────────────────────────────────
/** Where a Google redirect leads: a URL, "" when the link is dead, or the
 * redirect itself when that could not be found out in time. */
async function resolveRedirect(url, fetchImpl) {
  try {
    const response = await fetchImpl(url, {
      redirect: "manual", signal: AbortSignal.timeout(LINK_TIMEOUT_MS),
    });
    await response.body?.cancel();
    const location = response.headers.get("Location") || "";
    if (/^https?:\/\//i.test(location)) return location;
    return response.status === 404 || response.status === 410 ? "" : url;
  } catch {
    return url;
  }
}

function sourceLabel(url, title) {
  let label = title;
  try {
    const { hostname, pathname } = new URL(url);
    // Google only gives the domain as title; the path tells sources apart.
    if (!hostname.startsWith("vertexaisearch.")) {
      label = decodeURIComponent(hostname.replace(/^www\./, "") + pathname.replace(/\/$/, ""));
    }
  } catch {
    // Keep the title.
  }
  const safe = label.replace(/[[\]\\`*_<>\r\n]/g, (char) => (char === "_" ? "\\_" : " ")).trim();
  return safe.length > SOURCE_LABEL_MAX ? `${safe.slice(0, SOURCE_LABEL_MAX)}…` : safe;
}

/** Swap Google's redirect links for the pages they lead to, drop dead ones,
 * and list the sources the answer does not link to itself. */
export async function withDirectSources(markdown, groundingChunks, fetchImpl) {
  let text = String(markdown || "").trimEnd();
  const sources = (groundingChunks || [])
    .map((chunk) => ({ uri: String(chunk?.web?.uri || "").trim(), title: String(chunk?.web?.title || "") }))
    .filter(({ uri }) => /^https?:\/\//i.test(uri));
  const redirects = [...new Set([
    ...(text.match(REDIRECT_RE) || []),
    ...sources.flatMap(({ uri }) => uri.match(REDIRECT_RE) || []),
  ])].slice(0, MAX_RESOLVED_LINKS);
  const targets = new Map(await Promise.all(
    redirects.map(async (url) => [url, await resolveRedirect(url, fetchImpl)]),
  ));

  text = text.replace(/\[([^\]\n]*)\]\((https:\/\/vertexaisearch[^\s)]+)\)/g, (match, label, url) => (
    targets.get(url) === "" ? `${label}（來源連結失效）` : match
  ));
  // Parentheses would end a Markdown link early.
  const inLink = (url) => url.replace(/\(/g, "%28").replace(/\)/g, "%29");
  text = text.replace(REDIRECT_RE, (url) => inLink(targets.get(url) ?? url));

  const listed = new Set();
  const lines = [];
  for (const { uri, title } of sources) {
    const url = targets.get(uri) ?? uri;
    if (!url || listed.has(url) || text.includes(inLink(url))) continue;
    listed.add(url);
    lines.push(`- [${sourceLabel(url, title || url)}](${inLink(url)})`);
    if (lines.length >= MAX_GROUNDING_SOURCES) break;
  }
  return lines.length ? `${text}\n\n---\n**外部查證來源：**\n${lines.join("\n")}` : text;
}
