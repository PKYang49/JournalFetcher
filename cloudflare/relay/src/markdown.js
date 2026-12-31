import MarkdownIt from "markdown-it";

const BR_TAG_RE = /^<br\s*\/?>/i;
const SAFE_PROTOCOLS = /^(?:https?:|mailto:)/i;

function lineBreakRule(state, silent) {
  const match = BR_TAG_RE.exec(state.src.slice(state.pos));
  if (!match) {
    return false;
  }
  if (!silent) {
    state.push("hardbreak", "br", 0);
  }
  state.pos += match[0].length;
  return true;
}

function createRenderer() {
  const md = new MarkdownIt("commonmark", { html: false })
    .enable("table")
    .disable("image");

  md.validateLink = (url) => SAFE_PROTOCOLS.test(String(url ?? "").trim());
  md.inline.ruler.before("autolink", "line_break", lineBreakRule);

  const defaultLinkOpen = md.renderer.rules.link_open
    || ((tokens, idx, options, _env, self) => self.renderToken(tokens, idx, options));

  md.renderer.rules.link_open = (tokens, idx, options, env, self) => {
    tokens[idx].attrSet("target", "_blank");
    tokens[idx].attrSet("rel", "noopener noreferrer");
    return defaultLinkOpen(tokens, idx, options, env, self);
  };

  return md;
}

const renderer = createRenderer();

/**
 * Render LLM markdown into safe HTML for the discussion panel.
 * Raw HTML is escaped, images are left as text, only http(s)/mailto links are
 * allowed, and <br> outside code spans is turned into a hard line break so
 * multi-line table cells stay readable.
 */
export function renderMarkdown(markdown) {
  return renderer.render(String(markdown ?? ""));
}
