# Journal Fetcher — Agent 共用指南

> 這份檔案是 Claude Code 與 Codex 共用的專案規範。本機的 `CLAUDE.md` 是指向本檔的 symlink，所以兩個工具讀到的內容完全一致。

## 專案目標

- **互動模式**：抓取數本期刊最新文章列表，生成繁體中文摘要，terminal 勾選後下載 PDF（評讀由使用者另行處理）。
- **週報模式**：每週一自動抓 13 本期刊、生成四句中文摘要，渲染成 HTML 部署到 Cloudflare Static Assets，並推播連結到 Discord。每週自選 N 篇進行完整文獻評讀；使用者可在 HTML 上「請求評讀」追加個別文章。GitHub repository 與自動 push 僅保留為版本紀錄，不提供正式網站。

## 執行環境

- Python 3.10+。
- 本機在機構內網：PDF 下載**無需 VPN 或 cookie**，直接用 DOI 打期刊網站即可。
- 設定全部走 `.env`，**不 hardcode**。
- **不需要 Anthropic API key、也不需要 OpenAI API key** — 兩個 backend 都靠 CLI 訂閱登入：
  - claude → macOS keychain OAuth（Agent SDK 月額度）
  - codex → `~/.codex/config.toml` + `auth.json`

## 期刊清單（13 本）

期刊 key → PubMed journal name 的對照見 `modules/pubmed.py::JOURNAL_QUERIES`（13 本）。
`JOURNAL_DEFAULT_WINDOW`（同檔）為部分期刊指定歷史抓取區間，覆寫預設 7d —— 目前 BJSM（90–100d，改走 crossref 抓）與 Heart（90–97d）。

## 雙後端契約（重要）

```
summarize_one / appraise_pdf / classify
        │
        ▼
_run_<role>_prompt (各檔自己的 wrapper)
        │
        ▼
modules/claude_exec.py :: try_claude_or_fallback
        │
   ┌────┴────┐
   ▼         ▼
 claude -p   codex exec   ← Codex 是這條路徑
 (Opus 5.5   (GPT 5.6 sol 摘要
  全角色)     GPT 6.3 astra 評讀)
```

**切換規則**：

- `ClaudeLimitError`（錯誤訊息含 `rate_limit` / `billing` / `credit` / `monthly limit` / `usage limit` / `quota` / `agent sdk` 等子字串）→ **永久切換**：設 `_session["claude_exhausted"] = True`，本 process 之後所有呼叫直接走 codex。下個 process（下次 run）重新從 claude 嘗試。
- `ClaudeAuthError`（`Failed to authenticate` / `Not logged in` / `api_error_status` 401）→ OAuth 過期，**等不會好、要人工 `claude /login`**。claude-only 評讀不當成撞限：on-demand worker 記 `deferred`（reason `claude_auth_expired`，~10 分鐘後重試；仍過期時每輪只打一次 Haiku 探測 `verify_claude_auth`），週報 `appraise_with_resume` 每 15 分鐘探測、最多等 20h；兩者都經 `weekly/claude_auth_alert.py` 推 Discord 提醒（每 6h 最多一次，標記檔 `data/claude_auth_alert.json`）。⚠️ limit 判斷只看 `result` 訊息與 `api_error_status`，**不可對整段 raw JSON 比對**：CLI 的 JSON 永遠帶 `fallback_credit` 欄位，會誤中 `credit`（2026-W43 因此把 OAuth 過期誤判成撞限、白等 5h）。
- 其他 `ClaudeError`（timeout、parse、暫時性 5xx）→ **單次 fallback**：本次走 codex，後續仍會繼續試 claude。
- 設計刻意：使用者明確**不開 usage credits**，所以額度歸零時 claude 端會直接回錯，fallback 是唯一信號。**不要在程式內自己算用量**。
- **週報 / on-demand 預設全程 claude-only（2026-12-15 起）**：`run_weekly` 一開始就設 `JOURNAL_FETCHER_CLAUDE_ONLY=1`，摘要 / 短評 / classify / 選文 / 評讀撞限都**等下一個 5h 視窗續跑**，不交給 codex。上面的切換規則只在明確允許 codex 時適用：`run_weekly --allow-codex`（摘要 / classify / 選文）、`--appraise-allow-codex`（評讀）、`request_appraisal --backend codex`。
- **選文走自己的 cascade**（`select_top_articles`，不經 `try_claude_or_fallback`）：claude-only 時 claude Opus → 再試一次 claude → 規則式 `_fallback_select`；允許 codex 時 claude → codex → 規則式。因為「模型回了東西但不是合法 JSON」也要能換手，而 `try_claude_or_fallback` 只在 `ClaudeError` 時換。
- 等待續跑的細節詳見 [launchd 排程 → 評讀的用量上限策略](#評讀的用量上限策略claude-only-opus--5h-續跑)。

## 模型對照

| 角色 | Claude（主） | Codex（fallback） | 覆寫 env |
|---|---|---|---|
| 摘要 / 短評 / classify | `opus`（alias，現解析為 `claude-opus-5-5`） | `gpt-5.6-sol` | `JOURNAL_FETCHER_CLAUDE_SUMMARY_MODEL` / `JOURNAL_FETCHER_CODEX_MODEL` |
| 完整評讀 | `opus`（alias，現解析為 `claude-opus-5-5`） | `gpt-6.3-astra` | `JOURNAL_FETCHER_CLAUDE_APPRAISAL_MODEL` / `JOURNAL_FETCHER_APPRAISAL_MODEL` |
| 週報選文（curation） | `opus`（alias，現解析為 `claude-opus-5-5`） | `gpt-5.6-sol` | `JOURNAL_FETCHER_CLAUDE_SELECTION_MODEL` / `JOURNAL_FETCHER_CODEX_MODEL` |
| 文章討論（對話框） | Worker 直連 Gemini API（`gemini-helium`，SSE 串流） | 本機 `claude -p`（Gemini 失敗、或還沒有全文時） | Worker var `GEMINI_CHAT_MODEL` / `JOURNAL_FETCHER_CLAUDE_CHAT_MODEL` |

**Claude 端用 family alias、不寫死版本（2026-12-22 起）**：三個角色的預設都是 `opus`，登入探測是 `haiku`。`claude -p --model opus` 由已安裝的 CLI 解析成它認得的最新 Opus（2026-12-22 實測 CLI 2.1.347：`opus` → `claude-opus-5-5`、`haiku` → `claude-haiku-5-5`），所以新 Opus 出來後只要 CLI 自動更新，全部角色就跟著升，不用改程式。要鎖定某一版（例如新版有問題想先擋住）：在 `.env` 設對應的 `JOURNAL_FETCHER_CLAUDE_*_MODEL=claude-opus-5-5`。實際跑到哪個模型看 CLI JSON 的 `modelUsage`。

**評讀用最新 Opus 5.5**（2026-10-20 從 Opus 5 升上來；Opus 5 則是 2026-07-25 從 4.8 升）：`claude-opus-5-5` 已實測（2026-10-20，`modelUsage` 回報 `claude-opus-5-5`）。先前 Opus 5 的紀錄：可透過 `claude -p --model` 訂閱 CLI 服務（`modelUsage` 回報 `claude-opus-5`、非 alias；亂填 `claude-opus-99` 會 `is_error:true`）。評讀走 CLI 訂閱額度、非 raw API，故只需改 model 字串、無 API 參數變更（`modules/claude_exec.py::FALLBACK_CLAUDE_APPRAISAL_MODEL`）。⚠️ Opus 5 / 5.5 的正式定價與 tokenizer 尚未查證（單次小 prompt 實測成本與 4.8 同量級，但不足以當定價依據）；先前 4.8 那段「$5/$25、新 tokenizer +35% tokens」的成本估算未在 Opus 5 上重新驗證，月成本與撞限頻率需觀察首週實跑再校正。

**Codex 備援模型怎麼決定**（`modules/codex_model.py`）：評讀用 `~/.codex/config.toml` 的預設 `model`（目前 `gpt-6.3-astra`），沒有 config 才用 `FALLBACK_APPRAISAL_MODEL`；摘要 / 選文用「預設模型往前一個 minor 版」，但只認 `gpt-X.Y` 格式，帶後綴（如 `-astra`）時落到 `FALLBACK_SUMMARY_MODEL`（`gpt-5.6-sol`）。兩者都可用 env 覆寫。2026-12-15 實測 `gpt-5.6-sol` / `gpt-6.3-astra` 都可由 `codex exec -m` 呼叫。

**全角色改用 Opus 5.5（2026-12-15 起）**：摘要 / 短評 / classify 與選文的預設從 Haiku 4.5 / Sonnet 5 改成 `claude-opus-5-5`（`FALLBACK_CLAUDE_SUMMARY_MODEL` / `FALLBACK_CLAUDE_SELECTION_MODEL`），理由是品質優先。同日加上 `--strict-mcp-config` + `--disable-slash-commands` 後每次呼叫的 overhead 大減，實測 Opus 摘要每篇 ~$0.05–0.06 API 等價（≈ 原本 Haiku 帶 overhead 的量級），143 篇約佔一個 5h 窗口 25–30%；Opus 選文單次 ~30 秒。登入探測 `verify_claude_auth` 固定用 `haiku` alias（`CLAUDE_AUTH_PROBE_MODEL`）。classify 的 `source` 值仍叫 `"haiku"`（歷史名稱，代表 claude 那層）。想退回：`.env` 設 `JOURNAL_FETCHER_CLAUDE_SUMMARY_MODEL=claude-haiku-4-5`、`JOURNAL_FETCHER_CLAUDE_SELECTION_MODEL=claude-sonnet-5`。

**（歷史）選文用 Sonnet 5**（2026-09-07 – 2026-12-15）：`weekly/select_articles.py` 原本是 codex-only，2026-W37 遇上 codex CLI 的 models cache 損毀 + refresh timeout，整週 7 篇全掉到 `_fallback_select` 規則式選文、卡片 reason 變成同一句樣板。現在改成 **claude Sonnet 主 → codex `gpt-5.4` 備 → 規則式**（三層都失敗才用規則式，且會印 warn）。選 Sonnet 的理由：選文要一次讀完 ~100 篇 abstract（實測 prompt ~305k 字元 / ~100k tokens），判斷比摘要重、比評讀輕，剛好夾在 Haiku 與 Opus 之間；實測單次 ~71 秒。`selection_raw.json` 多存 `backend` 欄位，事後可查當週是誰選的。

## 一個一定不能踩的雷：launchd 環境的 claude auth

`modules/claude_exec.py::claude_env()` 做兩件事：

1. 移除 `ANTHROPIC_API_KEY`（強制走 keychain OAuth = 訂閱計費，不是 raw API）。
2. **若 `USER` 或 `LOGNAME` 沒設，從目前 uid 反查並補上**。

launchd 啟動的 process env 幾乎是空的（只有 plist 裡寫的 PATH/HOME）。macOS Keychain 需要 `USER` / `LOGNAME` 識別 owner，否則 `claude -p` 30ms 就回 `"Not logged in · Please run /login"`，整條 claude 路徑全部失效、100% fallback 到 codex。

**修這段時務必保留 `USER` / `LOGNAME` 的 backfill 邏輯**，不然週日 03:00 launchd 跑出來的就只剩 codex。

## 檔案結構

目錄結構請直接看 repo（`ls modules/ weekly/`）。兩個 `ls` 看不出來、但會影響行為的點：

- `skills/literature-appraisal/references/`：**local-only**，在 `.gitignore`（JAMA 版權內容不放進 public repo），只破例追蹤 `output_quality_style_guide.md`。本機沒這目錄時 helper 自動 return ""（graceful degradation），不會炸。
- `docs/`：Cloudflare Static Assets 的來源目錄，同時 commit 進 GitHub 留存版本。
- `CLAUDE.md` 是指向 `AGENTS.md` 的 symlink，本身在 `.gitignore`。

## 互動模式 Phase

### Phase 1 — 抓取文章列表（`modules/pubmed.py`）
- 工具：PubMed E-utilities（免費、無需 API key）。`&email=` 帶上避免被限速。
- 端點：`esearch.fcgi`（找 PMID）+ `efetch.fcgi`（取 metadata）。
- 搜尋條件：`<journal> AND "last 30 days"[dp] AND hasabstract[text]`，按 pub date 排序。
- 輸出 dict：`{pmid, title, abstract, doi, journal, authors, year, volume, issue, pages, pub_type, pub_types}`。

### Phase 2a — 中文摘要（`modules/summarize.py`）
- 主要：`claude -p --model opus --output-format json`，prompt 透過 stdin，`cwd=tmpdir`。
- Fallback：`codex exec` GPT 5.6 sol（整個 process 永久切換）。
- System prompt：三句話（研究設計/族群、主要發現、臨床意義），≤ 120 字。循序執行（避免 session 互搶）。

### Phase 2b — 勾選介面（`modules/selector.py`）
- `questionary` checkbox，顯示「[期刊] 標題 + 摘要」。

### Phase 3 — PDF 下載（`modules/downloader.py`）
- 機構內網 IP 授權，直接 GET。
- 策略：DOI redirect → 期刊頁面找 PDF link；備援 Unpaywall API。
- 儲存：`output/pdfs/{pmid}_{first_author}_{year}.pdf`。
- 失敗記到 `output/download_failures.log`，不中斷流程。
- 已知 quirk：OUP（EHJ）下載要走 `page.request.get` 不是 `page.goto`；NEJM 單 DOI 場景 Playwright + homepage warmup 優於 nodriver。

#### ego lite 路徑（`modules/ego_browser.py`，2026-07-24）

需要真實瀏覽器 profile 的下載改走 **ego lite**（`ego-browser` CLI）。相對 Claude-in-Chrome 的關鍵差異：ego 給 **CLI + Node runtime**，所以能被 `subprocess` 呼叫、能塞進 launchd 無人值守，且 `fs.writeFileSync` 直接落檔（不需要 `ovid_pdf_receiver.py` 那種 local receiver）。

核心原語 `fetch_pdf_via_ego(nav_url, *, link_js, pdf_url_js, wait_for_url)`：navigate → （選配）在頁面內求值 `link_js` 拿下一跳 URL 並導過去 → 在最終頁 `fetch(pdf_url_js)` → base64 過 CDP → Node 落檔。**PDF 的簽章 URL 幾乎都綁 browser session**（Elsevier `X-Amz-Expires=300`、Silverchair token），從 Python 抓會 403，所以 bytes 一定要從那個分頁取。

| 出版社 | 函式 | 機制 | 需要人工？ |
|---|---|---|---|
| Ovid（MSSE） | `_try_ego_ovid` | `/fulltext/` 取席 → `/pdf/` | 否（cookie 有效時） |
| Elsevier（JACC/Lancet） | `_try_ego_sciencedirect` | PII → 文章頁抓 `pdfft` → 導過去解 challenge | **是，撞 Turnstile 時** |
| Silverchair（JAMA/OUP）、Springer、BMJ、NEJM | `_try_ego_citation_pdf` | `citation_pdf_url`（NEJM 用 `/doi/pdf/` anchor）→ 導過去 | 否 |
| AHA / Atypon（Circulation） | `_try_ego_aha` | 文章頁讀 `/doi/pdf/` anchor → **同頁 fetch，不導過去** | 否 |

- **一律是新增 tier，不取代既有路徑**：ego 回 `None` 就落回原本的 Playwright / nodriver cascade，行為不變。`JOURNAL_FETCHER_EGO=0` 或 CLI 不存在也一樣。
- **Elsevier 無法無人值守**：Cloudflare Turnstile 過關後約 **1.5–2 小時**就復發，agent 的 CDP 點擊無效、必須人點。但既有 nodriver 路徑同樣要人（`_nodriver_wait_for_cloudflare` 會提示點擊），而且 `uc.start()` 每次開拋棄式 profile、每批都重撞；ego 的 clearance 留在真實 profile，窗口內跨文章跨 run 都有效。定位是「機會主義 tier」。
- **其餘出版社不需 captcha**：走機構 IP 授權，ego 的真實 profile IP 對就過 → 這些**可以無人值守**。
- 每篇約 13–18 秒。`cliLog` 寫的是 **stderr** 不是 stdout（接 subprocess 時要讀兩個串流）。
- 觀察：Heart / BJSM 測試時在 DOI redirect（純 HTTP）就成功，沒用到 ego 也沒用到 ProQuest；ProQuest 路徑可能已是歷史包袱，但單次觀察不足以下結論。

- **MSSE 已從 LWW 改到 Ovid（~2026-07），走 ego lite 自動下載**：DOI 現在 redirect 到 `www.ovid.com/jnls/acsm-msse/...`，PDF 需要 **httpOnly entitlement cookie**；headless curl_cffi 抓不到（直打 `/pdf/` 會 bounce 回 `/fulltext/` 的 HTML），cookie-bridge 也不可行。**現行做法：`modules/ego_browser.py`**——`_try_ego_ovid` 用 `requests` 跟 doi.org redirect 拿到帶 slug 的 `/fulltext/` URL，再交給 `fetch_pdf_via_ego` 在 ego lite 內 navigate（**這步才會讓 session entitled**）→ 同源 `fetch(location.href.replace('/fulltext/','/pdf/'))` → Node `fs` 直接落檔。`download_pdf` 與 `dlbydoi.download_one` 的 `is_msse` 分支都走這條，`_try_lww_direct` 降為 legacy host 備援。
  - **UI 上不需處於登入態**：頁面 nav 顯示 Login、`signedIn: false` 照樣拿得到 PDF，關鍵是 profile 裡的 httpOnly cookie。**cookie 壽命未測**，所以 `deferred` 重試機制要保留。
  - **Ovid 3 concurrent seats**，每開一次 fulltext 佔一席：`_OVID_MIN_INTERVAL`（8s）節流，且 `fetch_pdf_via_ego` 在 `finally` 一定 `completeTaskSpace({keep:false})` 釋放席位。
  - `JOURNAL_FETCHER_EGO=0` 或 CLI 不存在 → 回 `None` 優雅降級；`download_failures.log` 會分「ego 不可用」與「ego 有跑但 Ovid 沒給」兩種訊息。
  - ego lite **沒有自啟機制**（不在登入項目，`com.citrolabs.EgoUpdater.wake` 只是更新檢查），重開機後是關著的。CLI 二進位含 `launch_application.mm` / `LSOpen`，且 launchd job 在 Aqua session，冷啟動應可自動拉起——但**未實測**。
  - 舊的 Claude-in-Chrome + `scripts/ovid_pdf_receiver.py`（127.0.0.1:8799）已不再需要，檔案保留當退路。細節見 memory `project_msse_ovid_download`。
- **on-demand 請求評讀的 MSSE 失敗改為可重試**：`process_appraisal_requests` 把 Ovid-gated 期刊（`JOURNAL_FETCHER_OVID_GATED_JOURNALS`，預設 `MSSE`）的 `pdf_failed` 記成 `deferred`（reason `ovid_auth_required`，每 24h 重試，上限 `OVID_AUTH_RETRY_MAX`=14）而非永久 `failed`，讓文章正式出版 / 補抓後能自動接上。

### Phase 4 — 文獻評讀（互動模式由使用者另行處理；週報模式見下）

## 週報模式（`weekly/`）

### 流程（`weekly/run_weekly.py`）

1. 每本期刊抓日期窗內所有符合條件的文章，不設內容篇數上限；單刊超過 `JOURNAL_FETCHER_WEEKLY_JOURNAL_SAFETY_LIMIT`（預設 100）時視為查詢異常並明確失敗，不靜默截斷。`--count N` 僅供 debug／手動限量。
2. 對每篇 abstract 用 claude Opus（撞限等視窗續跑；`--allow-codex` 才 fallback codex GPT 5.6 sol）產生**四句**中文摘要：背景、方法、結果、結論。
3. （可選）`select_articles.select_top_articles` 自選 N 篇，下載 PDF，跑完整評讀。
4. 渲染 `docs/<YYYY>-W<week>.html`，三區由上而下：
   - **本週精選評讀**：系統自選並完成評讀
   - **已評讀**：使用者透過週報「請求評讀」按鈕、由 `process_appraisal_requests` 完成（`selection_tags` 含 `manual_request`）
   - **本週文章摘要**：其餘文章；render 用 `selected_pmids` 去重
5. 更新 `docs/index.html`（最新在頂端）。
6. `git add docs/ && commit && push` → GitHub 留存版本，再部署 Cloudflare Worker + Static Assets。
7. POST Discord webhook（embed 卡片 + 前 3 篇精華 + Cloudflare 正式週報連結）。

`appraisal_card` Jinja macro 重用三區卡片 markup；「已評讀」用 `.appraised-card` 綠色左邊框、不放 👍/👎。

### 評讀流程（`weekly/appraise_selected.py`）

完整管線：

```
PDF
  ↓ pymupdf4llm（主）/ markitdown（fallback）
  ↓ _strip_references（regex 砍掉 References 段，~30% 體積）
markdown
  ↓ classify_article.classify()
route ∈ {rct, observational, preclinical, sr, nma, cpg, consensus, narrative, diagnostic, default}
  ↓ _load_skill_for_route：SKILL.md + 對應 fragment
  ↓ _build_references_section(route)：列出該 route 對應的 JAMA Users' Guides 絕對路徑（cached）
  ↓ APPRAISAL_SYSTEM_PROMPT + APPRAISAL_USER_PROMPT
  ↓ claude -p Opus 5.5（--append-system-prompt-file + WebSearch + Read on references）
  ↓   fallback：codex GPT 6.3 astra（CODEX_REFERENCE_INSTRUCTIONS 前置）
appraisal.md → render.publish_appraisals → docs/<pmid>.html → git push → Discord
```

關鍵機制：

- **Heuristic-first classify**：`classify_article._classify_by_heuristic` 看 title + journal + `pub_type`，命中（W22 實測 ~53%）就直接回，省掉 LLM 呼叫。命中失敗才打 Haiku；Haiku 不可用（claude exhausted / limit / 暫時錯誤）時 fallback 到 **codex GPT 5.6 sol**（`_classify_with_codex`，與摘要同 backend 邏輯）；codex 也失敗才退 `default` 路由（載完整 SKILL）。`source ∈ {heuristic, haiku, codex, fallback}`。
- **Prompt cache**：SKILL + fragment + style guide + references catalog 全進 `--append-system-prompt-file`，claude 自動 1h ephemeral cache。同 route 第二篇以後 ~10% 價（cache_read）。
- **WebSearch**：appraisal 路徑預設開（`--tools "WebSearch,WebFetch" --allowedTools "..."`），讓模型實際執行 SECTION-0 的「外部搜尋」需求（作者、期刊 IF、editorial）。`JOURNAL_FETCHER_APPRAISAL_WEB_SEARCH=0` 可關。
- **外部專業意見全文擷取**：進模型前先跑 deterministic preflight（`weekly/editorial_lookup.py`）：PubMed linked comment / title query，加上 NEJM article page 的 `dc.Relation` metadata（PubMed 不一定掛 linked comment）。找到同期 editorial / comment DOI 後，程式先呼叫 `weekly/fetch_editorial.py <DOI>`（`dlbydoi.download_one` 機構內網下載 → 轉 markdown），再把 DOI、書目資料、全文 markdown 注入同一份 user prompt。Claude / Codex 都吃同一份 preflight 結果；模型不應再自行宣稱「未找到 editorial」。
  - **Bash 閘門**：headless 的 `--allowedTools "Bash(prefix:*)"` **無法**只限單一指令（實測非白名單指令照跑）；真正生效的是 `--tools` 可見性（全有全無）。故改用 `modules/bash_gate_hook.py` PreToolUse hook（claude_exec 動態產生臨時 `--settings`）：只放行 `fetch_editorial.py` 開頭的指令，其餘 deny → 模型拿到的是「只能跑這支」的 Bash，不是任意 shell。
  - codex path 也可接：評讀 fallback 若啟用 editorial helper，`codex exec` 從 `read-only` 改用 `workspace-write`，並把 `TMPDIR` 指到該次暫存目錄，讓 `dlbydoi.py` 可寫暫存 PDF / markdown；若期刊瀏覽器 session 需要更大權限，可用 `JOURNAL_FETCHER_CODEX_APPRAISAL_SANDBOX=danger-full-access` 覆寫。
  - 工具指令與 preflight 結果注入 **user prompt**（非 cached system prompt），避免破壞 prompt cache key。
  - `JOURNAL_FETCHER_APPRAISAL_EDITORIAL=0` 可關（離開機構內網時）。每次呼叫記到 `output/logs/editorial_fetch.log`（CALL/OK/FAIL）。
  - 已知限制：Elsevier（JACC / Lancet / EuroIntervention）editorial 走 Cloudflare 互動驗證，無人值守會抓失敗 → 退回 `[無法取得全文]`；JAMA / NEJM / OUP / Heart(ProQuest) 等有 Playwright 路徑的可成功。
- **JAMA references（v3.6）**：
  - claude path：`--add-dir <references_dir>` + `Read` 工具，模型按需 Read 對應方法學的 JAMA Users' Guides
  - codex path：一般用 `codex exec --sandbox read-only` 讀檔；若同次啟用 editorial/comment 全文擷取則改用 `workspace-write`，prompt 開頭注入 `CODEX_REFERENCE_INSTRUCTIONS` 明確告知可用 `cat` / `rg`
  - **Local-only**：`references/jamaevidence/` 跟 `references/index.md` 在 `.gitignore`，本機沒這目錄時 helper 自動 return ""（graceful degradation）
- **Supplement（2026-10-24 起）**：`weekly/supplements.py`，classify 後執行，失敗只 warn、不擋評讀。
  - 抓取：`ego_browser.fetch_supplements_via_ego` 開一次文章頁、收集 supplement 連結、頁內逐檔 fetch；遇 Cloudflare challenge（NEJM `suppl_file`）改導覽到檔案再抓，CDN 擋 CORS 的改從 Python 抓。存到 `output/supplements/<pmid>/`，全部檔案都抓到才寫 `manifest.json` 快取；每篇一行記到 `output/logs/supplements.jsonl`。
  - 分類（`downloader.classify_supplement`，PDF 看首頁、docx 看正文開頭，封面優先、URL 次之）→ 處理方式：
    - `appendix`（PDF 或 docx）→ PDF 用 pymupdf4llm、docx 用 mammoth + markdownify 轉 markdown，**直接放進 user prompt**，上限 `JOURNAL_FETCHER_SUPPLEMENT_INLINE_CHARS`（預設 400k），且正文 + appendix 不超過 backstop；超過就改按需讀取，不截斷。cpg / consensus 的 appendix 一律按需讀取（多是幾百頁 evidence table）。
    - `protocol`（含 SAP）/ `unknown` → 寫成帶 `=== page N ===` 標記的 `.txt`，**按需讀取**（claude `--add-dir` + Grep 定位 + Read；codex 用 rg / sed），prompt 要求查核 outcome switching、樣本數假設、事前指定分析。
    - `xlsx`（不論分類）→ openpyxl 轉成 tab 分隔、帶 `=== sheet 名稱 ===` 標記的 `.txt`，按需讀取（多是逐變異 / 逐病人大表）。
    - `disclosure` / `data_sharing` / `collaborators` / `checklist`（STROBE、CONSORT 等 reporting checklist）→ 丟棄。
  - 圖頁：`figure_extract.extract_supplement_pages`，**獨立額度** `JOURNAL_FETCHER_SUPPLEMENT_MAX_IMAGES`（預設 12），只取有 `eFigure` / `Figure S` caption 的圖頁，再補沒轉成 markdown 表格的 `eTable` 頁；同頁超過 3 個 label 視為目錄頁跳過。正文的圖頁規則不適用（supplement 表格格線會被誤判成圖）。docx appendix 則依文件順序取內嵌的 PNG / JPEG（同一額度），markdown 內以檔名標出位置，超額的標「未附」。
  - **文字層壞掉的 PDF 走 OCR**（`modules/pdf_text.py`，2026-11-03）：subset 字型缺 ToUnicode 時 fitz 抽出的是字形編號亂碼（2026-W45 LEAP-Block 的 protocol / SAP，310k 字元亂碼被當 appendix 塞進 prompt）。以英文虛詞比例 < 2%（或掃描檔每頁 < 50 字元）判定，改用 tesseract（`brew install tesseract`）OCR，分類與 prompt 文字都用 OCR 結果，快取為 `<檔名>.ocr.json`；prompt 標「OCR 轉檔」。tesseract 不在時不送內容、標「無法讀取」。正文 `pymupdf4llm` 明確設 `use_ocr=False`，維持原行為。
  - 開關：`JOURNAL_FETCHER_APPRAISAL_SUPPLEMENT=0` 不送模型；`JOURNAL_FETCHER_SUPPLEMENT_LOG=0` 且前者也關才完全不抓。單獨測試：`python3 -m weekly.supplements --doi <DOI> [--pdf 正文.pdf] [--force]`。
  - 已實測：NEJM（Atypon）、JAMA（Silverchair）、Circulation（AHA，封面「Supplemental Appendix」、docx / xlsx、STROBE checklist）。Elsevier 撞 Turnstile 時記成 `no_links`（2026-W44 JACC 實際如此）。
- **圖頁讀取稽核**：claude 路徑的圖頁是「給目錄、請模型 Read」，模型可能跳過（2026-W45 六張只讀兩張）。prompt 要求逐張讀完，並由 `modules/read_audit_hook.py`（PostToolUse hook，經 `run_claude_prompt(read_log=...)` 掛上）記錄實際 Read 的檔案；評讀後寫入 `article["appraisal_figure_reads"]`（`provided` / `unread`），有漏讀會印 `[warn]`。codex 用 `-i` 直接附圖，不需稽核。
- **Article size backstop**：`ARTICLE_CHAR_BACKSTOP=1,500,000`（可用 `JOURNAL_FETCHER_APPRAISAL_CHAR_BACKSTOP` 覆寫）。一般論文（4–9 萬字元）與完整 ACC/AHA 指引（~1.05M 字元）都完整送進去。超過 → `ArticleTooLargeError` → `appraisal_status = "too_large"`，不產出。
- **Route cache**：`appraise_pdf` 把 classify 結果寫進 `article["appraisal_route"]`，後續 manual re-run 跳過 LLM。

### Discord 推播

- 用 webhook（不是 bot），單向推播。
- URL 存在 `.env` 的 `DISCORD_WEBHOOK_URL`。
- Embed：標題、各期刊文章數、前 3 篇亮點、完整週報連結。
- 週報生成（Sun 03:00）與 Discord 推播（Mon 08:00）拆開排程，讓 Cloudflare 部署完成；中間的時間差也吸收評讀撞限後的 5h 續跑。

### 回饋迴路（feedback loop）

- 週報 HTML 按鈕 → POST 到 Access 保護的 Cloudflare Worker `/api` → 寫進 D1。
- `run_weekly` 每次寫 `output/weekly/<week>/articles.json`（PMID 白名單）。
- `weekly/sync_feedback.py`：選文前從 D1 relay 取回資料，併進 `data/interest_feedback.jsonl`；用 articles.json + selected_articles.json 過濾垃圾資料；同一 `(week, pmid)` 以最新 `ts` 為準。
- `weekly/select_articles.py` 的選文 prompt 會讀 `interest_feedback.jsonl` 調整權重。
- 設定：`.env` 的 `FEEDBACK_ENDPOINT_URL`、`FEEDBACK_SYNC_TOKEN`。
- 舊版 Apps Script：`scripts/feedback_relay.gs`（僅保留遷移參考）。
- 關閉同步：`python -m weekly.run_weekly --no-sync-feedback`。

### On-demand「請求評讀」（`weekly/process_appraisal_requests.py`）

- launchd 每 15 分鐘跑一次。
- 從 Cloudflare Worker + D1 拉「請求評讀」清單。
- 對每筆：下載 PDF → `appraise_selected.appraise_pdf` → render 該篇 HTML → 更新該週的 weekly.html「已評讀」區 → Discord 推播。
- State：`data/appraisal_requests_processed.jsonl`。

### 文章討論（`weekly/chat_worker.py` + `weekly/article_chat.py`，2026-12-31）

兩種頁面右側有對話框，跟 LLM 討論那一篇文章（主要 Gemini，備援本機 claude）：

- **評讀頁**（`docs/appraisals/<週>/*.html`）：左評讀、右對話。
- **閱讀頁**（`docs/read.html?week=…&pmid=…&doi=…`）：左原文 PDF、右對話。週報卡片的「讀原文＋討論」連過去；`modules/pubmed.py::is_review_or_guideline` 決定哪些文章有（review / systematic review / guideline / consensus；**排除 meta-analysis**，PubMed 標為 guideline 者除外）。

```
瀏覽器（docs/assets/chat.js、read.js）
  ↓ POST /api action=chat_stream（Cloudflare Access + 同源檢查）
Cloudflare Worker（cloudflare/relay/src/index.js + gemini.js）
  ├ R2 已有 context/<id>.json → 直打 Gemini API SSE 串流（Mac 休眠照聊）→ 寫回 D1
  ├ Gemini 失敗（撞花費上限、逾時、被擋）→ 問題轉回 D1 佇列，由本機 claude 回答
  └ R2 尚無 context → 退回 D1 佇列（mode: "queued"），由本機 weekly.chat_worker 處理並上傳 context
D1：chat_messages（問題與回答）、article_files（原文狀態）；R2：原文 PDF 與 context/<id>.json
```

- 對話以文章為單位（`pmid:…`，沒有 PMID 才用 `doi:…`），同一篇出現在不同週共用一串。一篇一次只處理一個問題。
- **Worker 直連 Gemini SSE 串流（2026-12-31 起）**：文章全文、評讀報告與 supplement 打包成 JSON 存在私有 R2（`context/<id>.json`，由 `weekly/chat_context.py` 在評讀完成、`read.html` 下載完 PDF、或 `scripts/sync_chat_contexts.py` 回補時上傳）。Worker 端用 `GEMINI_API_KEY` secret 直打 `gemini-helium`（`thinkingLevel: medium`，開 Google Search Grounding），system instruction 跨輪不變以自動吃 Gemini 4 Implicit Context Cache，SSE 逐字送回瀏覽器並於完成時寫回 D1。串流期間在 D1 設 60 秒 `retry_after` lease、每 20 秒續約，避免本機 `chat_worker` 重複領取；串流中斷後最多 60 秒就會放給本機。
- **模型選擇（2026-12-31 實測 6 題，medium）**：第一個字 / 答完的中位數，Helium 9 / 14 秒、Neon 18 / 24 秒、`claude -p` 35 秒（不逐字）；一般文章每題約 $0.12（Helium）、$0.23（Neon），品質相當。**Helium 不要用 `low`**：會不查就說查過。換模型改 `wrangler.toml` 的 `GEMINI_CHAT_MODEL` 後重新部署。
- **Gemini key 有每月花費上限**，撞到時每題都回 429 並自動轉給本機 claude（回答下方標 `· Claude`）。上限在 AI Studio 調整。要測模型先估成本，介面與錯誤處理用假串流測（`cloudflare/relay/test/chat.test.js`）。
- **離開頁面**：Worker 不等讀者（`sendEvent` 不可 `await`，否則關掉分頁後整個回答會卡死丟失），但 Cloudflare 在斷線後只再給 30 秒，更久的由本機 claude 重答。
- **半截回答**：`finishReason` 不是 `STOP` 或連線中斷時，保留已產生的文字並標「這則回答沒有完成」。
- **回答的後處理**（`cloudflare/relay/src/answer.js`）：LaTeX 轉純文字；Google 轉址換成原始網址、去重複、拿掉失效的。
- **本機退回路徑**：R2 沒有 context、context 沒有全文且還沒試過下載、或 Gemini 失敗時，由本機 `weekly.chat_worker` 抓全文、上傳 context 到 R2 並用 `claude -p` 回答，下一題起切換為 Worker SSE 串流。下載失敗會在 context 記 `fulltext_tried_at`，之後改由 Gemini 依摘要與評讀回答。Mac 離線時頁面有「改問 Gemini」。
- **原文 PDF 與全文有版權，repo 是 public**：PDF、全文、context JSON、對話內容都不可寫進 `docs/`。只放私有 R2 bucket `journal-fetcher-fulltext`（PDF 經 `/api?view=fulltext` 讀取；`context/*.json` 僅 Worker 內部讀取，不對瀏覽器開放）；本機快取在 `output/chat/`（gitignored）。
- 抓不到原文時左側顯示摘要與期刊連結，可按「再試一次」；對話改以摘要回答。失敗後 6 小時內對話不會重抓，按「再試一次」會。
- 撞限 / 登入過期 → `deferred`，到時間自動補答，頁面會顯示原因；其他錯誤重試 3 次後標 `failed`，頁面有「重試」。
- **`JOURNAL_FETCHER_DISCUSSION=1` 才會在新頁面放對話框與連結**（`weekly/render.py::discussion_enabled`）。舊頁面用 `python3 scripts/add_discussion_to_pages.py`（預設只預覽，`--apply` 寫入；可重複執行）。
- worker 常駐在記憶體裡，**改了 `weekly/article_chat.py`、`weekly/chat_worker.py`、`modules/` 要重啟**：`launchctl kickstart -k gui/$(id -u)/com.pokai.article-chat`。

## 重要 Constraints

### API
- PubMed E-utilities URL 帶 `&email=` 避免被限速。
- 摘要 / 評讀 / 分類**主要走 `claude -p`**，用完自動 fallback `codex exec`。兩邊額度各算各的。

### PDF 下載
- 機構內網 IP 授權直接 GET。
- User-Agent 設正常瀏覽器字串避免被擋。
- timeout 30 秒，失敗重試 2 次。

### 錯誤處理
- 每個 phase 獨立 try/except，單篇失敗不影響其他篇。
- 所有錯誤記到 `output/errors.log`。
- 週報模式：單篇摘要失敗顯示 `[摘要生成失敗]` 並繼續。

### 輸出
- 互動模式：PDF → `output/pdfs/`。
- 週報模式：HTML → `docs/`（commit 進 repo），歷史保留。

## 執行方式

```bash
# 安裝依賴
pip install -r requirements.txt

# 互動模式
python3 fetch_journals.py
python3 fetch_journals.py --journals NEJM JAMA

# 週報模式
python3 -m weekly.run_weekly                         # 跑當週 + push + Discord
python3 -m weekly.run_weekly --dry-run               # 只生成 HTML，不 push、不推播（⚠️ 仍會覆寫本機當週 docs/<週>.html）
python3 -m weekly.run_weekly --no-push               # 跳過 git push
python3 -m weekly.run_weekly --no-discord            # 跳過 Discord
python3 -m weekly.run_weekly --no-summarize          # 用佔位符（debug HTML layout）
# 安全驗證 render（不碰真實當週檔）：用不存在的假 week label 寫到拋棄式檔案
python3 -m weekly.run_weekly --dry-run --no-summarize --count 2 --journals NEJM --week 2099-W01
rm -f docs/2099-W01.html && git checkout HEAD -- docs/index.html docs/_index.json  # 清掉驗證產物
python3 -m weekly.run_weekly --select-top 5          # 自選 5 篇做完整評讀
python3 -m weekly.run_weekly --no-sync-feedback      # 跳過 feedback 同步
python3 -m weekly.run_weekly --allow-codex           # 摘要 / classify / 選文撞限改走 codex（預設等視窗）
python3 -m weekly.run_weekly --journals NEJM Lancet --count 5 --days 14

# On-demand「請求評讀」worker
python3 -m weekly.process_appraisal_requests        # 預設一次最多 3 筆
python3 -m weekly.process_appraisal_requests --limit 0 --force   # 全跑、忽略 state

# 單篇手動評讀 CLI（重用 appraise_selected pipeline；一樣 render + push + Discord）
python3 -m weekly.request_appraisal --doi 10.1016/j.jacc.2026.01.020   # 抓 metadata→下載 PDF→評讀
python3 -m weekly.request_appraisal --pdf ~/Downloads/paper.pdf --doi 10.1016/...  # 指定本機 PDF，跳過下載
python3 -m weekly.request_appraisal --pdf ~/Downloads/paper.pdf --title "..."      # 純 PDF 無 DOI
python3 -m weekly.request_appraisal --doi <DOI> --no-push --no-discord --force     # debug / 重跑
python3 -m weekly.request_appraisal --doi <DOI> --backend codex                    # 指定用 codex（跳過 claude）
# --backend 預設 claude（claude-only Opus，撞限 exit 10、不 silent fallback codex）；--claude-only 為舊別名

# 文章討論
python3 -m weekly.article_chat --week 2026-W53 --pmid 42129520 "主要限制是什麼？"   # 直接在 terminal 問一題
python3 -m weekly.chat_worker --once                 # 處理完目前排隊的問題就結束
python3 scripts/sync_chat_contexts.py --dry-run      # 預覽要同步到私有 R2 的文章 context（移除 --dry-run 上傳）
python3 scripts/add_discussion_to_pages.py           # 預覽要補對話框的舊頁面（--apply 寫入）

# 分類 heuristic regression（不打 LLM）
python3 -m weekly.classify_article
```

## launchd 排程（現況）

```
Sun 03:00   python3 -m weekly.run_weekly --no-discord --select-top 7
Mon 08:00   python3 -m weekly.notify_latest                   # Discord 推播
每 15 分鐘   python3 -m weekly.process_appraisal_requests
常駐         python3 -m weekly.chat_worker                     # 文章討論，KeepAlive
```

- 週報主程式**週日 03:00** 起跑（`~/Library/LaunchAgents/com.pokai.weekly-journal.plist`），自選 7 篇評讀；評讀常撞 1–2 次 5h 限（2026-W50 撞 2 次、約週日 18:30 跑完），到 Mon 08:00 推播前仍有緩衝。
- launchd 不會主動喚醒 Mac；**週日凌晨到週一**都要保持機器醒著（或合蓋接電源 Power Nap）。
- log：`output/logs/weekly.{out,err}.log` 等。

### 評讀的用量上限策略（claude-only Opus + 5h 續跑）

- **週報全程 claude-only**：`run_weekly` 開頭設 `JOURNAL_FETCHER_CLAUDE_ONLY=1`，摘要、選文、評讀都用 Opus 5.5，**不 fallback codex**。三個階段共用 `run_with_claude_resume`（`summarize_with_resume` / `select_with_resume` / `appraise_with_resume`）；摘要續跑時跳過已有摘要的文章（`summarize_weekly.has_summary`），暫時性錯誤重試一次後記 `[摘要生成失敗]`；classify 撞限會 raise，由評讀那層等待。放棄（超過重試輪數）時：摘要剩下的標 `[摘要生成失敗]`、選文回空清單（本週不評讀）。
- 撞 `ClaudeLimitError` 時同 process `time.sleep` 一個滾動視窗（預設 5h，`JOURNAL_FETCHER_APPRAISAL_RETRY_WAIT` 覆寫）後 reset exhausted flag、續跑沒評完的篇目（`appraise_pdf` 用 report 檔案存在判斷跳過已完成的，不重複燒 Opus）。最多 `JOURNAL_FETCHER_APPRAISAL_RETRY_MAX_CYCLES`（預設 5）輪，之後放棄剩餘篇目。
- 想退回舊的 codex fallback 行為：`run_weekly --allow-codex`（摘要 / classify / 選文）、`--appraise-allow-codex`（評讀），可分開或一起用。
- **on-demand「請求評讀」也 claude-only Opus**：`process_appraisal_requests` 開頭設同一 env。15 分鐘 worker 不能 in-process 睡 5h，所以撞限時寫 `status=deferred` + `retry_after`（now+5h）到 state，視窗未到就跳過、到了由後續 run 自動重試（`_state_blocks`）。

## 通知小工具

```bash
osascript -e 'display notification "完成：[任務名稱]" with title "Journal Fetcher"'
```

## 已知的設計決策與其理由

1. **不用 `--bare` 模式**：`--bare` 需要 `ANTHROPIC_API_KEY`（raw API 計費），違反「吃 Claude 訂閱 / Agent SDK 額度」的目的。接受 Claude Code base system prompt 的少量 token overhead。
2. **subprocess `cwd` 設為 `tmpdir`**：避免 `claude -p` 自動載入專案 CLAUDE.md / skills，造成不必要的 token 開銷。
2a. **`--strict-mcp-config` + `--disable-slash-commands`（2026-12-15）**：不加的話 `claude -p` 會載入使用者整套 MCP / plugin，skills 清單、MCP 說明、deferred tool 清單落在 user message、隨 MCP 連線時序變動 → 每次重寫快取（Opus 摘要實測每篇重寫 ~25–28k tokens，~$0.18 API 等價；加上後 ~$0.05–0.06）。**不要加 `--tools ""`**（或只給 `Read`）：Opus 5.5 約一半呼叫會跳過 extended thinking、把草稿寫進 result（「Summary ≤130 chars」「~45.」），破壞兩行摘要格式。
3. **Prompt caching（v3.6 新接）**：用 `--append-system-prompt-file`，1h ephemeral cache。同 route 第二篇以後 cache_read（~10% 價）。`--exclude-dynamic-system-prompt-sections` 用來把 per-machine 段（cwd / git status）移到 user message，讓 cache key 跨次穩定。
4. **`process_appraisal_requests` 與 `run_weekly` 共用 `appraise_selected`**：兩條路徑共用 PDF markdown backstop 與 references 機制。Claude / Codex 額度由 dispatcher 自動分配，不再手動分流。
5. **訂閱優先於 batch**：使用者有現存 Claude / ChatGPT 訂閱，Batch API 是獨立 raw-API 計費，不採用。
6. **Heuristic-first classify**：用 PubMed 的 `pub_type`（Meta-Analysis、Practice Guideline、RCT、Editorial、Observational ...）+ title 規則，命中就跳過 LLM 呼叫。命中失敗 → Haiku；Haiku 不可用 → **codex GPT 5.6 sol fallback**（`_classify_with_codex`）；codex 也失敗才走 `default`。（先前曾移除 codex 這層、直接 default，後因無類型標籤的觀察性研究被誤判 default 而重新加回。）
7. **JAMA references 為 local-only**：`.gitignore` 排除 `references/*`（只破例追蹤 `output_quality_style_guide.md`）。Helper 自動偵測目錄是否存在；不存在就降級。原因：避免把 JAMA 版權內容放進 public repo。

## 接手後可能會被問到的事

- **launchd 跑完發現 claude path 全部失敗**：先看 `output/logs/weekly.err.log`，確認是否 `USER` / `LOGNAME` 缺失導致的 `Not logged in`。若是，檢查 `claude_env()` 是否還在補。
- **要不要把 `--select-top` 降回 3**：成本估算每月 ~$25–30（8 篇 Opus + 130 篇 Haiku）；若想塞進 Pro $20 Agent SDK 額度，降到 3 篇是其中一個槓桿。或反過來提到 8 篇但接受月超額。
- **參考文獻剝除已實作**：`_strip_references` 用 regex 砍 `^#{1,3} References?$` 之後到結尾。指引 / SR 跨期刊測過 OK；偶爾 PDF→md 把 References 轉成粗體無 heading 會漏砍 — 必要時再加 fallback regex。
- **`claude -p` 的額度**（2026-12-31 查證）：原訂 6/15 改用 Agent SDK 月額度的方案沒有上線，`claude -p` 仍從訂閱用量扣。另有一筆獨立的每月 API credits（Max $100、Ultra $200，Pro 沒有），要用 Console 的 API key 才能花，本專案沒有使用。來源：[Agent SDK 說明](https://support.claude.com/en/articles/15036540-use-the-claude-agent-sdk-with-your-claude-plan)、[API credits 說明](https://support.claude.com/en/articles/17154008-monthly-api-credits-for-max-ultra-and-team-plans)。

## 開發習慣

- Python 3.10+，型別註記齊全，避免 flag parameter。
- 修改後 `python3 -m py_compile <file>` 起手；週報相關改動跑空殼驗證 render 時**務必帶假 week label**避免覆寫當週真檔：`python3 -m weekly.run_weekly --dry-run --no-summarize --count 2 --journals NEJM --week 2099-W01`，驗完 `rm -f docs/2099-W01.html && git checkout HEAD -- docs/index.html docs/_index.json`。
  - ⚠️ `--dry-run` 只跳過 git push / Discord，**仍會寫本機 `docs/<當週>.html`**。若不帶 `--week`，當天所屬 ISO 週的完整頁面（含所有評讀）會被 2 篇佔位符版本覆蓋。真檔在 git HEAD，誤覆寫時 `git checkout HEAD -- docs/<週>.html docs/index.html docs/_index.json` 還原。
- 分類改動跑 `python3 -m weekly.classify_article` 確認 regression 通過。
- Git commit 前確認沒留 debug code。Commit 訊息接 Co-Authored-By 自己（claude）/ codex 自己的格式。
- **不開 `ANTHROPIC_API_KEY`、不開 `OPENAI_API_KEY`** —— 雙後端都靠 CLI 訂閱登入。
- 本機在機構內網，PDF 下載直接 GET DOI，不需要 VPN / cookie。
