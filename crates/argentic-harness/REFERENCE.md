# Argentic harness reference

[Quick start](README.md) · [Settings](#settings) · [Providers](#providers) ·
[Direct tools](#direct-tools) · [Shell sandbox](#shell-sandbox) ·
[Native host integration](#mapping-to-agentexecutor030)

The [engine module](../argentic-core/assets/harnesses/argentic/module.json)
declares the AgSDL host adapter. The [crate module](module.json) declares
the standalone harness schema.

## Settings

Pass these values to `Settings::resolve(host, user, project)`. The native
runtime takes its host settings from the top-level `settings` object.
An agent can supply `harnessSettings` for the settings declared by the
engine module. Missing values inherit the previous layer.

| Setting | Default | Scope |
| --- | ---: | --- |
| `budgetProfile` | `local` | Default work ceilings. `hosted` sets 32 turns, 4,096 output tokens, 4,000,000 total tokens and 48 provider attempts. |
| `maxTurns` | 96 | Provider turns in one work |
| `maxOutputTokens` | 16,384 | Output per response, also subject to model, context and remaining token budgets |
| `maxTotalTokens` | 8,000,000 | Tokens per work, including summaries, reviews and delegation |
| `maxProviderRequests` | 128 | HTTP attempts per work, including retries, summaries, reviews and delegation |
| `cancelGraceMs` | 250 ms | Time to join callbacks and tool workers after Stop. May be zero. |
| `maxParallelReads` | 4 | Concurrent read tools when no reviewer is attached |
| `maxTurnMs` | 600,000 ms | Connection, retries and response reads for one turn |
| `maxTurnBytes` | 16 MiB | Response bytes per turn, including error bodies and SSE comments |
| `recoverTextualToolCalls` | `false` | Host or user opt-in to schema-validated recovery of textual calls. |
| `forceSubmissionOnCorrection` | `true` | Request the result tool after a missing required submission |
| `compaction.enabled` | `true` | Allow proactive compaction and context recovery |
| `compaction.threshold` | 0.8 | Proactive threshold as a fraction of the configured window. Strictly between zero and one. |
| `compaction.keepRecentTurns` | 4 | Recent assistant turns kept verbatim |
| `shellGit` | `true` | Filtered Git view on Linux |
| `shellStageEntries` | 50,000 | Entries per staged root or scratch tree |
| `shellStageMiB` | 512 MiB | Staged and publishable data per root |
| `shellStageFileMiB` | 32 MiB | Individual source and publishable files |
| `shellScratchMiB` | 2 GiB | Reusable scratch and generated exclusions per root, independently |
| `shellFileMiB` | 512 MiB | Process file-size limit, including build outputs |
| `shellTmpMiB` | 64 MiB | Each private Linux tmpfs at `/tmp` and `/dev/shm`, or the sampled temporary directory on macOS |
| `shellWorkMemoryMiB` | 2,048 MiB | Linux cgroup memory ceiling shared by the work's process trees. Swap is disabled when the kernel supports swap accounting. |
| `shellWorkPids` | 512 | Linux cgroup ceiling for processes and threads in one work |
| `shellWorkCpuPercent` | 200 | Linux cgroup CPU ceiling per work. 100 means one logical CPU. |
| `shellWorkStageMiB` | 16,384 MiB | Aggregate staging reservation ceiling per work |
| `shellCgroupRoot` | unset | Host-only path to a delegated Linux cgroup v2 parent |
| `shellStagingVolumes` | unset | Host-only directory containing dedicated staging mounts |
| `shellRequireCgroup` | false | Require Linux cgroup controllers and a dedicated staging mount before local execution |
| `shellExcludes` | [built-in patterns](#staging-and-publication) | Additional additive staging exclusions |
| `shellToolchainMounts` | `[]` | Host-only Linux toolchain files or directories to mount read-only |
| `shellToolchainPath` | `[]` | Host-only Linux directories to prepend to the sandbox `PATH` |

The host or user can select the budget profile. Explicit limits take
precedence. The project layer can lower inherited numeric limits. In the crate API,
the user layer can override non-shell numeric limits, and can only lower
numeric shell limits. A lower layer cannot re-enable `shellGit` once an
upper layer turns it off. `Settings::get` reports the effective ceiling
and its source. It represents the Git switch as 1 or 0. Compaction fields
and `forceSubmissionOnCorrection` take the last configured value.
`shellExcludes` accumulates patterns. The numeric staging limits and
`shellExcludes` belong to host configuration in the native adapter.

The native host file also accepts these top-level fields.

| Setting | Default | Purpose |
| --- | --- | --- |
| `providers` | Required | One or more named [provider configurations](#providers) |
| `settings` | `{}` | Host settings above |
| `defaultModel` | Unset | Model for agents that omit `model.name` |
| `systemPrompt` | Built-in coding method | Replace the coding method |
| `appendSystemPrompt` | Unset | Add to the coding method |
| `reviewerModel` | Active agent model | Optional provider/model override for eligible approvals |
| `personReviewAvailable` | `true` | Whether the host can present person reviews |
| `shellStagingDirectory` | System temporary directory | Existing absolute staging path outside all admitted roots |
| `shellNetwork` | `"blanket"` | Select the proxy's blanket or intercept mode |
| `deferMcpTools` | Auto | Use `mcp_search` if direct MCP definitions, initial built-in tool schemas, and the system prompt together exceed a quarter of the configured context window. This initial estimate excludes the on-demand `shell_output` schema. It uses three bytes per token and a 32,768-token window when unset. `true` forces search and `false` forces direct exposure. |
| `maxRunProviderRequests` | 512 | HTTP request cap shared by all Argentic activations in one run |

## Providers

Use the model name reported by the endpoint. A configured name such as
`local/vendor/model#fast` selects the `local` provider, the wire model
`vendor/model` and the variant `fast`. Use the full name in the AgSDL
document. Provider preflight checks the configured catalogue. The first
network request occurs when the work starts.

| Provider field | Default | Purpose |
| --- | --- | --- |
| `protocol` | Required | `chat-completions`, `anthropic-messages` or `openai-responses` |
| `baseUrl` | Required | HTTP(S) base URL. Chat Completions appends `/chat/completions`. |
| `models` | Required | Nonempty list of unique model IDs with optional `#variant` |
| `apiKeyEnv` | Unset | Host environment variable with the provider credential. Remote providers require HTTPS. Local HTTP credentials are sent directly to `localhost` or a literal loopback IP. |
| `reasoningCatalog` | Provider ID for Chat Completions, `anthropic` for Messages, `openai` for Responses | Select model and effort capabilities |
| `contextWindowTokens` | Unknown | Default context size for this provider |
| `modelContextWindowTokens` | `{}` | Override the context size for exact entries in `models` |
| `streamIdleTimeoutMs` | 300,000 ms | Maximum time waiting for headers or the next response fragment |
| `promptCaching` | On for Messages | Enable ephemeral Anthropic prompt caching |
| `promptCacheKey` | Unset | OpenAI Responses cache key |
| `reasoningReplay` | `"off"` | Chat Completions reasoning field in assistant history |
| `modelReasoningReplay` | `{}` | Override replay for exact entries in `models` |
| `stripInlineThink` | `false` | Opt into lossy stripping of inline thinking |
| `modelStripInlineThink` | `{}` | Override inline thinking stripping for exact entries in `models` |

For Claude Messages and OpenAI Responses, a single host can configure both
protocols.

```json
{
  "providers": {
    "claude": {
      "protocol": "anthropic-messages",
      "baseUrl": "https://api.anthropic.com",
      "apiKeyEnv": "ANTHROPIC_API_KEY",
      "models": ["claude-sonnet-4-6#work"]
    },
    "openai": {
      "protocol": "openai-responses",
      "baseUrl": "https://api.openai.com/v1",
      "apiKeyEnv": "OPENAI_API_KEY",
      "models": ["gpt-5.4"]
    }
  },
  "defaultModel": "claude/claude-sonnet-4-6#work"
}
```

- `anthropic-messages` appends `/v1/messages` and uses the key as `x-api-key`.
  Ephemeral prompt caching is on by default. The harness places up to three
  breakpoints at the end of the tools and system prefix and on the two most
  recent user-side messages, including tool results. Set `promptCaching: false`
  for servers that lack support. Prompt usage includes uncached input, cache
  reads and cache creation. The harness takes the output count from the
  `message_delta` that carries the stop reason. Earlier counts are provisional.
  If the final count is missing, the usual missing-usage rules apply, including
  rejection of a completed submission with an explicit `maxTotalTokens` limit.
  [Anthropic prompt caching](https://platform.claude.com/docs/en/build-with-claude/prompt-caching)
- `openai-responses` appends `/responses` and uses the key as a bearer token.
  Requests use `store: false` and ask for encrypted reasoning. The harness
  sends conversation history, encrypted reasoning and completed output items
  on each request. Set `promptCacheKey` to a stable, non-sensitive identifier of
  up to 64 bytes when requests share a prefix and the endpoint supports the key.
  This works with stateless replay. Cached tokens, if reported, are included
  in the input total. Responses requires `maxOutputTokens` and
  `maxTotalTokens` of at least 16. The work stops at the token limit if
  fewer than 16 tokens remain before another request.
  [OpenAI prompt caching](https://developers.openai.com/api/docs/guides/prompt-caching)

Messages requires the `anthropic` reasoning catalogue, even when the provider
uses an alias. For listed Claude models, `low`, `medium` and `high` request
1,024, 2,048 and 8,192 thinking tokens respectively. The harness caps this
budget below the turn's output limit and omits the thinking configuration if
fewer than 1,024 tokens fit. `none` explicitly disables thinking. Without an
effort selection, the provider uses its default. The harness keeps signed and
redacted thinking blocks in order for follow-up requests.
[Anthropic extended thinking](https://platform.claude.com/docs/en/build-with-claude/extended-thinking)

Responses defaults to the `openai` reasoning catalogue and sends the selected
effort as `reasoning.effort`. GPT-5.4 supports `none`.
[OpenAI GPT-5.4 model documentation](https://developers.openai.com/api/docs/models/gpt-5.4)

For Chat Completions, set `reasoningReplay` to `"reasoning_content"` or
`"reasoning"` to send back assistant reasoning in that field. Use the field
expected by the endpoint, for example `"reasoning_content"` for DeepSeek
thinking with tools. It defaults to `"off"`. `modelReasoningReplay` maps an exact
entry in `models`, including its variant suffix, to an override. A model can
override a provider-wide mode with `"off"`. [DeepSeek thinking mode](https://api-docs.deepseek.com/guides/thinking_mode/)

Chat Completions sends the output cap as `max_completion_tokens` by default.
Set `outputTokenField` to `"max_tokens"` for a compatible server that expects
the legacy field, or `"both"` for a server that accepts both. If the server
reports completion usage above the cap, Argentic fails the turn before
returning tool calls. Usage-free streams provide no exact token count to check.

Set `temperature` from 0 to 2, `topP` from 0 to 1, and `seed` to a signed
64-bit integer. Unset sampling options are omitted from the wire request.
`extraBody` is an object of server-specific top-level fields, such as
`{"chat_template_kwargs":{"enable_thinking":false}}`. Reserved request fields
and credential fields are rejected. Keep authentication in `apiKeyEnv`.
`modelChatOptions` maps exact entries in `models`, including variant suffixes,
to overrides for the four sampling and body options. A model inherits unset
sampling values. Its `extraBody` keys replace matching provider keys.

Set `streamIdleTimeoutMs` on any provider to change how long each request can
wait for response headers or between response body fragments. It defaults to
300,000 ms. `maxTurnMs` covers the whole turn, including initial connection,
retries and stream reads. Before the first decoded chunk, transient HTTP 429
and 5xx responses, disconnects, idle timeouts and transient stream errors can
be retried up to six times within that deadline and the request and response
budgets. Exponential backoff starts at 500 ms with jitter. A retry waits at
least as long as the provider's `Retry-After` delay. If that delay exceeds
60 seconds or would exhaust the remaining turn time, the provider returns the
HTTP error with the delay. After the first chunk, an interruption can be
retried by the loop.
The Host remembers a provider's explicit effort rejection for the rest of the
work attempt.

The offline tests in `tests/chat_completions.rs` and
`tests/provider_protocols.rs` use loopback HTTP. Synthetic SSE fixtures
cover OpenAI Chat Completions and Responses, Anthropic Messages, and Chat
Completions streams modeled on llama.cpp, LM Studio, Ollama and vLLM.
Decoder tests vary the byte boundaries independently of HTTP. These tests
require no provider account.

## Running a work

1. [Resolve settings](#settings). Pass an empty object for an omitted layer.
2. Compile a `Policy` against the canonical workspace path for each permission
   ceiling. Open a `Registry` with the host-admitted roots and the current
   step's submission envelope schema. Use that schema to describe named
   results, media types, allowed choices, and route instruction requirements.
3. Construct `Harness::new(provider, registry, settings)`. Configure a provider
   ID and the full endpoint on `ChatCompletions`, `AnthropicMessages` or
   `OpenAiResponses`. A name such as
   `openrouter/vendor/model#fast` selects the provider, keeps `vendor/model`
   as the wire model ID, and exposes `fast` to the host for configuration.
4. Run `Harness::run(work, port, steer_receiver, parent_cancel)`. Each run
   starts with the supplied messages and keeps one history across provider
   turns. Use `()` as the port for local validation, or implement `WorkPort`
   to receive events and participate in submission decisions. Pass
   `max_corrections = 2` when the document omits it. Hooks added with
   `with_hook` run in registration order.

The work uses a child cancellation token. On Stop, the runner gives callbacks
and tracked tool workers up to `cancelGraceMs` to finish. It drops remaining
callback futures when that deadline expires. Blocking OS calls can outlast the
deadline. Hosts that require a confirmed join can check
`RunReport::physical_end.workers_joined()` or await `wait_for_workers()`. Local
HTTP cancellation closes the request. The remote provider's process state
remains unverified.

The native runtime's top-level `stopCleanupMs` option defaults to 5,000.
When the engine cancels a running harness, the deadline covers the harness
grace period and the remaining physical cleanup. The runtime caps
`cancelGraceMs` at half that budget. Normal completion waits for cleanup
without a deadline. If Stop arrives during that wait, the deadline starts
at cancellation. If it expires, the engine revokes the run's
admission, quarantines it in the journal and reports
`ARGENTIC_STOP_CLEANUP_UNCERTAIN`. A tracked reaper keeps joining workers and
MCP sessions. Host shutdown gives reapers five seconds to drain and reports
`SHUTDOWN_PENDING` if any are still running. A thread blocked in a native
filesystem syscall can outlast Stop and shutdown.

`Extensions::prepare` receives the work's cancellation token. Use it to stop
discovery and close any opened resources during the grace period. Yield while
waiting for I/O and make the future safe to drop at any await point. Any cleanup
that must continue after a drop belongs to the host, which must own and join it.

`maxTurns` defaults to 96. A coding task can spend dozens of turns reading,
editing, testing and correcting a result. `maxOutputTokens` defaults to 16,384
per response. A configured context window and the remaining work budget
can lower this allowance. The model catalog caps DeepSeek Chat and Claude
3.5 Haiku at 8,192 output tokens, and GPT-4 Turbo and GPT-3.5 Turbo at 4,096.
If the provider rejects the requested output limit, Argentic retries once
in the same turn and keeps the lower ceiling for later turns. When the error
gives no usable ceiling, Argentic uses 4,096 tokens or half the rejected
allowance, whichever is lower. A context error with a window and prompt size
caps only the retry at the reported remaining room minus a small margin,
if enough room remains. Without a configured or previously reported window,
a request near the model's limit can be rejected before Argentic can reduce
output or compact history. That rejected attempt counts toward
`maxProviderRequests`.

At 32,000 input tokens and 16,384 output tokens per turn, 96 turns can use
about 4.6 million tokens before summaries and retries. Larger prompts can
cost more. Set `maxTotalTokens` to limit the work's token budget.

A work that requires a result gets one reminder when at most three turns or
provider requests remain. On the final turn or work request, Argentic requests
`agsdl_submit_result` using the regular tool-choice fallback. An admitted
steer, a pending plan, or `forceSubmissionOnCorrection: false` can leave tool
choice automatic. The final request under a shared run cap also keeps automatic
choice so a provider rejection cannot spend that last wire attempt on negotiation.
A stand-alone textual call to a known tool triggers one reminder to use
the provider's tool interface.
Only structured provider tool calls go through dispatch.

A response that ends at its output limit is dropped, including its tool
calls. Argentic gives the model up to two consecutive follow-up turns with
instructions to continue from the last completed step and split large edits.
An interrupted stream that the provider marks retryable can replay the same
turn up to twice, with 100 ms and 200 ms delays inside the turn deadline.
Each replay starts before any tool from that turn has run. Steer awaiting
provider acceptance stays pending and is readmitted for the replay. Accepted
steer stays in history and is acknowledged once. Streaming event consumers may
already have received text from an abandoned attempt.

`maxTotalTokens` uses reported prompt and completion usage to gate tools and
later turns. For an interrupted request without usage that may have reached
the provider, Argentic charges the estimated prompt plus an output estimate
of 1,024 tokens and one token per three received response bytes, bounded by
the requested output allowance. A response that reaches its output limit
without usage incurs the estimated prompt and full requested output allowance.
A completed response without usage incurs the same estimate under the default
token ceiling. An explicitly configured work token ceiling requires reported
usage for completed responses, including compaction summaries. If usage is
missing, the harness charges the estimate once, sets the remaining budget to
zero and ends the work with `missingUsage` before using the response. A
provider can charge more than the estimate for a request it has already taken.

`maxProviderRequests` limits native HTTP attempts per work. Retries,
summaries, model reviews and delegated agents share that limit. A recognized
HTTP 400 or 422 tool-choice rejection is refunded before trying the fallback.
The harness remembers that fallback for the provider and wire model ID in
the session. The native host shares the fallback across a run's activations.
The host's `maxRunProviderRequests` defaults to 512 and counts every HTTP
attempt across activations. Summary calls share both ceilings. Compaction
leaves a main wire attempt available and may spend at most eight summary
attempts per work. A summary may use up to 8,192 output tokens, reasoning
included, within `maxOutputTokens`, a quarter of the window and the remaining
token budget. Its timeout allows 256 estimated input tokens and 32 output
tokens per second for local, or 1,024 and 64 for hosted. The floor is
60 seconds for local and 15 seconds for hosted. `maxTurnMs` and any remaining
recovery deadline still apply. A summary that exceeds its token allowance or
output cap ends the work with `tokenLimit` and incurs the reported usage. If
a summary is interrupted or truncated, the harness keeps the conversation when
it fits and allows one more attempt on a later turn with twice the output.
After two failures in a row it stops asking for summaries in that work.

A summary covers whole messages when they fit. Otherwise the longest ones lose
their middle.

When a context window is tight, Argentic can replace tool results in
history with previews of up to 4 KiB each. Native pages and errors keep
valid JSON, a marked gap between the beginning and end, and their metadata
when it fits. For resource errors, a short summary keeps the diagnostic
and code ahead of the optional resource settings. A retained `next_cursor`
continues after the original page. To revisit omitted file lines, request a
smaller range with `read` using `offset` and `limit`. Both count lines.
For shell results, `shell_output` can select text inside a single long line.
For a batch of parallel reads, Argentic tries successively smaller previews
down to 512 bytes before removing a complete exchange. It drops the oldest
eligible exchanges first, after an earlier summary if that one still fits, and
inserts an omission notice. This frees room for a useful reply: 4,096 tokens,
or less when half of `maxOutputTokens` or a quarter of the window is smaller.
If that would shorten the latest exchange, a quarter of that room is enough.
The original tool events and retained artifacts are unchanged.
If the remaining spend would require discarding more context, the work ends
with `TokenLimit`.

The local profile can reach its 96-turn ceiling at about 80,000 charged
tokens per turn, and the hosted profile can reach 32 turns at about 120,000.
These averages leave some room for optional requests. Long prompts, reviews,
delegation and retries can spend the budget sooner. Cached input reads count
in full toward the limit. Telemetry reports cache reads and creation
separately. A crate embedder gets a fresh default request ceiling for every
call to `Harness::run` and can pass an explicit `RunRequestBudget` to share
the ceiling.

The runtime stores provider request and work budget events in the
`engine_argentic_usage` journal, keyed by run, activation, attempt and sequence.
A provider event records measured usage or the conservative charge, the output
cap, latency, delivery, retries, fallbacks and finish reason. Work-end entries
include cumulative run requests and charged tokens plus any exhaustion reason.

The loop recognizes trailing `<tool_call>`, `<function=...>` and JSON calls,
including after prose. It reminds the model to use native calls up to three
times per work. When another reminder cannot run, the reply is handled as
text and normal submission rules apply.

`recoverTextualToolCalls` is off by default. Only the host or user layer can
set it. Recovery validates the full batch against advertised schemas and
sends it through normal tool policy. It refuses blocks found verbatim or
after whitespace normalization in retained tool results or prompt text,
including repository guidance. Repository text and other untrusted input
can still prompt a model to generate a call in a different form. Enable
recovery only when you trust the input or accept that prompt injection risk.

`stripInlineThink` and `modelStripInlineThink` opt into lossy filtering of
generated text and provider replay. The filter removes leading blocks and
closed inline blocks, including nested tags and mixed case. A leading tag
or a closed block used as literal text can be removed along with its contents.

Two identical tool exchanges trigger a reminder to change approach.
Three consecutive batches of identical calls or identical errors can also
trigger a reminder. Five identical call-and-result batches end the work
with `toolLoop`. Corrections returned by the submission controller have
their own budget. A submission blocked by a pending plan still counts
toward repetition because it never reaches that controller.

The harness also recognizes cycles of two to four distinct batches of
`read`, `list`, `glob`, `grep` and `skill`. The calls, normalized JSON
arguments and results must repeat in order. For example, alternating
unchanged reads of files A and B trigger one reminder after six turns and
`toolLoop` after ten. An earlier error reminder counts toward that cycle.
A changed result, a different kind of tool, a submission or an admitted
steer breaks the cycle.

## Direct tools

`read`, `list`, `glob` and `grep` take a zero-based `root` index and a
relative `path`. The directory tools default to the root. Each tool rejects
fields outside its own schema, null values and limits outside 1–2,000.
Use `offset` only with `read`. For a single file in `grep`, set `path` to
its parent directory and `include` to a glob matching its name.

- `read` opens a UTF-8 file. Use the one-based `offset` and the line `limit`
  to read a section. The default prefix is the line number followed by
  `: `, as in `12: contents`. Tabs in the file stay in the contents. Set
  `line_numbers: false` for plain text. Image and binary files return a
  notice. Read only examines the first 8 MiB. An offset beyond that prefix
  returns a notice without file text.
- `list` lists the immediate entries of a directory. `glob` searches
  recursively with a `pattern` relative to the directory, such as `**/*.rs`.
- `grep` searches file contents with a regular expression. Use `include`
  and `exclude` to filter by glob. Filters without a slash match basenames.
  Filters with a slash match paths relative to `path`. Use `ignore_case: true`
  for case-insensitive matching and `context` for up to 20 lines on each
  side of a match. Matches use `path:line:text` and context uses
  `path:line-text`. Results are sorted by path and line. Binary files are
  skipped and still count toward the byte budget for the bytes read.

  By default, each `grep` page shows up to 64 result lines, including
  context. It stops before the next line would take the results over
  4 KiB, but always includes the first line if available. A truncated
  page reports the number of result lines collected by the scan. To
  continue, pass `next_cursor` as `cursor` with the same search arguments.
  Set `limit` on any page to choose a line count instead of these defaults.
  The 2,000-line and 50 KiB page limits still apply, including notices.

Reads and writes default to `ask` for `.env*`, `*.pem`, `*.key`, `*.p12`,
`*.pfx`, `id_rsa*`, `id_ed25519*`, `id_ecdsa*`, `id_dsa*`, `.npmrc`,
`.pypirc`, `.netrc`, `.pgpass`, `.git-credentials`, `.vault-token` and
`.kube/config`. These checks ignore case on every platform and apply at any
depth. The template names `.env.example` and `.env.sample` and the SSH key
names ending in `.pub` follow the ordinary preset.

A matching literal or specific pattern in an authored rule for the same
action can override the sensitive-file default. A pattern is specific when
its last path segment names more than "any file", such as `.env`, `.env*`,
`**/.env` or `**/*.pem`. Rules without a pattern, and patterns whose last
segment contains only `*`, `?` and `.` (`*`, `**`, `**/*`, `src/**`, `<root>/**`,
`*.*`, `.*`), leave the default in place. A direct tool
needs a reviewer to act on an `ask` decision. Startup context, searches and
shell staging require `allow` for each path they read or list automatically.

Read tools accept symlinks that resolve within the selected root. Both the
requested path and the resolved target must be authorized. To request
approval for a target that requires `ask`, read its path directly. To search
inside a linked directory, set the link as the starting path.

Tool globs use `/` as the separator and backslash to escape the next
character on every platform. `*` stays within a path component, `**` can
cross directories, and a `**/` component can match zero directories.
`?` matches one character within a component, `[0-9]` matches a digit, and
`*.{ts,tsx}` matches either extension. Bracket expressions also match their
literal spelling. `app/[id]/*.tsx` can find files in `[id]`, `i` and `d`.
Use `app/\[id\]/*.tsx` to look only in `[id]`.

Directory searches use `.ignore` and `.gitignore` files inside the search
tree, even when the admitted root has no `.git` directory. When Git metadata
is available in the tree, searches also use `.git/info/exclude`. A nested
repository starts a new scope for Git rules. Git metadata outside the
admitted root stays outside the search.

`glob` and `grep` skip hidden entries by default. They report the count and up
to five paths when they skip
`node_modules`, `__pycache__`, directories with a readable `CACHEDIR.TAG`,
or `.venv` directories with a readable `pyvenv.cfg`. `list` shows these
directories and readable dotfiles unless an ignore rule hides them. Set
`include_ignored: true` to bypass these filters. Set `path` to start the
search inside a directory and use only the ignore rules at and below it.

Searches cap each ignore file at 64 KiB, 256 rules, and 1 KiB per rule. Up to
1,024 rules can be active on a directory's ancestor chain. Across the scan,
searches read at most 4,096 rule files and 16 MiB of rule input, and compile
at most 32,768 rules. The notice for skipped rule files names up to five paths
and explains that results may include ignored files.

Each ignore matcher call costs one unit plus one per compiled rule. A search
reports partial results if it runs out of its 8 million units or hits the
5-second wall-clock backstop in matcher calls. Directory traversal and file
reads have separate limits.

Five nested `.gitignore` files with about 90 rules each can exceed the
8-million-unit limit in a 20,000-entry scan. An entry that misses all five
matchers costs about 455 units. Start a direct search at a narrower
explicit `path` to reduce the entries and the active rule chain.

File output is limited to 2,000 lines and 50 KiB per page. For the next
page, pass `next_cursor` as `cursor` with the same query. You can change
`limit` to change the page size. Start a new query if the result changes
between pages. Search limits bound the work as well as
the reply. A scan that hits a limit returns the results it collected and
explains which limit it hit. After the last page, narrow `path`, `pattern`
or `include` to find items outside the scan.

With a known context window, the harness shares a quarter of the estimated
free tokens among `read` and `shell_output` calls in one reply. The estimate
accounts for the request, the model's reply and a generation reserve capped
at a quarter of the window. It budgets two bytes per free token allocated
to a page, including its line numbers and notices. Each valid shell excerpt
reserves at most its equal share or 512 bytes, whichever is smaller. File
pages split the rest equally, regardless of call order. In a small window,
the harness tries to leave 256 bytes per file for content and the continuation
hint, and room for one UTF-8 character per excerpt. Unknown output IDs and
malformed queries reserve no excerpt space. The estimate excludes JSON
overhead and can underestimate a provider's token count. A smaller requested
line limit still applies. If a page cannot fit, try fewer reads or a targeted
`grep`. When a file is cut to a page under 1 KiB, the next turn compacts older
exchanges first, provided they hold at least a quarter of the context. If no
summary is available, it omits the oldest ones.

Read calls can run in parallel up to `maxParallelReads` when no reviewer is attached.
Replies retain the provider's call order. Mutations, shell calls and submissions
are barriers. An accepted submission ends work.

If the controller rejects an optional submission, the tool reply offers
plain text or a corrected call. It recommends text when there is no structured
result. For a closed `results` object, the reply includes all allowed keys
when their JSON list fits in 256 bytes. `Work.submission_required` determines
whether text can finish the work. A route choice or a completion check can
require submission even when the schema declares no result keys.

If `write`, `edit` or `apply_patch` fails, the harness skips the next
submission in that model reply and every call after it. The model can
inspect the resulting files and correct the problem or report the blocker
in a later turn. This uses the remaining work budget and consumes no AgSDL
submission correction. Earlier successful changes stay in place. A repeated
failed change still counts toward `toolLoop`. A successful native file
change can share a reply with a submission when it leaves no earlier shell
result to review.

When a reply also requests a shell command, the model must review the tool
results before submitting in a later turn. The harness also defers a
submission followed by a native file mutation. It returns a result for each
skipped call and leaves the trailing actions unexecuted. A later change
published by this work can make earlier shell results stale, including
when only part of a change was published. A command that publishes changes
reports this in the header of its own tool result. A later native edit or
a publication error after a partial change triggers a separate reminder.
The model must submit in a later reply if it tried to finish with that change.
This signal tracks publications by the work. It cannot detect external
changes or establish which commands were tests.

When the shell is available, the built-in coding prompt asks the model to
run requested checks after the last relevant edit, then read the results
before submitting in a later turn. The prompt recommends running a test
command on its own. Piping it to an output filter can mask a test failure
behind the filter's exit status. This advice does not enforce a test result.
To require a successful command, use a qualified `completionCheck` in the
work contract.

All tools use admitted directory handles. They refuse parent components,
absolute paths, symbolic links and private project metadata. File reads and
mutations also refuse multiply linked files. Matching rules override the
preset and its zone. When several rules match, the strictest effect wins, in
the order `deny`, `ask`, `allow`. The registry checks each ceiling separately
and denies an `ask` without a reviewer.

The engine can enable `write`, `edit` and `apply_patch` for paths relative to
the selected root. Edits and patch updates require read and write permission.
For `edit`, copy the file text without line number prefixes. An ambiguous
match reports its line numbers. When exact matching finds nothing, a
unique block of whole lines can match despite differences in edge spaces
and tabs. Supply the intended indentation in `new_text`. Edits keep the
file's line endings.

After a successful text `read` in a work, `write` checks the version of
that file before replacing it. If the file changed or disappeared, read it
again and merge the new content in a later model turn. To intentionally
recreate a removed file, use a patch with Add File. A re-read in the same
model response as the overwrite cannot clear a conflict. Neither can a
read-only child, a rejected cursor or an offset past the end of the file.
If compaction replaces the read exchange with a summary or an omission
notice before the next request, the read does not establish a new version.
Retry it alone or in a smaller batch. Two different revisions read in one
batch require a fresh read.

For an external agent making sequential `Registry::read_tool` calls, build
a fresh registry per work with `with_direct_read_tracking(credential)`.
The Claude Code and OpenCode adapters enable this option. It shares the
displayed file ranges and versions across calls and redacts the provider
credential before pagination. Each completed direct read updates the
tracked view. Only the native model loop knows when a whole batch of tool
results reaches the next model request.

The check is optimistic. It uses file identity, length, modification time
and, on Unix, the change time. A change invisible to those fields can go
undetected. A page establishes a version, but replacing the file with
`write` also requires seeing the entire text of that version. Pages can
overlap or arrive out of order. They must cover the file without gaps.
A first read in the same model reply as the replacement cannot authorize
it. A page shortened before delivery cannot complete the view.
Use `edit` or `apply_patch` for targeted changes after a partial read.
These operations preserve the restriction on replacement and invalidate
the old page offsets. After a move the destination inherits the restriction.
Searches, shell commands and earlier works do not establish a version.

Each work retains metadata for 1,024 recently tracked paths, plus up to
16,384 fingerprints of evicted paths. Writing an evicted path requires a
fresh read. A fingerprint collision can also require a read. If that set
fills, the guard treats every untracked path as evicted. Until then, a
write-only workflow can still replace files it has never read.

Pass a single string as `patch_text` to `apply_patch`. Put all file
sections between one pair of boundary lines. For example, to replace
`old` in two files in one call, use the following string.

```text
*** Begin Patch
*** Update File: a.txt
@@
-old
+new
*** Update File: b.txt
@@
-old
+new
*** End Patch
```

Leading and trailing line breaks outside the block are ignored. Both
boundary lines are required. If a boundary is missing, resend the whole
patch with both boundaries. Inside a hunk, prefix unchanged lines with
a space, removed lines with `-` and new lines with `+`.

An `apply_patch` update uses `@@` to separate hunks. To locate a hunk
after a particular source line, write `@@ ` followed by that exact line,
including its indentation. Consecutive anchors match in order. The anchors
and the unchanged and removed lines of all hunks must have a single ordered
placement in the original file. A pure insertion goes immediately after the
last anchor or previous hunk, or at the start of the file. If a location
is ambiguous, the error names the hunk and two candidate line numbers.
Include more original context and retry the whole patch.

An empty file has no lines to anchor on. To populate it, insert lines
under a bare `@@` for a final newline. The legacy form with one bare
`-` before the additions replaces the empty string without a final newline.

Patch moves also require permission on the destination. Writes use per-file queues
and atomic replacement. The Host revalidates every requested file action
against the current policy after the tool acquires its locks, including
implicitly allowed actions. A current `ask` requires approval for that exact
action from a reviewer the current policy accepts. The lease lasts through
file I/O and publication. List, glob and grep check each discovered path
against the policy held by the lease. A patch validates its whole plan
before changing files.

Read policy also applies to files used as ignore input. A caller can infer
patterns from `.git/info/exclude` by probing which paths searches omit. Deny
read access to `.git/info/exclude` in the policy to disable that filter.

An I/O failure during publication can leave some paths changed, and the reply
reports the applied paths and the path at which publication stopped, with each
root identified by its index. The same report applies to shell publication.
If cleanup fails after a file is already published, the report includes that file
among the applied paths. `write` and patch Add File and Move to operations
create missing parents. Each new directory needs its own write grant and
counts as a publication operation.
Rust hosts can read `RunReport::publication_failures()` even when Stop
prevents delivery of a tool result. After a forced Stop, wait for the physical
workers before reading the final list. Each report identifies the tool call.
The model sees a bounded preview, and the host report counts entries
omitted if the work's publication report exceeds its storage limit.

## Planning, review and delegation

Set `"plan": true` to give the agent a `plan` tool. It accepts a nonempty
`steps` array with `step` and `status` fields. A status is `pending`,
`in_progress` or `completed`. The Host journals each update as a
`planPresented` work event. The current plan remains verbatim in model
requests even when compaction summarizes its original tool call.

`"planFirst": "auto"` enables the same tool and accepts its first valid plan
for the work. `"planFirst": "ask"` submits that plan for human review. Until
acceptance, the agent can read files and selected skills. Writes, shell, MCP
discovery and calls, delegation and final submission remain blocked. A refusal
with a comment asks the agent to revise. A refusal without a comment, an
`answerTimeoutMs` expiry or an unavailable person ends the work with
`PLAN_REJECTED`.

Set `"reviewer": "person"` inside `permissions` to send an action with effect
`ask` through the engine's human request broker. An answer applies to one
action in one call. Refused or expired requests return tool errors. The engine
excludes the human wait from step machine time and closes pending requests on
Stop.

For `"reviewer": "model"`, each review runs in a separate request using the
agent's resolved model by default. To override it, set
`"reviewerModel": "local/reviewer-model"` at the top level of the Host's
provider configuration and list `reviewer-model` in that provider's `models`.
The reviewer receives the exact action and arguments,
the policy context, the active mission, delivered steer messages and bounded
excerpts from the recent conversation. It has no tools. The request reserves
up to 2,048 output tokens and selects minimal or low reasoning effort when
available. The reply must contain a single JSON object such as
`{"verdict":"APPROVE","risk":"medium","authorization":"implied","reason":"authorizedScope"}`.
The HTTP response body is capped at 1 MiB, including streaming envelopes.
The accumulated verdict text has its own 8 KiB limit.
Markdown JSON fences are accepted. Missing, duplicate, conflicting and
unknown fields fail closed. The host checks consent and risk before retaining
an approval. See the [host contract](../argentic-runtime/HOST.md#automatic-review-in-argentic)
for the schema. The `reviewerDecision` work event distinguishes the proposed
`modelVerdict` from the effective `verdict` and includes a bounded reason.
The Host rechecks policy before delivering an approval and records the final
outcome as a `reviewerAuthorization` event with the same request ID. Provider
errors, invalid replies and a 15-second deadline yield denial. Any effective
`reviewer: "person"` takes priority over model review.

Model reviews are limited to four requests per agent turn and 32 per work.
Three consecutive policy denials or ten policy denials in one work stop
that work with `REVIEW_DENIAL_LIMIT`, including its synchronous delegates.
An approval or escalation resets the consecutive count. Transport, budget
and response errors block the action without changing either denial count.
With `maxTotalTokens`, the host reserves prompt and output tokens before a
review and charges the reported usage to the work. A review that cannot fit
is refused. If usage is missing, the reservation stays charged and the
model's verdict cannot authorize the action.

Set `"personReviewAvailable": false` in the Host's provider configuration for
headless runs. Human-only asks and escalations then return a tool refusal.
`planFirst: "ask"` fails with `PLAN_REJECTED` when the agent presents its plan.
The setting defaults to `true`.

An effective `delegate` grant exposes `delegate({ "task": "…" })`. An `ask`
goes through the configured reviewer. Each call starts one child conversation
with the parent's provider and model, the supplied task and read-only access
under the parent's effective policy. The child has no shell or network tools.
The child has up to eight turns within the parent's remaining budget. The
parent receives the child's final text or a tool error.

When a submission is required, delegation leaves one turn and one provider
attempt for the parent. The reservation counts against both the work and
the shared run request limit. Reviews, retries and summaries respect it.
If only the reservation remains, the child stops or the delegation is
skipped before approval. The parent receives a reminder to submit. A parent
that spends its final attempt on another tool gets no additional attempt.
Unused reservations are released without a charge.

Tokens are still shared. Exhausting them or failing a required usage check
can stop the work before the parent submits. Stop cancels the child and the
engine waits for its provider stream and tool workers before recording
physical termination.

## Shell sandbox

Linux ARM64 and x86-64 require system Bubblewrap and Bash. The qualification
probe checks unprivileged user and PID namespaces, seccomp and pidfds. On
Ubuntu 24.04, deploy with an AppArmor policy that permits user namespaces for
Bubblewrap. CI disables the restriction on its disposable runners. Linux
shells start with a cleared environment, private PID and network namespaces,
private `/tmp`, `/dev` and `/proc`, and read-only system binaries and libraries.
They drop capabilities, and seccomp blocks tracing and other privileged
interfaces. The filter keeps a deny-list so programs can use ordinary Linux
syscalls across distributions and libc versions.

Bubblewrap starts a new session and passes pipes for output. No host terminal
is available for `TIOCSTI` input injection. `setsid` and `setpgid` support
GNU `timeout` and detached subprocesses. Session changes leave the PID and
mount namespaces, seccomp and Landlock restrictions in force. Stop and
cancellation signal namespace PID 1 with `SIGKILL` through its pidfd and
wait for it to exit. Normal command completion exits PID 1 as well. Linux
then kills every remaining process in the namespace, including children
that ignore `SIGTERM`. The host process-group signal only cleans up the
Bubblewrap supervisor.
[Linux PID namespaces](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html)

Seccomp still blocks `ptrace`, `process_vm_readv`, `process_vm_writev` and
`pidfd_getfd` to restrict access to other processes' memory and descriptors.
It blocks `bpf` and `perf_event_open` to limit access to kernel state, the
three `io_uring` syscalls to keep operations subject to the syscall filter,
and `userfaultfd` to prevent userspace handling of kernel page faults.
`keyctl`, `add_key` and `request_key` are blocked to protect host keyrings.
`open_by_handle_at` is blocked to enforce pathname checks. Offline calls
block `socket()`. They allow only unnamed, connected Unix stream and
sequenced-packet socket pairs, which Node and Rust use for subprocess setup.
The pair has no address through which to reach the host. With networking,
direct sockets are limited to Unix sockets and IPv4 streams in the private
namespace.

Linux shell and local MCP stdio also mount `/usr/libexec`, `/usr/include`,
and `/usr/share/pkgconfig` read-only for compiler helpers, headers and package
metadata. They mount `/etc/alternatives` for distro symlinks such as `cc`, and
`/usr/share/locale` and `/usr/share/zoneinfo` for locale and time zone data.
On Debian and Ubuntu, the read-only `/usr/share/nodejs` mount supplies
Node's external builtins and the packages used by the system npm command.
An overlapping read denial or approval rule prevents launch. Do not list
this system directory again in `shellToolchainMounts`.
These mounts are optional when absent. With network access, they include the
system CA certificates in `/etc/ssl/certs` and `/usr/share/ca-certificates`.
Keep host application data and secrets outside the mounted system directories.

The embedded Linux helper adds Landlock restrictions before starting Bash.
It limits file access to staged roots, private scratch space and required
system paths. Directory listings cover the visible sandbox tree. Reading
files still requires a separate grant. Private `/dev/shm` supports POSIX
shared memory and semaphores. Writable staged roots and `/tmp` can also
contain executable files. The sandbox does not enforce write XOR execute
(W^X) on those paths.

Landlock uses the filesystem rights available on the running kernel. ABI 1
lacks `REFER`, so Landlock refuses cross-directory renames and hard links,
even within the workspace. Keep Landlock active on ABI 1 for its file
restrictions. An isolated shell may fall back to Bubblewrap and seccomp
when Landlock or the embedded helper is unavailable. Linux shell results
report whether Landlock was applied. Set `ARGENTIC_REQUIRE_LANDLOCK=1` to
require it at qualification and launch. A Landlock setup failure refuses
the shell, including `EPERM` from `landlock_create_ruleset` under an outer
container seccomp profile.

macOS ARM64 qualification probes `sandbox-exec`. The generated Seatbelt profile
exposes staged roots, private scratch space and required system files. Executable paths are limited to Bash and
a list of system commands, including curl. Bash starts in the staged workspace and sees
other staged roots as `ARGENTIC_DIRECTORY_<index>`. Windows refuses shell at
qualification. To use file mutations without shell, declare a global `shell`
denial.

### Host toolchains on Linux

In the native `--argentic-config` file, put the arrays in the top-level
`settings` object. Library embeddings pass the same arrays in the host layer
of `Settings::resolve`. Both arrays default to empty. The user and project
layers cannot set them.

```json
{
  "settings": {
    "shellToolchainMounts": [
      "/home/build/.rustup/toolchains/stable-x86_64-unknown-linux-gnu",
      "/home/build/.nvm/versions/node/v24.0.0",
      "/home/build/.local/bin/uv"
    ],
    "shellToolchainPath": [
      "/home/build/.rustup/toolchains/stable-x86_64-unknown-linux-gnu/bin",
      "/home/build/.nvm/versions/node/v24.0.0/bin",
      "/home/build/.local/bin"
    ]
  }
}
```

Use the installed Rust toolchain directory reported by `rustc --print sysroot`
so `cargo` and `rustc` run directly. For npm, add an installed Node version
directory that contains both `bin/node` and the npm package. A single-file
mount makes only that file visible, even when its parent is on `PATH`.
The host `HOME` and environment remain outside the shell. Toolchains can
write build output and caches only to the sandbox's writable locations.

Use absolute, canonical paths to dedicated installations owned and maintained
by the operator. Argentic checks the live workspace policies before mounting
the paths at their original locations. A read `ask` or `deny` that overlaps a
toolchain mount prevents launch. Mounts also cannot overlap a workspace or
replace a sandbox runtime path. An entry on `shellToolchainPath` must fall
within a system or configured directory mount, or be the parent of a
configured file mount.

Argentic refuses a mount that contains well-known credential locations such
as `.ssh`, `.gnupg`, `.aws`, `.azure`, `.kube`, `.config/gcloud`, `.docker`,
`.netrc`, `.pgpass`, `.vault-token`, `.git-credentials`, `keyrings`, SSH keys
(`id_rsa*`, `id_ed25519*`), agent credential directories (`.claude`, `.codex`),
browser profiles, `.env` or `.env.*`. This name-based check is best effort, not
a secret scanner: only mount dedicated toolchain directories. It also refuses symlinks out of the selected
tree, special files and multiply linked files. Keep the installation and its
parent directories under operator control, and keep private files and service
sockets elsewhere. The checks run at launch. Update toolchains between runs.
The same mount validation and read-only access apply to Linux MCP stdio.

### Command rules

Shell rules match the original text of each parsed Bash subcommand, including
its spaces, quoting and redirections. Patterns match the entire text. A `*`
matches any text, and a final ` *` also matches zero arguments. For example,
`git push * --force` is a valid pattern. Argentic's module uses AgSDL's text
matching mode. It rejects invalid Bash syntax.

Shell restrictions also check executable basenames and visible targets of
wrappers such as `env` and `timeout`. Dynamic command words, inline code,
known launchers and other constructs that can execute hidden commands take
the strictest explicit shell `deny` or `ask` in each policy layer.

The classifier treats known interpreters as opaque when they have no script,
use stdin as the script, or receive a pipe, here-document or here-string.
An explicit inline Awk or Sed program can still consume piped data. The
classifier also recognizes Git's command-bearing options and `git am` hooks,
indirect Bash expansions, and arithmetic that can evaluate variable contents.
Literal arithmetic and simple C-style loops with a literal counter and a body
limited to output and status builtins can pass under unrelated rules. Arithmetic
with other variables stays opaque even after a literal assignment earlier in the
script. Git author and committer metadata, `GIT_TERMINAL_PROMPT`, and literal
`GIT_PAGER=cat` or an empty pager are allowed. All `PATH` assignments are opaque.

These checks are best effort. They cover command text and recognized syntax.
Coverage is incomplete for Git configuration and hooks, the mail helper
selected by Git's `send-email`, commands dispatched by `uv run` or other
package runners, project scripts and renamed binaries. Filesystem and
network sandbox restrictions apply to descendants.

Both Argentic modules declare the shell `deny` effect as `harness`.
AgSDL 0.4.0 says that a `harness` denial holds for every rule of its action,
outside the specified `match: prefix` exception. Open specification question.
Does a command-text rule apply to the submitted shell action, or must it
also identify commands selected at runtime by descendants?
[AgSDL permission enforcement](https://github.com/Andrologic/AgSDL/blob/v0.4.0/spec/harnesses.md#permission-enforcement)

### Shell networking

On Linux, building the shell network relay requires a C linker and the target's
libc development files. The build tries static linking first, then dynamic
linking against the system libraries mounted in the sandbox. If both attempts
fail, the crate still builds and isolated shell commands remain available.
Preflight refuses shell networking until the relay can be built.

Set `shellNetwork` in the host's Argentic provider configuration. It defaults
to `"blanket"`. In that mode a shell can use the proxy only if every policy
layer grants network access unconditionally. Qualification rejects network
rules with a host match when the agent can run shell commands. Blanket mode
passes CONNECT bytes through without inspecting TLS or checking the
authorities inside the tunnel. A CONNECT tunnel forwards EOF to the peer
and leaves the opposite direction open under the existing connection limits.

Set `shellNetwork: "intercept"` to use host patterns. Argentic terminates
client TLS with a CA generated for the shell invocation. It keeps the CA
private key in memory and exposes a read-only trust bundle containing the
system roots and the invocation CA. This lets the host process read HTTPS
request and response contents, including any credentials the command sends.
Clients must trust the bundle and support HTTP/1.1. Certificate pinning or
clients that require a different trust store can cause connections to fail.

Intercept mode requires the TLS SNI and each HTTP request's authority to match
the CONNECT host, with the usual absence of SNI on IP literal connections.
It checks each request against the effective network policy and verifies the
upstream certificate against the host's trust roots. It offers only HTTP/1.1
over TLS. Redirects that clients follow go through the same checks as new
requests. Rules and request hosts use the same IDNA normalization. Use a host
pattern without a scheme, path, or port.

The OS blocks direct egress in both modes. On Linux, Bubblewrap installs the
embedded Rust relay on its read-only root. The relay forwards private loopback
traffic to the mounted Unix socket and exits with the sandbox namespace. Seatbelt restricts outbound TCP to the
invocation's local proxy port. Argentic sets proxy environment variables and
clears both forms of `NO_PROXY`. Clients that ignore the proxy cannot reach
the network directly.

The proxy checks the requested host and resolved addresses against the current
policy before each upstream connection. It refreshes the policy for open
opaque CONNECT tunnels once per invocation every 250 ms. Revoked tunnels
close within roughly one refresh interval plus scheduling and policy lookup
time. Bytes already handed to the socket may still arrive. The proxy resolves
names on the host and connects to checked IP addresses.
Private, loopback and link-local addresses need an exact IP grant. Unspecified
addresses are always blocked. In intercept mode an `ask` goes to the configured
reviewer. The proxy remembers the decision and its source for that host only
during the shell invocation. Local MCP connections each require a new decision.
A current denial overrides any approval. Requiring a person invalidates a
cached model approval. The proxy withdraws pending requests when the
client or shell exits.
Human wait time pauses the shell and proxy machine deadlines.

Each invocation can use up to 128 proxy connections, with 16 active at once
and a shared 64 MiB wire budget. Each connection has a two-minute machine-time
budget, subject to the shell deadline. DNS resolution, dialing, and TLS
handshakes each have a ten-second timeout.

### Staging and publication

The default outside denial leaves the system runtime readable as AgSDL
specifies. Qualification refuses shell with an explicit `outside: "deny"`
or any read denial or approval rule that overlaps a required runtime mount.
The executor checks all effective policy layers before enabling shell.

After acquiring the root locks, the Host revalidates the command against the
current policy and holds that lease while staging the workspace. It releases
the lease before starting Bash. Before publishing, it takes a fresh lease and
checks the command and each proposed change against the current policy.

Bash starts in a private copy built from verified directory and file handles.
On Linux the copy is mounted at `/workspace`. Up to four workers create fresh
inodes and preserve file modification times for incremental builds. Linux uses
copy-on-write reflinks when available and falls back to bounded copies.
Writable staging keeps SHA-256 digests for publication checks. Authored
read or write restrictions make the root's copy read-only. The built-in
secret defaults filter individual paths during staging and publication.
Shell publication reports changes requiring approval as discarded and
publishes the other eligible changes. Use the direct file tools to request
approval for a sensitive change.

The snapshot omits paths without a read grant, private metadata, special
files and multiply linked files. It copies in-root symlinks whose targets
are also staged, using relative paths within the copy. A writable snapshot
can publish new symlinks to readable targets within the same root. The host
checks read and write access at the link path and read access at the target
before publication. Changes to existing symlinks are discarded.
Staging shares the confined
`.ignore`, `.gitignore` and `.git/info/exclude` matcher with
[direct tools](#direct-tools). The host freezes these rules at staging
time and uses them during budget sampling and publication. Shell rule
files can be up to 1 MiB each, subject to `shellStageFileMiB`, with no
per-file rule-count or rule-length
limit. Across a root, staging reads at most 4,096 rule files and 16 MiB of
rules and compiles at most 524,288 rule lines. Direct tools use their own
smaller rule and scan limits.

Staging and budget sampling scale matching work with `shellStageEntries`
and the largest active rule chain, up to 128 million work units. One match
costs one unit plus the number of rules in the matcher. To size the budget,
staging allows up to two units per rule in the active chain to cover matcher
overhead. Each walk also has a five-second matching backstop.

If staging reaches a matching limit or encounters a rule file it cannot
read, or that exceeds the rule limits or fails to compile, a writable root
prevents the command from starting. Symlinked, hard-linked and directory
entries named like rule files are ignored, and invalid UTF-8 is decoded
leniently, as in the direct tools. The error identifies the limit or skipped rule
files. A read-only root can use the partial snapshot and reports where
staging stopped. Staging entry, depth and total byte limits reject the
call before Bash starts. An ordinary file that exceeds the staging
per-file limit is skipped with a notice.

During sampling, paths beyond the matching limit count against both the
workspace and excluded-path budgets. Publication uses the frozen rules
without the work-unit cap. A matching timeout or a publication entry,
depth, total byte or per-file limit rejects the entire batch before any
root changes. The error includes the observed counts or file size.

Shell staging includes readable dotfiles by default. Allowable `.env`
and `.env.*` bypass the ignore files and remain subject to ordinary path
policy, file limits and explicit shell exclusions. Shell staging uses
fixed generated-directory patterns, including `target/`, `node_modules/`,
`.venv/`, `__pycache__/`, `.cache/`, `.pytest_cache/`, `.mypy_cache/` and
`.ruff_cache/`. It does not infer extra exclusions from generated-directory
markers. `shellExcludes` adds gitignore-style patterns without negation.
It accepts up to 1,024 patterns including the defaults, at most 1 KiB each.

On a completed command, the model's shell header can identify up to three
recently read files that staging excluded, including through a parent
directory. It gives the root number, requested path and filter source.
It never echoes the local rule. The harness keeps the last 16 distinct
successful `read` paths of up to 256 bytes for this purpose and rechecks
read access at staging and publication. A notice describes the initial
copy even when the command changes an ignore file or recreates a path.
When the shell is enabled, the first `read` below a built-in excluded
directory also returns `shell_notice` alongside `text` and `next_cursor`.
This warning can precede the first command. Further reads of that path
in the same root omit the warning while it remains in the recent list.
Raw file content and pagination are unchanged. Silence does not prove
a file was staged.

Excluded paths start absent. The shell can generate them in a writable copy
for use during that call. Installations into `node_modules/` or `.venv/` are
discarded when the call ends. The tool reports the number of excluded or
otherwise discarded change paths, with examples. The count includes an
excluded subtree as one path. For a virtual environment to survive a later
call, create it inside `$ARGENTIC_SCRATCH` when available. The tool reports
unsupported links, special files, multiply linked files and oversized files
when it skips them from the readable snapshot.

When every admitted root has blanket read access and the primary root is
writable, the registry keeps a build directory across calls. Use
`$ARGENTIC_SCRATCH` (`/scratch` on Linux) for reusable build output. It holds
`CARGO_TARGET_DIR` under `target/` and the package caches set by
`CARGO_HOME`, `npm_config_cache` and `PIP_CACHE_DIR`. A later call can execute
code left there by an earlier call, including with network access when that
mode is permitted. Files in scratch stay outside workspace publication and its
journal. Changes to live policy or network access retire the cache. A failed
sandbox or publication discards the current cache. The cache is removed when
the registry is dropped. On macOS, Seatbelt grants
access through a host-side temporary path and retains its command allowlist
and restrictions on executing staged programs.

On Linux, look for a `filtered checkout` notice. The shell can compare
admitted regular files in HEAD, the index and the working copy using
`git status --short`, `git diff --cached` and `git diff`. Changes published
by an earlier call remain visible. The view ID covers the paths, bytes and
executable bits of those three file sets at setup. A bounded sample names
paths previously published by this work and flags content known to have
differed from the current index before the first publication. It cannot
attribute individual lines or changes made by another process.

The host runs fixed, offline Git queries in a separate namespace with a
private copy of the index and read-only access to the object store. The
shell gets a new SHA-256 `baseline` commit and an independent index.
History, commit IDs, filters, config, hooks and refs are synthetic or
absent. Local `git add` and `git commit` last one call. Only eligible
workspace files are published. Obsolete objects are removed from the
read-only seed. The host rechecks HEAD and index before installing a view.

The projection excludes ignored, restricted, special and oversized files.
Deletions require an accessible parent directory. Linked worktrees require
the main checkout as an additional admitted root. The host reads at most
32 MiB for each index or listing, and extracts up to 1,024 additional blobs
within a 16 MiB batch and the file and staging limits. Unsupported or
unavailable layers (including unmerged entries and out-of-scope worktree
pointers) yield an explicit synthetic snapshot of the current call only.
A clean snapshot says nothing about prior changes. With `shellGit: false`,
Argentic skips Git setup and only hashes files for writable roots. Argentic
also skips Git when the host checkout metadata is outside the read grant.
Git setup errors, including storage limits or an unavailable binary, are
reported and the shell can still use the staged files. Git is outside the
macOS command allowlist. Linux supplies a synthetic `argentic` account.

See [settings](#settings) for the staging and process limits. Linux
budgets the baseline store and call-local Git metadata separately, at
up to 512 MiB each per root. Each is also capped by `shellStageMiB`.
At the defaults, a writable Git-enabled root can use up to 3.5 GiB
across the snapshot, generated exclusions and both Git budgets.
A call can use another 2 GiB in shared build scratch and 64 MiB in each
Linux temporary mount or in the sampled macOS temporary directory. When the
staging volume reports `tmpfs` or `ramfs`, Argentic warns in the tool result,
caps individual staging, exclusion and Git trees at 128 MiB, and disables
reusable build scratch. For large output, use disk-backed staging and scratch.

The launcher samples writable trees about every 50 ms and after all sandbox
processes exit. It counts the greater of logical size and allocated blocks
for regular files, and allocated blocks for other entries. Breaching a budget
aborts the call without publication. Kernel ceilings cap open files at 256.
In degraded Linux mode, the launcher also uses a real-UID process limit of
4,096. macOS uses 1,024. Lower inherited limits still apply.
The top-level `shellStagingDirectory` selects the fallback staging parent,
which defaults to the host's temporary directory. Sampling can miss transient
growth and storage held by open, unlinked files.

After a writable run, the host compares file bytes and modes with the
originals. It checks read and write permission for each proposed change
before applying any. It can publish regular files, regular-file deletions
and new directories, including empty ones. It removes directories after
their staged children have been deleted, using nonrecursive removal and
reporting directories retained because they contain unstaged entries.
It refuses writes to existing paths omitted from the snapshot without
discarding unrelated eligible writes. The result preserves Bash's exit
status and adds a `Publication status: partial` line when some changes are
discarded. It publishes parent directories before their
children, using capability handles to verify each new directory. Regular
files use the same atomic replacement as the mutation tools.

On timeout, Stop, or a staging budget error Linux kills PID 1 through a
pidfd and joins it and the Bubblewrap supervisor. The kernel terminates
the remaining namespace processes. On macOS the launcher kills the process
group and checks the private session for remaining jobs, including processes
in other job-control groups. It waits for the session to end before publishing.

#### Per-work resource isolation on Linux

Argentic creates one child cgroup per work under `settings.shellCgroupRoot`.
Bubblewrap, shell commands, local MCP servers and their descendants, and
synthetic Git subprocesses enter that cgroup before executing. The host,
including native file readers, staging threads and the network relay's
host-side I/O, remains in its own cgroup. The work cgroup sets `memory.max`,
`pids.max` and `cpu.max`. It also disables swap when the kernel exposes
`memory.swap.max`. Limits configured on its ancestors also apply. Each
shell call, synthetic Git process and MCP server has a separate leaf cgroup
for event attribution. `WORK_MEMORY_LIMIT` identifies an OOM kill and
`WORK_PID_LIMIT` identifies a locally attributable process or thread
denial. Some kernels count PID denials only at the cgroup whose limit was
hit. When those kernels report a denial only at the shared parent, Argentic
cannot attribute it to a process. A successful shell call preserves its
output and publishes eligible writes, with any local resource event added
to its output. `WORK_STAGING_LIMIT` identifies an exhausted staging budget.

Run the host inside a systemd service with `Delegate=cpu memory pids`, and
use `DelegateSubgroup=host` on systemd 254 or later. Give the service a
non-root `User` in a system unit, or use a user service. Enable
`+cpu +memory +pids` in the unit cgroup's `cgroup.subtree_control` before
launching Argentic. Point `shellCgroupRoot` at the unit cgroup, one level
above `host`. Dedicate this root to one Argentic host. At startup, the host
kills processes in leftover `argentic-*` children, waits for them to empty
and removes their cgroups. On older systemd versions or for a user scope,
create a `host` child and move the startup shell there before enabling the
controllers.

```bash
systemd-run --user --scope -p 'Delegate=cpu memory pids' bash
# Inside the new scope, start the host from this shell after setup.
group="/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)"
mkdir "$group/host"
echo 0 > "$group/host/cgroup.procs"
echo '+cpu +memory +pids' > "$group/cgroup.subtree_control"
printf 'Set shellCgroupRoot to %s\n' "$group"
```

For a hard staging ceiling, mount one empty, capacity-limited filesystem per
concurrent work in `settings.shellStagingVolumes`. Each immediate child is a
separate mount, owned by the service user, outside every admitted workspace.
For example, mount size-limited tmpfs for small jobs or use dedicated
disk-backed filesystems for build scratch. Size each filesystem at or below
`shellWorkStageMiB` and account for all simultaneous reservations. A Linux
shell call reserves `stage + scratch + min(stage, 512 MiB)` per writable
root and just `stage` per read-only root. Each MCP server reserves `stage`
per root. The work also retains reusable shell scratch and, where enabled,
the Git baseline. With the default budgets, one writable root with both
retained allocations reserves about 5.5 GiB during a shell call. Memory
filesystems use lower tree budgets as described above. Argentic leases
mounts exclusively. The kernel applies the filesystem limit to transient
and unlinked files too. If a mount contains
files after a crash, confirm the prior work has stopped and clear the mount
before reusing it.

Set `settings.shellRequireCgroup` to `true` for shared hosts. Failure to
establish cgroup or staging isolation then refuses sandbox execution with
`WORK_RESOURCE_UNAVAILABLE`. With strict mode off, absent controllers or
staging mounts produce an `argentic.workResources` degradation event. A
configured staging pool that has no suitable free mount refuses execution.
Dedicated mounts take precedence over `shellStagingDirectory`. Embedders
using the harness directly can share a fresh `WorkResources` between the
registry and its local MCP sessions and supply a diagnostic callback.

The staging mount contains separate inodes from the host workspace. Workspace
roots are host capabilities and should be managed by the host. Mutations
check the location of the parent handle and the staged file immediately
before publication, then replace or create the destination relative to that
same parent handle. A different host process with write access can still
rename an entry or directory between the final check and the operation.

A preview contains up to 2,000 lines and 50 KiB of UTF-8 text. Use its
`next_cursor` with the same tool arguments to continue. A truncated first
page also saves the complete bounded output to a temporary file. The
`RunReport` keeps that file available to the host for as long as it owns
the artifact. Argentic reserves space before writing each file. A work and
its delegated agents share a 64 MiB budget for these files and the shell
captures saved during history compaction. If `read`, `list`,
`glob` or `grep` cannot save the first page's overflow artifact, the page
reports the storage failure and you can still continue with the cursor.
One-shot responses keep their preview with a note when the full output cannot
be saved, including when the harness rejects a standalone file from
`Page::one_shot`. Extensions should use the supplied `ToolOutput::one_shot`
to reserve space before writing. Put the action status at the start of the
response so it survives truncation. One-shot previews omit the cursor because
rerunning the action could repeat its effects. Read and scan budgets bound the
work behind a preview.

The `shell` tool captures up to 256 KiB per stream. Beyond that limit it
keeps the first and last 128 KiB and marks the gap. A long build log can
therefore retain the final compiler diagnostic. The smaller model preview
keeps the exit status and notices, then shares space between stdout and
stderr. Each shortened stream shows its start and end. For shell previews
over 256 bytes the model's JSON includes `stream_offsets`, the two UTF-8
byte positions where stdout and stderr start in the screened `text`.
Context compaction updates these positions, even when the command prints
the same labels as the renderer. Older pages without offsets and very
short summary inputs use one preview for the whole result. The artifact
holds the screened capture, including any gap markers. A `completionCheck`
keeps its separate prefix and combined-output rules.

When a shell result is first shortened and its capture is available,
the harness exposes an opaque `output_id`. It advertises `shell_output`
starting with the same model request that delivers the first usable ID,
including after a history reduction or on a retry. The schema then counts
toward that work's request budget. A complete inline result, a failed
reservation or an ID in restored history cannot activate the tool.

An initial preview reuses the existing artifact. A complete result costs
no extra storage until compaction first shortens or replaces it. At that
point the loop saves its screened text in memory under the same byte
budget. If storage fails, the result reports the loss. A process capture
that already lost bytes sets `capture_limited` to
`true`. Those bytes cannot be recovered.

Call `shell_output` with that ID and a `stream` of `stdout`, `stderr` or
`header`. The optional `offset` is a zero-based UTF-8 byte position within
that screened stream. The optional `find` selects the first literal match
(1–256 UTF-8 bytes) at or after that position. Each reply returns up to
512 bytes of `text`, subject to the turn's shared read budget. For the next
slice, pass `next_offset` as `offset` and omit `find`. A null `next_offset`
means the end of the stream.

History previews preserve the ID. Summaries and omission notices list up to
eight IDs, newest first. Follow `previous_output_id` in an excerpt to reach
older captures from the same group. Only the originating work can resolve
these IDs. Its index and in-memory captures expire when it ends, even if a
later work receives the same conversation or the host keeps the report.
The tool reads saved output without executing commands or accessing the
current workspace.

## Mapping to AgentExecutor030

| Runtime boundary | Harness mapping |
| --- | --- |
| `prepare(PreparedEffectiveAgentWork030)` | Validate captured provider configuration and authored properties. Attest the permission ceilings through the native capture and lease checks. |
| `run(AgentWork030, WorkEventSink030, CancellationToken)` | Decode the admitted capture into `Work` and compile the independent permission ceilings. Use the attempt token as the parent and keep the harness future in the runtime's ownership registry until join. |
| Visible text | Emit one `visibleText` frame per complete assistant message through `WorkPort::assistant_message`. Stream fragments remain available to harness consumers through `Event::VisibleText`. |
| Submit and logical turn end | Project `Proposal::Submit` and `Proposal::EndTurn` into the native work protocol. The controller validates the raw arguments and returns acceptance or a correction in the current conversation. |
| Steer | Pull from the admitted inbox at a safe point and gate the next request with `wire_admission`. For HTTP, acknowledge on 2xx response headers. An explicit refusal or a connection failure before sending leaves the steer eligible for queue fallback. Missing evidence after a possible send leaves delivery uncertain. |
| Plan | Journal structured `planPresented` events. Plan-first ask uses the native plan lock and the human broker. |
| Approvals | Review exact asks with the configured model or deliver one-shot decisions through the shared engine human broker. |
| Delegation | Execute a read-only child in the same process under a narrower registry and the same work budget. |
| Physical termination | Await `report.physical_end.wait_for_workers()` and close MCP sessions before returning from the owned executor future. The native registry and its join generate durable `physicalEnded` evidence. |

The standalone host registers the adapter when configured and requires explicit
opt-in. Shared and named instances keep their conversation in memory for the run.
The native host builds a compact coding prompt with the current OS, UTC
date, admitted roots, tool and shell guidance, authored agent instructions
and the AgSDL submission contract. The first request states whether
`agsdl_submit_result` is required or a final reply is sufficient. A
`completionCheck` can require submission even when the schema has no
required fields. The prompt can show up to 12 root-zero
names in 256 bytes using the list tool's confined scan, ignore rules and
current read policy. It omits the overview if the scan is incomplete.
Argentic uses confined reads to load up to 8 KiB from workspace root 0.
It loads `AGENTS.md` first and
falls back to `CLAUDE.md` if `AGENTS.md` is absent, blank, unreadable without
approval or excluded by credential screening. The
`argentic.projectInstructionsLoaded` event names the loaded file.

For writable work, successful file reads and directory queries discover
guidance in the requested directory and its ancestors within the selected
root. The same precedence applies at each level. The closest instructions
win within their subtree. The host checks current read permissions again
before adding scoped guidance to each model request, outside the system
prompt and compacted history. At most 64 directories share 24 KiB or
one quarter of the advertised window, whichever is smaller. Truncated
blocks tell the model to read the remainder if needed.

Before publishing an edit, the harness compares applicable excerpts with
those presented to the model. New, changed or withdrawn guidance defers
the whole operation, including both sides of a patch move. A read in the
same response cannot authorize an edit. A shell command has already run
in the private copy when its actual changes are checked. Deferral withholds
workspace publication and any following submission in that response.
It cannot undo external side effects. The model must decide whether to retry.
This mechanism belongs to the model loop. A direct `Registry::read_tool`
call or host completion check has no model request to defer to.

Set top-level `systemPrompt` in `--argentic-config` to replace the built-in
coding method, or `appendSystemPrompt` to add instructions to that method.
The host still includes the runtime context and AgSDL contract. These fields
belong to the host configuration.

Proactive compaction requires a configured context window. Set
`contextWindowTokens` on a provider for its default, and use
`modelContextWindowTokens` to override it for individual entries in `models`.
For example, `"modelContextWindowTokens": {"gpt-5.4#short": 4096}` sets the
window for that exact model variant. For Ollama, match the effective
`num_ctx` on the server. A smaller server setting can silently clip history.

Argentic estimates the assembled prompt, including tool definitions, plan
context and admitted steer, at one token per three UTF-8 bytes. When the
provider counts more prompt tokens, in its usage or in a context rejection,
the same work scales its next estimates by that ratio, up to four times.
Dense data can need twice the default estimate. A configured
window lets Argentic reduce the requested output to fit. With an unknown
window, a provider rejection without token counts can prompt one retry
at 4,096 output tokens if the requested allowance was higher. This cap
applies to that request only. Later requests use the configured allowance,
subject to the reported window if one is available. When the prompt still
does not fit, Argentic compacts and retries once if the retained history
shrinks. It keeps the mission and preserves pairing when shortening or removing
older tool exchanges. Recovery summaries use the reported context
window when available. With a 32,768-token estimate and a smaller actual
window, a summary can itself exceed the provider's limit. Set the context
window for such endpoints. Disabling compaction disables the history retry.
OpenRouter can report a count described as "of text input". That count
excludes image tokens. The Chat Completions adapter sends text inputs, so
the current recovery can use that count. If image inputs are added, the
recovery calculation also needs to account for them.

Credential screening covers provider keys of at least 16 bytes. Short local
placeholders such as `lm-studio` can still authenticate a request. The
harness masks literal echoes in assistant text and reasoning across stream
deltas and counts the filtered bytes toward its response budget. Structured
screening checks decoded JSON string values and member names. Screened tool
arguments receive a correction in the same conversation, including
`agsdl_submit_result`. A credential in a tool call ID or name invalidates the
reply before any tool is dispatched. Native replay masks echoes in editable
Anthropic and Responses assistant text. A credential in a native replay member
name or in signed or opaque replay data invalidates the reply. The harness
screens tool results before pagination and overflow-file creation. OpenAI
Chat Completions and Responses emit refusal text as visible text and surface
an explicit refusal as a filtered finish.

- Agent and message resources appear as origin-labelled, untrusted reference
  data in a separate user message. The Host resolves local URIs under the
  recipient's effective read permissions.
- The `skill` tool lists selected skills. Pass a skill key as `name` to
  activate its instructions, and pass `name` and `path` to read an activated
  skill's text or JSON companion file. Compaction preserves the activation
  exchange in the conversation.
- The Host discovers tools from selected MCP servers and exposes them with
  provider-safe names, typically `mcp__server__tool`. Permissions apply to the
  original `server/tool` name. An `ask` covers one call with its exact arguments. The host
  rechecks the selection for deferred tools before dispatch. MCP arguments containing the provider credential are refused
  before approval or dispatch. Remote servers use the Host's authorized
  Streamable HTTP transport. Stop closes admission and
  joins local sessions. A dispatched remote call whose termination cannot be
  confirmed yields `MCP_TERMINATION_UNCERTAIN`. Operator Hold is unavailable
  for runs that select MCP servers.
- On Linux ARM64 and x86-64, local stdio servers use the shell's Bubblewrap,
  seccomp, Landlock and network relay. Qualification requires pidfds and
  probes both the isolated sandbox and the relay with Landlock required.
  Either probe failing produces `MCP_SANDBOX_UNAVAILABLE`. Servers see
  filtered read-only snapshots at `/workspace` and `/directories/<index>`,
  and verified project assets at `/mcp`. Temporary writes stay in private
  `/tmp` and `/dev/shm` mounts, each capped by `shellTmpMiB`. The host reaps the PID
  namespace when the agent work ends.
  [Staging rules](#staging-and-publication)
- Linux stdio uses the shell's `shellNetwork` mode. Egress opens only
  during an active tool call. Each call gets up to 128 proxy connections,
  64 MiB of traffic across both directions and 128 approval prompts.
  Connections close at the end of the call. Exceeding a budget returns
  a network-budget error and retires the server for the rest of the attempt.
  macOS ARM64 uses Seatbelt for local stdio.
  [Local MCP platform requirements and configuration](../argentic-runtime/HOST.md#local-mcp-stdio)
- File tools use `root: 0` for the workspace and positive indices for up to
  eight additional roots. Shell commands see filtered snapshots under
  `/directories/<index>` on Linux and through `ARGENTIC_DIRECTORY_<index>` on
  macOS. A root is writable in the shell only when
  every effective policy grants unrestricted read and write on that root.
  Work admission refuses overlapping shell roots and roots covering private
  Host data.

The [Host's Argentic module](../argentic-core/assets/harnesses/argentic/module.json)
declares native planning and reviewers and harness enforcement for delegation.

For a work that needs a reply, the Host accepts the optional per-agent
`harnessSettings.requiredResponse`. Set it to `"text"` to require visible
text in the completing turn, even when the assistant calls the result tool.
Earlier messages remain in the transcript. Alternatively, `"results.summary"`
requires a non-blank `summary` field. Replace `summary` with the name of any
declared required `text/*` result. The host rejects unknown, optional and
non-text targets at admission. An omitted setting preserves silent work
and empty text fields. The direct loop does not take this Host setting.

The controller checks for non-whitespace content before any completion
check, without altering the initial prompt or tool catalogue. It accepts
`"0"`. Missing and blank replies draw from the existing `maxCorrections`
budget. Exceeding it ends the work with `OUTPUT_INVALID`.

For an agent with a `completionCheck`, the host requires a working shell
sandbox and an unconditional shell grant for the declared command and its
subcommands in both the agent and host policies. Before Start, the host
verifies that the work's staging budget can cover the configured roots.
The check runs in the same
filtered workspace as the shell tool, under the work's resource limits,
network policy and publication rules. The command has 30 seconds. The host
returns up to 65,536 bytes of stdout and stderr combined, taking stdout first.

A zero exit status accepts the submission. A failed check sends the status and
output back to the same conversation. The first failure beyond `maxFailures`
ends the work with `CHECK_FAILED`. When the check lists `choices`, only
submissions selecting one of those choices run it.

When Stop cancels a running check, the host waits for its process tree to
end. If another host process still holds a pipe writer, the cancelled check
marks the capture incomplete. It has no exit status and cannot publish its
staged files or satisfy the check. A timeout alone does not relax the
requirement to drain the pipes.

After a missing required submission, Argentic forces the result tool by name
by default. If the provider rejects the named choice, Argentic retries with
`required` (`any` for Anthropic Messages) and only the result tool. If the
provider rejects that form, Argentic restores all tools and disables forced
choice for the rest of the attempt. Later corrections use the fallback level
reached in that attempt. A request that delivers steering offers all tools
with automatic selection.

When Anthropic Messages retries a correction with only the result tool, the
shorter tool list changes the prompt-cache prefix. A cache breakpoint on the
tool list moves to the remaining tool.

## Source notes

The SSE framing and call accumulation use ideas from Macro's
`src-tauri/src/ai/openai_compatible.rs`. Effort fallback follows
`src/services/ai/chatCompletionsAdapter.ts` and `providerErrors.ts`.
The reasoning catalog is from `src/shared/ai/reasoningCatalog.json`, with
the resolver adapted from `src-tauri/src/ai/reasoning_catalog.rs`.
Scoped cursors and bounded previews adapt
`src-tauri/src/core/workspace_execution/tool_output.rs`. Capability-relative
reads follow the approach in `src-tauri/src/fs/confined.rs`. The patch parser
and hunk application come from `src-tauri/src/core/workspace_execution/mod.rs`.
Macro and this crate are AGPL-3.0-or-later.

Run `cargo test --locked --all-targets` here. The HTTP fixtures bind
`127.0.0.1`.
