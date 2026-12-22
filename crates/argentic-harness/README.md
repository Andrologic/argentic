# Argentic harness

Run an AgSDL agent against a local or hosted model. The host enables
Argentic with `--argentic-config FILE`. Setup below uses a read-only agent
that reads and submits a short memo. See the [reference](REFERENCE.md) for
configuration, tool arguments, provider behavior and embedding the crate.

The 0.3.x harness uses Argentic module 1.4.0. In Rust, `VERSION` reports
the linked crate version and `MODULE_JSON` describes the direct loop.
The host adapter has its own manifest for the capabilities it provides.
Run `argentic-host --version` to check the versions installed together.

## Try it

### Start a local model

Pick a model that supports tool calls. The example uses a 16,384-token
context window.

- **Ollama.** Start Ollama on port 11434 and run `ollama pull qwen3:8b`.
  Save the following two lines in `Modelfile` and run
  `ollama create argentic-local -f Modelfile`. Check the loaded context
  with `ollama ps` after the first request.
  [Ollama OpenAI compatibility](https://github.com/ollama/ollama/blob/main/docs/api/openai-compatibility.mdx)

  ```text
  FROM qwen3:8b
  PARAMETER num_ctx 16384
  ```

- **LM Studio.** Download a tool-capable model. Run `lms ls` to find its
  model key, then run `lms load <model-key> --context-length 16384
  --identifier argentic-local` and `lms server start --port 1234`.
  Set `baseUrl` below to `http://127.0.0.1:1234/v1`.
  [LM Studio model loading](https://lmstudio.ai/docs/cli/local-models/load)

Match `contextWindowTokens` to the server's loaded context, including
Ollama's effective `num_ctx`. Some endpoints silently truncate history.
Argentic uses the configured value to compact early and leave space for
output. For a small context, lower `maxOutputTokens` as well. If the
prompt itself fills the window, load a larger context. Argentic uses
`mcp_search` when MCP definitions would occupy more than a quarter of the
context window. Set `deferMcpTools: true` to always use search.

### Run a read-only work

Save this configuration as `providers.json`.

```json
{
  "providers": {
    "local": {
      "protocol": "chat-completions",
      "baseUrl": "http://127.0.0.1:11434/v1",
      "models": ["argentic-local"],
      "contextWindowTokens": 16384
    }
  },
  "defaultModel": "local/argentic-local",
  "settings": { "maxOutputTokens": 4096 }
}
```

For GPT OSS in LM Studio, load the model with the identifier
`openai/gpt-oss-20b` and use this `providers.json` instead. The provider
alias `local` is separate from the model's reasoning catalogue.

```json
{
  "providers": {
    "local": {
      "protocol": "openai-responses",
      "baseUrl": "http://127.0.0.1:1234/v1",
      "reasoningCatalog": "lmstudio",
      "models": ["openai/gpt-oss-20b"],
      "contextWindowTokens": 16384
    }
  },
  "defaultModel": "local/openai/gpt-oss-20b",
  "settings": { "maxOutputTokens": 4096 }
}
```

With this provider, use `local/openai/gpt-oss-20b` for `model.name`
in the document below. Set `model.effort` to `medium` to request medium
reasoning.

Save this document as `read.json`.

```json
{
  "contract": "agsdl-0.4.0",
  "id": "read-memo",
  "agents": {
    "reader": {
      "harness": "argentic",
      "model": { "name": "local/argentic-local" },
      "permissions": "read-only",
      "results": { "memo": { "required": true, "mediaType": "text/plain" } }
    }
  },
  "flow": {
    "entry": "read",
    "steps": {
      "read": {
        "type": "agent",
        "agent": "reader",
        "instance": "new",
        "prompt": "Read memo.txt with the read tool. Submit its text as the memo result.",
        "next": []
      }
    }
  }
}
```

Save this host policy as `policy.json`.

```json
{
  "owner": { "projectId": "demo", "planId": "read-memo", "branch": "local" },
  "sourceRevision": "1",
  "permissions": "read-only",
  "readOnly": true
}
```

From the repository root, create the workspace and start the host. Keep the
data directory separate from the workspace.

```sh
mkdir -p workspace
printf '%s\n' 'The memo is ready.' > workspace/memo.txt
cargo run --locked --manifest-path crates/argentic-runtime/Cargo.toml \
  --bin argentic-host -- \
  --data "$PWD/host-data" --workspace "$PWD/workspace" \
  --source "$PWD/read.json" --policy "$PWD/policy.json" \
  --approve-policy "$(shasum -a 256 policy.json | cut -d ' ' -f 1)" \
  --stop-on-exit --argentic-config "$PWD/providers.json"
```

Send one JSON command per line.

```jsonl
{"op":"preflight","entry":{"deliveryId":"entry","messageJson":"{}"}}
{"op":"start","requestId":"demo","entry":{"deliveryId":"entry","messageJson":"{}"}}
```

Use the `receipt.identity.systemStartId` and `source` returned by `start`
in an `inspect` command to check the run verdict. When the run
ends, send `{"op":"quit","approved":[]}`. EOF requests Stop for active runs.
[Host commands](../argentic-runtime/HOST.md#commands)

## Common configurations

- **Code editing and tests.** Grant workspace permissions through the
  document and host policy. The shell requires Bubblewrap on Linux ARM64
  and x86-64, or Seatbelt on macOS ARM64. Use `$ARGENTIC_SCRATCH` for
  reusable build output. Set `settings.shellGit` to `false` on hosts
  where shell jobs only need files or build tools.
- **File tools without shell.** Use read-only permissions to inspect a
  workspace. For direct edits, grant write access to the intended paths
  and deny shell globally.
- **Hosted providers.** Configure the protocol, endpoint, model list and
  `apiKeyEnv` in the host file. Leave the key in the host environment.
  Set `maxTotalTokens` or `maxProviderRequests` to bound one work.
  [Provider reference](REFERENCE.md#providers)
- **Local MCP servers.** Argentic agents can use stdio on Linux ARM64 and
  x86-64 with Bubblewrap, seccomp, pidfds and Landlock, or on macOS ARM64
  with Seatbelt.
  [Local MCP configuration](../argentic-runtime/HOST.md#local-mcp-stdio)

## Direct tools

Use `read`, `list`, `glob` and `grep` to inspect admitted roots.
`write` and `apply_patch` can create parent directories when policy
allows it. Set `root` to select an additional admitted directory.
[Tool reference](REFERENCE.md#direct-tools)

## Security model

The host intersects captured and live permissions. File tools use
confined directory handles. Shell commands run on filtered copies of
readable files, with network access through a host proxy when permitted.
Publication requires fresh policy checks and a writable snapshot.

Path and network restrictions apply to descendants. Shell command-name
and argument rules inspect submitted text on a best-effort basis.
[Sandbox and command rules](REFERENCE.md#shell-sandbox)

Run `cargo test --locked --all-targets` in this crate to test the harness
with local HTTP fixtures. See the [host guide](../argentic-runtime/HOST.md)
for additional runtime commands.
