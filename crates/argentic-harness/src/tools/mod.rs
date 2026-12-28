//! Tools operating on capabilities admitted by the embedding host.

mod mutation;
mod patch;
mod shell;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub use shell::linux::launcher::linux_workspace_command;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub use shell::mcp as linux_mcp;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(crate) use shell::LinuxToolchains;
pub use shell::{preflight as shell_preflight, preflight_network as shell_network_preflight};
pub use shell::{
    qualify_check_resources, shell_network_allowed, shell_read_conflict, ShellCheckError,
    ShellNetwork, ShellOutcome, ShellReadConflict, SHELL_NETWORK_PATTERN,
};

mod confined;
mod edit;
mod guidance;
pub(crate) use guidance::DEFERRED as GUIDANCE_DEFERRED;
pub(crate) mod ignore;
mod output;
#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
mod read_versions_tests;
mod resource;
mod submission;
pub(crate) use output::{
    shell::{ShellCapture, StreamOffsets},
    ModelPage, PublicationReportStore,
};
pub use output::{
    OverflowFile, Page, PublicationFailure, PublicationFailures, PublicationSummary, ToolOutput,
};
pub use resource::{ResourceError, ResourceEvent, ResourceLimits, WorkResources};

use std::{
    fmt::Write as _,
    io::{self, Read},
    panic::AssertUnwindSafe,
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use cap_std::{
    ambient_authority,
    fs::{Dir, File, OpenOptions},
};
use futures::FutureExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    policy::{slash_path, Action, Effect, Policy, ReadPolicy, Zone},
    providers::{ToolCall, ToolDefinition},
};

pub const SKILL: &str = "skill";
pub const SUBMIT_RESULT: &str = "agsdl_submit_result";

pub(crate) fn file_mutation(name: &str) -> bool {
    matches!(name, "write" | "edit" | "apply_patch")
}

const MAX_FILE_BYTES: usize = 8 * 1024 * 1024;
const MAX_SCAN_BYTES: usize = 64 * 1024 * 1024;
const MAX_ENTRIES: usize = 20_000;
const MAX_DEPTH: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Exposure {
    Direct,
}

struct Root {
    path: PathBuf,
    directory: Dir,
}

impl Root {
    fn absolute(&self, relative: &Path) -> PathBuf {
        if relative.as_os_str().is_empty() {
            self.path.clone()
        } else {
            self.path.join(relative)
        }
    }

    fn verify_location(&self, relative: &Path, actual: PathBuf) -> io::Result<()> {
        let expected = self.absolute(relative);
        if actual.as_os_str() != expected.as_os_str() || private_project_path(&self.path, &actual) {
            return Err(denied());
        }
        Ok(())
    }
}

pub struct Registry {
    roots: Vec<Root>,
    policy: Arc<[Policy]>,
    toolbox: Toolbox,
    authorizer: Option<Arc<dyn Authorizer>>,
    approval_prompts: bool,
    extensions: Option<Arc<dyn Extensions>>,
    publication_journal: Option<Arc<dyn PublicationJournal>>,
    shell_staging_directory: Option<PathBuf>,
    work_resources: Option<Arc<WorkResources>>,
    direct_resources: Arc<std::sync::OnceLock<Arc<WorkResources>>>,
    direct_output: Option<Arc<ToolOutput>>,
    shell_network: ShellNetwork,
    repository_credentials: Arc<[String]>,
    root_gates: Vec<Arc<tokio::sync::RwLock<()>>>,
}

/// A host's durable record for one workspace publication at a time.
/// Called from a tracked blocking worker after dispatch is authorized.
#[async_trait::async_trait]
pub trait PublicationJournal: Send + Sync {
    async fn begin(&self, planned_changes: usize) -> Result<(), String>;
    async fn settle(&self, failure: Option<PublicationSummary>) -> Result<(), String>;

    #[doc(hidden)]
    fn after_change(&self, _applied_changes: usize) {}
}

/// Tool schemas, compiled once for registries with the same submission contract.
#[derive(Clone)]
pub struct Toolbox {
    submission: Arc<jsonschema::Validator>,
    definitions: Arc<Vec<ToolDefinition>>,
    writes: bool,
    shell: bool,
}

impl Toolbox {
    pub fn new(submission_schema: Value) -> Result<Self, String> {
        let submission =
            jsonschema::validator_for(&submission_schema).map_err(|e| e.to_string())?;
        let mut definitions = vec![
            file_tool(
                "read",
                "Read UTF-8 files up to 8 MiB. Use list for directories.",
                &["path"],
                json!({
                    "path": {"type":"string","description":"Root-relative file."},
                    "offset": {"type":"integer","minimum":1,"description":"First line (1 by default)."},
                    "line_numbers": {"type":"boolean","description":"Prefix line numbers (default true)."}
                }),
                true,
            ),
            file_tool(
                "list",
                "List readable entries one level deep.",
                &[],
                directory_properties(),
                true,
            ),
            file_tool(
                "glob",
                r"Find paths with *, **, ?, [classes] and {alternates}. Use / between directories and \ to escape.",
                &["pattern"],
                with_properties(
                    directory_properties(),
                    json!({
                        "pattern": {"type":"string","description":"Path-relative glob, e.g. **/*.rs."}
                    }),
                ),
                true,
            ),
            file_tool(
                "grep",
                "Search a directory by regex. Returns path:line:text. Use include to filter files.",
                &["pattern"],
                with_properties(
                    directory_properties(),
                    json!({
                        "pattern": {"type":"string","description":"Rust regex, per line."},
                        "include": {"type":"string","description":"Glob on basename or relative path if it contains /."},
                        "exclude": {"type":"string","description":"Same glob syntax as include. Overrides include."},
                        "ignore_case": {"type":"boolean"},
                        "context": {"type":"integer","minimum":0,"maximum":20,"description":"Lines on each side."}
                    }),
                ),
                true,
            ),
        ];
        definitions.push(ToolDefinition {
            name: SUBMIT_RESULT.into(),
            description:
                "Submit the work result. Correct any validation error in this conversation.".into(),
            parameters: submission_schema,
        });
        Ok(Self {
            submission: Arc::new(submission),
            definitions: Arc::new(definitions),
            writes: false,
            shell: false,
        })
    }

    pub fn with_writes(mut self) -> Self {
        self.writes = true;
        Arc::make_mut(&mut self.definitions).extend([
            file_tool(
                "write",
                "Create or atomically replace a file. Creates parents. If changed since read, reread then merge.",
                &["path", "content"],
                json!({
                    "path": {"type":"string"},
                    "content": {"type":"string"}
                }),
                false,
            ),
            file_tool(
                "edit",
                "Replace one unique block. Falls back to whole lines with different edge whitespace.",
                &["path", "old_text", "new_text"],
                json!({
                    "path": {"type":"string"},
                    "old_text": {"type":"string","description":"Text without read's line prefixes."},
                    "new_text": {"type":"string"},
                    "replace_all": {"type":"boolean","description":"Replace all exact matches."}
                }),
                false,
            ),
            file_tool(
                "apply_patch",
                &format!(
                    "Add/Update/Delete File, Move to. One block with both boundary lines:\n{}",
                    patch::EXAMPLE
                ),
                &["patch_text"],
                json!({"patch_text":{"type":"string"}}),
                false,
            ),
        ]);
        self
    }

    pub fn with_shell(mut self) -> Self {
        self.shell = true;
        Arc::make_mut(&mut self.definitions).push(ToolDefinition {
            name: "shell".into(),
            description: format!("{} {}", if cfg!(target_os = "macos") {
                "Run Bash with the staged workspace as the current directory. Additional roots are in ARGENTIC_DIRECTORY_<index>."
            } else {
                "Run Bash in a sandbox with a workspace copy at /workspace and additional roots under /directories. Only a filtered checkout notice confirms HEAD and index data. Git metadata changes never publish."
            }, "Ignored build and dependency paths such as node_modules and .venv start absent and generated writes there are discarded and reported. Use $ARGENTIC_SCRATCH when available for reusable build output. Scratch never publishes. Output is capped."),
            parameters: json!({"type":"object","required":["command"],"additionalProperties":false,
                "properties":{"command":{"type":"string"},"timeout_ms":{"type":"integer","minimum":1,"maximum":300000}}}),
        });
        self
    }
}

fn directory_properties() -> Value {
    json!({
        "path": {"type":"string","description":"Directory (default .)."},
        "include_ignored": {"type":"boolean","description":"Include ignored, hidden and generated paths."}
    })
}

fn with_properties(mut properties: Value, extra: Value) -> Value {
    if let (Some(properties), Value::Object(extra)) = (properties.as_object_mut(), extra) {
        properties.extend(extra);
    }
    properties
}

fn file_tool(
    name: &str,
    description: &str,
    required: &[&str],
    mut properties: Value,
    paginated: bool,
) -> ToolDefinition {
    properties["root"] = json!({"type":"integer","minimum":0,"default":0});
    if paginated {
        properties["cursor"] = json!({"type":"string","description":"Same query's next_cursor."});
        properties["limit"] = json!({"type":"integer","minimum":1,"maximum":2000});
    }
    ToolDefinition {
        name: name.into(),
        description: description.into(),
        parameters: json!({"type":"object","required":required,"properties":properties,"additionalProperties":false}),
    }
}

/// An approval belongs to this tool call and this action only.
#[derive(Clone, Copy, Debug)]
pub enum Approval<'a> {
    Read(&'a Path),
    Write(&'a Path),
    Shell(&'a str),
    Delegate,
    Network(&'a str),
}

/// The reviewer who actually approved this exact action.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ApprovalSource {
    Person,
    Model,
}

#[derive(Clone, Copy, Debug)]
pub struct DispatchAction<'a> {
    pub action: Approval<'a>,
    pub approved_by: Option<ApprovalSource>,
}

/// Holds the current policy steady until the worker finishes its protected I/O.
pub struct DispatchPolicy {
    _guard: Box<dyn Send + Sync>,
    policy: Option<Policy>,
    read_only: bool,
    read_approval_required: bool,
}

pub(crate) const READ_APPROVAL_REQUIRED: &str = "Read requires approval under the current policy";

impl DispatchPolicy {
    pub fn new(guard: impl Send + Sync + 'static) -> Self {
        Self {
            _guard: Box::new(guard),
            policy: None,
            read_only: false,
            read_approval_required: false,
        }
    }

    pub fn with_policy(mut self, policy: Policy, read_only: bool) -> Self {
        self.policy = Some(policy);
        self.read_only = read_only;
        self
    }

    /// Require approval for this read before trusting the accompanying lease.
    pub fn require_read_approval(mut self) -> Self {
        self.read_approval_required = true;
        self
    }
}

#[async_trait::async_trait]
pub trait Authorizer: Send + Sync {
    async fn approve(
        &self,
        call: &ToolCall,
        action: Approval<'_>,
        cancel: &CancellationToken,
    ) -> Result<bool, String>;

    fn can_prompt(&self) -> bool {
        true
    }

    async fn approval_source(
        &self,
        call: &ToolCall,
        action: Approval<'_>,
        cancel: &CancellationToken,
    ) -> Result<Option<ApprovalSource>, String> {
        self.approve(call, action, cancel)
            .await
            .map(|allowed| allowed.then_some(ApprovalSource::Person))
    }

    /// Recheck file and shell actions after tool locks are held. Include the
    /// exact approval source for each action prompted under the captured policy.
    async fn revalidate_dispatch(
        &self,
        call: &ToolCall,
        actions: &[DispatchAction<'_>],
    ) -> Result<DispatchPolicy, String> {
        if actions
            .iter()
            .all(|action| matches!(action.action, Approval::Read(_) | Approval::Write(_)))
        {
            let actions: Vec<_> = actions.iter().map(|action| action.action).collect();
            return self
                .revalidate_files(call, &actions)
                .await
                .map(DispatchPolicy::new);
        }
        Ok(DispatchPolicy::new(()))
    }

    /// Compatibility hook for embedders that already revalidate file dispatch.
    async fn revalidate_files(
        &self,
        _call: &ToolCall,
        _actions: &[Approval<'_>],
    ) -> Result<Box<dyn Send + Sync>, String> {
        Ok(Box::new(()))
    }
}

/// Per-work tools supplied by the embedding host.
#[async_trait::async_trait]
pub trait Extensions: Send + Sync {
    /// Prepare this work's tools before the provider sees their definitions.
    /// Stop signals `cancel` and drops the future when the grace period
    /// expires. Yield while waiting for I/O and release resources on drop.
    async fn prepare(&self, _cancel: &CancellationToken) -> Result<(), String> {
        Ok(())
    }

    fn definitions(&self) -> Vec<ToolDefinition> {
        Vec::new()
    }

    /// Definitions can change after executing a tool during this work.
    fn definitions_change_between_turns(&self) -> bool {
        false
    }

    /// A stable revision lets the harness reuse dynamic definitions and their sizes.
    /// Return a new revision before advertising any changed definitions.
    fn definition_revision(&self) -> Option<u64> {
        None
    }

    /// Use `output` to bound responses and charge overflow files to this work.
    async fn execute(
        &self,
        call: &ToolCall,
        cancel: &CancellationToken,
        output: &ToolOutput,
    ) -> Result<Page, String>;
}

impl Registry {
    /// Root zero is the workspace. Further roots must be authorized and
    /// supplied by the host. The schema covers the submission envelope
    /// (results, choice and instructions for the current step).
    pub fn new(
        roots: &[PathBuf],
        policy: ReadPolicy,
        submission_schema: Value,
    ) -> Result<Self, String> {
        let roots = roots
            .iter()
            .map(|path| {
                let path = path.canonicalize()?;
                let directory = Dir::open_ambient_dir(&path, ambient_authority())?;
                Ok((path, directory))
            })
            .collect::<io::Result<_>>()
            .map_err(|e| e.to_string())?;
        Self::with_open_roots(roots, vec![policy], submission_schema)
    }

    /// Use directory handles already authenticated by the embedding host.
    /// Each independent read ceiling must allow the path.
    pub fn with_open_roots(
        roots: Vec<(PathBuf, Dir)>,
        policy: Vec<ReadPolicy>,
        submission_schema: Value,
    ) -> Result<Self, String> {
        if roots.is_empty() || policy.is_empty() {
            return Err("At least one workspace root and read ceiling are required".into());
        }
        Self::with_toolbox(roots, policy.into(), Toolbox::new(submission_schema)?)
    }

    /// Combine reusable definitions with the handles and ceilings for this work.
    pub fn with_toolbox(
        roots: Vec<(PathBuf, Dir)>,
        policy: Arc<[ReadPolicy]>,
        toolbox: Toolbox,
    ) -> Result<Self, String> {
        if roots.is_empty() || policy.is_empty() {
            return Err("At least one workspace root and read ceiling are required".into());
        }
        let root_gates = roots
            .iter()
            .map(|(path, _)| workspace_gate(path))
            .collect::<Result<_, _>>()?;
        let roots = roots
            .into_iter()
            .map(|(path, directory)| Root { path, directory })
            .collect();
        Ok(Self {
            roots,
            policy,
            toolbox,
            authorizer: None,
            approval_prompts: true,
            extensions: None,
            publication_journal: None,
            shell_staging_directory: None,
            work_resources: None,
            direct_resources: Arc::default(),
            direct_output: None,
            shell_network: ShellNetwork::default(),
            repository_credentials: Arc::default(),
            root_gates,
        })
    }

    pub fn with_extensions(
        mut self,
        definitions: Vec<ToolDefinition>,
        tools: Arc<dyn Extensions>,
    ) -> Result<Self, String> {
        for definition in definitions {
            if self
                .toolbox
                .definitions
                .iter()
                .any(|tool| tool.name == definition.name)
            {
                return Err("Duplicate tool name".into());
            }
            Arc::make_mut(&mut self.toolbox.definitions).push(definition);
        }
        self.extensions = Some(tools);
        Ok(self)
    }

    pub fn with_writes(mut self) -> Self {
        self.toolbox = self.toolbox.with_writes();
        self
    }

    /// Track displayed file ranges and versions across sequential `read_tool`
    /// calls from one external agent work. A partial, redacted or stale read
    /// cannot authorize a whole-file replacement. Use a fresh registry per work.
    pub fn with_direct_read_tracking(mut self, credential: Option<&str>) -> Self {
        self.direct_output = Some(Arc::new(ToolOutput::for_direct_calls(credential)));
        self
    }

    pub fn with_publication_journal(mut self, journal: Arc<dyn PublicationJournal>) -> Self {
        self.publication_journal = Some(journal);
        self
    }

    pub fn with_shell(mut self) -> Self {
        self.toolbox = self.toolbox.with_shell();
        self
    }

    pub fn with_shell_network(mut self, mode: ShellNetwork) -> Self {
        self.shell_network = mode;
        self
    }

    /// Use a host-owned staging directory, typically on a quota-limited volume.
    pub fn with_shell_staging_directory(mut self, directory: PathBuf) -> Self {
        self.shell_staging_directory = Some(directory);
        self
    }

    /// Share accounting with local MCP for this work. Use a fresh value for
    /// each work that owns both the registry and its MCP sessions.
    pub fn with_work_resources(mut self, resources: Arc<WorkResources>) -> Self {
        self.work_resources = Some(resources);
        self
    }

    pub(crate) fn work_resources(&self) -> Option<Arc<WorkResources>> {
        self.work_resources.clone()
    }

    fn direct_resources(&self, settings: &crate::config::Settings) -> Arc<WorkResources> {
        self.work_resources().unwrap_or_else(|| {
            self.direct_resources
                .get_or_init(|| Arc::new(WorkResources::new(settings)))
                .clone()
        })
    }

    pub fn with_authorizer(mut self, authorizer: Arc<dyn Authorizer>) -> Self {
        self.authorizer = Some(authorizer);
        self
    }

    /// Also screen automatically discovered repository data for credentials
    /// held by the embedding host (for example its approval reviewer).
    pub fn with_repository_credentials(mut self, values: &[&str]) -> Self {
        self.repository_credentials = values.iter().map(|s| s.to_string()).collect();
        self
    }

    fn screened(&self, output: &ToolOutput, text: &str) -> bool {
        output
            .credential
            .iter()
            .map(AsRef::as_ref)
            .chain(self.repository_credentials.iter().map(String::as_str))
            .any(|key| crate::providers::contains_credential(text, key))
    }

    pub(crate) fn has_authorizer(&self) -> bool {
        self.approval_prompts
            && self
                .authorizer
                .as_ref()
                .is_some_and(|authorizer| authorizer.can_prompt())
    }

    pub(crate) fn parallel_read(&self, call: &ToolCall) -> bool {
        if !matches!(call.name.as_str(), "read" | "list" | "glob" | "grep") {
            return false;
        }
        self.read_arguments(call).is_ok_and(|(args, path)| {
            let root = &self.roots[args.root];
            self.path_effect(root, Action::Read, &root.absolute(&path)) == Effect::Allow
        })
    }

    fn read_arguments(&self, call: &ToolCall) -> Result<(Arguments, PathBuf), String> {
        // The shared decoder also knows fields belonging to the other read tools.
        // Check the advertised keys before an irrelevant option can be ignored.
        let name = call.name.as_str();
        let definition = self
            .tool_definitions()
            .iter()
            .find(|tool| tool.name == name)
            .ok_or("Unknown read tool")?;
        let properties = &definition.parameters["properties"];
        let usage = match name {
            "read" => "Use path for a file, offset for the first line (starts at 1).",
            "grep" => {
                "Use pattern for the regex, path for a directory and include for a file glob."
            }
            "glob" => "Use pattern for the glob and path for a directory.",
            _ => "Use path for a directory or {} for the workspace root.",
        };
        let invalid = || format!("Invalid {name} arguments. {usage}");
        let value = crate::json::value(&call.arguments).map_err(|_| invalid())?;
        let fields = value.as_object().ok_or_else(invalid)?;
        for (key, value) in fields {
            if properties.get(key).is_none() {
                let hint = match key.as_str() {
                    "next_cursor" | "offset" => "Pass next_cursor as cursor with the same query.",
                    "glob" if name == "grep" => "Use include instead of glob.",
                    "file_path" | "filePath" => "Use path for the file or directory.",
                    _ => "Use only the fields in the tool schema.",
                };
                let key = &key[..key.floor_char_boundary(64)];
                return Err(format!("{name}: unsupported field {key:?}. {hint}"));
            }
            if value.is_null() {
                return Err(format!("{name}: {key} cannot be null. {usage}"));
            }
        }
        let args: Arguments = serde_json::from_value(value).map_err(|_| invalid())?;
        if args.limit.is_some_and(|limit| !(1..=2000).contains(&limit)) {
            return Err(format!("{name} limit must be between 1 and 2000."));
        }
        if name == "read" && args.path.is_none() {
            return Err(invalid());
        }
        if args.root >= self.roots.len() {
            return Err("Unknown workspace root".into());
        }
        let path = model_path(args.path.as_deref().unwrap_or(".")).map_err(|e| e.to_string())?;
        Ok((args, path))
    }

    fn path_effect(&self, root: &Root, action: Action, path: &Path) -> Effect {
        if private_project_path(&root.path, path) {
            return Effect::Deny;
        }
        self.captured_path_effect(action, path)
    }

    fn captured_path_effect(&self, action: Action, path: &Path) -> Effect {
        self.path_effect_with(&[], action, path)
    }

    fn path_effect_with(&self, live: &[Policy], action: Action, path: &Path) -> Effect {
        Policy::file_effect(
            self.policy.iter().chain(live),
            action,
            path,
            self.base_zone(path),
        )
    }

    fn live_path_effect(
        &self,
        policy: &DispatchPolicy,
        root: &Root,
        action: Action,
        path: &Path,
    ) -> Effect {
        if action == Action::Write && policy.read_only || private_project_path(&root.path, path) {
            return Effect::Deny;
        }
        self.path_effect_with(policy.policy.as_slice(), action, path)
    }

    fn base_zone(&self, path: &Path) -> Zone {
        if path.starts_with(&self.roots[0].path) {
            Zone::Workspace
        } else {
            Zone::Outside
        }
    }

    async fn authorize(
        &self,
        effect: Effect,
        call: &ToolCall,
        action: Approval<'_>,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        self.authorize_action(effect, call, action, cancel)
            .await
            .map(|_| ())
    }

    async fn authorize_action<'a>(
        &self,
        effect: Effect,
        call: &ToolCall,
        action: Approval<'a>,
        cancel: &CancellationToken,
    ) -> Result<DispatchAction<'a>, String> {
        check_cancel(cancel).map_err(|error| error.to_string())?;
        let approved_by = match (effect, &self.authorizer) {
            (Effect::Ask, Some(authorizer)) if self.approval_prompts => {
                authorizer.approval_source(call, action, cancel).await?
            }
            _ => None,
        };
        if effect != Effect::Allow && approved_by.is_none() {
            let action = match action {
                Approval::Read(_) => "Read",
                Approval::Write(_) => "Write",
                Approval::Shell(_) => "Shell",
                Approval::Delegate => "Delegation",
                Approval::Network(_) => "Network",
            };
            return Err(format!("{action} permission denied"));
        }
        check_cancel(cancel).map_err(|error| error.to_string())?;
        Ok(DispatchAction {
            action,
            approved_by,
        })
    }

    async fn lock_dispatch(
        &self,
        call: &ToolCall,
        actions: &[DispatchAction<'_>],
        cancel: &CancellationToken,
    ) -> Result<DispatchPolicy, String> {
        let Some(authorizer) = &self.authorizer else {
            return Ok(DispatchPolicy::new(()));
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("Tool cancelled".into()),
            result = authorizer.revalidate_dispatch(call, actions) => result,
        }
    }

    fn delegation_effect(&self) -> Effect {
        self.policy
            .iter()
            .map(|policy| policy.decide(Action::Delegate, "", Zone::Workspace))
            .max()
            .unwrap_or(Effect::Deny)
    }

    pub(crate) fn may_delegate(&self) -> bool {
        match self.delegation_effect() {
            Effect::Allow => true,
            Effect::Ask => self.has_authorizer(),
            Effect::Deny => false,
        }
    }

    pub(crate) async fn authorize_delegate(
        &self,
        call: &ToolCall,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        self.authorize(self.delegation_effect(), call, Approval::Delegate, cancel)
            .await
    }

    pub(crate) fn read_only_child(&self) -> Result<Self, String> {
        let roots = self
            .roots
            .iter()
            .map(|root| {
                Ok((
                    root.path.clone(),
                    root.directory.try_clone().map_err(|e| e.to_string())?,
                ))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let child_policy = Policy::compile_rules(
            &self.roots[0].path,
            None,
            Some(crate::policy::Preset::ReadOnly),
            Some(false),
            &[],
        )?
        .with_directories(
            roots
                .iter()
                .skip(1)
                .map(|(path, _)| (path.clone(), Zone::ReadDirectory))
                .collect(),
        );
        let mut policies = self.policy.to_vec();
        policies.push(child_policy);
        let mut registry = Self::with_open_roots(roots, policies, json!(false))?;
        registry.authorizer = self.authorizer.clone();
        registry.repository_credentials = self.repository_credentials.clone();
        registry.approval_prompts = false;
        Arc::make_mut(&mut registry.toolbox.definitions).retain(|tool| tool.name != SUBMIT_RESULT);
        Ok(registry)
    }

    pub fn definitions(&self) -> impl Iterator<Item = (Exposure, &ToolDefinition)> {
        self.tool_definitions()
            .iter()
            .map(|def| (Exposure::Direct, def))
    }

    pub(crate) fn tool_definitions(&self) -> &[ToolDefinition] {
        &self.toolbox.definitions
    }

    pub(crate) fn shell_enabled(&self) -> bool {
        self.toolbox.shell
    }

    pub(crate) async fn prepare_extensions(
        &self,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        if let Some(tools) = &self.extensions {
            AssertUnwindSafe(async { tools.prepare(cancel).await })
                .catch_unwind()
                .await
                .map_err(|_| "Extension preparation panicked".to_owned())??;
        }
        Ok(())
    }

    pub(crate) fn extension_definitions(&self) -> Vec<ToolDefinition> {
        self.extensions
            .as_ref()
            .map_or_else(Vec::new, |tools| tools.definitions())
    }

    pub(crate) fn extension_definitions_change_between_turns(&self) -> bool {
        self.extensions
            .as_ref()
            .is_some_and(|tools| tools.definitions_change_between_turns())
    }

    pub(crate) fn extension_definition_revision(&self) -> Option<u64> {
        self.extensions.as_ref()?.definition_revision()
    }

    pub fn validate_submission(&self, arguments: &str) -> Result<Value, String> {
        submission::validate(&self.toolbox.submission, arguments)
    }

    pub async fn read_tool(
        self: &Arc<Self>,
        call: ToolCall,
        cancel: CancellationToken,
    ) -> Result<Page, String> {
        let tracker = TaskTracker::new();
        let settings = crate::config::Settings::default();
        let mut output = self.direct_output.as_deref().cloned().unwrap_or_default();
        if self.toolbox.shell && file_mutation(&call.name) {
            output = output.with_work_resources(self.direct_resources(&settings));
        }
        let output = self
            .execute(call, cancel, &tracker, &output, &settings)
            .await;
        tracker.close();
        tracker.wait().await;
        output
    }

    /// Read startup context only when the policy permits it without a prompt.
    pub async fn read_tool_unprompted(
        self: &Arc<Self>,
        call: ToolCall,
        cancel: CancellationToken,
    ) -> Result<Page, String> {
        if call.name != "read" {
            return Err("Expected a file read".into());
        }
        let tracker = TaskTracker::new();
        let output = self
            .execute_read(call, cancel, &tracker, &ToolOutput::default(), false)
            .await
            .map(|result| result.page);
        tracker.close();
        tracker.wait().await;
        output
    }

    /// List visible names in root zero under the supplied live policy lease.
    pub async fn workspace_names(
        self: &Arc<Self>,
        policy: DispatchPolicy,
        cancel: &CancellationToken,
    ) -> Result<Option<Vec<String>>, String> {
        let root = &self.roots[0];
        if self.live_path_effect(&policy, root, Action::Read, &root.path) != Effect::Allow {
            return Ok(None);
        }
        let registry = self.clone();
        let cancel = cancel.clone();
        tokio::task::spawn_blocking(move || {
            let scan = registry
                .scan(
                    &registry.roots[0],
                    Path::new(""),
                    &Search::List,
                    false,
                    &cancel,
                    &policy,
                )
                .map_err(|error| error.to_string())?;
            // Omit the overview if the scan or its ignore rules were incomplete.
            if !scan.notice.is_empty() {
                return Ok(None);
            }
            let mut names: Vec<_> = scan
                .results
                .records
                .into_iter()
                .map(|record| record.0)
                .collect();
            names.sort_unstable();
            Ok(Some(names))
        })
        .await
        .map_err(|error| error.to_string())?
    }

    pub(crate) async fn execute(
        self: &Arc<Self>,
        call: ToolCall,
        cancel: CancellationToken,
        tracker: &TaskTracker,
        output: &ToolOutput,
        settings: &crate::config::Settings,
    ) -> Result<Page, String> {
        self.execute_for_turn(call, cancel, tracker, output, settings)
            .await
            .map(|result| result.page)
    }

    pub(crate) async fn execute_for_turn(
        self: &Arc<Self>,
        call: ToolCall,
        cancel: CancellationToken,
        tracker: &TaskTracker,
        output: &ToolOutput,
        settings: &crate::config::Settings,
    ) -> Result<ModelPage, String> {
        if call.name == "shell" {
            return self.shell(call, cancel, tracker, output, settings).await;
        }
        if file_mutation(&call.name) {
            return self
                .mutate(call, cancel, tracker, output)
                .await
                .map(Into::into);
        }
        if !matches!(call.name.as_str(), "read" | "list" | "glob" | "grep") {
            check_cancel(&cancel).map_err(|error| error.to_string())?;
            if let Some(tools) = &self.extensions {
                return tools.execute(&call, &cancel, output).await.map(Into::into);
            }
            return Err("Unknown tool".into());
        }
        self.execute_read(call, cancel, tracker, output, true).await
    }

    pub(crate) async fn execute_read(
        self: &Arc<Self>,
        call: ToolCall,
        cancel: CancellationToken,
        tracker: &TaskTracker,
        output: &ToolOutput,
        may_prompt: bool,
    ) -> Result<ModelPage, String> {
        let (args, path) = self.read_arguments(&call)?;
        let root = &self.roots[args.root];
        let absolute = root.absolute(&path);
        let effect = self.path_effect(root, Action::Read, &absolute);
        if !may_prompt && effect != Effect::Allow {
            return Err("Read permission denied".into());
        }
        let mut action = self
            .authorize_action(effect, &call, Approval::Read(&absolute), &cancel)
            .await?;
        let mut policy = self.lock_dispatch(&call, &[action], &cancel).await?;
        let current = |policy: &DispatchPolicy| {
            let effect = self.live_path_effect(policy, root, Action::Read, &absolute);
            if policy.read_approval_required {
                effect.max(Effect::Ask)
            } else {
                effect
            }
        };
        if action.approved_by.is_none() && current(&policy) == Effect::Ask {
            if !may_prompt {
                return Err(READ_APPROVAL_REQUIRED.into());
            }
            // Approval can wait for a person and acquire its own policy lease.
            drop(policy);
            action = self
                .authorize_action(Effect::Ask, &call, action.action, &cancel)
                .await?;
            policy = self.lock_dispatch(&call, &[action], &cancel).await?;
        }
        match current(&policy) {
            Effect::Allow => {}
            Effect::Ask if action.approved_by.is_some() => {}
            _ => return Err("Read permission denied".into()),
        }
        let registry = self.clone();
        let output = output.clone();
        tracker
            .spawn_blocking(move || {
                let index = args.root;
                let page = registry.read_sync(&call, args, &path, &cancel, &policy, &output)?;
                let mut result = ModelPage::from(page);
                if registry.toolbox.shell && call.name == "read" {
                    // Track the requested name only, never a resolved link target.
                    result.read_path = Some((index, path));
                }
                Ok(result)
            })
            .await
            .map_err(|e| e.to_string())?
    }

    async fn mutate(
        self: &Arc<Self>,
        call: ToolCall,
        cancel: CancellationToken,
        tracker: &TaskTracker,
        output: &ToolOutput,
    ) -> Result<Page, String> {
        if !self.toolbox.writes {
            return Err("Mutation tools are disabled".into());
        }
        let (index, mutation) = mutation::Mutation::parse(&call.name, &call.arguments)?;
        let root = self.roots.get(index).ok_or("Unknown workspace root")?;
        let mut requests = Vec::new();
        let mut locks = std::collections::BTreeSet::new();
        let registry = self.clone();
        let planning_cancel = cancel.clone();
        let (
            mutation,
            mutation::MutationRequests {
                directories,
                actions,
            },
        ) = tracker
            .spawn_blocking(move || {
                let root = &registry.roots[index];
                let requests = mutation.requests(root, &planning_cancel, |path, action| {
                    registry.path_effect(root, action, &root.path.join(path)) == Effect::Deny
                })?;
                Ok::<_, String>((mutation, requests))
            })
            .await
            .map_err(|error| error.to_string())??;
        for (path, action) in actions {
            let absolute = root.path.join(path);
            let effect = self.path_effect(root, action, &absolute);
            if effect == Effect::Deny {
                return Err(format!("{action:?} permission denied"));
            }
            if action == Action::Write {
                locks.insert(absolute.clone());
            }
            requests.push((absolute, action, effect));
        }
        let mut approvals = Vec::with_capacity(requests.len());
        for (path, action, effect) in &requests {
            let action = match action {
                Action::Read => Approval::Read(path),
                Action::Write => Approval::Write(path),
                _ => unreachable!("mutation requested a non-file action"),
            };
            approvals.push(
                self.authorize_action(*effect, &call, action, &cancel)
                    .await?,
            );
        }
        let workspace = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err("Mutation cancelled".into()),
            guard = self.root_gates[index].clone().read_owned() => guard,
        };
        let guards = mutation::lock_paths(locks, &cancel).await?;
        let policy = self.lock_dispatch(&call, &approvals, &cancel).await?;
        for approval in &approvals {
            let (action, path) = match approval.action {
                Approval::Read(path) => (Action::Read, path),
                Approval::Write(path) => (Action::Write, path),
                _ => unreachable!("mutation requested a non-file action"),
            };
            match self.live_path_effect(&policy, root, action, path) {
                Effect::Allow => {}
                Effect::Ask if approval.approved_by.is_some() => {}
                Effect::Ask => {
                    return Err(format!(
                        "{action:?} requires approval under the current policy"
                    ))
                }
                Effect::Deny => return Err(format!("{action:?} permission denied")),
            }
        }
        let registry = self.clone();
        let output = output.clone();
        tracker
            .spawn_blocking(move || {
                let (_guards, _workspace) = (guards, workspace);
                let text = mutation.run(
                    (index, &registry),
                    directories,
                    &cancel,
                    &output,
                    &policy,
                    |error| output.publication_error(&call.id, error),
                )?;
                output
                    .paginate(&text, &call.id, None, None)
                    .map_err(|error| error.to_string())
            })
            .await
            .map_err(|error| error.to_string())?
    }

    fn read_sync(
        &self,
        call: &ToolCall,
        args: Arguments,
        path: &Path,
        cancel: &CancellationToken,
        policy: &DispatchPolicy,
        output: &ToolOutput,
    ) -> Result<Page, String> {
        let root = &self.roots[args.root];
        let scope = json!([
            call.name,
            args.root,
            args.path,
            args.pattern,
            args.include_ignored,
            args.include,
            args.exclude,
            args.ignore_case,
            args.context,
            args.offset,
            args.line_numbers
        ])
        .to_string();
        let mut grep_lines = None;
        let mut read_size = None;
        let mut observation = None;
        let (text, numbers, notice) = if call.name == "read" {
            let offset = args.offset.unwrap_or(1);
            if offset == 0 {
                return Err("read offset starts at 1".into());
            }
            let file = confined::file(&root.directory, path);
            let (resolved, mut file) = match file {
                Ok(file) => (path.to_path_buf(), file),
                Err(_) => {
                    let (resolved, is_dir) = self.resolve_read(root, path, policy)?;
                    if is_dir {
                        return Err(
                            "read expects a file. Use list with this path to read the directory."
                                .into(),
                        );
                    }
                    let file =
                        confined::file(&root.directory, &resolved).map_err(|e| e.to_string())?;
                    (resolved, file)
                }
            };
            // Read-only delegates share output budgets, but cannot refresh a parent's view.
            let tracked = output
                .read_versions
                .as_ref()
                .filter(|_| self.toolbox.writes);
            let before = tracked
                .map(|versions| file.metadata().map(|metadata| (versions, metadata)))
                .transpose()
                .map_err(|error| error.to_string())?;
            match self
                .read_open_file(root, &resolved, &mut file, cancel, &mut 0, usize::MAX)
                .map_err(|error| error.to_string())?
            {
                TextFile::Text(text, capped) => {
                    read_size = Some(if capped {
                        file.metadata().map_err(|error| error.to_string())?.len()
                    } else {
                        text.len() as u64
                    });
                    let start = if offset == 1 {
                        0
                    } else {
                        text.match_indices('\n')
                            .nth(offset - 2)
                            .map_or(text.len(), |(index, _)| index + 1)
                    };
                    let past_end = offset > 1 && start == text.len();
                    if let Some((versions, before)) = before {
                        let after = file.metadata().map_err(|error| error.to_string())?;
                        if !mutation::same_file(&before, &after)
                            .map_err(|error| error.to_string())?
                        {
                            return Err("File changed during read. Read it again.".into());
                        }
                        // Cursors advance through normalized text. Keep offsets in
                        // those same units, including across independent line reads.
                        let prefix = start - text[..start].matches("\r\n").count();
                        observation = Some((
                            versions,
                            root.absolute(&resolved),
                            before,
                            prefix,
                            capped || past_end,
                        ));
                    }
                    let notice = if capped && past_end {
                        "[Read offset is past the 8 MiB file limit.]"
                    } else if capped {
                        "[Read truncated at the 8 MiB file limit.]"
                    } else if past_end {
                        "[Read offset is past the end of the file.]"
                    } else {
                        ""
                    };
                    (
                        text[start..].replace("\r\n", "\n"),
                        args.line_numbers.unwrap_or(true).then_some(offset),
                        notice.into(),
                    )
                }
                TextFile::Image => (
                    "[Image file. Read only displays UTF-8 text.]".into(),
                    None,
                    String::new(),
                ),
                TextFile::Binary => (
                    "[Binary or non-UTF-8 file. Read only displays UTF-8 text.]".into(),
                    None,
                    String::new(),
                ),
                TextFile::TooLarge | TextFile::ScanLimit => {
                    unreachable!("read does not use a search budget")
                }
            }
        } else {
            let search = Search::compile(&call.name, &args)?;
            let scan = self
                .scan(root, path, &search, args.include_ignored, cancel, policy)
                .map_err(|error| error.to_string())?;
            if matches!(search, Search::Grep(_)) {
                grep_lines = Some(scan.results.records.len());
            }
            (
                scan.results
                    .render(cancel)
                    .map_err(|error| error.to_string())?,
                None,
                scan.notice,
            )
        };
        check_cancel(cancel).map_err(|error| error.to_string())?;
        let rendered = output
            .paginate_file(
                &text,
                &scope,
                &args,
                output::FilePreview {
                    first_line: numbers,
                    read_size,
                    grep_lines,
                    notice: &notice,
                },
            )
            .map_err(|error| error.to_string())?;
        // A rejected cursor must not make an unseen revision current.
        if let Some((versions, path, metadata, prefix, incomplete)) = observation {
            let shown = prefix + rendered.shown.start..prefix + rendered.shown.end;
            // Neither the file cap nor an out-of-range offset shows EOF.
            let total = prefix + text.len() + usize::from(incomplete);
            versions
                .record(path, metadata, args.cursor.is_some(), shown, total)
                .map_err(|error| error.to_string())?;
        }
        if self.toolbox.writes {
            let directory = if call.name == "read" {
                path.parent().unwrap_or(Path::new(""))
            } else {
                path
            };
            self.observe_directory(args.root, directory, policy, output);
        }
        Ok(rendered.page)
    }

    fn read_open_file(
        &self,
        root: &Root,
        path: &Path,
        file: &mut File,
        cancel: &CancellationToken,
        bytes_read: &mut usize,
        limit: usize,
    ) -> io::Result<TextFile> {
        root.verify_location(path, confined::location(file)?)?;
        let text = probe_text(file, cancel, bytes_read, limit)?;
        root.verify_location(path, confined::location(file)?)?;
        Ok(text)
    }

    fn resolve_read(
        &self,
        root: &Root,
        path: &Path,
        policy: &DispatchPolicy,
    ) -> Result<(PathBuf, bool), String> {
        // Traversal grants nothing. Approval for the requested spelling does
        // not extend to an inferred target behind a link.
        confined::resolve_links(root, path, None, |target| {
            target == path
                || self.live_path_effect(policy, root, Action::Read, &root.absolute(target))
                    == Effect::Allow
        })
        .map_err(|error| error.to_string())
    }

    fn scan(
        &self,
        root: &Root,
        path: &Path,
        search: &Search,
        include_ignored: bool,
        cancel: &CancellationToken,
        policy: &DispatchPolicy,
    ) -> io::Result<ScanResult> {
        let (start, directory) = match confined::directory(&root.directory, path) {
            Ok(directory) => (path.to_path_buf(), directory),
            Err(_) => {
                let (resolved, is_dir) = self
                    .resolve_read(root, path, policy)
                    .map_err(io::Error::other)?;
                if !is_dir {
                    return Err(io::Error::other(match search {
                        Search::Grep(_) => "grep path must be a directory. Use its parent as path and the file name as include.",
                        Search::List | Search::Glob(_) => "path must be a directory. Use read for a file.",
                    }));
                }
                let directory = confined::directory(&root.directory, &resolved)?;
                (resolved, directory)
            }
        };
        root.verify_location(&start, confined::location(&directory)?)?;
        let mut stack = vec![(start.clone(), directory.entries()?, directory)];
        let mut ignore_files =
            ignore::IgnoreFiles::new(self, root, policy.policy.as_slice(), cancel);
        let mut rules = Vec::new();
        let mut match_budget = ignore::MatchBudget::default();
        if !include_ignored {
            // Explicit search roots start their own ignore scope.
            rules.push(ignore_files.load(&start, None)?);
        }
        let recursive = !matches!(search, Search::List);
        let mut results = ScanResults::default();
        let mut entries = 0;
        let mut bytes_read = 0;
        let mut oversized = 0;
        let mut deep = 0;
        let mut generated = SkippedPaths::default();
        let mut stopped = None;
        while let Some((parent, iter, directory)) = stack.last_mut() {
            check_cancel(cancel)?;
            let entry = iter.next();
            root.verify_location(parent, confined::location(directory)?)?;
            let Some(entry) = entry else {
                stack.pop();
                rules.pop();
                continue;
            };
            entries += 1;
            if entries > MAX_ENTRIES {
                stopped = Some(("20,000-entry scan limit", "entry"));
                break;
            }
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Ok(component) = relative_path(name) else {
                continue;
            };
            let child = parent.join(component);
            let relative = child.strip_prefix(&start).map_err(io::Error::other)?;
            let requested = path.join(relative);
            let allowed = |entry: &Path| {
                self.live_path_effect(policy, root, Action::Read, &root.absolute(entry))
                    == Effect::Allow
            };
            // A directory alias may have stricter rules than its resolved target.
            if !allowed(&child)
                || (requested.as_os_str() != child.as_os_str() && !allowed(&requested))
            {
                continue;
            }
            let kind = entry.file_type()?;
            root.verify_location(parent, confined::location(directory)?)?;
            let (target, is_dir) = if kind.is_symlink() {
                let Ok(resolved) = self.resolve_read(root, &child, policy) else {
                    continue;
                };
                resolved
            } else if kind.is_file() || kind.is_dir() {
                (child.clone(), kind.is_dir())
            } else {
                continue;
            };
            if !include_ignored {
                if recursive && is_dir && ignore_files.generated_directory(&child, name) {
                    generated.record(&requested);
                    continue;
                }
                let hidden = recursive && name.starts_with('.');
                match match_budget.ignore_source(rules.iter().rev(), &child, is_dir, hidden) {
                    Ok(Some(_)) => continue,
                    Ok(None) => {}
                    Err(limit) => {
                        stopped = Some((limit.reason(), "entry"));
                        break;
                    }
                }
            }
            let display = slash_path(&requested).ok_or_else(denied)?;
            let relative = slash_path(relative).ok_or_else(denied)?;
            let output_fits = match search {
                Search::List => results.push(&display, 0, "", false),
                Search::Glob(glob) if glob.matches(&relative) => {
                    results.push(&display, 0, "", false)
                }
                Search::Grep(grep) if !is_dir && grep.includes(&relative, name) => {
                    let Ok(mut file) = confined::file(&root.directory, &target) else {
                        continue;
                    };
                    match self.read_open_file(
                        root,
                        &target,
                        &mut file,
                        cancel,
                        &mut bytes_read,
                        MAX_SCAN_BYTES,
                    ) {
                        Ok(TextFile::Text(text, false)) => {
                            grep.collect(&text, &display, &mut results, cancel)?
                        }
                        Ok(TextFile::ScanLimit) => {
                            stopped = Some(("64 MiB scan limit", "file"));
                            break;
                        }
                        Ok(TextFile::TooLarge | TextFile::Text(_, true)) => {
                            oversized += 1;
                            true
                        }
                        Err(_) => {
                            check_cancel(cancel)?;
                            true
                        }
                        Ok(TextFile::Binary | TextFile::Image) => true,
                    }
                }
                _ => true,
            };
            if !output_fits {
                stopped = Some(("search result limit (20,000 lines or 8 MiB)", "result line"));
                break;
            }
            if kind.is_dir() && recursive {
                if stack.len() > MAX_DEPTH {
                    deep += 1;
                } else if let Ok(dir) = confined::directory(&root.directory, &child) {
                    root.verify_location(&child, confined::location(&dir)?)?;
                    if !include_ignored {
                        rules.push(ignore_files.load(&child, rules.last())?);
                    }
                    stack.push((child, dir.entries()?, dir));
                }
            }
        }
        let mut reasons = Vec::new();
        if let Some((reason, item)) = stopped {
            reasons.push(format!(
                "{reason} reached, at least 1 additional {item} skipped"
            ));
        }
        if oversized > 0 {
            reasons.push(format!("{oversized} file(s) over 8 MiB skipped"));
        }
        if deep > 0 {
            reasons.push(format!(
                "{deep} subtree(s) beyond depth {MAX_DEPTH} skipped"
            ));
        }
        let mut notices = Vec::new();
        if !reasons.is_empty() {
            let narrow = match search {
                Search::List => "path",
                Search::Glob(_) => "path or pattern",
                Search::Grep(_) => "path, pattern, or include",
            };
            notices.push(format!(
                "[Search truncated: {}. Narrow {narrow} to see more.]",
                reasons.join("; ")
            ));
        }
        let skipped = ignore_files.skipped;
        if skipped.count > 0 {
            notices.push(format!(
                "[Ignore rules not applied for {} ({} {} skipped). Results may include ignored files.]",
                skipped.examples(),
                skipped.count,
                if skipped.count == 1 { "file" } else { "files" }
            ));
        }
        if generated.count > 0 {
            let noun = if generated.count == 1 {
                "directory"
            } else {
                "directories"
            };
            notices.push(format!(
                "[Skipped {} dependency or cache {noun} including {}. Set include_ignored to true to search them.]",
                generated.count, generated.examples()
            ));
        }
        if results.records.is_empty() && matches!(search, Search::Glob(glob) if glob.hint_on_empty)
        {
            notices.push(format!("[No glob matches. {GLOB_HINT}]"));
        }
        Ok(ScanResult {
            results,
            notice: notices.join("\n"),
        })
    }
}

#[derive(Default)]
struct SkippedPaths {
    count: usize,
    paths: Vec<String>,
}

impl SkippedPaths {
    fn record(&mut self, path: &Path) {
        self.count += 1;
        let Some(path) = slash_path(path) else {
            return;
        };
        // Keep the samples stable across pages regardless of directory iteration order.
        let index = self.paths.partition_point(|entry| entry < &path);
        if index < 5 {
            self.paths.insert(index, path);
            self.paths.truncate(5);
        }
    }

    fn examples(&self) -> String {
        self.paths
            .iter()
            .map(|path| {
                let end = path.floor_char_boundary(256);
                let suffix = if end < path.len() { "…" } else { "" };
                format!("{:?}{suffix}", &path[..end])
            })
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// Whether a project-relative component names private host metadata.
pub fn private_project_path(root: &Path, path: &Path) -> bool {
    path.strip_prefix(root).is_ok_and(|relative| {
        relative.components().any(|part| {
            part.as_os_str().to_str().is_none_or(|name| {
                matches!(
                    name.to_ascii_lowercase().as_str(),
                    ".macro" | ".git" | ".aws" | ".codex" | "auth.json" | "credentials"
                )
            })
        })
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    #[serde(default)]
    root: usize,
    path: Option<String>,
    pattern: Option<String>,
    cursor: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
    line_numbers: Option<bool>,
    #[serde(default)]
    include_ignored: bool,
    include: Option<String>,
    exclude: Option<String>,
    #[serde(default)]
    ignore_case: bool,
    #[serde(default)]
    context: usize,
}

enum Search {
    List,
    Glob(SearchGlob),
    Grep(GrepSearch),
}

impl Search {
    fn compile(name: &str, args: &Arguments) -> Result<Self, String> {
        let pattern = || {
            let pattern = args
                .pattern
                .as_deref()
                .filter(|pattern| !pattern.is_empty())
                .ok_or_else(|| format!("{name} requires a nonempty pattern"))?;
            check_pattern_size(pattern)?;
            Ok::<_, String>(pattern)
        };
        match name {
            "list" => Ok(Self::List),
            "glob" => SearchGlob::compile(pattern()?).map(Self::Glob),
            "grep" => {
                if args.context > 20 {
                    return Err("grep context must be between 0 and 20".into());
                }
                let regex = regex::RegexBuilder::new(pattern()?)
                    .case_insensitive(args.ignore_case)
                    .build()
                    .map_err(|error| error.to_string())?;
                Ok(Self::Grep(GrepSearch {
                    regex,
                    include: args
                        .include
                        .as_deref()
                        .map(GrepFilter::compile)
                        .transpose()?,
                    exclude: args
                        .exclude
                        .as_deref()
                        .map(GrepFilter::compile)
                        .transpose()?,
                    context: args.context,
                }))
            }
            _ => Err("Unknown search tool".into()),
        }
    }
}

fn check_pattern_size(pattern: &str) -> Result<(), String> {
    if pattern.len() > 4096 {
        return Err("Search patterns and globs can use up to 4096 bytes".into());
    }
    Ok(())
}

const GLOB_HINT: &str =
    r"Use / as the path separator, including on Windows, and \ to escape a literal glob character.";

struct SearchGlob {
    matcher: regex::Regex,
    hint_on_empty: bool,
}

impl SearchGlob {
    fn compile(pattern: &str) -> Result<Self, String> {
        let mut expression = String::from(r"(?s)\A");
        let mut chars = pattern.chars().peekable();
        let mut component_start = true;
        let mut alternate_starts = Vec::new();
        while let Some(character) = chars.next() {
            let literal = match character {
                '\\' => chars
                    .next()
                    .ok_or_else(|| format!("Glob ends with an escape. {GLOB_HINT}"))?,
                '*' => {
                    if chars.next_if_eq(&'*').is_some() {
                        if component_start && chars.next_if_eq(&'/').is_some() {
                            expression.push_str("(?:[^/]+/)*");
                            continue;
                        }
                        expression.push_str(".*");
                    } else {
                        expression.push_str("[^/]*");
                    }
                    component_start = false;
                    continue;
                }
                '?' => {
                    expression.push_str("[^/]");
                    component_start = false;
                    continue;
                }
                '[' => {
                    if let Some(class) = glob_class(&mut chars) {
                        expression.push_str(&class);
                        component_start = false;
                        continue;
                    }
                    '['
                }
                '{' => {
                    alternate_starts.push(component_start);
                    expression.push_str("(?:");
                    continue;
                }
                ',' => {
                    if let Some(&start) = alternate_starts.last() {
                        component_start = start;
                        expression.push('|');
                        continue;
                    }
                    ','
                }
                '}' if alternate_starts.pop().is_some() => {
                    expression.push(')');
                    component_start = false;
                    continue;
                }
                literal => literal,
            };
            expression.push_str(&regex::escape(&literal.to_string()));
            component_start = literal == '/';
        }
        if !alternate_starts.is_empty() {
            return Err(format!("Glob has an unclosed `{{` in pattern. {GLOB_HINT}"));
        }
        expression.push_str(r"\z");
        let matcher =
            regex::Regex::new(&expression).map_err(|error| format!("{error}. {GLOB_HINT}"))?;
        Ok(Self {
            matcher,
            hint_on_empty: pattern.contains(['{', '[', '?', '\\']),
        })
    }

    fn matches(&self, path: &str) -> bool {
        self.matcher.is_match(path)
    }
}

fn glob_class(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> Option<String> {
    let mut probe = chars.clone();
    let negated = probe.next_if(|c| matches!(c, '!' | '^'));
    let mut literal = String::from("[");
    literal.extend(negated);
    let mut members = Vec::new();
    loop {
        match probe.next()? {
            ']' if !members.is_empty() => break,
            '/' => return None,
            '\\' => {
                let escaped = probe.next()?;
                if escaped == '/' {
                    return None;
                }
                literal.push(escaped);
                members.push((escaped, true));
            }
            member => {
                literal.push(member);
                members.push((member, false));
            }
        }
    }
    *chars = probe;
    literal.push(']');
    let literal = regex::escape(&literal);
    let mut class = String::from(if negated.is_some() { "^" } else { "" });
    let mut remaining = members.as_slice();
    while let [(first, _), rest @ ..] = remaining {
        class.push_str(&regex::escape(&first.to_string()));
        remaining = if let [('-', false), (last, _), tail @ ..] = rest {
            if first > last {
                return Some(literal);
            }
            class.push('-');
            class.push_str(&regex::escape(&last.to_string()));
            tail
        } else {
            rest
        };
    }
    // A class can also match its literal spelling, as in a route named [id].
    Some(format!("(?:[[{class}]&&[^/]]|{literal})"))
}

struct GrepFilter {
    glob: SearchGlob,
    basename: bool,
}

impl GrepFilter {
    fn compile(pattern: &str) -> Result<Self, String> {
        check_pattern_size(pattern)?;
        Ok(Self {
            glob: SearchGlob::compile(pattern)?,
            basename: !pattern.contains('/'),
        })
    }

    fn matches(&self, path: &str, name: &str) -> bool {
        self.glob.matches(if self.basename { name } else { path })
    }
}

struct GrepSearch {
    regex: regex::Regex,
    include: Option<GrepFilter>,
    exclude: Option<GrepFilter>,
    context: usize,
}

impl GrepSearch {
    fn includes(&self, path: &str, name: &str) -> bool {
        self.include
            .as_ref()
            .is_none_or(|filter| filter.matches(path, name))
            && !self
                .exclude
                .as_ref()
                .is_some_and(|filter| filter.matches(path, name))
    }

    fn collect(
        &self,
        text: &str,
        path: &str,
        results: &mut ScanResults,
        cancel: &CancellationToken,
    ) -> io::Result<bool> {
        let mut before = std::collections::VecDeque::with_capacity(self.context);
        let mut after = 0;
        for (index, line) in text.lines().enumerate() {
            check_cancel(cancel)?;
            let number = index + 1;
            let matched = self.regex.is_match(line);
            if matched {
                for (number, line) in before.drain(..) {
                    if !results.push(path, number, line, true) {
                        return Ok(false);
                    }
                }
            }
            if matched || after > 0 {
                if !results.push(path, number, line, !matched) {
                    return Ok(false);
                }
                after = if matched { self.context } else { after - 1 };
            } else if self.context > 0 {
                if before.len() == self.context {
                    before.pop_front();
                }
                before.push_back((number, line));
            }
        }
        Ok(true)
    }
}

struct ScanResult {
    results: ScanResults,
    notice: String,
}

#[derive(Default)]
struct ScanResults {
    records: Vec<(String, usize, String, bool)>,
    bytes: usize,
}

impl ScanResults {
    fn push(&mut self, path: &str, line: usize, content: &str, context: bool) -> bool {
        let content = if content.len() > 2048 {
            format!(
                "{} [line truncated]",
                &content[..content.floor_char_boundary(2048)]
            )
        } else {
            content.to_owned()
        };
        let bytes = path.len() + content.len() + 24;
        if self.records.len() >= MAX_ENTRIES || self.bytes + bytes > MAX_FILE_BYTES {
            return false;
        }
        self.bytes += bytes;
        self.records.push((path.to_owned(), line, content, context));
        true
    }

    fn render(mut self, cancel: &CancellationToken) -> io::Result<String> {
        self.records.sort_unstable();
        let mut text = String::new();
        for (path, line, content, context) in self.records {
            check_cancel(cancel)?;
            let result = if line == 0 {
                writeln!(text, "{path}")
            } else if context {
                writeln!(text, "{path}:{line}-{content}")
            } else {
                writeln!(text, "{path}:{line}:{content}")
            };
            result.map_err(io::Error::other)?;
        }
        Ok(text)
    }
}

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Path is outside the admitted workspace or uses an unsupported alias",
    )
}

/// Path given by the model. The shell shows the workspace at `/workspace`,
/// so `/workspace`, `/workspace/...` and `/` name the selected root. Any
/// other absolute path is refused with guidance.
fn model_path(raw: &str) -> io::Result<PathBuf> {
    let relative = match raw {
        "/" | SHELL_WORKSPACE => ".",
        _ => match raw
            .strip_prefix(SHELL_WORKSPACE)
            .and_then(|rest| rest.strip_prefix('/'))
        {
            Some(rest) if !rest.is_empty() => rest,
            Some(_) => ".",
            None if raw.starts_with('/') => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "Absolute paths are outside the workspace. Use a path relative to the \
                     workspace root, such as \".\" or \"notes/todo.md\"",
                ))
            }
            None => raw,
        },
    };
    relative_path(relative)
}

const SHELL_WORKSPACE: &str = "/workspace";

fn relative_path(raw: &str) -> io::Result<PathBuf> {
    if raw.is_empty() || raw.starts_with('/') || raw.contains(['\\', ':', '\0']) {
        return Err(denied());
    }
    let mut path = PathBuf::new();
    for component in Path::new(raw).components() {
        match component {
            Component::Normal(part) => {
                if part.to_string_lossy().starts_with(".argentic-write-") {
                    return Err(denied());
                }
                if cfg!(windows) && part.to_string_lossy().ends_with(['.', ' ']) {
                    return Err(denied());
                }
                path.push(part);
            }
            Component::CurDir => {}
            _ => return Err(denied()),
        }
    }
    Ok(path)
}

fn check_cancel(cancel: &CancellationToken) -> io::Result<()> {
    if cancel.is_cancelled() {
        return Err(io::Error::other("Tool cancelled"));
    }
    Ok(())
}

fn file_text(file: &mut File, cancel: &CancellationToken) -> io::Result<String> {
    let mut bytes = Vec::new();
    let mut chunk = [0; 16 * 1024];
    loop {
        check_cancel(cancel)?;
        let len = file.read(&mut chunk)?;
        if len == 0 {
            break;
        }
        if bytes.len() + len > MAX_FILE_BYTES {
            return Err(io::Error::other("File exceeds the 8 MiB read budget"));
        }
        bytes.extend_from_slice(&chunk[..len]);
    }
    String::from_utf8(bytes).map_err(io::Error::other)
}

#[derive(Debug)]
enum TextFile {
    Text(String, bool),
    Binary,
    Image,
    TooLarge,
    ScanLimit,
}

fn probe_text(
    file: &mut File,
    cancel: &CancellationToken,
    bytes_read: &mut usize,
    scan_limit: usize,
) -> io::Result<TextFile> {
    let search = scan_limit != usize::MAX;
    let limit = MAX_FILE_BYTES.min(scan_limit - *bytes_read);
    let mut bytes = Vec::new();
    let mut chunk = [0; 8 * 1024];
    loop {
        check_cancel(cancel)?;
        let capacity = chunk.len().min(limit - bytes.len() + 1);
        let len = file.read(&mut chunk[..capacity])?;
        *bytes_read += len;
        if *bytes_read > scan_limit {
            return Ok(TextFile::ScanLimit);
        }
        if len == 0 {
            return Ok(String::from_utf8(bytes)
                .map_or(TextFile::Binary, |text| TextFile::Text(text, false)));
        }
        let chunk = &chunk[..len];
        if bytes.is_empty() {
            if image_signature(chunk) {
                return Ok(TextFile::Image);
            }
            if std::str::from_utf8(chunk).is_err_and(|error| error.error_len().is_some()) {
                return Ok(TextFile::Binary);
            }
        }
        if chunk.contains(&0) {
            return Ok(TextFile::Binary);
        }
        if search && bytes.is_empty() && file.metadata()?.len() > MAX_FILE_BYTES as u64 {
            return Ok(TextFile::TooLarge);
        }
        if bytes.len() + len > limit {
            if search {
                return Ok(TextFile::TooLarge);
            }
            bytes.extend_from_slice(&chunk[..limit - bytes.len()]);
            if let Err(error) = std::str::from_utf8(&bytes) {
                if error.error_len().is_some() {
                    return Ok(TextFile::Binary);
                }
                bytes.truncate(error.valid_up_to());
            }
            return Ok(String::from_utf8(bytes)
                .map_or(TextFile::Binary, |text| TextFile::Text(text, true)));
        }
        bytes.extend_from_slice(chunk);
    }
}

fn image_signature(bytes: &[u8]) -> bool {
    bytes.starts_with(b"\x89PNG\r\n\x1a\n")
        || bytes.starts_with(b"\xff\xd8\xff")
        || bytes.starts_with(b"GIF87a")
        || bytes.starts_with(b"GIF89a")
        || bytes.starts_with(b"II*\0")
        || bytes.starts_with(b"MM\0*")
        || (bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"))
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos", windows)))]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::policy::Preset;

    #[test]
    fn scan_keeps_results_on_a_slow_matcher_clock_and_reports_the_backstop() {
        use std::time::Duration;

        let workspace = tempfile::tempdir().unwrap();
        let workspace_path = workspace.path().canonicalize().unwrap();
        std::fs::write(workspace_path.join(".gitignore"), "*.tmp\n").unwrap();
        for index in 0..64 {
            std::fs::write(workspace_path.join(format!("{index}.rs")), "").unwrap();
        }
        let policy =
            ReadPolicy::compile(&workspace_path, None, Some(Preset::ReadOnly), None, &[]).unwrap();
        let registry = Registry::new(&[workspace_path], policy, json!({})).unwrap();
        let search = Search::Glob(SearchGlob::compile("*.rs").unwrap());
        let scan = |millis| {
            let previous = ignore::TEST_MATCH_TIME.replace(Some(Duration::from_millis(millis)));
            let result = registry.scan(
                &registry.roots[0],
                Path::new(""),
                &search,
                false,
                &CancellationToken::new(),
                &DispatchPolicy::new(()),
            );
            ignore::TEST_MATCH_TIME.set(previous);
            result.unwrap()
        };

        let complete = scan(50);
        let cancel = CancellationToken::new();
        assert_eq!(
            complete.results.render(&cancel).unwrap().lines().count(),
            64
        );
        assert!(complete.notice.is_empty(), "{}", complete.notice);

        let partial = scan(100);
        assert!(partial.results.render(&cancel).unwrap().lines().count() < 64);
        assert!(partial
            .notice
            .contains("5-second ignore rule matching backstop reached"));
    }

    #[test]
    fn refuses_an_open_file_at_a_different_path() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let relative = Path::new("allowed").join("memo.txt");
        std::fs::create_dir_all(workspace.join("allowed")).unwrap();
        std::fs::write(workspace.join(&relative), "memo").unwrap();
        let workspace = workspace.canonicalize().unwrap();
        let policy =
            ReadPolicy::compile(&workspace, None, Some(Preset::ReadOnly), None, &[]).unwrap();
        let registry = Registry::new(std::slice::from_ref(&workspace), policy, json!({})).unwrap();
        let root = &registry.roots[0];
        let mut file = confined::file(&root.directory, &relative).unwrap();
        #[cfg(unix)]
        std::fs::rename(workspace.join("allowed"), temp.path().join("moved")).unwrap();
        // Windows directory capabilities can prevent renaming. Exercise the
        // same post-open check by pairing the handle with a different path.
        #[cfg(windows)]
        let relative = Path::new("other").join("memo.txt");
        let error = registry
            .read_open_file(
                root,
                &relative,
                &mut file,
                &CancellationToken::new(),
                &mut 0,
                usize::MAX,
            )
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    }
}

fn workspace_gate(path: &Path) -> Result<Arc<tokio::sync::RwLock<()>>, String> {
    use std::{
        collections::HashMap,
        sync::{LazyLock, Mutex, Weak},
    };
    type Gate = tokio::sync::RwLock<()>;
    static GATES: LazyLock<Mutex<HashMap<PathBuf, Weak<Gate>>>> = LazyLock::new(Mutex::default);
    let mut gates = GATES.lock().map_err(|_| "Workspace queue is unavailable")?;
    gates.retain(|_, gate| gate.strong_count() > 0);
    let gate = gates.entry(path.to_path_buf()).or_default();
    Ok(gate.upgrade().unwrap_or_else(|| {
        let fresh = Arc::new(Gate::new(()));
        *gate = Arc::downgrade(&fresh);
        fresh
    }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod model_path_tests {
    use super::model_path;
    use std::path::PathBuf;

    #[test]
    fn shell_workspace_aliases_name_the_selected_root() {
        for (raw, expected) in [
            ("/", ""),
            (".", ""),
            ("/workspace", ""),
            ("/workspace/", ""),
            ("/workspace/memo.txt", "memo.txt"),
            ("/workspace/notes/todo.md", "notes/todo.md"),
            ("notes/todo.md", "notes/todo.md"),
        ] {
            assert_eq!(model_path(raw).unwrap(), PathBuf::from(expected), "{raw}");
        }
    }

    #[test]
    fn other_absolute_paths_and_escapes_stay_refused() {
        for raw in [
            "/etc/passwd",
            "/workspaces/memo.txt",
            "/workspace/../etc/passwd",
            "/workspace//etc",
            "../memo.txt",
        ] {
            assert!(model_path(raw).is_err(), "{raw}");
        }
        let message = model_path("/etc/passwd").unwrap_err().to_string();
        assert!(
            message.contains("relative to the workspace root"),
            "{message}"
        );
    }
}
