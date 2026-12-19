//! Directory instructions are work-local. Seeing a path in a tool call is
//! different from sending its instructions in a subsequent model request.
use super::{check_cancel, confined, mutation::Change, DispatchPolicy, Registry, ToolOutput};
use crate::{
    policy::{Action, Effect},
    providers::ToolCall,
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

const FILES: [&str; 2] = ["AGENTS.md", "CLAUDE.md"];
const MAX_FILE: usize = 8192;
const MAX_CONTEXT: usize = 24 * 1024;
const MAX_SCOPES: usize = 64;
const EXCERPT: &str = "\n[Excerpt. Read the rest if needed.]";
const INTRO: &str = "Current repository guidance by directory. Each block applies only below its directory and supersedes earlier guidance there. The closest directory wins. Follow the mission and permissions first.";
pub(crate) const DEFERRED: &str = "Workspace changes deferred";
type Scope = (usize, PathBuf);
type Rule = (&'static str, String);
// A None value explicitly withdraws an earlier root instruction.
type Rules = BTreeMap<Scope, Option<Rule>>;

fn startup<'a>(scope: &Scope, initial: &'a Option<Rule>) -> Option<&'a Rule> {
    if scope.0 == 0 && scope.1.as_os_str().is_empty() {
        initial.as_ref()
    } else {
        None
    }
}

#[derive(Default)]
pub(super) struct Guidance(Mutex<State>);

#[derive(Default)]
struct State {
    // Root 0 may already be in the host's protected startup context.
    initial: Option<Rule>,
    shown: Rules,
    // Preserve priority for a deferred write over incidental reads in its batch.
    requested: BTreeSet<Scope>,
    deferred: BTreeSet<Scope>,
}

impl ToolOutput {
    pub(crate) fn seed_guidance(&self, initial: Option<Rule>) {
        if let Some(state) = &self.guidance {
            state.0.lock().unwrap_or_else(|e| e.into_inner()).initial = initial;
        }
    }
}

impl Registry {
    pub(super) fn observe_directory(
        &self,
        number: usize,
        directory: &Path,
        policy: &DispatchPolicy,
        output: &ToolOutput,
    ) {
        let Some(guidance) = &output.guidance else {
            return;
        };
        if policy.read_approval_required {
            return;
        }
        let root = &self.roots[number];
        for path in directory.ancestors() {
            // Avoid an authorization round trip for every missing file in
            // every ancestor. An existence observation never grants a read.
            let candidate = FILES.iter().any(|name| {
                let entry = path.join(name);
                self.live_path_effect(policy, root, Action::Read, &root.absolute(&entry))
                    == Effect::Allow
                    && root
                        .directory
                        .symlink_metadata(entry)
                        .is_ok_and(|m| m.is_file() || m.is_symlink())
            });
            let mut state = guidance.0.lock().unwrap_or_else(|e| e.into_inner());
            if state.requested.len() == MAX_SCOPES {
                break;
            }
            if candidate || (number == 0 && path.as_os_str().is_empty() && state.initial.is_some())
            {
                state.requested.insert((number, path.to_owned()));
            }
        }
    }

    // No implicit approvals. Check both the requested name and any link
    // target under the same live policy lease as the operation.
    fn instruction_file(
        &self,
        root: usize,
        path: &Path,
        policy: &DispatchPolicy,
        output: &ToolOutput,
    ) -> Option<String> {
        let root = self.roots.get(root)?;
        if policy.read_approval_required
            || self.live_path_effect(policy, root, Action::Read, &root.absolute(path))
                != Effect::Allow
            || self.screened(output, &path.to_string_lossy())
        {
            return None;
        }
        let (resolved, mut file) = match confined::file(&root.directory, path) {
            Ok(file) => (path.to_owned(), file),
            Err(_) => {
                if !root.directory.symlink_metadata(path).ok()?.is_symlink() {
                    return None;
                }
                let (resolved, false) = self.resolve_read(root, path, policy).ok()? else {
                    return None;
                };
                let file = confined::file(&root.directory, &resolved).ok()?;
                (resolved, file)
            }
        };
        root.verify_location(&resolved, confined::location(&file).ok()?)
            .ok()?;
        let before = file.metadata().ok()?;
        let mut bytes = Vec::new();
        // Screen past the display boundary so a key straddling it cannot
        // be partially included in the excerpt.
        (&mut file)
            .take((MAX_FILE * 2) as u64)
            .read_to_end(&mut bytes)
            .ok()?;
        root.verify_location(&resolved, confined::location(&file).ok()?)
            .ok()?;
        if !super::mutation::same_file(&before, &file.metadata().ok()?).ok()?
            || bytes.contains(&0)
            || super::image_signature(&bytes)
        {
            return None;
        }
        let truncated = bytes.len() > MAX_FILE;
        let text = match std::str::from_utf8(&bytes) {
            Ok(text) => text,
            Err(e) if truncated && e.error_len().is_none() => {
                std::str::from_utf8(&bytes[..e.valid_up_to()]).ok()?
            }
            _ => return None,
        };
        if self.screened(output, text) {
            return None;
        }
        let mut text =
            text[..text.floor_char_boundary(MAX_FILE.min(text.len()))].replace("\r\n", "\n");
        if text.trim().is_empty() {
            return None;
        }
        if truncated {
            text.push_str(EXCERPT);
        }
        Some(text)
    }

    // Revalidate the exact automatic read independently before including it
    // in the request. Never hold a publication lease across this await.
    async fn instructions_at(
        self: &Arc<Self>,
        scope: &Scope,
        output: &ToolOutput,
        tracker: &TaskTracker,
        cancel: &CancellationToken,
    ) -> Option<Rule> {
        let (number, dir) = scope;
        let root = self.roots.get(*number)?;
        for name in FILES {
            let path = dir.join(name);
            let absolute = root.absolute(&path);
            if cancel.is_cancelled()
                || self.path_effect(root, Action::Read, &absolute) != Effect::Allow
                || self.screened(output, &path.to_string_lossy())
            {
                continue;
            }
            let call = ToolCall {
                id: format!("project-instructions:{name}"),
                name: "read".to_owned(),
                arguments: json!({"root":number,"path":path,"line_numbers":false}).to_string(),
            };
            let action = super::DispatchAction {
                action: super::Approval::Read(&absolute),
                approved_by: None,
            };
            let Ok(policy) = self.lock_dispatch(&call, &[action], cancel).await else {
                continue;
            };
            let registry = self.clone();
            let output = output.clone();
            let number = *number;
            if let Ok(Some(text)) = tracker
                .spawn_blocking(move || registry.instruction_file(number, &path, &policy, &output))
                .await
            {
                return Some((name, text));
            }
        }
        None
    }

    /// Read startup instructions for the primary root, using the same
    /// precedence, policy checks and excerpt limit as directory discovery.
    pub async fn project_instructions(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Option<(&'static str, String)> {
        let tracker = TaskTracker::new();
        let instructions = self
            .instructions_at(
                &(0, PathBuf::new()),
                &ToolOutput::default(),
                &tracker,
                cancel,
            )
            .await;
        tracker.close();
        tracker.wait().await;
        instructions
    }

    pub(crate) async fn guidance_context(
        self: &Arc<Self>,
        output: &ToolOutput,
        tracker: &TaskTracker,
        cancel: &CancellationToken,
        window: Option<u32>,
    ) -> Option<String> {
        let guidance = output.guidance.as_ref()?;
        let (deferred, requested, previous, initial) = {
            let mut state = guidance.0.lock().unwrap_or_else(|e| e.into_inner());
            (
                std::mem::take(&mut state.deferred),
                std::mem::take(&mut state.requested),
                std::mem::take(&mut state.shown),
                state.initial.clone(),
            )
        };
        let mut shown = Rules::new();
        let mut visited = BTreeSet::new();
        for scope in deferred.iter().chain(&requested).chain(previous.keys()) {
            if visited.len() == MAX_SCOPES || cancel.is_cancelled() {
                break;
            }
            if !visited.insert(scope) {
                continue;
            }
            let rule = self.instructions_at(scope, output, tracker, cancel).await;
            if rule.as_ref() != startup(scope, &initial) {
                shown.insert(scope.clone(), rule);
            }
        }
        // Reserve at most a quarter of the advertised window at the same
        // three-byte estimate used by the loop.
        let budget = window
            .map_or(MAX_CONTEXT, |tokens| {
                (tokens as usize).saturating_mul(3) / 4
            })
            .min(MAX_CONTEXT);
        let context = render(&mut shown, budget);
        guidance.0.lock().unwrap_or_else(|e| e.into_inner()).shown = shown;
        context
    }

    pub(super) fn check_guidance<'a>(
        &self,
        changes: impl Iterator<Item = (usize, &'a Change)>,
        policy: &DispatchPolicy,
        output: &ToolOutput,
        cancel: &CancellationToken,
        shell: bool,
    ) -> Result<(), String> {
        let Some(guidance) = &output.guidance else {
            return Ok(());
        };
        let mut checked = BTreeSet::new();
        let mut relevant = BTreeSet::new();
        let mut changed = false;
        for (number, change) in changes {
            let Some(parent) = change.path().parent() else {
                continue;
            };
            for dir in parent.ancestors() {
                check_cancel(cancel).map_err(|e| e.to_string())?;
                let scope = (number, dir.to_owned());
                if !checked.insert(scope.clone()) {
                    break;
                }
                let rule = FILES.into_iter().find_map(|name| {
                    self.instruction_file(number, &dir.join(name), policy, output)
                        .map(|text| (name, text))
                });
                let state = guidance.0.lock().unwrap_or_else(|e| e.into_inner());
                let shown = state
                    .shown
                    .get(&scope)
                    .map(Option::as_ref)
                    .unwrap_or_else(|| startup(&scope, &state.initial));
                changed |= rule.as_ref() != shown;
                if rule.is_some() || shown.is_some() {
                    relevant.insert(scope);
                }
            }
        }
        if !changed {
            return Ok(());
        }
        let mut state = guidance.0.lock().unwrap_or_else(|e| e.into_inner());
        let remaining = MAX_SCOPES.saturating_sub(state.deferred.len());
        let split = relevant.len() > remaining;
        state.deferred.extend(relevant.into_iter().take(remaining));
        let details = if shell {
            "The command ran in a private copy. No workspace changes were published. Check side effects before retrying."
        } else {
            "No files changed. Review the directory instructions and retry only the necessary edits."
        };
        let limit = if split {
            " Split the changes by directory."
        } else {
            ""
        };
        Err(format!(
            "{DEFERRED} because directory guidance was new or changed. {details}{limit}"
        ))
    }
}

// Keep the total request contribution bounded even with several long ancestor
// files. A skipped block never counts as delivered.
fn render(shown: &mut Rules, budget: usize) -> Option<String> {
    let mut context = String::new();
    let section = budget.saturating_sub(INTRO.len()) / shown.len().max(1);
    shown.retain(|(number, directory), rule| {
        let directory = if directory.as_os_str().is_empty() {
            "\".\"".into()
        } else {
            json!(directory.to_string_lossy())
                .to_string()
                .replace('<', "&lt;")
        };
        let mut block = format!("\n\nRoot {number}, directory {directory}");
        if let Some((file, text)) = rule {
            block.push_str(&format!(", {file}\n<repository-guidance>\n"));
            let end = "\n</repository-guidance>";
            let mut escaped = text.replace('<', "&lt;");
            let available = section.saturating_sub(block.len() + end.len());
            if escaped.len() > available {
                let limit = available.saturating_sub(EXCERPT.len());
                escaped.truncate(escaped.floor_char_boundary(limit));
                if escaped.trim().is_empty() {
                    return false;
                }
                escaped.push_str(EXCERPT);
            }
            block.push_str(&escaped);
            block.push_str(end);
        } else {
            block.push_str(": disregard the earlier startup guidance. It is no longer available.");
        }
        if block.len() > section {
            return false;
        }
        context.push_str(&block);
        true
    });
    (!context.is_empty()).then(|| format!("{INTRO}{context}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn context_shares_the_budget_between_scopes_without_cutting_utf8_or_tags() {
        let mut shown: Rules = (0..5)
            .map(|n| {
                (
                    (0, PathBuf::from(format!("d{n}"))),
                    Some(("AGENTS.md", "été <".repeat(900))),
                )
            })
            .collect();
        let Some(text) = render(&mut shown, 4096) else {
            panic!("expected five guidance excerpts");
        };
        assert!(text.len() <= 4096);
        assert_eq!(text.matches(EXCERPT).count(), 5);
        assert_eq!(text.matches("</repository-guidance>").count(), 5);
        assert_eq!(shown.len(), 5);
        assert!(render(&mut shown, 30).is_none());
        assert!(shown.is_empty());
    }
}
