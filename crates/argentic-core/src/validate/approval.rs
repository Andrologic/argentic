// SPDX-License-Identifier: Apache-2.0
//! Check the possible values of a resource forwarded through approvals.

use super::*;

impl<'a> Checker<'a, '_> {
    /// One possible delivery suffices. A forwarded approval message retains
    /// the original value and the host can supply undeclared entry resources.
    pub(super) fn received_resource_problem(
        &self,
        graph: &Graph<'a>,
        approval: &Node<'a>,
        name: &PointerPart,
        rest: &[PointerPart],
        infos: &OrderedMap<String, LocalJoin>,
    ) -> Result<Option<String>, Internal> {
        let Some(name) = part_text(name) else {
            return Ok(Some("a resource name must be a string".into()));
        };
        let mut problem = format!(
            "approval '{}' receives no resource {}",
            approval.name,
            repr_str(name)
        );
        let mut pending = vec![approval.addr.as_str()];
        let mut seen = HashSet::new();
        let input = member(self.doc.get("flow"), "input");
        let below = |schema: &Value, path: &[PointerPart]| -> Result<Option<String>, Internal> {
            Ok(
                match valueschema::descend_checked(schema, path, &self.report.budget, "/flow")? {
                    Descent::Refused(reason) => Some(reason),
                    _ => None,
                },
            )
        };
        while let Some(addr) = pending.pop() {
            if !seen.insert(addr) {
                continue;
            }
            if graph.root.as_deref() == Some(addr) {
                let Some(input) = input.filter(|_| name == "input" && !addr.starts_with('#'))
                else {
                    return Ok(None);
                };
                let Some(reason) = below(input, rest)? else {
                    return Ok(None);
                };
                problem = reason;
            }
            let incoming = graph.incoming(addr)?;
            graph.work(1 + incoming.len())?;
            graph.bytes(64 + incoming.len() * 16)?;
            for &index in incoming {
                let edge = &graph.edges[index];
                let source = graph.node_at(edge.producer())?;
                graph.work(name.len().div_ceil(8) + rest.len())?;
                graph.bytes(path_allocation(rest))?;
                // This only follows errors, agents and calls. Further
                // forwarded approvals go on the iterative work list.
                let select = |mut path: Vec<PointerPart>| {
                    path.extend_from_slice(rest);
                    self.selection_problem(graph, infos, index, path, true)
                };
                let reason = if let Some(message) = edge.message {
                    let Some(resource) = member(member(Some(message), "resources"), name) else {
                        continue;
                    };
                    let resource = match member(Some(resource), "ref").and_then(Value::as_str) {
                        Some(reference) => self.content.get(reference),
                        None => Some(resource),
                    };
                    if let Some(value) = member(resource, "value") {
                        if valueschema::has_path(value, rest, &self.report.budget, "/flow")? {
                            return Ok(None);
                        }
                        Some(format!(
                            "resource {} does not contain the selected path",
                            repr_str(name)
                        ))
                    } else if let (Some(path), Some(input)) = (member(resource, "input"), input) {
                        let mut path = path_parts(path, graph)?;
                        path.extend_from_slice(rest);
                        below(input, &path)?
                    } else if let Some(path) = member(resource, "from").filter(|_| {
                        edge.kind == RouteKind::Error || matches!(source.kind, "agent" | "call")
                    }) {
                        select(path_parts(path, graph)?)?
                    } else {
                        return Ok(None);
                    }
                } else if edge.kind == RouteKind::Error {
                    if name != "error" {
                        continue;
                    }
                    select(vec![key("error")])?
                } else {
                    match source.kind {
                        "approval" => {
                            pending.push(&source.addr);
                            continue;
                        }
                        "agent" => {
                            let Some(agent) = self.agent_of(source) else {
                                return Ok(None);
                            };
                            if name == "text" {
                                select(vec![key("text")])?
                            } else if member(member(Some(agent), "results"), name).is_some() {
                                graph.bytes(name.len())?;
                                select(vec![key("results"), key(name)])?
                            } else {
                                continue;
                            }
                        }
                        "call" if name == "result" => select(vec![key("data")])?,
                        "call" => continue,
                        "join"
                            if infos
                                .get(&source.addr)
                                .is_some_and(|info| !info.branches.contains_key(name)) =>
                        {
                            continue
                        }
                        _ => return Ok(None),
                    }
                };
                let Some(reason) = reason else {
                    return Ok(None);
                };
                problem = reason;
            }
        }
        Ok(Some(problem))
    }
}
