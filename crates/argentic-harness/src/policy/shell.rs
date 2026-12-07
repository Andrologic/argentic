use std::{
    borrow::Cow,
    collections::HashMap,
    ops::ControlFlow,
    time::{Duration, Instant},
};
use tree_sitter::{Node, ParseOptions, Parser};

mod commands;

/// Match raw Bash command text, including redirections and nested commands.
pub fn subcommands(source: &str) -> Result<Vec<&str>, String> {
    Ok(parse(source)?.commands)
}

pub(crate) struct ParsedShell<'a> {
    pub commands: Vec<&'a str>,
    pub restriction_subjects: Vec<Cow<'a, str>>,
    pub opaque: bool,
}

pub(crate) fn parse(source: &str) -> Result<ParsedShell<'_>, String> {
    if source.len() > 64 * 1024 || source.contains('\0') {
        return Err("Invalid shell command length or NUL byte".into());
    }
    let mut parser = Parser::new();
    parser
        .set_language(&tree_sitter_bash::LANGUAGE.into())
        .map_err(|error| error.to_string())?;
    let end = Instant::now() + Duration::from_millis(250);
    let mut progress = |_: &tree_sitter::ParseState| {
        if Instant::now() >= end {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    };
    let tree = parser
        .parse_with_options(
            &mut |offset, _| source.as_bytes().get(offset..).unwrap_or_default(),
            None,
            Some(ParseOptions::new().progress_callback(&mut progress)),
        )
        .ok_or("Shell parsing exceeded its budget")?;
    let root = tree.root_node();
    if root.has_error() {
        return Err("Invalid Bash syntax".into());
    }

    let mut commands = Vec::new();
    let mut restrictions = Vec::new();
    let mut opaque = source.contains("\\\n");
    let mut redirects = HashMap::new();
    let mut pending = vec![root];
    while let Some(node) = pending.pop() {
        if node.kind() == "redirected_statement" {
            if let Some(command) = node.child_by_field_name("body").and_then(last_command) {
                // The grammar sometimes attaches redirections to the whole
                // pipeline. Bash attaches them to its final command.
                redirects.insert(command.id(), redirection_end(node));
            } else {
                commands.push(&source[node.start_byte()..redirection_end(node)]);
            }
        } else if is_command(node) {
            let end = redirects
                .remove(&node.id())
                .unwrap_or_default()
                .max(node.end_byte());
            commands.push(&source[node.start_byte()..end]);
            if node.kind() == "command" {
                opaque |= command_restrictions(node, source, end, &mut restrictions);
            }
        }
        opaque = opaque
            || match node.kind() {
                "function_definition" => true,
                "arithmetic_expansion" => !literal_arithmetic(node),
                "compound_statement" if arithmetic_command(node) => !literal_arithmetic(node),
                "c_style_for_statement" => !literal_counter_loop(node, source),
                // Only `[[ ]]` evaluates numeric operands as arithmetic;
                // `[` and `test` require plain integers.
                "binary_expression" if inside_double_bracket(node, source) => {
                    node.child_by_field_name("operator")
                        .is_some_and(|op| commands::numeric_operator(&source[op.byte_range()]))
                        && ["left", "right"].iter().any(|field| {
                            node.child_by_field_name(*field).is_none_or(|operand| {
                                !literal_arithmetic(operand)
                                    && !commands::literal_integer(&source[operand.byte_range()])
                            })
                        })
                }
                "variable_assignment" => node.child_by_field_name("name").is_some_and(|name| {
                    if let Some(array) = name.child_by_field_name("name") {
                        return commands::code_running_env(&source[array.byte_range()], None);
                    }
                    let start = node
                        .child_by_field_name("value")
                        .map_or(node.end_byte(), |value| value.start_byte());
                    let value = (&source[name.end_byte()..start] == "=")
                        .then(|| &source[start..node.end_byte()]);
                    commands::code_running_env(&source[name.byte_range()], value)
                }),
                "declaration_command" => {
                    let mut cursor = node.walk();
                    let sensitive = node.named_children(&mut cursor).any(|word| {
                        let text = commands::unquote(&source[word.byte_range()]);
                        let (name, value) = text
                            .split_once('=')
                            .map_or((text, None), |(name, value)| (name, Some(value)));
                        commands::code_running_env(name, value) || commands::short_flag(text, b"in")
                    });
                    sensitive
                }
                "expansion" => {
                    let mut cursor = node.walk();
                    source[node.byte_range()].starts_with("${!")
                        || (node
                            .child_by_field_name("operator")
                            .is_some_and(|op| op.kind() == ":")
                            && node
                                .named_children(&mut cursor)
                                .skip(1)
                                .any(|part| !literal_arithmetic(part)))
                }
                "subscript" => node.child_by_field_name("index").is_none_or(|index| {
                    !literal_arithmetic(index) && !matches!(&source[index.byte_range()], "@" | "*")
                }),
                "word" | "string" | "raw_string" | "ansi_c_string" | "concatenation" => {
                    let word = &source[node.byte_range()];
                    word.contains('[')
                        && (word.contains('`') || word.contains("$(") || word.contains("${"))
                }
                _ => false,
            };
        for i in (0..node.named_child_count()).rev() {
            pending.extend(node.named_child(i as u32));
        }
    }
    if commands.is_empty() {
        return Err("No shell commands found".into());
    }
    Ok(ParsedShell {
        commands,
        restriction_subjects: restrictions,
        opaque,
    })
}

fn command_restrictions<'a>(
    node: Node<'_>,
    source: &'a str,
    end: usize,
    restrictions: &mut Vec<Cow<'a, str>>,
) -> bool {
    let Some(name) = node.child_by_field_name("name") else {
        return true;
    };
    let mut cursor = node.walk();
    let spans: Vec<_> = std::iter::once(name)
        .chain(node.children_by_field_name("argument", &mut cursor))
        .map(|word| word.byte_range())
        .collect();
    let words: Vec<_> = spans.iter().map(|span| &source[span.clone()]).collect();
    let mut index = 0;
    // Bound the work on nested wrappers, which each add a matching subject.
    for _ in 0..16 {
        let word = words[index];
        if !plain_word(word) && word != "[" {
            return true;
        }
        let basename = word.rsplit('/').next().unwrap_or(word);
        let name = commands::normalize(basename);
        if spans[index].start != node.start_byte() {
            restrictions.push(source[spans[index].start..end].into());
        }
        let tail = &source[spans[index].end..end];
        if basename != word {
            restrictions.push(source[spans[index].end - basename.len()..end].into());
        }
        if name != basename {
            restrictions.push(format!("{name}{tail}").into());
        }
        let args = &words[index + 1..];
        match commands::wrapper_target(name, args) {
            Err(()) => return true,
            Ok(Some(skip)) if skip == args.len() => return false,
            Ok(Some(skip)) => index += skip + 1,
            Ok(None) => {
                if name == "git" {
                    let Ok(subcommand) = commands::git_subcommand(args) else {
                        return true;
                    };
                    if subcommand > 0 && subcommand < args.len() {
                        restrictions.push(
                            format!("git {}", &source[spans[index + 1 + subcommand].start..end])
                                .into(),
                        );
                    }
                    return commands::opaque_git(&args[subcommand..]);
                }
                return commands::opaque(name, args, || attached_stdin(node, source));
            }
        }
    }
    true
}

fn plain_word(word: &str) -> bool {
    !word.is_empty()
        && word.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'/' | b'-' | b'+' | b':')
        })
}

fn redirection_end(node: Node<'_>) -> usize {
    let mut cursor = node.walk();
    node.children_by_field_name("redirect", &mut cursor)
        .map(|redirect| {
            if redirect.kind() != "heredoc_redirect" {
                return redirect.end_byte();
            }
            // The grammar stores arguments and redirects after the delimiter
            // under the here-doc. Its body and following commands are separate.
            let mut cursor = redirect.walk();
            let end = redirect
                .children(&mut cursor)
                .enumerate()
                .filter(|(index, child)| {
                    child.kind() == "heredoc_start"
                        || matches!(
                            redirect.field_name_for_child(*index as u32),
                            Some("argument" | "redirect")
                        )
                })
                .map(|(_, child)| child.end_byte())
                .max()
                .unwrap_or(redirect.end_byte());
            end
        })
        .max()
        .unwrap_or(node.end_byte())
}

fn inside_double_bracket(node: Node<'_>, source: &str) -> bool {
    let mut current = node.parent();
    while let Some(parent) = current {
        if parent.kind() == "test_command" {
            return source[parent.byte_range()].starts_with("[[");
        }
        current = parent.parent();
    }
    // A numeric comparison outside any test command: stay conservative.
    true
}

fn attached_stdin(command: Node<'_>, source: &str) -> bool {
    let mut node = command;
    for _ in 0..32 {
        let mut cursor = node.walk();
        let redirects_stdin =
            node.children_by_field_name("redirect", &mut cursor)
                .any(|redirect| {
                    matches!(redirect.kind(), "heredoc_redirect" | "herestring_redirect")
                        && redirect
                            .child_by_field_name("descriptor")
                            .is_none_or(|fd| &source[fd.byte_range()] == "0")
                });
        if redirects_stdin
            && node
                .child_by_field_name("body")
                .and_then(last_command)
                .is_none_or(|last| last == command)
        {
            return true;
        }
        let Some(parent) = node.parent() else {
            return false;
        };
        if parent.kind() == "pipeline"
            && node
                .prev_sibling()
                .is_some_and(|prev| matches!(prev.kind(), "|" | "|&"))
        {
            return true;
        }
        node = parent;
    }
    true
}

fn last_command(mut node: Node<'_>) -> Option<Node<'_>> {
    while matches!(node.kind(), "pipeline" | "negated_command") {
        node = node.named_child((node.named_child_count().checked_sub(1)?) as u32)?;
    }
    is_command(node).then_some(node)
}

fn is_command(node: Node<'_>) -> bool {
    match node.kind() {
        "command"
        | "declaration_command"
        | "unset_command"
        | "test_command"
        | "variable_assignments" => true,
        "compound_statement" => arithmetic_command(node),
        "variable_assignment" => node.parent().is_none_or(|parent| {
            !matches!(
                parent.kind(),
                "command" | "declaration_command" | "variable_assignments" | "variable_assignment"
            )
        }),
        _ => false,
    }
}

fn arithmetic_command(node: Node<'_>) -> bool {
    node.child(0).is_some_and(|child| child.kind() == "((")
}

fn literal_arithmetic(node: Node<'_>) -> bool {
    let mut pending = vec![node];
    while let Some(node) = pending.pop() {
        match node.kind() {
            "number" if node.named_child_count() == 0 => continue,
            "arithmetic_expansion"
            | "compound_statement"
            | "binary_expression"
            | "parenthesized_expression"
            | "unary_expression"
            | "ternary_expression" => {
                let mut cursor = node.walk();
                pending.extend(node.named_children(&mut cursor));
            }
            _ => return false,
        }
    }
    true
}

fn literal_counter_loop(node: Node<'_>, source: &str) -> bool {
    let (Some(init), Some(test), Some(update), Some(body)) = (
        node.child_by_field_name("initializer"),
        node.child_by_field_name("condition"),
        node.child_by_field_name("update"),
        node.child_by_field_name("body"),
    ) else {
        return false;
    };
    let mut cursor = node.walk();
    for field in ["initializer", "condition", "update"] {
        if node.children_by_field_name(field, &mut cursor).count() != 1 {
            return false;
        }
    }
    let Some(counter) = init.child_by_field_name("name") else {
        return false;
    };
    let counter = &source[counter.byte_range()];
    // Exclude Bash's special variables, whose reads can differ from the
    // value assigned in the initializer.
    if !counter
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_lowercase)
        || !init
            .child_by_field_name("value")
            .is_some_and(literal_arithmetic)
        || !test
            .child_by_field_name("left")
            .is_some_and(|left| &source[left.byte_range()] == counter)
        || !test
            .child_by_field_name("operator")
            .is_some_and(|op| matches!(op.kind(), "<" | "<=" | ">" | ">=" | "==" | "!="))
        || !test
            .child_by_field_name("right")
            .is_some_and(literal_arithmetic)
    {
        return false;
    }
    let update = &source[update.byte_range()];
    let advances_counter = ["++", "--"].iter().any(|op| {
        update.strip_prefix(op) == Some(counter) || update.strip_suffix(op) == Some(counter)
    });
    // Only admit bodies that cannot change the counter in the current shell.
    advances_counter
        && body.named_children(&mut cursor).all(|statement| {
            statement.kind() == "comment"
                || (statement.kind() == "command"
                    && statement.child_by_field_name("name").is_some_and(|name| {
                        matches!(
                            &source[name.byte_range()],
                            ":" | "true" | "false" | "echo" | "printf"
                        )
                    })
                    && statement.named_child(0) == statement.child_by_field_name("name"))
        })
}
