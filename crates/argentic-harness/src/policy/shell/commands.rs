//! Classify submitted command text. Project files and executable contents
//! are outside the scope of these checks.

pub(super) fn unquote(word: &str) -> &str {
    for quote in ['\'', '"'] {
        if let Some(value) = word
            .strip_prefix(quote)
            .and_then(|word| word.strip_suffix(quote))
        {
            return value;
        }
    }
    word
}

fn dynamic(word: &str) -> bool {
    word.contains(['$', '`', '\\', '\'', '"'])
}

fn expansion(raw: &str) -> bool {
    !(raw.starts_with('\'') && raw.ends_with('\'')) && raw.contains(['$', '`', '\\'])
}

pub(super) fn code_running_env(name: &str, value: Option<&str>) -> bool {
    let git_metadata = matches!(
        name,
        "GIT_TERMINAL_PROMPT"
            | "GIT_AUTHOR_NAME"
            | "GIT_AUTHOR_EMAIL"
            | "GIT_AUTHOR_DATE"
            | "GIT_COMMITTER_NAME"
            | "GIT_COMMITTER_EMAIL"
            | "GIT_COMMITTER_DATE"
    );
    (name.starts_with("GIT_")
        && !git_metadata
        && !(name == "GIT_PAGER" && value.map(unquote).is_some_and(|v| matches!(v, "" | "cat"))))
        || matches!(
            name,
            "BASH_ENV"
                | "BASHOPTS"
                | "ENV"
                | "SHELLOPTS"
                | "PROMPT_COMMAND"
                | "LD_PRELOAD"
                | "LD_LIBRARY_PATH"
                | "LD_AUDIT"
                | "DYLD_INSERT_LIBRARIES"
                | "DYLD_LIBRARY_PATH"
                | "PAGER"
                | "MANPAGER"
                | "LESSOPEN"
                | "EDITOR"
                | "VISUAL"
                | "NODE_OPTIONS"
                | "PERL5OPT"
                | "PERL5LIB"
                | "PYTHONSTARTUP"
                | "PYTHONPATH"
                | "RUBYOPT"
                | "RUBYLIB"
                | "PATH"
        )
}

pub(super) fn normalize(basename: &str) -> &str {
    let name = basename
        .trim_end_matches("-dbg")
        .trim_end_matches(".static");
    for interpreter in [
        "bash", "sh", "dash", "zsh", "ksh", "ash", "fish", "csh", "tcsh", "python", "pypy", "perl",
        "ruby", "php", "nodejs", "node", "lua", "luajit", "julia", "tclsh",
    ] {
        if let Some(suffix) = name.strip_prefix(interpreter) {
            let suffix = suffix.trim_start_matches('-');
            if suffix.starts_with(|c: char| c.is_ascii_digit())
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || byte == b'.')
            {
                return interpreter;
            }
        }
    }
    name
}

pub(super) fn short_flag(word: &str, flags: &[u8]) -> bool {
    word.strip_prefix('-').is_some_and(|group| {
        !group.starts_with('-') && group.bytes().any(|flag| flags.contains(&flag))
    })
}

// Number of arguments used by an option that takes a value, including the
// option itself. GNU long options and short options can attach the value.
fn valued_option(word: &str, short: &[u8], long: &[&str]) -> Option<usize> {
    if long.contains(&word) {
        return Some(2);
    }
    if word
        .split_once('=')
        .is_some_and(|(key, _)| long.contains(&key))
    {
        return Some(1);
    }
    if word.starts_with('-')
        && word
            .as_bytes()
            .get(1)
            .is_some_and(|flag| short.contains(flag))
    {
        return Some(if word.len() == 2 { 2 } else { 1 });
    }
    None
}

// Ok(None) identifies an ordinary executable. A wrapper with no target
// returns args.len(), while an option we cannot interpret stays opaque.
pub(super) fn wrapper_target(name: &str, args: &[&str]) -> Result<Option<usize>, ()> {
    let (short, long, switches): (&[u8], &[&str], &[&str]) = match name {
        "env" => (
            b"uC",
            &["--unset", "--chdir"],
            &[
                "-",
                "-i",
                "--ignore-environment",
                "-0",
                "--null",
                "-v",
                "--debug",
            ],
        ),
        "timeout" => (
            b"sk",
            &["--signal", "--kill-after"],
            &["--foreground", "--preserve-status", "-v", "--verbose"],
        ),
        "nice" => (b"n", &["--adjustment"], &[]),
        "ionice" => (b"cn", &["--class", "--classdata"], &["-t", "--ignore"]),
        "stdbuf" => (b"ioe", &["--input", "--output", "--error"], &[]),
        "setsid" => (b"", &[], &["-c", "--ctty", "-f", "--fork", "-w", "--wait"]),
        "nohup" | "chronic" => (b"", &[], &[]),
        _ => return Ok(None),
    };
    let mut index = 0;
    while let Some(&raw) = args.get(index) {
        let word = unquote(raw);
        if dynamic(word) {
            return Err(());
        }
        if word == "--" {
            index += 1;
            break;
        }
        if matches!(word, "--help" | "--version") {
            return Ok(Some(args.len()));
        }
        if switches.contains(&word) || (name == "nice" && negative_number(word)) {
            index += 1;
        } else if let Some(count) = valued_option(word, short, long) {
            if index + count > args.len()
                || args[index + 1..index + count]
                    .iter()
                    .any(|word| dynamic(unquote(word)))
            {
                return Err(());
            }
            index += count;
        } else if word.starts_with('-') {
            return Err(());
        } else {
            break;
        }
    }
    if name == "timeout" && index < args.len() {
        // The next operand is the duration, followed by the executable.
        if !unquote(args[index]).starts_with(|c: char| c.is_ascii_digit() || c == '.') {
            return Err(());
        }
        index += 1;
    }
    if name == "env" {
        while let Some((key, value)) = args.get(index).and_then(|arg| unquote(arg).split_once('='))
        {
            if key.is_empty() || code_running_env(key, Some(value)) || dynamic(unquote(args[index]))
            {
                return Err(());
            }
            index += 1;
        }
    }
    Ok(Some(index))
}

fn negative_number(word: &str) -> bool {
    word.strip_prefix('-').is_some_and(|number| {
        !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
    })
}

pub(super) fn opaque(name: &str, args: &[&str], has_stdin: impl Fn() -> bool) -> bool {
    let any = |test: fn(&str) -> bool| args.iter().any(|arg| test(unquote(arg)));
    let options = |short: &[u8], long: &[&str]| has_option(args, short, long);
    if name == "ld.so"
        || name.starts_with("ld-linux") && name.contains(".so")
        || name.starts_with("ld-musl") && name.contains(".so")
    {
        return true;
    }
    let interpreter = |code: &[u8], values: &[u8], long_code: &[&str], long_values: &[&str]| {
        interpreter(name, args, code, values, long_code, long_values) || has_stdin()
    };
    match name {
        "eval" | "source" | "." | "exec" | "xargs" | "bash" | "sh" | "dash" | "zsh" | "ksh"
        | "ash" | "fish" | "csh" | "tcsh" | "alias" | "unalias" | "command" | "builtin"
        | "enable" | "hash" | "shopt" | "trap" | "time" | "coproc" | "let" | "mapfile"
        | "readarray" | "complete" | "compgen" | "watch" | "sudo" | "doas" | "flock"
        | "unbuffer" | "script" | "busybox" | "toybox" | "strace" | "chroot" | "unshare"
        | "nsenter" | "taskset" | "chrt" | "prlimit" | "systemd-run" | "parallel" | "su"
        | "runuser" | "ed" | "expect" | "npx" | "setpriv" | "setarch" | "linux32" | "linux64"
        | "capsh" | "fakeroot" | "proot" | "ltrace" | "valgrind" | "catchsegv" | "pkexec"
        | "dbus-run-session" | "xvfb-run" | "tmux" | "screen" | "bunx" | "uvx" => true,
        "python" | "pypy" | "ipython" => interpreter(b"ci", b"WX", &[], &[]),
        "perl" => interpreter(b"eEpMm", b"I", &[], &[]),
        "ruby" => interpreter(b"epr", b"I", &[], &[]),
        "php" => interpreter(
            b"rBRFE",
            b"c",
            &[
                "--run",
                "--process-begin",
                "--process-code",
                "--process-file",
                "--process-end",
                "--define",
            ],
            &[],
        ),
        "node" | "nodejs" => interpreter(
            b"epri",
            b"",
            &[
                "--eval",
                "--print",
                "--require",
                "--import",
                "--loader",
                "--experimental-loader",
                "--interactive",
            ],
            &[],
        ),
        "lua" | "luajit" => interpreter(b"elji", b"", &[], &[]),
        "julia" => interpreter(
            b"eEL",
            b"JpO",
            &["--eval", "--print", "--load"],
            &["--project", "--threads"],
        ),
        "Rscript" | "R" | "groovy" | "elixir" | "ghci" | "racket" => {
            interpreter(b"e", b"", &[], &[])
        }
        "guile" => interpreter(b"c", b"Ls", &[], &[]),
        "osascript" => interpreter(b"e", b"ls", &[], &[]),
        "pwsh" | "powershell" => {
            args.is_empty()
                || has_stdin()
                || any(|arg| {
                    matches!(
                        arg.to_ascii_lowercase().as_str(),
                        "-" | "-c"
                            | "-command"
                            | "-commandwithargs"
                            | "-encodedcommand"
                            | "-e"
                            | "-ec"
                            | "-enc"
                    )
                })
        }
        "tclsh" => interpreter(b"c", b"", &[], &[]),
        "erl" | "sbcl" => args.is_empty() || options(b"", &["-eval", "--eval"]) || has_stdin(),
        "deno" | "bun" => {
            has_stdin()
                || args.first().is_none_or(|arg| {
                    matches!(
                        unquote(arg),
                        "eval"
                            | "repl"
                            | "exec"
                            | "x"
                            | "bunx"
                            | "-e"
                            | "--eval"
                            | "-p"
                            | "--print"
                    )
                })
        }
        "vim" | "vi" | "nvim" | "ex" | "view" => {
            any(|arg| arg.starts_with('+') || short_flag(arg, b"cS") || arg == "--cmd")
        }
        "less" => any(|arg| arg.starts_with('+')),
        "sg" => options(b"c", &[]),
        "gdb" => options(
            b"x",
            &[
                "-ex",
                "--ex",
                "-iex",
                "--iex",
                "-batch",
                "--batch",
                "--command",
            ],
        ),
        "xterm" => options(b"e", &[]),
        "emacs" => options(b"", &["--eval", "-eval", "--execute", "-batch", "--batch"]),
        "ssh" => ssh_command(args),
        "scp" | "sftp" => options(b"S", &[]),
        "tar" => args
            .iter()
            .map(|arg| unquote(arg))
            .enumerate()
            .any(|(index, arg)| {
                short_flag(arg, b"FI")
                    || (index == 0 && !arg.starts_with('-') && arg.contains(['F', 'I']))
                    || valued_option(
                        arg,
                        b"",
                        &[
                            "--to-command",
                            "--use-compress-program",
                            "--rsh-command",
                            "--rmt-command",
                            "--info-script",
                            "--new-volume-script",
                        ],
                    )
                    .is_some()
                    || arg.starts_with("--checkpoint-action=exec=")
                    || (arg == "--checkpoint-action"
                        && args
                            .get(index + 1)
                            .is_some_and(|value| unquote(value).starts_with("exec=")))
            }),
        "rsync" => any(|arg| {
            short_flag(arg, b"e") || valued_option(arg, b"", &["--rsh", "--rsync-path"]).is_some()
        }),
        "zip" => options(b"", &["-TT", "--unzip-command"]),
        "sqlite3" => any(|arg| arg.contains(".shell") || arg.contains(".system")) || has_stdin(),
        "dc" => any(|arg| arg.contains('!')) || has_stdin(),
        "psql" => any(|arg| arg.contains("\\!") || arg.starts_with('!')) || has_stdin(),
        "make" | "gmake" => {
            options(b"E", &["--eval"])
                || any(|arg| {
                    arg.split_once('=').is_some_and(|(key, _)| {
                        matches!(
                            key.trim_end_matches([':', '+', '?', '!', ' ']),
                            "SHELL" | ".SHELLFLAGS" | "CC" | "CXX"
                        )
                    })
                })
        }
        "npm" => package_subcommand(args, &["exec", "x"]),
        "pnpm" | "yarn" => package_subcommand(args, &["exec", "dlx"]),
        "uv" | "poetry" | "pipx" | "rustup" | "nix" => package_subcommand(args, &["run"]),
        "bundle" | "asdf" => package_subcommand(args, &["exec"]),
        "mise" => package_subcommand(args, &["exec", "x"]),
        "nix-shell" => options(b"", &["--run", "--command"]),
        "awk" | "gawk" | "mawk" | "nawk" => awk(args),
        "sed" | "gsed" => sed(args),
        "printf" => args
            .first()
            .is_some_and(|arg| unquote(arg).starts_with("-v")),
        "read" => any(|arg| arg.contains('[')),
        "find" => any(|arg| dynamic(arg) || matches!(arg, "-exec" | "-execdir" | "-ok" | "-okdir")),
        _ => false,
    }
}

fn has_option(args: &[&str], short: &[u8], long: &[&str]) -> bool {
    args.iter()
        .map(|arg| unquote(arg))
        .take_while(|arg| *arg != "--")
        .any(|arg| valued_option(arg, short, long).is_some())
}

fn ssh_command(args: &[&str]) -> bool {
    let mut args = args
        .iter()
        .map(|arg| unquote(arg))
        .take_while(|arg| *arg != "--");
    while let Some(arg) = args.next() {
        let Some(option) = arg.strip_prefix("-o") else {
            continue;
        };
        let option = if option.is_empty() {
            args.next().unwrap_or_default()
        } else {
            option
        };
        let key = option.split(['=', ' ', '\t']).next().unwrap_or_default();
        if dynamic(option)
            || key.eq_ignore_ascii_case("ProxyCommand")
            || key.eq_ignore_ascii_case("LocalCommand")
        {
            return true;
        }
    }
    false
}

fn package_subcommand(args: &[&str], launchers: &[&str]) -> bool {
    let mut args = args.iter().map(|arg| unquote(arg));
    while let Some(arg) = args.next() {
        if dynamic(arg) {
            return true;
        }
        if !arg.starts_with('-') {
            return launchers.contains(&arg);
        }
        if valued_option(
            arg,
            b"Cw",
            &[
                "--prefix",
                "--workspace",
                "--cache",
                "--userconfig",
                "--cwd",
                "--dir",
                "--directory",
                "--project",
                "--python",
                "--cd",
                "--env",
            ],
        ) == Some(2)
        {
            args.next();
        }
    }
    false
}

fn interpreter(
    name: &str,
    args: &[&str],
    code: &[u8],
    values: &[u8],
    long_code: &[&str],
    long_values: &[&str],
) -> bool {
    let mut args = args.iter().map(|arg| unquote(arg));
    while let Some(word) = args.next() {
        if dynamic(word) {
            return true;
        }
        if word == "--" {
            return args.next().is_none_or(stdin_script);
        }
        if !word.starts_with('-') || word == "-" {
            return stdin_script(word);
        }
        if matches!(word, "--help" | "--version")
            || word == "-v" && matches!(name, "perl" | "node" | "nodejs" | "php")
            || word == "-V" && matches!(name, "python" | "pypy")
        {
            return false;
        }
        if valued_option(word, b"", long_code).is_some() {
            return true;
        }
        if let Some(count) = valued_option(word, values, long_values) {
            if count == 2 {
                args.next();
            }
            continue;
        }
        // A value-taking flag consumes the rest of a short option group.
        if let Some(group) = word
            .strip_prefix('-')
            .filter(|group| !group.starts_with('-'))
        {
            for (index, flag) in group.bytes().enumerate() {
                if code.contains(&flag) {
                    return true;
                }
                if flag == b'm' && matches!(name, "python" | "pypy" | "ipython") {
                    // Python's -m selects a module and ends interpreter options.
                    return index + 1 == group.len() && args.next().is_none_or(dynamic);
                }
                if values.contains(&flag) {
                    break;
                }
            }
        }
    }
    // No script operand: the interpreter reads the shell's stdin, which is
    // /dev/null unless a pipe, heredoc or redirect attaches one (checked by
    // the caller).
    false
}

fn stdin_script(word: &str) -> bool {
    matches!(word, "-" | "/dev/stdin" | "/dev/fd/0" | "/proc/self/fd/0") || dynamic(word)
}

pub(super) fn numeric_operator(word: &str) -> bool {
    matches!(word, "-eq" | "-ne" | "-lt" | "-le" | "-gt" | "-ge")
}

pub(super) fn literal_integer(word: &str) -> bool {
    let word = unquote(word);
    // These special parameters always expand to decimal integers.
    if matches!(
        word,
        "$?" | "$#" | "$$" | "$!" | "${?}" | "${#}" | "${$}" | "${!}"
    ) {
        return true;
    }
    let digits = word.strip_prefix(['+', '-']).unwrap_or(word);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

fn awk(args: &[&str]) -> bool {
    let mut args = args.iter().copied();
    let mut options = true;
    let mut program = None;
    while let Some(raw) = args.next() {
        let arg = unquote(raw);
        if options && arg == "--" {
            options = false;
        } else if options && arg.starts_with('-') && arg != "-" {
            if valued_option(arg, b"fiE", &["--file", "--include", "--load", "--exec"]).is_some() {
                return true;
            }
            if let Some(count) = valued_option(arg, b"e", &["--source"]) {
                let source = if count == 2 {
                    args.next()
                } else {
                    arg.strip_prefix("--source=")
                        .or_else(|| arg.strip_prefix("-e"))
                };
                if source.is_some_and(|raw| expansion(raw) || awk_program(unquote(raw))) {
                    return true;
                }
            }
            if valued_option(arg, b"Fv", &["--field-separator", "--assign"]) == Some(2) {
                args.next();
            }
        } else if program.is_none() {
            if expansion(raw) {
                return true;
            }
            program = Some(arg);
        }
    }
    program.is_some_and(awk_program)
}

fn awk_program(script: &str) -> bool {
    script.contains(['|', '`'])
        || script.contains("getline")
        || script.match_indices("system").any(|(index, _)| {
            script[index + "system".len()..]
                .trim_start()
                .starts_with('(')
        })
}

fn sed(args: &[&str]) -> bool {
    let mut args = args.iter().copied();
    let mut options = true;
    let mut program = None;
    let mut explicit_program = false;
    while let Some(raw) = args.next() {
        let arg = unquote(raw);
        if options && arg == "--" {
            options = false;
        } else if options && arg.starts_with('-') && arg != "-" {
            let (script, flags) = if let Some((flags, script)) = arg.split_once('=') {
                (Some(script), flags)
            } else {
                (None, arg)
            };
            if flags == "--file" {
                return true;
            }
            if flags == "--expression" {
                explicit_program = true;
                if script.or_else(|| args.next()).is_some_and(sed_expression) {
                    return true;
                }
                continue;
            }
            if let Some(group) = arg
                .strip_prefix('-')
                .filter(|group| !group.starts_with('-'))
            {
                for (offset, flag) in group.char_indices() {
                    match flag {
                        'f' => return true,
                        'e' => {
                            explicit_program = true;
                            let attached = &group[offset + 1..];
                            if (if attached.is_empty() {
                                args.next()
                            } else {
                                Some(attached)
                            })
                            .is_some_and(sed_expression)
                            {
                                return true;
                            }
                            break;
                        }
                        'i' => break, // An optional backup suffix consumes the rest of the group.
                        _ => {}
                    }
                }
            }
        } else if program.is_none() {
            program = Some(raw);
        }
    }
    !explicit_program && program.is_some_and(sed_expression)
}

fn sed_expression(raw: &str) -> bool {
    if expansion(raw) {
        return true;
    }
    let program = unquote(raw);
    let mut script = program.bytes().peekable();
    while script.peek().is_some() {
        // Addresses and command modifiers precede the command letter.
        while let Some(byte) = script.next() {
            match byte {
                b'/' => {
                    skip_sed_field(&mut script, b'/');
                }
                b'\\' => {
                    if let Some(delimiter) = script.next() {
                        skip_sed_field(&mut script, delimiter);
                    }
                }
                b'0'..=b'9'
                | b' '
                | b'\t'
                | b'\r'
                | b','
                | b'$'
                | b'!'
                | b'~'
                | b'+'
                | b'-'
                | b'{'
                | b'}'
                | b';'
                | b'\n' => {}
                b'e' | b'w' | b'W' => return true,
                b's' | b'y' => {
                    if let Some(delimiter) = script.next() {
                        skip_sed_field(&mut script, delimiter);
                        skip_sed_field(&mut script, delimiter);
                    }
                    if byte == b's' {
                        while let Some(&flag) = script.peek() {
                            if matches!(flag, b';' | b'\n' | b'}') {
                                break;
                            }
                            if matches!(flag, b'e' | b'w') {
                                return true;
                            }
                            script.next();
                        }
                    }
                    break;
                }
                b'#' | b'a' | b'i' | b'c' | b'r' | b'R' => {
                    skip_sed_field(&mut script, b'\n');
                    break;
                }
                _ => {
                    while script
                        .next_if(|byte| !matches!(byte, b';' | b'\n' | b'}'))
                        .is_some()
                    {}
                    break;
                }
            }
        }
    }
    false
}

fn skip_sed_field(script: &mut impl Iterator<Item = u8>, delimiter: u8) {
    while let Some(byte) = script.next() {
        if byte == delimiter {
            break;
        }
        if byte == b'\\' {
            script.next();
        }
    }
}

pub(super) fn git_subcommand(args: &[&str]) -> Result<usize, ()> {
    let mut index = 0;
    while let Some(arg) = args.get(index).map(|arg| unquote(arg)) {
        if dynamic(arg) {
            return Err(());
        }
        match arg {
            "-p"
            | "--paginate"
            | "-P"
            | "--no-pager"
            | "--bare"
            | "--no-replace-objects"
            | "--no-optional-locks"
            | "--literal-pathspecs"
            | "--glob-pathspecs"
            | "--noglob-pathspecs"
            | "--icase-pathspecs" => index += 1,
            "--" => return Ok(index + 1),
            _ => {
                if let Some(count) = valued_option(arg, b"c", &["--config-env"]) {
                    let setting = if count == 2 {
                        unquote(args.get(index + 1).ok_or(())?)
                    } else {
                        arg.strip_prefix("--config-env=").unwrap_or(&arg[2..])
                    };
                    if dynamic(setting) || git_code_config(setting) {
                        return Err(());
                    }
                    index += count;
                } else if let Some(count) = valued_option(
                    arg,
                    b"C",
                    &["--git-dir", "--work-tree", "--namespace", "--super-prefix"],
                ) {
                    if count == 2 && dynamic(unquote(args.get(index + 1).ok_or(())?)) {
                        return Err(());
                    }
                    index += count;
                } else if !arg.starts_with('-')
                    || matches!(arg, "-v" | "--version" | "-h" | "--help")
                {
                    break;
                } else {
                    return Err(());
                }
            }
        }
    }
    Ok(index)
}

fn git_code_config(setting: &str) -> bool {
    let (key, value) = setting.split_once('=').unwrap_or((setting, ""));
    let key = key.to_ascii_lowercase();
    value.starts_with('!')
        || key.starts_with("alias.")
        || key.starts_with("filter.")
        || key.starts_with("pager.")
        || key.starts_with("difftool.")
        || key.starts_with("mergetool.")
        || key.starts_with("credential.")
        || key.starts_with("include.")
        || key.starts_with("includeif.")
        || matches!(
            key.as_str(),
            "core.fsmonitor"
                | "core.hookspath"
                | "core.sshcommand"
                | "core.gitproxy"
                | "core.editor"
                | "core.pager"
                | "core.askpass"
                | "sequence.editor"
                | "diff.external"
                | "gpg.program"
                | "protocol.allow"
                | "protocol.ext.allow"
        )
        || (key.starts_with("diff.") && (key.ends_with(".textconv") || key.ends_with(".command")))
        || (key.starts_with("merge.") && key.ends_with(".driver"))
}

pub(super) fn opaque_git(args: &[&str]) -> bool {
    let Some((&subcommand, args)) = args.split_first() else {
        return false;
    };
    let subcommand = unquote(subcommand);
    if dynamic(subcommand) {
        return true;
    }
    let options = |short: &[u8], long: &[&str]| has_option(args, short, long);
    match subcommand {
        "config" => git_config_writes(args),
        "rebase" => options(b"x", &["--exec"]) || git_switch_group(args, b"x", b"iqv"),
        "bisect" | "submodule" => args
            .iter()
            .map(|arg| unquote(arg))
            .find(|arg| !arg.starts_with('-'))
            .is_some_and(|arg| {
                dynamic(arg)
                    || matches!(
                        (subcommand, arg),
                        ("bisect", "run") | ("submodule", "foreach")
                    )
            }),
        "filter-branch" | "am" => true,
        "fetch" | "ls-remote" | "clone" | "push" | "pull" | "archive" => {
            options(
                if subcommand == "clone" { b"u" } else { b"" },
                &["--upload-pack", "--receive-pack", "--exec"],
            ) || (subcommand == "clone" && git_switch_group(args, b"u", b"qvnls"))
                || args
                    .iter()
                    .map(|arg| unquote(arg))
                    .any(|arg| dynamic(arg) || arg.starts_with("ext::") || arg.contains("=ext::"))
        }
        "grep" => {
            options(b"O", &["--open-files-in-pager"])
                || git_switch_group(args, b"O", b"invwFGEPhHIlLczq")
        }
        "difftool" | "mergetool" => {
            options(b"x", &["--extcmd"]) || git_switch_group(args, b"x", b"ydg")
        }
        _ => false,
    }
}

// Only skip known switches before an attached value. A value-taking switch
// such as grep's -e makes later characters part of the operand.
fn git_switch_group(args: &[&str], code: &[u8], switches: &[u8]) -> bool {
    args.iter()
        .map(|arg| unquote(arg))
        .take_while(|arg| *arg != "--")
        .filter_map(|arg| arg.strip_prefix('-'))
        .any(|group| {
            group
                .bytes()
                .find(|flag| !switches.contains(flag))
                .is_some_and(|flag| code.contains(&flag))
        })
}

fn git_config_writes(args: &[&str]) -> bool {
    let mut args = args.iter().map(|arg| unquote(arg));
    let mut operands = Vec::new();
    let mut reading = false;
    while let Some(arg) = args.next() {
        match arg {
            "--get" | "--get-all" | "--get-regexp" | "--get-urlmatch" | "-l" | "--list" => {
                reading = true
            }
            "--system" | "--global" | "--local" | "--worktree" | "--show-origin"
            | "--show-scope" | "--name-only" | "--includes" | "--no-includes" | "-z" | "--null"
            | "--bool" | "--int" | "--bool-or-int" | "--path" => {}
            "--" => {
                operands.extend(args);
                break;
            }
            _ if dynamic(arg) => return true,
            _ if matches!(
                valued_option(arg, b"f", &["--file", "--blob", "--type"]),
                Some(2)
            ) =>
            {
                args.next();
            }
            _ if valued_option(arg, b"f", &["--file", "--blob", "--type"]).is_some() => {}
            _ if arg.starts_with('-') => return true,
            _ => operands.push(arg),
        }
    }
    if reading {
        return false;
    }
    match operands.as_slice() {
        ["get" | "list", ..] => false,
        ["set" | "unset" | "rename-section" | "remove-section" | "edit", ..] => true,
        _ => operands.len() > 1,
    }
}
