use argentic_harness::policy::subcommands;

#[test]
fn shell_composition_keeps_quoted_text_and_nested_command_ranges() {
    for argument in [
        "",
        "café",
        "hello; true",
        "# comment",
        "line\nbreak",
        "a | cat && b",
    ] {
        let command = format!("printf '%s' '{argument}'");
        for separator in ["; ", "\n", " && ", " || ", " | "] {
            let source = format!("{command}{separator}echo \"$(printf done)\"");
            assert_eq!(
                subcommands(&source).unwrap(),
                [command.as_str(), "echo \"$(printf done)\"", "printf done"],
                "{source}"
            );
        }
    }
}

#[test]
fn shell_parser_rejects_unterminated_quotes_and_invalid_input() {
    for text in ["", "café", "a && b", "line\nbreak"] {
        assert!(subcommands(&format!("printf '%s' '{text}")).is_err());
        assert!(subcommands(&format!("printf '%s' '{text}\0'")).is_err());
    }
    assert!(subcommands(&format!("echo '{}'", "é".repeat(32 * 1024))).is_err());
}
