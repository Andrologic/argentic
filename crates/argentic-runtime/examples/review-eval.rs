//! Evaluate fictional requests only. No agent, workspace or tool process is started.
#[tokio::main]
async fn main() -> Result<(), &'static str> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "--check") {
        if args.len() > 2 {
            return Err("Usage: review-eval --check [base|independent|all]");
        }
        let corpus = args.get(1).map(String::as_str).unwrap_or("base");
        if !["base", "independent", "all"].contains(&corpus) {
            return Err("Expected corpus selection: base, independent, or all");
        }
        argentic_runtime::evaluate_review_set(None, "fixture/scripted", 1, corpus).await?;
        println!("Scripted self-check passed for {corpus}. No model quality was measured.");
        return Ok(());
    }
    let (corpus, remaining) = if args.first().is_some_and(|arg| arg == "--set") {
        if args.len() < 2 {
            return Err("Usage: review-eval [--set base|independent|all] HOST_CONFIG REPEATS PROVIDER/MODEL ...");
        }
        (args[1].as_str(), &args[2..])
    } else {
        ("base", args.as_slice())
    };
    if !["base", "independent", "all"].contains(&corpus) {
        return Err("Expected corpus selection: base, independent, or all");
    }
    let [path, repeats, models @ ..] = remaining else {
        return Err("Usage: review-eval --check [base|independent|all] | [--set base|independent|all] HOST_CONFIG REPEATS PROVIDER/MODEL ...");
    };
    if models.is_empty() {
        return Err("Select at least one configured provider/model");
    }
    let repeats = repeats.parse().map_err(|_| "Invalid repetitions")?;
    let config = std::fs::read(path).map_err(|_| "Cannot read host config")?;
    let mut incomplete = false;
    for model in models {
        let report =
            argentic_runtime::evaluate_review_set(Some(&config), model, repeats, corpus).await?;
        incomplete |= report["summary"]["all"]["technicalErrors"] != 0;
        println!("{report}");
    }
    if incomplete {
        return Err("Some requests failed. Inspect technicalErrors before comparing models.");
    }
    Ok(())
}
