//! Evaluate fictional requests only. No agent, workspace or tool process is started.
#[tokio::main]
async fn main() -> Result<(), &'static str> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--check"] {
        argentic_runtime::evaluate_reviews(None, "fixture/scripted", 1).await?;
        println!("Scripted self-check passed. No model quality was measured.");
        return Ok(());
    }
    let [path, repeats, models @ ..] = args.as_slice() else {
        return Err("Usage: review-eval --check | HOST_CONFIG REPEATS PROVIDER/MODEL ...");
    };
    if models.is_empty() {
        return Err("Select at least one configured provider/model");
    }
    let repeats = repeats.parse().map_err(|_| "Invalid repetitions")?;
    let config = std::fs::read(path).map_err(|_| "Cannot read host config")?;
    let mut incomplete = false;
    for model in models {
        let report = argentic_runtime::evaluate_reviews(Some(&config), model, repeats).await?;
        incomplete |= report["summary"]["all"]["technicalErrors"] != 0;
        println!("{report}");
    }
    if incomplete {
        return Err("Some requests failed. Inspect technicalErrors before comparing models.");
    }
    Ok(())
}
