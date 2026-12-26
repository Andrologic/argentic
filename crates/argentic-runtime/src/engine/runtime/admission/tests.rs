use super::*;
use serde_json::json;

fn scheduler(limits: serde_json::Value) -> AgentAdmission {
    let queue = AgentAdmission::default();
    queue
        .configure(serde_json::from_value(limits).unwrap())
        .unwrap();
    queue
}

impl RunAdmission {
    fn request(&self, requests: &[(&str, &str)], available: usize) -> Option<String> {
        let requests = requests
            .iter()
            .map(|(effect, harness)| Candidate {
                effect: (*effect).into(),
                resources: Arc::new(Resources::captured(
                    &self.limits,
                    (*harness).into(),
                    "fixture",
                )),
            })
            .collect();
        self.scheduler.lock().offer(&self.run, requests, available)
    }
}

#[test]
fn limits_are_strict_and_freeze_across_clones() {
    for value in [
        json!({"global":0}),
        json!({"harnesses":{"codex":0}}),
        json!({"group":{}}),
        json!({"groups":{"x":{"limit":0,"harnesses":["codex"]}}}),
        json!({"groups":{"x":{"limit":2,"harnesses":["codex"],"model":"wrong-key"}}}),
    ] {
        assert!(serde_json::from_value::<AgentLimits>(value).is_err());
    }
    let queue = AgentAdmission::default();
    for value in [
        json!({"harnesses":{"":3}}),
        json!({"groups":{"x":{"limit":1,"harnesses":[]}}}),
        json!({"groups":{" x":{"limit":1,"harnesses":["codex"]}}}),
        json!({"groups":{"x":{"limit":1,"harnesses":["codex"],"models":["bad\nname"]}}}),
    ] {
        assert!(queue
            .configure(serde_json::from_value(value).unwrap())
            .is_err());
    }
    let other = queue.clone();
    let _run = queue.attach("first", None);
    assert!(other.configure(AgentLimits::default()).is_err());
}

#[tokio::test]
async fn global_cap_round_robins_despite_repeated_wakes_and_late_contenders() {
    let queue = scheduler(json!({"global":1}));
    let a = queue.attach("a", None);
    let b = queue.attach("b", None);
    let c = queue.attach("c", None);
    let request = [("one", "codex")];
    let request_one = |r: &RunAdmission| r.request(&request, 1);
    assert!(request_one(&a).is_some());
    let mut slot = a.take("one").unwrap();
    assert!(request_one(&a).is_none());
    assert!(request_one(&b).is_none());
    assert!(request_one(&c).is_none());
    for r in [&b, &a, &c, &b, &a, &c] {
        for _ in 0..4 {
            assert!(request_one(&a).is_none());
        }
        assert_eq!(queue.snapshot().global.waiting, 3);
        drop(slot);
        // The release preceded registration of this wait.
        tokio::time::timeout(std::time::Duration::from_secs(1), r.wake().notified())
            .await
            .unwrap();
        assert_eq!(queue.snapshot().runs[&r.run.system].active, 1);
        assert!(request_one(r).is_some());
        slot = r.take("one").unwrap();
        assert!(request_one(r).is_none());
    }
    drop((a, b, c, slot));
    assert!(queue.snapshot().runs.is_empty());
}

#[test]
fn a_withdrawn_grant_and_a_shrinking_local_window_wake_the_next_waiter() {
    let queue = scheduler(json!({"global":1}));
    let a = queue.attach("a", None);
    let b = queue.attach("b", None);
    let c = queue.attach("c", None);
    let request = [("first", "codex")];
    assert!(a.request(&request, 1).is_some());
    assert!(b.request(&request, 1).is_none());
    assert!(c.request(&request, 1).is_none());
    drop(a);
    assert_eq!(queue.snapshot().runs["b"].active, 1);
    assert!(b.request(&request, 0).is_none());
    assert_eq!(queue.snapshot().runs["c"].active, 1);
    assert_eq!(queue.snapshot().runs["b"].waiting, 1);
    assert!(c.take("other").is_err());
    let permit = c.take("first").unwrap();
    drop(permit);
    assert_eq!(queue.snapshot().global.active, 0);
    assert!(b.request(&request, 1).is_some());
}

#[test]
fn skip_a_saturated_harness_but_keep_durable_order_for_eligible_work() {
    let queue = scheduler(json!({
        "global":3, "harnesses":{"codex":1},
        "groups":{"shared":{"limit":2,"harnesses":["codex","opencode"]}}
    }));
    let a = queue.attach("a", None);
    let b = queue.attach("b", None);
    let c = queue.attach("c", None);
    let request = [("a", "codex")];
    assert!(a.request(&request, 1).is_some());
    let active = a.take("a").unwrap();
    let pending = [("x", "codex"), ("y", "opencode"), ("z", "claude-code")];
    assert_eq!(b.request(&pending, 3).as_deref(), Some("y"));
    let same_group = b.take("y").unwrap();
    assert_eq!(
        b.request(&[pending[0], pending[2]], 2).as_deref(),
        Some("z")
    );
    let independent = b.take("z").unwrap();
    assert!(c.request(&[("c", "opencode")], 1).is_none());
    assert!(b.request(&pending[..1], 1).is_none());
    drop(independent);
    assert_eq!(queue.snapshot().global.active, 2);
    drop(same_group);
    assert_eq!(queue.snapshot().runs["c"].active, 1);
    drop(active);
    assert_eq!(queue.snapshot().runs["b"].active, 1);
}

#[test]
fn crossing_groups_cannot_starve_their_common_waiter() {
    let queue = scheduler(json!({
        "global":2,
        "groups":{
            "one":{"limit":1,"harnesses":["a","both"]},
            "two":{"limit":1,"harnesses":["b","both"]}
        }
    }));
    let a = queue.attach("a", None);
    let b = queue.attach("b", None);
    let both = queue.attach("both", None);
    assert!(a.request(&[("a", "a")], 1).is_some());
    let mut slot_a = Some(a.take("a").unwrap());
    assert!(b.request(&[("b", "b")], 1).is_some());
    let mut slot_b = Some(b.take("b").unwrap());
    assert!(both.request(&[("both", "both")], 1).is_none());
    // Each group has a continuous stream of single-group jobs. Physical
    // releases alternate, so the two slots never open together by chance.
    for _ in 0..3 {
        slot_a.take();
        if a.request(&[("a", "a")], 1).is_some() {
            slot_a = Some(a.take("a").unwrap());
        }
        slot_b.take();
        if b.request(&[("b", "b")], 1).is_some() {
            slot_b = Some(b.take("b").unwrap());
        }
        if queue.snapshot().runs["both"].active == 1 {
            return;
        }
    }
    panic!("disjoint releases starved an older overlapping request");
}

#[test]
fn a_withdrawn_or_permanently_fenced_waiter_unblocks_other_groups() {
    for uncertain in [false, true] {
        let queue = scheduler(json!({
            "groups":{
                "one":{"limit":1,"harnesses":["a","both"]},
                "two":{"limit":1,"harnesses":["b","both"]}
            }
        }));
        let a = queue.attach("a", None);
        let b = queue.attach("b", None);
        let both = queue.attach("both", None);
        let next = queue.attach("only-a", None);
        assert!(a.request(&[("a", "a")], 1).is_some());
        let slot_a = a.take("a").unwrap();
        assert!(b.request(&[("b", "b")], 1).is_some());
        let mut slot_b = b.take("b").unwrap();
        assert!(both.request(&[("both", "both")], 1).is_none());
        assert!(next.request(&[("next", "a")], 1).is_none());
        drop(slot_a);
        assert_eq!(queue.snapshot().runs["only-a"].waiting, 1);
        if uncertain {
            slot_b.admitted();
            drop(slot_b);
            assert_eq!(queue.snapshot().groups["two"].uncertain, 1);
        } else {
            both.withdraw();
        }
        assert_eq!(queue.snapshot().runs["only-a"].active, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_reservations_cannot_oversubscribe_nested_limits() {
    let queue = scheduler(json!({
        "global":3, "harnesses":{"codex":1},
        "groups":{"shared":{"limit":2,"harnesses":["codex","opencode"]}}
    }));
    let barrier = Arc::new(tokio::sync::Barrier::new(9));
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..9 {
        let run = queue.attach(&format!("run-{index}"), None);
        let barrier = barrier.clone();
        let harness = ["codex", "opencode", "claude-code"][index % 3];
        tasks.spawn(async move {
            barrier.wait().await;
            let wake = run.wake();
            for number in 0..16 {
                let effect = format!("effect-{number}");
                while run.request(&[(&effect, harness)], 1).is_none() {
                    wake.notified().await;
                }
                let mut permit = run.take(&effect).unwrap();
                permit.admitted();
                tokio::task::yield_now().await;
                let report = run.scheduler.snapshot();
                assert!(report.global.active <= 3);
                assert!(report.groups["shared"].active <= 2);
                assert!(report.harnesses["codex"].active <= 1);
                assert_eq!(report.runs[&run.run.system].active, 1);
                permit.joined();
            }
        });
    }
    tokio::time::timeout(std::time::Duration::from_secs(10), tasks.join_all())
        .await
        .expect("a grant notification was lost");
    assert!(queue.snapshot().runs.is_empty());
}

#[test]
fn serving_an_independent_sibling_does_not_demote_skipped_starts() {
    #[derive(Debug, Clone, Copy)]
    enum Release {
        BeforeTake,
        DuringHandoff,
        AfterRefresh,
    }

    fn exercise(overlap: bool, point: Release, blocked_first: bool) {
        let limits = if overlap {
            json!({"harnesses":{"x":1},"groups":{
                "one":{"limit":1,"harnesses":["a","both"]},
                "two":{"limit":1,"harnesses":["b","both"]},
                "side":{"limit":1,"harnesses":["k"]}
            }})
        } else {
            json!({"harnesses":{"x":1,"a":1,"k":1}})
        };
        let queue = scheduler(limits);
        let a = queue.attach("a", None);
        let b = queue.attach("b", None);
        let run = queue.attach("mixed", None);
        let mut regular = [(&a, "a", None), (&b, "b", None)];
        let regular = &mut regular[..if overlap { 2 } else { 1 }];
        let single = |r: &RunAdmission, name: &str| r.request(&[(name, name)], 1);
        let mut mixed = vec![("head", if overlap { "both" } else { "a" }), ("side", "k")];
        let blocker = queue.attach("unrelated", None);
        let _busy = blocked_first.then(|| {
            mixed.insert(0, ("blocked", "x"));
            assert!(single(&blocker, "x").is_some());
            blocker.take("x").unwrap()
        });
        for (other, name, slot) in regular.iter_mut() {
            assert!(single(other, name).is_some());
            *slot = Some(other.take(name).unwrap());
        }
        assert_eq!(run.request(&mixed, mixed.len()).as_deref(), Some("side"));
        let mut side = run.take("side").unwrap();
        assert!(run.request(&mixed, mixed.len()).is_none());
        for (other, name, _) in regular.iter() {
            assert!(single(other, name).is_none());
        }

        // Grant another independent sibling before each regular release.
        // Vary the release point across the sibling's reservation and handoff.
        for _ in 0..4 {
            for (other, name, slot) in regular.iter_mut() {
                drop(side);
                if matches!(point, Release::BeforeTake) {
                    drop(slot.take());
                }
                side = run.take("side").unwrap();
                if matches!(point, Release::DuringHandoff) {
                    drop(slot.take());
                }
                run.request(&mixed, mixed.len());
                if matches!(point, Release::AfterRefresh) {
                    drop(slot.take());
                }
                if queue.snapshot().runs["mixed"].active == 2 {
                    let _head = run.take("head").unwrap();
                    return;
                }
                if single(other, name).is_some() {
                    *slot = Some(other.take(name).unwrap());
                    assert!(single(other, name).is_none());
                }
            }
        }
        panic!("recurring sibling starved the head at {point:?}, overlap={overlap}, earlier={blocked_first}");
    }
    for overlap in [false, true] {
        for point in [
            Release::BeforeTake,
            Release::DuringHandoff,
            Release::AfterRefresh,
        ] {
            exercise(overlap, point, false);
            exercise(overlap, point, true);
        }
    }
}

#[test]
fn rechecking_the_local_budget_ends_temporary_head_priority() {
    let queue = scheduler(json!({"harnesses":{"a":1}}));
    let active = queue.attach("active", None);
    let limited = queue.attach("limited", NonZeroU32::new(1));
    let other = queue.attach("other", None);
    let head = [("head", "a")];
    assert!(active.request(&head, 1).is_some());
    let slot = active.take("head").unwrap();
    assert_eq!(
        limited.request(&[head[0], ("side", "b")], 2).as_deref(),
        Some("side")
    );
    let _side = limited.take("side").unwrap();
    assert!(other.request(&head, 1).is_none());
    drop(slot);
    assert_eq!(queue.snapshot().runs["other"].waiting, 1);
    // The sibling has now occupied the only local slot. Other runs can use
    // the contested harness immediately, without a new external wake.
    assert!(limited.request(&head, 0).is_none());
    assert_eq!(queue.snapshot().runs["other"].active, 1);
}
