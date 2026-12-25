use super::*;
use std::cell::{Cell, RefCell};

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "shardloom-shared-fanout-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn targets(&self) -> Vec<(PathBuf, Format)> {
        vec![
            (self.0.join("one"), Format::Jsonl),
            (self.0.join("two"), Format::Csv),
        ]
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn fanout_stages_all_outputs_before_publication_and_cleans_owned_staging() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let results = write(
        &targets,
        false,
        |_| Ok(()),
        |path, format| {
            assert!(targets.iter().all(|(path, _)| !path.exists()));
            fs::write(path, format.as_str()).unwrap();
            Ok(format)
        },
    )
    .unwrap();
    assert_eq!(results, [Format::Jsonl, Format::Csv]);
    for (path, format) in &targets {
        assert_eq!(fs::read_to_string(path).unwrap(), format.as_str());
    }
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 2);
}

#[test]
fn fanout_failed_adapter_does_not_publish_or_leave_owned_staging() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let mut calls = 0;
    let result = write(
        &targets,
        false,
        |_| Ok(()),
        |path, _| {
            calls += 1;
            if calls == 2 {
                return Err(failed("injected adapter denial"));
            }
            fs::write(path, "complete").unwrap();
            Ok(())
        },
    );
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("injected adapter denial")
    );
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn fanout_rejects_existing_duplicate_and_invalid_targets_before_execution() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let calls = Cell::new(0);
    let mut adapter = |_: &Path, _: Format| {
        calls.set(calls.get() + 1);
        Ok(())
    };
    fs::write(&targets[0].0, "existing").unwrap();
    assert!(preflight_targets(&targets, true).is_err());
    assert!(write(&targets, true, |_| Ok(()), &mut adapter).is_err());
    assert_eq!(fs::read_to_string(&targets[0].0).unwrap(), "existing");
    fs::remove_file(&targets[0].0).unwrap();
    assert!(preflight_targets(&[targets[0].clone(), targets[0].clone()], false).is_err());
    assert!(
        write(
            &[targets[0].clone(), targets[0].clone()],
            false,
            |_| Ok(()),
            &mut adapter
        )
        .is_err()
    );
    assert!(
        write(
            &targets,
            false,
            |_| Err(failed("source alias")),
            &mut adapter
        )
        .is_err()
    );
    assert!(write(&[], false, |_| Ok(()), &mut adapter).is_err());
    assert!(preflight_targets(&[], false).is_err());
    assert!(preflight_targets(&vec![targets[0].clone(); 33], false).is_err());
    assert!(
        write(
            &vec![targets[0].clone(); 33],
            false,
            |_| Ok(()),
            &mut adapter
        )
        .is_err()
    );
    assert_eq!(calls.get(), 0);
}

#[test]
fn fanout_preflight_does_not_create_output_parents_or_staging() {
    let fixture = Fixture::new();
    let targets = [(fixture.0.join("missing/one"), Format::Vortex)];
    preflight_targets(&targets, false).unwrap();
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn publication_generation_nested_targets_fail_before_adapters_or_parent_creation() {
    let fixture = Fixture::new();
    let mut targets = [
        (fixture.0.join("missing/one"), Format::Jsonl),
        (fixture.0.join("missing/one/nested/two"), Format::Csv),
    ];
    for _ in 0..2 {
        let calls = Cell::new(0);
        assert!(preflight_targets(&targets, false).is_err());
        let error = write(
            &targets,
            false,
            |_| Ok(()),
            |path, _| {
                calls.set(calls.get() + 1);
                fs::write(path, "output").unwrap();
                Ok(())
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("directory"), "{error}");
        assert_eq!(calls.get(), 0);
        assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
        targets.reverse();
    }
    targets[1].0 = fixture.0.join("missing/one-more/two");
    preflight_targets(&targets, false).unwrap();
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn fanout_cancellation_between_commits_preserves_only_completed_outputs() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let cancellation = CancellationToken::default();
    let result = write(
        &targets,
        false,
        |_| {
            if targets[0].0.exists() {
                cancellation.cancel();
            }
            cancellation.check()
        },
        |path, _| {
            fs::write(path, "complete").unwrap();
            Ok(())
        },
    );
    let failure = result.unwrap_err();
    assert_eq!(failure.to_diagnostic().code.as_str(), "SL_CANCELLED");
    let error = failure.to_string();
    assert!(error.contains("execution cancelled"), "{error}");
    assert!(error.contains("previously published complete outputs are preserved"));
    assert!(error.contains(targets[0].0.to_str().unwrap()));
    assert!(error.contains(targets[1].0.to_str().unwrap()));
    assert_eq!(fs::read_to_string(&targets[0].0).unwrap(), "complete");
    assert!(!targets[1].0.exists());
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
    write(
        &targets[1..],
        false,
        |_| Ok(()),
        |path, _| {
            fs::write(path, "retry").unwrap();
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(fs::read_to_string(&targets[1].0).unwrap(), "retry");
    assert_eq!(fs::read_to_string(&targets[0].0).unwrap(), "complete");
}

#[test]
fn fanout_late_publication_collision_preserves_complete_and_foreign_outputs() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let result = write(
        &targets,
        false,
        |_| {
            if targets[0].0.exists() {
                fs::write(&targets[1].0, "concurrent writer").unwrap();
            }
            Ok(())
        },
        |path, _| {
            fs::write(path, "complete").unwrap();
            Ok(())
        },
    );
    let error = result.unwrap_err().to_string();
    assert!(error.contains("previously published complete outputs are preserved"));
    assert!(error.contains(targets[0].0.to_str().unwrap()));
    assert_eq!(fs::read_to_string(&targets[0].0).unwrap(), "complete");
    assert_eq!(
        fs::read_to_string(&targets[1].0).unwrap(),
        "concurrent writer"
    );
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 2);
}

#[test]
fn fanout_does_not_remove_a_replaced_staged_payload() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let staged = RefCell::new(Vec::<PathBuf>::new());
    let result = write(
        &targets,
        false,
        |_| {
            if targets[0].0.exists() {
                let staged = staged.borrow();
                fs::remove_file(&staged[1]).unwrap();
                fs::write(&staged[1], "foreign payload").unwrap();
            }
            Ok(())
        },
        |path, _| {
            fs::write(path, "complete").unwrap();
            staged.borrow_mut().push(path.to_path_buf());
            Ok(())
        },
    );
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("temporary identity changed")
    );
    assert_eq!(fs::read_to_string(&targets[0].0).unwrap(), "complete");
    assert!(!targets[1].0.exists());
    assert_eq!(
        fs::read_to_string(&staged.borrow()[1]).unwrap(),
        "foreign payload"
    );
}

#[test]
fn publication_generation_path_callback_cannot_adopt_a_replaced_directory() {
    for symlink in [false, true] {
        let fixture = Fixture::new();
        let targets = fixture.targets();
        let original = fixture.0.join("moved");
        let mut replacement = None;
        let error = write(
            &targets,
            false,
            |_| Ok(()),
            |path, _| {
                let parent = path.parent().unwrap();
                fs::rename(parent, &original).unwrap();
                if symlink {
                    std::os::unix::fs::symlink(&original, parent).unwrap();
                } else {
                    fs::create_dir(parent).unwrap();
                }
                fs::write(path, "belongs to another operation").unwrap();
                replacement = Some(path.to_owned());
                Ok(())
            },
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("directory identity changed"),
            "{error}"
        );
        assert!(targets.iter().all(|(path, _)| !path.exists()));
        let replacement = replacement.unwrap();
        assert_eq!(
            fs::read(replacement).unwrap(),
            b"belongs to another operation"
        );
    }
}

#[test]
fn publication_generation_cleanup_does_not_follow_a_redirected_staging_directory() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let mut first = None;
    let staged = stage(
        &targets,
        false,
        |_| Ok(()),
        |path, _| {
            fs::write(path, "staged").unwrap();
            first.get_or_insert_with(|| path.to_owned());
            Ok(())
        },
    )
    .unwrap();
    let payload = first.unwrap();
    let private = payload.parent().unwrap();
    let moved = fixture.0.join("moved");
    fs::rename(private, &moved).unwrap();
    std::os::unix::fs::symlink(&moved, private).unwrap();
    assert!(staged.publish(|_| Ok(())).is_err());
    assert!(targets.iter().all(|(path, _)| !path.exists()));
    assert!(private.is_symlink());
    assert_eq!(fs::read(moved.join("payload")).unwrap(), b"staged");
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 2);
}

#[test]
fn publication_generation_last_validation_can_discover_a_conflict_on_the_first_target() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let staged = stage(
        &targets,
        false,
        |_| Ok(()),
        |path, _| fs::write(path, "verified").map_err(|error| io_error(&error)),
    )
    .unwrap();
    let error = staged
        .publish(|candidate| {
            if candidate.file_name() == targets[1].0.file_name() {
                fs::write(&targets[0].0, "concurrent").unwrap();
            }
            Ok(())
        })
        .unwrap_err()
        .to_string();
    assert!(error.contains(targets[0].0.to_str().unwrap()), "{error}");
    assert_eq!(fs::read(&targets[0].0).unwrap(), b"concurrent");
    assert!(!targets[1].0.exists());
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
fn publication_generation_callback_rejects_already_linked_or_symlinked_payloads() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let original = fixture.0.join("foreign");
    fs::write(&original, b"unowned").unwrap();
    for symlink in [false, true] {
        let mut alias = None;
        let result = write(
            &targets,
            false,
            |_| Ok(()),
            |path, _| {
                if symlink {
                    std::os::unix::fs::symlink(&original, path).unwrap();
                } else {
                    fs::hard_link(&original, path).unwrap();
                }
                alias = Some(path.to_owned());
                Ok(())
            },
        );
        assert!(result.is_err());
        assert_eq!(fs::read(&original).unwrap(), b"unowned");
        assert_eq!(fs::read(alias.unwrap()).unwrap(), b"unowned");
        assert!(targets.iter().all(|(path, _)| !path.exists()));
    }
}

#[test]
fn publication_generation_fanout_rejects_a_changed_later_payload_before_the_first_link() {
    for replace in [false, true] {
        let fixture = Fixture::new();
        let targets = fixture.targets();
        let mut payloads = Vec::new();
        let staged = stage(
            &targets,
            false,
            |_| Ok(()),
            |path, _| {
                fs::write(path, "verified").unwrap();
                payloads.push(path.to_owned());
                Ok(())
            },
        )
        .unwrap();
        if replace {
            fs::remove_file(&payloads[1]).unwrap();
        }
        fs::write(&payloads[1], "wrong").unwrap();
        let error = staged.publish(|_| Ok(())).unwrap_err().to_string();
        assert!(error.contains("changed"), "{error}");
        assert!(targets.iter().all(|(path, _)| !path.exists()));
        assert!(!payloads[0].exists());
        assert_eq!(payloads[1].exists(), replace);
        if replace {
            assert_eq!(fs::read(&payloads[1]).unwrap(), b"wrong");
        }
    }
}

#[test]
fn publication_generation_fanout_detects_a_competing_target_before_any_link() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let staged = stage(
        &targets,
        false,
        |_| Ok(()),
        |path, _| fs::write(path, "verified").map_err(|error| io_error(&error)),
    )
    .unwrap();
    fs::write(&targets[1].0, "competing file").unwrap();
    let error = staged.publish(|_| Ok(())).unwrap_err().to_string();
    assert!(error.contains(targets[1].0.to_str().unwrap()), "{error}");
    assert!(!targets[0].0.exists());
    assert_eq!(fs::read(&targets[1].0).unwrap(), b"competing file");
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}

#[test]
fn publication_generation_fanout_never_certifies_a_replaced_earlier_output() {
    let fixture = Fixture::new();
    let targets = fixture.targets();
    let result = write(
        &targets,
        false,
        |_| {
            if targets[0].0.exists() {
                fs::remove_file(&targets[0].0).unwrap();
                fs::write(&targets[0].0, "concurrent writer").unwrap();
            }
            Ok(())
        },
        |path, _| fs::write(path, "verified").map_err(|error| io_error(&error)),
    );
    let error = result.unwrap_err().to_string();
    assert!(error.contains("published"), "{error}");
    assert!(error.contains(targets[0].0.to_str().unwrap()), "{error}");
    assert_eq!(fs::read(&targets[0].0).unwrap(), b"concurrent writer");
    assert!(!targets[1].0.exists());
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}
