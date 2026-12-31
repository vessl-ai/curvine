use super::*;

fn state(t: &Fixture, p: &str) -> String {
    match t.master.file_status(p) {
        Ok(s) => format!("{:?} len={}", s.storage_policy.state, s.len),
        Err(e) => format!("{e}"),
    }
}

fn show(t: &Fixture, key: &str) -> String {
    String::from_utf8_lossy(&t.s3("read", key)).into_owned()
}

async fn blocked_batch(
    t: &Fixture,
    ops: impl AsyncFnOnce() -> CommonResult<()>,
) -> CommonResult<()> {
    t.s3("directory", "blocked");
    t.fs.cv().mkdir(&Path::from("/timer"), true).await?;
    ops().await?;
    t.write(&Path::from("/m/blocked"), DATA).await?;
    sleep(Duration::from_secs(6)).await;
    t.s3("remove", "blocked/");
    t.drain().await?;
    Ok(())
}

#[test]
#[ignore = "requires disposable MinIO"]
fn retry_delete_recreate() -> CommonResult<()> {
    run_review(1000, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        blocked_batch(t, async || {
            t.fs.delete(&a, false).await?;
            t.write(&a, b"ABCDEFGH").await?;
            Ok(())
        })
        .await?;
        assert_eq!(t.s3("read", "a"), b"ABCDEFGH");
        t.wait_free_ready(&a).await?;
        t.fs.free(&a, false).await?;
        assert_eq!(t.s3("read", "a"), b"ABCDEFGH");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn retry_rename_recreate() -> CommonResult<()> {
    run_review(1000, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        t.seed(&a, true).await?;
        blocked_batch(t, async || {
            t.fs.rename(&a, &b).await?;
            t.write(&a, b"ABCDEFGH").await?;
            Ok(())
        })
        .await?;
        assert_eq!(t.s3("read", "b"), DATA);
        assert_eq!(t.s3("read", "a"), b"ABCDEFGH");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn directory_rename_recreate_deletes_only_unowned_keys() -> CommonResult<()> {
    run_review(1000, async |t| {
        let out = Path::from("/m/out");
        let bak = Path::from("/m/out.bak");
        t.seed(&Path::from("/m/out/old.pt"), false).await?;
        t.seed(&Path::from("/m/out/same"), false).await?;
        blocked_batch(t, async || {
            t.fs.rename(&out, &bak).await?;
            t.fs.mkdir(&out, true).await?;
            t.write(&Path::from("/m/out/new"), b"new-file").await?;
            t.write(&Path::from("/m/out/same"), b"new-data").await?;
            Ok(())
        })
        .await?;
        assert_eq!(t.s3("read", "out/old.pt"), b"not found");
        assert_eq!(t.s3("read", "out/new"), b"new-file");
        assert_eq!(t.s3("read", "out/same"), b"new-data");
        assert_eq!(t.s3("read", "out.bak/old.pt"), DATA);
        assert_eq!(t.s3("read", "out.bak/same"), DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn directory_delete_recreate_deletes_only_unowned_keys() -> CommonResult<()> {
    run_review(1000, async |t| {
        let out = Path::from("/m/out");
        t.seed(&Path::from("/m/out/old.pt"), false).await?;
        t.seed(&Path::from("/m/out/same"), false).await?;
        blocked_batch(t, async || {
            t.fs.delete(&out, true).await?;
            t.fs.mkdir(&out, true).await?;
            t.write(&Path::from("/m/out/new"), b"new-file").await?;
            t.write(&Path::from("/m/out/same"), b"new-data").await?;
            Ok(())
        })
        .await?;
        assert_eq!(t.s3("read", "out/old.pt"), b"not found");
        assert_eq!(t.s3("read", "out/new"), b"new-file");
        assert_eq!(t.s3("read", "out/same"), b"new-data");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn file_replaced_by_directory_or_symlink_deletes_old_object() -> CommonResult<()> {
    run_review(1000, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        t.seed(&a, false).await?;
        t.seed(&b, false).await?;
        blocked_batch(t, async || {
            t.fs.delete(&a, false).await?;
            t.fs.mkdir(&a, true).await?;
            t.write(&Path::from("/m/a/child"), b"new-file").await?;
            t.fs.delete(&b, false).await?;
            t.fs.cv().symlink("/m/target", &b, false).await?;
            Ok(())
        })
        .await?;
        assert_eq!(t.s3("read", "a"), b"not found");
        assert_eq!(t.s3("read", "a/child"), b"new-file");
        assert_eq!(t.s3("read", "b"), b"not found");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn exact_key_delete_survives_file_to_directory_rename_on_flat_s3() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let d = Path::from("/m/p/d");
        let tmp = Path::from("/m/tmp");
        let live = Path::from("/m/p/d/live");
        t.seed(&d, false).await?;
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.control(r#"{"action":"flat"}"#)?;
        blocked_batch(t, async || {
            t.write(&tmp, b"new-data").await?;
            t.fs.delete(&Path::from("/m/p"), true).await?;
            t.fs.mkdir(&d, true).await?;
            t.fs.rename(&tmp, &live).await?;
            Ok(())
        })
        .await?;
        assert_eq!(t.s3("read", "p/d"), b"not found");
        assert_eq!(t.s3("read", "p/d/live"), b"new-data");
        let log = proxy.control(r#"{"action":"status"}"#)?;
        assert!(!log.contains(r#"["POST""#), "{log}");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn exact_marker_delete_preserves_dotted_live_file() -> CommonResult<()> {
    run_review(1000, async |t| {
        let p = Path::from("/m/p");
        let q = Path::from("/m/q");
        t.seed(&Path::from("/m/p/v1.0"), false).await?;
        blocked_batch(t, async || {
            t.fs.rename(&p, &q).await?;
            t.s3("directory", "p/v1.0");
            Ok(())
        })
        .await?;
        assert_eq!(t.s3("read", "q/v1.0"), DATA);
        assert_eq!(t.s3("read", "p/v1.0"), b"not found");
        assert_eq!(t.s3("read", "p/v1.0/"), b"not found");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn async_purge_of_transfer_temp_does_not_stall_replay() -> CommonResult<()> {
    use curvine_model::{TtlAction, TRANSFER_TEMP_XATTR};
    use curvine_server::master::{fs::DeleteMode, meta::inode::ttl::InodeTtlExecutor};
    run(false, async |t| {
        let temp = Path::from("/m/a.curvine-transfer-tmp-expired");
        let opts =
            t.fs.cv()
                .create_opts_builder()
                .x_attr(TRANSFER_TEMP_XATTR.into(), vec![1])
                .ttl_action(TtlAction::Delete)
                .ttl_ms(1)
                .build();
        let mut writer = t.fs.cv().create_with_opts(&temp, opts, false).await?;
        writer.write(DATA).await?;
        writer.complete().await?;
        sleep(Duration::from_millis(5)).await;
        let id = t.master.file_status(temp.path())?.id;
        let executor = InodeTtlExecutor::with_managers(t.master.clone());
        executor.execute_by_id_with_mode(id, DeleteMode::AsyncPurge)?;
        t.drain().await?;
        assert!(t.master.file_status(temp.path()).is_err());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn repair_waits_for_delete_and_directory_rename() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/d/a");
        let d = Path::from("/m/d");
        let d2 = Path::from("/m/d2");
        t.seed(&a, false).await?;
        t.seed(&d2, false).await?;
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.control(r#"{"action":"flat"}"#)?;
        let block_key = format!("{}/block", t.bucket);
        proxy.hold_with_strip("put", &block_key, false)?;
        t.write(&Path::from("/m/block"), DATA).await?;
        proxy.wait_held("put", &block_key).await?;
        t.s3("put-large", "d/a");
        assert!(t.master.free(a.path(), false).is_err());
        t.fs.delete(&d2, false).await?;
        t.fs.rename(&d, &d2).await?;
        proxy.release()?;
        t.drain().await?;
        assert_eq!(t.s3("read", "d2"), b"not found");
        assert_eq!(t.s3("read", "d2/a"), DATA);
        let log = proxy.control(r#"{"action":"status"}"#)?;
        let put = format!(r#"["PUT", "/{}/d2/a""#, t.bucket);
        let delete = format!(r#"["DELETE", "/{}/d2""#, t.bucket);
        let put_at = log
            .find(&put)
            .unwrap_or_else(|| panic!("missing repair PUT: {log}"));
        let delete_at = log
            .find(&delete)
            .unwrap_or_else(|| panic!("missing ordered DELETE: {log}"));
        assert!(delete_at < put_at, "repair overtook journal: {log}");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn unrelated_rename_during_free_head_does_not_abort_free() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let old = Path::from("/m/sub/old");
        let tmp = Path::from("/m/tmp");
        t.seed(&old, false).await?;
        t.seed(&tmp, false).await?;
        let key = format!("{}/sub/old", t.bucket);
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.hold_with_strip("head", &key, false)?;
        let master = t.master.clone();
        let free = tokio::task::spawn_blocking(move || master.free("/m/sub/old", false));
        proxy.wait_held("head", &key).await?;
        t.fs.rename(&tmp, &Path::from("/m/other")).await?;
        proxy.release()?;
        assert_eq!(free.await??.inodes, 1);
        assert!(t.master.file_status(old.path())?.storage_policy.ufs_only());
        t.drain().await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn symlink_rename_and_free_preserve_link_and_delete_replaced_object() -> CommonResult<()> {
    use curvine_model::{FileType, SetAttrOptsBuilder, TtlAction};
    run(false, async |t| {
        let file = Path::from("/m/f2");
        let link = Path::from("/m/l2");
        let dst = Path::from("/m/f3");
        t.seed(&file, false).await?;
        t.fs.cv().symlink("/m/target", &link, false).await?;
        let opts = SetAttrOptsBuilder::new()
            .ttl_action(TtlAction::Free)
            .build();
        t.master.set_attr(link.path(), opts)?;
        t.fs.rename(&link, &file).await?;
        t.drain().await?;
        let _ = t.master.free(file.path(), false);
        t.fs.rename(&file, &dst).await?;
        t.drain().await?;
        let status = t.master.file_status(dst.path())?;
        assert_eq!(status.file_type, FileType::Link);
        assert_eq!(status.target.as_deref(), Some("/m/target"));
        assert_eq!(t.s3("read", "f2"), b"not found");
        assert_eq!(t.s3("read", "f3"), b"not found");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn save_race() -> CommonResult<()> {
    run(false, async |t| {
        let b = Path::from("/m/b");
        t.seed(&b, false).await?;
        for i in 0..24u64 {
            let temp = Path::from_str(format!("/m/tmp{i}"))?;
            let data = format!("new{i:05}");
            t.write(&temp, data.as_bytes()).await?;
            sleep(Duration::from_millis(i * 60)).await;
            t.fs.rename(&temp, &b).await?;
            t.drain().await?;
            assert_eq!(show(t, "b"), data);
            assert!(state(t, "/m/b").starts_with("Both"));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn release_then_rename() -> CommonResult<()> {
    use curvine_model::OpenFlags;
    run(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        t.seed(&a, false).await?;
        t.s3("directory", "blocked");
        t.write(&Path::from("/m/blocked"), DATA).await?;
        let opts = t.fs.cv().create_opts_builder().build();
        let mut w =
            t.fs.cv()
                .open_with_opts(&a, opts, OpenFlags::new_write_only())
                .await?;
        w.write(b"ABCDEFGH").await?;
        w.flush().await?;
        let client = t.fs.cv().fs_context().clone_client_name();
        let ino = t.master.file_status("/m/a")?.id;
        assert!(t.master.release_writer(ino, &client)?);
        t.fs.rename(&a, &b).await?;
        t.s3("remove", "blocked/");
        t.drain().await?;
        assert_eq!(t.s3("read", "b"), b"ABCDEFGH");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn retry_rotate_default_flush() -> CommonResult<()> {
    use curvine_model::RenameFlags;
    run(false, async |t| {
        t.seed(&Path::from("/m/a"), true).await?;
        t.write(&Path::from("/m/x"), b"ABCDEFGH").await?;
        t.drain().await?;
        t.s3("directory", "blocked");
        let mut w = t.fs.create(&Path::from("/m/blocked"), true).await?;
        w.write(DATA).await?;
        w.flush().await?;
        t.drain().await?;
        t.master.mkdir("/timer", true)?;
        assert!(matches!(
            t.master.rename("/m/a", "/m/b", RenameFlags::empty()),
            Err(curvine_error::FsError::InProgress(_))
        ));
        t.fs.rename(&Path::from("/m/a"), &Path::from("/m/b"))
            .await?;
        t.master.rename("/m/x", "/m/a", RenameFlags::empty())?;
        w.complete().await?;
        sleep(Duration::from_secs(5)).await;
        t.s3("remove", "blocked/");
        t.drain().await?;
        assert_eq!(t.s3("read", "b"), DATA);
        assert_eq!(t.s3("read", "a"), b"ABCDEFGH");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn directory_rename_then_wait() -> CommonResult<()> {
    run(false, async |t| {
        t.seed(&Path::from("/m/src/b"), false).await?;
        t.fs.rename(&Path::from("/m/src"), &Path::from("/m/dst"))
            .await?;
        t.drain().await?;
        let b = Path::from("/m/dst/b");
        timeout(WAIT, t.fs.wait_job_complete(&b, true)).await??;
        assert_eq!(t.read(&b).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn rename_during_upload() -> CommonResult<()> {
    run(false, async |t| {
        for i in 0..8u64 {
            let temp = Path::from_str(format!("/m/tmp{i}"))?;
            let b = Path::from_str(format!("/m/b{i}"))?;
            t.write(&temp, &vec![i as u8; 24 << 20]).await?;
            sleep(Duration::from_millis(200 + i * 100)).await;
            t.fs.rename(&temp, &b).await?;
            t.drain().await?;
            assert_eq!(t.s3("read", &format!("b{i}")).len(), 24 << 20);
            assert!(state(t, &format!("/m/b{i}")).starts_with("Both"));
            t.fs.delete(&b, false).await?;
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn external_object_is_cached() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        t.s3("copy", "a");
        let ext = Path::from("/m/a-dst");
        assert_eq!(t.read(&ext).await?, DATA);
        t.fs.async_cache(&ext)?;
        sleep(Duration::from_secs(8)).await;
        assert!(t.master.file_status("/m/a-dst").is_ok());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn delete_recreate_race() -> CommonResult<()> {
    run(false, async |t| {
        for i in 0..30u64 {
            let a = Path::from_str(format!("/m/f{i}"))?;
            t.write(&a, DATA).await?;
            sleep(Duration::from_millis(i * 45)).await;
            t.fs.delete(&a, false).await?;
            t.write(&a, b"ABCDEFGH").await?;
            t.drain().await?;
            assert_eq!(show(t, &format!("f{i}")), "ABCDEFGH");
            assert!(state(t, &format!("/m/f{i}")).starts_with("Both"));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn two_writers_open() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        let (x, y) = tokio::join!(t.fs.open_for_write(&a), t.fs.open_for_write(&a));
        assert!(x.is_ok() && y.is_ok());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn directory_save_race() -> CommonResult<()> {
    run(false, async |t| {
        for i in 0..30u64 {
            let d = i * 40 + 200;
            t.fs.mkdir(&Path::from_str(format!("/m/t{i}"))?, true)
                .await?;
            t.write(&Path::from_str(format!("/m/t{i}/x"))?, DATA)
                .await?;
            sleep(Duration::from_millis(d)).await;
            t.fs.rename(
                &Path::from_str(format!("/m/t{i}"))?,
                &Path::from_str(format!("/m/d{i}"))?,
            )
            .await?;
            t.drain().await?;
            assert_eq!(show(t, &format!("d{i}/x")), "abcdefgh");
            assert!(state(t, &format!("/m/d{i}/x")).starts_with("Both"));
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn local_hard_link_recursive_free_succeeds_beside_s3_mount() -> CommonResult<()> {
    run(false, async |t| {
        let dir = tempfile::tempdir()?;
        let root = Path::from_str(format!("file://{}/", dir.path().display()))?;
        let opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .access_mode(AccessMode::ReadWrite)
            .ttl_ms(86_400_000)
            .auto_cache(false)
            .build();
        t.fs.mount(&root, &Path::from("/local"), opts).await?;
        let original = Path::from("/local/old/a");
        let linked = Path::from("/local/d/b");
        t.write(&original, DATA).await?;
        t.fs.mkdir(&Path::from("/local/d"), true).await?;
        t.fs.link(&original, &linked).await?;
        t.fs.delete(&Path::from("/local/old"), true).await?;
        t.fs.free(&Path::from("/local/d"), true).await?;
        assert_eq!(t.read(&linked).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn non_s3_fs_mode_links_and_exchange() -> CommonResult<()> {
    use curvine_model::RenameFlags;
    run(false, async |t| {
        let dir = tempfile::tempdir()?;
        let root = Path::from_str(format!("file://{}/", dir.path().display()))?;
        let opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .access_mode(AccessMode::ReadWrite)
            .ttl_ms(86_400_000)
            .auto_cache(false)
            .build();
        t.fs.mount(&root, &Path::from("/local"), opts).await?;
        let a = Path::from("/local/a");
        let b = Path::from("/local/b");
        t.write(&a, DATA).await?;
        t.fs.link(&a, &b).await?;
        assert_eq!(t.fs.get_status(&a).await?.nlink, 2);
        let c = Path::from("/local/c");
        let d = Path::from("/local/d");
        t.write(&c, DATA).await?;
        t.write(&d, b"ABCDEFGH").await?;
        t.fs.rename_with_flags(&c, &d, RenameFlags::EXCHANGE)
            .await?;
        assert_eq!(t.read(&c).await?, b"ABCDEFGH");
        assert_eq!(t.read(&d).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn legacy_both_without_ack_is_never_freed() -> CommonResult<()> {
    use curvine_model::SetAttrOptsBuilder;
    run(false, async |t| {
        let a = Path::from("/m/a");
        let before = t.seed(&a, false).await?;
        {
            let mut fs_dir = t.master.fs_dir.write();
            let inode = MasterFilesystem::resolve_file_inode(&fs_dir, "/m/a", Some(before.id))?;
            let opts = SetAttrOptsBuilder::new()
                .remove_x_attr("\0curvine.ufs_ack")
                .build();
            fs_dir.unprotected_set_attr(inode, opts)?;
        }
        assert!(t.master.free("/m/a", false).is_err());
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        assert_eq!(t.s3("read", "a"), DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn replay_never_deletes_a_live_owner() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.hold_with_strip("put", &format!("{}/block", t.bucket), false)?;
        t.write(&Path::from("/m/block"), DATA).await?;
        proxy
            .wait_held("put", &format!("{}/block", t.bucket))
            .await?;
        t.fs.delete(&a, false).await?;
        t.write(&a, b"replaced").await?;
        proxy.release()?;
        t.drain().await?;
        let log = proxy.control(r#"{"action":"status"}"#)?;
        assert!(
            !log.contains(&format!(r#"["DELETE", "/{}/a""#, t.bucket)),
            "{log}"
        );
        assert_eq!(t.s3("read", "a"), b"replaced");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn delete_conflict_rechecks_owner_before_retry() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let status = String::from_utf8(t.s3("status", "a"))?;
        let tag = status.split_whitespace().next().unwrap().trim_matches('"');
        let key = format!("{}/a", t.bucket);
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.control(&format!(r#"{{"action":"reject_delete","key":"{key}"}}"#))?;
        proxy.hold_with_strip("delete", &key, false)?;
        t.fs.delete(&a, false).await?;
        proxy.wait_held("delete", &key).await?;
        t.write(&a, b"replaced").await?;
        proxy.release()?;
        proxy.wait_response("delete", &key, 412).await?;
        t.drain().await?;
        let log = proxy.control(r#"{"action":"status"}"#)?;
        assert!(
            log.contains(&format!(r#"["DELETE", "/{key}", "\"{tag}\""]"#)),
            "{log}"
        );
        assert_eq!(log.matches(&format!(r#"["DELETE", "/{key}""#)).count(), 1);
        assert_eq!(t.s3("read", "a"), b"replaced");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn missing_object_is_repaired_but_not_immediately_freed() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let repairs = t.metric("free_s3_repair_count");
        let previous_ack = t.ack_ms(&a)?;
        t.s3("remove", "a");
        assert!(t.master.free("/m/a", false).is_err());
        assert_eq!(t.metric("free_s3_repair_count"), repairs + 1);
        timeout(WAIT, async {
            while t.s3("read", "a") != DATA {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await?;
        t.wait_new_ack(&a, previous_ack, 0).await?;
        let early = t.master.free("/m/a", false).unwrap_err();
        assert!(early.to_string().contains("grace period"), "{early}");
        assert_eq!(t.s3("read", "a"), DATA);
        assert!(t.master.file_status("/m/a")?.cv_exists());
        t.wait_free_ready(&a).await?;
        t.fs.free(&a, false).await?;
        assert!(t.master.file_status("/m/a")?.storage_policy.ufs_only());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn rewrite_during_free_head_keeps_blocks() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let proxy = t.proxy.as_ref().unwrap();
        let key = format!("{}/a", t.bucket);
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.hold_with_strip("head", &key, false)?;
        let master = t.master.clone();
        let free = tokio::task::spawn_blocking(move || master.free("/m/a", false));
        proxy.wait_held("head", &key).await?;
        // A write must be able to finish while the old HEAD is in flight.
        timeout(Duration::from_secs(5), t.write(&a, b"ABCDEFGH")).await??;
        proxy.release()?;
        let result = free.await?;
        assert!(result.is_err() || result?.inodes == 0);
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        assert_eq!(t.read(&a).await?, b"ABCDEFGH");
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"ABCDEFGH");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn free_repair_mismatch_does_not_wait_for_upload() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let key = format!("{}/a", t.bucket);
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        t.s3("put", "a");
        proxy.hold_with_strip("put", &key, false)?;
        let master = t.master.clone();
        let mut free = tokio::task::spawn_blocking(move || master.free("/m/a", false));
        proxy.wait_held("put", &key).await?;
        let immediate = timeout(Duration::from_millis(500), &mut free).await.is_ok();
        proxy.release()?;
        if !immediate {
            let _ = free.await?;
        }
        t.drain().await?;
        assert!(immediate, "free waited for its repair upload");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn delete_during_held_repair_does_not_resurrect_object() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let key = format!("{}/a", t.bucket);
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        t.s3("put", "a");
        proxy.hold_with_strip("put", &key, false)?;
        let master = t.master.clone();
        let mut free = tokio::task::spawn_blocking(move || master.free("/m/a", false));
        proxy.wait_held("put", &key).await?;
        let immediate = timeout(Duration::from_millis(500), &mut free).await.is_ok();
        t.fs.delete(&a, false).await?;
        if !immediate {
            // The old, unsynchronised repair can be ordered after replay's DELETE.
            t.drain().await?;
        }
        proxy.release()?;
        if !immediate {
            let _ = free.await?;
        }
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"not found");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn free_repair_loop_is_bounded() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        t.s3("put", "a");
        let key = format!("{}/a", t.bucket);
        t.proxy.as_ref().unwrap().corrupt(&key, "replaced")?;
        let repairs = t.metric("free_s3_repair_count");
        let start = std::time::Instant::now();
        assert!(t.master.free("/m/a", false).is_err());
        assert!(start.elapsed() < Duration::from_secs(15));
        let delta = t.metric("free_s3_repair_count") - repairs;
        assert!((1..=3).contains(&delta), "repair attempts={delta}");
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        assert_eq!(t.s3("read", "a"), b"replaced");
        assert_eq!(t.read(&a).await?, DATA);
        Ok(())
    })
}
