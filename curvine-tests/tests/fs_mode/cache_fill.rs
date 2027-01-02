use super::*;
use curvine_client::rpc::TransferClient;
use curvine_model::{
    TransferCommand, TransferJobInfo, TransferKind, TransferState, TransferTaskInfo,
    TransferTaskReportInfo, WorkerTaskProgress, WorkerTaskState, TRANSFER_TEMP_XATTR,
};
use curvine_server::data_transfer::worker::task::TaskManager;

async fn cached(t: &Fixture, path: &Path) -> CommonResult<FileStatus> {
    timeout(WAIT, async {
        loop {
            if let Ok(file) = t.master.file_status(path.path()) {
                if file.is_complete && file.storage_policy.both_exists() {
                    return file;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(Into::into)
}

async fn transfer(t: &Fixture, command: TransferCommand) -> CommonResult<()> {
    let client = TransferClient::with_context(t.fs.fs_context())?;
    let id = client.submit(command).await?.job_id;
    timeout(WAIT, async {
        loop {
            let reply = client.status_summary(&id).await?;
            let state = TransferState::from(reply.state);
            if state.is_terminal() {
                assert_eq!(
                    state,
                    TransferState::Completed,
                    "{}",
                    reply.progress.message
                );
                return CommonResult::Ok(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

fn load(t: &Fixture, key: &str, request: &str) -> TransferCommand {
    let mut command = TransferCommand {
        kind: TransferKind::Load,
        source_path: format!("s3://{}/{key}", t.bucket),
        target_path: format!("/m/{key}"),
        client_request_id: request.into(),
        submitter: "test".into(),
        ..Default::default()
    };
    command.set_overwrite(false);
    command
}

fn overwrite_load(t: &Fixture, key: &str, request: &str) -> TransferCommand {
    let mut command = load(t, key, request);
    command.set_overwrite(true);
    command
}

// Keep terminal reports unacknowledged so we can dispatch another attempt of
// the same run/task and inspect the real worker result, not a deduped job.
async fn load_attempt(
    t: &Fixture,
    key: &str,
    task_id: &str,
    attempt_id: u64,
) -> CommonResult<WorkerTaskProgress> {
    load_attempt_with(t, key, task_id, attempt_id, true).await
}

async fn load_attempt_with(
    t: &Fixture,
    key: &str,
    task_id: &str,
    attempt_id: u64,
    overwrite: bool,
) -> CommonResult<WorkerTaskProgress> {
    let reports = std::net::TcpListener::bind("127.0.0.1:0")?;
    let mut conf = t.fs.conf().clone();
    conf.job.task_report_interval = Duration::from_secs(60);
    let manager = TaskManager::with_rt(t.fs.clone_runtime(), &conf, "session")?;
    let mut command = load(t, key, "retry");
    command.set_overwrite(overwrite);
    let target = Path::from_str(&command.target_path)?;
    let mount_info = t.fs.get_mount_info(&target).await?.unwrap();
    let accepted = manager.submit_task(TransferTaskInfo {
        job: TransferJobInfo {
            job_id: "retry".into(),
            source_path: command.source_path.clone(),
            target_path: command.target_path.clone(),
            block_size: 1024 * 1024,
            replicas: 1,
            storage_type: Default::default(),
            ttl_ms: mount_info.ttl_ms,
            ttl_action: mount_info.ttl_action,
            mount_info,
            create_time: 0,
            overwrite: Some(overwrite),
        },
        task_id: task_id.into(),
        worker: Default::default(),
        source_path: command.source_path,
        target_path: command.target_path,
        create_time: 0,
        source_read_plan_json: String::new(),
        source_meta: Default::default(),
        transfer_report: Some(TransferTaskReportInfo {
            run_id: 1,
            attempt_id,
            worker_id: 1,
            worker_session_id: "session".into(),
            report_target: reports.local_addr()?.to_string(),
            report_endpoints: Vec::new(),
        }),
    })?;
    assert!(accepted.accepted, "{}", accepted.reject_reason);
    Ok(timeout(WAIT, async {
        loop {
            if let Some((progress, _)) =
                manager.query_transfer_task("retry", task_id, 1, attempt_id, "session")
            {
                if progress.state.is_finish() {
                    return progress;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await?)
}

async fn seed_multi(t: &Fixture, path: &Path, free: bool) -> CommonResult<()> {
    let data = vec![3; 24 * 1024 * 1024];
    t.write(path, &data).await?;
    timeout(WAIT, t.fs.wait_job_complete(path, true)).await??;
    t.drain().await?;
    t.wait_free_ready(path).await?;
    if free {
        t.fs.free(path, false).await?;
    }
    Ok(())
}

fn assert_multi_replacement(t: &Fixture, key: &str) {
    let data = t.s3("read", key);
    assert_eq!(data.len(), 24 * 1024 * 1024);
    assert!(data.iter().all(|b| *b == 7));
}

fn assert_no_transfer_temp(t: &Fixture) -> CommonResult<()> {
    for status in t.master.list_status("/m")? {
        assert!(!status.name.contains("curvine-transfer-tmp"), "{status:?}");
    }
    Ok(())
}

#[test]
#[ignore = "requires disposable MinIO"]
fn stage_refill_aborts_on_same_length_replacement_between_chunks() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/stage");
        seed_multi(t, &a, true).await?;
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.control(&format!(
            r#"{{"action":"replace_after_get","key":"{}/stage"}}"#,
            t.bucket
        ))?;
        let result =
            t.fs.resize(&a, FileAllocOpts::with_truncate(24 * 1024 * 1024))
                .await;
        let err = result.expect_err("refill unexpectedly published mixed bytes");
        assert!(
            err.to_string().contains("412") || err.to_string().contains("PreconditionFailed"),
            "{err}"
        );
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());
        assert_multi_replacement(t, "stage");
        assert_no_transfer_temp(t)?;
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn transfer_load_aborts_on_same_length_replacement_between_chunks() -> CommonResult<()> {
    run_proxy(false, async |t| {
        t.s3("put-multi", "multi");
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.control(&format!(
            r#"{{"action":"replace_after_get","key":"{}/multi"}}"#,
            t.bucket
        ))?;
        let progress = load_attempt(t, "multi", "task", 1).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert!(
            progress.message.contains("412") || progress.message.contains("PreconditionFailed"),
            "{progress:?}"
        );
        assert!(t.master.file_status("/m/multi").is_err());
        assert_multi_replacement(t, "multi");
        assert_no_transfer_temp(t)?;
        Ok(())
    })
}

// OpenDAL can also list a directory prefix with a GET on the bucket. Only a
// GET on the exact object key re-downloads the input.
fn assert_head_without_download(t: &Fixture, key: &str) -> CommonResult<()> {
    let status = t
        .proxy
        .as_ref()
        .unwrap()
        .control(r#"{"action":"status"}"#)?;
    let object = format!("{}/{key}", t.bucket);
    assert!(status.contains(&format!(r#"["head", "{object}", 200"#)));
    assert!(!status.contains(&format!(r#"["get", "{object}","#)));
    Ok(())
}

#[test]
#[ignore = "requires disposable MinIO"]
fn retry_default_load_after_lost_terminal_report() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let path = Path::from("/m/ext");
        t.s3("put", "ext");
        let first = load_attempt(t, "ext", "task", 1).await?;
        assert_eq!(first.state, WorkerTaskState::Completed, "{first:?}");
        let before = t.master.file_status(path.path())?;
        assert!(before.storage_policy.both_exists());
        assert!(!before.x_attr.contains_key(TRANSFER_TEMP_XATTR));
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        let retry = load_attempt(t, "ext", "task", 2).await?;
        assert_eq!(retry.state, WorkerTaskState::Completed, "{retry:?}");
        assert_eq!(retry.loaded_size, before.len);
        assert_eq!(t.master.file_status(path.path())?.id, before.id);
        assert_head_without_download(t, "ext")?;
        assert_eq!(
            load_attempt_with(t, "ext", "other", 1, false).await?.state,
            WorkerTaskState::Failed
        );
        t.s3("put-other", "ext");
        assert_eq!(
            load_attempt_with(t, "ext", "task", 3, false).await?.state,
            WorkerTaskState::Failed
        );
        assert_eq!(t.master.file_status(path.path())?.id, before.id);
        Ok(())
    })
}

#[cfg(feature = "fault-injection")]
async fn interrupt_finish_load(t: &Fixture, key: &str) -> CommonResult<FileStatus> {
    use curvine_fault::{FaultRuleBuilder, FaultRuntime};
    use curvine_fs_api::RpcCode;
    const RULE: &str = "interrupt-finish-load";
    let runtime = FaultRuntime::process();
    runtime.configure(
        RULE,
        FaultRuleBuilder::named("master.rpc.before_sync_dispatch")
            .matches("rpc_code", RpcCode::SetAttr as i32)?
            .times(1)?
            .return_error("injected failure after rename")?,
    )?;
    let first = load_attempt(t, key, "task", 1).await;
    runtime.remove(RULE)?;
    let first = first?;
    assert_eq!(first.state, WorkerTaskState::Failed, "{first:?}");
    assert!(
        first.message.contains("injected failure after rename"),
        "{first:?}"
    );
    let pending = t.master.file_status(format!("/m/{key}"))?;
    assert!(pending.storage_policy.cv_only() && pending.is_complete);
    assert!(pending.x_attr.contains_key(TRANSFER_TEMP_XATTR));
    assert!(pending.etag.is_none());
    Ok(pending)
}

#[cfg(feature = "fault-injection")]
#[test]
#[ignore = "requires disposable MinIO"]
fn retry_external_load_after_failed_finish() -> CommonResult<()> {
    run_proxy(false, async |t| {
        for (action, key) in [("put", "ext"), ("put-large", "large")] {
            let path = Path::from_str(format!("/m/{key}"))?;
            t.s3(action, key);
            let pending = interrupt_finish_load(t, key).await?;
            assert_eq!(pending.len > pending.block_size, key == "large");
            assert_eq!(
                load_attempt(t, key, "other", 1).await?.state,
                WorkerTaskState::Failed
            );
            let proxy = t.proxy.as_ref().unwrap();
            proxy.control(r#"{"action":"reset"}"#)?;
            let retry = load_attempt(t, key, "task", 2).await?;
            assert_eq!(retry.state, WorkerTaskState::Completed, "{retry:?}");
            assert_head_without_download(t, key)?;
            let result = t.master.file_status(path.path())?;
            assert_eq!(result.refill_token(), pending.refill_token());
            assert!(result.storage_policy.both_exists() && result.etag.is_some());
            assert!(!result.x_attr.contains_key(TRANSFER_TEMP_XATTR));
            assert!(!result.x_attr.contains_key("curvine.transfer.pending_load"));
            assert_eq!(result.x_attr["curvine.transfer.task_id"], b"task");
            t.wait_free_ready(&path).await?;
            assert_eq!(t.master.free(path.path(), false)?.inodes, 1);
            assert_eq!(t.s3("read", key).len() as i64, result.len);
        }
        Ok(())
    })
}

#[cfg(feature = "fault-injection")]
#[test]
#[ignore = "requires disposable MinIO"]
fn retry_cannot_acknowledge_changed_bytes() -> CommonResult<()> {
    run(false, async |t| {
        for key in ["remote", "local"] {
            t.s3("put", key);
            let pending = interrupt_finish_load(t, key).await?;
            let path = Path::from_str(format!("/m/{key}"))?;
            if key == "remote" {
                t.s3("put-other", key);
            } else {
                let mut writer = t.fs.cv().create(&path, true).await?;
                writer.write(DATA).await?;
                writer.complete().await?;
                assert_ne!(
                    pending.refill_token(),
                    t.master.file_status(path.path())?.refill_token()
                );
            }
            let retry = load_attempt(t, key, "task", 2).await?;
            assert_eq!(retry.state, WorkerTaskState::Failed, "{retry:?}");
            let result = t.master.file_status(path.path())?;
            assert_eq!(result.len, pending.len);
            assert!(result.storage_policy.cv_only() && result.etag.is_none());
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn recursive_free_skips_pending_and_is_idempotent() -> CommonResult<()> {
    run(false, async |t| {
        let dir = Path::from("/m/d");
        t.fs.mkdir(&dir, true).await?;
        t.seed(&Path::from("/m/d/a"), true).await?;
        assert_eq!(t.master.free("/m/d/a", true)?.inodes, 0);
        t.seed(&Path::from("/m/d/z"), false).await?;
        let mut open = t.fs.create(&Path::from("/m/d/b"), true).await?;
        open.write(b"open").await?;
        let recent = Path::from("/m/d/c");
        t.write(&recent, DATA).await?;
        timeout(WAIT, t.fs.wait_job_complete(&recent, true)).await??;
        let early = t.master.free(recent.path(), false);
        assert!(early.is_err() || early?.inodes == 0);
        assert_eq!(t.master.free(dir.path(), true)?.inodes, 1);
        assert_eq!(t.master.free(dir.path(), true)?.inodes, 0);
        assert!(t.master.file_status("/m/d/z")?.storage_policy.ufs_only());
        assert!(t.master.file_status("/m/d/c")?.storage_policy.both_exists());
        open.complete().await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn load_no_overwrite_refills_a_freed_inode() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let original = t.seed(&a, true).await?;
        transfer(t, load(t, "a", "refill")).await?;
        let new = cached(t, &a).await?;
        assert_ne!(new.id, original.id);
        assert_eq!(new.content_version(), original.content_version());
        assert_eq!(t.read(&a).await?, DATA);
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert_eq!(t.s3("read", "a"), DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn parallel_load_reuses_the_logical_generation() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/large");
        let data: Vec<_> = (0..3)
            .flat_map(|byte| std::iter::repeat_n(byte, 1024 * 1024))
            .collect();
        t.write(&a, &data).await?;
        t.wait_free_ready(&a).await?;
        let old = t.master.file_status(a.path())?;
        assert!(old.block_size < old.len);
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        transfer(t, load(t, "large", "parallel-refill")).await?;
        let new = cached(t, &a).await?;
        assert_ne!(old.id, new.id);
        assert_eq!(old.content_version(), new.content_version());
        let mut reader = t.fs.cv().open(&a).await?;
        let mut got = vec![0; data.len()];
        assert_eq!(reader.read_full(&mut got).await?, data.len());
        reader.complete().await?;
        assert!(got == data);
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.s3("read", "large") == data);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn external_load_can_be_freed() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.s3("put", "a");
        transfer(t, load(t, "a", "external")).await?;
        let current = cached(t, &a).await?;
        assert_eq!(t.read(&a).await?, b"replaced");
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        let freed = t.master.file_status(a.path())?;
        assert_eq!(current.id, freed.id);
        assert!(freed.storage_policy.ufs_only() && freed.etag.is_some());
        assert_eq!(t.s3("read", "a"), b"replaced");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn resync_then_cache_and_free() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.s3("put", "a");
        let resync = || TransferCommand::resync(format!("s3://{}", t.bucket), "/m", false, "test");
        transfer(t, resync()).await?;
        let initial = t.master.file_status(a.path())?;
        assert!(initial.storage_policy.ufs_only() && initial.etag.is_some());
        t.fs.async_cache(&a)?;
        cached(t, &a).await?;
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert_eq!(t.s3("read", "a"), b"replaced");
        t.s3("put", "a");
        transfer(t, resync()).await?;
        let rewritten = t.master.file_status(a.path())?;
        assert!(rewritten.storage_policy.ufs_mtime > initial.storage_policy.ufs_mtime);
        assert!(rewritten.storage_policy.ufs_only() && rewritten.etag.is_some());
        assert_ne!(initial.content_version(), rewritten.content_version());
        t.s3("put", "extra");
        transfer(t, resync().with_load(true)).await?;
        let extra = Path::from("/m/extra");
        t.wait_free_ready(&extra).await?;
        assert_eq!(t.master.free(extra.path(), false)?.inodes, 1);
        assert_eq!(t.s3("read", "extra"), b"replaced");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn refill_restores_short_ttl_bucket() -> CommonResult<()> {
    run_config(false, false, 0, 60_000, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        t.fs.async_cache(&a)?;
        let filled = cached(t, &a).await?;
        assert_eq!(filled.storage_policy.ttl_ms, 60_000);
        let buckets = t.master.fs_dir.read().get_ttl_bucket_list();
        let mut found = false;
        for key in buckets.expired_bucket_keys_at(filled.atime + 3_600_000) {
            if let Some(bucket) = buckets.take_bucket(key) {
                found |= bucket.snapshot().contains(&filled.id);
                buckets.put_back(&bucket);
            }
        }
        assert!(found, "refill must not keep the 24-hour staging TTL");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn read_only_view_and_ufs_uri_warm_the_source() -> CommonResult<()> {
    run(true, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        let source = t.fs.get_mount_info(&a).await?.unwrap();
        t.fs.bind_mount(
            &Path::from("/ro"),
            source.mount_id,
            "",
            MountOptionsBuilder::new()
                .access_mode(AccessMode::ReadOnly)
                .build(),
        )
        .await?;
        assert_eq!(t.read(&Path::from("/ro/a")).await?, DATA);
        let filled = cached(t, &a).await?;
        t.wait_free_ready(&a).await?;
        t.fs.free(&a, false).await?;
        t.fs.async_cache(&Path::from_str(format!("s3://{}/a", t.bucket))?)?;
        assert_ne!(cached(t, &a).await?.id, filled.id);
        assert_eq!(t.s3("read", "a"), DATA);
        Ok(())
    })
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires disposable MinIO"]
fn competing_refill_rename_keeps_the_kernel_identity() -> CommonResult<()> {
    use curvine_fuse::{fs::state::NodeState, FUSE_ROOT_ID};
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        curvine_fuse::FuseMetrics::ensure_init()?;
        let state = NodeState::new(t.fs.clone())?;
        let parent = state.fs_lookup(FUSE_ROOT_ID, "m").await?.ino;
        let ino = state.fs_lookup(parent, "a").await?.ino;
        let proxy = t.proxy.as_ref().unwrap();
        let key = format!("{}/a", t.bucket);
        proxy.control(r#"{"action":"reset"}"#)?;
        proxy.hold_with_strip("get", &key, false)?;
        let race = async {
            proxy.wait_held("get", &key).await?;
            t.fs.async_cache(&a)?;
            let filled = cached(t, &a).await?;
            proxy.release()?;
            CommonResult::Ok(filled.id)
        };
        let rename = state.fs_rename(
            parent,
            "a",
            parent,
            "b",
            curvine_model::RenameFlags::empty(),
            None,
        );
        let (result, winner) = tokio::join!(timeout(WAIT, rename), race);
        let id = winner?;
        result??;
        assert_eq!(state.master_id(ino), Some(id));
        assert_eq!(state.fs_lookup(parent, "b").await?.ino, ino);
        assert_eq!(t.master.file_status("/m/b")?.id, id);
        t.drain().await?;
        assert_eq!(t.s3("read", "b"), DATA);
        Ok(())
    })
}
fn ack_json(t: &Fixture, path: &Path) -> CommonResult<String> {
    let dir = t.master.fs_dir.read();
    let inode = MasterFilesystem::resolve_file_inode(&dir, path.path(), None)?;
    let ack = inode.as_file_ref()?.ufs_ack().unwrap();
    Ok(String::from_utf8(
        curvine_runtime::common::SerdeUtils::serialize_json(&ack)?,
    )?)
}

fn legacy_ack_json(t: &Fixture, path: &Path) -> CommonResult<Vec<u8>> {
    let dir = t.master.fs_dir.read();
    let inode = MasterFilesystem::resolve_file_inode(&dir, path.path(), None)?;
    let ack = inode.as_file_ref()?.ufs_ack().unwrap();
    let etag = String::from_utf8(curvine_runtime::common::SerdeUtils::serialize_json(
        &ack.etag,
    )?)?;
    Ok(format!(
        r#"{{"generation":{},"len":{},"ufs_mtime":{},"etag":{},"ack_ms":{},"op_id":{}}}"#,
        ack.generation, ack.len, ack.ufs_mtime, etag, ack.ack_ms, ack.op_id
    )
    .into_bytes())
}

fn store_legacy_ack(t: &Fixture, path: &Path) -> CommonResult<()> {
    let status = t.master.file_status(path.path())?;
    let bytes = legacy_ack_json(t, path)?;
    let mut fs_dir = t.master.fs_dir.write();
    let inode = MasterFilesystem::resolve_file_inode(&fs_dir, path.path(), Some(status.id))?;
    let opts = curvine_model::SetAttrOptsBuilder::new()
        .add_x_attr(curvine_model::INTERNAL_UFS_ACK, bytes)
        .build();
    fs_dir.unprotected_set_attr(inode, opts)?;
    Ok(())
}

fn assert_load_ack(t: &Fixture, path: &Path, len: i64, etag: &str) -> CommonResult<()> {
    let dir = t.master.fs_dir.read();
    let inode = MasterFilesystem::resolve_file_inode(&dir, path.path(), None)?;
    let file = inode.as_file_ref()?;
    let ack = file.ufs_ack().unwrap();
    assert_eq!(ack.generation, file.content_version());
    assert_eq!(ack.len, len);
    assert_eq!(
        ack.etag.as_deref().map(|v| v.trim_matches('"')),
        Some(etag.trim_matches('"'))
    );
    Ok(())
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_replaces_a_cached_target() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let old = t.seed(&a, false).await?;
        assert!(old.storage_policy.both_exists());
        let progress = load_attempt_with(t, "a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Completed, "{progress:?}");
        let new = cached(t, &a).await?;
        assert!(new.storage_policy.both_exists());
        assert_ne!(new.id, old.id);
        assert!(new.content_version() > old.content_version());
        assert_eq!(new.len, old.len);
        assert!(
            new.mtime > old.mtime,
            "cached overwrite must update mtime: old={} new={}",
            old.mtime,
            new.mtime
        );
        let head = String::from_utf8(t.s3("status", "a"))?;
        let etag = head.split_whitespace().next().unwrap().to_string();
        assert_load_ack(t, &a, new.len, &etag)?;
        assert_eq!(t.read(&a).await?, DATA);
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_replaces_a_cached_target_with_a_longer_object() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/large");
        let old = t.seed(&a, false).await?;
        t.s3("put-large", "large");
        let head = String::from_utf8(t.s3("status", "large"))?;
        let etag = head.split_whitespace().next().unwrap().to_string();
        transfer(t, overwrite_load(t, "large", "overwrite-large")).await?;
        let new = cached(t, &a).await?;
        assert_eq!(new.len, 3 * 1024 * 1024);
        assert!(new.len > old.len);
        assert!(new.content_version() > old.content_version());
        assert!(new.storage_policy.both_exists());
        assert_load_ack(t, &a, new.len, &etag)?;
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert_eq!(t.s3("read", "large").len(), new.len as usize);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_drops_staging_when_target_changes() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        let key = format!("{}/a", t.bucket);
        proxy.hold_with_strip("get", &key, false)?;
        let overwrite = load_attempt_with(t, "a", "task", 1, true);
        let writer = async {
            if let Err(err) = proxy.wait_held("get", &key).await {
                proxy.release()?;
                return Err(err);
            }
            t.write(&a, b"local-write").await?;
            proxy.release()?;
            CommonResult::Ok(())
        };
        let (result, wrote) = tokio::join!(overwrite, writer);
        wrote?;
        let progress = result?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(
            t.master.file_status("/m/a")?.len,
            b"local-write".len() as i64
        );
        assert_eq!(t.read(&a).await?, b"local-write");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_refuses_an_unacknowledged_target() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        let key = format!("{}/a", t.bucket);
        proxy.hold_with_strip("put", &key, false)?;
        let mut writer = t.fs.cv().create(&a, true).await?;
        writer.write(b"local-only").await?;
        writer.complete().await?;
        let progress = load_attempt_with(t, "a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert!(progress.message.contains("already exists"), "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(
            t.master.file_status("/m/a")?.len,
            b"local-only".len() as i64
        );
        assert_eq!(t.read(&a).await?, b"local-only");
        proxy.release()?;
        t.drain().await?;
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_false_refuses_a_cached_target() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let before = t.seed(&a, false).await?;
        let progress = load_attempt_with(t, "a", "task", 1, false).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert!(progress.message.contains("already exists"), "{progress:?}");
        let after = t.master.file_status("/m/a")?;
        assert_eq!(
            (after.id, after.content_version()),
            (before.id, before.content_version())
        );
        assert_no_transfer_temp(t)?;
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_refuses_a_pending_file_rename() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        t.seed(&a, false).await?;
        t.s3("put", "b");
        t.s3("directory", "blocked");
        t.write(&Path::from("/m/blocked"), DATA).await?;
        t.fs.rename(&a, &b).await?;
        let moved = t.master.file_status("/m/b")?;
        let required =
            u64::from_le_bytes(moved.x_attr["\0curvine.ufs_op_id"].as_slice().try_into()?);
        assert!(t.master.fs_dir.read().committed_ufs_applied() < required);
        let progress = load_attempt_with(t, "b", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(t.read(&b).await?, DATA);
        assert_eq!(t.s3("read", "b"), b"replaced");
        t.s3("remove", "blocked/");
        t.drain().await?;
        assert_eq!(t.s3("read", "b"), DATA);
        assert_eq!(t.s3("read", "a"), b"not found");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_refuses_a_pending_directory_rename() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let dir = Path::from("/m/d");
        let moved_dir = Path::from("/m/d2");
        let file = Path::from("/m/d/a");
        let moved_file = Path::from("/m/d2/a");
        t.seed(&file, false).await?;
        t.s3("put", "d2/a");
        t.s3("directory", "blocked");
        t.write(&Path::from("/m/blocked"), DATA).await?;
        t.fs.rename(&dir, &moved_dir).await?;
        let moved = t.master.file_status("/m/d2")?;
        let required =
            u64::from_le_bytes(moved.x_attr["\0curvine.ufs_op_id"].as_slice().try_into()?);
        assert!(t.master.fs_dir.read().committed_ufs_applied() < required);
        let progress = load_attempt_with(t, "d2/a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(t.read(&moved_file).await?, DATA);
        assert_eq!(t.s3("read", "d2/a"), b"replaced");
        t.s3("remove", "blocked/");
        t.drain().await?;
        assert_eq!(t.s3("read", "d2/a"), DATA);
        assert_eq!(t.s3("read", "d/a"), b"not found");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_refuses_a_legacy_ack() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        store_legacy_ack(t, &a)?;
        let before = t.master.file_status("/m/a")?;
        assert!(before.storage_policy.both_exists());
        assert_eq!(
            t.master.free("/m/a", false)?.inodes,
            0,
            "legacy ack must not free"
        );
        assert!(t.master.file_status("/m/a")?.storage_policy.both_exists());
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        let progress = load_attempt_with(t, "a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(t.master.file_status("/m/a")?.len, before.len);
        assert_eq!(t.read(&a).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_refuses_an_unverified_set_attr_ack() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let before = t.seed(&a, false).await?;
        let opts = curvine_model::SetAttrOptsBuilder::new()
            .ufs_mtime(before.storage_policy.ufs_mtime)
            .ufs_etag(before.etag.clone())
            .build();
        t.master.set_attr_if_current(
            "/m/a",
            opts,
            Some(before.id),
            Some(before.content_version()),
        )?;
        t.drain().await?;
        t.wait_free_ready(&a).await?;
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        assert_eq!(
            t.master.free("/m/a", false)?.inodes,
            0,
            "unverified SetAttr ack must not free"
        );
        assert!(t.master.file_status("/m/a")?.storage_policy.both_exists());
        let progress = load_attempt_with(t, "a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(t.read(&a).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn overwrite_load_refuses_an_unverified_upload() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"no_etag","value":true}"#)?;
        t.write(&a, DATA).await?;
        timeout(WAIT, t.fs.wait_job_complete(&a, true)).await??;
        t.drain().await?;
        t.wait_free_ready(&a).await?;
        let repairs = t.metric("free_s3_repair_count");
        assert_eq!(t.master.free(a.path(), false)?.inodes, 0);
        sleep(Duration::from_millis(150)).await;
        assert_eq!(t.metric("free_s3_repair_count"), repairs);
        assert!(t.master.file_status(a.path())?.storage_policy.both_exists());
        assert_eq!(t.read(&a).await?, DATA);

        let progress = load_attempt_with(t, "a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(t.read(&a).await?, DATA);

        t.s3("put", "a");
        let progress = load_attempt_with(t, "a", "task", 2, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert!(t.master.file_status(a.path())?.storage_policy.both_exists());
        assert_eq!(t.master.file_status(a.path())?.len, DATA.len() as i64);
        assert_eq!(t.read(&a).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn cv_load_of_legacy_ack_writes_verified_ack() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());
        store_legacy_ack(t, &a)?;

        transfer(t, load(t, "a", "refill-legacy")).await?;
        let refilled = cached(t, &a).await?;
        assert!(refilled.storage_policy.both_exists());
        let ack = ack_json(t, &a)?;
        assert!(ack.contains(r#""verified":true"#), "{ack}");
        assert_eq!(t.read(&a).await?, DATA);
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn read_refill_of_legacy_ack_stays_unverified() -> CommonResult<()> {
    run(true, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());
        store_legacy_ack(t, &a)?;

        assert_eq!(t.read(&a).await?, DATA);
        timeout(WAIT, async {
            while !t.fs.cv().get_block_locations(&a).await.is_ok_and(|f| {
                f.storage_policy.both_exists() && f.is_complete && !f.block_locs.is_empty()
            }) {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await?;
        t.drain().await?;
        assert!(t.master.file_status(a.path())?.storage_policy.both_exists());
        assert_eq!(t.read(&a).await?, DATA);
        assert_eq!(t.master.free(a.path(), false)?.inodes, 0);
        assert!(t.master.file_status(a.path())?.storage_policy.both_exists());
        assert_eq!(t.read(&a).await?, DATA);

        let progress = load_attempt_with(t, "a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Failed, "{progress:?}");
        assert_no_transfer_temp(t)?;
        assert_eq!(t.read(&a).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn verified_upload_free_refill_and_overwrite_roundtrip() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let old = t.seed(&a, false).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());

        transfer(t, load(t, "a", "verified-refill")).await?;
        let refilled = cached(t, &a).await?;
        assert!(refilled.storage_policy.both_exists());
        assert_eq!(t.read(&a).await?, DATA);

        let progress = load_attempt_with(t, "a", "task", 1, true).await?;
        assert_eq!(progress.state, WorkerTaskState::Completed, "{progress:?}");
        let new = cached(t, &a).await?;
        assert!(new.storage_policy.both_exists());
        assert!(new.content_version() > old.content_version());
        assert_eq!(t.read(&a).await?, DATA);
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn cv_export_verifies_a_legacy_ack() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        store_legacy_ack(t, &a)?;
        let before = t.master.file_status(a.path())?;
        assert!(before.storage_policy.both_exists());
        assert!(!ack_json(t, &a)?.contains(r#""verified":true"#));

        let source = Path::from("/m/a");
        let target = t.fs.toggle_path(&source, true).await?.unwrap();
        let mut command = TransferCommand {
            kind: TransferKind::Export,
            source_path: source.clone_uri(),
            target_path: target.clone_uri(),
            client_request_id: TransferCommand::default_client_request_id_with_overwrite(
                TransferKind::Export,
                source.clone_uri(),
                target.clone_uri(),
                true,
            ),
            submitter: "curvine-cli".to_string(),
            tenant: String::new(),
            options: Default::default(),
            files: Vec::new(),
        };
        command.set_overwrite(true);
        transfer(t, command).await?;

        let after = t.master.file_status(a.path())?;
        assert_eq!(after.content_version(), before.content_version());
        assert!(ack_json(t, &a)?.contains(r#""verified":true"#));
        assert_eq!(t.read(&a).await?, DATA);
        assert_eq!(t.s3("read", "a"), DATA);
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());
        Ok(())
    })
}
