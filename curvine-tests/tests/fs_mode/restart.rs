use super::*;
use curvine_fs_api::RpcCode;

#[derive(Clone, Copy)]
enum Cut {
    Owed,
    Late { multipart: bool, before: bool },
}

impl Cut {
    fn test_name(self) -> &'static str {
        match self {
            Self::Owed => "restart_owed_upload",
            Self::Late {
                multipart: false,
                before: true,
            } => "late_put_before_free_check",
            Self::Late {
                multipart: false,
                before: false,
            } => "late_put_after_free_check",
            Self::Late {
                multipart: true,
                before: true,
            } => "late_multipart_before_free_check",
            Self::Late {
                multipart: true,
                before: false,
            } => "late_multipart_after_free_check",
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Self::Late {
                multipart: true, ..
            } => "complete",
            _ => "put",
        }
    }

    fn old(self) -> Vec<u8> {
        match self {
            Self::Late {
                multipart: true, ..
            } => vec![3; 16 << 20],
            _ => DATA.to_vec(),
        }
    }
}

// Keep the proxy in the parent: killing the former leader must not cancel a
// request that has already left it. The proxy holds the complete request body.
async fn former_leader(t: &Fixture, dir: &std::path::Path, cut: Cut) -> CommonResult<()> {
    let a = Path::from("/m/a");
    let key = format!("{}/a", t.bucket);
    let proxy = t.proxy.as_ref().unwrap();
    match cut {
        Cut::Owed => {
            proxy.hold_with_strip("put", &key, false)?;
            t.write(&a, DATA).await?;
        }
        Cut::Late { before, .. } => {
            let old = cut.old();
            t.write(&a, &old).await?;
            t.drain().await?;
            assert_eq!(t.s3("read", "a"), old);
            proxy.control(r#"{"action":"reset"}"#)?;
            proxy.hold_with_strip(cut.operation(), &key, before)?;
            // A duplicate old export uses the production operator but does not
            // occupy the transfer scheduler's job key on the next leader.
            let (path, mount) = t.fs.get_mount(&a, RpcCode::OpenFile).await?.unwrap();
            let mut writer = mount.ufs()?.create_for_export(&path, true).await?;
            writer.write(&old).await?;
            tokio::spawn(async move { writer.complete().await });
        }
    }
    proxy.wait_held(cut.operation(), &key).await?;
    std::fs::write(dir.join("master.toml"), t.master_conf.to_pretty_toml()?)?;
    std::fs::write(dir.join("worker.toml"), t.worker_conf[0].to_pretty_toml()?)?;
    std::fs::write(dir.join("bucket"), &t.bucket)?;
    std::fs::write(dir.join("ready"), [])?;
    sleep(Duration::from_secs(90)).await;
    Ok(())
}

fn restart(cut: Cut) -> CommonResult<()> {
    // The saved ports were reserved by a different process. Keep the
    // restarted servers out of the suite's long-lived MiniCluster registry:
    // a later worker must not reuse a still-listening master's port.
    if std::env::var_os("FS_MODE_RESTART_PARENT").is_none() {
        let status = Command::new(std::env::current_exe()?)
            .args(["--exact", cut.test_name(), "--ignored", "--test-threads=1"])
            .env("FS_MODE_RESTART_PARENT", "1")
            .stdout(Stdio::inherit())
            .status()?;
        assert!(status.success(), "restart fixture exited: {status}");
        return Ok(());
    }
    if let Ok(dir) = std::env::var("FS_MODE_RESTART_CHILD") {
        return run(false, async |t| {
            former_leader(t, std::path::Path::new(&dir), cut).await
        });
    }
    let proxy = Proxy::start()?;
    let dir = tempfile::tempdir()?;
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            cut.test_name(),
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("FS_MODE_RESTART_CHILD", dir.path())
        .env("FS_MODE_PROXY_ENDPOINT", proxy.endpoint())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()?;
    let ready = dir.path().join("ready");
    for _ in 0..2500 {
        if ready.exists() {
            break;
        }
        if let Some(status) = child.try_wait()? {
            return curvine_core_error::err_box!("restart child exited: {}", status);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.kill()?;
    child.wait()?;
    if !ready.exists() {
        return curvine_core_error::err_box!("restart child did not become ready");
    }
    let mut master_conf = ClusterConf::from(dir.path().join("master.toml").display().to_string())?;
    master_conf.format_master = false;
    master_conf.master.allow_short_free_grace_for_test = true;
    if matches!(cut, Cut::Owed) {
        master_conf.journal.ufs_copy_timeout = "20s".into();
    }
    let mut worker = ClusterConf::from(dir.path().join("worker.toml").display().to_string())?;
    worker.format_worker = false;
    let cluster = MiniCluster::new(vec![master_conf.clone()], vec![worker]);
    cluster.start_cluster();
    let rt = cluster.clone_client_rt();
    let t = Fixture {
        fs: UnifiedFileSystem::with_rt(master_conf.clone(), rt.clone())?,
        master: cluster.get_active_master_fs(),
        web_port: master_conf.master.web_port,
        master_conf,
        worker_conf: cluster.worker_conf.clone(),
        bucket: std::fs::read_to_string(dir.path().join("bucket"))?,
        proxy: Some(proxy),
    };
    rt.block_on(async {
        t.drain().await?;
        let indices = t.indices();
        assert_eq!(indices.0, indices.1);
        assert_eq!(t.s3("read", "a"), cut.old());
        let proxy = t.proxy.as_ref().unwrap();
        let Cut::Late { multipart, before } = cut else {
            return proxy.release();
        };
        let key = format!("{}/a", t.bucket);
        let operation = cut.operation();
        let a = Path::from("/m/a");
        let new = if multipart {
            vec![7; 16 << 20]
        } else {
            b"ABCDEFGH".to_vec()
        };
        t.write(&a, &new).await?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), new);
        t.wait_free_ready(&a).await?;
        let repairs = t.metric("free_s3_repair_count");
        if before {
            // Emulate a non-enforcing store: the stale body wins before HEAD.
            proxy.release()?;
            proxy.wait_response(operation, &key, 200).await?;
            assert_eq!(t.s3("read", "a"), cut.old());
            let previous_ack = t.ack_ms(&a)?;
            assert!(t.fs.free(&a, false).await.is_err());
            assert!(!t
                .fs
                .cv()
                .get_block_locations(&a)
                .await?
                .block_locs
                .is_empty());
            assert_eq!(t.metric("free_s3_repair_count"), repairs + 1);
            timeout(WAIT, async {
                while t.s3("read", "a") != new {
                    sleep(Duration::from_millis(50)).await;
                }
            })
            .await?;
            t.wait_new_ack(&a, previous_ack, 2000).await?;
        }
        t.fs.free(&a, false).await?;
        assert!(t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        if !before {
            proxy.release()?;
            proxy.wait_response(operation, &key, 412).await?;
            assert_eq!(t.s3("read", "a"), new);
        }
        let mut reader = t.fs.open(&a).await?;
        let mut bytes = Vec::new();
        loop {
            let chunk = reader.async_read(None).await?;
            if chunk.is_empty() {
                break;
            }
            bytes.extend_from_slice(chunk.as_slice());
        }
        reader.complete().await?;
        assert_eq!(bytes, new);
        Ok(())
    })
}

pub fn restart_owed() -> CommonResult<()> {
    restart(Cut::Owed)
}

pub fn late_export(multipart: bool, before: bool) -> CommonResult<()> {
    restart(Cut::Late { multipart, before })
}
