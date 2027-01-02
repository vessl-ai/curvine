//! Opt in with `--ignored --test-threads=1` against a disposable,
//! unversioned MinIO server. The independent object probe needs python3 with boto3.
#![recursion_limit = "256"]

#[path = "fs_mode/cache_fill.rs"]
mod cache_fill;
#[path = "fs_mode/replay.rs"]
mod replay;
#[path = "fs_mode/restart.rs"]
mod restart;

use curvine_client::unified::UnifiedFileSystem;
use curvine_config::ClusterConf;
use curvine_core_error::CommonResult;
use curvine_fs_api::{FileSystem, Path, Reader, Writer};
use curvine_model::{AccessMode, FileAllocOpts, FileStatus, MountOptionsBuilder, WriteType};
use curvine_runtime::runtime::RpcRuntime;
use curvine_server::master::{fs::MasterFilesystem, Master};
use curvine_server::test::MiniCluster;
use curvine_tests::Testing;
use std::io::{BufRead, BufReader, Read, Write as _};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{sleep, timeout};

const DATA: &[u8] = b"abcdefgh";
const WAIT: Duration = Duration::from_secs(25);

struct Proxy {
    child: Option<Child>,
    port: u16,
}

impl Proxy {
    fn start() -> CommonResult<Self> {
        let mut child = Command::new("python3")
            .args(["-u", "-c", include_str!("fs_mode/proxy.py")])
            .env(
                "S3_PROXY_UPSTREAM_PORT",
                std::env::var("MOUNT_TEST_S3_ENDPOINT")?
                    .rsplit(':')
                    .next()
                    .unwrap(),
            )
            .stdout(Stdio::piped())
            .spawn()?;
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        stdout.read_line(&mut line)?;
        let port = line.trim().parse()?;
        Ok(Self {
            child: Some(child),
            port,
        })
    }

    fn from_env() -> CommonResult<Option<Self>> {
        let Ok(endpoint) = std::env::var("FS_MODE_PROXY_ENDPOINT") else {
            return Ok(None);
        };
        let port = endpoint.rsplit(':').next().unwrap().parse()?;
        Ok(Some(Self { child: None, port }))
    }

    fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn control(&self, action: &str) -> CommonResult<String> {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port))?;
        write!(
            stream,
            "POST /__control__ HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\nContent-Type: application/json\r\n\r\n{}",
            action.len(),
            action
        )?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        let body = response
            .split_once("\r\n\r\n")
            .map(|v| v.1)
            .unwrap_or_default();
        if !response.starts_with("HTTP/1.1 200") {
            return curvine_core_error::err_box!("proxy control failed: {response}");
        }
        Ok(body.to_string())
    }

    fn hold_with_strip(&self, operation: &str, key: &str, strip: bool) -> CommonResult<()> {
        self.control(&format!(
            "{{\"action\":\"hold\",\"operation\":\"{operation}\",\"key\":\"{key}\",\"strip\":{strip}}}"
        ))?;
        Ok(())
    }

    fn release(&self) -> CommonResult<()> {
        self.control("{\"action\":\"release\"}")?;
        Ok(())
    }

    fn corrupt(&self, key: &str, data: &str) -> CommonResult<()> {
        self.control(&format!(
            "{{\"action\":\"corrupt\",\"key\":\"{key}\",\"data\":\"{data}\"}}"
        ))?;
        Ok(())
    }

    fn unavailable(&self, value: bool) -> CommonResult<()> {
        self.control(&format!("{{\"action\":\"unavailable\",\"value\":{value}}}"))?;
        Ok(())
    }

    async fn wait_response(&self, operation: &str, key: &str, status: u16) -> CommonResult<()> {
        timeout(WAIT, async {
            loop {
                let text = self.control("{\"action\":\"status\"}")?;
                if text.contains(&format!("\"{operation}\", \"{key}\", {status}, true")) {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
            Ok(())
        })
        .await?
    }

    async fn wait_held(&self, operation: &str, key: &str) -> CommonResult<()> {
        timeout(WAIT, async {
            loop {
                let status = self.control("{\"action\":\"status\"}")?;
                if status.starts_with(&format!(r#"{{"held": [["{operation}", "{key}"]"#)) {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
            Ok(())
        })
        .await?
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        if let Some(child) = self.child.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct Fixture {
    fs: UnifiedFileSystem,
    master: MasterFilesystem,
    bucket: String,
    proxy: Option<Proxy>,
    web_port: u16,
    master_conf: ClusterConf,
    worker_conf: Vec<ClusterConf>,
}

impl Fixture {
    fn s3(&self, action: &str, key: &str) -> Vec<u8> {
        let out = Command::new("python3")
            .args([
                "-c",
                include_str!("fs_mode/object.py"),
                &self.bucket,
                action,
                key,
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "S3 probe failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    }

    fn indices(&self) -> (i64, i64) {
        let text = Master::get_metrics()
            .unwrap()
            .text_output(self.master.clone(), None)
            .unwrap();
        let metric = |key: &str| {
            text.lines()
                .filter(|line| !line.starts_with('#'))
                .find_map(|line| {
                    let (head, value) = line.rsplit_once(' ')?;
                    (head.split('{').next() == Some(key)).then(|| value.parse::<i64>().unwrap())
                })
                .unwrap()
        };
        (metric("journal_applied"), metric("journal_ufs_applied"))
    }

    async fn drain(&self) -> CommonResult<()> {
        let old = self.indices().0;
        self.fs
            .cv()
            .mkdir(&Path::from_str(format!("/barrier-{old}"))?, true)
            .await?;
        timeout(WAIT, async {
            let mut prev = (-1, -1);
            let mut streak = 0;
            while streak < 4 {
                sleep(Duration::from_millis(250)).await;
                let (a, u) = self.indices();
                if a > old && a == u && prev == (a, u) {
                    streak += 1;
                } else {
                    streak = 0;
                }
                prev = (a, u);
            }
        })
        .await?;
        Ok(())
    }

    fn ack_ms(&self, path: &Path) -> CommonResult<i64> {
        let dir = self.master.fs_dir.read();
        let inode = MasterFilesystem::resolve_file_inode(&dir, path.path(), None)?;
        Ok(inode.as_file_ref()?.ufs_ack().unwrap().ack_ms)
    }

    async fn wait_new_ack(
        &self,
        path: &Path,
        previous_ms: i64,
        min_age_ms: i64,
    ) -> CommonResult<()> {
        timeout(WAIT, async {
            loop {
                {
                    let dir = self.master.fs_dir.read();
                    let inode = MasterFilesystem::resolve_file_inode(&dir, path.path(), None)?;
                    let file = inode.as_file_ref()?;
                    let now = curvine_runtime::common::LocalTime::mills() as i64;
                    if file.ufs_ack().is_some_and(|ack| {
                        ack.generation == file.content_version()
                            && ack.op_id >= inode.last_ufs_op_id()
                            && dir.committed_ufs_applied() >= ack.op_id
                            && ack.ack_ms > previous_ms
                            && now - ack.ack_ms >= min_age_ms
                    }) {
                        return Ok(());
                    }
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await?
    }

    // Local replay progress is not a committed watermark and it says nothing
    // about the age of the last upload. Wait for both before testing eviction.
    async fn wait_free_ready(&self, path: &Path) -> CommonResult<()> {
        self.wait_new_ack(path, -1, 2000).await
    }

    async fn write(&self, path: &Path, data: &[u8]) -> CommonResult<()> {
        let mut w = self.fs.create(path, true).await?;
        w.write(data).await?;
        w.complete().await?;
        Ok(())
    }

    async fn seed(&self, path: &Path, free: bool) -> CommonResult<FileStatus> {
        self.write(path, DATA).await?;
        timeout(WAIT, self.fs.wait_job_complete(path, true)).await??;
        self.drain().await?;
        let before = self.fs.get_status(path).await?;
        assert!(before.storage_policy.both_exists());
        self.wait_free_ready(path).await?;
        if free {
            self.fs.free(path, false).await?;
        }
        let blocks = self.fs.cv().get_block_locations(path).await?;
        assert_eq!(blocks.id, before.id);
        assert_eq!(blocks.storage_policy.ufs_only(), free);
        assert_eq!(blocks.block_locs.is_empty(), free);
        Ok(before)
    }

    async fn read(&self, path: &Path) -> CommonResult<Vec<u8>> {
        let mut reader = self.fs.open(path).await?;
        let mut buf = vec![0; 32];
        let n = reader.read_full(&mut buf).await?;
        reader.complete().await?;
        buf.truncate(n);
        Ok(buf)
    }

    fn metric(&self, key: &str) -> i64 {
        let text = Master::get_metrics()
            .unwrap()
            .text_output(self.master.clone(), None)
            .unwrap();
        text.lines()
            .filter(|line| !line.starts_with('#'))
            .find_map(|line| {
                let (head, value) = line.rsplit_once(' ')?;
                (head.split('{').next() == Some(key)).then(|| value.parse::<i64>().unwrap())
            })
            .unwrap_or(0)
    }

    fn http_free(&self, path: &str) -> CommonResult<u16> {
        let body = format!("{{\"path\":\"{path}\",\"recursive\":false}}");
        let mut stream = TcpStream::connect(("127.0.0.1", self.web_port))?;
        write!(
            stream,
            "POST /api/fs/free HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\nContent-Type: application/json\r\n\r\n{}",
            body.len(),
            body
        )?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        let status = response
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .parse()?;
        Ok(status)
    }
}

fn run(auto: bool, test: impl AsyncFnOnce(&Fixture) -> CommonResult<()>) -> CommonResult<()> {
    run_inner(auto, false, test)
}

fn run_proxy(auto: bool, test: impl AsyncFnOnce(&Fixture) -> CommonResult<()>) -> CommonResult<()> {
    run_inner(auto, true, test)
}

fn run_review(
    flush_ms: u64,
    test: impl AsyncFnOnce(&Fixture) -> CommonResult<()>,
) -> CommonResult<()> {
    run_config(false, false, flush_ms, 86_400_000, test)
}

fn run_inner(
    auto: bool,
    use_proxy: bool,
    test: impl AsyncFnOnce(&Fixture) -> CommonResult<()>,
) -> CommonResult<()> {
    run_config(auto, use_proxy, 0, 86_400_000, test)
}

fn run_ttl(test: impl AsyncFnOnce(&Fixture) -> CommonResult<()>) -> CommonResult<()> {
    run_config(false, true, 0, 200, test)
}

fn run_config(
    auto: bool,
    use_proxy: bool,
    flush_ms: u64,
    ttl_ms: i64,
    test: impl AsyncFnOnce(&Fixture) -> CommonResult<()>,
) -> CommonResult<()> {
    let base = tempfile::NamedTempFile::new()?;
    let conf = ClusterConf::default().to_pretty_toml()?.replace(
        "free_verification_grace = \"1h\"",
        "free_verification_grace = \"1ms\"",
    );
    std::fs::write(base.path(), conf)?;
    let testing = Testing::builder()
        .with_base_conf_path(base.path().display().to_string())
        .mutate_conf(move |c| {
            c.client.block_size_str = "1MB".into();
            c.master.heartbeat_interval = "100ms".into();
            c.master.worker_check_interval = "300ms".into();
            c.master.web_write_enabled = true;
            c.master.allow_short_free_grace_for_test = true;
            c.journal.retry_interval_secs = 1;
            c.journal.ufs_copy_timeout = "2s".into();
            if flush_ms > 0 {
                c.journal.writer_flush_batch_ms = flush_ms;
            }
            if ttl_ms < 1000 {
                c.master.ttl_checker_interval = "100ms".into();
                c.master.ttl_bucket_interval = "100ms".into();
            }
        })
        .build()?;
    let cluster = testing.start_cluster()?;
    let rt = cluster.clone_client_rt();
    let proxy = use_proxy.then(Proxy::start).transpose()?;
    let mut t = Fixture {
        fs: testing.get_unified_fs_with_rt(rt.clone())?,
        master: cluster.get_active_master_fs(),
        bucket: format!(
            "test-{}",
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ),
        proxy,
        web_port: cluster.master_conf[0].master.web_port,
        master_conf: cluster.master_conf[0].clone(),
        worker_conf: cluster.worker_conf.clone(),
    };
    if !use_proxy && std::env::var_os("FS_MODE_RESTART_CHILD").is_some() {
        if let Some(proxy) = Proxy::from_env()? {
            t.proxy = Some(proxy);
        }
    }
    let endpoint = t
        .proxy
        .as_ref()
        .map(|p| p.endpoint())
        .unwrap_or(std::env::var("MOUNT_TEST_S3_ENDPOINT")?);
    t.s3("init", "");
    rt.block_on(async {
        let opts = MountOptionsBuilder::new()
            .write_type(WriteType::FsMode)
            .access_mode(AccessMode::ReadWrite)
            .ttl_ms(ttl_ms)
            .auto_cache(auto)
            .add_property("load_task.parallel_streams", "2")
            .add_property("load_task.min_bytes_per_stream", "1048576")
            .add_property("s3.endpoint_url", endpoint)
            .add_property("s3.region_name", "us-east-1")
            .add_property("s3.force.path.style", "true")
            .add_property(
                "s3.credentials.access",
                std::env::var("MOUNT_TEST_S3_ACCESS_KEY")?,
            )
            .add_property(
                "s3.credentials.secret",
                std::env::var("MOUNT_TEST_S3_SECRET_KEY")?,
            )
            .build();
        let root = Path::from_str(format!("s3://{}/", t.bucket))?;
        t.fs.mount(&root, &Path::from("/m"), opts).await?;
        test(&t).await
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn hard_links() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        t.seed(&a, false).await?;
        for free in [false, true] {
            if free {
                t.fs.free(&a, false).await?;
            }
            let err = t.fs.cv().link(&a, &b).await.unwrap_err();
            assert!(err.to_string().contains("Operation not supported"));
            assert_eq!(t.fs.get_status(&a).await?.nlink, 1);
        }
        assert_eq!(t.s3("read", "a"), DATA);
        let native = Path::from("/native");
        t.write(&native, DATA).await?;
        t.fs.link(&native, &Path::from("/other")).await?;
        assert_eq!(t.fs.get_status(&native).await?.nlink, 2);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn free_preserves_mtime() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let before = t.seed(&a, true).await?;
        assert_eq!(t.fs.get_status(&a).await?.mtime, before.mtime);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn late_acknowledgement() -> CommonResult<()> {
    use curvine_model::SetAttrOptsBuilder;
    run(false, async |t| {
        let a = Path::from("/m/a");
        let mut first = t.fs.cv().create(&a, true).await?;
        first.write(DATA).await?;
        first.complete().await?;
        t.drain().await?;
        let before = t.fs.get_status(&a).await?;
        assert!(before.storage_policy.both_exists());
        let mut next = t.fs.cv().create(&a, true).await?;
        next.write(b"ABCDEFGH").await?;
        next.complete().await?;
        let stamp = SetAttrOptsBuilder::new().mtime(before.mtime).build();
        let new = t.master.set_attr("/m/a", stamp)?;
        assert_eq!(
            (new.id, new.len, new.mtime),
            (before.id, before.len, before.mtime)
        );
        // Simulate a delayed path-only callback from an older worker.
        let ack = SetAttrOptsBuilder::new()
            .ufs_mtime(before.storage_policy.ufs_mtime)
            .build();
        assert_ne!(new.content_version(), before.content_version());
        assert!(t
            .master
            .set_attr_if_current(
                "/m/a",
                ack.clone(),
                Some(before.id),
                Some(before.content_version())
            )?
            .storage_policy
            .cv_only());
        assert!(t.master.set_attr("/m/a", ack)?.storage_policy.cv_only());
        t.master.free("/m/a", false)?;
        assert!(t.master.file_status("/m/a")?.cv_exists());
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"ABCDEFGH");
        assert!(t.master.file_status("/m/a")?.storage_policy.both_exists());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn read_only_refill() -> CommonResult<()> {
    run(true, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        let before = t.master.set_attr(
            "/m/a",
            curvine_model::SetAttrOptsBuilder::new()
                .mtime(1)
                .atime(1)
                .build(),
        )?;
        let versions = t.s3("status", "a");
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
        assert_eq!(t.s3("status", "a"), versions);
        let filled = t.fs.get_status(&a).await?;
        assert_eq!(filled.mtime, before.mtime);
        assert!(!filled.is_expired());
        assert_eq!(t.read(&a).await?, DATA);
        // A user's write to the published file and a user name resembling
        // a staging path still owe their ordinary UFS effects.
        let name = "a.curvine-transfer-tmp-user";
        let dest = Path::from_str(format!("/m/{name}"))?;
        t.write(&a, b"replaced").await?;
        t.fs.rename(&a, &dest).await?;
        t.drain().await?;
        assert_eq!(t.s3("read", name), b"replaced");
        assert_eq!(t.s3("read", "a"), b"not found");
        Ok(())
    })
}

fn resize(free: bool, n: i64) -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, free).await?;
        t.fs.cv()
            .resize(&a, FileAllocOpts::with_truncate(n))
            .await?;
        let mut expected = DATA.to_vec();
        expected.resize(n as usize, 0);
        assert_eq!(t.read(&a).await?, expected);
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), expected);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn grow() -> CommonResult<()> {
    resize(true, 9)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn shrink() -> CommonResult<()> {
    resize(true, 7)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn cached_resize() -> CommonResult<()> {
    resize(false, 9)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn zero() -> CommonResult<()> {
    resize(true, 0)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn writer_and_allocation() -> CommonResult<()> {
    use curvine_model::FileAllocMode;
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        let mut writer = t.fs.open_for_write(&a).await?;
        writer.resize(FileAllocOpts::with_truncate(7)).await?;
        writer.complete().await?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"abcdefg");
        t.wait_free_ready(&a).await?;
        t.fs.free(&a, false).await?;
        t.fs.resize(&a, FileAllocOpts::with_alloc(9, FileAllocMode::DEFAULT))
            .await?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"abcdefg\0\0");
        t.wait_free_ready(&a).await?;
        t.fs.free(&a, false).await?;
        t.fs.fs_client()
            .resize(&a, FileAllocOpts::with_truncate(5))
            .await?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"abcde");
        t.wait_free_ready(&a).await?;
        t.fs.free(&a, false).await?;
        let standalone = curvine_client::file::CurvineFileSystem::with_rt(
            t.fs.conf().clone(),
            t.fs.clone_runtime(),
        )?;
        let err = standalone
            .resize(&a, FileAllocOpts::with_truncate(4))
            .await
            .expect_err("plain core must reject a freed-file mutation");
        assert!(err.to_string().contains("cache refill"), "{err}");
        assert!(t.master.file_status(a.path())?.storage_policy.ufs_only());
        assert_eq!(t.s3("read", "a"), b"abcde");
        Ok(())
    })
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires disposable MinIO"]
fn fuse_resize_by_path_and_handle() -> CommonResult<()> {
    use curvine_fuse::{fs::state::NodeState, FUSE_ROOT_ID};
    use curvine_model::OpenFlags;
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        curvine_fuse::FuseMetrics::ensure_init()?;
        let state = NodeState::new(t.fs.clone())?;
        let parent = state.fs_lookup(FUSE_ROOT_ID, "m").await?.ino;
        let ino = state.fs_lookup(parent, "a").await?.ino;
        let original = t.master.file_status("/m/a")?;
        state
            .fs_resize(ino, 0, FileAllocOpts::with_truncate(7))
            .await?;
        let resized = t.master.file_status("/m/a")?;
        assert_ne!(original.id, resized.id);
        assert_eq!(state.master_id(ino), Some(resized.id));
        state.verify_restore_file_identity(ino, &a, &original, &resized)?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"abcdefg");
        t.wait_free_ready(&a).await?;
        t.fs.free(&a, false).await?;
        let handle = state
            .fs_open(
                ino,
                OpenFlags::new_read_write().value(),
                t.fs.cv().create_opts_builder().build(),
            )
            .await?;
        let opened = t.master.file_status("/m/a")?;
        assert_ne!(resized.id, opened.id);
        assert_eq!(state.master_id(ino), Some(opened.id));
        state.verify_restore_file_identity(ino, &a, &handle.status(), &opened)?;
        assert!(state
            .verify_restore_file_identity(ino, &a, &handle.status(), &resized)
            .is_err());
        state
            .fs_resize(ino, handle.fh(), FileAllocOpts::with_truncate(9))
            .await?;
        state.release_handle(ino, handle.fh()).await?.1?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"abcdefg\0\0");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn missing_backing_file() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, true).await?;
        let before = t.fs.get_status(&a).await?;
        t.s3("remove", "a");
        assert!(t
            .fs
            .resize(&a, FileAllocOpts::with_truncate(7))
            .await
            .is_err());
        let after = t.fs.get_status(&a).await?;
        assert_eq!(
            (after.id, after.len, after.mtime),
            (before.id, before.len, before.mtime)
        );
        assert!(after.is_complete && after.storage_policy.ufs_only());
        t.fs.resize(&a, FileAllocOpts::with_truncate(0)).await?;
        t.drain().await?;
        assert!(t.s3("read", "a").is_empty());
        Ok(())
    })
}

fn rename(free: bool) -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        t.write(&b, b"replaced").await?;
        t.seed(&a, free).await?;
        t.fs.rename(&a, &b).await?;
        assert_eq!(t.read(&b).await?, DATA);
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&b)
            .await?
            .block_locs
            .is_empty());
        t.drain().await?;
        assert_eq!(t.s3("read", "b"), DATA);
        assert_eq!(t.s3("read", "a"), b"not found");
        timeout(WAIT, t.fs.wait_job_complete(&b, true)).await??;
        assert!(t.fs.get_status(&b).await?.storage_policy.both_exists());
        t.wait_free_ready(&b).await?;
        t.fs.free(&b, false).await?;
        assert!(t
            .fs
            .cv()
            .get_block_locations(&b)
            .await?
            .block_locs
            .is_empty());
        assert_eq!(t.read(&b).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn freed_rename() -> CommonResult<()> {
    rename(true)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn cached_rename() -> CommonResult<()> {
    rename(false)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn rename_retry() -> CommonResult<()> {
    run(false, async |t| {
        for source in ["copied", "removed"] {
            let a = Path::from_str(format!("/m/{source}"))?;
            let b = Path::from_str(format!("/m/{source}-dst"))?;
            t.seed(&a, true).await?;
            // Pin replay so the client must refill first. Only then simulate
            // an earlier replay having published dst, with or without delete.
            t.s3("directory", "blocked");
            t.write(&Path::from("/m/blocked"), DATA).await?;
            t.fs.rename(&a, &b).await?;
            assert_eq!(t.read(&b).await?, DATA);
            t.s3("copy", source);
            if source == "removed" {
                t.s3("remove", source);
            }
            t.s3("remove", "blocked/");
            t.drain().await?;
            assert_eq!(t.s3("read", source), b"not found");
            assert_eq!(t.s3("read", &format!("{source}-dst")), DATA);
            assert_eq!(t.read(&b).await?, DATA);
        }
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn pending_rename() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        let temp = Path::from("/m/save");
        let saved = Path::from("/m/saved");
        t.write(&b, b"replaced").await?;
        t.seed(&a, false).await?;
        // A directory at the export target pins replay at an unrelated entry.
        t.s3("directory", "blocked");
        t.write(&Path::from("/m/blocked"), DATA).await?;
        t.fs.rename(&a, &b).await?;
        let moved = t.master.file_status("/m/b")?;
        let committed = t.master.fs_dir.read().committed_ufs_applied();
        let required =
            u64::from_le_bytes(moved.x_attr["\0curvine.ufs_op_id"].as_slice().try_into()?);
        assert!(committed < required);
        t.fs.free(&b, false).await?;
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&b)
            .await?
            .block_locs
            .is_empty());
        t.write(&temp, DATA).await?;
        t.fs.rename(&temp, &saved).await?;
        assert_eq!(t.read(&saved).await?, DATA);
        assert_eq!(t.read(&b).await?, DATA);
        assert_eq!(t.s3("read", "a"), DATA);
        assert_eq!(t.s3("read", "b"), b"replaced");
        t.s3("remove", "blocked/");
        t.drain().await?;
        assert_eq!(t.read(&b).await?, DATA);
        assert_eq!(t.s3("read", "b"), DATA);
        assert_eq!(t.s3("read", "saved"), DATA);
        assert_eq!(t.s3("read", "save"), b"not found");
        assert!(t.master.fs_dir.read().committed_ufs_applied() >= required);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn directory_rename_free_waits_for_committed_replay() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let file = Path::from("/m/d/a");
        let dir = Path::from("/m/d");
        let moved_dir = Path::from("/m/d2");
        let moved_file = Path::from("/m/d2/a");
        t.seed(&file, false).await?;
        let previous_ack = t.ack_ms(&file)?;
        let repairs = t.metric("free_s3_repair_count");
        // A directory at the export target pins replay at an unrelated entry.
        t.s3("directory", "blocked");
        t.write(&Path::from("/m/blocked"), DATA).await?;
        t.fs.rename(&dir, &moved_dir).await?;
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"reset"}"#)?;
        let res = t.master.free("/m/d2/a", false)?;
        assert_eq!(res.inodes, 0);
        assert!(t
            .master
            .file_status("/m/d2/a")?
            .storage_policy
            .both_exists());
        assert_eq!(t.metric("free_s3_repair_count"), repairs);
        let log = proxy.control(r#"{"action":"status"}"#)?;
        assert!(
            !log.contains(&format!(r#"["PUT", "/{}/d2/a""#, t.bucket)),
            "{log}"
        );
        t.s3("remove", "blocked/");
        t.drain().await?;
        t.wait_new_ack(&moved_file, previous_ack, 2000).await?;
        let freed = t.master.free("/m/d2/a", false)?;
        assert_eq!(freed.inodes, 1);
        assert!(t.master.file_status("/m/d2/a")?.storage_policy.ufs_only());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn renamed_then_changed() -> CommonResult<()> {
    run(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        let c = Path::from("/m/c");
        t.seed(&a, true).await?;
        t.fs.rename(&a, &b).await?;
        t.write(&b, b"ABCDEFGH").await?;
        t.fs.rename(&b, &c).await?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"not found");
        assert_eq!(t.s3("read", "b"), b"not found");
        assert_eq!(t.s3("read", "c"), b"ABCDEFGH");
        t.wait_free_ready(&c).await?;
        t.fs.free(&c, false).await?;
        assert_eq!(t.read(&c).await?, b"ABCDEFGH");
        t.fs.rename(&c, &a).await?;
        t.fs.delete(&a, false).await?;
        t.drain().await?;
        assert_eq!(t.s3("read", "a"), b"not found");
        assert_eq!(t.s3("read", "c"), b"not found");
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn directory_rename() -> CommonResult<()> {
    run(false, async |t| {
        let src = Path::from("/m/src");
        let dst = Path::from("/m/dst");
        t.seed(&Path::from("/m/src/sub/a"), true).await?;
        t.seed(&Path::from("/m/src/b"), false).await?;
        let err = t.fs.rename(&src, &dst).await.unwrap_err();
        assert!(
            matches!(err, curvine_error::FsError::CrossDevice(_)),
            "{err}"
        );
        assert_eq!(t.read(&Path::from("/m/src/sub/a")).await?, DATA);
        assert_eq!(t.read(&Path::from("/m/src/b")).await?, DATA);
        assert!(t.fs.get_status(&dst).await.is_err());
        assert_eq!(t.s3("read", "src/sub/a"), DATA);
        assert_eq!(t.s3("read", "src/b"), DATA);

        // A directory whose descendants are all cached retains ordinary rename.
        t.fs.rename(&Path::from("/m/src/b"), &Path::from("/m/cached"))
            .await?;
        t.fs.mkdir(&Path::from("/m/cached-dir"), true).await?;
        t.write(&Path::from("/m/cached-dir/b"), DATA).await?;
        t.fs.rename(&Path::from("/m/cached-dir"), &Path::from("/m/cached-dst"))
            .await?;
        t.drain().await?;
        assert_eq!(t.s3("read", "cached"), DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn rename_exchange() -> CommonResult<()> {
    use curvine_model::RenameFlags;
    run(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        t.seed(&a, false).await?;
        t.write(&b, b"ABCDEFGH").await?;
        let err =
            t.fs.rename_with_flags(&a, &b, RenameFlags::EXCHANGE)
                .await
                .unwrap_err();
        assert!(err.to_string().contains("Operation not supported"), "{err}");
        assert_eq!(t.read(&a).await?, DATA);
        assert_eq!(t.read(&b).await?, b"ABCDEFGH");

        let native_a = Path::from("/native-a");
        let native_b = Path::from("/native-b");
        t.write(&native_a, DATA).await?;
        t.write(&native_b, b"ABCDEFGH").await?;
        t.fs.rename_with_flags(&native_a, &native_b, RenameFlags::EXCHANGE)
            .await?;
        assert_eq!(t.read(&native_a).await?, b"ABCDEFGH");
        assert_eq!(t.read(&native_b).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn restart_owed_upload() -> CommonResult<()> {
    restart::restart_owed()
}

#[test]
#[ignore = "requires disposable MinIO"]
fn late_put_before_free_check() -> CommonResult<()> {
    restart::late_export(false, true)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn late_put_after_free_check() -> CommonResult<()> {
    restart::late_export(false, false)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn late_multipart_before_free_check() -> CommonResult<()> {
    restart::late_export(true, true)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn late_multipart_after_free_check() -> CommonResult<()> {
    restart::late_export(true, false)
}

#[test]
#[ignore = "requires disposable MinIO"]
fn s3_unavailable_rename() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        let b = Path::from("/m/b");
        let before = t.seed(&a, true).await?;
        t.proxy.as_ref().unwrap().unavailable(true)?;
        assert!(t.fs.rename(&a, &b).await.is_err());
        let after = t.fs.get_status(&a).await?;
        assert_eq!((after.id, after.len), (before.id, before.len));
        assert!(after.storage_policy.ufs_only());
        assert!(t.fs.get_status(&b).await.is_err());
        t.proxy.as_ref().unwrap().unavailable(false)?;
        assert_eq!(t.read(&a).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn s3_unavailable_truncate() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        let before = t.seed(&a, true).await?;
        t.proxy.as_ref().unwrap().unavailable(true)?;
        assert!(t
            .fs
            .resize(&a, FileAllocOpts::with_truncate(7))
            .await
            .is_err());
        let after = t.fs.get_status(&a).await?;
        assert_eq!((after.id, after.len), (before.id, before.len));
        assert!(after.storage_policy.ufs_only());
        t.proxy.as_ref().unwrap().unavailable(false)?;
        assert_eq!(t.read(&a).await?, DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn s3_unavailable_free() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        t.proxy.as_ref().unwrap().unavailable(true)?;
        assert!(t.fs.free(&a, false).await.is_err());
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        t.proxy.as_ref().unwrap().unavailable(false)?;
        t.fs.free(&a, false).await?;
        assert!(t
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
fn s3_unavailable_http_free() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        t.seed(&a, false).await?;
        t.proxy.as_ref().unwrap().unavailable(true)?;
        assert!(t.http_free("/m/a")? >= 400);
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        t.proxy.as_ref().unwrap().unavailable(false)?;
        assert_eq!(t.http_free("/m/a")?, 200);
        assert!(t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn s3_unavailable_ttl_free() -> CommonResult<()> {
    run_ttl(async |t| {
        let a = Path::from("/m/a");
        t.write(&a, DATA).await?;
        timeout(WAIT, t.fs.wait_job_complete(&a, true)).await??;
        t.proxy.as_ref().unwrap().unavailable(true)?;
        t.drain().await?;

        sleep(Duration::from_millis(1500)).await;
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        t.proxy.as_ref().unwrap().unavailable(false)?;
        timeout(WAIT, async {
            while !t
                .fs
                .cv()
                .get_block_locations(&a)
                .await
                .unwrap()
                .block_locs
                .is_empty()
            {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await?;
        assert_eq!(t.s3("read", "a"), DATA);
        Ok(())
    })
}

#[cfg(target_os = "linux")]
mod fuse_rename_tests {
    use super::*;
    use curvine_fuse::fs::{CurvineFileSystem, FileSystem as _};
    use curvine_fuse::raw::fuse_abi::{fuse_in_header, fuse_link_in, fuse_rename_in};
    use curvine_fuse::FUSE_ROOT_ID;

    async fn lookup_async(fs: &CurvineFileSystem, parent: u64, name: &str) -> CommonResult<u64> {
        Ok(fs.state().fs_lookup(parent, name).await?.ino)
    }

    #[test]
    #[ignore = "requires disposable MinIO"]
    fn fuse_hard_link_unsupported() -> CommonResult<()> {
        run(false, async |t| {
            t.seed(&Path::from("/m/a"), false).await?;
            let fs = CurvineFileSystem::new(t.fs.conf().clone(), t.fs.clone_runtime())?;
            let parent = lookup_async(&fs, FUSE_ROOT_ID, "m").await?;
            let ino = lookup_async(&fs, parent, "a").await?;
            let header = fuse_in_header {
                nodeid: parent,
                ..Default::default()
            };
            let arg = fuse_link_in { oldnodeid: ino };
            let op = curvine_fuse::fs::operator::Link {
                header: &header,
                arg: &arg,
                name: std::ffi::OsStr::new("b"),
            };
            let err = fs.link(op).await.unwrap_err();
            assert!(
                err.to_string()
                    .starts_with(&format!("errno {}:", libc::EOPNOTSUPP)),
                "{err}"
            );
            Ok(())
        })
    }

    #[test]
    #[ignore = "requires disposable MinIO"]
    fn interrupt_during_staged_rename_leaves_source_in_place() -> CommonResult<()> {
        use curvine_runtime::sync::FastDashMap;
        use std::sync::Arc;
        run_proxy(false, async |t| {
            let a = Path::from("/m/a");
            let original = t.seed(&a, true).await?;
            let fs = CurvineFileSystem::new(t.fs.conf().clone(), t.fs.clone_runtime())?;
            let parent = lookup_async(&fs, FUSE_ROOT_ID, "m").await?;
            let ino = lookup_async(&fs, parent, "a").await?;
            let header = fuse_in_header {
                nodeid: parent,
                unique: 17,
                ..Default::default()
            };
            let arg = fuse_rename_in { newdir: parent };
            let op = curvine_fuse::fs::operator::Rename {
                header: &header,
                arg: &arg,
                old_name: std::ffi::OsStr::new("a"),
                new_name: std::ffi::OsStr::new("b"),
            };
            let cancel = Arc::new(tokio::sync::Notify::new());
            let pending = Arc::new(FastDashMap::default());
            pending.insert(header.unique, cancel.clone());
            curvine_fuse::fs::FileSystem::set_pending_requests(&fs, pending);
            let proxy = t.proxy.as_ref().unwrap();
            let key = format!("{}/a", t.bucket);
            proxy.control(r#"{"action":"reset"}"#)?;
            proxy.hold_with_strip("get", &key, false)?;
            let interrupt = async {
                proxy.wait_held("get", &key).await?;
                cancel.notify_one();
                CommonResult::Ok(())
            };
            let (res, sent) = tokio::join!(timeout(WAIT, fs.rename(op)), interrupt);
            proxy.release()?;
            sent?;
            let err = res?.unwrap_err();
            assert!(
                err.to_string()
                    .starts_with(&format!("errno {}:", libc::EINTR)),
                "{err}"
            );
            assert_eq!(lookup_async(&fs, parent, "a").await?, ino);
            assert_eq!(t.master.file_status("/m/a")?.id, original.id);
            assert!(t.master.file_status("/m/b").is_err());
            t.drain().await?;
            assert_eq!(t.s3("read", "a"), DATA);
            assert_eq!(t.s3("read", "b"), b"not found");
            Ok(())
        })
    }

    #[test]
    #[ignore = "requires disposable MinIO"]
    fn fuse_freed_rename() -> CommonResult<()> {
        run(false, async |t| {
            t.seed(&Path::from("/m/a"), true).await?;
            let fs = CurvineFileSystem::new(t.fs.conf().clone(), t.fs.clone_runtime())?;
            let parent = lookup_async(&fs, FUSE_ROOT_ID, "m").await?;
            let ino = lookup_async(&fs, parent, "a").await?;
            let header = fuse_in_header {
                nodeid: parent,
                ..Default::default()
            };
            let arg = fuse_rename_in { newdir: parent };
            let op = curvine_fuse::fs::operator::Rename {
                header: &header,
                arg: &arg,
                old_name: std::ffi::OsStr::new("a"),
                new_name: std::ffi::OsStr::new("b"),
            };
            fs.rename(op).await?;
            assert_eq!(lookup_async(&fs, parent, "b").await?, ino);
            assert_eq!(
                fs.state().master_id(ino),
                Some(t.master.file_status("/m/b")?.id)
            );
            t.drain().await?;
            assert_eq!(t.s3("read", "b"), DATA);
            assert_eq!(t.s3("read", "a"), b"not found");
            assert_eq!(t.read(&Path::from("/m/b")).await?, DATA);
            Ok(())
        })
    }
}

#[test]
#[ignore = "requires disposable MinIO"]
fn upload_without_etag_keeps_cache_without_repair_loop() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/a");
        let proxy = t.proxy.as_ref().unwrap();
        proxy.control(r#"{"action":"no_etag","value":true}"#)?;
        t.write(&a, DATA).await?;
        timeout(WAIT, t.fs.wait_job_complete(&a, true)).await??;
        t.drain().await?;
        let before = t.fs.get_status(&a).await?;
        assert!(before.storage_policy.both_exists());
        {
            let dir = t.master.fs_dir.read();
            let inode = MasterFilesystem::resolve_file_inode(&dir, a.path(), None)?;
            let file = inode.as_file_ref()?;
            let ack = file.ufs_ack().unwrap();
            assert_eq!(ack.generation, file.content_version());
            assert!(ack.etag.is_none());
        }
        t.wait_free_ready(&a).await?;
        let repairs = t.metric("free_s3_repair_count");
        for _ in 0..3 {
            assert_eq!(t.master.free(a.path(), false)?.inodes, 0);
        }
        assert!(t.master.file_status(a.path())?.storage_policy.both_exists());
        assert!(!t
            .fs
            .cv()
            .get_block_locations(&a)
            .await?
            .block_locs
            .is_empty());
        sleep(Duration::from_millis(150)).await;
        assert_eq!(t.metric("free_s3_repair_count"), repairs);
        assert_eq!(t.s3("read", "a"), DATA);
        Ok(())
    })
}

#[test]
#[ignore = "requires disposable MinIO"]
fn multipart_upload_keeps_etag_ack_and_frees() -> CommonResult<()> {
    run_proxy(false, async |t| {
        let a = Path::from("/m/multi");
        let data = vec![5u8; 16 << 20];
        t.write(&a, &data).await?;
        timeout(WAIT, t.fs.wait_job_complete(&a, true)).await??;
        t.drain().await?;
        let proxy = t.proxy.as_ref().unwrap();
        let log = proxy.control(r#"{"action":"status"}"#)?;
        assert!(log.contains("uploadId="), "{log}");
        let status = t.master.file_status("/m/multi")?;
        assert!(status.storage_policy.both_exists());
        assert!(
            status.etag.is_some(),
            "multipart acknowledgement must keep the ETag"
        );
        t.wait_free_ready(&a).await?;
        assert_eq!(t.master.free(a.path(), false)?.inodes, 1);
        assert!(t.master.file_status("/m/multi")?.storage_policy.ufs_only());
        assert_eq!(t.s3("read", "multi").len(), data.len());
        Ok(())
    })
}
