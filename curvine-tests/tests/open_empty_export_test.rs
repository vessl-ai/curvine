// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![recursion_limit = "256"]

use curvine_client::rpc::TransferClient;
use curvine_core_error::CommonResult;
use curvine_fs_api::{Path, Writer};
use curvine_model::{
    AccessMode, MountOptionsBuilder, TransferCommand, TransferKind, TransferState, WriteType,
    JOURNAL_EXPORT_SUBMITTER, SOURCE_OPEN_EMPTY_MARKER,
};
use curvine_runtime::runtime::RpcRuntime;
use curvine_tests::Testing;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::time::Duration;
use tokio::time::{sleep, timeout};

#[test]
fn public_export_with_journal_submitter_fails_before_contacting_s3() -> CommonResult<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let testing = Testing::builder().build()?;
    let cluster = testing.start_cluster()?;
    let rt = cluster.clone_client_rt();
    let fs = testing.get_unified_fs_with_rt(rt.clone())?;
    rt.block_on(async move {
        let opts = MountOptionsBuilder::new()
            .write_type(WriteType::CacheMode)
            .access_mode(AccessMode::ReadWrite)
            .add_property(
                "s3.endpoint_url",
                format!("http://{}", listener.local_addr()?),
            )
            .add_property("s3.region_name", "us-east-1")
            .add_property("s3.credentials.access", "test")
            .add_property("s3.credentials.secret", "test")
            .add_property("opendal.operation_timeout", "1s")
            .build();
        fs.mount(&Path::from("s3://bucket/"), &Path::from("/m"), opts)
            .await?;
        // Both paths exceed the job summary limit.
        let part = "x".repeat(180);
        let source = Path::from_str(format!("/m/{part}/{part}/{part}"))?;
        let mut writer = fs.cv().create(&source, true).await?;
        let target = fs.toggle_path(&source, true).await?.unwrap();
        let client = TransferClient::with_context(fs.fs_context())?;
        let mut command = TransferCommand {
            kind: TransferKind::Export,
            source_path: source.clone_uri(),
            target_path: target.clone_uri(),
            client_request_id: "open-empty".into(),
            submitter: JOURNAL_EXPORT_SUBMITTER.into(),
            ..Default::default()
        };
        command.set_overwrite(true);
        let id = client.submit(command).await?.job_id;
        let status = timeout(Duration::from_secs(30), async {
            loop {
                let status = client.status_summary(&id).await.unwrap();
                if TransferState::from(status.state).is_terminal() {
                    break status;
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await?;
        assert_eq!(TransferState::from(status.state), TransferState::Failed);
        let message = status.progress.message;
        assert!(message.starts_with(SOURCE_OPEN_EMPTY_MARKER), "{message}");
        assert!(message.chars().count() <= 512);
        assert!(
            message.contains("close") && message.contains("retry"),
            "{message}"
        );
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        writer.cancel().await?;
        Ok(())
    })
}
