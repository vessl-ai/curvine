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

use super::*;
use http::{Method, Request, Response};
use opendal::layers::HttpClientLayer;
use opendal::raw::{HttpBody, HttpClient, HttpFetch};
use opendal::Buffer;
use std::sync::{Arc, Mutex};
use Call::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Head,
    List,
    Put(usize),
    Start,
    Part(usize),
    Finish,
    Abort,
    Delete,
}

#[derive(Default)]
struct State {
    calls: Vec<Call>,
    conditional: Vec<Call>,
    reject_condition: Option<u16>,
    error_body: Option<&'static str>,
    distinct_etags: bool,
    object: Option<Vec<u8>>,
    parts: Vec<u8>,
}

#[derive(Clone)]
struct Store {
    reject: Option<Call>,
    state: Arc<Mutex<State>>,
}

impl Store {
    fn calls(&self) -> Vec<Call> {
        self.state.lock().unwrap().calls.clone()
    }
}

impl HttpFetch for Store {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        tokio::task::yield_now().await;
        let query = req.uri().query().unwrap_or_default();
        let call = match *req.method() {
            Method::HEAD => Head,
            Method::GET => List,
            Method::PUT if query.is_empty() => Put(req.body().len()),
            Method::POST if query.contains("uploads") => Start,
            Method::PUT if query.contains("partNumber=") => Part(req.body().len()),
            Method::POST if query.contains("uploadId=") => Finish,
            Method::DELETE if query.contains("uploadId=") => Abort,
            Method::DELETE => Delete,
            _ => panic!("unexpected request: {} {query}", req.method()),
        };
        let mut state = self.state.lock().unwrap();
        state.calls.push(call);
        let etag = if state.distinct_etags && req.uri().path().ends_with("/second") {
            "etag-2"
        } else {
            "etag"
        };
        let mut rejection = None;
        if let Some(condition) = req.headers().get("If-None-Match") {
            assert_eq!(condition, "*");
            assert!(matches!(call, Put(_) | Finish));
            state.conditional.push(call);
            rejection = state
                .reject_condition
                .or_else(|| state.object.as_ref().map(|_| 412));
        }
        if let Some(condition) = req.headers().get("If-Match") {
            assert_eq!(condition, etag);
            assert!(matches!(call, Put(_) | Finish | Delete));
            state.conditional.push(call);
            rejection = state.reject_condition;
        }
        let (status, body) = match call {
            _ if self.reject == Some(call) => (403, ""),
            _ if rejection.is_some() => (rejection.unwrap(), state.error_body.unwrap_or("<Error><Code>NotImplemented</Code></Error>")),
            Head if state.object.is_none() => (404, ""),
            List => (
                200,
                "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
            ),
            Start => (200, "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>"),
            Finish => (200, "<CompleteMultipartUploadResult><ETag>etag</ETag></CompleteMultipartUploadResult>"),
            Abort | Delete => (204, ""),
            _ => (200, ""),
        };
        if matches!(status, 200 | 204) {
            match call {
                Delete => state.object = None,
                Put(_) => state.object = Some(req.body().to_vec()),
                Part(_) => state.parts.extend(req.body().to_vec()),
                Finish => state.object = Some(std::mem::take(&mut state.parts)),
                _ => (),
            }
        }
        let stream = futures::stream::iter([Ok(Buffer::from(body))]);
        Ok(Response::builder()
            .status(status)
            .header("ETag", etag)
            .header(
                "Content-Length",
                if call == Head {
                    state.object.as_ref().map_or(0, Vec::len)
                } else {
                    body.len()
                },
            )
            .body(HttpBody::new(stream, Some(body.len() as u64)))
            .unwrap())
    }
}

fn fixture(scheme: &str, exists: bool, reject: Option<Call>) -> (OpendalFileSystem, Path, Store) {
    let path = Path::new(format!("{scheme}://bucket/object")).unwrap();
    let conf = HashMap::from([
        ("s3.region_name".into(), "us-east-1".into()),
        ("s3.credentials.access".into(), "test".into()),
        ("s3.credentials.secret".into(), "test".into()),
    ]);
    let mut fs = OpendalFileSystem::new(&path, conf).unwrap();
    let store = Store {
        reject,
        state: Arc::new(Mutex::new(State {
            object: exists.then(|| b"old".to_vec()),
            ..Default::default()
        })),
    };
    fs.operator = fs
        .operator
        .layer(HttpClientLayer::new(HttpClient::with(store.clone())));
    (fs, path, store)
}

#[tokio::test]
async fn replayed_export_falls_back_only_when_condition_is_unsupported() {
    for (code, multipart) in [(400, false), (501, true)] {
        let (fs, path, store) = fixture("s3", true, None);
        let before = s3_create_only::fallback_counter().get();
        {
            let mut state = store.state.lock().unwrap();
            state.reject_condition = Some(code);
            state.error_body = Some("<Error><Code>InvalidRequest</Code><Message>If-Match is not supported</Message></Error>");
        }
        let mut writer = fs.create_for_export(&path, true).await.unwrap();
        if multipart {
            write_parts(&mut writer).await.unwrap();
        } else {
            writer.write(b"replacement").await.unwrap();
        }
        writer.complete().await.unwrap();
        assert!(fs.replay().unwrap().state.is_disabled());
        assert_eq!(s3_create_only::fallback_counter().get(), before + 1);
        let mut next = fs.create_for_export(&path, true).await.unwrap();
        next.write(b"replacement two").await.unwrap();
        next.complete().await.unwrap();
        assert_eq!(s3_create_only::fallback_counter().get(), before + 1);
        {
            let mut state = store.state.lock().unwrap();
            let commit = if multipart { Finish } else { Put(11) };
            assert_eq!(state.conditional, [commit]);
            assert_eq!(
                state.calls.iter().filter(|call| **call == commit).count(),
                2
            );
            assert_eq!(state.object.take().unwrap(), b"replacement two");
        }
        let mut strict = fs.create_for_export(&path, false).await.unwrap();
        assert!(strict.complete().await.is_err());
        assert!(store.state.lock().unwrap().object.is_none());
    }
    let output = curvine_metrics::Metrics::text_output().unwrap();
    assert!(output.contains("s3_conditional_fallback_total"));
}

#[tokio::test]
async fn unrelated_bad_requests_do_not_disable_conditions() {
    for body in [
        "<Error><Code>RequestTimeout</Code></Error>",
        "<Error><Code>ExpiredToken</Code></Error>",
        "<Error><Code>BadDigest</Code></Error>",
        "<Error><Code>InvalidPart</Code></Error>",
        "<Error><Code>InvalidRequest</Code><Message>invalid input</Message></Error>",
        "",
    ] {
        let (fs, path, store) = fixture("s3", true, None);
        {
            let mut state = store.state.lock().unwrap();
            state.reject_condition = Some(400);
            state.error_body = Some(body);
        }
        let mut first = fs.create_for_export(&path, true).await.unwrap();
        assert!(first.complete().await.is_err(), "{body}");
        assert!(fs
            .delete_if_match(&path, false, Some("etag".into()))
            .await
            .is_err());
        store.state.lock().unwrap().reject_condition = None;
        let mut next = fs.create_for_export(&path, true).await.unwrap();
        next.complete().await.unwrap();
        let state = store.state.lock().unwrap();
        // OpenDAL can retry a timeout, but every attempt must be fenced.
        let mutations: Vec<_> = state.calls.iter().copied().filter(|c| *c != Head).collect();
        assert!(mutations.starts_with(&[Put(0)]));
        assert!(mutations.ends_with(&[Delete, Put(0)]));
        assert_eq!(state.conditional, mutations);
    }
}

#[tokio::test]
async fn overlapping_commits_keep_their_own_etags() {
    let (fs, path, store) = fixture("s3", true, None);
    store.state.lock().unwrap().distinct_etags = true;
    let second = Path::new("s3://bucket/second").unwrap();
    let mut first = fs.create_for_export(&path, true).await.unwrap();
    let mut other = fs.create_for_export(&second, true).await.unwrap();
    write_parts(&mut first).await.unwrap();
    let (a, b, delete) = tokio::join!(
        first.complete(),
        other.complete(),
        fs.delete_if_match(&second, false, Some("etag-2".into()))
    );
    a.unwrap();
    b.unwrap();
    delete.unwrap();
    let state = store.state.lock().unwrap();
    assert_eq!(state.conditional.len(), 3);
    for call in [Finish, Put(0), Delete] {
        assert!(state.conditional.contains(&call));
    }
}

#[tokio::test]
async fn conditional_delete_sends_etag_and_surfaces_precondition_failure() {
    let (fs, path, store) = fixture("s3", true, None);
    store.state.lock().unwrap().reject_condition = Some(412);
    let status = fs.get_status(&path).await.unwrap();
    assert!(fs.delete_if_match(&path, false, status.etag).await.is_err());
    let state = store.state.lock().unwrap();
    assert_eq!(state.conditional, [Delete]);
    assert!(state.object.is_some());
}

#[tokio::test]
async fn empty_export_waits_for_complete_unlike_plain_create() {
    for scheme in ["s3", "s3a"] {
        let (fs, path, store) = fixture(scheme, false, None);
        let mut plain = fs.create(&path, false).await.unwrap();
        assert_eq!(store.calls(), [Head, Put(0)]);
        plain.complete().await.unwrap();
        assert_eq!(store.calls(), [Head, Put(0)]);

        let (fs, path, store) = fixture(scheme, false, None);
        let mut writer = fs.create_for_export(&path, false).await.unwrap();
        writer.flush().await.unwrap();
        assert_eq!(store.calls(), [Head]);
        for _ in 0..2 {
            writer.complete().await.unwrap();
            assert_eq!(store.calls(), [Head, Put(0)]);
        }
    }
}

#[tokio::test]
async fn empty_export_replaces_existing_object_only_with_overwrite() {
    let (fs, path, store) = fixture("s3", true, None);
    assert!(matches!(
        fs.create_for_export(&path, false).await,
        Err(FsError::FileAlreadyExists(_))
    ));
    assert_eq!(store.calls(), [Head]);
    let mut writer = fs.create_for_export(&path, true).await.unwrap();
    assert_eq!(store.calls(), [Head, Head]);
    for _ in 0..2 {
        writer.complete().await.unwrap();
        assert_eq!(store.calls(), [Head, Head, Put(0)]);
    }
}

#[tokio::test]
async fn small_export_publishes_one_put() {
    let (fs, path, store) = fixture("s3", false, None);
    let mut writer = fs.create_for_export(&path, true).await.unwrap();
    writer.async_write(DataSlice::from("data")).await.unwrap();
    assert_eq!(store.calls(), [Head]);
    for _ in 0..2 {
        writer.complete().await.unwrap();
        assert_eq!(store.calls(), [Head, Put(4)]);
        assert_eq!(writer.status().etag.as_deref(), Some("etag"));
    }
}

const SIZE: usize = 8 * 1024 * 1024;

async fn write_parts(writer: &mut OpendalWriter) -> FsResult<()> {
    let chunk = DataSlice::bytes(vec![1; SIZE].into());
    writer.async_write(chunk.clone()).await?;
    writer.async_write(chunk).await
}

async fn race_at_commit(commit: Call) {
    let (fs, path, store) = fixture("s3", false, None);
    let mut writer = fs.create_for_export(&path, false).await.unwrap();
    let winner = match commit {
        Put(0) => b"winner".to_vec(),
        Put(4) => {
            writer.write(b"ours").await.unwrap();
            b"peer".to_vec()
        }
        Finish => {
            write_parts(&mut writer).await.unwrap();
            vec![7; 2 * SIZE]
        }
        _ => unreachable!(),
    };
    store.state.lock().unwrap().object = Some(winner.clone());
    let err = writer.complete().await.unwrap_err();
    assert!(matches!(err, FsError::FileAlreadyExists(_)), "{err}");
    assert!(writer.complete().await.is_err());
    let state = store.state.lock().unwrap();
    assert_eq!(state.conditional, [commit]);
    assert!(state.object.as_ref() == Some(&winner));
    if commit == Finish {
        assert_eq!(state.calls.last(), Some(&Abort));
    }
}

#[tokio::test]
async fn empty_export_cannot_replace_a_concurrent_put() {
    race_at_commit(Put(0)).await;
}

#[tokio::test]
async fn single_put_cannot_replace_a_same_size_object() {
    race_at_commit(Put(4)).await;
}

#[tokio::test]
async fn multipart_commit_cannot_replace_a_same_size_object() {
    race_at_commit(Finish).await;
}

#[tokio::test]
async fn conditional_conflict_is_not_retried() {
    for multipart in [false, true] {
        let (fs, path, store) = fixture("s3a", false, None);
        store.state.lock().unwrap().reject_condition = Some(409);
        let mut writer = fs.create_for_export(&path, false).await.unwrap();
        if multipart {
            write_parts(&mut writer).await.unwrap();
        }
        assert!(matches!(
            writer.complete().await,
            Err(FsError::FileAlreadyExists(_))
        ));
        let state = store.state.lock().unwrap();
        assert_eq!(state.conditional.len(), 1);
        assert!(state.object.is_none());
    }
}

#[tokio::test]
async fn rejected_condition_never_falls_back_to_an_unconditional_write() {
    for (code, multipart) in [(400, false), (501, true)] {
        let (fs, path, store) = fixture("s3", false, None);
        store.state.lock().unwrap().reject_condition = Some(code);
        let mut writer = fs.create_for_export(&path, false).await.unwrap();
        if multipart {
            write_parts(&mut writer).await.unwrap();
        }
        let error = writer.complete().await.unwrap_err().to_string();
        assert!(
            error.contains("If-None-Match") && error.contains(&code.to_string()),
            "{error}"
        );
        let state = store.state.lock().unwrap();
        assert_eq!(state.conditional.len(), 1);
        assert!(state.object.is_none());
    }
}

#[tokio::test]
async fn conditional_writer_does_not_change_other_writers_on_the_mount() {
    let (fs, path, store) = fixture("s3", false, None);
    let mut exclusive = fs.create_for_export(&path, false).await.unwrap();
    let mut ordinary = fs.create(&path, false).await.unwrap();
    ordinary.write(b"plain").await.unwrap();
    ordinary.complete().await.unwrap();
    assert!(matches!(
        exclusive.complete().await,
        Err(FsError::FileAlreadyExists(_))
    ));
    let mut replace = fs.create_for_export(&path, true).await.unwrap();
    replace.write(b"replacement").await.unwrap();
    replace.complete().await.unwrap();
    let state = store.state.lock().unwrap();
    assert_eq!(state.conditional, [Put(0), Put(11)]);
    assert_eq!(state.object.as_deref().unwrap(), b"replacement");
}

#[tokio::test]
async fn multipart_export_publishes_only_on_completion() {
    let (fs, path, store) = fixture("s3", false, None);
    let mut writer = fs.create_for_export(&path, true).await.unwrap();
    write_parts(&mut writer).await.unwrap();
    assert_eq!(store.calls(), [Head, Start, Part(SIZE)]);
    for _ in 0..2 {
        writer.complete().await.unwrap();
        assert_eq!(store.calls(), [Head, Start, Part(SIZE), Part(SIZE), Finish]);
        assert_eq!(writer.status().etag.as_deref(), Some("etag"));
    }
}

#[tokio::test]
async fn rejected_part_aborts_without_publishing() {
    let (fs, path, store) = fixture("s3", false, Some(Part(SIZE)));
    let mut writer = fs.create_for_export(&path, true).await.unwrap();
    assert!(write_parts(&mut writer).await.is_err());
    assert!(writer.complete().await.is_err());
    assert!(writer.complete().await.is_err());
    assert_eq!(store.calls(), [Head, Start, Part(SIZE), Abort]);
}

#[tokio::test]
async fn failed_complete_cannot_publish_on_retry() {
    for data in ["", "data"] {
        let (fs, path, store) = fixture("s3", true, Some(Put(data.len())));
        let mut writer = fs.create_for_export(&path, true).await.unwrap();
        writer.write(data.as_bytes()).await.unwrap();
        assert!(writer.complete().await.is_err());
        assert!(writer.complete().await.is_err());
        assert_eq!(store.calls(), [Head, Put(data.len())]);
    }
}

#[tokio::test]
async fn cancel_before_upload_discards_pending_export() {
    for data in ["", "buffered"] {
        let (fs, path, store) = fixture("s3", false, None);
        let mut writer = fs.create_for_export(&path, true).await.unwrap();
        writer.write(data.as_bytes()).await.unwrap();
        writer.cancel().await.unwrap();
        writer.complete().await.unwrap();
        assert_eq!(store.calls(), [Head]);
    }
}

#[tokio::test]
async fn cancel_after_one_chunk_does_not_publish_on_complete() {
    let (fs, path, store) = fixture("s3", false, None);
    let mut writer = fs.create_for_export(&path, true).await.unwrap();
    writer.async_write(DataSlice::from("data")).await.unwrap();
    writer.cancel().await.unwrap();
    writer.complete().await.unwrap();
    assert_eq!(store.calls(), [Head]);
}

#[tokio::test]
async fn cancel_during_multipart_export_only_aborts() {
    let (fs, path, store) = fixture("s3", false, None);
    let mut writer = fs.create_for_export(&path, true).await.unwrap();
    write_parts(&mut writer).await.unwrap();
    writer.cancel().await.unwrap();
    writer.complete().await.unwrap();
    assert_eq!(store.calls(), [Head, Start, Part(SIZE), Abort]);
}
