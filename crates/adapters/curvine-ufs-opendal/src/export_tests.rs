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
    Put(usize),
    Start,
    Part(usize),
    Finish,
    Abort,
}

#[derive(Clone)]
struct Store {
    exists: bool,
    reject: Option<Call>,
    calls: Arc<Mutex<Vec<Call>>>,
}

impl Store {
    fn calls(&self) -> Vec<Call> {
        self.calls.lock().unwrap().clone()
    }
}

impl HttpFetch for Store {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let query = req.uri().query().unwrap_or_default();
        let call = match *req.method() {
            Method::HEAD => Head,
            Method::PUT if query.is_empty() => Put(req.body().len()),
            Method::POST if query.contains("uploads") => Start,
            Method::PUT if query.contains("partNumber=") => Part(req.body().len()),
            Method::POST if query.contains("uploadId=") => Finish,
            Method::DELETE if query.contains("uploadId=") => Abort,
            _ => panic!("unexpected request: {} {query}", req.method()),
        };
        self.calls.lock().unwrap().push(call);
        let (status, body) = match call {
            _ if self.reject == Some(call) => (403, ""),
            Head if !self.exists => (404, ""),
            Start => (200, "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>"),
            Finish => (200, "<CompleteMultipartUploadResult><ETag>etag</ETag></CompleteMultipartUploadResult>"),
            Abort => (204, ""),
            _ => (200, ""),
        };
        let stream = futures::stream::iter([Ok(Buffer::from(body))]);
        Ok(Response::builder()
            .status(status)
            .header("ETag", "etag")
            .header(
                "Content-Length",
                if call == Head && self.exists {
                    3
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
        exists,
        reject,
        calls: Arc::default(),
    };
    fs.operator = fs
        .operator
        .layer(HttpClientLayer::new(HttpClient::with(store.clone())));
    (fs, path, store)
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
    }
}

const SIZE: usize = 8 * 1024 * 1024;

async fn write_parts(writer: &mut OpendalWriter) -> FsResult<()> {
    let chunk = DataSlice::bytes(vec![1; SIZE].into());
    writer.async_write(chunk.clone()).await?;
    writer.async_write(chunk).await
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
