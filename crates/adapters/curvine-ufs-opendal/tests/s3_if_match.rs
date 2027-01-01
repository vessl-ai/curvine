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

#![cfg(feature = "opendal-s3")]

use http::{header::IF_MATCH, HeaderValue, Method, Request, Response, StatusCode};
use opendal::layers::HttpClientLayer;
use opendal::raw::{Access, AccessorInfo, HttpBody, HttpClient, HttpFetch};
use opendal::{services::S3, Buffer, Operator};
use std::sync::{Arc, Mutex};

// Exercise the real S3 service and the same isolated HttpFetch hook as
// s3_create_only. A 2xx alone doesn't show that the store checks the header.
struct Probe {
    base: Arc<AccessorInfo>,
    expected: HeaderValue,
    responses: Arc<Mutex<Vec<StatusCode>>>,
}

impl HttpFetch for Probe {
    async fn fetch(&self, mut req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let upload = req
            .uri()
            .query()
            .is_some_and(|q| q.split('&').any(|p| p.starts_with("uploadId=")));
        let check = match *req.method() {
            Method::PUT if !upload => {
                assert_eq!(req.headers().get(IF_MATCH), Some(&self.expected));
                true
            }
            Method::POST if upload => true,
            Method::DELETE if !upload => true,
            _ => false,
        };
        if check && req.method() != Method::PUT {
            req.headers_mut().insert(IF_MATCH, self.expected.clone());
        }
        let response = self.base.http_client().fetch(req).await?;
        if check {
            self.responses.lock().unwrap().push(response.status());
        }
        Ok(response)
    }
}

fn configured() -> bool {
    ["ENDPOINT", "BUCKET", "REGION", "ACCESS_KEY", "SECRET_KEY"]
        .iter()
        .all(|key| std::env::var(format!("MOUNT_TEST_S3_{key}")).is_ok())
}

fn operator() -> opendal::Result<Operator> {
    let env = |key| std::env::var(format!("MOUNT_TEST_S3_{key}")).expect(key);
    let endpoint = env("ENDPOINT");
    let service = S3::default()
        .endpoint(&endpoint)
        .bucket(&env("BUCKET"))
        .region(&env("REGION"))
        .access_key_id(&env("ACCESS_KEY"))
        .secret_access_key(&env("SECRET_KEY"))
        .disable_config_load()
        .disable_ec2_metadata();
    Ok(Operator::new(service)?.finish())
}

#[derive(Clone, Copy, Debug)]
enum RequestKind {
    PutObject,
    CompleteMultipartUpload,
    DeleteObject,
}

async fn probe(kind: RequestKind) -> opendal::Result<()> {
    const PART: usize = 8 << 20;
    let base = operator()?;
    for stale in [false, true] {
        let key = format!("if-match-{}-{kind:?}-{stale}", std::process::id());
        base.write(&key, "original").await?;
        let original = base.stat(&key).await?;
        let tag = original.etag().expect("missing ETag");
        let responses = Arc::new(Mutex::new(Vec::new()));
        let client = Probe {
            base: base.inner().info(),
            expected: HeaderValue::from_str(tag).unwrap(),
            responses: responses.clone(),
        };
        let op = operator()?.layer(HttpClientLayer::new(HttpClient::with(client)));
        let mut writer = if matches!(kind, RequestKind::DeleteObject) {
            None
        } else {
            let mut w = op.writer_with(&key).if_match(tag).chunk(PART).await?;
            if matches!(kind, RequestKind::CompleteMultipartUpload) {
                w.write(vec![7; PART]).await?;
                w.write(vec![7; PART]).await?;
            } else {
                w.write("uploaded").await?;
            }
            Some(w)
        };
        if stale {
            base.write(&key, "replaced").await?;
            assert_ne!(base.stat(&key).await?.etag(), Some(tag));
        }
        let result = match writer.as_mut() {
            Some(w) => w.close().await.map(|_| ()),
            None => op.delete(&key).await,
        };
        let statuses = responses.lock().unwrap().clone();
        let present = base.exists(&key).await?;
        let bytes = if present {
            base.read(&key).await?.to_vec()
        } else {
            Vec::new()
        };
        eprintln!(
            "{kind:?} stale={stale} status={statuses:?} ok={} present={present} len={} winner_intact={}",
            result.is_ok(),
            bytes.len(),
            bytes == b"replaced"
        );
        if stale
            && matches!(kind, RequestKind::DeleteObject)
            && statuses == [StatusCode::NO_CONTENT]
        {
            eprintln!("store ignored If-Match on DeleteObject");
            result?;
            assert!(!present);
        } else if stale {
            assert_eq!(statuses, [StatusCode::PRECONDITION_FAILED]);
            assert!(result.is_err());
            assert_eq!(bytes, b"replaced");
            if let Some(w) = writer.as_mut() {
                let _ = w.abort().await;
            }
        } else {
            result?;
            assert_eq!(statuses.len(), 1);
            assert!(statuses[0].is_success());
            match kind {
                RequestKind::PutObject => assert_eq!(bytes, b"uploaded"),
                RequestKind::CompleteMultipartUpload => {
                    assert_eq!(bytes.len(), 2 * PART);
                    assert!(bytes.iter().all(|b| *b == 7));
                }
                RequestKind::DeleteObject => assert!(!present),
            }
        }
        base.delete(&key).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable local MinIO bucket"]
async fn if_match_put() -> opendal::Result<()> {
    if configured() {
        probe(RequestKind::PutObject).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable local MinIO bucket"]
async fn if_match_complete_multipart_upload() -> opendal::Result<()> {
    if configured() {
        probe(RequestKind::CompleteMultipartUpload).await?;
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable local MinIO bucket"]
async fn if_match_delete() -> opendal::Result<()> {
    if configured() {
        probe(RequestKind::DeleteObject).await?;
    }
    Ok(())
}
