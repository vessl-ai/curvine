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

#[tokio::test]
async fn file_create_and_append_use_configured_chunks() {
    let dir = std::env::temp_dir().join(format!("cv-opendal-write-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("data.bin");
    let path = Path::new(format!("file://{}", file.display())).unwrap();
    let conf = HashMap::from([
        (OpendalConf::WRITE_CHUNK_SIZE.into(), "4".into()),
        (OpendalConf::WRITE_CONCURRENT.into(), "2".into()),
    ]);
    let fs = OpendalFileSystem::new(&path, conf).unwrap();
    let mut w = fs.create(&path, true).await.unwrap();
    assert_eq!(w.chunk_size(), 4);
    w.write(b"abc").await.unwrap();
    w.complete().await.unwrap();
    let mut w = fs.append(&path).await.unwrap();
    assert_eq!(w.chunk_size(), 4);
    assert_eq!(w.write_concurrent, 2);
    w.write(b"defgh").await.unwrap();
    w.async_write(DataSlice::from("ijk")).await.unwrap();
    w.complete().await.unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), b"abcdefghijk");
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(feature = "opendal-s3")]
mod s3 {
    use super::*;
    use bytes::Bytes;
    use http::{Method, Request, Response};
    use opendal::layers::HttpClientLayer;
    use opendal::raw::{HttpBody, HttpClient, HttpFetch};
    use opendal::Buffer;
    use std::sync::{Arc, Mutex};
    use tokio::sync::Barrier;

    const MIB: usize = 1024 * 1024;
    const INITIATED: &str =
        "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>";
    const COMPLETED: &str =
        "<CompleteMultipartUploadResult><ETag>etag</ETag></CompleteMultipartUploadResult>";

    #[derive(Default)]
    struct Uploads {
        puts: Vec<usize>,
        parts: Vec<(usize, usize)>,
        in_flight: usize,
        max_in_flight: usize,
    }

    struct Store {
        uploads: Arc<Mutex<Uploads>>,
        gate: Barrier,
        object_len: usize,
    }

    impl HttpFetch for Store {
        async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            let query = req.uri().query().unwrap_or_default();
            let body = match *req.method() {
                // Overwrite an existing object so there is no empty placeholder PUT.
                Method::HEAD => Buffer::new(),
                Method::GET => Buffer::from(vec![1; self.object_len]),
                Method::POST if query.contains("uploads") => Buffer::from(INITIATED),
                Method::POST if query.contains("uploadId=") => Buffer::from(COMPLETED),
                Method::PUT if query.is_empty() => {
                    self.uploads.lock().unwrap().puts.push(req.body().len());
                    Buffer::new()
                }
                Method::PUT => {
                    let number: usize = query
                        .split('&')
                        .find_map(|p| p.strip_prefix("partNumber="))
                        .unwrap()
                        .parse()
                        .unwrap();
                    {
                        let mut uploads = self.uploads.lock().unwrap();
                        uploads.parts.push((number, req.body().len()));
                        uploads.in_flight += 1;
                        uploads.max_in_flight = uploads.max_in_flight.max(uploads.in_flight);
                    }
                    // Hold both responses until the first two UploadPart calls overlap.
                    if number <= 2 {
                        self.gate.wait().await;
                    }
                    tokio::task::yield_now().await;
                    self.uploads.lock().unwrap().in_flight -= 1;
                    Buffer::new()
                }
                _ => panic!("unexpected request: {} {query}", req.method()),
            };
            let len = body.len();
            let content_len = if req.method() == Method::HEAD {
                self.object_len
            } else {
                len
            };
            let stream = futures::stream::iter([Ok(body)]);
            Ok(Response::builder()
                .header("ETag", "etag")
                .header("Content-Length", content_len)
                .body(HttpBody::new(stream, Some(len as u64)))
                .unwrap())
        }
    }

    fn config() -> HashMap<String, String> {
        HashMap::from([
            ("s3.endpoint_url".into(), "http://127.0.0.1".into()),
            ("s3.region_name".into(), "us-east-1".into()),
            ("s3.credentials.access".into(), "test".into()),
            ("s3.credentials.secret".into(), "test".into()),
            (OpendalConf::OPERATION_TIMEOUT.into(), "5s".into()),
            (OpendalConf::COMMIT_TIMEOUT.into(), "5s".into()),
        ])
    }

    fn filesystem(
        settings: &[(&str, usize)],
        participants: usize,
        object_len: usize,
    ) -> (OpendalFileSystem, Path, Arc<Mutex<Uploads>>) {
        let path = Path::new("s3://bucket/object.bin").unwrap();
        let mut conf = config();
        for &(key, value) in settings {
            conf.insert(key.into(), value.to_string());
        }
        let mut fs = OpendalFileSystem::new(&path, conf).unwrap();
        let uploads = Arc::new(Mutex::new(Uploads::default()));
        fs.operator = fs
            .operator
            .layer(HttpClientLayer::new(HttpClient::with(Store {
                uploads: uploads.clone(),
                gate: Barrier::new(participants),
                object_len,
            })));
        (fs, path, uploads)
    }

    async fn writer(
        settings: &[(&str, usize)],
        participants: usize,
    ) -> (OpendalWriter, Arc<Mutex<Uploads>>) {
        let (fs, path, uploads) = filesystem(settings, participants, 0);
        (fs.create(&path, true).await.unwrap(), uploads)
    }

    #[test]
    fn mount_checks_write_chunk_size_limit_before_create() {
        let key = OpendalConf::WRITE_CHUNK_SIZE;
        let limit = 128 * MIB;
        for uri in [
            "s3://bucket/object",
            "s3a://bucket/object",
            "file:///object",
        ] {
            let path = Path::new(uri).unwrap();
            let mut conf = config();
            conf.insert(key.into(), limit.to_string());
            OpendalFileSystem::new(&path, conf.clone()).unwrap();
            for size in [limit + 1, usize::MAX] {
                conf.insert(key.into(), size.to_string());
                let err = OpendalFileSystem::new(&path, conf.clone())
                    .err()
                    .unwrap_or_else(|| panic!("accepted {key}={size} for {uri}"))
                    .to_string();
                assert!(err.contains(key) && err.contains("128 MiB"), "{err}");
            }
        }
    }

    #[tokio::test]
    async fn append_splits_existing_data_larger_than_a_part() {
        let (fs, path, log) = filesystem(&[(OpendalConf::WRITE_CHUNK_SIZE, 5 * MIB)], 1, 6 * MIB);
        let mut w = fs.append(&path).await.unwrap();
        assert_eq!(w.chunk_size(), 5 * MIB);
        w.write(b"more").await.unwrap();
        w.complete().await.unwrap();
        assert_eq!(log.lock().unwrap().parts, [(1, 5 * MIB), (2, MIB + 4)]);
    }

    #[tokio::test]
    async fn append_rejects_eight_mib_even_with_larger_parts() {
        let (fs, path, _) = filesystem(&[(OpendalConf::WRITE_CHUNK_SIZE, 16 * MIB)], 1, 8 * MIB);
        assert!(matches!(
            fs.append(&path).await,
            Err(FsError::Unsupported(_))
        ));
    }

    #[test]
    fn rejects_undersized_s3_parts() {
        for scheme in ["s3", "s3a"] {
            let path = Path::new(format!("{scheme}://bucket/object")).unwrap();
            let key = OpendalConf::WRITE_CHUNK_SIZE;
            let mut conf = config();
            conf.insert(key.into(), (5 * MIB - 1).to_string());
            let err = OpendalFileSystem::new(&path, conf)
                .err()
                .unwrap()
                .to_string();
            assert!(err.contains(key) && err.contains("5 MiB"), "{err}");
        }
    }

    #[tokio::test]
    async fn default_writes_use_one_put_or_serial_eight_mib_parts() {
        let (mut small, log) = writer(&[], 1).await;
        small.write(b"small").await.unwrap();
        small.complete().await.unwrap();
        assert_eq!(log.lock().unwrap().puts, [5]);
        assert!(log.lock().unwrap().parts.is_empty());

        let (mut large, log) = writer(&[], 1).await;
        large.write(&vec![1; 16 * MIB + 17]).await.unwrap();
        large.complete().await.unwrap();
        let log = log.lock().unwrap();
        assert_eq!(log.parts, [(1, 8 * MIB), (2, 8 * MIB), (3, 17)]);
        assert_eq!(log.max_in_flight, 1);
    }

    async fn stream(w: &mut OpendalWriter, len: usize) {
        let piece = Bytes::from(vec![1; 128 * 1024]);
        for start in (0..len).step_by(piece.len()) {
            let chunk = piece.slice(..piece.len().min(len - start));
            w.async_write(DataSlice::bytes(chunk)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn streaming_preserves_backend_chunking_unless_tuned() {
        let (mut untuned, log) = writer(&[], 1).await;
        stream(&mut untuned, 8 * MIB).await;
        untuned.complete().await.unwrap();
        assert_eq!(log.lock().unwrap().parts, [(1, 5 * MIB), (2, 3 * MIB)]);

        for option in [
            (OpendalConf::WRITE_CHUNK_SIZE, 8 * MIB),
            (OpendalConf::WRITE_CONCURRENT, 1),
        ] {
            let (mut tuned, log) = writer(&[option], 1).await;
            stream(&mut tuned, 8 * MIB).await;
            tuned.complete().await.unwrap();
            assert_eq!(log.lock().unwrap().puts, [8 * MIB]);
        }
    }

    #[tokio::test]
    async fn configured_parts_overlap_for_buffered_and_streaming_writes() {
        let size = 6 * MIB;
        for streaming in [false, true] {
            let (mut w, log) = writer(
                &[
                    (OpendalConf::WRITE_CHUNK_SIZE, size),
                    (OpendalConf::WRITE_CONCURRENT, 4),
                ],
                2,
            )
            .await;
            assert_eq!(w.chunk_size(), size);
            let len = 2 * size + 17;
            if streaming {
                stream(&mut w, len).await;
            } else {
                w.write(&vec![1; len]).await.unwrap();
            }
            w.complete().await.unwrap();
            let mut log = log.lock().unwrap();
            log.parts.sort_unstable();
            assert_eq!(log.parts, [(1, size), (2, size), (3, 17)]);
            assert!(log.max_in_flight >= 2);
        }
    }
}
