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

use http::{
    header::IF_MATCH, header::IF_NONE_MATCH, HeaderValue, Method, Request, Response, StatusCode,
};
use opendal::layers::HttpClientLayer;
use opendal::raw::{Access, AccessorInfo, HttpBody, HttpClient, HttpFetch};
use opendal::{Buffer, Error, ErrorKind, Operator};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

// OpenDAL 0.55 polls PUT, multipart completion and single DELETE directly
// in close/delete. Only part uploads run in ConcurrentTasks; they never use
// a condition. Keep the observation local to the future, not on the operator.
tokio::task_local! {
    pub(super) static EXPECTED: Option<String>;
}

#[derive(Clone)]
pub(super) struct Replay {
    pub writes: Operator,
    pub deletes: Operator,
    pub state: Arc<State>,
}

pub(crate) struct State {
    disabled: AtomicBool,
}

impl State {
    pub(super) fn is_disabled(&self) -> bool {
        self.disabled.load(Ordering::Acquire)
    }

    pub(crate) fn new() -> Self {
        Self {
            disabled: AtomicBool::new(false),
        }
    }
}

pub(super) fn fallback_counter() -> &'static curvine_metrics::Counter {
    static COUNTER: OnceLock<curvine_metrics::Counter> = OnceLock::new();
    COUNTER.get_or_init(|| {
        curvine_metrics::Metrics::new_counter(
            "s3_conditional_fallback_total",
            "S3 conditional writes rejected as unsupported",
        )
        .expect("register S3 conditional fallback counter")
    })
}

// HttpClientLayer mutates shared accessor state, so install it only on a separately built operator.
pub(super) fn layer(
    isolated: Operator,
    mount: &Operator,
    allow_fallback: bool,
    state: Arc<State>,
) -> Operator {
    let client = ConditionalClient {
        base: mount.inner().info(),
        allow_fallback,
        state,
    };
    isolated.layer(HttpClientLayer::new(HttpClient::with(client)))
}

struct ConditionalClient {
    base: Arc<AccessorInfo>,
    allow_fallback: bool,
    state: Arc<State>,
}

impl ConditionalClient {
    fn unsupported_condition(body: &[u8]) -> bool {
        let Ok(xml) = std::str::from_utf8(body) else {
            return false;
        };
        let Ok(doc) = roxmltree::Document::parse(xml) else {
            return false;
        };
        let root = doc.root_element();
        let field = |name: &str| {
            root.children()
                .find(|n| n.has_tag_name(name))
                .and_then(|n| n.text())
                .unwrap_or_default()
        };
        match field("Code") {
            "NotImplemented" | "UnsupportedConditionalRequest" => true,
            "InvalidRequest" | "InvalidArgument" | "UnsupportedHeader" => {
                let message = field("Message").to_ascii_lowercase();
                let header = field("Header").to_ascii_lowercase();
                (message.contains("if-match")
                    || message.contains("if-none-match")
                    || matches!(header.as_str(), "if-match" | "if-none-match"))
                    && (field("Code") == "UnsupportedHeader"
                        || message.contains("not supported")
                        || message.contains("unsupported")
                        || message.contains("not implemented"))
            }
            _ => false,
        }
    }

    fn conditional(method: &Method, query: Option<&str>) -> bool {
        let upload = query.is_some_and(|q| q.split('&').any(|p| p.starts_with("uploadId=")));
        match *method {
            Method::PUT => !upload,
            Method::POST => upload,
            Method::DELETE => !upload,
            _ => false,
        }
    }
}

impl HttpFetch for ConditionalClient {
    async fn fetch(&self, mut req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        if !Self::conditional(req.method(), req.uri().query()) || self.state.is_disabled() {
            return self.base.http_client().fetch(req).await;
        }
        let expected = if self.allow_fallback {
            EXPECTED
                .try_with(Clone::clone)
                .map_err(|_| Error::new(ErrorKind::Unexpected, "missing S3 condition scope"))?
        } else {
            None
        };
        if let Some(etag) = expected.as_ref() {
            let header = HeaderValue::from_str(etag)
                .map_err(|_| Error::new(ErrorKind::Unexpected, "invalid S3 ETag"))?;
            req.headers_mut().insert(IF_MATCH, header);
        } else if req.method() != Method::DELETE {
            req.headers_mut()
                .insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
        let mut retried = req.clone();
        let mut response = self.base.http_client().fetch(req).await?;
        let status = response.status();
        if self.allow_fallback && status == StatusCode::BAD_REQUEST {
            let body = response.body_mut().to_buffer().await?;
            if !Self::unsupported_condition(&body.to_vec()) {
                // Preserve OpenDAL's error classification without retrying a
                // timeout, bad digest or expired credential unconditionally.
                let size = body.len() as u64;
                *response.body_mut() = HttpBody::new(futures::stream::iter([Ok(body)]), Some(size));
                return Ok(response);
            }
        }
        match status {
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED if self.allow_fallback => {
                if !self.state.disabled.swap(true, Ordering::AcqRel) {
                    log::warn!("S3 rejected conditional requests; disabling them for this mount");
                    fallback_counter().inc();
                }
                if retried.method() == Method::DELETE {
                    // Return to replay so the live-owner guard runs before retry.
                    return Err(Error::new(ErrorKind::Unsupported, status.to_string()));
                }
                retried.headers_mut().remove(IF_MATCH);
                retried.headers_mut().remove(IF_NONE_MATCH);
                self.base.http_client().fetch(retried).await
            }
            StatusCode::NOT_FOUND if self.allow_fallback => {
                Err(Error::new(ErrorKind::ConditionNotMatch, status.to_string()))
            }
            StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => {
                Err(Error::new(ErrorKind::ConditionNotMatch, status.to_string()))
            }
            StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED => Err(Error::new(
                ErrorKind::Unsupported,
                if expected.is_some() {
                    format!("S3 rejected If-Match ({status})")
                } else {
                    format!("S3 rejected If-None-Match: * ({status})")
                },
            )),
            _ => Ok(response),
        }
    }
}
