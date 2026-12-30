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

use http::{header::IF_NONE_MATCH, HeaderValue, Method, Request, Response, StatusCode};
use opendal::layers::HttpClientLayer;
use opendal::raw::{Access, AccessorInfo, HttpBody, HttpClient, HttpFetch};
use opendal::{Buffer, Error, ErrorKind, Operator};
use std::sync::Arc;

// HttpClientLayer mutates shared accessor state, so install it only on a separately built operator.
pub(super) fn layer(isolated: Operator, mount: &Operator) -> Operator {
    let client = CreateOnlyClient(mount.inner().info());
    isolated.layer(HttpClientLayer::new(HttpClient::with(client)))
}

struct CreateOnlyClient(Arc<AccessorInfo>);

impl HttpFetch for CreateOnlyClient {
    async fn fetch(&self, mut req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        // OpenDAL 0.55 signs the PutObject condition but omits it from CompleteMultipartUpload.
        if req.method() == Method::POST
            && req
                .uri()
                .query()
                .is_some_and(|q| q.split('&').any(|p| p.starts_with("uploadId=")))
        {
            req.headers_mut()
                .insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
        let conditional = req.headers().contains_key(IF_NONE_MATCH);
        let response = self.0.http_client().fetch(req).await?;
        if conditional {
            let status = response.status();
            match status {
                // OpenDAL would otherwise retry 409, even if the competing object disappears.
                StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => {
                    return Err(Error::new(ErrorKind::ConditionNotMatch, status.to_string()));
                }
                StatusCode::BAD_REQUEST | StatusCode::NOT_IMPLEMENTED => {
                    return Err(Error::new(
                        ErrorKind::Unsupported,
                        format!("S3 rejected If-None-Match: * ({status})"),
                    ));
                }
                _ => (),
            }
        }
        Ok(response)
    }
}
