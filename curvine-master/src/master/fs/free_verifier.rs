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

use curvine_config::ClusterConf;
use curvine_data_transfer::common::UfsFactory;
use curvine_error::{FsError, FsResult};
use curvine_fs_api::{FileSystem, Path};
use curvine_runtime::runtime::{RpcRuntime, Runtime};
use curvine_unified_fs::MountValue;
use std::future::Future;
use std::sync::Arc;

pub(crate) struct FreeVerifier {
    rt: Arc<Runtime>,
    ufs_factory: UfsFactory,
}

impl FreeVerifier {
    fn block_on<F: Future>(rt: &Arc<Runtime>, future: F) -> F::Output {
        tokio::task::block_in_place(|| rt.block_on(future))
    }

    pub fn new(conf: &ClusterConf) -> FsResult<Self> {
        let rt = Arc::new(conf.client_rpc_conf().create_runtime());
        Ok(Self {
            ufs_factory: UfsFactory::with_rt(&conf.client, rt.clone()),
            rt,
        })
    }

    pub fn get_mnt(&self, info: &curvine_model::MountInfo) -> FsResult<Arc<MountValue>> {
        self.ufs_factory.get_mnt(info)
    }

    pub fn matches_ack(
        &self,
        path: &Path,
        mnt: &MountValue,
        ack: &crate::master::meta::inode::UfsAck,
    ) -> FsResult<bool> {
        let ufs_path = mnt.info.get_ufs_path(path)?;
        let status = match Self::block_on(&self.rt, mnt.ufs()?.get_status(&ufs_path)) {
            Err(FsError::FileNotFound(_)) => return Ok(false),
            other => other?,
        };
        Ok(status.len == ack.len
            && status.mtime == ack.ufs_mtime
            && ack
                .etag
                .as_ref()
                .is_some_and(|etag| status.etag.as_ref() == Some(etag)))
    }
}
