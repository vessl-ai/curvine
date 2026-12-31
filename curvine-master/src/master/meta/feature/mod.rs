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

use curvine_codec::{CodecResult, Encode, Writer};
use std::collections::HashMap;

mod write_feature;
pub use self::write_feature::*;

mod acl_feature;
pub use self::acl_feature::*;

mod file_feature;
pub use self::file_feature::*;

mod dir_feature;
pub use self::dir_feature::DirFeature;

// Generation and replay markers make multi-key xattrs common. HashMap
// iteration order changes on decode, but replicas compare raw inode bytes.
// Keep the existing map layout and emit the pairs in a stable order.
fn encode_xattrs(attrs: &HashMap<String, Vec<u8>>, writer: &mut Writer) -> CodecResult<()> {
    if attrs.len() < 2 {
        return attrs.encode(writer);
    }
    let mut pairs: Vec<_> = attrs.iter().collect();
    pairs.sort_unstable_by_key(|(key, _)| *key);
    writer.put_len(pairs.len())?;
    for (key, value) in pairs {
        key.encode(writer)?;
        value.encode(writer)?;
    }
    Ok(())
}
