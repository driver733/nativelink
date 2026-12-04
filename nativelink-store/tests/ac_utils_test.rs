// Copyright 2024 The NativeLink Authors. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::env;
use std::ffi::OsString;
use std::sync::Arc;

use async_trait::async_trait;
use nativelink_config::stores::MemorySpec;
use nativelink_error::{Code, Error, ResultExt, make_err};
use nativelink_macro::nativelink_test;
use nativelink_metric::MetricsComponent;
use nativelink_proto::build::bazel::remote::execution::v2::{Directory, FileNode};
use nativelink_store::ac_utils::serialize_and_upload_message;
use nativelink_store::memory_store::MemoryStore;
use nativelink_util::buf_channel::{DropCloserReadHalf, DropCloserWriteHalf};
use nativelink_util::common::{DigestInfo, fs};
use nativelink_util::digest_hasher::DigestHasherFunc;
use nativelink_util::health_utils::{HealthStatusIndicator, default_health_status_indicator};
use nativelink_util::store_trait::{
    RemoveCallback, Store, StoreDriver, StoreKey, StoreLike, UploadSizeInfo,
};
use pretty_assertions::assert_eq;
use rand::Rng;
use tokio::io::AsyncWriteExt;

/// Get temporary path from either `TEST_TMPDIR` or best effort temp directory if
/// not set.
async fn make_temp_path(data: &str) -> OsString {
    let dir = format!(
        "{}/{}",
        env::var("TEST_TMPDIR").unwrap_or_else(|_| env::temp_dir().to_str().unwrap().to_string()),
        rand::rng().random::<u64>(),
    );
    fs::create_dir_all(&dir).await.unwrap();
    OsString::from(format!("{dir}/{data}"))
}

const HASH1: &str = "0123456789abcdef000000000000000000000000000000000123456789abcdef";
const HASH1_SIZE: i64 = 147;

// Regression test for bug created when implementing FileSlot
// where the timeout() success condition was breaking out of the outer
// loop resulting in the file always being created with <= 4096 bytes.
#[nativelink_test]
async fn upload_file_to_store_with_large_file() -> Result<(), Error> {
    let filepath = make_temp_path("test.txt").await;
    let expected_data = vec![0x88; 1024 * 1024]; // 1MB.
    let store = MemoryStore::new(&MemorySpec::default());
    let digest = DigestInfo::try_new(HASH1, HASH1_SIZE)?; // Dummy hash data.
    {
        // Write 1MB of 0x88s to the file.
        let mut file = tokio::fs::File::create(&filepath)
            .await
            .err_tip(|| "Could not open file")?;
        file.write_all(&expected_data)
            .await
            .err_tip(|| "Could not write to file")?;
        file.flush().await.err_tip(|| "Could not flush file")?;
        file.sync_all().await.err_tip(|| "Could not sync file")?;
    }
    {
        // Upload our file.
        let file = fs::open_file(&filepath, 0, u64::MAX)
            .await
            .unwrap()
            .into_inner();
        store
            .update_with_whole_file(
                digest,
                filepath,
                file,
                UploadSizeInfo::ExactSize(expected_data.len() as u64),
            )
            .await?;
    }
    {
        // Check to make sure the file was saved correctly to the store.
        let store_data = store.get_part_unchunked(digest, 0, None).await?;
        assert_eq!(store_data.len(), expected_data.len());
        assert_eq!(store_data, expected_data);
    }
    Ok(())
}

/// A store over memory that counts its writes and can fail them as a bucket does
/// under load (`429`): `fail_after_storing` after the blob has landed, as when
/// another uploader's write of the same object won, `fail` with nothing stored.
#[derive(Debug, MetricsComponent)]
struct RacingStore {
    inner: Arc<MemoryStore>,
    writes: AtomicUsize,
    fail_after_storing: AtomicBool,
    fail: AtomicBool,
}

impl RacingStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::new(&MemorySpec::default()),
            writes: AtomicUsize::new(0),
            fail_after_storing: AtomicBool::new(false),
            fail: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl StoreDriver for RacingStore {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn has_with_results(
        self: Pin<&Self>,
        keys: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        Pin::new(self.inner.as_ref())
            .has_with_results(keys, results)
            .await
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        reader: DropCloserReadHalf,
        size_info: UploadSizeInfo,
    ) -> Result<u64, Error> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(make_err!(Code::ResourceExhausted, "429 too many writes"));
        }
        let stored = Pin::new(self.inner.as_ref())
            .update(key, reader, size_info)
            .await?;
        if self.fail_after_storing.load(Ordering::SeqCst) {
            return Err(make_err!(Code::ResourceExhausted, "429 too many writes"));
        }
        Ok(stored)
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        Pin::new(self.inner.as_ref())
            .get_part(key, writer, offset, length)
            .await
    }

    fn inner_store(&self, _key: Option<StoreKey>) -> &'_ dyn StoreDriver {
        self
    }

    fn as_any(&self) -> &(dyn core::any::Any + Sync + Send + 'static) {
        self
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
        self
    }

    fn register_remove_callback(self: Arc<Self>, _callback: RemoveCallback) -> Result<(), Error> {
        Ok(())
    }
}

default_health_status_indicator!(RacingStore);

/// What a worker uploads for an output directory: a message, stored under its own digest.
fn output_directory() -> Directory {
    Directory {
        files: vec![FileNode {
            name: "libfoo.a".into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[nativelink_test]
async fn a_message_the_store_holds_is_not_written_again() -> Result<(), Error> {
    let racing = RacingStore::new();
    let store = Store::new(racing.clone());
    let message = output_directory();
    let first = serialize_and_upload_message(
        &message,
        store.as_pin(),
        &mut DigestHasherFunc::Sha256.hasher(),
    )
    .await?;
    let second = serialize_and_upload_message(
        &message,
        store.as_pin(),
        &mut DigestHasherFunc::Sha256.hasher(),
    )
    .await?;
    assert_eq!(first, second);
    assert_eq!(
        racing.writes.load(Ordering::SeqCst),
        1,
        "the second upload of a blob the store holds wrote again"
    );
    Ok(())
}

// Many actions of one worker, and the workers beside it, finish with the same output directory at
// once; a bucket that takes one write a second per object answers all but one with 429.
#[nativelink_test]
async fn a_failed_write_of_a_message_another_writer_stored_is_not_an_error() -> Result<(), Error> {
    let racing = RacingStore::new();
    racing.fail_after_storing.store(true, Ordering::SeqCst);
    let store = Store::new(racing.clone());
    let digest = serialize_and_upload_message(
        &output_directory(),
        store.as_pin(),
        &mut DigestHasherFunc::Sha256.hasher(),
    )
    .await?;
    assert_eq!(racing.writes.load(Ordering::SeqCst), 1);
    assert!(
        store.has(digest).await?.is_some(),
        "the blob that the write lost to is in the store"
    );
    Ok(())
}

#[nativelink_test]
async fn a_failed_write_of_a_message_nobody_stored_is_an_error() -> Result<(), Error> {
    let racing = RacingStore::new();
    racing.fail.store(true, Ordering::SeqCst);
    let store = Store::new(racing.clone());
    let err = serialize_and_upload_message(
        &output_directory(),
        store.as_pin(),
        &mut DigestHasherFunc::Sha256.hasher(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, Code::ResourceExhausted);
    Ok(())
}
