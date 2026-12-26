use crate::{filesystem::FileSystem, io::*};
use std::{io::SeekFrom, path::Path, sync::Arc};

#[tokio::test]
async fn independent_cursors_and_replacement_on_dedicated_workers() {
    let fs = FileSystem::new(Arc::new(
        ThreadPoolIoEngine::new(&Device::Memory(MemoryFs::default()), 2, 1).unwrap(),
    ));
    let name = Path::new("wal");
    let other = Path::new("replacement");
    let mut first = fs.open(name, OpenMode::CreateNew).await.unwrap();
    let mut reader = first.clone();
    first.write_all(b"old").await.unwrap();
    let mut second = fs.open(other, OpenMode::CreateNew).await.unwrap();
    second.write_all(b"new").await.unwrap();
    fs.rename(other, name).await.unwrap();
    let mut buf = [0; 3];
    reader.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"old");
    second.seek(SeekFrom::Start(0)).unwrap();
    second.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"new");
    assert_ne!(
        reader.identity().await.unwrap(),
        fs.open(name, OpenMode::Existing).await.unwrap().identity().await.unwrap()
    );
}

#[test]
fn pool_rejects_empty_configurations() {
    assert!(ThreadPoolIoEngine::new(&Device::Os, 1, 0).is_err());
    assert!(ThreadPoolIoEngine::new(&Device::Os, 0, 1).is_err());
}

/// Stall one request until its waiter is dropped.
#[derive(Debug, Default)]
struct PauseIo {
    fs: MemoryFs,
    armed: std::sync::atomic::AtomicBool,
    started: tokio::sync::Notify,
    write: bool,
}
impl crate::io::IoEngine for PauseIo {
    fn submit(&self, request: crate::io::Request) -> crate::io::IoFuture<'_> {
        Box::pin(async move {
            let selected = if self.write {
                matches!(request, Request::WriteAt(..))
            } else {
                matches!(request, Request::Sync(_))
            };
            if selected && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                self.started.notify_one();
                return std::future::pending().await;
            }
            self.fs.submit(request).await
        })
    }
}

#[tokio::test]
async fn cancelled_write_prevents_a_retry_overtaking_the_device() {
    let device = Arc::new(PauseIo { write: true, ..Default::default() });
    let fs = FileSystem::new(device.clone());
    let mut file = fs.open(Path::new("wal"), OpenMode::CreateNew).await.unwrap();
    device.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::select! {
        result = file.write_all(b"old") => panic!("write completed: {result:?}"),
        () = device.started.notified() => {}
    }
    assert!(file.write_all(b"retry").await.is_err());
    assert!(fs.rename(Path::new("wal"), Path::new("new")).await.is_err());
}

#[tokio::test]
async fn cancelled_commit_sync_can_resume_without_blocking_unrelated_reads() {
    use crate::{Storage, StorageOptions, Transaction, TransactionStatus};
    let device = Arc::new(PauseIo::default());
    let options = StorageOptions { cache_frames: 8 };
    let storage = Storage::open_with_io(device.clone(), "cancel", options, OpenMode::CreateNew)
        .await
        .unwrap();
    let root = storage.write(Transaction::create_tree).await.unwrap();
    let other = storage.write(Transaction::create_tree).await.unwrap();
    let mut tx = storage.begin().await.unwrap();
    tx.insert(root, b"committed", b"value").await.unwrap();
    device.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    {
        let mut commit = Box::pin(tx.commit());
        tokio::select! {
            result = &mut commit => panic!("completed before sync: {result:?}"),
            () = device.started.notified() => {}
        }
        let mut read = Box::pin(async { storage.tree(other).await?.get(b"absent").await });
        // Memory reads complete immediately unless a latch is still held.
        tokio::select! {
            biased;
            result = &mut read => assert!(result.unwrap().is_none()),
            () = std::future::ready(()) => panic!("read blocked by WAL sync"),
        }
    }
    assert_eq!(tx.status().unwrap(), TransactionStatus::CommitPending);
    tx.close().await.unwrap();
    drop((tx, storage));
    let reopened = Storage::open_with_io(
        device,
        "cancel",
        StorageOptions { cache_frames: 8 },
        OpenMode::Existing,
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.tree(root).await.unwrap().get(b"committed").await.unwrap().unwrap().value(),
        b"value"
    );
}

#[tokio::test]
async fn concurrent_trees_on_a_single_executor_thread() {
    use crate::{Storage, StorageOptions, Transaction};
    let io = Arc::new(ThreadPoolIoEngine::new(&Device::Memory(MemoryFs::default()), 2, 1).unwrap());
    let storage =
        Storage::open_with_io(io, "test", StorageOptions { cache_frames: 8 }, OpenMode::CreateNew)
            .await
            .unwrap();
    let local = tokio::task::LocalSet::new();
    let mut jobs = Vec::new();
    for id in 0..4u8 {
        let storage = storage.clone();
        jobs.push(local.spawn_local(async move {
            let root = storage.write(Transaction::create_tree).await?;
            for n in 0..12u8 {
                storage.write(async |tx| tx.insert(root, &[n], &[id; 1800]).await).await?;
                if n % 4 == 0 {
                    storage.checkpoint().await?;
                }
            }
            for n in 0..12u8 {
                assert_eq!(
                    storage.tree(root).await?.get(&[n]).await?.unwrap().value(),
                    &[id; 1800]
                );
            }
            crate::error::StorageResult::Ok(())
        }));
    }
    local.await;
    for job in jobs {
        job.await.unwrap().unwrap();
    }
}
