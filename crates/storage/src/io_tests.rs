use crate::{filesystem::FileSystem, io::*};
use std::{io::SeekFrom, path::Path, sync::Arc};

#[tokio::test]
async fn independent_cursors_and_replacement_on_dedicated_workers() {
    let fs = FileSystem(Arc::new(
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
