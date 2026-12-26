use crate::io::*;

#[tokio::test]
async fn positional_requests_survive_replacement() {
    let engine = ThreadPoolIoEngine::new(&Device::Memory(MemoryFs::default()), 2, 1).unwrap();
    let open = async |name: &str| {
        let Completion::File(file) =
            engine.submit(Request::Open(name.into(), OpenMode::CreateNew)).await.unwrap()
        else {
            panic!("expected file")
        };
        file
    };
    let first = open("wal").await;
    let second = open("replacement").await;
    engine.submit(Request::WriteAt(first.clone(), 0, b"old".to_vec())).await.unwrap();
    engine.submit(Request::WriteAt(second.clone(), 0, b"new".to_vec())).await.unwrap();
    engine.submit(Request::Rename("replacement".into(), "wal".into())).await.unwrap();
    for (file, expected) in [(first, b"old"), (second, b"new")] {
        let Completion::Bytes(bytes) = engine.submit(Request::ReadAt(file, 0, 3)).await.unwrap()
        else {
            panic!("expected bytes")
        };
        assert_eq!(bytes, expected);
    }
    engine.shutdown().unwrap();
}

#[test]
fn pool_rejects_empty_configurations() {
    assert!(ThreadPoolIoEngine::new(&Device::Os, 1, 0).is_err());
    assert!(ThreadPoolIoEngine::new(&Device::Os, 0, 1).is_err());
}
