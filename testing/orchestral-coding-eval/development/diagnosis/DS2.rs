#[tokio::test]
async fn independent_chunk_boundaries() {
    use orchestral_core::io::BlobIoError;
    let dir = std::env::temp_dir().join(format!("check-{}", uuid::Uuid::new_v4()));
    let store = FileBlobStore::open_with_limit(&dir, 7).unwrap();
    for (chunks, valid) in [
        (vec![3, 2, 3], false),
        (vec![1, 0, 6, 1], false),
        (vec![8], false),
        (vec![0, 0], false),
        (vec![0, 3, 4], true),
        (vec![7], true),
        (vec![3, 2], true),
    ] {
        let size: usize = chunks.iter().sum();
        let stream =
            futures_util::stream::iter(chunks.into_iter().map(|n| Ok(Bytes::from(vec![1; n]))));
        let write = store.write(BlobWriteRequest::new(Box::pin(stream))).await;
        if valid {
            let meta = write.unwrap();
            assert_eq!(meta.byte_size, size as u64);
            assert!(store.read(&meta.id).await.is_ok());
        } else {
            assert!(matches!(write, Err(BlobIoError::Invalid(_))));
            assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}
