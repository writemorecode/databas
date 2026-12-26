//! Fail closed if a future disappears before its outcome is known.
pub async fn on_cancel<T>(future: impl Future<Output = T>, callback: impl FnOnce()) -> T {
    struct Armed<F: FnOnce()>(Option<F>);
    impl<F: FnOnce()> Drop for Armed<F> {
        fn drop(&mut self) {
            if let Some(callback) = self.0.take() {
                callback();
            }
        }
    }
    let mut armed = Armed(Some(callback));
    let result = future.await;
    armed.0 = None;
    result
}
