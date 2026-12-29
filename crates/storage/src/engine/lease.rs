//! Serial ownership of a state machine, including pending durable outcomes.
//! A contender parks its task, not the executor. Unlike a bare Tokio mutex
//! the lease fails closed if its owner unwinds in the middle of a transition.
use crate::error::{InternalError, StorageError, StorageResult};
use std::ops::{Deref, DerefMut};
use tokio::sync::{Mutex, MutexGuard};

pub struct Owner<T> {
    state: Mutex<State<T>>,
    name: &'static str,
}

struct State<T> {
    value: T,
    poisoned: bool,
}

pub struct Lease<'a, T>(MutexGuard<'a, State<T>>);

impl<T> Owner<T> {
    pub fn new(value: T, name: &'static str) -> Self {
        Self { state: Mutex::new(State { value, poisoned: false }), name }
    }
    pub async fn acquire(&self) -> StorageResult<Lease<'_, T>> {
        let guard = self.state.lock().await;
        if guard.poisoned {
            return Err(StorageError::Internal(InternalError::SynchronizationPoisoned {
                lock: self.name,
            }));
        }

        Ok(Lease(guard))
    }
}
impl<T> Deref for Lease<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0.value
    }
}
impl<T> DerefMut for Lease<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0.value
    }
}
impl<T> Drop for Lease<'_, T> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.poisoned = true;
        }
    }
}
