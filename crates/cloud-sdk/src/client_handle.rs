use std::sync::Mutex;

use crate::error::SdkError;

/// A transport owner for language bindings whose wrappers can outlive close.
/// Operations take a clone so closing the handle can release its transport
/// without interrupting work that already acquired it.
#[doc(hidden)]
pub struct ClientHandle<T>(Mutex<Option<T>>);

impl<T> ClientHandle<T> {
    pub fn new(client: T) -> Self {
        Self(Mutex::new(Some(client)))
    }

    pub fn close(&self) {
        let client = self.0.lock().unwrap_or_else(|e| e.into_inner()).take();
        drop(client);
    }
}

impl<T: Clone> ClientHandle<T> {
    pub fn get(&self) -> Result<T, SdkError> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .cloned()
            .ok_or_else(|| SdkError::ClientError("client is closed".into()))
    }
}

impl<T: Clone> Clone for ClientHandle<T> {
    /// Create an independently closeable owner of the same transport.
    fn clone(&self) -> Self {
        Self(Mutex::new(
            self.0.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn closing_an_owner_releases_its_transport_without_interrupting_a_clone() {
        let transport = Arc::new(());
        let weak = Arc::downgrade(&transport);
        let client = ClientHandle::new(transport);
        let proxy = client.clone();
        let request = proxy.get().unwrap();

        client.close();
        proxy.close();
        assert!(client.get().is_err());
        assert!(proxy.get().is_err());
        assert!(weak.upgrade().is_some());

        drop(request);
        assert!(weak.upgrade().is_none());
    }
}
