//! Whether the server is working or hibernating.

use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Active,
    /// Live data is dropped and background work stops, but the server keeps
    /// listening, so it can wake at once.
    Hibernating,
}

/// The current mode, shared by everything that reacts to it.
#[derive(Clone)]
pub struct Power(watch::Sender<Mode>);

impl Default for Power {
    fn default() -> Self {
        Self(watch::Sender::new(Mode::Active))
    }
}

impl Power {
    pub fn mode(&self) -> Mode {
        *self.0.borrow()
    }

    /// Returns whether this changed anything.
    pub fn set(&self, mode: Mode) -> bool {
        self.0
            .send_if_modified(|current| std::mem::replace(current, mode) != mode)
    }

    /// Resolves once the server is in `mode`, at once if it already is.
    pub async fn until(&self, mode: Mode) {
        let mut changes = self.0.subscribe();
        // Cannot fail: `self` keeps the channel open.
        let _ = changes.wait_for(|current| *current == mode).await;
    }
}
