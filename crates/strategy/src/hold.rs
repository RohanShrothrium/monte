//! Independent, caller-owned restrictions on new orders.
use crate::{
    StrategyEngineCycle, StrategyMode, StrategyRunner, StrategyRunnerError, StrategyRuntime,
};
use monte_core::Timestamp;
use monte_execution::ExecutionVenue;
use monte_post_trade::PostTradeSink;
use std::sync::atomic::{AtomicU64, Ordering};

/// A key for one restriction on one runtime. Copies share the same restriction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TradingHold {
    index: usize,
    id: u64,
}

/// A foreign key never changes the runtime. A cycle error leaves the requested
/// hold transition in effect, just like a manual control change.
#[derive(Debug)]
pub enum TradingHoldError<E> {
    WrongRuntime,
    Cycle(StrategyRunnerError<E>),
}

struct Entry {
    id: u64,
    name: String,
    active: bool,
}

#[derive(Default)]
pub(crate) struct TradingHolds {
    entries: Vec<Entry>,
    active: usize,
}

impl StrategyRuntime {
    /// Register once per owner at initialization. Names are diagnostic only:
    /// registering the same name twice creates two independent restrictions.
    #[must_use]
    pub fn register_hold(&mut self, name: impl Into<String>) -> TradingHold {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let index = self.trading_holds.entries.len();
        self.trading_holds.entries.push(Entry {
            id,
            name: name.into(),
            active: false,
        });
        TradingHold { index, id }
    }

    pub fn active_holds(&self) -> impl Iterator<Item = &str> {
        self.trading_holds
            .entries
            .iter()
            .filter(|entry| entry.active)
            .map(|entry| entry.name.as_str())
    }

    pub fn is_held(&self) -> bool {
        self.trading_holds.active != 0
    }

    /// Execution permissions. Native risk checks continue to update `state.mode`.
    pub fn effective_mode(&self) -> StrategyMode {
        if self.is_held() {
            StrategyMode::Stopped
        } else {
            self.state.mode
        }
    }

    // Return true only on transitions across the zero-active boundary.
    fn set_hold(&mut self, key: TradingHold, active: bool) -> Option<bool> {
        let was_held = self.is_held();
        let entry = self.trading_holds.entries.get_mut(key.index)?;
        if entry.id != key.id {
            return None;
        }
        if entry.active == active {
            return Some(false);
        }
        entry.active = active;
        if active {
            self.trading_holds.active += 1;
        } else {
            self.trading_holds.active -= 1;
        }
        Some(was_held != self.is_held())
    }
}

impl<V: ExecutionVenue, S: PostTradeSink> StrategyRunner<V, S> {
    /// Immediately run a cancellation cycle on the first hold, even without a tick.
    /// A failed send leaves the hold active. Later cycles retry eligible cancels.
    /// Repeated calls are idempotent.
    pub fn hold(
        &mut self,
        key: TradingHold,
        timestamp: Timestamp,
    ) -> Result<Option<StrategyEngineCycle>, TradingHoldError<S::Error>> {
        self.set_trading_hold(key, true, timestamp)
    }

    /// Release only this key. The last release forces a fresh evaluation, subject
    /// to native risk and feed checks.
    pub fn lift(
        &mut self,
        key: TradingHold,
        timestamp: Timestamp,
    ) -> Result<Option<StrategyEngineCycle>, TradingHoldError<S::Error>> {
        self.set_trading_hold(key, false, timestamp)
    }

    fn set_trading_hold(
        &mut self,
        key: TradingHold,
        active: bool,
        timestamp: Timestamp,
    ) -> Result<Option<StrategyEngineCycle>, TradingHoldError<S::Error>> {
        match self.engine.strategy.set_hold(key, active) {
            None => Err(TradingHoldError::WrongRuntime),
            Some(false) => Ok(None),
            Some(true) => self
                .on_manual_control(timestamp)
                .map(Some)
                .map_err(TradingHoldError::Cycle),
        }
    }
}
