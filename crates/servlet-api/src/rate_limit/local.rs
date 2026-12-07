use std::{
    collections::{HashMap, VecDeque},
    error::Error,
    fmt,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const MAX_TENANT_KEY_BYTES: usize = 128;

/// A canonical tenant identifier supplied by application authorization.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TenantKey(Arc<str>);

impl TenantKey {
    /// Creates a key from a verified tenant identifier of 1 to 128 UTF-8 bytes.
    ///
    /// The application must authenticate the request and authorize access to this
    /// tenant before constructing the key. Supply the same key for all users
    /// who share a tenant's budget.
    pub fn new(key: impl AsRef<str>) -> Result<Self, InvalidTenantKey> {
        let key = key.as_ref();
        if key.is_empty() || key.len() > MAX_TENANT_KEY_BYTES {
            return Err(InvalidTenantKey);
        }
        Ok(Self(Arc::from(key)))
    }

    /// Returns the canonical identifier.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The tenant identifier was empty or exceeded 128 UTF-8 bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidTenantKey;

impl fmt::Display for InvalidTenantKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("tenant identifiers must be 1 to 128 UTF-8 bytes")
    }
}

impl Error for InvalidTenantKey {}

/// Limits for a process-local, fixed-window request budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateLimitConfig {
    /// Maximum requests admitted per tenant during a window.
    pub requests: u32,
    /// Time from the tenant's first admitted request until the window resets.
    pub window: Duration,
    /// Maximum tenant windows tracked simultaneously.
    pub max_tenants: usize,
}

/// A required rate limit setting was zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RateLimitConfigError {
    /// The request budget was zero.
    ZeroRequests,
    /// The window duration was zero.
    ZeroWindow,
    /// The tracked tenant limit was zero.
    ZeroMaxTenants,
}

impl fmt::Display for RateLimitConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::ZeroRequests => "the request budget must be positive",
            Self::ZeroWindow => "the rate limit window must be positive",
            Self::ZeroMaxTenants => "the maximum tracked tenants must be positive",
        })
    }
}

impl Error for RateLimitConfigError {}

/// A request was rejected by the local limiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RateLimitRejection {
    /// The tenant exhausted its current request budget.
    TenantLimit {
        /// Time until the tenant's budget resets.
        retry_after: Duration,
    },
    /// All tracked windows are active and the tenant has no window yet.
    Capacity {
        /// Time until the earliest tracked window expires.
        retry_after: Duration,
    },
}

impl fmt::Display for RateLimitRejection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TenantLimit { .. } => "the tenant exhausted its request budget",
            Self::Capacity { .. } => "the local limiter has no free tenant slots",
        })
    }
}

impl Error for RateLimitRejection {}

/// A bounded process-local rate limiter with a fixed window for each tenant.
///
/// Clones share counters. Each new instance starts with independent state.
/// Requests reclaim expired windows, and active windows stay tracked until
/// they expire even when the limiter reaches capacity.
#[derive(Clone)]
pub struct LocalRateLimiter {
    config: RateLimitConfig,
    state: Arc<Mutex<LimiterState>>,
}

impl LocalRateLimiter {
    /// Starts with no tracked tenants. All configuration fields must be positive.
    pub fn new(config: RateLimitConfig) -> Result<Self, RateLimitConfigError> {
        if config.requests == 0 {
            return Err(RateLimitConfigError::ZeroRequests);
        }
        if config.window.is_zero() {
            return Err(RateLimitConfigError::ZeroWindow);
        }
        if config.max_tenants == 0 {
            return Err(RateLimitConfigError::ZeroMaxTenants);
        }
        Ok(Self {
            config,
            state: Arc::new(Mutex::new(LimiterState::default())),
        })
    }

    /// Spends one unit of the verified tenant's local request budget.
    pub fn check(&self, tenant: &TenantKey) -> Result<(), RateLimitRejection> {
        let mut state = self.state.lock().expect("tenant limiter state poisoned");
        state.check(self.config, tenant, Instant::now())
    }
}

impl fmt::Debug for LocalRateLimiter {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalRateLimiter")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct LimiterState {
    windows: HashMap<TenantKey, TenantWindow>,
    starts: VecDeque<(Instant, TenantKey)>,
}

struct TenantWindow {
    started_at: Instant,
    used: u32,
}

impl LimiterState {
    fn check(
        &mut self,
        config: RateLimitConfig,
        tenant: &TenantKey,
        now: Instant,
    ) -> Result<(), RateLimitRejection> {
        while let Some((started_at, tenant)) = self.starts.front() {
            if now.saturating_duration_since(*started_at) < config.window {
                break;
            }
            self.windows.remove(tenant);
            self.starts.pop_front();
        }

        if let Some(window) = self.windows.get_mut(tenant) {
            if window.used == config.requests {
                return Err(RateLimitRejection::TenantLimit {
                    retry_after: config.window - now.saturating_duration_since(window.started_at),
                });
            }
            window.used += 1;
            return Ok(());
        }

        if self.windows.len() == config.max_tenants {
            let (earliest, _) = self
                .starts
                .front()
                .expect("active tenant windows have starts");
            return Err(RateLimitRejection::Capacity {
                retry_after: config.window - now.saturating_duration_since(*earliest),
            });
        }

        self.windows.insert(
            tenant.clone(),
            TenantWindow {
                started_at: now,
                used: 1,
            },
        );
        self.starts.push_back((now, tenant.clone()));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Barrier, thread};

    use super::*;

    const CONFIG: RateLimitConfig = RateLimitConfig {
        requests: 2,
        window: Duration::from_secs(10),
        max_tenants: 2,
    };

    #[test]
    fn keys_and_configuration_are_bounded() {
        assert!(TenantKey::new("é".repeat(64)).is_ok());
        assert_eq!(TenantKey::new("é".repeat(65)), Err(InvalidTenantKey));
        assert_eq!(TenantKey::new(""), Err(InvalidTenantKey));
        assert_eq!(
            LocalRateLimiter::new(RateLimitConfig {
                requests: 0,
                ..CONFIG
            })
            .unwrap_err(),
            RateLimitConfigError::ZeroRequests
        );
        assert_eq!(
            LocalRateLimiter::new(RateLimitConfig {
                window: Duration::ZERO,
                ..CONFIG
            })
            .unwrap_err(),
            RateLimitConfigError::ZeroWindow
        );
        assert_eq!(
            LocalRateLimiter::new(RateLimitConfig {
                max_tenants: 0,
                ..CONFIG
            })
            .unwrap_err(),
            RateLimitConfigError::ZeroMaxTenants
        );
    }

    #[test]
    fn tenant_budgets_reset_at_independent_window_boundaries() {
        let mut state = LimiterState::default();
        let first = TenantKey::new("first").unwrap();
        let second = TenantKey::new("second").unwrap();
        let start = Instant::now();
        let later = start + Duration::from_secs(1);

        assert_eq!(state.check(CONFIG, &first, start), Ok(()));
        assert_eq!(state.check(CONFIG, &first, start), Ok(()));
        assert_eq!(
            state.check(CONFIG, &first, later),
            Err(RateLimitRejection::TenantLimit {
                retry_after: Duration::from_secs(9)
            })
        );
        assert_eq!(state.check(CONFIG, &second, later), Ok(()));
        assert_eq!(state.check(CONFIG, &second, later), Ok(()));

        let boundary = start + CONFIG.window;
        assert_eq!(state.check(CONFIG, &first, boundary), Ok(()));
        assert_eq!(
            state.check(CONFIG, &second, boundary),
            Err(RateLimitRejection::TenantLimit {
                retry_after: Duration::from_secs(1)
            })
        );
    }

    #[test]
    fn capacity_preserves_active_budgets_and_reclaims_expired_slots() {
        let config = RateLimitConfig {
            max_tenants: 1,
            ..CONFIG
        };
        let mut state = LimiterState::default();
        let first = TenantKey::new("first").unwrap();
        let second = TenantKey::new("second").unwrap();
        let start = Instant::now();
        let before_expiry = start + Duration::from_secs(9);
        let retry_after = Duration::from_secs(1);

        assert_eq!(state.check(config, &first, start), Ok(()));
        assert_eq!(
            state.check(config, &second, before_expiry),
            Err(RateLimitRejection::Capacity { retry_after })
        );
        assert_eq!(state.check(config, &first, before_expiry), Ok(()));
        assert_eq!(
            state.check(config, &first, before_expiry),
            Err(RateLimitRejection::TenantLimit { retry_after })
        );
        assert_eq!(state.windows.len(), 1);
        assert_eq!(state.starts.len(), 1);
        assert_eq!(state.check(config, &second, start + config.window), Ok(()));
        assert!(!state.windows.contains_key(&first));
        assert_eq!(state.windows.len(), 1);
        assert_eq!(state.starts.len(), 1);
    }

    #[test]
    fn concurrent_clones_share_one_budget() {
        let config = RateLimitConfig {
            window: Duration::MAX,
            ..CONFIG
        };
        let limiter = LocalRateLimiter::new(config).unwrap();
        let key = TenantKey::new("workspace").unwrap();
        let callers = 8;
        let barrier = Barrier::new(callers);
        let admitted = thread::scope(|scope| {
            let calls: Vec<_> = (0..callers)
                .map(|_| {
                    let limiter = limiter.clone();
                    let key = &key;
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        limiter.check(key)
                    })
                })
                .collect();
            calls
                .into_iter()
                .map(|call| call.join().unwrap())
                .filter(Result::is_ok)
                .count()
        });

        assert_eq!(admitted, config.requests as usize);
        assert!(matches!(
            limiter.check(&key),
            Err(RateLimitRejection::TenantLimit { .. })
        ));
    }
}
