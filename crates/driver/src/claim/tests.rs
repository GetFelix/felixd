use std::collections::BTreeMap;
use std::sync::Mutex;

use super::*;

/// Caches in memory. Versions grow across every write, as log offsets do.
/// While `failing` is set, every call errors, as when Felix cannot be
/// reached.
#[derive(Default)]
struct Fake {
    caches: Mutex<BTreeMap<(String, String), (Bytes, u64)>>,
    next: Mutex<u64>,
    failing: Mutex<bool>,
}

impl Fake {
    fn up(&self) -> Result<()> {
        anyhow::ensure!(!*self.failing.lock().unwrap(), "Felix is unreachable");
        Ok(())
    }

    fn write(
        &self,
        cache: &str,
        key: &str,
        value: Option<Bytes>,
        condition: CacheCondition,
    ) -> CacheConditionResult {
        let mut caches = self.caches.lock().unwrap();
        let id = (cache.to_owned(), key.to_owned());
        let current = caches.get(&id).map(|(_, v)| *v);
        let holds = match condition {
            CacheCondition::Absent => current.is_none(),
            CacheCondition::Version(v) => current == Some(v),
        };
        if !holds {
            return CacheConditionResult {
                applied: false,
                version: current,
            };
        }
        let mut next = self.next.lock().unwrap();
        *next += 1;
        match value {
            Some(value) => {
                caches.insert(id, (value, *next));
                CacheConditionResult {
                    applied: true,
                    version: Some(*next),
                }
            }
            None => {
                caches.remove(&id);
                CacheConditionResult {
                    applied: true,
                    version: None,
                }
            }
        }
    }

    /// Drops a cache whole, as when it is deleted and created again.
    fn lose(&self, cache: &str) {
        self.caches.lock().unwrap().retain(|(c, _), _| c != cache);
    }

    fn epoch(&self, key: &str) -> Option<u64> {
        self.caches
            .lock()
            .unwrap()
            .get(&(crate::DRIVER_EPOCHS.to_owned(), key.to_owned()))
            .map(|(v, _)| rules::decode_epoch(v).unwrap())
    }
}

impl Store for &Fake {
    async fn get(&self, cache: &str, key: &str) -> Result<Option<VersionedValue>> {
        self.up()?;
        Ok(self
            .caches
            .lock()
            .unwrap()
            .get(&(cache.to_owned(), key.to_owned()))
            .map(|(value, version)| VersionedValue {
                value: value.clone(),
                version: *version,
            }))
    }

    async fn put_if(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        _ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<CacheConditionResult> {
        self.up()?;
        Ok(self.write(cache, key, Some(value), condition))
    }

    async fn put_if_lease(
        &self,
        cache: &str,
        key: &str,
        value: Bytes,
        ttl_ms: Option<u64>,
        condition: CacheCondition,
    ) -> Result<(CacheConditionResult, Option<LeaseToken>)> {
        Ok((
            self.put_if(cache, key, value, ttl_ms, condition).await?,
            None,
        ))
    }

    async fn delete_if(
        &self,
        cache: &str,
        key: &str,
        version: u64,
    ) -> Result<CacheConditionResult> {
        self.up()?;
        Ok(self.write(cache, key, None, CacheCondition::Version(version)))
    }
}

const VM: &str = "vm-qemu.vm.vm-7f3c";

fn claimer<'a>(fake: &'a Fake, owner: &str) -> Claimer<&'a Fake> {
    Claimer {
        store: fake,
        owner: owner.to_owned(),
        prefix: "vm-qemu.".to_owned(),
        leases: crate::DRIVER_LEASES.to_owned(),
        epochs: crate::DRIVER_EPOCHS.to_owned(),
        timing: LeaseTiming {
            ttl: Duration::from_secs(9),
        },
    }
}

#[tokio::test]
async fn each_claim_takes_an_epoch_above_every_earlier_one() {
    let fake = Fake::default();
    let (a, b) = (claimer(&fake, "host-a"), claimer(&fake, "host-b"));
    let first = a.claim(VM).await.unwrap().unwrap();
    assert_eq!(first.epoch, 1);
    // Held, so no one else can claim it.
    assert!(b.claim(VM).await.unwrap().is_none());
    a.release(first).await.unwrap();
    let second = b.claim(VM).await.unwrap().unwrap();
    assert_eq!(second.epoch, 2);
    // The epoch outlives the lease cache.
    fake.lose(crate::DRIVER_LEASES);
    assert_eq!(a.claim(VM).await.unwrap().unwrap().epoch, 3);
}

#[tokio::test]
async fn a_renewal_keeps_the_epoch_and_one_after_another_claim_is_refused() {
    let fake = Fake::default();
    let a = claimer(&fake, "host-a");
    let mut held = a.claim(VM).await.unwrap().unwrap();
    let before = held.version;
    assert!(a.renew(&mut held).await.unwrap());
    assert!(held.version > before);
    assert_eq!(held.epoch, 1);
    // The lease lapses and host-b claims it: host-a's renewal is refused.
    fake.lose(crate::DRIVER_LEASES);
    let b = claimer(&fake, "host-b");
    assert_eq!(b.claim(VM).await.unwrap().unwrap().epoch, 2);
    assert!(!a.renew(&mut held).await.unwrap());
    // And its release leaves host-b's claim alone.
    a.release(held).await.unwrap();
    assert!(claimer(&fake, "host-c").claim(VM).await.unwrap().is_none());
}

#[tokio::test]
async fn a_key_needs_the_plugins_prefix() {
    let fake = Fake::default();
    let a = claimer(&fake, "host-a");
    for key in ["vm-other.vm.x", "vm-qemu.", "vm-qemux.vm.x"] {
        assert!(a.claim(key).await.is_err(), "{key}");
        assert!(a.raise(key, 5).await.is_err(), "{key}");
    }
}

#[tokio::test]
async fn a_targets_floor_raises_the_counter_only_forward_and_only_so_far() {
    let fake = Fake::default();
    let a = claimer(&fake, "host-a");
    // The epochs cache was lost; a target has seen epoch 40.
    assert!(a.raise(VM, 40).await.unwrap());
    let held = a.claim(VM).await.unwrap().unwrap();
    assert_eq!(held.epoch, 41);
    a.release(held).await.unwrap();
    // A lower floor moves nothing.
    assert!(a.raise(VM, 7).await.unwrap());
    assert_eq!(fake.epoch(VM), Some(41));
    // A floor no claims could have reached is refused, and changes nothing.
    assert!(a.raise(VM, MAX_FLOOR + 1).await.is_err());
    assert_eq!(fake.epoch(VM), Some(41));
    assert!(a.raise(VM, MAX_FLOOR).await.unwrap());
    assert_eq!(a.claim(VM).await.unwrap().unwrap().epoch, MAX_FLOOR + 1);
}

#[tokio::test(start_paused = true)]
async fn a_held_claim_goes_in_doubt_while_renewals_fail_and_back_when_one_lands() {
    let fake = Fake::default();
    let a = claimer(&fake, "host-a");
    let held = a.claim(VM).await.unwrap().unwrap();
    let (state, mut states) = watch::channel(State::Held);
    let (stop, mut stopped) = watch::channel(false);
    let holding = async {
        let (claim, last) = a.hold(held, &state, &mut stopped).await;
        (claim, last)
    };
    let watching = async {
        // Renewals stop landing.
        tokio::time::sleep(Duration::from_secs(2)).await;
        *fake.failing.lock().unwrap() = true;
        states.wait_for(|s| *s == State::InDoubt).await.unwrap();
        *fake.failing.lock().unwrap() = false;
        states.wait_for(|s| *s == State::Held).await.unwrap();
        stop.send_replace(true);
    };
    let ((claim, last), ()) = tokio::join!(holding, watching);
    assert_eq!(last, State::Held);
    assert_eq!(claim.epoch, 1);
}

#[tokio::test(start_paused = true)]
async fn a_held_claim_is_lost_when_a_renewal_is_refused() {
    let fake = Fake::default();
    let a = claimer(&fake, "host-a");
    let held = a.claim(VM).await.unwrap().unwrap();
    let (state, _states) = watch::channel(State::Held);
    let (_stop, mut stopped) = watch::channel(false);
    fake.lose(crate::DRIVER_LEASES);
    let (_, last) = a.hold(held, &state, &mut stopped).await;
    assert_eq!(last, State::Lost);
    assert_eq!(*state.borrow(), State::Lost);
}
