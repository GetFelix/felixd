// The admission component around `felixd_core::admission::decide`, shared by
// `admission`, `admission-strict` and `admission-requesters`, which differ only
// in `policy()`.

wit_bindgen::generate!({
    path: "../../wit/0.5",
    world: "workload",
});

use std::cell::{Cell, RefCell};

use exports::felixd::workload::settings::{self, Setting};
use exports::felixd::workload::state;
use exports::felixd::workload::step::{self, Addressed, Input, InputBody, Output, StepError};
use felixd_core::admission::{Owners, step_at};

// Admission's state is who owns each workload it created (#380), so its
// snapshots have a layout of their own. The admission of 0.2 kept none and
// declared none: moving from it takes `felixd run --upgrade-at N
// --from-start`, which builds the owners over every request before N.
#[used]
#[unsafe(link_section = "felixd.snapshot")]
static SNAPSHOT_LAYOUT: [u8; 49] = *br#"{"format":"felixd.admission.owners/1","reads":[]}"#;

/// The most a snapshot chunk holds. The host refuses one over 4 MiB.
const CHUNK: usize = 1 << 20;

thread_local! {
    static OWNERS: RefCell<Owners> = RefCell::new(Owners::default());
    /// The encoded owners a snapshot is being taken of, or a restore read.
    static ENCODED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    /// How many chunks the restore under way reads.
    static RESTORING: Cell<u32> = const { Cell::new(0) };
    /// The principals whose copies of the tenant's rules and revocations on
    /// `sys.intake` admission takes, from the `copiers` setting.
    static COPIERS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// Admission's own namespace, from the `namespace` setting.
    static HOME: RefCell<Option<String>> = const { RefCell::new(None) };
}

struct Component;

impl step::Guest for Component {
    /// One decision per request, a rejection included, so every request is
    /// answered on the output stream. A copy of the tenant's rules from one
    /// of admission's copiers is kept and gets none, and a revocation from
    /// one gets a stop decision for each workload it stops.
    fn step(input: Input) -> Result<Vec<Output>, StepError> {
        let InputBody::Record(record) = input.body else {
            return Err(StepError::Poison(
                "admission takes no effect responses".to_string(),
            ));
        };
        // The publisher is what the broker authenticated. Nothing inside the
        // payload says who asked.
        let decisions = COPIERS.with_borrow(|copiers| {
            HOME.with_borrow(|home| {
                OWNERS.with_borrow_mut(|owners| {
                    step_at(
                        &policy(),
                        owners,
                        input.offset,
                        input.timestamp_micros,
                        (record.publisher.as_deref(), &record.payload),
                        copiers,
                        home.as_deref(),
                    )
                })
            })
        });
        Ok(decisions
            .into_iter()
            .map(|decision| {
                let key = (!decision.id.is_empty()).then(|| decision.id.as_bytes().to_vec());
                Output::Record(Addressed {
                    name: "out".to_string(),
                    key,
                    payload: decision.encode(),
                })
            })
            .collect())
    }
}
impl settings::Guest for Component {
    /// `copiers`: the principals, separated by commas, whose copies of the
    /// tenant's rules and revocations admission takes from `sys.intake`.
    /// Without it, none: every typed request is refused as holding no grant,
    /// and a revocation stops nothing.
    /// `namespace`: admission's own, which `felixd init` sets, so that a
    /// request naming it is known as one for here before any copy of the
    /// tenant's rules arrives.
    fn configure(settings: Vec<Setting>) -> Result<(), String> {
        let mut copiers = Vec::new();
        let mut home = None;
        for setting in settings {
            match setting.name.as_str() {
                "copiers" => {
                    copiers = setting
                        .value
                        .split(',')
                        .map(str::trim)
                        .filter(|p| !p.is_empty())
                        .map(str::to_owned)
                        .collect();
                }
                "namespace" => home = Some(setting.value.trim().to_owned()),
                other => return Err(format!("admission takes no setting {other:?}")),
            }
        }
        COPIERS.set(copiers);
        HOME.set(home.filter(|h| !h.is_empty()));
        Ok(())
    }
}

impl state::Guest for Component {
    fn snapshot() -> u32 {
        let encoded = OWNERS.with_borrow(Owners::encode);
        let chunks = encoded.len().div_ceil(CHUNK).max(1);
        ENCODED.set(encoded);
        u32::try_from(chunks).expect("owners fit in u32 chunks")
    }

    fn snapshot_chunk(index: u32) -> Vec<u8> {
        ENCODED.with_borrow(|encoded| {
            let start = (index as usize * CHUNK).min(encoded.len());
            encoded[start..(start + CHUNK).min(encoded.len())].to_vec()
        })
    }

    fn restore(chunks: u32) {
        ENCODED.set(Vec::new());
        RESTORING.set(chunks);
    }

    fn restore_chunk(index: u32, chunk: Vec<u8>) {
        ENCODED.with_borrow_mut(|encoded| {
            assert_eq!(encoded.len(), index as usize * CHUNK, "chunks restore in order");
            encoded.extend_from_slice(&chunk);
        });
        if index + 1 == RESTORING.get() {
            let owners = ENCODED.with_borrow(|encoded| Owners::decode(encoded))
                .expect("admission's snapshot holds its owners");
            OWNERS.set(owners);
        }
    }

    fn inspect() -> String {
        OWNERS.with_borrow(|owners| String::from_utf8(owners.encode()).expect("JSON is UTF-8"))
    }
}

export!(Component);
