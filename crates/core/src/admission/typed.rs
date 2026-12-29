//! Typed requests: what a request that is not about a workload asks, how an
//! admission module's table decides one, and what admission keeps of what it
//! accepted (docs/proposals/typed-requests.md).

use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use serde::{Deserialize, Serialize};

use super::{
    DECISION_FORMAT, Decision, Outcome, Owners, Policy, Readers, Reason, Request, TYPED_FORMAT,
    unknown,
};
use crate::rules::{self, Index, Rules};
use crate::spec::WorkloadState;
use crate::{DecodeError, names, node};

/// A typed request on `sys.intake`: something other than a workload, such as
/// a VM to create, which admission decides by the [`TypeRule`] for its type
/// and the requester's grants. Like a workload request, it names no
/// requester: that is who published it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypedRequest {
    pub format: u32,
    /// `publisher:resource/action@major`, such as `ninelives:vm/create@1`.
    #[serde(rename = "type")]
    pub kind: String,
    /// The resource the request is about, unique among the publisher's
    /// resources of its kind.
    pub key: String,
    /// The request of the decision the person was looking at: the
    /// [`Decision::request`] of the latest one they saw about `key`. When a
    /// later request about `key` was accepted since, this one is refused as
    /// `changed_since`, so two people who edit one thing don't undo each
    /// other's work unseen. Absent, nothing is compared.
    #[serde(rename = "if", default, skip_serializing_if = "Option::is_none")]
    pub seen: Option<u64>,
    /// What the type's schema says; admission's rule reads it, felixd does
    /// not.
    pub body: serde_json::Value,
}

impl TypedRequest {
    pub fn new(kind: &str, key: &str, body: serde_json::Value) -> TypedRequest {
        TypedRequest {
            format: TYPED_FORMAT,
            kind: kind.to_owned(),
            key: key.to_owned(),
            seen: None,
            body,
        }
    }

    /// This request, refused if a later one than `seen` was accepted about
    /// its key.
    pub fn unless_changed_since(mut self, seen: u64) -> TypedRequest {
        self.seen = Some(seen);
        self
    }

    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a request is always valid JSON")
    }

    pub fn decode(bytes: &[u8]) -> Result<TypedRequest, DecodeError> {
        let request: TypedRequest =
            serde_json::from_slice(bytes).map_err(|e| DecodeError::Json(e.to_string()))?;
        if request.format != TYPED_FORMAT {
            return Err(unknown(request.format));
        }
        Ok(request)
    }

    /// The resource of its type: `vm` in `ninelives:vm/create@1`. `None` for
    /// a type not of that shape.
    pub fn resource(&self) -> Option<&str> {
        resource_of(&self.kind)
    }

    /// What a decision about it is keyed by: `vm/a1`, or nothing for a type
    /// that names no resource.
    fn id(&self) -> String {
        self.resource()
            .map(|resource| format!("{resource}/{}", self.key))
            .unwrap_or_default()
    }

    /// The Felix rule that holds `grant`, such as `vm.create`, for this
    /// request's key in `tenant`'s `namespace`: its action and object.
    ///
    /// Felix knows only its own actions, so a type's grant is written as one
    /// of them: `stream.publish` on a name in the system namespace that no
    /// stream has, `ask.<grant>=<key>`. A rule on `ask.vm.create=.*` lets its
    /// holder create any VM, and one on `ask.vm.create=web-1` that one VM.
    /// The `=` is in neither a grant's name nor a key, and is itself in a
    /// `keyMatch2` pattern, so `ask.vm.create=.*` reaches no grant whose name
    /// only starts with `vm.create`. In a pattern `.` is any one character
    /// and `*` repeats what is before it: `web-.*` is every key starting
    /// `web-`, and `web-*` is not.
    pub fn grant_rule(&self, grant: &str, tenant: &str, namespace: &str) -> (&'static str, String) {
        (ASK, ask_object(grant, &self.key, tenant, namespace))
    }
}

/// The resource of the type `kind` ([`TypedRequest::resource`]).
fn resource_of(kind: &str) -> Option<&str> {
    let (publisher, rest) = kind.split_once(':')?;
    let (resource, rest) = rest.split_once('/')?;
    let (action, major) = rest.split_once('@')?;
    let word = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    (word(publisher) && word(resource) && word(action) && major.parse::<u32>().is_ok())
        .then_some(resource)
}

/// The Felix action a type's grant is written as ([`TypedRequest::grant_rule`]).
pub(super) const ASK: &str = "stream.publish";

pub(super) fn ask_object(grant: &str, key: &str, tenant: &str, namespace: &str) -> String {
    let system = names::system_namespace(namespace);
    format!("stream:{tenant}/{system}/{}", grant_object(grant, key))
}

/// The name the Felix rule for `grant` on `key` is written on, in the
/// system namespace ([`TypedRequest::grant_rule`]).
pub fn grant_object(grant: &str, key: &str) -> String {
    format!("ask.{grant}={key}")
}

/// Why a policy's types can't be told apart by their grants: two grants of
/// which one's rule, as a `keyMatch2` pattern, would also reach the other's.
/// `.` in a pattern is any one character, so `vm.create` reaches
/// `vm-create`. An admission module checks its table with this once.
pub fn overlapping_grants(types: &[TypeRule]) -> Result<(), String> {
    let grants: BTreeSet<&str> = types
        .iter()
        .flat_map(|rule| std::iter::once(&rule.grant).chain(rule.also))
        .copied()
        .collect();
    let reaches =
        |x: &str, y: &str| rules::object_matches(&grant_object(y, "k"), &grant_object(x, ".*"));
    for a in &grants {
        for b in grants.range::<str, _>((Bound::Excluded(*a), Bound::Unbounded)) {
            if reaches(a, b) || reaches(b, a) {
                return Err(format!(
                    "grants {a:?} and {b:?} can't be told apart in a rule"
                ));
            }
        }
    }
    Ok(())
}

/// What admission keeps of one typed resource.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Held {
    /// The `sys.intake` offset of the latest request accepted about it.
    pub at: u64,
    /// Who made it: the requester of the request that first put it.
    pub by: String,
    /// What the type's rule keeps of it, the request's body unless the rule
    /// says otherwise ([`Change`]).
    pub body: serde_json::Value,
}

/// What admission has accepted of each kind of typed resource: the resource
/// (`vm`) to each key to what it keeps of it.
pub type Resources = BTreeMap<String, BTreeMap<String, Held>>;

/// What an accepted typed request does to [`Resources`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// The key now holds the request's body.
    Put,
    /// The key now holds this, for a type whose body is not what later
    /// requests are decided against.
    Hold(serde_json::Value),
    /// The key no longer exists.
    Delete,
    /// What the key holds stays. The request is still the latest about it.
    Keep,
}

/// Something an accepted request makes happen beside itself, such as one of
/// the workloads of an app. It is decided as a request of its own would be,
/// by its own type's rule and grant, and answered by a decision of its own,
/// so what acts on such a decision needs to know nothing of the request it
/// came in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Item {
    /// Who it is decided as, where that is not the request's requester: a
    /// program that carries out what a person was granted earlier asks as
    /// that person. Only the type's rule can say so, never a request.
    pub requester: Option<String>,
    pub ask: Ask,
}

/// What an [`Item`] asks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ask {
    /// A workload request, as [`Request`] is written.
    Workload(serde_json::Value),
    Typed {
        kind: String,
        key: String,
        body: serde_json::Value,
    },
}

impl Item {
    pub fn workload(request: serde_json::Value) -> Item {
        Item {
            requester: None,
            ask: Ask::Workload(request),
        }
    }

    pub fn typed(kind: &str, key: &str, body: serde_json::Value) -> Item {
        Item {
            requester: None,
            ask: Ask::Typed {
                kind: kind.to_owned(),
                key: key.to_owned(),
                body,
            },
        }
    }

    pub fn as_requester(mut self, requester: &str) -> Item {
        self.requester = Some(requester.to_owned());
        self
    }

    /// How many streams it reads, if it is a workload.
    fn reads(&self) -> usize {
        let Ask::Workload(request) = &self.ask else {
            return 0;
        };
        // A spec with one stream says `input`, and no list.
        let inputs = request.pointer("/spec/inputs");
        inputs.and_then(|i| i.as_array()).map_or(1, Vec::len)
    }

    /// What a refusal calls it.
    fn name(&self) -> String {
        match &self.ask {
            Ask::Workload(request) => {
                let id = request.get("id").and_then(serde_json::Value::as_str);
                format!("workload {}", id.unwrap_or("without an id"))
            }
            Ask::Typed { kind, key, .. } => format!("{kind} {key}"),
        }
    }
}

/// The most items one request has, tried ones counted.
pub const MAX_ITEMS: usize = 64;
/// The most streams that the workloads among them read, one that two of them
/// read counted twice. Each may be held against every rule of the tenant, in
/// one step, and a step that runs out of fuel is the end of admission.
pub const MAX_ITEM_INPUTS: usize = 256;

/// What a type's rule accepts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Allowed {
    pub change: Change,
    /// Decided in this order after the request itself, each against what the
    /// ones before it did. One refused refuses the request, and then none of
    /// them happened.
    pub items: Vec<Item>,
    /// Decided as if they followed `items`, and then undone: what the
    /// request asks to do later, such as an app's update that goes in
    /// steps. Refused if one of them would be.
    pub tried: Vec<Item>,
}

impl From<Change> for Allowed {
    fn from(change: Change) -> Allowed {
        Allowed {
            change,
            items: Vec::new(),
            tried: Vec::new(),
        }
    }
}

/// Why a type's rule refuses a request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub(super) reason: Reason,
    pub(super) word: Option<String>,
    pub(super) detail: String,
}

impl Refusal {
    /// `word` is for programs, such as `exists`, and `detail` for people.
    pub fn new(word: &str, detail: impl Into<String>) -> Refusal {
        Refusal {
            reason: Reason::Refused,
            word: Some(word.to_owned()),
            detail: detail.into(),
        }
    }

    pub(super) fn of(reason: Reason, detail: impl Into<String>) -> Refusal {
        Refusal {
            reason,
            word: None,
            detail: detail.into(),
        }
    }
}

/// How admission decides one request type. Built into the admission module
/// with the [`Policy`], so a rule change is a module change, which `felixd
/// replay --diff --module` tries on past requests.
#[derive(Clone, Copy, Debug)]
pub struct TypeRule {
    /// The request type, such as `ninelives:vm/create@1`.
    pub kind: &'static str,
    /// The grant the requester must hold on the request's key, such as
    /// `vm.create`.
    pub grant: &'static str,
    /// The further grants [`TypeRule::check`] asks for with
    /// [`Asked::holds`], such as `network.attach` for each network a VM is
    /// on.
    pub also: &'static [&'static str],
    /// Checks the request against what admission has accepted. It must be a
    /// function of [`Asked`] alone, or a replay decides differently.
    pub check: fn(&Asked) -> Result<Allowed, Refusal>,
}

impl PartialEq for TypeRule {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind && self.grant == other.grant && self.also == other.also
    }
}

impl Eq for TypeRule {}

/// A typed request as its rule sees it, once the requester was found to hold
/// the type's own grant.
pub struct Asked<'a> {
    pub request: &'a TypedRequest,
    pub requester: &'a str,
    /// The request's `sys.intake` offset, and when it was appended there.
    pub offset: u64,
    pub timestamp_micros: u64,
    pub resources: &'a Resources,
    workloads: &'a BTreeMap<String, String>,
    grants: &'a Grants<'a>,
    also: &'static [&'static str],
}

impl Asked<'_> {
    /// What admission keeps under the request's own key.
    pub fn held(&self) -> Option<&Held> {
        self.other(self.request.resource()?, &self.request.key)
    }

    /// What admission keeps under `key` of `resource`.
    pub fn other(&self, resource: &str, key: &str) -> Option<&Held> {
        self.resources.get(resource)?.get(key)
    }

    /// The principal that owns workload `id`, if admission created it. A
    /// workload of another namespace than admission's own is asked for as
    /// `<namespace>.<id>` (NineLives' decision 0036); `id` alone is one of
    /// admission's own.
    pub fn workload_owner(&self, id: &str) -> Option<&str> {
        self.workloads.get(id).map(String::as_str)
    }

    /// Whether the requester holds `grant`, one of [`TypeRule::also`], on
    /// `key`, for a request that names something beside its own key.
    pub fn holds(&self, grant: &str, key: &str) -> Result<(), Refusal> {
        if !self.also.contains(&grant) {
            // Its rule could reach another grant, which nothing checked.
            return Err(Refusal::of(
                Reason::NoGrant,
                format!("the rule for {} doesn't list {grant}", self.request.kind),
            ));
        }
        self.grants.need(self.requester, grant, key)
    }
}

/// The tenant's rules, as admission's copy has them, for finding who holds a
/// type's grant.
pub(super) struct Grants<'a> {
    rules: Option<(&'a Rules, Index<'a>)>,
}

impl<'a> Grants<'a> {
    pub(super) fn of(rules: Option<&'a Rules>) -> Grants<'a> {
        Grants {
            rules: rules.map(|rules| (rules, Index::of(rules))),
        }
    }

    /// Refuses unless `principal` holds `grant` on `key`.
    pub(super) fn need(&self, principal: &str, grant: &str, key: &str) -> Result<(), Refusal> {
        let no = |detail: String| Err(Refusal::of(Reason::NoGrant, detail));
        // Checked for every key and not only the request's own: a rule may
        // hand over a name it read from a body.
        if !usable_key(key) {
            return Err(unusable(key));
        }
        let Some((rules, index)) = &self.rules else {
            return no("admission has no copy of the tenant's rules yet".to_owned());
        };
        let object = ask_object(grant, key, &rules.tenant, &rules.namespace);
        if index.holds(principal, ASK, &object, false) {
            return Ok(());
        }
        if index.holds(principal, ASK, &object, true) {
            return no(format!(
                "{principal} holds {grant} on {key} only if an IdP group gives it, and admission \
                 can't tell who is in a group: assign the grant to {principal} or to a role it \
                 holds"
            ));
        }
        no(format!(
            "{principal} does not hold {grant} on {key}: {ASK} on {object}"
        ))
    }
}

/// Whether `key` may name a typed resource: it is one path segment of a
/// Felix object, and a `.` alone or doubled would read as a path.
pub(super) fn usable_key(key: &str) -> bool {
    (1..=128).contains(&key.len())
        && key.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
        })
        && key != "."
        && key != ".."
}

fn unusable(key: &str) -> Refusal {
    Refusal::of(
        Reason::InvalidId,
        format!("key {key:?} is not 1 to 128 lowercase letters, digits, '-', '_' and '.'"),
    )
}

/// What a request or an item is about, which is all that deciding it changes
/// of the state.
enum About {
    Workload(String),
    Resource(String, String),
    /// Something without a name, which is refused.
    Nothing,
}

impl From<&TypedRequest> for About {
    fn from(request: &TypedRequest) -> About {
        match request.resource() {
            Some(resource) => About::Resource(resource.to_owned(), request.key.clone()),
            None => About::Nothing,
        }
    }
}

impl Intake<'_> {
    /// What `item` is about, a workload by its key in admission's tables.
    fn about(&self, item: &Item) -> About {
        match &item.ask {
            Ask::Workload(request) => match Request::from_value(request) {
                Ok(request) => match self.target(&request) {
                    Ok(namespace) => About::Workload(super::owned_key(namespace, &request.id)),
                    Err(_) => About::Nothing,
                },
                Err(_) => About::Nothing,
            },
            Ask::Typed { kind, key, .. } => match resource_of(kind) {
                Some(resource) => About::Resource(resource.to_owned(), key.clone()),
                None => About::Nothing,
            },
        }
    }
}

/// What the state held of one thing.
enum Before {
    Workload {
        id: String,
        owner: Option<String>,
        inputs: Option<Vec<String>>,
        state: Option<WorkloadState>,
    },
    Resource {
        resource: String,
        key: String,
        held: Option<Held>,
    },
    Nothing,
}

impl Before {
    fn of(owners: &Owners, about: &About) -> Before {
        match about {
            About::Workload(id) => Before::Workload {
                id: id.clone(),
                owner: owners.workloads.get(id).cloned(),
                inputs: owners.inputs.get(id).cloned(),
                state: owners.states.get(id).copied(),
            },
            About::Resource(resource, key) => Before::Resource {
                resource: resource.clone(),
                key: key.clone(),
                held: owners
                    .resources
                    .get(resource)
                    .and_then(|keys| keys.get(key))
                    .cloned(),
            },
            About::Nothing => Before::Nothing,
        }
    }

    fn put_back(self, owners: &mut Owners) {
        match self {
            Before::Workload {
                id,
                owner,
                inputs,
                state,
            } => {
                match owner {
                    Some(owner) => owners.workloads.insert(id.clone(), owner),
                    None => owners.workloads.remove(&id),
                };
                match inputs {
                    Some(inputs) => owners.inputs.insert(id.clone(), inputs),
                    None => owners.inputs.remove(&id),
                };
                match state {
                    Some(state) => owners.states.insert(id, state),
                    None => owners.states.remove(&id),
                };
            }
            Before::Resource {
                resource,
                key,
                held,
            } => {
                let keys = owners.resources.entry(resource.clone()).or_default();
                match held {
                    Some(held) => keys.insert(key, held),
                    None => keys.remove(&key),
                };
                if keys.is_empty() {
                    owners.resources.remove(&resource);
                }
            }
            Before::Nothing => {}
        }
    }
}

/// Puts back all of `before`, the last first: two items can be about one
/// thing.
fn put_back(owners: &mut Owners, before: Vec<Before>) {
    for one in before.into_iter().rev() {
        one.put_back(owners);
    }
}

/// One record of `sys.intake`, with what deciding it reads beside the state.
pub(super) struct Intake<'a> {
    pub(super) policy: &'a Policy,
    /// Admission's copy of the tenant's rules, taken out of the state, which
    /// changes while it is read.
    pub(super) rules: Option<&'a Rules>,
    /// Admission's own namespace, from its `namespace` setting.
    pub(super) home: Option<&'a str>,
    /// Who may read which stream by those rules, built when the first
    /// workload needs it.
    pub(super) readers: OnceCell<Readers<'a>>,
    pub(super) offset: u64,
    pub(super) timestamp_micros: u64,
}

impl Intake<'_> {
    /// Decides typed request `payload` ([`decide`]): its own decision, and
    /// after it one for each item it was accepted with.
    pub(super) fn typed(
        &self,
        owners: &mut Owners,
        publisher: Option<&str>,
        payload: &[u8],
    ) -> Vec<Decision> {
        let request = match TypedRequest::decode(payload) {
            Ok(request) => request,
            Err(error) => {
                let refusal = Refusal::of(Reason::Unreadable, error.to_string());
                return vec![self.decision(String::new(), publisher, refusal.into())];
            }
        };
        let id = request.id();
        self.whole(owners, publisher, request)
            .unwrap_or_else(|refusal| vec![self.decision(id, publisher, refusal.into())])
    }

    /// Accepts `request` with all its items, or changes nothing.
    fn whole(
        &self,
        owners: &mut Owners,
        publisher: Option<&str>,
        request: TypedRequest,
    ) -> Result<Vec<Decision>, Refusal> {
        let Some(requester) = publisher else {
            return Err(Refusal::of(
                Reason::NoRequester,
                "the broker recorded no publisher for the request",
            ));
        };
        let grants = Grants::of(self.rules);
        let allowed = self.check(owners, &grants, requester, &request)?;
        let count = allowed.items.len().saturating_add(allowed.tried.len());
        if count > MAX_ITEMS {
            return Err(Refusal::of(
                Reason::OverLimit,
                format!("{count} items is over {MAX_ITEMS}"),
            ));
        }
        let items = allowed.items.iter().chain(&allowed.tried);
        let reads: usize = items.map(Item::reads).sum();
        if reads > MAX_ITEM_INPUTS {
            return Err(Refusal::of(
                Reason::OverLimit,
                format!("workloads that read {reads} streams together is over {MAX_ITEM_INPUTS}"),
            ));
        }
        // What each item is about is noted before it is decided, to be put
        // back. A copy of the state would take more of a step with every
        // workload there is.
        let mut before = vec![Before::of(owners, &About::from(&request))];
        let mut decisions = vec![self.accept(owners, requester, request, allowed.change)];
        let done = allowed.items.iter().try_for_each(|item| {
            before.push(Before::of(owners, &self.about(item)));
            decisions.push(self.item(owners, &grants, requester, item)?);
            Ok(())
        });
        let mut after = Vec::new();
        let done = done.and_then(|()| {
            allowed.tried.iter().try_for_each(|item| {
                after.push(Before::of(owners, &self.about(item)));
                self.item(owners, &grants, requester, item).map(drop)
            })
        });
        put_back(owners, after);
        if let Err(refusal) = done {
            put_back(owners, before);
            if refusal.reason == Reason::NotReader {
                self.claim(owners, requester, &allowed.items);
            }
            return Err(refusal);
        }
        Ok(decisions)
    }

    /// Makes the requester the owner of each workload among `items` that has
    /// none, as a workload refused only for its inputs does by itself
    /// ([`Intake::workload_allowed`]). An older policy may have accepted them
    /// whole, and over history they must not become anyone's to take.
    fn claim(&self, owners: &mut Owners, requester: &str, items: &[Item]) {
        for item in items {
            let Ask::Workload(request) = &item.ask else {
                continue;
            };
            let requester = item.requester.as_deref().unwrap_or(requester);
            let Ok(request) = Request::from_value(request) else {
                continue;
            };
            if request.spec.state != WorkloadState::Removed
                && super::check(self.policy, Some(requester), &request).is_ok()
                && let Ok(namespace) = self.target(&request)
            {
                let key = super::owned_key(namespace, &request.id);
                let owner = owners.workloads.entry(key);
                owner.or_insert_with(|| requester.to_owned());
            }
        }
    }

    /// Decides one item of an accepted request.
    fn item(
        &self,
        owners: &mut Owners,
        grants: &Grants,
        requester: &str,
        item: &Item,
    ) -> Result<Decision, Refusal> {
        let named = |refusal: Refusal| Refusal {
            detail: format!("{}: {}", item.name(), refusal.detail),
            ..refusal
        };
        let requester = item.requester.as_deref().unwrap_or(requester);
        match &item.ask {
            Ask::Workload(request) => {
                let request = Request::from_value(request)
                    .map_err(|error| named(Refusal::of(Reason::Unreadable, error.to_string())))?;
                // The token a person asked with earlier may be from before a
                // revocation, whenever this item came.
                let stamped = match item.requester {
                    Some(_) => i64::MIN,
                    None => self.seconds(),
                };
                let decision = self.workload(owners, Some(requester), Ok(request), stamped);
                match decision.outcome {
                    Outcome::Rejected {
                        reason,
                        word,
                        detail,
                    } => Err(named(Refusal {
                        reason,
                        word,
                        detail,
                    })),
                    _ => Ok(decision),
                }
            }
            Ask::Typed { kind, key, body } => {
                let request = TypedRequest::new(kind, key, body.clone());
                let allowed = self
                    .check(owners, grants, requester, &request)
                    .map_err(named)?;
                if !allowed.items.is_empty() || !allowed.tried.is_empty() {
                    return Err(named(Refusal::of(
                        Reason::UnknownType,
                        "a request with items of its own can't be an item",
                    )));
                }
                Ok(self.accept(owners, requester, request, allowed.change))
            }
        }
    }

    /// Whether `requester` may have `request`: the policy lets it ask, the
    /// type has a rule, its key is a usable name, it holds the type's grant
    /// on the key in admission's copy of the tenant's rules, nothing changed
    /// since what it saw, and the rule accepts it.
    fn check(
        &self,
        owners: &Owners,
        grants: &Grants,
        requester: &str,
        request: &TypedRequest,
    ) -> Result<Allowed, Refusal> {
        let policy = self.policy;
        if !policy.requesters.is_empty() && !policy.requesters.contains(&requester) {
            return Err(Refusal::of(
                Reason::NotPermitted,
                format!("{requester} is not among the requesters the policy allows"),
            ));
        }
        let Some(rule) = policy.types.iter().find(|rule| rule.kind == request.kind) else {
            return Err(Refusal::of(
                Reason::UnknownType,
                format!(
                    "admission has no rule for requests of type {:?}",
                    request.kind
                ),
            ));
        };
        if request.resource().is_none() {
            return Err(Refusal::of(
                Reason::UnknownType,
                format!(
                    "type {:?} is not of the shape publisher:resource/action@major",
                    request.kind
                ),
            ));
        }
        grants.need(requester, rule.grant, &request.key)?;
        let asked = Asked {
            request,
            requester,
            offset: self.offset,
            timestamp_micros: self.timestamp_micros,
            resources: &owners.resources,
            workloads: &owners.workloads,
            grants,
            also: rule.also,
        };
        // A key admission keeps nothing of was deleted since, or its type
        // keeps none: the rule, or what acts on the decision, says whether
        // it exists.
        if let Some(seen) = request.seen
            && let Some(held) = asked.held()
            && held.at > seen
        {
            return Err(Refusal::new(
                "changed_since",
                format!(
                    "{} was changed by the request at {}, after the one at {seen}",
                    request.key, held.at
                ),
            ));
        }
        (rule.check)(&asked)
    }

    /// Makes `change` for `request`, which was found allowed.
    fn accept(
        &self,
        owners: &mut Owners,
        requester: &str,
        request: TypedRequest,
        change: Change,
    ) -> Decision {
        let id = request.id();
        if let Some(resource) = request.resource() {
            let keys = owners.resources.entry(resource.to_owned()).or_default();
            let body = match change {
                Change::Put => Some(request.body.clone()),
                Change::Hold(body) => Some(body),
                Change::Keep => None,
                Change::Delete => {
                    keys.remove(&request.key);
                    None
                }
            };
            if let Some(held) = keys.get_mut(&request.key) {
                held.at = self.offset;
                if let Some(body) = body {
                    held.body = body;
                }
            } else if let Some(body) = body {
                let held = Held {
                    at: self.offset,
                    by: requester.to_owned(),
                    body,
                };
                keys.insert(request.key.clone(), held);
            }
            if keys.is_empty() {
                owners.resources.remove(resource);
            }
        }
        let granted = Outcome::Granted {
            kind: request.kind,
            key: request.key,
            body: request.body,
        };
        self.decision(id, Some(requester), granted)
    }

    pub(super) fn decision(
        &self,
        id: String,
        requester: Option<&str>,
        outcome: Outcome,
    ) -> Decision {
        Decision {
            format: DECISION_FORMAT,
            request: self.offset,
            id,
            requester: requester.map(str::to_owned),
            reads: Some(node::READS),
            owned_inputs: Vec::new(),
            namespace: None,
            outcome,
        }
    }

    /// When the record was appended, as a revocation's cutoff counts.
    pub(super) fn seconds(&self) -> i64 {
        i64::try_from(self.timestamp_micros / 1_000_000).unwrap_or(i64::MAX)
    }
}

impl From<Refusal> for Outcome {
    fn from(refusal: Refusal) -> Outcome {
        Outcome::Rejected {
            reason: refusal.reason,
            detail: refusal.detail,
            word: refusal.word,
        }
    }
}
