//! Copies the tenant's revocations from Felix's feed to
//! [`names::REVOCATIONS`], for admission to read (#394,
//! `docs/proposals/394-revoked-grants.md`).
//!
//! The node holding admission's lease polls the tenant's feed every
//! [`POLL`]. For each row it appends one [`Revocation`], with the grants and
//! role assignments that reached the principal when it was copied. Each
//! append is conditional on the tail it read, and a copier starts after the
//! row in the last record, so a row is copied once however often the lease
//! moves. Against a Felix without the tenant's feed, it reads the cluster's
//! feed and keeps the tenant's rows, which needs `node.view:cluster:*`;
//! without either it says so once and tries again later.
//!
//! On the same poll it reads the tenant's grants and role assignments, and
//! appends them to [`names::GRANTS`] when they differ from the last whole
//! copy there ([`RulesCopier`]), so admission can decide what a requester may
//! do (docs/proposals/typed-requests.md).
//!
//! Admission reads only `sys.intake`. A revocation goes there first, and
//! then to its own stream, the copier's ledger of what it copied: a holder
//! that dies between the two copies it again, which admission takes as a
//! revocation it already has, and an old one handed over late does no harm,
//! since cutoffs only rise. A copy of the rules goes the other way round:
//! first to the ledger, with the conditional append that only the copier
//! that read the ledger's tail can make, and then to `sys.intake` marked with
//! where its last part landed. Admission keeps a copy only from later in the
//! ledger than the one it has, so a holder that read the rules, stalled and
//! lost its lease can't put older rules back. A holder that dies between the
//! two leaves the copy on the ledger only, and its successor hands admission
//! the ledger's last copy when it starts. All of this only while admission's
//! spec names copiers: an admission that takes none would answer each record
//! as a request that does not read.

use std::time::Duration;

use anyhow::{Context, Result, bail};
use felix_client::ConditionalWrite;
use felixd_core::names;
use felixd_core::revocations::{Assignment, Grant, Revocation};
use felixd_core::rules::Rules;
use serde::Deserialize;
use tokio::sync::watch;

use crate::admin;
use crate::felix::Felix;
use crate::metrics;
use crate::settings::Settings;

/// How often the feed is read: Felix's own brokers read it every 2 s by
/// default.
pub(crate) const POLL: Duration = Duration::from_secs(2);

/// How many entries at a time a copier reads back from the tail to find the
/// last record copied. The tail may hold any number no client wrote, one for
/// each new leader since the last revocation.
const LOOK_BACK: u64 = 64;

/// The most bytes of one record: small enough that admission reads each
/// within a step's fuel, so no tenant has so many rules that a copy or a
/// revocation of everyone cannot be read ([`felixd_core::rules::PART_BYTES`]).
const MAX_RECORD_BYTES: usize = felixd_core::rules::PART_BYTES;

/// How long to wait after an error, or while no feed can be read.
const ERROR_WAIT: Duration = Duration::from_secs(30);

/// One row of Felix's feed.
#[derive(Debug, Deserialize)]
struct Row {
    seq: u64,
    tenant_id: String,
    principal_id: String,
    revoked_at: i64,
}

#[derive(Debug, Deserialize)]
struct Page {
    items: Vec<Row>,
    next_seq: u64,
}

/// Which feed this Felix answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Feed {
    /// The tenant's own, under `rbac.view`.
    Tenant,
    /// The cluster's, under `node.view:cluster:*`, from a Felix without the
    /// tenant's.
    Cluster,
}

/// Where a copier is.
struct Copier {
    feed: Feed,
    /// The feed position to read from.
    since: u64,
    /// The tail of the stream it expects to append at.
    tail: u64,
}

/// Copies revocations while this node holds admission's lease and until
/// `stop` is set.
pub(crate) async fn copy(felix: &Felix, settings: &Settings, mut stop: watch::Receiver<bool>) {
    let mut copier = None;
    let mut said = false;
    let mut rules_copier = None;
    let mut said_rules = false;
    loop {
        let rules_step = async {
            let found = match rules_copier.take() {
                Some(found) => found,
                None => RulesCopier::start(felix).await?,
            };
            let found = rules_copier.insert(found);
            let mut ends = Live {
                felix,
                settings,
                feed: Feed::Tenant,
                forwarding: forwarding(felix).await?,
            };
            found
                .sync(&mut ends, &settings.tenant, &settings.namespace)
                .await
        };
        let synced = tokio::select! {
            synced = rules_step => synced,
            _ = stop.wait_for(|stop| *stop) => {
                metrics::revocations_followed(None);
                return;
            }
        };
        match synced {
            Ok(_) => said_rules = false,
            Err(error) => {
                if !said_rules {
                    tracing::warn!(
                        error = %format!("{error:#}"),
                        "could not copy the tenant's rules from Felix; admission decides typed requests from the last copy"
                    );
                }
                said_rules = true;
                rules_copier = None;
            }
        }
        let step = async {
            // Dropped where it is when `stop` is set, so a long copy holds up
            // no release of admission's lease. The next copier reads what
            // landed.
            let found = match copier.take() {
                Some(found) => found,
                None => Copier::start(felix, settings).await?,
            };
            let found = copier.insert(found);
            found.catch_up(felix, settings).await
        };
        let mut wait = POLL;
        let stepped = tokio::select! {
            stepped = step => stepped,
            _ = stop.wait_for(|stop| *stop) => {
                metrics::revocations_followed(None);
                return;
            }
        };
        metrics::revocations_followed(Some(stepped.is_ok()));
        match stepped {
            Ok(()) => said = false,
            Err(error) => {
                // A Felix that refuses both feeds refuses them until an
                // operator changes the grants: say so once.
                if !said {
                    tracing::warn!(
                        error = %format!("{error:#}"),
                        "could not copy revocations from Felix; workloads of a revoked principal are not stopped"
                    );
                }
                said = true;
                copier = None;
                wait = ERROR_WAIT;
            }
        }
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            _ = stop.wait_for(|stop| *stop) => {
                metrics::revocations_followed(None);
                return;
            }
        }
    }
}

/// Where in the feed to go on from after the last record copied: past its
/// row, or at it again when its set of records is incomplete.
fn after(last: Option<&Revocation>) -> u64 {
    last.map_or(0, |last| last.seq + u64::from(last.is_last()))
}

impl Copier {
    /// Starts after the row in the last record on the stream, at its tail,
    /// with whichever feed this Felix answers.
    async fn start(felix: &Felix, settings: &Settings) -> Result<Copier> {
        let tail = felix
            .read_tail_if_exists(names::REVOCATIONS)
            .await?
            .with_context(|| format!("{} does not exist; run felixd init", names::REVOCATIONS))?;
        // The tail counts entries no client wrote, such as a new leader's, so
        // the last record copied is the last that decodes before it.
        let mut last = None;
        let mut end = tail;
        while last.is_none() && end > 0 {
            let from = end.saturating_sub(LOOK_BACK);
            last = felix
                .read_range(names::REVOCATIONS, from, end)
                .await?
                .iter()
                .rev()
                .find_map(|record| Revocation::decode(&record.payload).ok());
            end = from;
        }
        let since = after(last.as_ref());
        let feed = match feed_page(settings, Feed::Tenant, since).await {
            Ok(_) => Feed::Tenant,
            Err(tenant) => match feed_page(settings, Feed::Cluster, since).await {
                Ok(_) => Feed::Cluster,
                // The tenant's feed is there and refuses this credential:
                // say what it needs, not only that the older feed refused
                // it too.
                Err(_) if status_of(&tenant) == Some(403) => bail!(
                    "the control plane credential needs rbac.view on tenant:{} to read the \
                     tenant's revocations ({tenant:#})",
                    settings.tenant
                ),
                Err(cluster) => bail!("the tenant's feed: {tenant:#}; the cluster's: {cluster:#}"),
            },
        };
        tracing::info!(?feed, since, "copying revocations from Felix");
        Ok(Copier { feed, since, tail })
    }

    /// Copies every row the feed holds past `since`.
    async fn catch_up(&mut self, felix: &Felix, settings: &Settings) -> Result<()> {
        let mut ends = Live {
            felix,
            settings,
            feed: self.feed,
            forwarding: forwarding(felix).await?,
        };
        self.walk(&mut ends, &settings.tenant).await
    }

    /// Reads pages from `since` until `next_seq` stops moving, appending each
    /// of `tenant`'s rows. A page can hold only other tenants' rows and come
    /// back empty while `next_seq` moves on, so an empty page is not the end.
    async fn walk(&mut self, ends: &mut impl Ends, tenant: &str) -> Result<()> {
        loop {
            let page = ends.page(self.since).await?;
            let rows: Vec<Row> = page
                .items
                .into_iter()
                .filter(|row| row.tenant_id == tenant)
                .collect();
            if page.next_seq < self.since {
                // Felix answers a position past its feed's end, as after a
                // restore of its metadata, from the start of the feed, so
                // its positions are taken as given, not only when they move
                // on. Rows copied before are copied again, once.
                tracing::warn!(
                    since = self.since,
                    next_seq = page.next_seq,
                    "Felix's revocation feed went back; copying it from where it now ends"
                );
            }
            if rows.is_empty() {
                if page.next_seq == self.since {
                    return Ok(());
                }
                self.since = page.next_seq;
                continue;
            }
            let (grants, assignments) = ends.rules().await?;
            for row in rows {
                let records = Revocation::of(
                    row.seq,
                    &row.principal_id,
                    row.revoked_at,
                    &grants,
                    &assignments,
                )
                .split(MAX_RECORD_BYTES);
                for record in records {
                    let record = record.encode();
                    if ends.forwarding() {
                        ends.forward(record.clone()).await?;
                    }
                    let Some(offset) = ends.append(record, self.tail).await? else {
                        // Another copier got there first: start again from
                        // what landed.
                        bail!("{} moved on while copying", names::REVOCATIONS);
                    };
                    self.tail = offset + 1;
                }
                tracing::info!(
                    principal = %row.principal_id,
                    seq = row.seq,
                    "copied a revocation"
                );
                self.since = row.seq + 1;
            }
        }
    }
}

/// Copies the tenant's rules to [`names::GRANTS`] when they change.
pub(crate) struct RulesCopier {
    /// The hash of the last whole copy on the stream and where its last part
    /// landed, `None` when there is none or the last was cut short, so the
    /// next is written whole.
    last: Option<(String, u64)>,
    /// Where the last copy this copier handed to admission landed on the
    /// stream.
    forwarded: Option<u64>,
    /// The tail of the stream it expects to append at.
    tail: u64,
}

impl RulesCopier {
    /// Starts from the last record on the stream, at its tail.
    async fn start(felix: &Felix) -> Result<RulesCopier> {
        let tail = felix
            .read_tail_if_exists(names::GRANTS)
            .await?
            .with_context(|| format!("{} does not exist; run felixd init", names::GRANTS))?;
        let mut last = None;
        let mut end = tail;
        while last.is_none() && end > 0 {
            let from = end.saturating_sub(LOOK_BACK);
            last = felix
                .read_range(names::GRANTS, from, end)
                .await?
                .iter()
                .rev()
                .find_map(|record| Some((Rules::decode(&record.payload).ok()?, record.offset)));
            end = from;
        }
        Ok(RulesCopier {
            last: last
                .filter(|(rules, _)| rules.is_last())
                .map(|(rules, at)| (rules.hash, at)),
            forwarded: None,
            tail,
        })
    }

    /// Reads the rules, appends them when they differ from the last copy, and
    /// hands admission the ledger's copy when it doesn't have it yet:
    /// whether it wrote to the ledger.
    async fn sync(&mut self, ends: &mut impl Ends, tenant: &str, namespace: &str) -> Result<bool> {
        let (grants, assignments) = ends.rules().await?;
        let mut copy = Rules::of(tenant, namespace, &grants, &assignments);
        let hash = copy.hash.clone();
        let wrote = match &self.last {
            Some((last, at)) if *last == hash => {
                copy.at = Some(*at);
                false
            }
            _ => {
                let mut at = None;
                for record in copy.clone().split(MAX_RECORD_BYTES) {
                    let Some(offset) = ends.append_rules(record.encode(), self.tail).await? else {
                        // Another copier got there first: start again from
                        // what landed.
                        self.last = None;
                        bail!("{} moved on while copying", names::GRANTS);
                    };
                    self.tail = offset + 1;
                    at = Some(offset);
                }
                let at = at.context("a copy has at least one part")?;
                self.last = Some((hash.clone(), at));
                copy.at = Some(at);
                tracing::info!(%hash, at, "copied the tenant's rules");
                true
            }
        };
        if ends.forwarding() && self.forwarded != copy.at {
            for record in copy.clone().split(MAX_RECORD_BYTES) {
                ends.forward(record.encode()).await?;
            }
            self.forwarded = copy.at;
        }
        Ok(wrote)
    }
}

/// What a copier reads and writes.
trait Ends {
    /// One page of the feed from `since`.
    async fn page(&mut self, since: u64) -> Result<Page>;
    /// The tenant's grants and role assignments.
    async fn rules(&mut self) -> Result<(Vec<Grant>, Vec<Assignment>)>;
    /// Appends `record` at `tail`: the offset it landed at, `None` if the
    /// stream had moved on.
    async fn append(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>>;
    /// Appends `record` to [`names::GRANTS`] at `tail`, as [`Self::append`].
    async fn append_rules(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>>;
    /// Appends `record` to [`names::INTAKE`], for admission.
    async fn forward(&mut self, record: Vec<u8>) -> Result<()>;
    /// Whether admission takes such records: its spec names copiers.
    fn forwarding(&self) -> bool;
}

/// Felix and its control plane.
struct Live<'a> {
    felix: &'a Felix,
    settings: &'a Settings,
    feed: Feed,
    /// Whether to hand records to admission ([`Ends::forwarding`]).
    forwarding: bool,
}

impl Ends for Live<'_> {
    async fn page(&mut self, since: u64) -> Result<Page> {
        feed_page(self.settings, self.feed, since).await
    }

    async fn rules(&mut self) -> Result<(Vec<Grant>, Vec<Assignment>)> {
        rules(self.settings).await
    }

    async fn append(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>> {
        append_to(self.felix, names::REVOCATIONS, record, tail).await
    }

    async fn append_rules(&mut self, record: Vec<u8>, tail: u64) -> Result<Option<u64>> {
        append_to(self.felix, names::GRANTS, record, tail).await
    }

    async fn forward(&mut self, record: Vec<u8>) -> Result<()> {
        self.felix.publish(names::INTAKE, record).await
    }

    fn forwarding(&self) -> bool {
        self.forwarding
    }
}

/// Whether admission's spec in force names copiers, so it takes the records
/// a copier hands it on `sys.intake`.
async fn forwarding(felix: &Felix) -> Result<bool> {
    let Some(spec) = felix.cache_get(names::WORKLOADS, names::ADMISSION).await? else {
        return Ok(false);
    };
    Ok(
        felixd_core::spec::WorkloadSpec::decode(&spec).is_ok_and(|spec| {
            spec.settings_at(u64::MAX)
                .get("copiers")
                .is_some_and(|copiers| !copiers.trim().is_empty())
        }),
    )
}

async fn append_to(felix: &Felix, stream: &str, record: Vec<u8>, tail: u64) -> Result<Option<u64>> {
    Ok(
        match felix.publish_if_ready(stream, vec![record], tail).await? {
            ConditionalWrite::Written { offset } => Some(offset),
            ConditionalWrite::Refused { .. } => None,
        },
    )
}

/// A control plane answer other than 200.
#[derive(Debug)]
struct Status {
    path: String,
    status: u16,
    text: String,
}

impl std::fmt::Display for Status {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GET /v1/{}: {} {}", self.path, self.status, self.text)
    }
}

impl std::error::Error for Status {}

/// The status of a refused read in `error`, if that is what it was.
fn status_of(error: &anyhow::Error) -> Option<u16> {
    error.downcast_ref::<Status>().map(|s| s.status)
}

/// One page of `feed` from `since`.
async fn feed_page(settings: &Settings, feed: Feed, since: u64) -> Result<Page> {
    let path = match feed {
        Feed::Tenant => format!(
            "tenants/{}/principal-revocations/changes?since={since}",
            settings.tenant
        ),
        Feed::Cluster => format!("principal-revocations/changes?since={since}"),
    };
    let (status, text) = admin::get_v1(settings, &path).await?;
    if status != 200 {
        return Err(Status { path, status, text }.into());
    }
    serde_json::from_str(&text).with_context(|| format!("reading GET /v1/{path}"))
}

/// The tenant's grants and role assignments, every one, as `rbac.view` over
/// the tenant lists them.
async fn rules(settings: &Settings) -> Result<(Vec<Grant>, Vec<Assignment>)> {
    let get = |what: &'static str| async move {
        let path = format!("tenants/{}/rbac/{what}", settings.tenant);
        let (status, text) = admin::get_v1(settings, &path).await?;
        if status != 200 {
            return Err(anyhow::Error::from(Status { path, status, text }));
        }
        Ok((path, text))
    };
    let (path, policies) = get("policies").await?;
    let grants = serde_json::from_str(&policies).with_context(|| format!("reading {path}"))?;
    let (path, groupings) = get("groupings").await?;
    let assignments =
        serde_json::from_str(&groupings).with_context(|| format!("reading {path}"))?;
    Ok((grants, assignments))
}

#[cfg(test)]
mod tests;
