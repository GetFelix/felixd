//! The Felix grants each felixd role holds in a namespace, which `felixd init`
//! writes as RBAC policies. docs/design.md ("Grants") has the same table.
//!
//! Felix grants a stream by its name or every stream of a namespace, and
//! allows only. Nodes write every workload's streams, so they hold every
//! stream of the workload namespace, and the streams no node may write live
//! in the system namespace ([`names::system_namespace`]).
//!
//! Nodes also hold lease templates ([`lease_template`]), which grant nothing
//! by themselves: a broker mints the holder of a lease a token that may
//! publish only to that workload's streams, and holders write with it (#74).

use serde::{Deserialize, Serialize};

use crate::names;

/// A felixd principal's role, assigned to principals by an operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// `felixd agent`: runs workloads.
    Node,
    /// Admission's credential, held by a node that runs admission: the only
    /// writer of `sys.specs` and the only one that creates workload streams.
    Admission,
    /// `felixd run` through admission.
    Submitter,
    /// `felixd ps`, `check`, `replay` and `at`, and tools that only look,
    /// such as `fx why` (#452): reads every stream and cache but the chunk
    /// secret, writes nothing. It reads every workload's inputs, outputs and
    /// snapshots, so it is no status-only role.
    Viewer,
}

impl Role {
    pub const ALL: [Role; 4] = [Role::Node, Role::Admission, Role::Submitter, Role::Viewer];

    fn name(self) -> &'static str {
        match self {
            Role::Node => "node",
            Role::Admission => "admission",
            Role::Submitter => "submitter",
            Role::Viewer => "viewer",
        }
    }

    /// The RBAC subject of this role in `namespace`. Roles are per
    /// namespace, so a role in one grants nothing in another.
    pub fn subject(self, namespace: &str) -> String {
        format!("role:felixd.{namespace}.{}", self.name())
    }
}

/// One Felix RBAC rule, as the control plane's policy API takes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Policy {
    pub subject: String,
    pub object: String,
    pub action: String,
}

/// Every rule of every role in `namespace` of `tenant`.
pub fn policies(tenant: &str, namespace: &str) -> Vec<Policy> {
    Role::ALL
        .into_iter()
        .flat_map(|role| role_policies(role, tenant, namespace))
        .collect()
}

/// The rules of `role` in `namespace` of `tenant`.
pub fn role_policies(role: Role, tenant: &str, namespace: &str) -> Vec<Policy> {
    let sys = names::system_namespace(namespace);
    let stream = |ns: &str, name: &str| format!("stream:{tenant}/{ns}/{name}");
    let cache = |name: &str| format!("cache:{tenant}/{namespace}/{name}");
    let decisions = names::output_stream(names::ADMISSION);
    let rules: Vec<(&str, String)> = match role {
        // Reads every stream. Writes a workload's streams only with the
        // lease token minted for its claim, from the templates below (#74);
        // [`wide_publish_policies`] is the opt-in grant on all of them.
        Role::Node => [
            ("stream.subscribe", stream(namespace, "*")),
            ("stream.subscribe", stream(&sys, "*")),
            ("stream.publish", stream(&sys, names::FACTS)),
            ("cache.read", cache("*")),
            ("cache.write", cache(names::LEASES)),
            ("cache.write", cache(names::EPOCHS)),
            ("cache.write", cache(names::NODES)),
            // A holder folds its workload's outputs into its view. Felix
            // grants a lease token single keys and names caches whole, so
            // this is every view's keys (crate::views).
            ("cache.write", cache(names::VIEWS)),
            // A holder keeps its archived snapshots' chunks in the chunks
            // cache under keyed addresses (#77). Readers check each against
            // the sha256 its manifest names.
            ("cache.write", cache(names::CHUNKS)),
            // Not `workloads`: a failure stays on the output stream, and only
            // admission writes specs (#238). See [`retired_policies`].
        ]
        .into_iter()
        .chain(
            names::HELD_STREAM_KINDS
                .map(|kind| ("stream.publish", lease_template(tenant, namespace, kind))),
        )
        .collect(),
        Role::Admission => vec![
            ("stream.subscribe", stream(namespace, &decisions)),
            ("stream.subscribe", stream(&sys, names::SPECS)),
            ("stream.publish", stream(&sys, names::SPECS)),
            // Copying the tenant's revocations from Felix's feed, with the
            // grants and assignments that reached each principal (#394).
            ("stream.subscribe", stream(&sys, names::REVOCATIONS)),
            ("stream.publish", stream(&sys, names::REVOCATIONS)),
            // Copying the tenant's rules whenever they change, for admission
            // to decide what a requester may do (typed requests).
            ("stream.subscribe", stream(&sys, names::GRANTS)),
            ("stream.publish", stream(&sys, names::GRANTS)),
            // Handing both to admission, whose one input is sys.intake.
            ("stream.publish", stream(&sys, names::INTAKE)),
            ("rbac.view", format!("tenant:{tenant}")),
            ("cache.read", cache(names::MODULES)),
            // The chunks of a module stored with keyed addresses (#77).
            ("cache.read", cache(names::CHUNKS)),
            ("cache.read", cache(names::WORKLOADS)),
            ("cache.write", cache(names::WORKLOADS)),
            // Creating an accepted workload's streams, never a system one. Felix has
            // no create-only action, so it also covers deleting them.
            ("stream.manage", stream(namespace, "*")),
        ],
        Role::Submitter => vec![
            ("stream.publish", stream(&sys, names::INTAKE)),
            // Requests to the namespace's name service, as `fx bind` sends
            // them (#465). One rule per stream: a rule on `sys.*` would reach
            // `sys.specs`.
            (
                "stream.publish",
                stream(&sys, &names::system_input(names::NAME_SERVICE)),
            ),
            ("stream.subscribe", stream(&sys, names::SPECS)),
            ("stream.subscribe", stream(namespace, &decisions)),
            ("cache.write", cache(names::MODULES)),
            // Whether a module is in the cluster already, and its length, for
            // a start that names a module it doesn't upload (#468). Specs name
            // their modules' hashes, so a submitter can read every module of
            // the namespace. None holds a workload's state.
            ("cache.read", cache(names::MODULES)),
            // A large module's chunks, under addresses keyed with the
            // namespace's chunk secret (#77).
            ("cache.write", cache(names::CHUNKS)),
            ("cache.read", cache(names::SECRETS)),
            // Whether admission runs.
            ("cache.read", cache(names::WORKLOADS)),
        ],
        // Felix grants only allow, so the caches are named one by one to
        // leave out the chunk secret, which a wildcard would reach.
        Role::Viewer => [
            ("stream.subscribe", stream(namespace, "*")),
            ("stream.subscribe", stream(&sys, "*")),
        ]
        .into_iter()
        .chain(
            names::CACHES
                .into_iter()
                .filter(|name| *name != names::SECRETS)
                .map(|name| ("cache.read", cache(name))),
        )
        .collect(),
    };
    let subject = role.subject(namespace);
    rules
        .into_iter()
        .map(|(action, object)| Policy {
            subject: subject.clone(),
            object,
            action: action.to_owned(),
        })
        .collect()
}

/// The lease template for the held workload's stream of `kind`
/// ([`names::HELD_STREAM_KINDS`]): `stream:{tenant}/{namespace}/wl.{leases}.out`
/// for `out`. Felix fills `{leases}` with the key of the lease in cache
/// `leases` that a token is minted for, so it grants only through a lease
/// token, and only on that workload's stream.
pub fn lease_template(tenant: &str, namespace: &str, kind: &str) -> String {
    format!(
        "stream:{tenant}/{namespace}/wl.{{{}}}.{kind}",
        names::LEASES
    )
}

/// The node role's publish on every stream of the workload namespace, which
/// `felixd init --grant-wide-publish` writes and plain `init` does not. With
/// it a node writes any workload's streams with its own token, as before
/// lease tokens: needed with brokers that mint none, or leases too short to
/// carry one. Without it only a workload's holder, with its lease token,
/// writes the workload's streams, so a node cannot write a workload it does
/// not hold, and only the scheduler's holder writes `wl.scheduler.out`
/// (#229). Namespaces `init` set up before #74 hold it, and `init` takes
/// nothing back.
pub fn wide_publish_policies(tenant: &str, namespace: &str) -> Vec<Policy> {
    vec![Policy {
        subject: Role::Node.subject(namespace),
        object: format!("stream:{tenant}/{namespace}/*"),
        action: "stream.publish".to_owned(),
    }]
}

/// The rules one admission needs to decide for other namespaces (NineLives'
/// decision 0036): in each of `listed`, admission's role of `namespace` gets
/// what a namespace's own admission role has there (writing its specs and
/// workloads, making accepted workloads' streams), and that namespace's
/// nodes may read the decisions on `namespace`'s `wl.admission.out`, which
/// say which specs they may run. Nothing else crosses: the listed
/// namespace's own roles are its own init's.
pub fn across_policies(tenant: &str, namespace: &str, listed: &[String]) -> Vec<Policy> {
    let admission = Role::Admission.subject(namespace);
    let mut out = Vec::new();
    for other in listed {
        // Not the listed namespace's own decisions stream: it has none.
        let theirs = format!(
            "stream:{tenant}/{other}/{}",
            names::output_stream(names::ADMISSION)
        );
        out.extend(
            role_policies(Role::Admission, tenant, other)
                .into_iter()
                .filter(|p| p.object != theirs)
                .map(|p| Policy {
                    subject: admission.clone(),
                    ..p
                }),
        );
        out.push(reads_decisions(tenant, namespace, other));
    }
    out
}

/// The one rule of [`across_policies`] that a listed namespace's own role
/// holds: its nodes read `admitted_by`'s decisions.
fn reads_decisions(tenant: &str, admitted_by: &str, namespace: &str) -> Policy {
    Policy {
        subject: Role::Node.subject(namespace),
        object: format!(
            "stream:{tenant}/{admitted_by}/{}",
            names::output_stream(names::ADMISSION)
        ),
        action: "stream.subscribe".to_owned(),
    }
}

/// Grants `felixd init` writes only when asked.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Extras {
    /// `--grant-trim`: [`trim_policies`].
    pub trim: bool,
    /// `--grant-wide-publish`: [`wide_publish_policies`].
    pub wide_publish: bool,
    /// `--grant-driver <plugin>[=<controller>[/<view>]]`, once per plugin:
    /// [`driver_policies`], and [`driver_view_policies`] with a controller
    /// ([`DriverGrant::parse`]).
    pub drivers: Vec<String>,
    /// `--admission-for <ns>`, on admission's own namespace: the other
    /// namespaces its admission decides for ([`across_policies`]).
    pub admission_for: Vec<String>,
    /// On a namespace `--admission-for` lists, the namespace whose admission
    /// decides for it: its nodes read that admission's decisions.
    pub admitted_by: Option<String>,
}

/// Why a plugin name cannot name a driver role: it must be a Felix
/// identifier with no `.`, since a host claim's key `<host>.<plugin>` splits
/// at its last `.` and a role name holds no dot.
pub fn validate_plugin(plugin: &str) -> Result<(), String> {
    let ok = !plugin.is_empty()
        && plugin.len() <= names::MAX_ID_LEN
        && plugin.as_bytes()[0].is_ascii_alphanumeric()
        && plugin
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if ok {
        Ok(())
    } else {
        Err(format!(
            "plugin {plugin:?} is not 1 to {} letters, digits, '-' and '_', starting with a letter or digit",
            names::MAX_ID_LEN
        ))
    }
}

/// The stream every host's driver of `plugin` writes its events to, keyed
/// by resource. One per plugin, not per host: a controller's inputs are fixed
/// once it has output, so a stream per host could not reach a machine that
/// joins later. The broker records each event's publisher, the host's driver
/// principal, and the controller checks it.
pub fn driver_events(plugin: &str) -> String {
    format!("obs.{plugin}")
}

/// What `felixd init --grant-driver` grants one plugin's drivers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DriverGrant {
    pub plugin: String,
    /// The workload whose view the drivers read their desired entries from,
    /// and that view's output name. `None` reads cache `desired`.
    pub view: Option<(String, String)>,
}

/// The output name a controller's view of desired state has unless the flag
/// names another.
pub const DESIRED_VIEW: &str = "desired";

impl DriverGrant {
    /// `<plugin>`, `<plugin>=<controller>` (view [`DESIRED_VIEW`]) or
    /// `<plugin>=<controller>/<view>`.
    pub fn parse(flag: &str) -> Result<DriverGrant, String> {
        let (plugin, view) = match flag.split_once('=') {
            None => (flag, None),
            Some((plugin, place)) => {
                let (controller, view) = place.split_once('/').unwrap_or((place, DESIRED_VIEW));
                names::validate_id(controller).map_err(|_| {
                    format!("controller {controller:?} in {flag:?} is not a workload id")
                })?;
                crate::output::validate_name(view)
                    .map_err(|_| format!("view {view:?} in {flag:?} is not an output name"))?;
                (plugin, Some((controller.to_owned(), view.to_owned())))
            }
        };
        validate_plugin(plugin)?;
        Ok(DriverGrant {
            plugin: plugin.to_owned(),
            view,
        })
    }
}

/// The rules of `plugin`'s drivers that read their desired entries from
/// workload `controller`'s view named `view`: read the plugin's keys of that
/// view in cache `views`, and the controller's output stream, which a driver
/// reads an entry's output from when the payload is too large for the cache,
/// and checks an entry against before a step it can't undo
/// (crate::views: every node can write the cache, only the holder the
/// stream).
pub fn driver_view_policies(
    tenant: &str,
    namespace: &str,
    plugin: &str,
    controller: &str,
    view: &str,
) -> Vec<Policy> {
    let subject = driver_subject(namespace, plugin);
    [
        (
            "cache.read",
            format!(
                "cache:{tenant}/{namespace}/{}/{}{plugin}.*",
                names::VIEWS,
                crate::views::prefix(controller, view)
            ),
        ),
        (
            "stream.subscribe",
            format!(
                "stream:{tenant}/{namespace}/{}",
                names::output_stream(controller)
            ),
        ),
    ]
    .into_iter()
    .map(|(action, object)| Policy {
        subject: subject.clone(),
        object,
        action: action.to_owned(),
    })
    .collect()
}

/// Whether `policy` is one of [`driver_view_policies`] for `plugin` and some
/// controller and view: `audit` knows the roles, not which controller each
/// plugin was granted.
fn is_driver_view_policy(tenant: &str, namespace: &str, plugin: &str, policy: &Policy) -> bool {
    let views = format!("cache:{tenant}/{namespace}/{}/", names::VIEWS);
    let streams = format!("stream:{tenant}/{namespace}/");
    match policy.action.as_str() {
        "cache.read" => policy
            .object
            .strip_prefix(&views)
            .and_then(|rest| rest.strip_suffix(&format!("/{plugin}.*")))
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(controller, view)| {
                names::validate_id(controller).is_ok() && crate::output::validate_name(view).is_ok()
            }),
        "stream.subscribe" => policy
            .object
            .strip_prefix(&streams)
            .and_then(|rest| rest.strip_prefix("wl."))
            .and_then(|rest| rest.strip_suffix(".out"))
            .is_some_and(|controller| names::validate_id(controller).is_ok()),
        _ => false,
    }
}

/// Driver rules an earlier `felixd init --grant-driver` wrote and this one no
/// longer does: the host claim's template for `obs.<host>.<plugin>`, from
/// before events moved to one stream per plugin. Holding it is fine.
fn retired_driver_policies(tenant: &str, namespace: &str, plugin: &str) -> Vec<Policy> {
    vec![Policy {
        subject: driver_subject(namespace, plugin),
        object: format!(
            "stream:{tenant}/{namespace}/obs.{{{}}}",
            names::DRIVER_HOSTS
        ),
        action: "stream.publish".to_owned(),
    }]
}

/// The role of `plugin`'s drivers in `namespace`.
pub fn driver_subject(namespace: &str, plugin: &str) -> String {
    format!("role:felixd.{namespace}.driver-{plugin}")
}

/// The rules of `plugin`'s drivers, which `felixd init --grant-driver
/// <plugin>` writes for role [`driver_subject`]: read and write the plugin's
/// keys in the resource claim caches, `<plugin>.*`, and no other plugin's;
/// read `driver-hosts` and `observed`; and the lease templates through which
/// a host claim's token publishes to and reads `drv.<host>.<plugin>.actions`,
/// and a resource claim's token writes its entry in `observed`; and publish
/// to the plugin's event stream, [`driver_events`]. A template grants
/// nothing by itself, and
/// what a host's driver may claim in `driver-hosts` is its own key alone,
/// granted to its principal ([`driver_host_policies`]).
pub fn driver_policies(tenant: &str, namespace: &str, plugin: &str) -> Vec<Policy> {
    let cache = |name: &str| format!("cache:{tenant}/{namespace}/{name}");
    let host = |kind: &str| {
        format!(
            "stream:{tenant}/{namespace}/{kind}.{{{}}}.actions",
            names::DRIVER_HOSTS
        )
    };
    let mut rules: Vec<(&str, String)> = [names::DRIVER_LEASES, names::DRIVER_EPOCHS]
        .into_iter()
        .flat_map(|name| {
            let keys = format!("{}/{plugin}.*", cache(name));
            [("cache.read", keys.clone()), ("cache.write", keys)]
        })
        .collect();
    rules.extend([
        ("cache.read", cache(names::DRIVER_HOSTS)),
        (
            "cache.read",
            format!("{}/{plugin}.*", cache(names::DESIRED)),
        ),
        ("stream.publish", host("drv")),
        ("stream.subscribe", host("drv")),
        (
            "stream.publish",
            format!("stream:{tenant}/{namespace}/{}", driver_events(plugin)),
        ),
        ("cache.read", cache(names::OBSERVED)),
        (
            "cache.write",
            format!("{}/{{{}}}", cache(names::OBSERVED), names::DRIVER_LEASES),
        ),
    ]);
    let subject = driver_subject(namespace, plugin);
    rules
        .into_iter()
        .map(|(action, object)| Policy {
            subject: subject.clone(),
            object,
            action: action.to_owned(),
        })
        .collect()
}

/// The rules of the driver principal `principal` of `plugin` on `host`: its
/// own host claim, `<host>.<plugin>`, in `driver-hosts` and
/// `driver-host-epochs`, and no other host's. Written by whoever makes the
/// principal when the plugin is installed on the host, as `felixd init`
/// knows no hosts. With [`driver_policies`] through the plugin's role, its
/// host claim's token reaches that host's action log and events alone.
///
/// Refuses a host or plugin that is not plain names: each goes into an
/// object as it is, where a `*` would grant every host's key.
pub fn driver_host_policies(
    tenant: &str,
    namespace: &str,
    principal: &str,
    host: &str,
    plugin: &str,
) -> Result<Vec<Policy>, String> {
    validate_plugin(plugin)?;
    let label = |label: &str| {
        !label.is_empty()
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    };
    if !host.split('.').all(label) {
        return Err(format!(
            "host {host:?} is not letters, digits, '-' and '_', in parts separated by '.'"
        ));
    }
    Ok([names::DRIVER_HOSTS, names::DRIVER_HOST_EPOCHS]
        .into_iter()
        .flat_map(|name| {
            let key = format!("cache:{tenant}/{namespace}/{name}/{host}.{plugin}");
            ["cache.read", "cache.write"].map(|action| Policy {
                subject: principal.to_owned(),
                object: key.clone(),
                action: action.to_owned(),
            })
        })
        .collect())
}

/// The plugin a felixd subject names a driver role of, if it does.
fn driver_plugin<'a>(namespace: &str, subject: &'a str) -> Option<&'a str> {
    subject.strip_prefix(&format!("role:felixd.{namespace}.driver-"))
}

/// The node role's grants to delete history under `keep_snapshots`, which
/// `felixd init --grant-trim` writes and plain `init` does not: `stream.trim`
/// on the workload namespace, and on `sys.facts` by exact name (a grant on
/// `sys.*` would reach `sys.specs`). Felix grants by name or the whole
/// namespace, so the first lets a node's credential trim any stream in the
/// namespace, inputs and other workloads' outputs included, and a trim cannot
/// be undone.
pub fn trim_policies(tenant: &str, namespace: &str) -> Vec<Policy> {
    let sys = names::system_namespace(namespace);
    [
        format!("stream:{tenant}/{namespace}/*"),
        format!("stream:{tenant}/{sys}/{}", names::FACTS),
    ]
    .into_iter()
    .map(|object| Policy {
        subject: Role::Node.subject(namespace),
        object,
        action: "stream.trim".to_owned(),
    })
    .collect()
}

/// Rules `felixd init` wrote before and writes no longer: the node role's
/// write on `workloads`, with which builds before #238 marked a workload
/// failed. A namespace that holds it keeps it, since `init` takes nothing
/// back and an older node still in the cluster needs it: without it, such a
/// node that finds a failure retries the write for as long as it holds the
/// lease. Once every node runs #238 or later, an operator removes it with the
/// control plane's RBAC API.
pub fn retired_policies(tenant: &str, namespace: &str) -> Vec<Policy> {
    vec![Policy {
        subject: Role::Node.subject(namespace),
        object: format!("cache:{tenant}/{namespace}/{}", names::WORKLOADS),
        action: "cache.write".to_owned(),
    }]
}

/// One role assignment, as the control plane's grouping API has it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grouping {
    pub user: String,
    pub role: String,
}

/// Whether `subject` is a felixd role of `namespace`, a known one or not.
/// Role names have no dot, so `role:felixd.a.b.node` is a role of namespace
/// `a.b`, not an unknown role of `a`.
fn is_felixd_subject(namespace: &str, subject: &str) -> bool {
    subject
        .strip_prefix(&format!("role:felixd.{namespace}."))
        .is_some_and(|name| !name.contains('.'))
}

/// Checks what the control plane holds for `namespace` against
/// [`policies`] and returns the rules still missing, plus [`trim_policies`]
/// and [`wide_publish_policies`] when `extras` asks for them. Holding either
/// is fine either way: `init` without the flag does not take them back. So
/// is holding [`retired_policies`], which `init` no longer writes. Any other rule under a felixd
/// role that is not in [`policies`] (a wider one, or another role) is an
/// error, and so is any grouping that makes a felixd role inherit another
/// role, or gives one principal two of the roles: the roles' separation
/// holds only if nothing else adds to them.
pub fn audit(
    tenant: &str,
    namespace: &str,
    held: &[Policy],
    groupings: &[Grouping],
    extras: Extras,
) -> Result<Vec<Policy>, String> {
    let mut wanted = policies(tenant, namespace);
    wanted.extend(across_policies(tenant, namespace, &extras.admission_for));
    if let Some(by) = &extras.admitted_by {
        wanted.push(reads_decisions(tenant, by, namespace));
    }
    let trim = trim_policies(tenant, namespace);
    let wide = wide_publish_policies(tenant, namespace);
    let retired = retired_policies(tenant, namespace);
    let driver_holds = |policy: &Policy| {
        driver_plugin(namespace, &policy.subject)
            .filter(|plugin| validate_plugin(plugin).is_ok())
            .is_some_and(|plugin| {
                driver_policies(tenant, namespace, plugin).contains(policy)
                    || retired_driver_policies(tenant, namespace, plugin).contains(policy)
                    || is_driver_view_policy(tenant, namespace, plugin, policy)
            })
    };
    for policy in held {
        if is_felixd_subject(namespace, &policy.subject)
            && !wanted.contains(policy)
            && !trim.contains(policy)
            && !wide.contains(policy)
            && !retired.contains(policy)
            && !driver_holds(policy)
        {
            return Err(format!(
                "{} holds {} on {}, which felixd does not grant it",
                policy.subject, policy.action, policy.object
            ));
        }
    }
    let roles: Vec<String> = Role::ALL.iter().map(|r| r.subject(namespace)).collect();
    let is_role = |role: &str| {
        roles.iter().any(|r| r == role)
            || driver_plugin(namespace, role).is_some_and(|p| validate_plugin(p).is_ok())
    };
    for grouping in groupings {
        if is_felixd_subject(namespace, &grouping.user) {
            return Err(format!(
                "{} is assigned to {}; a felixd role must not inherit another",
                grouping.user, grouping.role
            ));
        }
        if is_felixd_subject(namespace, &grouping.role) && !is_role(&grouping.role) {
            return Err(format!(
                "{} is assigned to {}, which is not a felixd role",
                grouping.user, grouping.role
            ));
        }
    }
    for (i, grouping) in groupings.iter().enumerate() {
        let felixd = |g: &Grouping| is_role(&g.role);
        if felixd(grouping)
            && groupings[..i]
                .iter()
                .any(|other| other.user == grouping.user && felixd(other) && other != grouping)
        {
            return Err(format!(
                "{} holds more than one felixd role in {namespace}; node and admission must be different principals",
                grouping.user
            ));
        }
    }
    if extras.wide_publish {
        wanted.extend(wide);
    }

    if extras.trim {
        wanted.extend(trim);
    }
    for flag in &extras.drivers {
        let grant = DriverGrant::parse(flag)?;
        wanted.extend(driver_policies(tenant, namespace, &grant.plugin));
        if let Some((controller, view)) = &grant.view {
            wanted.extend(driver_view_policies(
                tenant,
                namespace,
                &grant.plugin,
                controller,
                view,
            ));
        }
    }
    Ok(wanted.into_iter().filter(|p| !held.contains(p)).collect())
}

#[cfg(test)]
mod tests;
