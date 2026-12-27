//! The control plane's REST API. `felixd run` and `felixd init` use it, and a
//! node only with admission's credential, to create an accepted workload's
//! streams.

use anyhow::{Context, Result, bail};
use felixd_core::grants::{self, Extras, Grouping, Policy};
use felixd_core::names;
use serde_json::{Value, json};

use crate::felix::Felix;
use crate::settings::Settings;

/// How a stream or cache is replicated.
#[derive(Clone, Copy, Debug)]
pub struct StreamKind {
    pub replication_factor: u32,
}

impl StreamKind {
    /// `Quorum` with more than one replica, so an acknowledged write survives
    /// the loss of its leader. `Leader` otherwise.
    fn consistency(self) -> &'static str {
        if self.replication_factor > 1 {
            "Quorum"
        } else {
            "Leader"
        }
    }
}

/// Creates the namespace and its system namespace, if they do not exist.
pub async fn ensure_namespace(settings: &Settings) -> Result<()> {
    names::validate_namespace(&settings.namespace)?;
    for namespace in [
        settings.namespace.clone(),
        names::system_namespace(&settings.namespace),
    ] {
        let body = json!({"namespace": namespace, "display_name": namespace});
        let (status, text) = call(settings, "POST", "namespaces", Some(body)).await?;
        // A namespace is never refused for reusing a name, so a 409 is only
        // ever "already exists".
        if !(200..=299).contains(&status) && status != 409 {
            bail!("creating namespace {namespace} failed with HTTP {status}: {text}");
        }
    }
    Ok(())
}

/// Creates what a namespace that runs workloads needs before anything is
/// recorded there, as far as it does not exist yet: the namespace, the
/// caches and `sys.specs` and `sys.facts`. Its own admission's streams are
/// [`felixd init`]'s; a namespace whose workloads another namespace's
/// admission decides (NineLives' decision 0036) has no others.
///
/// [`felixd init`]: https://github.com/GetFelix/felixd/blob/main/docs/operating.md
pub async fn ensure_workload_namespace(settings: &Settings, kind: StreamKind) -> Result<()> {
    ensure_namespace(settings).await?;
    for cache in [
        names::WORKLOADS,
        names::MODULES,
        names::CHUNKS,
        names::LEASES,
        names::EPOCHS,
        names::NODES,
        names::DRAINS,
        names::VIEWS,
    ] {
        ensure_cache(settings, cache, kind).await?;
    }
    ensure_stream(settings, names::SPECS, kind).await?;
    // The scheduler's other input. Nodes append to it only while one runs.
    ensure_stream(settings, names::FACTS, kind).await
}

/// Creates a single-shard durable stream, if it does not exist. Fails when the
/// control plane refuses the create, as it does for the name of a deleted
/// stream before the cluster has finalized stream incarnations.
pub async fn ensure_stream(settings: &Settings, stream: &str, kind: StreamKind) -> Result<()> {
    let body = json!({
        "stream": stream,
        "kind": "Stream",
        "shards": 1,
        "replication_factor": kind.replication_factor,
        "retention": {"max_age_seconds": null, "max_size_bytes": null},
        "consistency": kind.consistency(),
        "delivery": "AtLeastOnce",
        "durable": true,
    });
    let namespace = names::namespace_of(&settings.namespace, stream);
    create(
        settings,
        &format!("namespaces/{namespace}/streams"),
        stream,
        body,
    )
    .await
}

/// Creates a cache, if it does not exist. An existing cache keeps the
/// replication it was created with. Fails when the control plane refuses the
/// create, as [`ensure_stream`] does.
pub async fn ensure_cache(settings: &Settings, cache: &str, kind: StreamKind) -> Result<()> {
    let body = json!({
        "cache": cache,
        "display_name": cache,
        "replication_factor": kind.replication_factor,
        "consistency": kind.consistency(),
    });
    let namespace = &settings.namespace;
    create(
        settings,
        &format!("namespaces/{namespace}/caches"),
        cache,
        body,
    )
    .await
}

/// Makes the namespace's chunk secret, once (#77): 32 random bytes in the
/// `secrets` cache, which only the node and submitter roles read, and the
/// `chunks` cache its addresses key. A secret already there is kept, so
/// `init` again changes no address. Returns whether it made one.
pub async fn ensure_chunk_secret(
    settings: &Settings,
    felix: &Felix,
    kind: StreamKind,
) -> Result<bool> {
    ensure_cache(settings, names::CHUNKS, kind).await?;
    ensure_cache(settings, names::SECRETS, kind).await?;
    // Waits until the cache is served, so the write below is not refused
    // for a cache the broker has not loaded.
    if felix
        .cache_get(names::SECRETS, names::CHUNK_SECRET)
        .await?
        .is_some()
    {
        return Ok(false);
    }
    let mut bytes = [0u8; felixd_core::keyed::SECRET_BYTES];
    getrandom::fill(&mut bytes)
        .map_err(|e| anyhow::anyhow!("no random bytes for the chunk secret: {e}"))?;
    let secret = felixd_core::keyed::Secret::new(bytes);
    let written = felix
        .cache_put_if(
            names::SECRETS,
            names::CHUNK_SECRET,
            bytes::Bytes::copy_from_slice(secret.stored()),
            None,
            felix_client::CacheCondition::Absent,
        )
        .await?;
    // Another `init` made one first: that one stands.
    Ok(written.applied)
}

/// Whether the namespace has `cache`, asked of the control plane, which
/// answers not found for a cache, or a namespace, it has never created. A
/// broker answers a read of a cache it has not synced the same way, so it
/// cannot rule one out. A reply that is neither is an error.
pub async fn cache_exists(settings: &Settings, cache: &str) -> Result<bool> {
    let path = format!("namespaces/{}/caches/{cache}", settings.namespace);
    let (status, text) = call(settings, "GET", &path, None).await?;
    match status {
        200 => Ok(true),
        404 => Ok(false),
        _ => bail!("looking for {path} failed with HTTP {status}: {text}"),
    }
}

/// The principals the control plane assigns to admission's role in this
/// namespace: those admission takes the tenant's rules and revocations from
/// on `sys.intake` (docs/proposals/typed-requests.md). Sorted.
pub async fn admission_principals(settings: &Settings) -> Result<Vec<String>> {
    let groupings: Vec<Grouping> = list(settings, "rbac/groupings").await?;
    let role = grants::Role::Admission.subject(&settings.namespace);
    let mut principals: Vec<String> = groupings
        .into_iter()
        .filter(|g| g.role == role)
        .map(|g| g.user)
        .collect();
    principals.sort();
    principals.dedup();
    Ok(principals)
}

/// Writes every rule of [`grants::policies`] the control plane does not hold,
/// and the node's [`grants::trim_policies`] and
/// [`grants::wide_publish_policies`] when `extras` asks, so running it again
/// writes nothing. It first lists every rule and role assignment and
/// refuses, writing nothing, when a felixd role holds more than
/// [`grants::policies`] and the opt-in rules give it or one principal holds
/// two roles ([`grants::audit`]). Opt-in rules already held stay when not
/// asked for, with a warning, and so does the node's retired write on
/// `workloads` ([`grants::retired_policies`]), with a note. Needs `rbac.view` over the whole tenant, because a
/// scope-filtered listing could hide the rule that breaks the roles apart; a
/// token with less is refused. Also needs `rbac.policy.manage`. Assigning
/// principals to the roles is left to an operator.
pub async fn ensure_grants(settings: &Settings, extras: Extras) -> Result<()> {
    names::validate_namespace(&settings.namespace)?;
    require_tenant_view(settings)?;
    let held: Vec<Policy> = list(settings, "rbac/policies").await?;
    let groupings: Vec<Grouping> = list(settings, "rbac/groupings").await?;
    let missing = grants::audit(
        &settings.tenant,
        &settings.namespace,
        &held,
        &groupings,
        extras.clone(),
    )
    .map_err(|why| anyhow::anyhow!("refusing to continue: {why}"))?;
    let trims = grants::trim_policies(&settings.tenant, &settings.namespace);
    if !extras.trim && held.iter().any(|p| trims.contains(p)) {
        eprintln!(
            "warning: nodes of {} can still delete history: the node role keeps a stream.trim \
             rule. Remove {} through the control plane's RBAC API to turn deletion off",
            settings.namespace,
            if held.iter().filter(|p| trims.contains(p)).count() > 1 {
                "them"
            } else {
                "it"
            }
        );
    }
    let wide = grants::wide_publish_policies(&settings.tenant, &settings.namespace);
    if !extras.wide_publish && held.iter().any(|p| wide.contains(p)) {
        eprintln!(
            "warning: nodes of {} can still write any workload's streams with their own token: \
             the node role keeps publish on every stream of the namespace. Once the brokers mint \
             lease tokens and every node runs with --lease-ttl-ms of 3000 or more, remove that \
             rule through the control plane's RBAC API, so that only a workload's holder writes it",
            settings.namespace
        );
    }
    let retired = grants::retired_policies(&settings.tenant, &settings.namespace);
    if held.iter().any(|p| retired.contains(p)) {
        eprintln!(
            "note: nodes of {} can still write workloads, which builds before #238 needed to \
             mark a workload failed. Once every node runs this build or later, remove that \
             rule through the control plane's RBAC API",
            settings.namespace
        );
    }
    for policy in missing {
        let body = serde_json::to_value(&policy)?;
        let (status, text) = call(settings, "POST", "rbac/policies", Some(body)).await?;
        if !(200..=299).contains(&status) {
            bail!(
                "granting {} {} to {} failed with HTTP {status}: {text}",
                policy.action,
                policy.object,
                policy.subject
            );
        }
    }
    Ok(())
}

/// The system streams that exist in the workload namespace itself, where they
/// lived before they moved to the system namespace. Asks the control plane,
/// not a broker: a broker answers "unassigned" for a stream it has never
/// heard of and "not found" for one it has not synced yet, so it can neither
/// confirm nor rule one out. A reply that is neither found nor not found
/// is an error, never "absent".
pub async fn legacy_system_streams(settings: &Settings) -> Result<Vec<String>> {
    let mut found = Vec::new();
    for stream in names::LEGACY_SYSTEM_STREAMS {
        let path = format!("namespaces/{}/streams/{stream}", settings.namespace);
        let (status, text) = call(settings, "GET", &path, None).await?;
        match status {
            200 => found.push(format!("{}/{stream}", settings.namespace)),
            404 => {}
            _ => bail!("looking for {path} failed with HTTP {status}: {text}"),
        }
    }
    Ok(found)
}

/// Fails when [`legacy_system_streams`] finds any. A node's publish grant on
/// every workload stream still reaches the old ones, so nothing may start
/// while one exists.
pub async fn refuse_legacy_streams(settings: &Settings) -> Result<()> {
    let found = legacy_system_streams(settings).await?;
    if found.is_empty() {
        return Ok(());
    }
    bail!(
        "{} still exist in namespace {}: the sys.* streams moved to {}, and a node's \
         publish grant on every stream of {} still reaches the old ones. Migrate first: \
         see docs/design.md, Migrating the system streams",
        found.join(", "),
        settings.namespace,
        names::system_namespace(&settings.namespace),
        settings.namespace
    )
}

/// Lists a control plane collection, unpaged.
async fn list<T: serde::de::DeserializeOwned>(settings: &Settings, path: &str) -> Result<Vec<T>> {
    let (status, text) = call(settings, "GET", path, None).await?;
    if status != 200 {
        bail!("listing {path} failed with HTTP {status}: {text}");
    }
    serde_json::from_str(&text).with_context(|| format!("the control plane's {path} listing"))
}

/// Refuses a control plane token that does not carry `rbac.view` over the
/// whole tenant. The control plane filters its policy listing to the caller's
/// scope, so with a narrower token the audit would be reading a partial list.
/// A token that cannot be read is refused too.
fn require_tenant_view(settings: &Settings) -> Result<()> {
    let token = settings
        .controlplane_token
        .as_ref()
        .context("a control plane token is needed to create streams, caches and grants")?;
    if view_is_tenant_wide(token.current().expose(), &settings.tenant) {
        return Ok(());
    }
    bail!(
        "the control plane token must carry rbac.view over tenant:{}, not a narrower scope: \
         the policy listing is filtered to the caller's scope, and a partial listing cannot \
         show whether a felixd role holds more than it should",
        settings.tenant
    )
}

/// Whether the JWT's `perms` claim holds `rbac.view` over `tenant:{tenant}`.
/// The signature is not checked: the control plane does that, and a forged
/// claim only makes the audit read a listing it would filter anyway.
fn view_is_tenant_wide(token: &str, tenant: &str) -> bool {
    use base64::Engine as _;
    let Some(payload) = token.split('.').nth(1) else {
        return false;
    };
    let Ok(bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload) else {
        return false;
    };
    let Ok(claims) = serde_json::from_slice::<Value>(&bytes) else {
        return false;
    };
    let wanted = format!("rbac.view:tenant:{tenant}");
    claims["perms"]
        .as_array()
        .is_some_and(|perms| perms.iter().any(|p| p.as_str() == Some(wanted.as_str())))
}

/// POSTs `body` to the collection at `/v1/tenants/{tenant}/{collection}` and
/// accepts a 409 only if `name` is there afterwards. Felix answers 409 both
/// when the resource exists with other settings and when a create reuses a
/// deleted name before the cluster has finalized incarnations, and only the
/// first leaves something to use.
///
/// A 409 that says the resource already exists is trusted: every `felixd run`
/// gets one for the shared system streams and caches, and reading each back
/// put thousands of requests on the control plane at scale. The one gap is a
/// control plane that answers it for a resource it then cannot find, such as
/// a delete racing the create. Any other 409 is read back, so an unfamiliar
/// wording is never taken for success.
async fn create(settings: &Settings, collection: &str, name: &str, body: Value) -> Result<()> {
    let (status, text) = call(settings, "POST", collection, Some(body)).await?;
    match status {
        200..=299 => Ok(()),
        409 if says_already_exists(&text) => Ok(()),
        409 => {
            let path = format!("{collection}/{name}");
            match call(settings, "GET", &path, None).await?.0 {
                200 => Ok(()),
                404 => bail!("creating {path} was refused with HTTP 409: {text}"),
                other => bail!(
                    "creating {path} was refused with HTTP 409: {text}; reading it back \
                     failed with HTTP {other}"
                ),
            }
        }
        _ => bail!("creating {collection}/{name} failed with HTTP {status}: {text}"),
    }
}

/// Whether a 409 body is Felix's "already exists" answer. The refusal of a
/// deleted name never reads this way, but is excluded by its own words too.
fn says_already_exists(body: &str) -> bool {
    let message = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v["message"].as_str().map(str::to_owned))
        .unwrap_or_default();
    message.contains("already exists") && !message.contains("was deleted")
}

/// Calls `/v1/tenants/{tenant}/{path}` with the control plane token, and
/// returns the status and body.
async fn call(
    settings: &Settings,
    method: &'static str,
    path: &str,
    body: Option<Value>,
) -> Result<(u16, String)> {
    call_v1(
        settings,
        method,
        &format!("tenants/{}/{path}", settings.tenant),
        body,
    )
    .await
}

/// A `GET` of `path` under the control plane's `/v1/`, with the control
/// plane token: the answer's status and body.
pub(crate) async fn get_v1(settings: &Settings, path: &str) -> Result<(u16, String)> {
    call_v1(settings, "GET", path, None).await
}

async fn call_v1(
    settings: &Settings,
    method: &'static str,
    path: &str,
    body: Option<Value>,
) -> Result<(u16, String)> {
    let token = settings
        .controlplane_token
        .as_ref()
        .context("a control plane token is needed to create streams, caches and grants")?
        .current();
    let authorization = format!("Bearer {}", token.expose());
    let url = format!(
        "{}/v1/{path}",
        settings.controlplane_url.trim_end_matches('/'),
    );
    let agent = settings.controlplane_tls.agent()?;
    tokio::task::spawn_blocking(move || -> Result<(u16, String)> {
        let sent = match body {
            Some(body) => agent
                .post(&url)
                .header("Authorization", &authorization)
                .send_json(&body),
            None => agent
                .get(&url)
                .header("Authorization", &authorization)
                .call(),
        };
        let mut response = sent.with_context(|| format!("{method} {url}"))?;
        let text = response.body_mut().read_to_string().unwrap_or_default();
        Ok((response.status().as_u16(), text))
    })
    .await?
}

#[cfg(test)]
mod tests;
