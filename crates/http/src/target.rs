//! What a call goes to: a URL with no user, query or fragment, read here
//! byte for byte, so the path sent is the path the spec's name was checked
//! against (#454), with nothing resolved or re-encoded on the way.

use std::net::{IpAddr, Ipv6Addr};

use anyhow::{Result, bail, ensure};

/// A target, split.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    /// `https`, or `http` for a plain target.
    pub tls: bool,
    pub host: Host,
    pub port: u16,
    /// The authority as written, for the `host` header.
    pub authority: String,
    /// From the first `/`, or `/` when the target has none.
    pub path: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Host {
    Name(String),
    Ip(IpAddr),
}

impl Host {
    /// The name TLS checks the certificate against.
    pub fn server_name(&self) -> String {
        match self {
            Host::Name(name) => name.clone(),
            Host::Ip(ip) => ip.to_string(),
        }
    }
}

impl Target {
    /// Reads a call's target.
    pub fn parse(text: &str) -> Result<Target> {
        ensure!(
            text.len() <= 2048 && text.bytes().all(|b| b.is_ascii_graphic()),
            "a target is printable ASCII"
        );
        let (tls, rest) = if let Some(rest) = text.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = text.strip_prefix("http://") {
            (false, rest)
        } else {
            bail!("a target is an http or https URL");
        };
        let (authority, path) = match rest.find('/') {
            Some(at) => (&rest[..at], &rest[at..]),
            None => (rest, "/"),
        };
        ensure!(
            !path.contains(['?', '#']),
            "a target has no query or fragment"
        );
        ensure!(!authority.contains('@'), "a target has no user");
        let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
            let (ip, after) = rest
                .split_once(']')
                .ok_or_else(|| anyhow::anyhow!("an IPv6 address is closed by ]"))?;
            let ip: Ipv6Addr = ip.parse()?;
            (Host::Ip(IpAddr::V6(ip)), after)
        } else {
            let end = authority.find(':').unwrap_or(authority.len());
            let name = &authority[..end];
            ensure!(
                !name.is_empty()
                    && name.len() <= 253
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
                    && !name.starts_with(['.', '-']),
                "{name:?} is not a host name"
            );
            let host = match name.parse::<std::net::Ipv4Addr>() {
                Ok(ip) => Host::Ip(IpAddr::V4(ip)),
                Err(_) => Host::Name(name.to_ascii_lowercase()),
            };
            (host, &authority[end..])
        };
        let port = match port {
            "" => {
                if tls {
                    443
                } else {
                    80
                }
            }
            port => port
                .strip_prefix(':')
                .filter(|p| !p.is_empty() && p.len() <= 5 && p.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|p| p.parse().ok())
                .filter(|p| *p > 0)
                .ok_or_else(|| anyhow::anyhow!("{port:?} is not a port"))?,
        };
        Ok(Target {
            tls,
            host,
            port,
            authority: authority.to_owned(),
            path: path.to_owned(),
        })
    }

    /// Reads a target a configuration names, which may end in `/` to cover
    /// what lies below.
    pub fn parse_prefix(text: &str) -> Result<Target> {
        let target = Target::parse(text)?;
        ensure!(
            text.split_once("://")
                .is_some_and(|(_, rest)| rest.contains('/')),
            "{text:?} names no path; end it in / to cover a whole host"
        );
        Ok(target)
    }

    /// The host and port, which the limit on calls to one target counts by.
    pub fn place(&self) -> String {
        format!("{}:{}", self.host.server_name(), self.port)
    }
}

/// Whether `prefix` covers `target`: it is the same, or it ends in `/` and
/// `target` lies below it, as a name's binding does (#454).
pub fn covers(prefix: &str, target: &str) -> bool {
    prefix == target || (prefix.ends_with('/') && target.starts_with(prefix))
}

/// Whether `name` is a header name: an HTTP token.
pub fn is_token(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_target_is_split_as_written() {
        let t = Target::parse("https://models.example/v1/chat").unwrap();
        assert!(t.tls);
        assert_eq!(t.host, Host::Name("models.example".into()));
        assert_eq!((t.port, t.path.as_str()), (443, "/v1/chat"));
        let t = Target::parse("http://[::1]:8080").unwrap();
        assert_eq!(t.host, Host::Ip("::1".parse().unwrap()));
        assert_eq!(
            (t.port, t.path.as_str(), t.authority.as_str()),
            (8080, "/", "[::1]:8080")
        );
        let t = Target::parse("https://10.0.0.5/a/%2e%2e/b").unwrap();
        assert_eq!(t.host, Host::Ip("10.0.0.5".parse().unwrap()));
        assert_eq!(t.path, "/a/%2e%2e/b", "nothing is resolved or re-encoded");
    }

    #[test]
    fn what_a_url_parser_reads_another_way_is_refused() {
        for bad in [
            "ftp://x/",
            "https:/x/",
            "https://user@x/",
            "https://x/a?b",
            "https://x/a#b",
            "https://x:0/",
            "https://x:99999/",
            "https://x:/",
            "https://.x/",
            "https://x y/",
            "https://[::1/",
            "https:///a",
        ] {
            assert!(Target::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_prefix_covers_itself_and_what_lies_below_a_slash() {
        assert!(covers("https://a/v1/", "https://a/v1/x"));
        assert!(covers("https://a/v1", "https://a/v1"));
        assert!(!covers("https://a/v1", "https://a/v1x"));
        assert!(!covers("https://a/v1/", "https://a/v2/x"));
        assert!(Target::parse_prefix("https://a").is_err());
        assert!(Target::parse_prefix("https://a/").is_ok());
    }
}
