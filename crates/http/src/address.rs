//! Which addresses a call may go to. The service resolves a host itself,
//! checks every address it gets, and connects only to one it checked, so a
//! name can't point somewhere else between the check and the call.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::config::Range;

/// Why an address is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    Loopback,
    LinkLocal,
    Private,
    Multicast,
    Unspecified,
    /// An IPv4 address written as IPv6 (mapped, compatible, NAT64, 6to4 or
    /// Teredo), whatever the IPv4 address is.
    Embedded,
    /// Broadcast, the shared range of carrier NAT, `0.0.0.0/8` and the
    /// ranges kept for documentation and benchmarks.
    Reserved,
    Cluster,
    /// A cloud's metadata address that sits in a private range.
    Metadata,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Refused::Loopback => "loopback",
            Refused::LinkLocal => "link-local",
            Refused::Private => "private",
            Refused::Multicast => "multicast",
            Refused::Unspecified => "unspecified",
            Refused::Embedded => "IPv4 written as IPv6",
            Refused::Reserved => "reserved",
            Refused::Cluster => "the cluster's",
            Refused::Metadata => "a cloud metadata address",
        })
    }
}

/// Whether a call may go to `ip`. `private` allows private and unique-local
/// addresses, for a target the configuration lists; loopback, link-local and
/// `cluster` stay refused.
pub fn check(ip: IpAddr, private: bool, cluster: &[Range]) -> Result<(), Refused> {
    if cluster.iter().any(|r| r.contains(ip)) {
        return Err(Refused::Cluster);
    }
    match ip {
        IpAddr::V4(ip) => check_v4(ip, private),
        IpAddr::V6(ip) => check_v6(ip, private),
    }
}

fn check_v4(ip: Ipv4Addr, private: bool) -> Result<(), Refused> {
    let [a, b, c, _] = ip.octets();
    if ip.octets() == [168, 63, 129, 16] {
        // Azure's host agent, on a public address.
        Err(Refused::Metadata)
    } else if ip.is_loopback() {
        Err(Refused::Loopback)
    } else if ip.is_link_local() {
        Err(Refused::LinkLocal)
    } else if ip.is_unspecified() || a == 0 {
        Err(Refused::Unspecified)
    } else if ip.is_multicast() {
        Err(Refused::Multicast)
    } else if ip.is_broadcast()
        || a >= 240
        || (a == 100 && (64..128).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
    {
        Err(Refused::Reserved)
    } else if ip.is_private() && !private {
        Err(Refused::Private)
    } else {
        Ok(())
    }
}

fn check_v6(ip: Ipv6Addr, private: bool) -> Result<(), Refused> {
    let s = ip.segments();
    if s == [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254] {
        Err(Refused::Metadata)
    } else if ip.is_loopback() {
        Err(Refused::Loopback)
    } else if ip.is_unspecified() {
        Err(Refused::Unspecified)
    } else if (s[0] & 0xffc0) == 0xfe80 || (s[0] & 0xffc0) == 0xfec0 {
        // fec0::/10 is the old site-local range, link-local in effect.
        Err(Refused::LinkLocal)
    } else if ip.is_multicast() {
        Err(Refused::Multicast)
    } else if (s[..4] == [0; 4] && s[4] == 0xffff && s[5] == 0)
        || s[..5] == [0; 5] && (s[5] == 0xffff || s[5] == 0)
        || s[..6] == [0x64, 0xff9b, 0, 0, 0, 0]
        || (s[0] == 0x64 && s[1] == 0xff9b && s[2] == 1)
        || s[0] == 0x2002
        || (s[0] == 0x2001 && s[1] == 0)
    {
        Err(Refused::Embedded)
    } else if s[0] == 0x2001 && s[1] == 0x0db8 || s[0] == 0x0100 && s[1..4] == [0; 3] {
        Err(Refused::Reserved)
    } else if (s[0] & 0xfe00) == 0xfc00 && !private {
        Err(Refused::Private)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(ip: &str, private: bool) -> Result<(), Refused> {
        check(ip.parse().unwrap(), private, &[])
    }

    #[test]
    fn public_addresses_are_called() {
        for ip in [
            "93.184.215.14",
            "1.1.1.1",
            "2606:2800:21f:cb07:6820:80da:af6b:8b2c",
        ] {
            assert_eq!(ok(ip, false), Ok(()), "{ip}");
        }
    }

    #[test]
    fn the_metadata_address_and_its_neighbours_are_refused_whatever_the_configuration() {
        for (ip, why) in [
            ("169.254.169.254", Refused::LinkLocal),
            ("fe80::1", Refused::LinkLocal),
            ("fd00:ec2::254", Refused::Metadata),
            ("127.0.0.1", Refused::Loopback),
            ("127.255.0.9", Refused::Loopback),
            ("::1", Refused::Loopback),
            ("0.0.0.0", Refused::Unspecified),
            ("0.1.2.3", Refused::Unspecified),
            ("::", Refused::Unspecified),
            ("224.0.0.1", Refused::Multicast),
            ("ff02::1", Refused::Multicast),
            ("255.255.255.255", Refused::Reserved),
            ("100.64.0.1", Refused::Reserved),
            ("::ffff:127.0.0.1", Refused::Embedded),
            ("::ffff:8.8.8.8", Refused::Embedded),
            ("::127.0.0.1", Refused::Embedded),
            ("::ffff:0:8.8.8.8", Refused::Embedded),
            ("168.63.129.16", Refused::Metadata),
            ("64:ff9b::a9fe:a9fe", Refused::Embedded),
            ("2002:a9fe:a9fe::", Refused::Embedded),
            ("2001::1", Refused::Embedded),
        ] {
            assert_eq!(ok(ip, false), Err(why), "{ip}");
            assert_eq!(ok(ip, true), Err(why), "{ip} with private allowed");
        }
    }

    #[test]
    fn private_addresses_are_called_only_for_a_listed_target() {
        for ip in ["10.1.2.3", "172.16.0.1", "192.168.1.10", "fd12::5"] {
            assert_eq!(ok(ip, false), Err(Refused::Private), "{ip}");
            assert_eq!(ok(ip, true), Ok(()), "{ip}");
        }
        assert_eq!(ok("172.32.0.1", false), Ok(()));
    }

    #[test]
    fn the_clusters_own_addresses_are_never_called() {
        let cluster = [
            Range::parse("192.168.1.0/24").unwrap(),
            Range::parse("2a01::7").unwrap(),
        ];
        assert_eq!(
            check("192.168.1.10".parse().unwrap(), true, &cluster),
            Err(Refused::Cluster)
        );
        assert_eq!(
            check("192.168.2.10".parse().unwrap(), true, &cluster),
            Ok(())
        );
        assert_eq!(
            check("2a01::7".parse().unwrap(), false, &cluster),
            Err(Refused::Cluster)
        );
        assert_eq!(check("2a01::8".parse().unwrap(), false, &cluster), Ok(()));
    }
}
