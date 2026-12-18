//! `[dimse]` configuration.

use std::net::SocketAddr;

use serde::{Deserialize, Serialize};

/// A configured C-MOVE destination AE title and network address.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MoveDestination {
    /// Called AE title of the destination SCP.
    pub ae_title: String,
    /// Network address (`host:port`) of the destination SCP.
    pub addr: String,
}

/// DIMSE storage SCP settings. Every field has a default, so `[dimse]` may be empty.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScpConfig {
    /// Start the SCP at all.
    pub enabled: bool,
    /// Our AE title.
    pub ae_title: String,
    /// Listen address.
    pub addr: SocketAddr,
    /// Reject associations whose Called AE Title is not `ae_title`.
    pub require_called_ae_title: bool,
    /// Accepted Calling AE Titles; empty accepts any.
    pub allowed_peers: Vec<String>,
    /// Concurrent associations; further connections are dropped.
    pub max_associations: usize,
    /// Largest PDU we accept, in bytes.
    pub max_pdu_length: u32,
    /// Per-PDU read timeout.
    pub read_timeout_secs: u64,
    /// Per-PDU write timeout.
    pub write_timeout_secs: u64,
    /// Time allowed from TCP accept to an established association
    /// (A-ASSOCIATE-RQ received and answered). The connection is dropped,
    /// freeing its slot, when it runs out.
    pub handshake_timeout_secs: u64,
    /// An association that receives no DIMSE command for this long while no
    /// operation is in progress is aborted.
    pub idle_timeout_secs: u64,
    /// Enable Query/Retrieve SOP classes (C-FIND, C-MOVE, C-GET).
    pub query_retrieve_enabled: bool,
    /// Maximum number of matches returned for a single C-FIND request.
    pub max_find_results: u32,
    /// Known C-MOVE destinations mapping AE titles to network addresses.
    pub move_destinations: Vec<MoveDestination>,
    /// TCP / association connect timeout for outbound C-MOVE sub-operations.
    pub connect_timeout_secs: u64,
}

impl Default for ScpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            ae_title: "SLICESTREAM".to_owned(),
            addr: SocketAddr::from(([0, 0, 0, 0], 11112)),
            require_called_ae_title: true,
            allowed_peers: Vec::new(),
            max_associations: 64,
            max_pdu_length: 116_794,
            read_timeout_secs: 60,
            write_timeout_secs: 60,
            handshake_timeout_secs: 30,
            idle_timeout_secs: 300,
            query_retrieve_enabled: true,
            max_find_results: 1000,
            move_destinations: Vec::new(),
            connect_timeout_secs: 30,
        }
    }
}

impl ScpConfig {
    /// Validate configuration invariants.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_find_results == 0 {
            return Err("max_find_results must be greater than 0".to_owned());
        }
        for (idx, dest) in self.move_destinations.iter().enumerate() {
            if dest.ae_title.trim().is_empty() {
                return Err(format!(
                    "move_destinations[{idx}].ae_title must not be empty"
                ));
            }
            if dest.addr.trim().is_empty() {
                return Err(format!("move_destinations[{idx}].addr must not be empty"));
            }
        }
        Ok(())
    }

    /// Look up a configured C-MOVE destination by AE title (ignoring surrounding whitespace).
    pub fn move_destination(&self, ae_title: &str) -> Option<&MoveDestination> {
        let needle = ae_title.trim();
        self.move_destinations
            .iter()
            .find(|d| d.ae_title.trim() == needle)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_contract() {
        let cfg = ScpConfig::default();
        assert!(cfg.query_retrieve_enabled);
        assert_eq!(cfg.max_find_results, 1000);
        assert!(cfg.move_destinations.is_empty());
        assert_eq!(cfg.connect_timeout_secs, 30);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn move_destination_trims_ae_title() {
        let cfg = ScpConfig {
            move_destinations: vec![
                MoveDestination {
                    ae_title: "  WORKSTATION1 ".to_owned(),
                    addr: "127.0.0.1:4100".to_owned(),
                },
                MoveDestination {
                    ae_title: "ARCHIVE".to_owned(),
                    addr: "127.0.0.1:4200".to_owned(),
                },
            ],
            ..ScpConfig::default()
        };

        let found = cfg.move_destination("WORKSTATION1").unwrap();
        assert_eq!(found.addr, "127.0.0.1:4100");
        assert_eq!(
            cfg.move_destination("  ARCHIVE  ").unwrap().addr,
            "127.0.0.1:4200"
        );
        assert!(cfg.move_destination("UNKNOWN").is_none());
    }

    #[test]
    fn validate_rejects_zero_max_find_results_and_empty_destination_fields() {
        let zero_find = ScpConfig {
            max_find_results: 0,
            ..ScpConfig::default()
        };
        assert!(zero_find.validate().is_err());

        let empty_ae = ScpConfig {
            move_destinations: vec![MoveDestination {
                ae_title: "   ".to_owned(),
                addr: "127.0.0.1:4100".to_owned(),
            }],
            ..ScpConfig::default()
        };
        assert!(empty_ae.validate().is_err());

        let empty_addr = ScpConfig {
            move_destinations: vec![MoveDestination {
                ae_title: "DEST".to_owned(),
                addr: " \t ".to_owned(),
            }],
            ..ScpConfig::default()
        };
        assert!(empty_addr.validate().is_err());

        let valid = ScpConfig {
            move_destinations: vec![MoveDestination {
                ae_title: "DEST".to_owned(),
                addr: "127.0.0.1:4100".to_owned(),
            }],
            ..ScpConfig::default()
        };
        assert!(valid.validate().is_ok());
    }
}
