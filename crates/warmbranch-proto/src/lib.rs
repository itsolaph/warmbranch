//! Generated protobuf and gRPC bindings for vendored Apache-2.0 Virtax APIs
//! and WarmBranch's guest agent protocol (`warmbranch.v1`).

#![allow(clippy::all, dead_code, unused_qualifications)]

pub mod virtax {
    tonic::include_proto!("virtax");

    pub mod machine {
        tonic::include_proto!("virtax.machine");
    }

    pub mod cluster {
        tonic::include_proto!("virtax.cluster");
    }

    pub mod files {
        tonic::include_proto!("virtax.files");
    }

    pub mod init {
        tonic::include_proto!("virtax.init");
    }

    pub mod control {
        pub mod cluster {
            tonic::include_proto!("virtax.control.cluster");
        }
        pub mod disk {
            tonic::include_proto!("virtax.control.disk");
        }
        pub mod fs {
            tonic::include_proto!("virtax.control.fs");
        }
        pub mod guest_service {
            tonic::include_proto!("virtax.control.guest_service");
        }
        pub mod host_service {
            tonic::include_proto!("virtax.control.host_service");
        }
        pub mod inside {
            tonic::include_proto!("virtax.control.inside");
        }
        pub mod machine {
            tonic::include_proto!("virtax.control.machine");
        }
        pub mod network {
            tonic::include_proto!("virtax.control.network");
        }
        pub mod point {
            tonic::include_proto!("virtax.control.point");
        }
        pub mod secret {
            tonic::include_proto!("virtax.control.secret");
        }
    }
}

pub mod warmbranch {
    pub mod v1 {
        tonic::include_proto!("warmbranch.v1");
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use crate::virtax::cluster::{Placed, WhoIsRequest};
    use crate::warmbranch::v1::{InspectRequest, VerifyBranchRequest};

    #[test]
    fn proto_roundtrips() {
        let req = WhoIsRequest {
            address: "10.64.0.2".to_owned(),
        };
        assert_eq!(
            WhoIsRequest::decode(req.encode_to_vec().as_slice())
                .unwrap()
                .address,
            "10.64.0.2"
        );
        let placed = Placed {
            id: "mch_pg1".to_owned(),
            name: "wb-main".to_owned(),
            ..Default::default()
        };
        assert_eq!(
            Placed::decode(placed.encode_to_vec().as_slice())
                .unwrap()
                .id,
            "mch_pg1"
        );
        let ins = InspectRequest {
            database: "bench".to_owned(),
            target_relation: "pgbench_accounts".to_owned(),
        };
        assert_eq!(
            InspectRequest::decode(ins.encode_to_vec().as_slice())
                .unwrap()
                .target_relation,
            "pgbench_accounts"
        );
        let ver = VerifyBranchRequest {
            branch_name: "exp-1".to_owned(),
            database: "bench".to_owned(),
            target_relation: "pgbench_accounts".to_owned(),
            expected_postmaster_start_time: "2026-12-22 16:00:00+00".to_owned(),
            check_writable: true,
        };
        assert!(
            VerifyBranchRequest::decode(ver.encode_to_vec().as_slice())
                .unwrap()
                .check_writable
        );
    }
}
