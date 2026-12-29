use contracts::{
    common::v1::{OperationId, RegistryVersion},
    operations::v1::{
        GetOperationRequest, GetOperationResponse, Operation, OperationStatus, StatusChanged,
    },
    sources::v1::{GetRegistryResponse, RegistryEntry},
};
use prost::Message;
use std::{error::Error, fs, path::Path};

fn main() -> Result<(), Box<dyn Error>> {
    let dir = Path::new("target/exchange");
    let mut fixture = include_str!("../../../tests/contracts/operation.txt").lines();
    let id = Some(OperationId {
        value: fixture.next().ok_or("missing id")?.into(),
    });
    let count = fixture.next().ok_or("missing count")?.parse()?;
    let version = fixture.next().ok_or("missing registry version")?;
    let type_url = fixture.next().ok_or("missing type URL")?;
    let request = GetOperationRequest {
        operation_id: id.clone(),
    };
    let response = GetOperationResponse {
        operation_id: id.clone(),
        processed_sources: count,
        operation: Some(Operation {
            snapshot: Some(StatusChanged {
                operation_id: id,
                executor: "telegram".into(),
                operation_type: "load".into(),
                processed: count,
                revision: u64::MAX,
                observed_at: Some(prost_types::Timestamp {
                    seconds: 1_800_000_000,
                    nanos: 0,
                }),
                status: OperationStatus::Running.into(),
                details: Some(prost_types::Any {
                    type_url: type_url.into(),
                    value: vec![8, 42],
                }),
                ..Default::default()
            }),
            registry_version: Some(RegistryVersion {
                value: version.into(),
            }),
            is_stale: true,
        }),
        error: None,
    };
    #[allow(deprecated)]
    let registry_response = GetRegistryResponse {
        registry_version: Some(RegistryVersion {
            value: version.into(),
        }),
        addresses: vec!["@Alpha".into(), "@Unresolved".into()],
        error: None,
        entries: vec![
            RegistryEntry {
                address: "@Alpha".into(),
                source_id: Some("1001".into()),
            },
            RegistryEntry {
                address: "@Unresolved".into(),
                source_id: None,
            },
        ],
    };
    // Ответ v1 до расширения: только registry_version = "A" (поле 1) и addresses = ["@Alpha"] (поле 2).
    let legacy_registry_bytes: &[u8] = &[
        10, 3, 10, 1, b'A', 18, 6, b'@', b'A', b'l', b'p', b'h', b'a',
    ];
    match std::env::args().nth(1).as_deref() {
        Some("write") => {
            fs::create_dir_all(dir)?;
            fs::write(dir.join("request.bin"), request.encode_to_vec())?;
            fs::write(dir.join("response.bin"), response.encode_to_vec())?;
            fs::write(
                dir.join("registry-response.bin"),
                registry_response.encode_to_vec(),
            )?;
            fs::write(dir.join("registry-legacy.bin"), legacy_registry_bytes)?;
        }
        Some("verify") => {
            assert_eq!(
                request,
                GetOperationRequest::decode(fs::read(dir.join("ts-request.bin"))?.as_slice())?
            );
            assert_eq!(
                response,
                GetOperationResponse::decode(fs::read(dir.join("ts-response.bin"))?.as_slice())?
            );
            assert_eq!(
                registry_response,
                GetRegistryResponse::decode(
                    fs::read(dir.join("ts-registry-response.bin"))?.as_slice()
                )?
            );
            let legacy_decoded = GetRegistryResponse::decode(legacy_registry_bytes)?;
            assert_eq!(
                legacy_decoded
                    .registry_version
                    .as_ref()
                    .map(|v| v.value.as_str()),
                Some("A")
            );
            #[allow(deprecated)]
            {
                assert_eq!(legacy_decoded.addresses, vec!["@Alpha"]);
            }
            assert!(legacy_decoded.entries.is_empty());
            assert!(legacy_decoded.error.is_none());
        }
        _ => return Err("expected write or verify".into()),
    }
    Ok(())
}
