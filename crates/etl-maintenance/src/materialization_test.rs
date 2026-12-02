use std::error::Error;

use etl::pipeline::PipelineId;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;

use crate::{
    DuckLakeMaintenanceMaterialization, DuckLakeMaintenancePolicy, MaintenanceIdentity,
    MaintenanceMaterializationError, MaintenanceMaterializer, MaintenanceMaterializerKind,
    MaintenanceRuntimeRefs, PostgresMaintenanceMaterializer,
};

/// Strings retain their exact contents, including numeric-looking IDs.
#[test]
fn pipeline_id_round_trips_strings() {
    for value in ["42", "0042", "+42", "-0", "pipeline-example", "9223372036854775808", ""] {
        let pipeline_id: PipelineId = serde_json::from_value(json!(value)).unwrap();

        assert_eq!(pipeline_id, PipelineId::from(value.to_owned()));
        assert_eq!(pipeline_id, PipelineId::from(value));
        assert_eq!(serde_json::to_value(&pipeline_id).unwrap(), json!(value));
        assert_eq!(pipeline_id.to_string(), value);
    }
}

/// Other JSON shapes and numbers outside the signed range are rejected.
#[test]
fn pipeline_id_rejects_invalid_wire_types() {
    for json in [
        "42",
        "-1",
        "null",
        "true",
        "42.0",
        "42.5",
        "[]",
        "{}",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        assert!(serde_json::from_str::<PipelineId>(json).is_err());
    }
}

/// String IDs reach the text-backed store without integer conversion.
#[tokio::test]
async fn postgres_materializer_routes_string_ids_to_text_store() {
    let pool = PgPoolOptions::new().connect_lazy("postgres://postgres@127.0.0.1/postgres").unwrap();
    // A closed pool exposes the storage boundary without a live database.
    pool.close().await;
    let materializer = PostgresMaintenanceMaterializer::new(pool);
    for value in ["pipeline-example", "042", "0042", "+42", "-042", "00", "+0", "-0"] {
        let identity = MaintenanceIdentity {
            tenant_id: "tenant-example".to_owned(),
            pipeline_id: value.into(),
            replicator_id: 1,
            resource_prefix: "replicator".to_owned(),
        };
        let input = DuckLakeMaintenanceMaterialization {
            identity: identity.clone(),
            policy: DuckLakeMaintenancePolicy::default(),
            runtime_refs: MaintenanceRuntimeRefs {
                replicator_image: "etl-replicator:test".to_owned(),
            },
        };

        let reconcile_error = materializer.reconcile_ducklake_maintenance(input).await.unwrap_err();
        let delete_error = materializer.delete_ducklake_maintenance(identity).await.unwrap_err();

        for error in [reconcile_error, delete_error] {
            assert!(matches!(
                error,
                MaintenanceMaterializationError::Backend {
                    backend: MaintenanceMaterializerKind::Postgres,
                    ..
                }
            ));
            assert!(error.source().is_some());
        }
    }
}
