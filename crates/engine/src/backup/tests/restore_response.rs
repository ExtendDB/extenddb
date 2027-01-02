// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The billing members of the `RestoreTableFromBackup` response (measured on
//! DynamoDB in us-east-1 on 24 Dec 2026, two restores each of a PROVISIONED
//! 5/7 and an on-demand backup with one GSI, with no override and with a
//! `BillingModeOverride` to the other mode).

use super::*;

/// A CREATING target as the backends describe it: no `BillingModeSummary`
/// when PROVISIONED, and `NumberOfDecreasesToday` on the table and the GSI.
fn target(on_demand: bool) -> TableDescription {
    let units = |read, write| ProvisionedThroughputDescription {
        read_capacity_units: read,
        write_capacity_units: write,
        ..Default::default()
    };
    TableDescription {
        table_name: "MusicRestored".to_owned(),
        table_status: TableStatus::Creating,
        billing_mode_summary: on_demand.then_some(BillingModeSummary {
            billing_mode: BillingMode::PayPerRequest,
            last_update_to_pay_per_request_date_time: Some(1.0),
        }),
        provisioned_throughput: if on_demand { units(0, 0) } else { units(5, 7) },
        global_secondary_indexes: Some(vec![GsiDescription {
            index_name: "gsi1".to_owned(),
            key_schema: vec![key("gpk", KeyType::Hash)],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            index_status: "CREATING".to_owned(),
            provisioned_throughput: Some(if on_demand { units(0, 0) } else { units(2, 3) }),
            index_size_bytes: 0,
            item_count: 0,
            index_arn: String::new(),
            warm_throughput: None,
            warm_throughput_record: None,
        }]),
        ..Default::default()
    }
}

fn respond(on_demand: bool) -> Value {
    let source = RestoreSource {
        backup_arn: arn(ACCOUNT),
        source_table_arn: source_arn(),
        backup_creation_date_time: CREATED,
    };
    restore_response(target(on_demand), &source).unwrap()["TableDescription"].clone()
}

#[test]
fn a_provisioned_target_reports_its_mode_and_its_decreases() {
    let td = respond(false);
    assert_eq!(
        td["BillingModeSummary"],
        json!({ "BillingMode": "PROVISIONED" })
    );
    assert_eq!(
        td["ProvisionedThroughput"],
        json!({ "NumberOfDecreasesToday": 0, "ReadCapacityUnits": 5, "WriteCapacityUnits": 7 })
    );
    assert_eq!(
        td["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"],
        json!({ "NumberOfDecreasesToday": 0, "ReadCapacityUnits": 2, "WriteCapacityUnits": 3 })
    );
    assert!(td.get("TableThroughputModeSummary").is_none(), "{td}");
}

#[test]
fn an_on_demand_target_reports_no_decreases() {
    let td = respond(true);
    assert_eq!(
        td["BillingModeSummary"],
        json!({ "BillingMode": "PAY_PER_REQUEST" })
    );
    let zero = json!({ "ReadCapacityUnits": 0, "WriteCapacityUnits": 0 });
    assert_eq!(td["ProvisionedThroughput"], zero);
    assert_eq!(
        td["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"],
        zero
    );
    assert!(td.get("TableThroughputModeSummary").is_none(), "{td}");
}

/// Both overrides through the request path: the mode reported is the
/// target's, not the backup's.
#[tokio::test]
async fn an_override_sets_the_reported_mode() {
    for (backup, mode, decreases) in [
        ("PROVISIONED", "PAY_PER_REQUEST", false),
        ("PAY_PER_REQUEST", "PROVISIONED", true),
    ] {
        let fake = Fake::with_source(source(Some(definition(backup))));
        let mut extra = json!({ "BillingModeOverride": mode });
        if decreases {
            extra["ProvisionedThroughputOverride"] =
                json!({ "ReadCapacityUnits": 3, "WriteCapacityUnits": 4 });
            extra["GlobalSecondaryIndexOverride"] = json!([{
                "IndexName": "gsi1",
                "KeySchema": [{ "AttributeName": "gpk", "KeyType": "HASH" }],
                "Projection": { "ProjectionType": "ALL" },
                "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 2 }
            }]);
        }
        let out = restore(&fake, restore_body(extra)).await.unwrap();
        let td = &out["TableDescription"];
        assert_eq!(
            td["BillingModeSummary"],
            json!({ "BillingMode": mode }),
            "{td}"
        );
        let table = td["ProvisionedThroughput"].as_object().unwrap();
        let gsi = td["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"]
            .as_object()
            .unwrap();
        assert_eq!(
            table.contains_key("NumberOfDecreasesToday"),
            decreases,
            "{td}"
        );
        assert_eq!(
            gsi.contains_key("NumberOfDecreasesToday"),
            decreases,
            "{td}"
        );
    }
}

/// The billing members of `td` as `(BillingMode, decreases on the table,
/// decreases on the first GSI)`.
fn billing(td: &Value) -> (Value, bool, bool) {
    let has = |pt: &Value| {
        pt.as_object()
            .unwrap()
            .contains_key("NumberOfDecreasesToday")
    };
    (
        td["BillingModeSummary"].clone(),
        has(&td["ProvisionedThroughput"]),
        has(&td["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"]),
    )
}

/// The store-backed path answers by the target's mode too: a PROVISIONED
/// backup restored as it is and with a PAY_PER_REQUEST override, and an
/// on-demand backup.
#[tokio::test]
async fn a_store_backed_restore_reports_the_targets_mode() {
    for (source_table, extra, mode, decreases) in [
        (music_source_table(), json!({}), "PROVISIONED", true),
        (
            music_source_table(),
            json!({ "BillingModeOverride": "PAY_PER_REQUEST" }),
            "PAY_PER_REQUEST",
            false,
        ),
        (
            on_demand_source_table(),
            json!({}),
            "PAY_PER_REQUEST",
            false,
        ),
    ] {
        let mem = Arc::new(MemStore::default());
        let fake = Arc::new(Fake::default());
        seed_manifest_backup(&fake, &mem, &arn(ACCOUNT), source_table, &[songs(2)], true);
        let runtime = job_runtime(&mem);
        let out = restore_on(&fake, &runtime, &restore_body(extra))
            .await
            .unwrap();
        let td = &out["TableDescription"];
        assert_eq!(
            billing(td),
            (json!({ "BillingMode": mode }), decreases, decreases),
            "{td}"
        );
        assert!(td.get("TableThroughputModeSummary").is_none(), "{td}");
        wait_for_jobs(&runtime).await;
    }
}

/// The table's `OnDemandThroughput` in the answer of an on-demand restore of
/// a backup with the maximum 7 and 8, on the legacy path and on the
/// store-backed path: the members the override names, or the backup's pair
/// when it names none (measured on `DynamoDB` on 13 and 14 Nov 2026 and on
/// 2 Jan 2027).
#[tokio::test]
async fn the_answer_lists_the_on_demand_members_the_override_names() {
    let seven_eight = OnDemandThroughput {
        max_read_request_units: Some(7),
        max_write_request_units: Some(8),
    };
    for (given, listed) in [
        (
            json!({ "MaxReadRequestUnits": 10 }),
            json!({ "MaxReadRequestUnits": 10 }),
        ),
        (
            json!({}),
            json!({ "MaxReadRequestUnits": 7, "MaxWriteRequestUnits": 8 }),
        ),
    ] {
        let body = restore_body(json!({ "OnDemandThroughputOverride": given }));
        let mut def = definition("PAY_PER_REQUEST");
        def.on_demand_throughput = Some(seven_eight.clone());
        let fake = Fake::with_source(source(Some(def)));
        let legacy = restore(&fake, body.clone()).await.unwrap();

        let mut table = on_demand_source_table();
        table.on_demand_throughput = Some(seven_eight.clone());
        let mem = Arc::new(MemStore::default());
        let fake = Arc::new(Fake::default());
        seed_manifest_backup(&fake, &mem, &arn(ACCOUNT), table, &[songs(2)], true);
        let runtime = job_runtime(&mem);
        let stored = restore_on(&fake, &runtime, &body).await.unwrap();
        wait_for_jobs(&runtime).await;

        for (path, out) in [("legacy", legacy), ("store", stored)] {
            assert_eq!(
                out["TableDescription"]["OnDemandThroughput"], listed,
                "{path} {given}"
            );
        }
    }
}

/// A retry that meets a registration in flight with another override is
/// answered with the mode of the target the registration creates, not the
/// mode its own override names.
#[tokio::test]
async fn a_retry_in_flight_reports_the_registered_targets_mode() {
    let ppr = json!({ "BillingModeOverride": "PAY_PER_REQUEST" });
    for (first_extra, retry_extra, mode, decreases) in [
        (json!({}), ppr.clone(), "PROVISIONED", true),
        (ppr.clone(), json!({}), "PAY_PER_REQUEST", false),
    ] {
        let (lines, _guard) = LogLines::capture();
        let mem = Arc::new(MemStore::default());
        mem.insert(STORE_IDENTITY_KEY, &identity_file("store-1", "catalog-1"));
        let fake = Arc::new(Fake::default());
        seed_manifest_backup(
            &fake,
            &mem,
            &arn(ACCOUNT),
            music_source_table(),
            &[songs(2)],
            true,
        );
        let runtime = Arc::new(job_runtime(&mem));
        let gate = closed_gate();
        *fake.claim_restore_gate.lock().unwrap() = Some(Arc::clone(&gate));
        let send = |extra: Value| {
            let fake = Arc::clone(&fake);
            let runtime = Arc::clone(&runtime);
            tokio::spawn(async move { restore_on(&fake, &runtime, &restore_body(extra)).await })
        };
        let first = send(first_extra);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while fake.restore_claims.lock().unwrap().is_empty() {
            assert!(tokio::time::Instant::now() < deadline, "no registration");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let retry = send(retry_extra);
        while lines
            .containing("a registration of this request is in flight")
            .is_empty()
        {
            assert!(tokio::time::Instant::now() < deadline, "no retry in flight");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        gate.add_permits(1);
        let want = (json!({ "BillingMode": mode }), decreases, decreases);
        for answer in [retry.await.unwrap().unwrap(), first.await.unwrap().unwrap()] {
            let td = &answer["TableDescription"];
            assert_eq!(billing(td), want, "{td}");
        }
        assert_eq!(fake.restore_claims.lock().unwrap().len(), 1);
        wait_for_jobs(&runtime).await;
    }
}
