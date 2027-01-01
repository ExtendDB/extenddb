// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! Integration tests for AuthorizationStore trait implementation.

#[cfg(test)]
mod tests {
    use crate::helpers::{
        setup_engine, test_config, unique_dropped_test_account, unique_test_account, unique_test_id,
    };
    use extenddb_storage::authorization_store::AuthorizationStore;
    use extenddb_storage::management_store::ManagementStore;

    #[tokio::test]
    async fn test_fetch_user_policies() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let catalog_store = crate::helpers::create_catalog_store(&engine, &config);

        let (account_id, _dropped) = unique_dropped_test_account();
        let user_name = format!("testuser_{}", unique_test_id());

        catalog_store
            .create_account(&account_id, &format!("TestAccount_{}", unique_test_id()))
            .await
            .unwrap();

        catalog_store
            .create_user(&account_id, &user_name, None)
            .await
            .unwrap();

        let policy_doc = serde_json::json!({"Version": "2012-10-17", "Statement": []});
        catalog_store
            .put_policy(&account_id, "user", &user_name, "TestPolicy", &policy_doc)
            .await
            .unwrap();

        let policies = catalog_store
            .fetch_user_policies(&account_id, &user_name)
            .await
            .unwrap();

        assert!(!policies.is_empty());
        println!("✓ Fetched {} user policies", policies.len());
    }

    #[tokio::test]
    async fn test_fetch_user_group_policies() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let catalog_store = crate::helpers::create_catalog_store(&engine, &config);

        let (account_id, _dropped) = unique_dropped_test_account();
        let user_name = format!("testuser_{}", unique_test_id());

        catalog_store
            .create_account(&account_id, &format!("TestAccount_{}", unique_test_id()))
            .await
            .unwrap();

        catalog_store
            .create_user(&account_id, &user_name, None)
            .await
            .unwrap();

        let policies = catalog_store
            .fetch_user_group_policies(&account_id, &user_name)
            .await
            .unwrap();

        // Should be empty - user not in any groups
        assert!(policies.is_empty());
        println!("✓ Fetched group policies (empty as expected)");
    }

    #[tokio::test]
    async fn test_fetch_user_boundary() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let catalog_store = crate::helpers::create_catalog_store(&engine, &config);

        let (account_id, _dropped) = unique_dropped_test_account();
        let user_name = format!("testuser_{}", unique_test_id());

        catalog_store
            .create_account(&account_id, &format!("TestAccount_{}", unique_test_id()))
            .await
            .unwrap();

        catalog_store
            .create_user(&account_id, &user_name, None)
            .await
            .unwrap();

        let boundary = catalog_store
            .fetch_user_boundary(&account_id, &user_name)
            .await
            .unwrap();

        assert!(boundary.is_none());
        println!("✓ User has no permissions boundary");
    }

    #[tokio::test]
    async fn test_fetch_role_policies() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let catalog_store = crate::helpers::create_catalog_store(&engine, &config);

        let (account_id, _dropped) = unique_dropped_test_account();
        let account_name = format!("TestAccount_{}", unique_test_id());
        let role_name = format!("testrole_{}", unique_test_id());

        catalog_store
            .create_account(&account_id, &account_name)
            .await
            .unwrap();

        let trust_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"Service": "lambda.amazonaws.com"},
                "Action": "sts:AssumeRole"
            }]
        });

        catalog_store
            .create_role(&account_id, &role_name, &trust_policy)
            .await
            .unwrap();

        // Add a policy to the role
        let policy_doc = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": "s3:GetObject",
                "Resource": "*"
            }]
        });

        catalog_store
            .put_policy(&account_id, "role", &role_name, "TestPolicy", &policy_doc)
            .await
            .unwrap();

        // Fetch role policies
        let policies = catalog_store
            .fetch_role_policies(&account_id, &role_name)
            .await
            .unwrap();

        assert_eq!(policies.len(), 1);
        println!("✓ Fetched {} role policy(ies)", policies.len());

        // Verify policy content
        let fetched_policy: serde_json::Value = serde_json::from_str(&policies[0]).unwrap();
        assert_eq!(fetched_policy, policy_doc);
        println!("✓ Policy content matches");

        // Non-existent role should return empty
        let policies = catalog_store
            .fetch_role_policies(&account_id, "nonexistent")
            .await
            .unwrap();
        assert!(policies.is_empty());
        println!("✓ Non-existent role returns empty policies");
    }

    #[tokio::test]
    async fn test_fetch_role_boundary() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let catalog_store = crate::helpers::create_catalog_store(&engine, &config);

        let (account_id, _dropped) = unique_dropped_test_account();
        let account_name = format!("TestAccount_{}", unique_test_id());
        let role_name = format!("testrole_{}", unique_test_id());

        catalog_store
            .create_account(&account_id, &account_name)
            .await
            .unwrap();

        let trust_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"Service": "ec2.amazonaws.com"},
                "Action": "sts:AssumeRole"
            }]
        });

        catalog_store
            .create_role(&account_id, &role_name, &trust_policy)
            .await
            .unwrap();

        // Initially no boundary
        let boundary = catalog_store
            .fetch_role_boundary(&account_id, &role_name)
            .await
            .unwrap();
        assert!(boundary.is_none());
        println!("✓ Role has no permissions boundary initially");

        // Set a boundary
        let boundary_doc = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": "s3:*",
                "Resource": "*"
            }]
        });

        catalog_store
            .set_role_boundary(&account_id, &role_name, &boundary_doc)
            .await
            .unwrap();

        // Fetch boundary
        let boundary = catalog_store
            .fetch_role_boundary(&account_id, &role_name)
            .await
            .unwrap();
        assert!(boundary.is_some());
        println!("✓ Role boundary set and fetched");

        // Verify boundary content
        let fetched_boundary: serde_json::Value = serde_json::from_str(&boundary.unwrap()).unwrap();
        assert_eq!(fetched_boundary, boundary_doc);
        println!("✓ Boundary content matches");

        // Non-existent role should return None
        let boundary = catalog_store
            .fetch_role_boundary(&account_id, "nonexistent")
            .await
            .unwrap();
        assert!(boundary.is_none());
        println!("✓ Non-existent role returns None boundary");
    }

    #[tokio::test]
    async fn test_fetch_user_and_role_tags() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let catalog_store = crate::helpers::create_catalog_store(&engine, &config);

        let (account_id, _dropped) = unique_dropped_test_account();
        let account_name = format!("TestAccount_{}", unique_test_id());
        let user_name = format!("testuser_{}", unique_test_id());
        let role_name = format!("testrole_{}", unique_test_id());

        catalog_store
            .create_account(&account_id, &account_name)
            .await
            .unwrap();

        catalog_store
            .create_user(&account_id, &user_name, None)
            .await
            .unwrap();

        let trust_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"Service": "lambda.amazonaws.com"},
                "Action": "sts:AssumeRole"
            }]
        });

        catalog_store
            .create_role(&account_id, &role_name, &trust_policy)
            .await
            .unwrap();

        // Tag user
        catalog_store
            .tag_user(
                &account_id,
                &user_name,
                &[
                    ("Department".to_string(), "Engineering".to_string()),
                    ("Team".to_string(), "Platform".to_string()),
                ],
            )
            .await
            .unwrap();

        // Tag role
        catalog_store
            .tag_role(
                &account_id,
                &role_name,
                &[
                    ("Environment".to_string(), "Production".to_string()),
                    ("Owner".to_string(), "DevOps".to_string()),
                ],
            )
            .await
            .unwrap();

        // Fetch user tags
        let user_tags = catalog_store
            .fetch_user_tags(&account_id, &user_name)
            .await
            .unwrap();
        assert_eq!(user_tags.len(), 2);
        println!("✓ Fetched {} user tag(s)", user_tags.len());

        // Fetch role tags
        let role_tags = catalog_store
            .fetch_role_tags(&account_id, &role_name)
            .await
            .unwrap();
        assert_eq!(role_tags.len(), 2);
        println!("✓ Fetched {} role tag(s)", role_tags.len());

        // Non-existent resources should return empty
        let user_tags = catalog_store
            .fetch_user_tags(&account_id, "nonexistent")
            .await
            .unwrap();
        assert!(user_tags.is_empty());

        let role_tags = catalog_store
            .fetch_role_tags(&account_id, "nonexistent")
            .await
            .unwrap();
        assert!(role_tags.is_empty());
        println!("✓ Non-existent resources return empty tags");
    }

    /// Same-name sessions of one role each read their own session data by
    /// their access key (`extenddb_storage::session_data_conformance`).
    #[tokio::test]
    async fn a_session_reads_its_own_data_by_its_access_key() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let catalog_store = crate::helpers::create_catalog_store(&engine, &config);
        extenddb_storage::session_data_conformance::run(
            &catalog_store,
            &unique_test_account(),
            extenddb_storage::session_data_conformance::Expectations::default(),
        )
        .await;
    }

    /// A user or role deleted and created again in the same second gets a
    /// new `aws:userid`, as IAM gives a principal created with a deleted
    /// one's name a new unique id (#1831). The id hashes the creation time
    /// that the store reads. Read in whole seconds, both creates gave one
    /// id. Each round starts just after a second begins, so that its two
    /// creates fall in that second. A round whose creates cross into the
    /// next second proves nothing, so it runs again, up to five rounds.
    #[tokio::test]
    async fn a_principal_created_again_in_the_same_second_gets_a_new_id() {
        use extenddb_auth::policy::principal_id::{role_unique_id, user_unique_id};

        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let store = crate::helpers::create_catalog_store(&engine, &config);
        let account_id = unique_test_account();
        store.create_account(&account_id, "acct").await.unwrap();
        let trust = serde_json::json!({"Version": "2012-10-17", "Statement": []});

        let mut kept = Vec::new();
        let second_of = |created_at: &str| {
            time::OffsetDateTime::parse(created_at, &time::format_description::well_known::Rfc3339)
                .expect("an RFC 3339 creation time")
                .unix_timestamp()
        };
        for kind in ["user", "role"] {
            let mut created = Vec::new();
            for _ in 0..5 {
                let into_second = time::OffsetDateTime::now_utc().millisecond();
                tokio::time::sleep(std::time::Duration::from_millis(u64::from(
                    1000 - into_second,
                )))
                .await;
                created.clear();
                for _ in 0..2 {
                    let created_at = if kind == "user" {
                        store.create_user(&account_id, "again", None).await.unwrap();
                        let read = store.fetch_user_created_at(&account_id, "again").await;
                        store.delete_user(&account_id, "again").await.unwrap();
                        read
                    } else {
                        store
                            .create_role(&account_id, "again", &trust)
                            .await
                            .unwrap();
                        let read = store.fetch_role_created_at(&account_id, "again").await;
                        store.delete_role(&account_id, "again").await.unwrap();
                        read
                    };
                    created.push(created_at.unwrap().expect("a creation time"));
                }
                if second_of(&created[0]) == second_of(&created[1]) {
                    break;
                }
            }
            assert_eq!(
                second_of(&created[0]),
                second_of(&created[1]),
                "{kind}: no round of five put both creates in one second"
            );
            let id = |created_at: &str| {
                if kind == "user" {
                    user_unique_id(&account_id, "again", created_at)
                } else {
                    role_unique_id(&account_id, "again", created_at)
                }
            };
            if id(&created[0]) == id(&created[1]) {
                kept.push(format!(
                    "{kind} created at {} and again at {}",
                    created[0], created[1]
                ));
            }
        }
        store.delete_account(&account_id).await.unwrap();
        assert!(kept.is_empty(), "kept its aws:userid: {kept:?}");
    }
}
