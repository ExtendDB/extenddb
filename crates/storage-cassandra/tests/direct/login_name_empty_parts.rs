// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A login name with an empty admin name, account id or user name names no
//! principal. The password lookups answer "no such principal" for it, as for
//! any unknown name, instead of the error Cassandra returns for an empty
//! partition key, and `verify_iam_user_password` runs one bcrypt check
//! against the fixed hash at the default cost, as for an unknown user.

#[cfg(test)]
mod tests {
    use crate::helpers::{setup_engine, test_config, unique_dropped_test_account};
    use extenddb_storage::management_store::{AdminStore, ManagementStore, PasswordHashStore};
    use extenddb_storage::password::count_verifications;

    /// bcrypt's lowest cost, for the test user's hash, so a check against it
    /// is told apart from one against the fixed hash at the default cost.
    const TEST_COST: u32 = 4;

    #[tokio::test]
    async fn a_login_name_with_an_empty_part_names_no_principal() {
        if crate::helpers::skip_without_cassandra() {
            return;
        }
        let engine = setup_engine().await;
        let config = test_config();
        let store = crate::helpers::create_catalog_store(&engine, &config);
        // The guard drops the account keyspace even when an assertion fails.
        let (account, _dropped) = unique_dropped_test_account();
        store.create_account(&account, "acct").await.unwrap();
        // Generated, not written in the source.
        let password = uuid::Uuid::new_v4().to_string();
        let hash = bcrypt::hash(&password, TEST_COST).unwrap();
        store
            .create_user(&account, "alice", Some(&hash))
            .await
            .unwrap();

        assert_eq!(
            store.verify_admin_password("", &password).await.unwrap(),
            None
        );
        assert_eq!(store.get_admin_password_hash("").await.unwrap(), None);

        let names = [
            ("", "alice"),
            ("", "nobody"),
            ("", ""),
            ("", "/"),
            (account.as_str(), ""),
        ];
        for (account_id, user_name) in names {
            let name = format!("{account_id:?}/{user_name:?}");
            assert_eq!(
                store
                    .get_user_password_hash(account_id, user_name)
                    .await
                    .unwrap(),
                None,
                "get_user_password_hash {name}"
            );
            let (verified, costs) = count_verifications(
                store.verify_iam_user_password(account_id, user_name, &password),
            )
            .await;
            assert!(!verified.unwrap(), "verify_iam_user_password {name}");
            assert_eq!(costs, [bcrypt::DEFAULT_COST], "bcrypt checks for {name}");
        }

        // The user without an empty part still signs in, against its own hash.
        let (verified, costs) =
            count_verifications(store.verify_iam_user_password(&account, "alice", &password)).await;
        assert!(verified.unwrap());
        assert_eq!(costs, [TEST_COST]);
        assert!(
            store
                .get_user_password_hash(&account, "alice")
                .await
                .unwrap()
                .is_some()
        );

        store.delete_account(&account).await.unwrap();
    }
}
