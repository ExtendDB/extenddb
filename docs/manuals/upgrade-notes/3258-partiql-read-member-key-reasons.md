### An ExecuteTransaction read gives each member its own key reason

**What changed** (fixes #3258, measured 2027-01-02). In an `ExecuteTransaction` of `SELECT` statements, each member now gets its own reason in one cancellation, as in Amazon DynamoDB. The reasons cover a missing table, a key that does not match the schema and a key over its size limit. Before this change, only the first member with an empty key value or a key over its size limit got a reason. The other members got `None`. Such a member also got `None` when another member had a missing table or a key value of the wrong type.

**Who is affected.** Clients and tests that read the cancellation reasons of an `ExecuteTransaction` read in which two or more members have a fault. No catalog migration or configuration change is required.
