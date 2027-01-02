### A refused role session is named by its STS ARN, with the policy type that refused it

**What changed** (#817). The AccessDeniedException text and the log line of a refused role session name the principal as `arn:aws:sts::<account>:assumed-role/<role>/<session>`, as Amazon DynamoDB does. Before this change they used `arn:aws:iam::<account>:assumed-role/...`. The clause at the end of the text now names the policy type that refused the request: an identity-based policy, a permissions boundary or a session policy. An explicit Deny gives "with an explicit deny in a <type>", and a missing Allow gives "because no <type> allows the <action> action". IAM users with a permissions boundary get the boundary clauses too.

**Who is affected.** Clients and tests that match the full AccessDenied text. No catalog migration or configuration change is required.
