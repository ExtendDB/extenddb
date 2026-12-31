### Legacy KeyConditions no longer shadow request values named `:_kc_*`

**What changed** (#1399). A `Query` that uses the legacy `KeyConditions` parameter now returns the items Amazon DynamoDB returns when a `FilterExpression` or `ProjectionExpression` uses a value named `:_kc_pk`, `:_kc_sk`, `:_kc_sk_lo`, `:_kc_sk_hi`, `:_kc_eq<i>` or `:_kc_ne<i>_*`. Before this change, ExtendDB replaced the request value with the value of the key condition, so the filter compared against the wrong value and the query returned other items. For example, with `KeyConditions` on `pk = alice`, `FilterExpression foo = :_kc_pk` and `:_kc_pk` set to `bob`, the old answer used `alice` and the new answer uses `bob`.

**Who is affected.** Clients that send `KeyConditions` together with a value named like this in a `FilterExpression` or `ProjectionExpression`. No catalog migration or configuration change is required.
