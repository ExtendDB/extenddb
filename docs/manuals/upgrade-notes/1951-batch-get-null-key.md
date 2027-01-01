### BatchGetItem refuses a key value of type NULL and checks table name lengths first

**What changed** (#2257, fixes #1951). BatchGetItem refuses a key that holds a top-level value of type NULL, `{"NULL": true}` or `{"NULL": false}`, with `ValidationException` and `The supplied Item contains a null AttributeValue`, as Amazon DynamoDB does (measured 2026-12-13 to 2026-12-17). It makes the check as it compares the keys of a table for duplicates. The check comes ahead of the key number check and the table lookup. It also comes ahead of the refusal of an empty set or of a set member given twice, and of the key schema check. Before this change, BatchGetItem gave these answers to such a key:

- `ResourceNotFoundException` on a table that does not exist, and `The provided key element does not match the schema` on a table that exists.
- `Null attribute value types must have the value of true` for `{"NULL": false}`.
- The text of a duplicate key, a malformed number, or a set that is empty or holds a member twice, when the request held one.

DynamoDB reads some bodies in a later pass, for example a body with the key value `{"S": "a", "X": "1"}` or the `B` text `_w==`. In such a body it does not refuse `{"NULL": true}`, and it answers `{"NULL": false}` with `Null attribute value types must have the value of true`. BatchGetItem now does the same (measured 2027-01-01). For example, `[{"pk": {"NULL": true}}, {"pk": {"S": "a", "X": "1"}}]` gets `ResourceNotFoundException`. `[{"pk": {"L": [{"NULL": false, "S": "a"}]}}, {"pk": {"NULL": true}}]` gets `Null attribute value types must have the value of true`. Before this change, BatchGetItem answered both with `Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes`. Some other faults in such a body still get another answer than the one DynamoDB gives. One of them is an empty set beside a member that is not a type descriptor.

BatchGetItem also checks the length of each table name right after the table and key counts. A name of a bad length now answers ahead of the parameter, projection, duplicate key, NULL key and number checks of every table. Before this change, it answered those faults first.

**Who is affected.** Clients that match `ResourceNotFoundException`, `Provided list of item keys contains duplicates`, `The parameter cannot be converted to a numeric value` or the other texts above for these requests. No catalog migration or configuration change is required.
