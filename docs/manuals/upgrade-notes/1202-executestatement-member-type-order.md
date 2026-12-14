### ExecuteStatement answers the first member of the wrong JSON type in written order

**What changed** (#1202). `ExecuteStatement` checked the JSON type of `Parameters` before every other member, and read a number `NextToken` as no token. It now checks `Parameters`, `Limit` and `NextToken` in the order the request writes them and answers the first of the wrong type with a `SerializationException`. A number `NextToken` is refused with `NUMBER_VALUE cannot be converted to String`. Other JSON types of `NextToken` are not measured on DynamoDB and are still read as no token.

**Who is affected.** Clients that send a request with two members of the wrong JSON type, or a number as `NextToken`. Such a request used to run the statement or answer for `Parameters`. A request whose members have the right types is unchanged.
