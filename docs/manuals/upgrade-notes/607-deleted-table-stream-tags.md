### Tag calls on a deleted table's stream ARN are served

**What changed** (#607). Once DeleteTable finishes, ListTagsOfResource, TagResource and UntagResource on the table's stream ARN are served for as long as the stream stays describable, as on DynamoDB (measured 2026-12-04): ListTagsOfResource answers the stream's tags, and TagResource and UntagResource change them. While no table has the name, the table ARN, a stream label the table never had, and a table name that never existed answer `ResourceNotFoundException`. Once a table has the name again, a tag call on any stream label under it is served, including a label the table never had (#452). Earlier releases answered `ResourceNotFoundException` for every stream ARN of a deleted table.

**Who is affected.** A client that expects a tag call on a deleted table's stream ARN to answer `ResourceNotFoundException` gets the stream's tags instead. No catalog migration or configuration change is required beyond migration 14 of #518.
