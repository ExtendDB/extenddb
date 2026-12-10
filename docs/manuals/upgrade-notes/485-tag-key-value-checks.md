### TagResource, UntagResource and CreateTable check tag keys and values against DynamoDB's rules

**What changed.** TagResource, UntagResource and CreateTable answer `ValidationException` for a tag key or value outside the rules below (#485). 1.1.0 and earlier releases stored any key and value, except a key or value with U+0000, which PostgreSQL answered with `InternalServerError` and did not store (#903). The tags are checked ahead of the table's existence and, for a table ARN, ahead of its partition, service and region, so a bad tag aimed at a missing table or at a table ARN in another region gets `ValidationException`, where 1.1.0 answered `ResourceNotFoundException` or `Invalid TableArn`. The rules:

- A key holds 1 to 128 UTF-16 code units, and a value holds 0 to 256.
- A key or a value holds only the letters, numbers and separators of Unicode 13.0, and the characters `_ . : / = + - @`.
- The three operations refuse a key that starts with `aws:`, in any letter case.
- TagResource and CreateTable also refuse a key with `ſ` (U+017F) in place of the `s` of `aws:`, such as `awſ:foo`. UntagResource accepts it, as DynamoDB does.

**Who is affected.** A client that sends a tag outside these rules now gets `ValidationException`, where 1.1.0 stored the tag, or removed it on UntagResource. A tag that an earlier release stored outside these rules stays on its table after the upgrade. ListTagsOfResource lists it, and `aws:ResourceTag` conditions in IAM policies match it as before. If only its value is outside the rules, UntagResource with its key removes the tag. If UntagResource refuses its key, only DeleteTable removes the tag.

**Before upgrading**, list the tags of each table with ListTagsOfResource. With UntagResource, remove each tag whose key is outside these rules: 1.1.0 accepts any key in UntagResource. No catalog migration is required.
