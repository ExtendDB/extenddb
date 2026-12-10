### Query and Scan read an `ExclusiveStartKey` value's type descriptors as DynamoDB does

**What changed** (#848, measured 2026-12-01). Query and Scan count the type
descriptors of each `ExclusiveStartKey` value, and of each value nested in its
`L` or `M`. A member that is not a descriptor, and a descriptor whose payload
is null, are not counted. A value with no counted descriptor, such as `{}`,
`{"X": "1"}` or `{"S": null}`, is refused with `The provided starting key is
invalid: Supplied AttributeValue is empty, must contain exactly one of the
supported datatypes`. A value with two or more is refused with `The provided
starting key is invalid: Supplied AttributeValue has more than one datatypes
set, must contain exactly one of the supported datatypes`. A value with one
reads as that descriptor, so `{"S": "a", "X": "1"}` and `{"NS": null, "S":
"a"}` read as the S value `a`. 1.1.0 counted every member, so it refused a
value with two members with the more than one text even when only one was a
descriptor. It gave the empty and more than one texts without the starting
key sentence, and it answered `SerializationException` for a descriptor that
it did not know or a payload of null, at the top level or nested.

**Who is affected.** Clients that read the text of these refusals. Clients
that handle `SerializationException` for a start key value with a descriptor
that is not known or a payload of null: such a value now gets a
`ValidationException`. Clients that send a start key value with a member
beside its descriptor: this release reads the value where 1.1.0 refused it. No
catalog migration or configuration change is required.
