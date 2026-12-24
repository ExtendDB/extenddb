### PartiQL lists the valid types of an attribute_type refusal in the service's order

**What changed** (#1040). A PartiQL statement whose `attribute_type` call names a type outside the ten type codes gets `Invalid attribute type name found; type: X, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}`, as Amazon DynamoDB sends it (measured 2026-12-24 in `ExecuteStatement`, `ExecuteTransaction` and `BatchExecuteStatement`). Before this change, ExtendDB listed the types as `{S,SS,N,NS,B,BS,BOOL,NULL,L,M}`. A condition or filter expression keeps that order, as DynamoDB does.

**Who is affected.** Clients and tests that expect the earlier text from a PartiQL statement. No catalog migration or configuration change is required.
