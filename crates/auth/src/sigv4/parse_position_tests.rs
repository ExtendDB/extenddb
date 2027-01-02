// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Which item operation headers are read by position, and the answers for a
//! part with no '=' in them.

use super::parse_authorization;

/// Measured 2026-12-28 and 2026-12-29 in us-east-1 on PutItem and GetItem
/// with a valid body, each request twice, with the same answer each time.
/// The item operations read the parts by position only when the first
/// `Credential=` after a space holds a key ID and a `/`; otherwise by key.
#[test]
fn item_operation_reads_by_position_only_with_a_key_id() {
    let rows = [
        (
            "foo, SignedHeaders=host;x-amz-target, Z",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'XgOuDvOF83jfExNWpmQTo1KeInbqlrZPVxTr1JnOzjI='.",
        ),
        (
            "foo, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'UMnZ8mjxLLA0OYZt+gtg/dVEQSv/ZMBuuk8tLRHrwro='.",
        ),
        (
            "garbage, junk, SignedHeaders=host;x-amz-target",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'cK+kxDc/Y9B7Mg24TWQ4Kgz7AWuOqQwCxFMR6/h9EGc='.",
        ),
        (
            "garbage, SignedHeaders=host;x-amz-target, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=x1BmEz5Hn8eJER0aC6FYwen2vM41hKRmP0/EcWrOfU4=",
        ),
        (
            "garbage, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=wwzX65btaEfr9sQetJyZlTHvUHd52v55A7CVMvaW650=",
        ),
        (
            "garbage, Credential, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=bZPQKT6B10HTgg8nK9zGidKAjqwklFBr6KKj7Bh7lCI=",
        ),
        (
            "Cred, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'r69d35meBSKkWsIzb8FrwErY/AdimevK+4XAeAmonKM='.",
        ),
        (
            "Credential, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'FJoiak0fsTrp+/uKzYj9E1WXSMPlOpdrobWW8deOu0k='.",
        ),
        (
            "SignedHeaders, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=L3hHWJ6ls5fpLlmqeAvEyo2ElYVEB2vjE1o/FvkIdWo=",
        ),
        (
            "x, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'Rq7uNQWMxmev897ED83ZxHFru8Xg2p2/14jccFQLEQw='.",
        ),
        (
            "k=v, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=D2+qYC7MWjsefC+7HjhUMGaDFp0lzOLMY3IhC+rqhoc=",
        ),
        (
            "k=v, junk, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'kbzhVUQJLajXBSNVgfktCHkuV5TiUVLlMEoKIX0BPSQ='.",
        ),
        (
            "k=v, Credential, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=bWTcb3vVx12Tb9bX0nusljYTcMOvIeVkZQqWUP104h4=",
        ),
        (
            "credential, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'CHXbPlcTGTuImTCpo/IC/YqU+WHQzyj5ckK1gIqOMLE='.",
        ),
        (
            ", ,Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Credential, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'ImN/G7SU9r7bByREGc+RF3aBtqMbYH30peI7IxnXPRk='.",
        ),
        (
            ",Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, junk, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '5++SevR4WngI26VVzHMBIqvJZJB4mkVnI9CpKkCobSg='.",
        ),
        (
            ", ,garbage, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'mO8h8AIGWMfzNrBI7EoTugRlrvVLzBBoTB0TfU6tw/A='.",
        ),
        (
            "Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, junk",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'o68K1RJ6dspPnXS5OmnMwSKCAYP1dqau8z/Jb1BO8tk='.",
        ),
        (
            ", ,garbage, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=Fo1Ad2F+jcflTo5A7YehmWS4o0z7t6P2IS3DivedGP4=",
        ),
        (
            ", ,k=v, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=kZNfw5Cg5VB1LwFsjQ7aWMTc1mtjSbYTwuCwhE7Hyok=",
        ),
        (
            ", ,Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, junk, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'udPNWqTUFsPnG7nioOGtYzStKVrl3xI/hjgoZjSEEQo='.",
        ),
        (
            ", ,SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=YgkNhZOt+ikG/PueSb8YwMfVQXf78gCU50J6/COCops=",
        ),
        (
            "SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=VEggd5qHnLumKCr+S6BZcIFdJBTwlz9grrpAH4UzXHQ=",
        ),
        (
            "SignedHeaders=host;x-amz-target Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=dEhCcTGSZCvcC5R7MYOYtlNrjXNqgufvfZjk1WVp2y4=",
        ),
        (
            "Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, S1, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '1T3Zen8tFm1LiT6j1OeLp+wV9mLe6R/gRwX/ZpyFUdM='.",
        ),
        (
            "Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Sig, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'gtBRseenaINKlti4l7NsjT65ZfxU19el1VK3XhXKHZc='.",
        ),
        (
            "Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, signedheaders, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=qm3DENeOCND+izb3jat2NEeJaqTg0OT8OjItpiJ7Kjo=",
        ),
        (
            "Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Cred, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=fVoHmwktsD4e7j3RHaV/xuIJINFutoFF+5IPXzFOlxg=",
        ),
        (
            "C1, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'DvKn4X21dysOkUUfUgpNw6NbVZJQuhuEbRcEq39oVeg='.",
        ),
        (
            "c1, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=7vKDkFL5xYf0uF64w+riDD8sQaKWWpfJg7ixsj6FML0=",
        ),
        (
            "garbage, Signed, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'iaz/pv4I8jMQfV4XpSo+h0ep8boFDx2MOuqMnTjELfM='.",
        ),
        (
            "garbage, Cred, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=O5MX4ToV2RSd1qpRgW+P5/DUgaS8G9uej8PrO9DZt8A=",
        ),
        (
            "garbage, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=D06msKsb/d2LBQlH2AZQEeMfeup8L15epMza27h2WVc=",
        ),
        (
            "k=v, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=opzfaCkfj5UShe2FCGEYO67bsIwvJwTWgRhUhezcs6U=",
        ),
        (
            "garbage, Credential=a, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'cORZp1y086Ne1nhPJAgN/iAdt+2ZTEcLsiIc6G6JpB0='.",
        ),
        (
            "garbage, xCredential=a, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '148FLdtRcHSAXK41sz4PsRDZFHxRUJWSNvjgVqH0umY='.",
        ),
        (
            "garbage, Credential=AKIAIOSFODNN7EXAMPLE, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'JMZK/tKz6J8FtgO2r3hn1XMOrXfUMwm+K5HOkAjp+H0='.",
        ),
        (
            "garbage, Credential=AKIAIOSFODNN7EXAMPLE/, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=sp4H50YYWEmQGe4AL/3X9d5GjGxmWMxIZc9a2DiieE4=",
        ),
        (
            "garbage, Credential=AKIAIOSFODNN7EXAMPL/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'kpmqv+k5RktxbWQq/QF/z3WdZ+PjEDhp6vnjNgC/GmQ='.",
        ),
        (
            "garbage, Credential=AKIAIOSFODNN7EXAMPLEX/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '/aJUCwrFRm/Epb02+Vs2mBzVIBtjeUU2bLQvMQ93JJo='.",
        ),
        (
            "garbage, Credential=aaaaaaaaaaaaaaaaaaaa/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '7M3n9RhSIKSQb0lZzQCfuAMo7YKZGra5OCFFZwG3vMs='.",
        ),
        (
            "garbage,Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'FBv82/3nQl7d5ZbgDzqcmDmBrJoSscow9uuobkeVn1s='.",
        ),
        (
            "garbage,\t\tC, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'PaUhVev0YyXj9Gyo4HT7EpOfYKknKdIb3W3+vlvvQBo='.",
        ),
        (
            "garbage Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=aT7x8zgN6398WrrtljWf+fh9XQuOxiIhy4UhckNi1mc=",
        ),
        (
            "garbage, \tC, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'iiwfsFZyFGpqxcYFsjMyO539uPVlFr+FhYWHkylcYl8='.",
        ),
        (
            "garbage, Credential=a, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'N6FlEe7b0okUjoKJ3RbbaTv3S1/ykeUiyHeNHSFR8aA='.",
        ),
        (
            "k=v, Credential=a, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target",
            "Authorization header requires 'Signature' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=tOHn4eYH48zWBnMYt6I3dapeGwmsaTA87kG/V7eYrz8=",
        ),
        (
            "garbage, Credential=AKIA0000000000000000/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'WZitWmaCEwoztTr4j9zVMer0iCcmAPxY3KHHxc/noSk='.",
        ),
        (
            "garbage, Credential=ASIAIOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=VnDHwTb0RrUSQeXNpIY4U57GeRkT/LxCfLYOHgQme60=",
        ),
        (
            "garbage, Credential=ABIAIOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'ed3sEzVRndtS2S17bjjseWq5PE8YoPWt2Lbm1858uP4='.",
        ),
        (
            "garbage, Credential=AKIAIOSFODNN7EXAMPL-/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=u4SL/S7RUg9oktTGiEr9zJZxD7GquGbPu1zKAAK1pgA=",
        ),
        (
            "garbage, Credential=akiaiosfodnn7example/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'cPN0Bts87Ac5UXqoHGgiXSpaFH1SAKxr2PtfM4r8eEY='.",
        ),
        (
            "garbage, Credential=AKIA9OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '5HNmCkaMPZX+u6/VEB+RyT3PAQ3l+Vyn4nBnyL3wIxY='.",
        ),
        (
            "garbage, Credential=AKIAaOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'vhppw7lHJs+M64n9A+f6z9wGR7yKSKBHmiiXguOhKBg='.",
        ),
        (
            "garbage, Credential=APKAIOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=KSC8E0UoFvbk06x6GYsB7s9UrDTw3bP3erRmmZwCVcM=",
        ),
        (
            "garbage, Credential=AROAIOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '7LqFycQVGcR19jAlmRQrIlqeR+CCx15Vun793tLPK/8='.",
        ),
        (
            "garbage, Credential=AKIAIOSFODNN7EXAMPL=/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=Hv1HDP4+rmFP41SW08f0XGBWpeEZHtOclORYNcDecEo=",
        ),
        (
            "garbage, Credential=AKIA7OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=3hNWrmQ+45J0ZLO6ZEwWP+SomMChoDnSMW8V1EUlXLU=",
        ),
        (
            "garbage, Credential=ASIA0OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'EdX4sRWi3ek2e0OaPRsEWP2Ua3qzdVLmBff/EqgxpDs='.",
        ),
        (
            "garbage,Credential=a, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=dBFrIUVo4Q70RwUMqPY8jYBiNzkDXkadQxBbOjSAwoM=",
        ),
        (
            "garbage,Credential=AKIAIOSFODNN7EXAMPLE/x, k=v, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'N+MEok5SJRAmMZVvOefmS+M8gIXDmZFNfXPS+chqg4g='.",
        ),
        (
            "garbage, Credential=a Credential=AKIAIOSFODNN7EXAMPLE/x, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'dWD+qpoaLtFySeWFSbPdXshpwLosKM2eXdaTc9UT6dU='.",
        ),
        (
            "k=v,\u{a0}, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=Czdxts9G9Ht9yiUZaWwGId9borghN0OArGs6LwtpdG4=",
        ),
        (
            "SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000,\u{85}",
            "Authorization header requires 'Credential' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=8Piertd6oiRy0HFby1k4vPSO1aZ6dv84DLXrJpD3J/g=",
        ),
    ];
    for (pairs, want) in rows {
        let header = format!("AWS4-HMAC-SHA256 {pairs}");
        let bytes: Vec<u8> = header.chars().map(|ch| u8::try_from(ch).unwrap()).collect();
        let got = parse_authorization(&bytes, true, true)
            .err()
            .map(|e| e.message().to_owned());
        assert_eq!(got.as_deref(), Some(want), "{header:?}");
    }
}

/// Measured 2026-12-29 in us-east-1 on GetItem (`true`) and DescribeTable
/// (`false`), each request twice, with the same answer each time. `None` is a
/// header the service parses: it then refuses the scope date. The rows with
/// the scope date 20261231 were measured that day, and there `None` is a
/// header the service parses before it refuses the unknown key.
#[test]
fn algorithm_separators_and_key_id_form() {
    let rows = [
        (
            "Bearer Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000, garbage",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'P9TyPgnHDoFXJA5hDs7O8j9Hd5cVOU1WTghnCsdpk6Q='.",
            ),
        ),
        (
            "Bearer Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            true,
            Some("Missing Authentication Token"),
        ),
        (
            "bearer Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000, garbage",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'aCyT/3L26gAG52qHQWTxGnOsa4V5pR4/+ziXGnStDzk='.",
            ),
        ),
        (
            "AWS4-X Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-X Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Sx, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-X Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-HMAC-SHA256, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            true,
            Some(
                "Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=AiPJAtY3tbYf715lg7VpYnIv9YByYHEd26cbS6cGWUA=",
            ),
        ),
        (
            "AWS4-HMAC-SHA256, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target",
            true,
            Some(
                "Authorization header requires 'Signature' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=V8ix1T9OqEALPrjNLD5xJOFZnM/gYs6NqtarJpbLPEU=",
            ),
        ),
        (
            "AWS4-HMAC-SHA256, garbage, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=PzH+PirNg+Gt7G7QCKZ2EDaQ+8yvXkl9o64fGxCWBCQ=",
            ),
        ),
        (
            "AWS4-X, Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-HMAC-SHA512 Credential=AKIAIOSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-HMAC-SHA512'. "),
        ),
        (
            "AWS4-X Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, junk, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'aHdsMQX+1+hIoVtQw1B9NNotsMuHFGtsd+G1EoItoc4='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKIA\u{a0}OSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'GyAddRUbchRV7KyUxDF5fnzuCxFoR6LsyyWUvlywUMU='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKIA\u{85}OSFODNN7EXAMPLE/20261228/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '5apDDePCObbSwOOIfOnu1oSHhkkDB83HAG3luAPxRmU='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000\u{a0}garbage",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'egOZ7q98ziunOn192NY3uGb1arlPYknCMbuOFn6cx7g='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000\u{85}garbage",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '4L+msKrFZmKWBEMCLtyj/5XafI8rJxGQ7W6MqKTPsTk='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000\u{a1}garbage",
            true,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request\u{a0}SignedHeaders=host;x-amz-target\u{a0}Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, \u{a0}\u{a0}, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, \u{a0}\u{85}, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000, x\u{a0}=v",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'aGCfWif+s8/lQCIixGe0kVdN/mQxEYjP3QSpkywH3E0='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000, \u{a0}=v",
            true,
            Some(
                "Invalid key=value pair (missing key) in Authorization header (hashed with SHA-256 and encoded with Base64): '+DU0sSMiI0uWJ2bQG+uw1Hr/y5vgPze7m0nw6CEHyRg='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIAIOSFODNN7EXAMPLE",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'z2/pxh3tmTsYT/E+VFi+y35Yb4iHpKkQanHQ03njMK4='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIAIOSFODNN7EXAMPL",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'KQvDsytui6E2y5i/CiSVkucATIUcEn3W5sRbYOEP5Uc='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIAIOSFODNN7EXAMPLE/",
            true,
            Some(
                "Authorization header requires 'Credential' parameter. Authorization header requires 'Signature' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=p38B9rSdFYNJns8/XZHO1hf1D7cTCI04KZ5AUnLzeLI=",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIA0OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'BJl7yh4v/7OjymMyCBuTdv47j67/0KDYKOQZVFTb7h8='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIA1OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'WoeC85jilfXAxJ7Hs6nVGfBNf59fnJi4YmFX2DnQ3Nw='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIA8OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'NXG9/fEQ0UcF32hchwHpAHSVrlCB8/R2ypyc3sGQxOw='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIA9OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '5HNmCkaMPZX+u6/VEB+RyT3PAQ3l+Vyn4nBnyL3wIxY='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIAZOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=/ul2CCw4g7FIqbhwawZ151WclO48bdUQLTsofCG8zYk=",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIAAOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=B3siifwynewVY6HItPK1CGMreCU0Yo+UY8WZg1psZG8=",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIABOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=MoEa4xAjoUU8DzWrAphSXepWWtC4PHRW6boxwMU69+c=",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIAQOSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=I1enb80qFBMCsPBAbyHGTRnkuS+Tk23i3GmKTDoq75c=",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIA@OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '/GkJN/gZtVq0xCyZJf6gthM9wyxln2LWmNWjS7dreSk='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 garbage, Credential=AKIA[OSFODNN7EXAMPLE/20261228, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'fOv5qtmt7JaFCcVUt1lQFmzBtuIV9Ygzy5gu+Lj/Ios='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000\u{a0}garbage",
            false,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'egOZ7q98ziunOn192NY3uGb1arlPYknCMbuOFn6cx7g='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000\u{85}garbage",
            false,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '4L+msKrFZmKWBEMCLtyj/5XafI8rJxGQ7W6MqKTPsTk='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000\u{a1}garbage",
            false,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request\u{a0}SignedHeaders=host;x-amz-target\u{a0}Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, \u{a0}\u{a0}, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 Credential=AKID/20261228/us-east-1/dynamodb/aws4_request, \u{a0}\u{85}, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            None,
        ),
        (
            "AWS4-HMAC-SHA256 SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000, x\u{a0}=v",
            false,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'aGCfWif+s8/lQCIixGe0kVdN/mQxEYjP3QSpkywH3E0='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256 SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000, \u{a0}=v",
            false,
            Some(
                "Invalid key=value pair (missing key) in Authorization header (hashed with SHA-256 and encoded with Base64): '+DU0sSMiI0uWJ2bQG+uw1Hr/y5vgPze7m0nw6CEHyRg='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256\u{a0}Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            None,
        ),
        (
            "AWS4-HMAC-SHA256\u{a0}Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            None,
        ),
        (
            "AWS4-HMAC-SHA256\u{85}Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            None,
        ),
        (
            "AWS4-HMAC-SHA256\u{85}Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            None,
        ),
        (
            "AWS4-X\u{a0}Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-X\u{a0}Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-X,y Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-X,y Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        // Measured 2026-12-31 on DescribeTable and ListTables (#3136).
        (
            "AWS4-X,y Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-target, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'NHC1SeHZxTDQVzmKzl/+VSxLNU/5sp+ueq462e1B79Y='.",
            ),
        ),
        (
            "AWS4-X,y Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000, SignedHeaders=host;x-amz-target",
            false,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'JEkl06A7BaInWuNxY/Y+NRiFYyrY1qCWnuXuuyGvNgg='.",
            ),
        ),
        (
            "AWS4-HMAC-SHA256\u{a0}garbage, Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): 'af7KNWIeGt8TLh0Uj7ny0LjRQqS2troJUnnMIRXTKZM='.",
            ),
        ),
        (
            "AWS4-X\u{a0}garbage, Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            true,
            Some("Unsupported AWS 'algorithm': 'AWS4-X'. "),
        ),
        (
            "AWS4-X\u{a0}garbage, Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, Signature=0000000000000000000000000000000000000000000000000000000000000000",
            false,
            Some(
                "Invalid key=value pair (missing equal-sign) in Authorization header (hashed with SHA-256 and encoded with Base64): '1f5bnvUCTvq46vAQLNr7qy8VI1iuFn10cMxGwuHJRfs='.",
            ),
        ),
    ];
    for (header, by_position, want) in rows {
        let bytes: Vec<u8> = header.chars().map(|ch| u8::try_from(ch).unwrap()).collect();
        let got = parse_authorization(&bytes, true, by_position)
            .err()
            .map(|e| e.message().to_owned());
        assert_eq!(got.as_deref(), want, "{header:?} {by_position}");
    }
}

/// Measured 2026-12-31 in us-east-1 on GetItem, PutItem and BatchWriteItem,
/// each request twice: the byte A0 or 85 ends the algorithm before a read by
/// position, as a space does.
#[test]
fn a0_and_85_end_the_algorithm_before_a_read_by_position() {
    // shortcut: the sentences only, since DynamoDB hashes the bytes as sent
    // here (#3000); compare the whole text once that is fixed.
    let want = "Authorization header requires 'Credential' parameter. Authorization header requires 'SignedHeaders' parameter. (Hashed with SHA-256 and encoded with Base64) Authorization=";
    for sep in ['\u{a0}', '\u{85}'] {
        let header = format!(
            "AWS4-HMAC-SHA256{sep}garbage, Credential=AKIAIOSFODNN7EXAMPLE/20261231/us-east-1/dynamodb/aws4_request, Signature={}",
            "0".repeat(64)
        );
        let bytes: Vec<u8> = header.chars().map(|ch| u8::try_from(ch).unwrap()).collect();
        let got = parse_authorization(&bytes, true, true).unwrap_err();
        assert!(got.message().starts_with(want), "{header:?} {got:?}");
    }
}
