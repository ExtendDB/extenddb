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
