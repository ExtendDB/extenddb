// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests of the secret file rule. The rule's judgement is one table over
//! `fstat` facts and ACL entries, so that root-owned files and other
//! users' ids are covered without root.

use super::*;

/// The server's ids in the judgement table: the image's uid and gid.
const SERVER: Ids = Ids {
    uid: 10001,
    gid: 10001,
};

/// An ACL entry with no id, for the owner, owning group, mask and others.
fn base(tag: u16, perm: u16) -> AclEntry {
    AclEntry {
        tag,
        perm,
        id: u32::MAX,
    }
}

fn named(tag: u16, perm: u16, id: u32) -> AclEntry {
    AclEntry { tag, perm, id }
}

fn facts(uid: u32, gid: u32, mode: u32) -> FileFacts {
    FileFacts {
        regular: true,
        uid,
        gid,
        mode,
    }
}

/// Checks 3 and 4: each case is the file's owner, group, mode and ACL, the
/// server's ids, and `None` for a file the rule accepts or a part of the
/// refusal.
#[test]
fn the_file_rule_judges_owner_mode_and_acl() {
    const R: u16 = 4;
    const RW: u16 = 6;
    // systemd's tmpfs credential: root:root at 0400 with an entry for the
    // service user, which the kernel reports as 0440 (the mask).
    let systemd = |user: u32, group_obj: u16| {
        vec![
            base(ACL_USER_OBJ, R),
            named(ACL_USER, R, user),
            base(ACL_GROUP_OBJ, group_obj),
            base(ACL_MASK, R),
            base(ACL_OTHER, 0),
        ]
    };
    let not_regular = FileFacts {
        regular: false,
        ..facts(SERVER.uid, SERVER.gid, 0o600)
    };
    let in_group_0 = Ids { gid: 0, ..SERVER };
    /// What the case is, the file, its ACL, the server's ids, the refusal.
    type Case = (
        &'static str,
        FileFacts,
        Option<Vec<AclEntry>>,
        Ids,
        Option<&'static str>,
    );
    let cases: Vec<Case> = vec![
        (
            "own file 0600",
            facts(10001, 10001, 0o600),
            None,
            SERVER,
            None,
        ),
        (
            "own file 0400",
            facts(10001, 10001, 0o400),
            None,
            SERVER,
            None,
        ),
        (
            "own file 0640, the server's group",
            facts(10001, 10001, 0o640),
            None,
            SERVER,
            Some(
                "has mode 0640, which gives its group (gid 10001) access, and group access is \
                 accepted only on a file that root owns",
            ),
        ),
        (
            "own file, the server's group readable through the ACL",
            facts(10001, 10001, 0o640),
            Some(vec![
                base(ACL_USER_OBJ, RW),
                base(ACL_GROUP_OBJ, R),
                base(ACL_MASK, R),
                base(ACL_OTHER, 0),
            ]),
            SERVER,
            Some(
                "gives its group (gid 10001) access through its access control list, and group \
                 access is accepted only on a file that root owns",
            ),
        ),
        (
            "systemd tmpfs: root owner, named-user entry for the server",
            facts(0, 0, 0o440),
            Some(systemd(10001, 0)),
            SERVER,
            None,
        ),
        (
            "root owner, named-user entry for another user",
            facts(0, 0, 0o440),
            Some(systemd(10002, 0)),
            SERVER,
            Some("entry for uid 10002, which is not the server's user (uid 10001)"),
        ),
        (
            "root owner, the owning group readable through the ACL",
            facts(0, 0, 0o440),
            Some(systemd(10001, R)),
            SERVER,
            Some("gives its group (gid 0) access through its access control list"),
        ),
        (
            "the owning group readable through the ACL, the server's group",
            facts(0, 10001, 0o440),
            Some(systemd(10001, R)),
            SERVER,
            None,
        ),
        (
            "Kubernetes fsGroup: root owner, group 10001, 0440",
            facts(0, 10001, 0o440),
            None,
            SERVER,
            None,
        ),
        (
            "Kubernetes fsGroup, server with effective group 0",
            facts(0, 10001, 0o440),
            None,
            in_group_0,
            Some(
                "gives its group (gid 10001) access, and that group is not the server's group (gid 0)",
            ),
        ),
        (
            "group-readable, root owner, the group is not the server's",
            facts(0, 20, 0o640),
            None,
            SERVER,
            Some("has mode 0640, which gives its group (gid 20) access"),
        ),
        (
            "readable by others",
            facts(10001, 10001, 0o604),
            None,
            SERVER,
            Some("has mode 0604, which gives other users access"),
        ),
        (
            "owned by another user",
            facts(10002, 10001, 0o600),
            None,
            SERVER,
            Some("is owned by uid 10002; root or the server's user (uid 10001) must own it"),
        ),
        (
            "not a regular file",
            not_regular,
            None,
            SERVER,
            Some("is not a regular file"),
        ),
        (
            "named-group entry for another group",
            facts(10001, 10001, 0o640),
            Some(vec![
                base(ACL_USER_OBJ, RW),
                base(ACL_GROUP_OBJ, 0),
                named(ACL_GROUP, R, 30),
                base(ACL_MASK, R),
                base(ACL_OTHER, 0),
            ]),
            SERVER,
            Some("entry for gid 30, which is not the server's group (gid 10001)"),
        ),
        (
            "named-group entry for the server's group, another owning group",
            facts(10001, 20, 0o640),
            Some(vec![
                base(ACL_USER_OBJ, RW),
                base(ACL_GROUP_OBJ, 0),
                named(ACL_GROUP, R, 10001),
                base(ACL_MASK, R),
                base(ACL_OTHER, 0),
            ]),
            SERVER,
            Some(
                "entry for the server's group (gid 10001), and group access is accepted only on \
                 a file that root owns",
            ),
        ),
        (
            "root owner, named-group entry for the server's group, another owning group",
            facts(0, 20, 0o440),
            Some(vec![
                base(ACL_USER_OBJ, R),
                base(ACL_GROUP_OBJ, 0),
                named(ACL_GROUP, R, 10001),
                base(ACL_MASK, R),
                base(ACL_OTHER, 0),
            ]),
            SERVER,
            None,
        ),
        (
            "an ACL entry for others that grants access",
            facts(10001, 10001, 0o600),
            Some(vec![
                base(ACL_USER_OBJ, RW),
                base(ACL_GROUP_OBJ, 0),
                base(ACL_OTHER, R),
            ]),
            SERVER,
            Some("entry that gives other users access"),
        ),
    ];
    for (what, facts, acl, ids, refusal) in cases {
        let got = judge(&facts, acl.as_deref(), ids);
        match refusal {
            None => assert_eq!(got, Ok(()), "{what}"),
            Some(part) => {
                let reason = got.expect_err(what);
                assert!(
                    reason.contains(part),
                    "{what}: the refusal does not contain {part:?}"
                );
            }
        }
    }
}

/// The attribute's layout: a version word of 2, then whole 8-byte entries of
/// known tags.
#[test]
fn the_acl_attribute_parses_only_in_the_kernel_layout() {
    let entry = |tag: u16, perm: u16, id: u32| {
        let mut bytes = tag.to_le_bytes().to_vec();
        bytes.extend(perm.to_le_bytes());
        bytes.extend(id.to_le_bytes());
        bytes
    };
    let value = |version: u32, entries: &[Vec<u8>]| {
        let mut bytes = version.to_le_bytes().to_vec();
        for e in entries {
            bytes.extend(e);
        }
        bytes
    };
    let owner = entry(ACL_USER_OBJ, 6, u32::MAX);
    let user = entry(ACL_USER, 4, 10001);
    let one = std::slice::from_ref(&owner);
    /// What the case is, the attribute's bytes, and its entries.
    type Case = (&'static str, Vec<u8>, Option<Vec<AclEntry>>);
    let cases: Vec<Case> = vec![
        (
            "two entries",
            value(2, &[owner.clone(), user]),
            Some(vec![base(ACL_USER_OBJ, 6), named(ACL_USER, 4, 10001)]),
        ),
        ("version 1", value(1, one), None),
        ("a cut entry", value(2, one)[..11].to_vec(), None),
        ("an unknown tag", value(2, &[entry(0x40, 4, 0)]), None),
        ("no version word", vec![2, 0], None),
    ];
    for (what, bytes, expected) in cases {
        assert_eq!(parse_acl(&bytes), expected, "{what}");
    }
}
