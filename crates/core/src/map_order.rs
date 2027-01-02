// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The order in which the service visits the members of one request map.

/// The members of a map in the order the service visits them, given in the
/// order the request sends them: the iteration order of a Java `HashMap`
/// filled from the request's map. The service prints the maps of a statement
/// list's echo in this order (measured 2026-11-02 on maps of 2, 3, 4, 6, 12,
/// 13, 24 and 48 members). It checks the values of one
/// `ExpressionAttributeValues` map and the members of one PartiQL parameter
/// map in this order too (measured 2026-11-12 and 2026-11-19 on maps of 2, 3
/// and 4 members). For two malformed keys of `ExpressionAttributeValues` and
/// for two empty names of `ExpressionAttributeNames`, the service named
/// either member from one send to the next. `ExtendDB` checks the keys of
/// both placeholder maps, and the names, in this order too, by its own
/// choice.
///
/// The table has, at first, the smallest power of two of buckets at or above
/// `size / 0.75` rounded up, and grows as [`table_order`] says. A key sits in
/// the bucket its Java `String.hashCode` picks once the hash's high 16 bits
/// are folded into its low 16 by exclusive or. The buckets come in ascending
/// order, and the keys of one bucket in the order [`table_order`] gives.
///
/// The keys are taken in the order `members` yields them, each key once. For
/// a parsed request that is the request's order in every build that includes
/// the server: its crate turns on serde_json's `preserve_order` feature.
pub fn hash_map_order<K: AsRef<str>, V>(members: impl IntoIterator<Item = (K, V)>) -> Vec<(K, V)> {
    let members: Vec<(K, V)> = members.into_iter().collect();
    let buckets = presized_buckets(members.len());
    table_order(members, |(key, _)| key.as_ref(), buckets)
}

/// The names in the iteration order of a Java `HashSet` that has `buckets`
/// buckets at first, a power of two, given in the order they are added. A
/// name added again keeps its first place. The table grows as
/// [`table_order`] says.
pub fn hash_set_order<'a>(
    names: impl IntoIterator<Item = &'a str>,
    buckets: usize,
) -> Vec<&'a str> {
    let mut added = std::collections::HashSet::new();
    let names: Vec<&str> = names
        .into_iter()
        .filter(|name| added.insert(*name))
        .collect();
    table_order(names, |name| name, buckets)
}

/// `items` in the order a Java 17 `HashMap` table of `buckets` buckets at
/// first lists the keys `key` gives, after it takes them in turn, each key
/// once. Java's steps, from `java.util.HashMap`:
///
/// - A key goes to the end of the list of its bucket. When the bucket then
///   holds nine keys or more, a table of fewer than 64 buckets doubles, and a
///   larger table makes the bucket a red-black tree. So a bucket that holds
///   nine keys or more after a doubling to 64 buckets becomes a tree at its
///   next key. Then the table doubles when it holds more than three quarters
///   of its buckets.
/// - A tree orders its keys by hash as a signed 32-bit number, then by
///   `String.compareTo`. Its bucket keeps the list of its keys. A bucket made
///   a tree keeps the order of its list, and a key that joins the tree later
///   goes into the list after its parent in the tree. After each step the
///   root moves to the front of the list.
/// - A resize splits each bucket in list order. A part of a tree that has 6
///   keys or fewer becomes a plain list. A larger part becomes a new tree, or
///   keeps its tree when the other part is empty.
fn table_order<T>(items: Vec<T>, key: impl Fn(&T) -> &str, buckets: usize) -> Vec<T> {
    let keys: Vec<&str> = items.iter().map(key).collect();
    let mut table = Table {
        hashes: keys.iter().copied().map(spread_hash).collect(),
        keys,
        bins: vec![Bin::default(); buckets],
        nodes: vec![Node::default(); items.len()],
    };
    for item in 0..items.len() {
        table.put(item);
    }
    let order = table.bins.iter().flat_map(|bin| table.chain(bin.first));
    let order: Vec<usize> = order.collect();
    let mut items: Vec<Option<T>> = items.into_iter().map(Some).collect();
    order.into_iter().filter_map(|i| items[i].take()).collect()
}

/// A Java `HashMap` table of the indexes of `keys`. The keys of one bucket
/// are a list linked through `nodes`, as Java links them, so that no step
/// costs more than it costs Java.
struct Table<'k> {
    keys: Vec<&'k str>,
    hashes: Vec<u32>,
    bins: Vec<Bin>,
    nodes: Vec<Node>,
}

/// One bucket: the first key of its list, and whether Java made it a tree.
#[derive(Clone, Copy, Default)]
struct Bin {
    first: Option<usize>,
    tree: bool,
}

/// The links of one key: its neighbours in the list of its bucket, and its
/// links in the bucket's tree (`HashMap.TreeNode`), with the children on
/// sides 0 (left) and 1 (right).
#[derive(Clone, Copy, Default)]
struct Node {
    prev: Option<usize>,
    next: Option<usize>,
    parent: Option<usize>,
    child: [Option<usize>; 2],
    red: bool,
}

impl Table<'_> {
    /// `HashMap.putVal` of the key `item`, the next one taken.
    fn put(&mut self, item: usize) {
        let at = self.hashes[item] as usize & (self.bins.len() - 1);
        let bin = self.bins[at];
        if let (true, Some(root)) = (bin.tree, bin.first) {
            let (root, parent) = self.link(root, item);
            self.link_after(at, Some(parent), item);
            self.move_to_front(at, root);
        } else {
            self.link_after(at, self.chain(bin.first).last(), item);
            if self.chain(self.bins[at].first).count() > 8 {
                if self.bins.len() < 64 {
                    self.resize();
                } else {
                    self.bins[at].tree = true;
                    self.treeify(at);
                }
            }
        }
        if item + 1 > self.bins.len() * 3 / 4 {
            self.resize();
        }
    }

    /// `HashMap.resize`, with `TreeNode.split` for a tree.
    fn resize(&mut self) {
        let bit = self.bins.len();
        let old = std::mem::replace(&mut self.bins, vec![Bin::default(); bit * 2]);
        for (at, bin) in old.into_iter().enumerate() {
            let (low, high): (Vec<usize>, Vec<usize>) = self
                .chain(bin.first)
                .partition(|&item| self.hashes[item] as usize & bit == 0);
            let both = !low.is_empty() && !high.is_empty();
            for (at, part) in [(at, low), (at + bit, high)] {
                self.bins[at].tree = bin.tree && part.len() > 6;
                for &item in part.iter().rev() {
                    self.link_after(at, None, item);
                }
                if self.bins[at].tree && both {
                    self.treeify(at);
                }
            }
        }
    }

    /// The keys of a list in order, from its first key.
    fn chain(&self, first: Option<usize>) -> impl Iterator<Item = usize> {
        std::iter::successors(first, |&item| self.nodes[item].next)
    }

    /// Link `item` into the list of bucket `at` after `prev`, or first.
    fn link_after(&mut self, at: usize, prev: Option<usize>, item: usize) {
        let next = prev.map_or(self.bins[at].first, |prev| self.nodes[prev].next);
        self.nodes[item].prev = prev;
        self.nodes[item].next = next;
        match prev {
            Some(prev) => self.nodes[prev].next = Some(item),
            None => self.bins[at].first = Some(item),
        }
        if let Some(next) = next {
            self.nodes[next].prev = Some(item);
        }
    }

    /// `TreeNode.moveRootToFront`.
    fn move_to_front(&mut self, at: usize, root: usize) {
        let Node { prev, next, .. } = self.nodes[root];
        match prev {
            Some(prev) => self.nodes[prev].next = next,
            None => self.bins[at].first = next,
        }
        if let Some(next) = next {
            self.nodes[next].prev = prev;
        }
        self.link_after(at, None, root);
    }

    /// `TreeNode.treeify`: the keys of bucket `at` join a new tree in list
    /// order, then its root moves to the front.
    fn treeify(&mut self, at: usize) {
        let list: Vec<usize> = self.chain(self.bins[at].first).collect();
        let mut root = list[0];
        self.nodes[root].parent = None;
        self.nodes[root].child = [None; 2];
        self.nodes[root].red = false;
        for &item in &list[1..] {
            root = self.link(root, item).0;
        }
        self.move_to_front(at, root);
    }

    /// Link `item` as a leaf of the tree under `root` (`treeify` and
    /// `putTreeVal`), then balance the tree. Gives the new root and the
    /// parent of `item`.
    fn link(&mut self, root: usize, item: usize) -> (usize, usize) {
        self.nodes[item].child = [None; 2];
        let mut parent = root;
        loop {
            let side = usize::from(self.java_cmp(item, parent).is_gt());
            if let Some(child) = self.nodes[parent].child[side] {
                parent = child;
            } else {
                self.nodes[parent].child[side] = Some(item);
                self.nodes[item].parent = Some(parent);
                return (self.balance(root, item), parent);
            }
        }
    }

    /// The order of two keys in a tree: the hash as a signed number, then
    /// `String.compareTo`, which compares UTF-16 units.
    fn java_cmp(&self, a: usize, b: usize) -> std::cmp::Ordering {
        let hash = |item: usize| self.hashes[item].cast_signed();
        hash(a)
            .cmp(&hash(b))
            .then_with(|| utf16_cmp(self.keys[a], self.keys[b]))
    }

    /// `TreeNode.balanceInsertion` after `x` is linked in. Gives the root.
    fn balance(&mut self, mut root: usize, mut x: usize) -> usize {
        self.nodes[x].red = true;
        loop {
            let Some(mut xp) = self.nodes[x].parent else {
                self.nodes[x].red = false;
                return x;
            };
            let Some(xpp) = self.nodes[xp].parent.filter(|_| self.nodes[xp].red) else {
                return root;
            };
            let side = usize::from(self.nodes[xpp].child[0] != Some(xp));
            if let Some(uncle) = self.nodes[xpp].child[1 - side].filter(|&u| self.nodes[u].red) {
                self.nodes[uncle].red = false;
                self.nodes[xp].red = false;
                self.nodes[xpp].red = true;
                x = xpp;
                continue;
            }
            if self.nodes[xp].child[1 - side] == Some(x) {
                root = self.rotate(root, xp, 1 - side);
                (x, xp) = (xp, x);
            }
            self.nodes[xp].red = false;
            self.nodes[xpp].red = true;
            root = self.rotate(root, xpp, side);
        }
    }

    /// `rotateLeft` (`up` 1) or `rotateRight` (`up` 0): the child of `p` on
    /// side `up` takes the place of `p`. Gives the root.
    fn rotate(&mut self, mut root: usize, p: usize, up: usize) -> usize {
        let Some(r) = self.nodes[p].child[up] else {
            return root;
        };
        let inner = self.nodes[r].child[1 - up];
        self.nodes[p].child[up] = inner;
        if let Some(inner) = inner {
            self.nodes[inner].parent = Some(p);
        }
        let pp = self.nodes[p].parent;
        self.nodes[r].parent = pp;
        match pp {
            None => {
                root = r;
                self.nodes[r].red = false;
            }
            Some(pp) => {
                let side = usize::from(self.nodes[pp].child[1] == Some(p));
                self.nodes[pp].child[side] = Some(r);
            }
        }
        self.nodes[r].child[1 - up] = Some(p);
        self.nodes[p].parent = Some(r);
        root
    }
}

/// The order of `a` and `b` by UTF-16 units, as `String.compareTo` gives it,
/// from their UTF-8 bytes, which it compares 64 at a time up to the first
/// block that differs. The bytes sort as the code points do, and so as UTF-16
/// does, except at a character of U+E000 to U+FFFF (first byte 0xEE or 0xEF)
/// against a supplementary character (first byte 0xF0 to 0xF4). UTF-16 puts
/// the supplementary one first: its first unit is 0xD800 to 0xDBFF.
fn utf16_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let blocks = a.chunks(64).zip(b.chunks(64));
    let same = blocks.take_while(|(x, y)| x == y).count() * 64;
    match a.iter().zip(b).skip(same).find(|(x, y)| x != y) {
        Some((&x, &y)) if x.min(y) >= 0xEE && (x >= 0xF0) != (y >= 0xF0) => y.cmp(&x),
        Some((x, y)) => x.cmp(y),
        None => a.len().cmp(&b.len()),
    }
}

/// `size / 0.75` rounded up, in whole numbers, then the next power of two:
/// the buckets of a table sized up front for `size` keys.
#[must_use]
pub fn presized_buckets(size: usize) -> usize {
    (size * 4).div_ceil(3).next_power_of_two()
}

/// Java's `String.hashCode` of `key` (31 times the hash plus each UTF-16
/// unit, wrapping at 32 bits), with its high 16 bits folded into its low 16
/// by exclusive or, as `HashMap` folds it.
fn spread_hash(key: &str) -> u32 {
    let hash = key.encode_utf16().fold(0_u32, |hash, unit| {
        hash.wrapping_mul(31).wrapping_add(u32::from(unit))
    });
    hash ^ (hash >> 16)
}

/// The bucket of `key` in a Java `HashMap` table of `buckets` buckets, a
/// power of two.
#[must_use]
pub fn bucket(key: &str, buckets: usize) -> usize {
    spread_hash(key) as usize & (buckets - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The keys of `members`, given in this order, in the order the service
    /// visits them.
    fn visited<'a>(members: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
        hash_map_order(members.into_iter().map(|key| (key, ())))
            .into_iter()
            .map(|(key, ())| key)
            .collect()
    }

    #[test]
    fn map_members_come_in_the_measured_order() {
        assert_eq!(visited(["c", "a", "p"]), ["p", "a", "c"]);
        assert_eq!(
            visited(["zeta", "alpha", "mid", "beta"]),
            ["zeta", "mid", "beta", "alpha"]
        );
        let keys: Vec<String> = (0..=12).rev().map(|i| format!("k{i}")).collect();
        assert_eq!(
            visited(keys.iter().map(String::as_str)),
            [
                "k0", "k1", "k2", "k3", "k4", "k11", "k5", "k10", "k6", "k7", "k12", "k8", "k9"
            ]
        );
    }

    #[test]
    fn the_table_holds_size_over_three_quarters_rounded_up() {
        // 3 members take 4 buckets and 6 take 8, not 8 and 16.
        assert_eq!(visited(["m0", "m1", "m2"]), ["m1", "m2", "m0"]);
        assert_eq!(
            visited(["k0", "k1", "k2", "k3", "k4", "k5"]),
            ["k3", "k4", "k5", "k0", "k1", "k2"]
        );
    }

    /// Nine keys in bucket 0 of the 16 a map of ten starts with double the
    /// table to 32 (the echo of a statement list past its limit, measured in
    /// us-east-1 on 2026-12-17).
    #[test]
    fn a_ninth_key_in_one_bucket_doubles_a_map_under_64() {
        assert_eq!(
            visited(["aq", "aa", "br", "bb", "cs", "cc", "dt", "dd", "eu", "pk"]),
            ["aa", "bb", "cc", "dd", "aq", "br", "cs", "dt", "eu", "pk"]
        );
    }

    #[test]
    fn keys_that_share_a_bucket_keep_the_order_they_come_in() {
        // q and a share bucket 1 of 4.
        assert_eq!(bucket("q", 4), bucket("a", 4));
        assert_eq!(visited(["q", "a"]), ["q", "a"]);
        assert_eq!(visited(["a", "q"]), ["a", "q"]);
    }

    /// Nine names that share a bucket of 16 double the table to 32, and nine
    /// names that share a bucket of 32 double it to 64 (the lists of the
    /// service's unused-definition text, measured in us-east-1 on 2026-12-17).
    #[test]
    fn a_ninth_name_in_one_bucket_doubles_a_table_under_64() {
        let nine = ["av", "af", "bw", "bg", "cx", "ch", "dy", "di", "ez"];
        assert!(nine.iter().all(|name| bucket(name, 16) == bucket("av", 16)));
        assert_eq!(
            hash_set_order(nine.into_iter().chain(["pk"]), 16),
            ["af", "bg", "ch", "di", "av", "bw", "cx", "dy", "ez", "pk"]
        );
        assert_eq!(
            hash_set_order(nine.into_iter().take(8).chain(["pk"]), 16),
            ["av", "af", "bw", "bg", "cx", "ch", "dy", "di", "pk"]
        );
        let names = [
            "aa", "bb", "cc", "dd", "ee", "ff", "gg", "hh", "ii", "pk", "x1", "x2", "x3", "spare",
        ];
        assert_eq!(
            hash_set_order(names, presized_buckets(names.len())),
            [
                "bb", "dd", "ff", "hh", "spare", "aa", "cc", "ee", "gg", "ii", "x1", "x2", "pk",
                "x3"
            ]
        );
    }

    /// A bucket of a table of 64 buckets or more becomes a tree at its ninth
    /// key. Each row: a map sized for its keys or the 16-bucket set of the
    /// keys a `CreateTable` uses, the keys sent, and the order the service
    /// gave, measured in us-east-1 on 2026-12-17 (the first two rows) and
    /// 2026-12-18. The second row holds the first ten keys only: the faults
    /// that an older-form `UpdateItem` lists. In the first two rows nine keys
    /// make bucket 0 of 64 a tree. In the third the keys of the tree have
    /// hashes of both signs, and a later key joins the tree. In the fourth the
    /// set grows to 128 buckets after a tree in bucket 0 of 64 gets three
    /// later keys. That splits the tree into a new tree of seven keys in
    /// bucket 0 and a list of five in bucket 64, and then two more keys join
    /// the new tree. In the fifth ten keys of one 32-bit hash make bucket 15
    /// of 64 a tree, which orders them by `String.compareTo` on UTF-16 units.
    /// In the sixth all 13 keys of a tree in bucket 1 of 64 go to bucket 65
    /// when the set grows to 128 buckets, so the tree stays whole, and three
    /// later keys join it. In the seventh a tree of 13 keys in bucket 18 of 64
    /// splits at 128 buckets into a list of six keys in bucket 18 and a tree
    /// of seven in bucket 82. In the eighth the tree of bucket 0 of 64 holds
    /// eight keys of one 32-bit hash and four keys of other hashes, so
    /// `String.compareTo` orders only some of its keys. In the ninth 11 keys
    /// of bucket 5 double a map of 16 buckets to 32 at the ninth key and to 64
    /// at the tenth, and the eleventh makes the tree.
    #[test]
    fn a_tree_bucket_comes_in_the_measured_order() {
        let rows: [(bool, &str, &str); 9] = [
            (
                false,
                "yll,yzb,eqm,jhx,yfn,aqx,ooa,cec,vzc,eim,wsm,mym,fxe,yya,qip,twe,ora,xku,rsb,mef,\
                 lsi,fid,aoo,hrk,xgi",
                "ooa,eqm,yfn,cec,mym,yya,rsb,fid,aoo,twe,lsi,eim,aqx,mef,wsm,fxe,qip,xgi,vzc,ora,\
                 yzb,hrk,xku,yll,jhx",
            ),
            (
                false,
                "aqq,aoo,amm,akk,aii,agg,aee,acc,aaa,aab,aac,aad,aae,aaf,aag,aah,aai,aaj,aak,aal,\
                 aam,aan,aao,aap,aaq,aar,aas,aat,aau,aav",
                "akk,aqq,aoo,amm,aii,agg,aee,acc,aaa,aac",
            ),
            (
                false,
                "acb,frkzzbd,aac,zncblbw,aab,yboahcl,aae,rhwdzgj,aad,gopahvj,aag,mvwnoth,aaf,\
                 xlugdzt,aai,vmetyoa,aah,owqriqc,aak,rwfgjhh,aaj,aam,aal,aao,aan,aaq,aap,aas,aar,\
                 aau",
                "gopahvj,frkzzbd,zncblbw,yboahcl,rhwdzgj,mvwnoth,rwfgjhh,xlugdzt,vmetyoa,owqriqc,\
                 acb,aac,aab,aae,aad,aag,aaf,aai,aah,aak,aaj,aam,aal,aao,aan,aaq,aap,aas,aar,aau",
            ),
            (
                true,
                "pk,acb,aac,aab,aae,aad,aag,aaf,aai,aah,aak,aaj,aam,aal,aao,aan,aaq,aap,aas,aar,\
                 aau,aat,aaw,aav,acc,aay,ass,aax,aee,ahb,aww,aaz,bed,afb,aaa,afa,agg,adb,aqq,ada,\
                 amm,abb,akk,aba,aoo,abd,aii,abc,abf,bih,abe,bml,abh",
                "ass,acc,aww,bed,bih,bml,agg,aoo,akk,acb,ahb,adb,ada,aqq,aee,aaa,aii,amm,aac,aab,\
                 aae,aad,aag,aaf,aai,aah,aak,aaj,aam,aal,aao,aan,aaq,aap,aas,aar,aau,aat,aaw,aav,\
                 aay,aax,aaz,afb,afa,abb,aba,abd,abc,abf,abe,abh,pk",
            ),
            (
                false,
                "tcs,n\u{e000}\u{5fe1}BB\u{e000}\u{5fe1}BB,irt,yhe,ald,tlz,cir,\
                 n\u{10fc00}BB\u{e000}\u{5fe1}Aa,zgo,n\u{e000}\u{5fe1}Aa\u{e000}\u{5fe1}Aa,mzr,\
                 n\u{e000}\u{5fe1}BB\u{10fc00}BB,zdc,tjt,ymv,vsa,xqw,ikf,jyk,\
                 n\u{e000}\u{5fe1}Aa\u{e000}\u{5fe1}BB,n\u{10fc00}Aa\u{e000}\u{5fe1}Aa,alf,tol,\
                 n\u{e000}\u{5fe1}Aa\u{10fc00}Aa,tjy,n\u{10fc00}Aa\u{10fc00}BB,hfz,\
                 n\u{e000}\u{5fe1}Aa\u{10fc00}BB,n\u{10fc00}Aa\u{10fc00}Aa,xmq",
                "tjy,tlz,vsa,ikf,cir,n\u{e000}\u{5fe1}Aa\u{e000}\u{5fe1}Aa,\
                 n\u{e000}\u{5fe1}BB\u{e000}\u{5fe1}BB,n\u{10fc00}BB\u{e000}\u{5fe1}Aa,\
                 n\u{e000}\u{5fe1}BB\u{10fc00}BB,n\u{e000}\u{5fe1}Aa\u{e000}\u{5fe1}BB,\
                 n\u{10fc00}Aa\u{e000}\u{5fe1}Aa,n\u{e000}\u{5fe1}Aa\u{10fc00}Aa,\
                 n\u{10fc00}Aa\u{10fc00}BB,n\u{10fc00}Aa\u{10fc00}Aa,\
                 n\u{e000}\u{5fe1}Aa\u{10fc00}BB,tol,ald,alf,xmq,xqw,zgo,ymv,mzr,tcs,irt,yhe,zdc,\
                 jyk,hfz,tjt",
            ),
            (
                true,
                "pk,cye,uhf,ltp,klc,dax,ugf,gst,zzt,xtw,ykw,zvm,ynh,hpm,ogx,mpz,byp,gqr,xyf,acz,\
                 arz,ekl,yyr,ams,jbx,fke,dnu,mzr,lsg,ajy,blz,nbt,bsq,iyp,lgl,ant,jwm,emh,bne,bge,\
                 foi,eql,xyn,twc,wbr,wpy,lyu,ygj,umg,eup,hbe,kjq,nbu,kdy,bxo,gyr,bsi",
                "xyf,wbr,ekl,gst,lyu,xyn,ugf,bne,acz,dax,ygj,ogx,klc,ykw,dnu,hbe,cye,zvm,uhf,zzt,\
                 mpz,bsi,nbu,fke,jbx,lsg,nbt,twc,wpy,bsq,iyp,foi,gyr,jwm,kdy,emh,eql,eup,bge,ams,\
                 gqr,umg,lgl,yyr,bxo,hpm,mzr,ant,arz,ltp,ajy,blz,ynh,kjq,byp,xtw,pk",
            ),
            (
                true,
                "pk,yna,zdg,toi,zgq,vsc,ikf,gqd,kxq,jgj,yvr,bnk,boe,dkj,efy,qyv,gsz,swe,psl,hob,\
                 jml,wfa,ych,zfh,lqj,hkv,dix,jkt,xmh,hky,xup,btq,oso,emz,les,cnd,zcb,rqr,qhh,gje,\
                 atf,smm,crb,phy,wie,sii,imw,fiv,mvo,ing,dbi,iqd,oik,lvl,hwy,biu,fze",
                "swe,phy,lqj,ikf,jml,oso,gsz,biu,fze,rqr,dix,fiv,xmh,xup,atf,les,bnk,ych,lvl,kxq,\
                 dbi,qhh,boe,hob,gqd,zfh,iqd,dkj,vsc,psl,hwy,jgj,toi,qyv,oik,imw,hkv,jkt,smm,sii,\
                 wie,crb,emz,hky,cnd,zcb,btq,gje,ing,zgq,mvo,yna,wfa,yvr,efy,pk,zdg",
            ),
            (
                false,
                "gwn,irqr,zrxksp,biekem,ff,gnBBAaBB,jbm,zyur,hh,gnAaAaAa,yuojv,qgz,gnAaBBAa,fylzwq,\
                 dub,ybcc,gnBBAaAa,gnBBBBAa,lird,thu,gnBBBBBB,hyf,gnAaBBBB,gnAaAaBB,tukkj",
                "gnBBAaBB,ff,hh,gnAaAaAa,gnAaAaBB,yuojv,gnAaBBAa,gnBBAaAa,gnAaBBBB,gnBBBBAa,\
                 gnBBBBBB,thu,fylzwq,ybcc,lird,zrxksp,zyur,qgz,biekem,dub,tukkj,jbm,hyf,irqr,gwn",
            ),
            (
                false,
                "acf,agj,akn,aor,asv,awz,bac,beg,bik,bmo,bqs",
                "aor,acf,agj,akn,asv,awz,bac,beg,bik,bmo,bqs",
            ),
        ];
        for (set16, sent, first) in rows {
            let first: Vec<&str> = first.split(',').collect();
            let got = if set16 {
                hash_set_order(sent.split(','), 16)
            } else {
                visited(sent.split(','))
            };
            assert_eq!(got[..first.len()], first, "{sent}");
        }
    }

    /// `utf16_cmp` against the UTF-16 units of the keys, for keys that
    /// differ after a common prefix of 0 to 130 bytes, so that the first byte
    /// that differs falls before, in and after the blocks of 64 bytes.
    #[test]
    fn keys_compare_by_their_utf16_units() {
        let tails = [
            "",
            "a",
            "b",
            "ab",
            "\u{7ff}",
            "\u{e000}",
            "\u{ffff}",
            "\u{10000}",
            "\u{10fc00}",
        ];
        for prefix in [0, 1, 63, 64, 65, 127, 130].map(|n| "x".repeat(n)) {
            for (a, b) in tails.iter().flat_map(|a| tails.map(|b| (a, b))) {
                let (a, b) = (format!("{prefix}{a}"), format!("{prefix}{b}"));
                let want = a.encode_utf16().cmp(b.encode_utf16());
                assert_eq!(utf16_cmp(&a, &b), want, "{a:?} {b:?}");
            }
        }
    }

    #[test]
    fn a_key_hashes_over_its_utf16_units() {
        // 0xD83D * 31 + 0xDE00 = 1772899, whose folded low five bits are 24.
        assert_eq!(bucket("\u{1F600}", 32), 24);
        assert_eq!(bucket("a", 1), 0);
    }
}
