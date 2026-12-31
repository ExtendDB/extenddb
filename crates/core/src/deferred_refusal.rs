// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Refusals of a null or unreadable member that the answer picks by a fixed
//! rank, not by where the member sits in the request's JSON.
//!
//! The deserializer of a struct reads its members in the order the JSON
//! holds them, and it stops at the first refusal. DynamoDB reads every
//! member and answers by a fixed order of its own. Inside [`read_deferring`]
//! a reader of a key, an item, a start key or `ExpressionAttributeValues`
//! calls [`refuse`], which notes the refusal and lets the read go on. Then
//! [`read_deferring`] gives the note of the lowest rank, unless the read
//! stopped for another reason. A fault of the shape of the body, such as a
//! value of the wrong JSON type, comes ahead of every note, as DynamoDB reads
//! the JSON of the whole body first (measured 2026-12-29, us-east-1). Outside
//! [`read_deferring`], [`refuse`] returns the refusal at once.

use std::cell::RefCell;

use serde::Deserialize as _;
use serde::de::Error as _;

/// The rank of a start key: ahead of every other member.
pub const START_KEY: u8 = 0;
/// The rank of the `Key` or `Item` of a single-item request.
pub const ITEM: u8 = 1;
/// The rank of an entry of `ExpressionAttributeValues`.
pub const PLACEHOLDER: u8 = 2;
/// The rank of the refusal of a transaction member as a whole: the first
/// member that is refused answers, whatever its parts (see [`element`]).
pub const ELEMENT: u8 = 4;
/// The rank of the `Key` or `Item` of a transaction member, where DynamoDB
/// names `ExpressionAttributeValues` ahead of it (measured 2026-12-29,
/// us-east-1).
pub const TRANSACT_ITEM: u8 = 3;

#[derive(Default)]
struct Notes {
    refusals: Vec<(u8, String)>,
    companions: Vec<(u8, String)>,
}

impl Notes {
    /// The answer: the refusal of the lowest rank, the first one noted of
    /// equal rank. A companion of a lower rank takes its place.
    fn answer(self) -> Option<String> {
        let &(rank, _) = self.refusals.iter().min_by_key(|(rank, _)| *rank)?;
        self.companions
            .into_iter()
            .filter(|(companion, _)| *companion < rank)
            .min_by_key(|(companion, _)| *companion)
            .or_else(|| self.refusals.into_iter().min_by_key(|(rank, _)| *rank))
            .map(|(_, text)| text)
    }
}

thread_local! {
    static NOTES: RefCell<Option<Notes>> = const { RefCell::new(None) };
}

/// Refuse with `text` at `rank`. Inside [`read_deferring`] the refusal is
/// noted, and the caller stops reading the member and returns what it has.
///
/// # Errors
///
/// `text`, when no [`read_deferring`] is in effect.
pub fn refuse(rank: u8, text: String) -> Result<(), String> {
    NOTES.with_borrow_mut(|notes| match notes {
        Some(notes) => {
            notes.refusals.push((rank, text));
            Ok(())
        }
        None => Err(text),
    })
}

/// Note a refusal that answers only when another member is refused at a
/// higher rank: an empty `AttributesToGet` name beside a null key in
/// `BatchGetItem`. It does nothing outside [`read_deferring`].
pub fn note_companion(rank: u8, text: &str) {
    NOTES.with_borrow_mut(|notes| {
        if let Some(notes) = notes {
            notes.companions.push((rank, text.to_owned()));
        }
    });
}

/// Run `read` with the refusals of [`refuse`] noted. When `read` succeeds or
/// stops for a reason other than a missing member, the note of the lowest
/// rank, the first one noted of equal rank, is the answer. A note of
/// [`note_companion`] with a lower rank takes its place.
///
/// # Errors
///
/// The error of `read`, or the note.
pub fn read_deferring<T>(
    read: impl FnOnce() -> Result<T, serde_json::Error>,
) -> Result<T, serde_json::Error> {
    let previous = NOTES.replace(Some(Notes::default()));
    let result = read();
    let notes = NOTES.replace(previous).unwrap_or_default();
    let Some(text) = notes.answer() else {
        return result;
    };
    match result {
        Err(e) if !e.to_string().starts_with("missing field") => Err(e),
        _ => Err(serde_json::Error::custom(text)),
    }
}

/// Read one member of a transaction, such as its `Put`. DynamoDB reads the
/// members one after the other and answers the first one it refuses, with the
/// order of [`read_deferring`] inside the member (measured 2026-12-31,
/// us-east-1: a `Put` whose `Item` is null ahead of a `Put` whose
/// `ExpressionAttributeValues` is null names the item, and the reverse names
/// the entry). So the note of the member goes to the read that holds it at
/// [`ELEMENT`] rank, in the order the members are read.
///
/// # Errors
///
/// The error of the deserializer.
pub fn element<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    let Some(outer) = NOTES.take() else {
        return Option::<T>::deserialize(deserializer);
    };
    NOTES.set(Some(Notes::default()));
    let result = Option::<T>::deserialize(deserializer);
    let inner = NOTES.replace(Some(outer)).unwrap_or_default();
    if let Some(text) = inner.answer() {
        NOTES.with_borrow_mut(|notes| {
            if let Some(notes) = notes {
                notes.refusals.push((ELEMENT, text));
            }
        });
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(read: impl FnOnce() -> Result<(), serde_json::Error>) -> String {
        read_deferring(read).map_or_else(|e| e.to_string(), |()| "ok".to_owned())
    }

    #[test]
    fn the_lowest_rank_answers_and_a_tie_goes_to_the_first() {
        let text = run(|| {
            refuse(PLACEHOLDER, "p".into()).unwrap();
            refuse(ITEM, "i1".into()).unwrap();
            refuse(ITEM, "i2".into()).unwrap();
            Ok(())
        });
        assert_eq!(text, "i1");
    }

    #[test]
    fn another_error_of_the_read_comes_ahead_of_a_note() {
        let text = run(|| {
            refuse(ITEM, "i".into()).unwrap();
            Err(serde_json::Error::custom("S value must be a string"))
        });
        assert_eq!(text, "S value must be a string");
    }

    #[test]
    fn a_missing_member_comes_after_a_note() {
        let text = run(|| {
            refuse(ITEM, "i".into()).unwrap();
            Err(serde_json::Error::custom("missing field `TableName`"))
        });
        assert_eq!(text, "i");
    }

    #[test]
    fn a_companion_answers_only_beside_a_higher_rank_note() {
        assert_eq!(
            run(|| {
                note_companion(START_KEY, "c");
                Ok(())
            }),
            "ok"
        );
        let text = run(|| {
            note_companion(START_KEY, "c");
            refuse(ITEM, "i".into()).unwrap();
            Ok(())
        });
        assert_eq!(text, "c");
    }

    struct Refuses;

    impl<'de> serde::Deserialize<'de> for Refuses {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            let tag = u8::deserialize(d)?;
            let (rank, text) = if tag == 0 {
                (TRANSACT_ITEM, "item")
            } else {
                (PLACEHOLDER, "entry")
            };
            refuse(rank, text.to_owned()).map_err(serde::de::Error::custom)?;
            Ok(Self)
        }
    }

    #[test]
    fn the_first_member_that_is_refused_answers_whatever_its_parts() {
        let read = |first: u8, second: u8| {
            run(|| {
                let _: Option<Refuses> = element(serde_json::json!(first))?;
                let _: Option<Refuses> = element(serde_json::json!(second))?;
                Ok(())
            })
        };
        assert_eq!(read(0, 1), "item");
        assert_eq!(read(1, 0), "entry");
    }

    #[test]
    fn outside_a_deferring_read_the_refusal_is_returned() {
        assert_eq!(refuse(ITEM, "i".into()), Err("i".to_owned()));
    }
}
