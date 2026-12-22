// SPDX-License-Identifier: MIT OR Apache-2.0
//! Order of keys and the edges of ranges.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::ops::RangeBounds;

use commonstorage::Readable;

use crate::support::{Numbers, Place, collect, keys, rows};

pub fn keys_sort_bytewise(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let sorted: [&[u8]; 7] = [
        b"\x00",
        b"\x00\x00",
        b"a",
        b"a\x00",
        b"ab",
        b"\x7f",
        b"\xff\xff",
    ];
    for key in sorted.iter().rev() {
        table.insert(*key, *key).unwrap();
    }
    let forward = keys(table.iter());
    assert_eq!(forward, sorted.map(<[u8]>::to_vec));
    let mut backward = keys(table.iter().rev());
    backward.reverse();
    assert_eq!(backward, forward);
    assert_eq!(
        table.first_key_value().unwrap().key().unwrap(),
        sorted[0].into()
    );
    assert_eq!(
        table.last_key_value().unwrap().key().unwrap(),
        sorted[6].into()
    );
}

pub fn ranges_keep_bounds(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for key in ["a", "b", "c", "d"] {
        table.insert(key, key).unwrap();
    }
    let read = |range: (std::ops::Bound<&str>, std::ops::Bound<&str>)| -> String {
        let found = keys(database.snapshot().range::<&str, _>(&table, range));
        String::from_utf8(found.concat()).unwrap()
    };
    assert_eq!(read((Included("b"), Included("c"))), "bc");
    assert_eq!(read((Excluded("b"), Excluded("d"))), "c");
    assert_eq!(read((Unbounded, Excluded("c"))), "ab");
    assert_eq!(read((Excluded("bb"), Unbounded)), "cd");
    assert_eq!(read((Included("c"), Excluded("c"))), "");
    assert_eq!(read((Excluded("c"), Included("c"))), "");
    assert_eq!(read((Included("d"), Included("a"))), "");
}

/// A bound or key that is longer than any stored key parts the rows like any other.
pub fn long_bounds_work(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let bytes = vec![b'k'; 65_536];
    let (longest, longer) = (&bytes[..65_535], &bytes[..]);
    for key in [b"a", longest, b"z"] {
        table.insert(key, "row").unwrap();
    }
    let snapshot = database.snapshot();
    let transaction = database.transaction().unwrap();
    assert_eq!(table.range::<&[u8], _>(..longer).count(), 2);
    assert_eq!(table.range::<&[u8], _>(..=longer).count(), 2);
    assert_eq!(table.range::<&[u8], _>(longer..).count(), 1);
    assert_eq!(
        snapshot.range::<&[u8], _>(&table, longest..longer).count(),
        1
    );
    assert_eq!(
        transaction
            .range::<&[u8], _>(&table, longer..longer)
            .count(),
        0
    );
    assert_eq!(table.prefix(longer).count(), 0);
    assert_eq!(table.get(longer).unwrap(), None);
    assert_eq!(table.size_of(longer).unwrap(), None);
    assert!(!table.contains_key(longer).unwrap());
    assert_eq!(snapshot.get(&table, longer).unwrap(), None);
    assert_eq!(snapshot.size_of(&table, longer).unwrap(), None);
    assert!(!transaction.contains_key(&table, longer).unwrap());
    assert_eq!(transaction.size_of(&table, longer).unwrap(), None);
}

pub fn prefix_ends_right(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let stored: [&[u8]; 6] = [b"a", b"a\xff", b"a\xff\xff", b"b", b"\xff", b"\xff\xff\x01"];
    for key in stored {
        table.insert(key, b"").unwrap();
    }
    let snapshot = database.snapshot();
    let found = |prefix: &[u8]| keys(snapshot.prefix(&table, prefix)).len();
    assert_eq!(found(b"a"), 3);
    assert_eq!(found(b"a\xff"), 2);
    assert_eq!(found(b"\xff"), 2);
    assert_eq!(found(b"\xff\xff"), 1);
    assert_eq!(found(b""), 6);
    assert_eq!(found(b"c"), 0);
}

/// Taking rows from both ends in turn gives each row once, however far the two have come.
pub fn both_ends_meet(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut batch = database.batch();
    for number in 0..500_u32 {
        batch.insert(&table, number.to_be_bytes(), b"row");
    }
    batch.commit().unwrap();
    for from_back in [1, 3, 400, 500] {
        let mut range = table.iter();
        let mut back = keys(range.by_ref().rev().take(from_back));
        let mut all = keys(range);
        back.reverse();
        all.extend(back);
        let expected: Vec<_> = (0..500_u32).map(|n| n.to_be_bytes().to_vec()).collect();
        assert_eq!(all, expected, "{from_back} rows from the back");
    }
    let mut range = table.iter();
    let mut seen = 0;
    while range.next().is_some() {
        seen += 1;
        seen += usize::from(range.next_back().is_some());
    }
    assert_eq!(seen, 500);
}

/// Random writes, removals and ranges behave like an ordered map.
pub fn matches_ordered_map(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut model = BTreeMap::new();
    let mut numbers = Numbers::new(7);
    let key = |number: u64| format!("{number:03}").into_bytes();
    for round in 0..400 {
        let mut batch = database.batch();
        for _ in 0..numbers.below(6) {
            let picked = key(numbers.below(200));
            if numbers.below(3) == 0 {
                batch.remove(&table, picked.clone());
                model.remove(&picked);
            } else {
                let value = round.to_string().into_bytes();
                batch.insert(&table, picked.clone(), value.clone());
                model.insert(picked, value);
            }
        }
        batch.commit().unwrap();
        let (low, high) = (numbers.below(200), numbers.below(200));
        let (low, high) = (key(low.min(high)), key(low.max(high)));
        let expected: Vec<_> = (model.range(low.clone()..=high.clone()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        assert_eq!(collect(table.range(low..=high)), expected, "round {round}");
        let picked = key(numbers.below(200));
        let stored = table.get(&picked).unwrap().map(|value| value.to_vec());
        assert_eq!(stored.as_ref(), model.get(&picked));
        assert_eq!(table.contains_key(&picked).unwrap(), stored.is_some());
        let size = stored.map(|value| value.len() as u32);
        assert_eq!(table.size_of(&picked).unwrap(), size);
    }
}

/// A range of a transaction shows the stored rows with its own writes over them, from both ends
/// in any turn.
pub fn own_writes_merge(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut numbers = Numbers::new(11);
    let key = |number: u64| format!("{number:02}").into_bytes();
    let mut model = BTreeMap::new();
    let mut batch = database.batch();
    for number in (0..60).filter(|number| number % 3 != 0) {
        batch.insert(&table, key(number), "stored");
        model.insert(key(number), b"stored".to_vec());
    }
    batch.commit().unwrap();
    for round in 0..300 {
        let mut transaction = database.transaction().unwrap();
        let mut model = model.clone();
        for _ in 0..numbers.below(25) {
            let picked = key(numbers.below(60));
            if numbers.below(2) == 0 {
                transaction.remove(&table, picked.clone());
                model.remove(&picked);
            } else {
                let value = numbers.below(100).to_string();
                transaction.insert(&table, picked.clone(), value.clone());
                model.insert(picked, value.into_bytes());
            }
        }
        let mut bound = || match (numbers.below(3), key(numbers.below(60))) {
            (0, _) => Unbounded,
            (1, key) => Included(key),
            (_, key) => Excluded(key),
        };
        let bounds = (bound(), bound());
        let mut range = transaction.range(&table, bounds.clone());
        let within = |key: &Vec<u8>| bounds.contains(key);
        let mut expected: VecDeque<_> = model.into_iter().filter(|(key, _)| within(key)).collect();
        loop {
            let (found, wanted) = match numbers.below(2) {
                0 => (range.next(), expected.pop_front()),
                _ => (range.next_back(), expected.pop_back()),
            };
            let found = found.map(|row| row.into_inner().unwrap());
            let found = found.map(|(key, value)| (key.to_vec(), value.to_vec()));
            assert_eq!(found, wanted, "round {round}");
            if wanted.is_none() {
                break;
            }
        }
        assert!(range.next().is_none() && range.next_back().is_none());
    }
}

pub fn many_rows_stream(place: &Place) {
    const ROWS: u32 = 50_000;
    let database = place.open();
    let table = rows(&database, "rows");
    for chunk in (0..ROWS).collect::<Vec<_>>().chunks(5_000) {
        let mut batch = database.batch();
        for number in chunk {
            batch.insert(&table, number.to_be_bytes(), number.to_le_bytes());
        }
        batch.commit().unwrap();
    }
    let mut expected = 0_u32;
    for row in table.iter() {
        let (key, value) = row.into_inner().unwrap();
        assert_eq!(key, expected.to_be_bytes().into());
        assert_eq!(value, expected.to_le_bytes().into());
        expected += 1;
    }
    assert_eq!(expected, ROWS);
    assert_eq!(table.iter().rev().count(), ROWS as usize);
}

pub fn values_keep_bytes(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let large: Vec<u8> = (0..3_000_000_u32).map(|n| (n % 251) as u8).collect();
    let long_key = vec![b'k'; 65_535];
    table.insert("empty", "").unwrap();
    table.insert("large", large.clone()).unwrap();
    table.insert(long_key.clone(), "long").unwrap();
    let snapshot = database.snapshot();
    let values = (snapshot.get_many(&table, &["large", "none", "empty"])).unwrap();
    assert_eq!(values[0].as_deref(), Some(&*large));
    assert_eq!(values[1], None);
    assert_eq!(values[2].as_deref(), Some(&b""[..]));
    assert_eq!(snapshot.size_of(&table, "large").unwrap(), Some(3_000_000));
    assert_eq!(
        snapshot.get(&table, &long_key).unwrap(),
        Some("long".into())
    );
    let sizes: Vec<u32> = snapshot
        .iter(&table)
        .map(|row| row.size().unwrap())
        .collect();
    assert_eq!(sizes, [0, 4, 3_000_000]);
}
