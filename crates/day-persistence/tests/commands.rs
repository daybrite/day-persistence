// Copyright © The Daybrite Project
// SPDX-License-Identifier: MPL-2.0

//! The command-shaped API: one-shot reads that leave no live query behind, set deletes and
//! updates by predicate, upserts that write only what changed, and keys the container hands
//! out without ever reusing one.

use std::cell::RefCell;
use std::rc::Rc;

use day_persistence::{
    DbErrorKind, Many, Model, ModelContainer, One, Put, Recorder, Refresh, RowChange,
    RowChangeKind, Sqlite, SqliteConnection, TransactionParticipant, Value, WriteIfChanged,
    WriteOrigin, schema,
};
use day_reactive::Binding;

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "stations")]
struct Station {
    #[model(id)]
    id: u32,
    #[model(unique)]
    url: String,
    name: String,
    votes: i64,
    favorite: bool,
    plays: i64,
    #[model(transient)]
    playing: bool,
}

fn station(id: u32, votes: i64) -> Station {
    Station {
        id,
        url: format!("https://radio.example/{id}"),
        name: format!("Station {id:02}"),
        votes,
        ..Station::default()
    }
}

fn stations(n: u32) -> ModelContainer {
    let c = ModelContainer::open(Sqlite::memory(), schema![Station]).expect("open");
    for i in 1..=n {
        c.insert(station(i, i64::from(i % 5)));
    }
    c.save().expect("seed");
    c
}

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "visits")]
struct Visit {
    #[model(id, auto)]
    id: u64,
    url: String,
}

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "folders")]
struct Folder {
    #[model(id)]
    id: u32,
    name: String,
    #[model(relation(target = Track, inverse = "folder", delete = "cascade"))]
    tracks: Many<Track>,
    #[model(relation(target = Rule, inverse = "folder", delete = "deny"))]
    rules: Many<Rule>,
}

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "tracks")]
struct Track {
    #[model(id)]
    id: u32,
    folder: One<Folder>,
    title: String,
}

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "rules")]
struct Rule {
    #[model(id)]
    id: u32,
    folder: One<Folder>,
}

fn library() -> ModelContainer {
    let c = ModelContainer::open(Sqlite::memory(), schema![Folder, Track, Rule]).expect("open");
    for f in 1..=3u32 {
        c.insert(Folder {
            id: f,
            name: format!("folder {f}"),
            ..Folder::default()
        });
        for t in 0..4u32 {
            c.insert(Track {
                id: f * 10 + t,
                folder: One::to(f),
                title: format!("track {f}.{t}"),
            });
        }
    }
    c.insert(Rule {
        id: 1,
        folder: One::to(3u32),
    });
    c.save().expect("seed");
    c
}

fn temp_db(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "day-persistence-commands-{}-{name}.db",
        std::process::id()
    ));
    for ext in ["", "-wal", "-shm"] {
        let mut p = path.as_os_str().to_owned();
        p.push(ext);
        let _ = std::fs::remove_file(std::path::PathBuf::from(p));
    }
    path
}

/// Every change set a flush hands to a transaction participant, as (table, kind).
struct Journal(Rc<RefCell<Vec<(String, RowChangeKind)>>>);

impl TransactionParticipant for Journal {
    fn begin(
        &self,
        _: &mut dyn SqliteConnection,
        _: WriteOrigin,
    ) -> Result<(), day_persistence::DbError> {
        Ok(())
    }
    fn before_commit(
        &self,
        _: &mut dyn SqliteConnection,
        _: WriteOrigin,
        changes: &[RowChange],
    ) -> Result<Refresh, day_persistence::DbError> {
        let mut seen = self.0.borrow_mut();
        for change in changes {
            seen.push((change.table.to_string(), change.kind.clone()));
        }
        Ok(Refresh::None)
    }
}

// --- one-shot reads -------------------------------------------------------------------------

#[test]
fn one_shot_terminals_answer_without_installing_a_query() {
    let c = stations(20);
    let ids = c
        .query::<Station>()
        .filter(Station::votes().eq(4))
        .sort(Station::name().desc())
        .try_ids()
        .unwrap();
    assert_eq!(
        ids.iter().map(|id| id.handle()).collect::<Vec<_>>(),
        [19, 14, 9, 4]
    );
    let rows = c
        .query::<Station>()
        .filter(Station::votes().eq(4))
        .try_collect()
        .unwrap();
    assert_eq!(
        rows.iter().map(|s| s.id).collect::<Vec<_>>(),
        [4, 9, 14, 19]
    );
    assert_eq!(
        c.query::<Station>()
            .filter(Station::votes().ge(3))
            .count()
            .unwrap(),
        8
    );
    assert!(
        c.query::<Station>()
            .filter(Station::votes().eq(0))
            .exists()
            .unwrap()
    );
    assert!(
        !c.query::<Station>()
            .filter(Station::votes().eq(9))
            .exists()
            .unwrap()
    );
    let first = c
        .query::<Station>()
        .sort(Station::votes().desc())
        .try_first()
        .unwrap()
        .unwrap();
    assert_eq!(first.id, 4, "the highest votes, lowest key first");
    assert_eq!(
        c.query::<Station>()
            .filter(Station::votes().eq(9))
            .try_first_id()
            .unwrap(),
        None
    );

    // One-shot reads leave nothing to maintain: a write the query would depend on
    // requeries nothing afterwards.
    let (driver, log) = Recorder::new();
    let r = ModelContainer::open(driver, schema![Station]).unwrap();
    let _ = r
        .query::<Station>()
        .filter(Station::votes().eq(1))
        .try_ids();
    let _ = r.query::<Station>().filter(Station::votes().eq(1)).count();
    r.insert(station(1, 1));
    log.clear();
    r.save().unwrap();
    assert!(
        log.sql().iter().all(|s| !s.starts_with("SELECT")),
        "no query was left live to rerun: {:?}",
        log.sql()
    );
}

#[test]
fn one_shot_reads_see_this_turns_writes() {
    let c = stations(3);
    c.insert(station(9, 4));
    c.delete::<Station>(1u32).unwrap();
    assert_eq!(
        c.query::<Station>()
            .try_ids()
            .unwrap()
            .iter()
            .map(|id| id.handle())
            .collect::<Vec<_>>(),
        [2, 3, 9]
    );
    assert_eq!(c.query::<Station>().count().unwrap(), 3);
}

#[test]
fn offset_pages_through_a_sorted_result_live_and_once() {
    let c = stations(10);
    let page = |n: usize| {
        c.query::<Station>()
            .sort(Station::name().asc())
            .limit(3)
            .offset(n * 3)
            .try_ids()
            .unwrap()
            .iter()
            .map(|id| id.handle())
            .collect::<Vec<_>>()
    };
    assert_eq!(page(0), [1, 2, 3]);
    assert_eq!(page(1), [4, 5, 6]);
    assert_eq!(page(3), [10]);
    assert_eq!(page(4), Vec::<u64>::new());
    assert_eq!(
        c.query::<Station>().offset(8).count().unwrap(),
        2,
        "the count is the window's"
    );
    assert_eq!(c.query::<Station>().offset(2).limit(3).count().unwrap(), 3);
    let open_ended = c
        .query::<Station>()
        .sort(Station::name().desc())
        .offset(7)
        .try_ids()
        .unwrap();
    assert_eq!(open_ended.len(), 3, "an offset alone takes the rest");

    let live = c
        .query::<Station>()
        .sort(Station::name().asc())
        .limit(2)
        .offset(2)
        .live();
    assert_eq!(
        live.ids().iter().map(|id| id.handle()).collect::<Vec<_>>(),
        [3, 4]
    );
    c.delete::<Station>(1u32).unwrap();
    c.save().unwrap();
    day_reactive::flush_sync();
    assert_eq!(
        live.ids().iter().map(|id| id.handle()).collect::<Vec<_>>(),
        [4, 5],
        "the window slides when an earlier row leaves"
    );
    let badge = c.query::<Station>().offset(5).live_count();
    assert_eq!(badge.get(), 4);
}

#[test]
fn values_come_out_of_the_cache_or_the_file() {
    let c = stations(3);
    assert_eq!(c.try_get_value::<Station>(2u32).unwrap().unwrap().votes, 2);
    assert_eq!(c.get_value::<Station>(7u32), None);
    let found = c
        .find_by::<Station>(Station::url().eq("https://radio.example/3".to_string()))
        .unwrap()
        .expect("found by its natural key");
    found.name().write("Renamed".into());
    c.save().unwrap();
    assert_eq!(c.get_value::<Station>(3u32).unwrap().name, "Renamed");
    assert!(
        c.find_by::<Station>(Station::url().eq("nope".to_string()))
            .unwrap()
            .is_none()
    );
}

// --- set writes -----------------------------------------------------------------------------

#[test]
fn set_delete_follows_each_relations_rule() {
    let c = library();
    let n = c
        .query::<Folder>()
        .filter(Folder::id().le(2))
        .delete()
        .unwrap();
    assert_eq!(n, 2);
    c.save().unwrap();
    assert_eq!(c.table_count::<Folder>().unwrap(), 1);
    assert_eq!(
        c.table_count::<Track>().unwrap(),
        4,
        "the cascade took both folders' tracks"
    );

    // Deny is all or nothing: folder 3 has a rule, so neither it nor any other row goes.
    c.insert(Folder {
        id: 4,
        name: "folder 4".into(),
        ..Folder::default()
    });
    c.save().unwrap();
    let err = c.query::<Folder>().delete().unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Deny);
    c.save().unwrap();
    assert_eq!(c.table_count::<Folder>().unwrap(), 2, "nothing was deleted");

    assert_eq!(c.clear::<Rule>().unwrap(), 1);
    assert_eq!(c.clear::<Folder>().unwrap(), 2);
    c.save().unwrap();
    assert_eq!(c.table_count::<Folder>().unwrap(), 0);
    assert_eq!(c.table_count::<Track>().unwrap(), 0);
}

#[test]
fn delete_all_checks_every_row_before_deleting_any() {
    let c = library();
    let err = c.delete_all::<Folder>([1u32, 3]).unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Deny);
    c.save().unwrap();
    assert_eq!(c.table_count::<Folder>().unwrap(), 3);
    assert_eq!(c.delete_all::<Folder>([1u32, 2]).unwrap(), 2);
    c.save().unwrap();
    assert_eq!(c.table_count::<Folder>().unwrap(), 1);
}

#[test]
fn a_set_delete_is_undoable_as_a_whole() {
    let c = library();
    let stack = c.undo(10);
    day_reactive::flush_sync();
    c.query::<Track>()
        .filter(Track::title().starts_with("track 1."))
        .delete()
        .unwrap();
    c.save().unwrap();
    day_reactive::flush_sync();
    assert_eq!(c.table_count::<Track>().unwrap(), 8);
    assert!(stack.undo());
    c.save().unwrap();
    assert_eq!(
        c.table_count::<Track>().unwrap(),
        12,
        "every track came back"
    );
}

#[test]
fn set_update_writes_through_the_front_door_in_batches() {
    let c = stations(600);
    let seen: Rc<RefCell<Vec<(String, RowChangeKind)>>> = Rc::default();
    c.install_transaction_participant(Journal(seen.clone()))
        .unwrap();
    c.set_cache_limit(64);
    let favorites = c
        .query::<Station>()
        .filter(Station::favorite().eq(true))
        .live_count();
    assert_eq!(favorites.get(), 0);

    let n = c
        .query::<Station>()
        .filter(Station::votes().ge(3))
        .update(|s| {
            s.favorite().write(true);
            s.plays().write(s.plays().peek() + 1);
        })
        .unwrap();
    assert_eq!(n, 240);
    c.save().unwrap();
    day_reactive::flush_sync();
    assert_eq!(favorites.get(), 240, "the live count heard every write");
    assert_eq!(
        seen.borrow()
            .iter()
            .filter(|(_, k)| matches!(k, RowChangeKind::Updated(_)))
            .count(),
        240,
        "the participant saw each row once"
    );
    assert!(
        c.cache::<Station>().with_untracked(day_model::Keyed::len) < 600,
        "batches flushed and left, so the set was never resident at once"
    );
    assert_eq!(
        c.query::<Station>()
            .filter(Station::plays().eq(1))
            .count()
            .unwrap(),
        240
    );
}

// --- upserts --------------------------------------------------------------------------------

#[test]
fn insert_new_never_touches_an_existing_row() {
    let c = stations(2);
    assert!(!c.insert_new(station(1, 99)).unwrap());
    assert_eq!(c.get_value::<Station>(1u32).unwrap().votes, 1);
    assert!(c.insert_new(station(3, 7)).unwrap());
    c.save().unwrap();
    assert_eq!(c.table_count::<Station>().unwrap(), 3);
    // A row only in the file counts as existing too.
    let path = temp_db("insert-new");
    {
        let c = ModelContainer::open(Sqlite::at(&path), schema![Station]).unwrap();
        c.insert(station(5, 5));
        c.save().unwrap();
    }
    let c = ModelContainer::open(Sqlite::at(&path), schema![Station]).unwrap();
    assert!(!c.insert_new(station(5, 0)).unwrap());
    c.save().unwrap();
    assert_eq!(c.get_value::<Station>(5u32).unwrap().votes, 5);
}

#[test]
fn put_writes_only_the_fields_that_differ() {
    let (driver, log) = Recorder::new();
    let c = ModelContainer::open(driver, schema![Station]).unwrap();
    assert_eq!(c.put(station(1, 3)).unwrap(), Put::Inserted);
    c.save().unwrap();
    log.clear();

    let mut same = station(1, 3);
    same.playing = true; // transient: not compared, not written
    let sql = c
        .record_sql(|| assert_eq!(c.put(same).unwrap(), Put::Unchanged))
        .unwrap();
    assert!(sql.is_empty(), "an unchanged put writes nothing: {sql:?}");

    let mut renamed = station(1, 3);
    renamed.name = "Jazz FM".into();
    renamed.votes = 4;
    let sql = c
        .record_sql(|| assert_eq!(c.put(renamed).unwrap(), Put::Updated))
        .unwrap();
    assert_eq!(
        sql,
        ["UPDATE \"stations\" SET \"name\" = ?, \"votes\" = ? WHERE \"id\" = ?"]
    );
}

#[test]
fn put_keeping_preserves_the_users_own_columns() {
    let c = stations(1);
    let row = c.get::<Station>(1u32).unwrap();
    row.favorite().write(true);
    row.plays().write(12);
    c.save().unwrap();

    let mut fresh = station(1, 40);
    fresh.name = "From the index".into();
    assert_eq!(
        c.put_keeping(fresh, &["favorite", "plays"]).unwrap(),
        Put::Updated
    );
    c.save().unwrap();
    let stored = c.get_value::<Station>(1u32).unwrap();
    assert_eq!(
        (
            stored.name.as_str(),
            stored.votes,
            stored.favorite,
            stored.plays
        ),
        ("From the index", 40, true, 12)
    );

    let err = c.put_keeping(station(1, 40), &["favourite"]).unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Unsupported, "a typo is refused");
}

#[test]
fn an_unchanged_put_reaches_no_participant_and_wakes_no_reader() {
    let c = stations(1);
    let seen: Rc<RefCell<Vec<(String, RowChangeKind)>>> = Rc::default();
    c.install_transaction_participant(Journal(seen.clone()))
        .unwrap();
    let row = c.get::<Station>(1u32).unwrap();
    let wakes = Rc::new(std::cell::Cell::new(0));
    let w = wakes.clone();
    day_reactive::bind(move || row.name().read(), move |_| w.set(w.get() + 1));
    let initial = wakes.get();
    assert_eq!(c.put(station(1, 1)).unwrap(), Put::Unchanged);
    assert!(!row.name().write_if_changed("Station 01".into()));
    c.save().unwrap();
    day_reactive::flush_sync();
    assert!(seen.borrow().is_empty(), "{:?}", seen.borrow());
    assert_eq!(wakes.get(), initial, "nothing announced");

    assert!(row.name().write_if_changed("Other".into()));
    c.save().unwrap();
    day_reactive::flush_sync();
    assert_eq!(seen.borrow().len(), 1);
    assert_eq!(wakes.get(), initial + 1);
}

#[test]
fn a_put_is_undone_field_by_field() {
    let c = stations(1);
    let stack = c.undo(10);
    day_reactive::flush_sync();
    let mut changed = station(1, 1);
    changed.name = "Changed".into();
    assert_eq!(c.put(changed).unwrap(), Put::Updated);
    c.save().unwrap();
    day_reactive::flush_sync();
    assert!(stack.undo());
    c.save().unwrap();
    assert_eq!(c.get_value::<Station>(1u32).unwrap().name, "Station 01");
}

// --- keys -----------------------------------------------------------------------------------

#[test]
fn auto_keys_count_up_and_are_never_reused() {
    let path = temp_db("auto");
    let last = {
        let c = ModelContainer::open(Sqlite::at(&path), schema![Visit]).unwrap();
        let a = c.insert_auto(Visit {
            url: "a".into(),
            ..Visit::default()
        });
        let b = c.insert_auto(Visit {
            url: "b".into(),
            ..Visit::default()
        });
        assert_eq!((a.unwrap().handle(), b.unwrap().handle()), (1, 2));
        c.save().unwrap();
        c.delete::<Visit>(2u64).unwrap();
        c.save().unwrap();
        let next = c.next_key::<Visit>().unwrap();
        assert_eq!(next, 3, "the deleted newest key is not handed out again");
        let c2 = c.insert_auto(Visit::default()).unwrap();
        c.save().unwrap();
        c2.handle()
    };
    // The sequence survives a reopen, and a cleared table still does not restart it.
    let c = ModelContainer::open(Sqlite::at(&path), schema![Visit]).unwrap();
    assert_eq!(c.clear::<Visit>().unwrap(), 2);
    c.save().unwrap();
    let after = c.insert_auto(Visit::default()).unwrap();
    assert!(after.handle() > last, "{} after {last}", after.handle());
    c.save().unwrap();
    assert_eq!(
        c.get_value::<Visit>(after).unwrap().id,
        after.handle(),
        "the key went into the id field"
    );
}

#[test]
fn deleting_the_newest_rows_records_the_sequence() {
    // Rows from a file that never handed out a key: no sequence is recorded yet.
    let path = temp_db("auto-delete");
    {
        let c = ModelContainer::open(Sqlite::at(&path), schema![Visit]).unwrap();
        for id in 1..=3 {
            c.insert(Visit {
                id,
                url: format!("v{id}"),
            });
        }
        c.save().unwrap();
    }
    // A session that only deletes the newest rows, allocating nothing.
    {
        let c = ModelContainer::open(Sqlite::at(&path), schema![Visit]).unwrap();
        c.delete_all::<Visit>([2u64, 3]).unwrap();
        c.save().unwrap();
    }
    let c = ModelContainer::open(Sqlite::at(&path), schema![Visit]).unwrap();
    assert_eq!(
        c.next_key::<Visit>().unwrap(),
        4,
        "the deleted keys stay retired after a reopen"
    );
}

#[test]
fn next_key_starts_above_rows_written_before_the_sequence() {
    let c = ModelContainer::open(Sqlite::memory(), schema![Visit, Station]).unwrap();
    c.insert(Visit {
        id: 41,
        url: "legacy".into(),
    });
    // Unflushed rows count as well as stored ones.
    assert_eq!(c.next_key::<Visit>().unwrap(), 42);
    c.save().unwrap();
    assert_eq!(c.next_key::<Visit>().unwrap(), 43);
    // Any integer-keyed model can reserve keys; only `auto` ones insert with them.
    assert_eq!(c.next_key::<Station>().unwrap(), 1);
    let err = c.insert_auto(station(0, 0)).unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Unsupported);
}

#[test]
fn an_undone_insert_does_not_free_its_key() {
    let c = ModelContainer::open(Sqlite::memory(), schema![Visit]).unwrap();
    let stack = c.undo(10);
    day_reactive::flush_sync();
    let first = c.insert_auto(Visit::default()).unwrap();
    c.save().unwrap();
    day_reactive::flush_sync();
    assert!(stack.undo());
    c.save().unwrap();
    let second = c.insert_auto(Visit::default()).unwrap();
    assert_ne!(
        first, second,
        "the undone row's key stays its own, so restoring it can never collide"
    );
    c.save().unwrap();
    assert_eq!(c.table_count::<Visit>().unwrap(), 1);
}

#[test]
fn the_sequence_is_written_with_the_flush() {
    let (driver, log) = Recorder::new();
    let c = ModelContainer::open(driver, schema![Visit]).unwrap();
    c.insert_auto(Visit::default()).unwrap();
    log.clear();
    c.save().unwrap();
    let entries = log.entries();
    let seq = entries
        .iter()
        .find(|(sql, _)| sql.starts_with("INSERT INTO _day_sequence"))
        .expect("the sequence statement");
    assert_eq!(seq.1, [Value::Text("visits".into()), Value::Int(1)]);
    log.clear();
    c.insert_auto(Visit::default()).unwrap();
    c.save().unwrap();
    assert_eq!(
        log.sql()
            .iter()
            .filter(|s| s.contains("_day_sequence"))
            .count(),
        1,
        "the table exists now, so only the sequence is written: {:?}",
        log.sql()
    );
    log.clear();
    c.insert(Visit {
        id: 9,
        url: String::new(),
    });
    c.save().unwrap();
    assert!(
        log.sql().iter().all(|s| !s.contains("_day_sequence")),
        "an unchanged sequence is not written again: {:?}",
        log.sql()
    );
}

// --- the window on the fallback path ----------------------------------------------------

/// The built-in driver, reporting no `day_fold`: case-insensitive predicates take the
/// fallback path, which filters in memory and applies the window itself.
struct NoFold(Sqlite);

impl day_persistence::SqliteDriver for NoFold {
    type Connection = <Sqlite as day_persistence::SqliteDriver>::Connection;
    fn open(self) -> Result<Self::Connection, day_persistence::DbError> {
        self.0.open()
    }
    fn capabilities(&self) -> day_persistence::Capabilities {
        day_persistence::Capabilities {
            unicode_fold: false,
            ..self.0.capabilities()
        }
    }
}

#[test]
fn the_fallback_path_windows_like_the_sql_path() {
    let fold = stations(12);
    let no_fold = ModelContainer::open(NoFold(Sqlite::memory()), schema![Station]).unwrap();
    for i in 1..=12 {
        no_fold.insert(station(i, i64::from(i % 5)));
    }
    no_fold.save().unwrap();
    let ask = |c: &ModelContainer| {
        let q = || {
            c.query::<Station>()
                .filter(Station::name().contains_ci("STATION 1"))
                .sort(Station::name().desc())
        };
        (
            q().offset(1)
                .limit(2)
                .try_ids()
                .unwrap()
                .iter()
                .map(|id| id.handle())
                .collect::<Vec<_>>(),
            q().offset(1).count().unwrap(),
            q().offset(2).live().ids().len(),
        )
    };
    assert_eq!(ask(&fold), (vec![11, 10], 2, 1));
    assert_eq!(ask(&no_fold), ask(&fold));
}
