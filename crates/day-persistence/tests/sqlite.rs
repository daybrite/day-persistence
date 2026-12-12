// Copyright © The Daybrite Project
// SPDX-License-Identifier: MPL-2.0

//! The real driver, on real files: rows survive a reopen, hand-made tables coexist, backups
//! open clean, and lightweight migration closes column gaps without losing data.

use day_model::Op;
use day_persistence::{Model, ModelContainer, Sqlite, schema};
use day_reactive::Binding;

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "notes")]
struct Note {
    #[model(id)]
    id: u32,
    title: String,
    pinned: bool,
}

/// A fresh path under the OS temp dir; the test owns it for its lifetime.
fn temp_db(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "day-persistence-{}-{}.db",
        std::process::id(),
        name
    ));
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
    let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
    path
}

#[test]
fn rows_survive_a_reopen() {
    let path = temp_db("reopen");
    {
        let container = ModelContainer::open(Sqlite::at(&path), schema![Note]).expect("open");
        let store = container.cache::<Note>();
        store.restructure("add", Op::Insert, 1, |v| {
            v.push(Note {
                id: 1,
                title: "first".into(),
                pinned: false,
            });
        });
        store.restructure("add", Op::Insert, 2, |v| {
            v.push(Note {
                id: 2,
                title: "second".into(),
                pinned: true,
            });
        });
        store.elem(1).title().write("first, edited".into());
        store.restructure("remove", Op::Delete, 2, |v| {
            v.remove(2);
        });
        container.save().expect("save");
    }
    {
        let container = ModelContainer::open(Sqlite::at(&path), schema![Note]).expect("reopen");
        let survivors = container.query::<Note>().live();
        assert_eq!(survivors.ids(), [1]);
        assert_eq!(
            container.get::<Note>(1u32).expect("faults").title().peek(),
            "first, edited"
        );
    }
    let _ = std::fs::remove_file(&path);
}

#[test]
fn hand_made_tables_coexist_with_days() {
    let path = temp_db("coexist");
    {
        let conn = rusqlite::Connection::open(&path).expect("raw open");
        conn.execute_batch(
            "CREATE TABLE app_journal (entry TEXT); INSERT INTO app_journal VALUES ('mine');",
        )
        .expect("hand-made table");
    }
    {
        let container = ModelContainer::open(Sqlite::at(&path), schema![Note]).expect("open");
        let store = container.cache::<Note>();
        store.restructure("add", Op::Insert, 1, |v| {
            v.push(Note {
                id: 1,
                title: "days".into(),
                pinned: false,
            });
        });
        container.save().expect("save");
        container.checkpoint().expect("checkpoint");
    }
    {
        let conn = rusqlite::Connection::open(&path).expect("raw reopen");
        let entry: String = conn
            .query_row("SELECT entry FROM app_journal", [], |r| r.get(0))
            .expect("hand-made row untouched");
        assert_eq!(entry, "mine");
        let title: String = conn
            .query_row("SELECT title FROM notes WHERE id = 1", [], |r| r.get(0))
            .expect("day row present");
        assert_eq!(title, "days");
    }
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_backup_taken_mid_write_opens_clean() {
    let path = temp_db("backup-src");
    let backup = temp_db("backup-dst");
    let container = ModelContainer::open(Sqlite::at(&path), schema![Note]).expect("open");
    let store = container.cache::<Note>();
    store.restructure("add", Op::Insert, 1, |v| {
        v.push(Note {
            id: 1,
            title: "saved".into(),
            pinned: false,
        });
    });
    container.save().expect("save");
    // Edits still pending when the backup is asked for: backup_to flushes them first, so the
    // snapshot is transactionally consistent and complete.
    container.set_autosave(false);
    store.elem(1).title().write("saved, then edited".into());
    container.backup_to(&backup).expect("backup");

    let restored = ModelContainer::open(Sqlite::at(&backup), schema![Note]).expect("open backup");
    assert_eq!(
        restored.get::<Note>(1u32).expect("faults").title().peek(),
        "saved, then edited"
    );
    assert_eq!(
        restored.integrity_check().expect("check"),
        Vec::<String>::new()
    );
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&backup);
}

#[test]
fn an_added_column_backfills_and_a_dropped_one_goes() {
    // The same table, declared twice: yesterday's shape and today's.
    #[derive(Model, Clone, Default, PartialEq, Debug)]
    #[model(table = "tasks")]
    struct TaskV1 {
        #[model(id)]
        id: u32,
        title: String,
        legacy: String,
    }
    #[derive(Model, Clone, Default, PartialEq, Debug)]
    #[model(table = "tasks")]
    struct TaskV2 {
        #[model(id)]
        id: u32,
        title: String,
        count: i64,
    }

    let path = temp_db("migrate");
    {
        let container = ModelContainer::open(Sqlite::at(&path), schema![TaskV1]).expect("v1");
        container
            .cache::<TaskV1>()
            .restructure("add", Op::Insert, 1, |v| {
                v.push(TaskV1 {
                    id: 1,
                    title: "carried".into(),
                    legacy: "gone tomorrow".into(),
                });
            });
        container.save().expect("save");
        container.checkpoint().expect("checkpoint");
    }
    {
        let container = ModelContainer::open(Sqlite::at(&path), schema![TaskV2]).expect("v2");
        let row = container.get::<TaskV2>(1u32).expect("faults");
        assert_eq!(row.title().peek(), "carried");
        assert_eq!(row.count().peek(), 0, "added column backfilled");
        container.checkpoint().expect("checkpoint");
    }
    {
        let conn = rusqlite::Connection::open(&path).expect("raw");
        let cols: Vec<String> = conn
            .prepare("PRAGMA table_info(tasks)")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(1))
            .unwrap()
            .map(|c| c.unwrap())
            .collect();
        assert_eq!(
            cols,
            ["id", "title", "count"],
            "legacy dropped, count added"
        );
    }
    let _ = std::fs::remove_file(&path);
}

#[test]
fn the_created_table_is_strict_and_readable_by_any_tool() {
    let path = temp_db("ddl");
    {
        let _c = ModelContainer::open(Sqlite::at(&path), schema![Note]).expect("open");
    }
    let conn = rusqlite::Connection::open(&path).expect("raw");
    let ddl: String = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'notes'",
            [],
            |r| r.get(0),
        )
        .expect("schema row");
    assert!(ddl.ends_with("STRICT"), "{ddl}");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn size_and_vacuum_report_something_sane() {
    let path = temp_db("size");
    let container = ModelContainer::open(Sqlite::at(&path), schema![Note]).expect("open");
    container
        .cache::<Note>()
        .restructure("add", Op::Insert, 1, |v| {
            v.push(Note {
                id: 1,
                title: "x".repeat(4096),
                pinned: false,
            });
        });
    container.save().expect("save");
    container.vacuum().expect("vacuum");
    assert!(container.size_bytes().expect("size") > 0);
    let _ = std::fs::remove_file(&path);
}

/// `trace_sql` rides the engine's own trace: migrations, the autosave fold's statements, and
/// query `SELECT`s all land in the sink, with bound parameters expanded by SQLite itself.
#[test]
fn trace_sql_logs_every_statement_the_engine_runs() {
    use std::cell::RefCell;
    use std::rc::Rc;

    #[derive(Model, Clone, Default, PartialEq)]
    #[model(table = "traced_notes")]
    struct TracedNote {
        #[model(id)]
        id: u32,
        body: String,
    }

    let seen: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = seen.clone();
    let driver = Sqlite::memory().trace_sql(move |sql| sink.borrow_mut().push(sql.to_string()));
    let container = ModelContainer::open(driver, schema![TracedNote]).expect("open");
    let store = container.cache::<TracedNote>();
    store.update("seed", |k| {
        k.push(TracedNote {
            id: 1,
            body: "rain later".into(),
        });
    });
    container.save().expect("flush");

    let log = seen.borrow();
    assert!(
        log.iter()
            .any(|s| s.contains("CREATE TABLE") && s.contains("traced_notes")),
        "migration logged: {log:?}"
    );
    assert!(
        log.iter()
            .any(|s| s.contains("INSERT INTO \"traced_notes\"") && s.contains("'rain later'")),
        "flush logged with parameters expanded: {log:?}"
    );
}

/// Work the engine does inside a statement (a trigger body, a foreign-key action) is
/// reported as a `-- …` comment, never as the firing statement again: an insert into a
/// text-indexed table is one statement line, and a parent's `DELETE` is one line however
/// many rows `ON DELETE CASCADE` takes with it.
#[test]
fn trace_sql_reports_engine_frames_as_comments() {
    use std::cell::RefCell;
    use std::rc::Rc;

    #[derive(Model, Clone, Default, PartialEq)]
    #[model(table = "traced_albums", fts("title"))]
    struct TracedAlbum {
        #[model(id)]
        id: u32,
        title: String,
        #[model(relation(target = TracedPhoto, inverse = "album", delete = "cascade"))]
        photos: day_persistence::Many<TracedPhoto>,
    }

    #[derive(Model, Clone, Default, PartialEq)]
    #[model(table = "traced_photos")]
    struct TracedPhoto {
        #[model(id)]
        id: u32,
        album: day_persistence::One<TracedAlbum>,
    }

    let seen: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = seen.clone();
    let driver = Sqlite::memory().trace_sql(move |sql| sink.borrow_mut().push(sql.to_string()));
    let container = ModelContainer::open(driver, schema![TracedAlbum, TracedPhoto]).expect("open");
    container.set_autosave(false);
    seen.borrow_mut().clear();

    container.insert(TracedAlbum {
        id: 1,
        title: "kyoto".into(),
        ..Default::default()
    });
    container.save().expect("flush");
    {
        let log = seen.borrow();
        let inserts = log
            .iter()
            .filter(|s| s.starts_with("INSERT INTO \"traced_albums\""))
            .count();
        assert_eq!(
            inserts, 1,
            "one upsert for one row, not one per trigger: {log:?}"
        );
        assert!(
            log.iter()
                .any(|s| s.starts_with("-- TRIGGER traced_albums_fts_ai")),
            "the FTS insert trigger is reported as its comment: {log:?}"
        );
    }

    for id in 1..=3 {
        container.insert(TracedPhoto {
            id,
            album: day_persistence::One::to(1u32),
        });
    }
    container.save().expect("flush photos");
    // Delete through raw SQL so the engine alone cascades, with no in-process pipeline to
    // issue child deletes of its own.
    seen.borrow_mut().clear();
    container
        .try_with_connection(|conn| {
            conn.execute(
                "DELETE FROM \"traced_albums\" WHERE \"id\" = ?",
                &[day_persistence::Value::Int(1)],
            )
            .map(|_| ())
        })
        .expect("raw delete");
    let log = seen.borrow();
    let deletes = log
        .iter()
        .filter(|s| s.starts_with("DELETE FROM \"traced_albums\""))
        .count();
    assert_eq!(
        deletes, 1,
        "the parent DELETE once, not once per cascaded row: {log:?}"
    );
    // The engine runs one action program per parent row it deletes (that program takes all
    // three photos), so the cascade shows as a frame, never as the DELETE again.
    assert!(
        log.iter().any(|s| s == "-- foreign-key action"),
        "the cascade is reported as a foreign-key-action frame: {log:?}"
    );
    // The count below is traced too, so the sink must be free to take the lock.
    drop(log);
    // Statements prepared afresh (`query_named` does not cache) can reuse the address of the
    // one just finalized; each is still its own line, never mistaken for a frame of the last.
    seen.borrow_mut().clear();
    for n in 1..=3 {
        container
            .try_with_connection(|conn| {
                conn.query_named(&format!("SELECT {n} AS fixture"), &[], &mut |_, _| {})
            })
            .expect("fresh statement");
    }
    let fresh: Vec<String> = seen
        .borrow()
        .iter()
        .filter(|s| s.starts_with("SELECT"))
        .cloned()
        .collect();
    assert_eq!(
        fresh,
        [
            "SELECT 1 AS fixture",
            "SELECT 2 AS fixture",
            "SELECT 3 AS fixture"
        ],
        "{:?}",
        seen.borrow()
    );
    let mut left = -1;
    container
        .try_with_connection(|conn| {
            conn.query("SELECT COUNT(*) FROM \"traced_photos\"", &[], &mut |row| {
                left = row.get(0).as_int().unwrap_or(-1);
            })
        })
        .expect("count");
    assert_eq!(left, 0, "the engine did cascade");
}

// --- untrusted SQL --------------------------------------------------------------------------

/// A connection opened with `untrusted()` runs ordinary SQL but cannot reach any other file:
/// `ATTACH` and `VACUUM INTO` (which attaches its target) both fail, and nothing is written
/// at the target path. A default connection keeps both.
#[test]
fn an_untrusted_connection_cannot_reach_other_files() {
    use day_persistence::{SqliteConnection, SqliteDriver};
    let dir =
        std::env::temp_dir().join(format!("day-persistence-untrusted-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let other = dir.join("other.db");
    let copy = dir.join("copy.db");
    let mut conn = Sqlite::at(dir.join("app.db"))
        .untrusted()
        .open()
        .expect("untrusted open");
    conn.execute_batch("CREATE TABLE t (n INTEGER); INSERT INTO t VALUES (1);")
        .expect("ordinary SQL runs");
    let mut n = 0;
    conn.query("SELECT count(*) FROM t", &[], &mut |r| {
        n = r.get(0).as_int().unwrap();
    })
    .unwrap();
    assert_eq!(n, 1);
    let attach = format!("ATTACH '{}' AS other", other.display());
    assert!(conn.execute_batch(&attach).is_err(), "ATTACH is refused");
    assert!(!other.exists(), "a refused ATTACH creates no file");
    let vacuum = format!("VACUUM INTO '{}'", copy.display());
    assert!(
        conn.execute_batch(&vacuum).is_err(),
        "VACUUM INTO is refused"
    );
    assert!(!copy.exists(), "a refused VACUUM INTO writes no file");
    drop(conn);

    let mut trusted = Sqlite::at(dir.join("app.db")).open().expect("trusted open");
    trusted
        .execute_batch(&attach)
        .expect("a trusted connection attaches");
    trusted.execute_batch("DETACH other").unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
