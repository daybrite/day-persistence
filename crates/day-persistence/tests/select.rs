// Copyright © The Daybrite Project
// SPDX-License-Identifier: MPL-2.0

//! Projections, aggregates and raw rows: values computed by the engine, read once or kept
//! live, without faulting a row into the cache. The live forms re-read only after a flush
//! that can change their answer, and wake their readers only when the answer differs.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use day_persistence::{
    DbErrorKind, FromRow, Many, Model, ModelContainer, One, Sqlite, SqliteConnectionExt, Value,
    count, count_where, schema,
};
use day_reactive::Binding;

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "feeds")]
struct Feed {
    #[model(id)]
    id: u32,
    title: String,
    muted: bool,
    #[model(relation(target = Article, inverse = "feed", delete = "cascade"))]
    articles: Many<Article>,
}

#[derive(Model, Clone, Default, PartialEq, Debug)]
#[model(table = "articles", fts("title"))]
struct Article {
    #[model(id)]
    id: u32,
    feed: One<Feed>,
    title: String,
    read: bool,
    words: i64,
    published: i64,
    #[model(json)]
    tags: Vec<String>,
    note: String,
}

fn article(id: u32, feed: u32, words: i64, read: bool) -> Article {
    Article {
        id,
        feed: One::to(feed),
        title: format!("Story {id:02}"),
        read,
        words,
        published: i64::from(id) * 100,
        tags: vec![format!("t{}", id % 3)],
        ..Article::default()
    }
}

fn open(driver: Sqlite) -> ModelContainer {
    let c = ModelContainer::open(driver, schema![Feed, Article]).expect("open");
    c.insert(Feed {
        id: 1,
        title: "Alpha".into(),
        ..Feed::default()
    });
    c.insert(Feed {
        id: 2,
        title: "Beta".into(),
        ..Feed::default()
    });
    c.insert(Feed {
        id: 3,
        title: "Empty".into(),
        ..Feed::default()
    });
    // Feed 1: articles 1–4 (1 and 2 read); feed 2: articles 5–6 (none read).
    for (id, feed, words, read) in [
        (1, 1, 100, true),
        (2, 1, 200, true),
        (3, 1, 300, false),
        (4, 1, 400, false),
        (5, 2, 50, false),
        (6, 2, 70, false),
    ] {
        c.insert(article(id, feed, words, read));
    }
    c.save().expect("seed");
    c
}

fn library() -> ModelContainer {
    open(Sqlite::memory())
}

fn resident(c: &ModelContainer) -> usize {
    c.cache::<Article>().with_untracked(day_model::Keyed::len)
}

/// Let pending effects and deferred requeries run.
fn settle() {
    day_reactive::flush_sync();
    day_reactive::flush_sync();
}

// --- one-shot scalars -------------------------------------------------------------------

#[test]
fn scalar_aggregates_read_once_and_fault_nothing() {
    let c = library();
    c.set_cache_limit(0);
    let before = resident(&c);
    let q = || c.query::<Article>();
    assert_eq!(q().max(Article::words()).unwrap(), Some(400));
    assert_eq!(q().min(Article::published()).unwrap(), Some(100));
    assert_eq!(q().sum(Article::words()).unwrap(), 1120);
    assert_eq!(
        q().filter(Article::read().eq(false))
            .sum(Article::words())
            .unwrap(),
        820
    );
    assert_eq!(
        q().select(Article::words().avg()).try_first().unwrap(),
        Some(Some(1120.0 / 6.0))
    );
    assert_eq!(
        q().select(Article::feed().count_distinct())
            .try_first()
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        resident(&c),
        before,
        "an aggregate brings no row into the cache"
    );
}

#[test]
fn an_empty_match_has_no_max_and_totals_zero() {
    let c = library();
    let none = || c.query::<Article>().filter(Article::words().gt(10_000));
    assert_eq!(none().max(Article::words()).unwrap(), None);
    assert_eq!(none().min(Article::title()).unwrap(), None);
    assert_eq!(none().sum(Article::words()).unwrap(), 0);
    assert_eq!(none().count_by(Article::feed()).unwrap(), Vec::new());
    // The summary row is still one row.
    assert_eq!(
        none()
            .select((count(), Article::words().sum(), Article::words().max()))
            .try_collect()
            .unwrap(),
        vec![(0, 0, None)]
    );
}

#[test]
fn the_next_position_is_the_max_plus_one() {
    let c = library();
    let next = || {
        c.query::<Article>()
            .filter(Article::feed().eq(One::to(1)))
            .max(Article::published())
            .unwrap()
            .map_or(0, |p| p + 1)
    };
    assert_eq!(next(), 401);
    // A pending insert counts: the read flushes first, as every read does.
    c.insert(article(7, 1, 10, false));
    assert_eq!(next(), 701);
}

// --- groups ------------------------------------------------------------------------------

#[test]
fn count_by_groups_in_value_order() {
    let c = library();
    let by_feed = c.query::<Article>().count_by(Article::feed()).unwrap();
    assert_eq!(by_feed, vec![(One::to(1), 4), (One::to(2), 2)]);
    let read = c.query::<Article>().count_by(Article::read()).unwrap();
    assert_eq!(read, vec![(false, 4), (true, 2)]);
}

#[test]
fn a_grouped_select_answers_a_summary_per_group() {
    let c = library();
    c.set_cache_limit(0);
    let before = resident(&c);
    let stats = c
        .query::<Article>()
        .select((
            Article::feed(),
            count_where(Article::read().eq(false)),
            count(),
            Article::published().max(),
            Article::words().sum(),
        ))
        .group_by(Article::feed())
        .try_collect()
        .unwrap();
    assert_eq!(
        stats,
        vec![
            (One::to(1), 2, 4, Some(400), 1000),
            (One::to(2), 2, 2, Some(600), 120),
        ]
    );
    assert_eq!(resident(&c), before);
}

#[test]
fn a_filtered_group_reads_only_matching_rows() {
    let c = library();
    let unread = c
        .query::<Article>()
        .filter(Article::read().eq(false))
        .select((Article::feed(), Article::words().sum()))
        .group_by(Article::feed())
        .try_collect()
        .unwrap();
    assert_eq!(unread, vec![(One::to(1), 700), (One::to(2), 120)]);
}

#[test]
fn grouping_by_two_columns_orders_by_both() {
    let c = library();
    let rows = c
        .query::<Article>()
        .select((Article::feed(), Article::read(), count()))
        .group_by(Article::feed())
        .group_by(Article::read())
        .try_collect()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (One::to(1), false, 2),
            (One::to(1), true, 2),
            (One::to(2), false, 2),
        ]
    );
}

#[test]
fn an_aggregate_reads_the_rows_the_window_selects() {
    let c = library();
    let top2 = c
        .query::<Article>()
        .sort(Article::words().desc())
        .limit(2)
        .sum(Article::words())
        .unwrap();
    assert_eq!(top2, 700, "the two largest, not the whole table");
    let past_first = c
        .query::<Article>()
        .sort(Article::words().desc())
        .offset(1)
        .select(count())
        .try_first()
        .unwrap();
    assert_eq!(past_first, Some(5));
}

#[test]
fn a_relation_predicate_filters_an_aggregate() {
    let c = library();
    c.get::<Feed>(2u32).expect("feed").muted().write(true);
    let audible = c
        .query::<Article>()
        .filter(Article::feed().any(Feed::muted().eq(false)))
        .sum(Article::words())
        .unwrap();
    assert_eq!(audible, 1000);
    // And from the other side: feeds that have unread articles.
    let feeds = c
        .query::<Feed>()
        .filter(Feed::articles().any(Article::read().eq(false)))
        .select(Feed::title())
        .try_collect()
        .unwrap();
    assert_eq!(feeds, vec!["Alpha".to_string(), "Beta".to_string()]);
}

// --- projections -------------------------------------------------------------------------

#[test]
fn a_projection_keeps_the_query_order_and_window() {
    let c = library();
    c.set_cache_limit(0);
    let before = resident(&c);
    let titles = c
        .query::<Article>()
        .filter(Article::read().eq(false))
        .sort(Article::words().desc())
        .offset(1)
        .limit(2)
        .select((Article::id(), Article::title(), Article::words()))
        .try_collect()
        .unwrap();
    assert_eq!(
        titles,
        vec![
            (3, "Story 03".to_string(), 300),
            (6, "Story 06".to_string(), 70),
        ]
    );
    assert_eq!(
        resident(&c),
        before,
        "a projection brings no row into the cache"
    );
}

#[test]
fn a_projection_decodes_through_the_column_codec() {
    let c = library();
    let tags = c
        .query::<Article>()
        .filter(Article::id().le(3))
        .select(Article::tags())
        .try_collect()
        .unwrap();
    assert_eq!(
        tags,
        vec![
            vec!["t1".to_string()],
            vec!["t2".to_string()],
            vec!["t0".to_string()],
        ]
    );
    let first = c
        .query::<Article>()
        .sort(Article::published().desc())
        .select(Article::title())
        .try_first()
        .unwrap();
    assert_eq!(first.as_deref(), Some("Story 06"));
}

#[test]
fn a_full_text_rank_orders_a_projection() {
    let c = library();
    let found = c
        .query::<Article>()
        .filter(Article::fts().matches("story"))
        .sort(day_persistence::rank())
        .limit(3)
        .select(Article::id())
        .try_collect()
        .unwrap();
    assert_eq!(found.len(), 3);
    let total = c
        .query::<Article>()
        .filter(Article::fts().matches("story"))
        .select(count())
        .try_first()
        .unwrap();
    assert_eq!(total, Some(6));
}

#[test]
fn a_column_of_another_table_is_refused() {
    let c = library();
    let err = c
        .query::<Article>()
        .select((Article::id(), Feed::title()))
        .try_collect()
        .unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Unsupported);
    let err = c
        .query::<Article>()
        .select(count())
        .group_by(Feed::title())
        .try_collect()
        .unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Unsupported);
}

// --- the fallback path ---------------------------------------------------------------------

/// The built-in driver, reporting no `day_fold`: case-insensitive predicates take the
/// fallback path.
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
fn a_folded_projection_answers_like_the_sql_path() {
    let folded = library();
    let no_fold = ModelContainer::open(NoFold(Sqlite::memory()), schema![Feed, Article]).unwrap();
    no_fold.insert(Feed {
        id: 1,
        ..Feed::default()
    });
    for id in 1..=6 {
        no_fold.insert(article(id, 1, i64::from(id) * 10, id % 2 == 0));
    }
    no_fold.save().unwrap();
    for id in 1..=6 {
        folded
            .get::<Article>(id)
            .expect("row")
            .words()
            .write(i64::from(id) * 10);
    }
    let ask = |c: &ModelContainer| {
        c.query::<Article>()
            .filter(Article::title().contains_ci("STORY 0"))
            .sort(Article::words().desc())
            .offset(1)
            .limit(3)
            .select((Article::id(), Article::words()))
            .try_collect()
            .unwrap()
    };
    assert_eq!(ask(&no_fold), vec![(5, 50), (4, 40), (3, 30)]);
    assert_eq!(ask(&no_fold), ask(&folded));
}

#[test]
fn a_folded_aggregate_without_day_fold_is_refused_not_guessed() {
    let no_fold = ModelContainer::open(NoFold(Sqlite::memory()), schema![Feed, Article]).unwrap();
    no_fold.insert(Feed {
        id: 1,
        ..Feed::default()
    });
    no_fold.insert(article(1, 1, 10, false));
    let err = no_fold
        .query::<Article>()
        .filter(Article::title().contains_ci("story"))
        .sum(Article::words())
        .unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Unsupported);
    // An exact predicate aggregates in SQL on any driver.
    assert_eq!(
        no_fold
            .query::<Article>()
            .filter(Article::title().contains("Story"))
            .sum(Article::words())
            .unwrap(),
        10
    );
}

// --- live selects ----------------------------------------------------------------------------

#[test]
fn a_live_group_follows_inserts_deletes_and_dependent_writes() {
    let c = library();
    let stats = c
        .query::<Article>()
        .select((
            Article::feed(),
            count_where(Article::read().eq(false)),
            count(),
        ))
        .group_by(Article::feed())
        .live();
    assert_eq!(stats.get(), vec![(One::to(1), 2, 4), (One::to(2), 2, 2)]);

    c.insert(article(7, 3, 5, false));
    c.save().unwrap();
    assert_eq!(
        stats.get(),
        vec![(One::to(1), 2, 4), (One::to(2), 2, 2), (One::to(3), 1, 1)]
    );

    // Reading an article changes the unread count: `read` is a column the aggregate reads.
    c.get::<Article>(3u32).expect("row").read().write(true);
    c.save().unwrap();
    assert_eq!(stats.get()[0], (One::to(1), 1, 4));

    // Moving an article to another feed regroups it.
    c.get::<Article>(4u32)
        .expect("row")
        .feed()
        .write(One::to(2));
    c.save().unwrap();
    assert_eq!(stats.get()[1], (One::to(2), 3, 3));

    c.delete::<Article>(7u32).unwrap();
    c.save().unwrap();
    assert_eq!(stats.get().len(), 2);
}

#[test]
fn a_live_select_ignores_writes_to_columns_it_never_reads() {
    let trace: Rc<RefCell<Vec<String>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = trace.clone();
    let c = open(Sqlite::memory().trace_sql(move |sql| sink.borrow_mut().push(sql.to_string())));
    let totals = c
        .query::<Article>()
        .filter(Article::read().eq(false))
        .select(Article::words().sum())
        .live();
    assert_eq!(totals.first(), Some(820));

    let runs = Rc::new(Cell::new(0));
    let (t2, runs2) = (totals.clone(), runs.clone());
    day_reactive::Effect::new(move || {
        let _ = t2.get();
        runs2.set(runs2.get() + 1);
    });
    assert_eq!(runs.get(), 1);
    let selects = |t: &[String]| t.iter().filter(|s| s.starts_with("SELECT SUM(")).count();
    let baseline = selects(&trace.borrow());

    for id in 1..=6u32 {
        c.get::<Article>(id)
            .expect("row")
            .note()
            .write(format!("note {id}"));
    }
    c.save().unwrap();
    settle();
    assert_eq!(
        selects(&trace.borrow()),
        baseline,
        "no re-read: `note` is not read"
    );
    assert_eq!(runs.get(), 1, "and no wake-up");

    // A write it reads, whose answer is the same, re-reads but does not wake the reader.
    c.get::<Article>(1u32).expect("row").words().write(999);
    c.save().unwrap();
    settle();
    assert_eq!(selects(&trace.borrow()), baseline + 1, "`words` is read");
    assert_eq!(
        runs.get(),
        1,
        "article 1 is read, so the total did not move"
    );

    c.get::<Article>(3u32).expect("row").words().write(310);
    c.save().unwrap();
    settle();
    assert_eq!(runs.get(), 2, "the total moved");
    assert_eq!(totals.first(), Some(830));
}

#[test]
fn a_live_select_over_a_relation_watches_the_far_table() {
    let c = library();
    let audible = c
        .query::<Article>()
        .filter(Article::feed().any(Feed::muted().eq(false)))
        .select(count())
        .live();
    assert_eq!(audible.first(), Some(6));
    c.get::<Feed>(2u32).expect("feed").muted().write(true);
    c.save().unwrap();
    assert_eq!(audible.first(), Some(4));
}

#[test]
fn a_live_count_where_watches_its_own_columns() {
    let c = library();
    let unread = c
        .query::<Article>()
        .select(count_where(Article::read().eq(false)))
        .live();
    assert_eq!(unread.first(), Some(4));
    c.get::<Article>(5u32).expect("row").read().write(true);
    c.save().unwrap();
    assert_eq!(unread.first(), Some(3));
}

#[test]
fn a_live_projection_tracks_renames() {
    let c = library();
    let titles = c
        .query::<Feed>()
        .sort(Feed::title().asc())
        .select(Feed::title())
        .live();
    assert_eq!(titles.get(), vec!["Alpha", "Beta", "Empty"]);
    c.get::<Feed>(1u32)
        .expect("feed")
        .title()
        .write("Zulu".into());
    c.save().unwrap();
    assert_eq!(titles.get(), vec!["Beta", "Empty", "Zulu"]);
    titles.with(|rows| assert_eq!(rows.len(), 3));
    assert_eq!(
        titles
            .with_untracked(|rows| rows.first().cloned())
            .as_deref(),
        Some("Beta")
    );
}

#[test]
fn autosave_settles_a_live_select_on_read() {
    let c = library();
    c.set_autosave(true);
    let n = c.query::<Article>().select(count()).live();
    assert_eq!(n.first(), Some(6));
    c.insert(article(9, 1, 1, false));
    assert_eq!(n.first(), Some(7), "the read flushed the pending insert");
}

// --- raw rows ------------------------------------------------------------------------------

#[derive(FromRow, Clone, PartialEq, Debug)]
struct FeedStat {
    feed: u32,
    title: String,
    unread: i64,
    newest: Option<i64>,
    #[model(transient)]
    shown: bool,
    #[model(json)]
    tags: Vec<String>,
}

const STATS: &str = "SELECT f.id, f.title, COUNT(CASE WHEN a.read = 0 THEN 1 END), \
                     MAX(a.published), '[\"x\"]' \
                     FROM feeds f LEFT JOIN articles a ON a.feed = f.id \
                     GROUP BY f.id ORDER BY f.id";

#[test]
fn raw_rows_decode_into_tuples_and_derived_structs() {
    let c = library();
    let pairs: Vec<(u32, String)> = c
        .query_rows(
            "SELECT id, title FROM feeds WHERE id <= ? ORDER BY id",
            &[Value::Int(2)],
        )
        .unwrap();
    assert_eq!(pairs, vec![(1, "Alpha".into()), (2, "Beta".into())]);

    let stats: Vec<FeedStat> = c.query_rows(STATS, &[]).unwrap();
    assert_eq!(
        stats[2],
        FeedStat {
            feed: 3,
            title: "Empty".into(),
            unread: 0,
            newest: None,
            shown: false,
            tags: vec!["x".into()],
        }
    );
    assert_eq!(stats[0].newest, Some(400));

    let one: Option<(i64,)> = c.query_row("SELECT COUNT(*) FROM articles", &[]).unwrap();
    assert_eq!(one, Some((6,)));
    let none: Option<(i64,)> = c
        .query_row("SELECT id FROM feeds WHERE id > 99", &[])
        .unwrap();
    assert_eq!(none, None);
}

#[test]
fn a_null_reads_as_the_default_and_a_mismatch_is_an_error() {
    let c = library();
    let (n, s): (i64, String) = c.query_row("SELECT NULL, NULL", &[]).unwrap().expect("row");
    assert_eq!((n, s), (0, String::new()));
    let err = c
        .query_rows::<(i64,)>("SELECT 'not a number'", &[])
        .unwrap_err();
    assert_eq!(err.kind, DbErrorKind::Decode);
}

#[test]
fn query_as_works_on_a_bare_connection() {
    let c = library();
    let titles = c
        .try_with_connection(|conn| {
            conn.query_as::<(String,)>("SELECT title FROM feeds ORDER BY title DESC", &[])
        })
        .unwrap();
    assert_eq!(
        titles,
        vec![("Empty".into(),), ("Beta".into(),), ("Alpha".into(),)]
    );
    let mut conn = day_persistence::SqliteDriver::open(Sqlite::memory()).unwrap();
    let row: Option<Vec<Value>> = conn.query_one("SELECT 1, 'a'", &[]).unwrap();
    assert_eq!(row, Some(vec![Value::Int(1), Value::Text("a".into())]));
}

#[test]
fn live_rows_rerun_when_a_named_table_flushes() {
    let c = library();
    let stats = c.live_rows::<FeedStat>(STATS, Vec::new(), &["feeds", "articles"]);
    assert_eq!(stats.get()[0].unread, 2);

    let runs = Rc::new(Cell::new(0));
    let (s2, runs2) = (stats.clone(), runs.clone());
    day_reactive::Effect::new(move || {
        let _ = s2.get();
        runs2.set(runs2.get() + 1);
    });
    c.get::<Article>(4u32).expect("row").read().write(true);
    c.save().unwrap();
    settle();
    assert_eq!(stats.get()[0].unread, 1);
    assert_eq!(runs.get(), 2);

    c.get::<Feed>(3u32)
        .expect("feed")
        .title()
        .write("Gamma".into());
    c.save().unwrap();
    settle();
    assert_eq!(stats.get()[2].title, "Gamma");
    assert_eq!(runs.get(), 3);
}

#[test]
fn live_rows_ignore_tables_they_do_not_name() {
    let c = library();
    let feeds = c.live_rows::<(u32, String)>(
        "SELECT id, title FROM feeds ORDER BY id",
        Vec::new(),
        &["feeds"],
    );
    let runs = Rc::new(Cell::new(0));
    let (f2, runs2) = (feeds.clone(), runs.clone());
    day_reactive::Effect::new(move || {
        let _ = f2.get();
        runs2.set(runs2.get() + 1);
    });
    c.get::<Article>(1u32)
        .expect("row")
        .title()
        .write("Renamed".into());
    c.save().unwrap();
    settle();
    assert_eq!(runs.get(), 1);
}

#[test]
fn a_failed_live_read_keeps_its_rows_and_reports() {
    let c = library();
    let rows = c.live_rows::<(i64,)>(
        "SELECT words FROM articles WHERE id = 1",
        Vec::new(),
        &["articles"],
    );
    assert_eq!(rows.get(), vec![(100,)]);
    assert!(rows.error().get_untracked().is_none());
    c.with_connection(|conn| conn.execute("ALTER TABLE articles RENAME TO gone", &[]))
        .unwrap();
    rows.refresh();
    assert_eq!(
        rows.get(),
        vec![(100,)],
        "a failed read is not an empty answer"
    );
    assert!(rows.error().get_untracked().is_some());
    assert!(rows.try_with(<[(i64,)]>::len).is_err());
}
