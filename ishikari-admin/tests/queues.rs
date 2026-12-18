//! The Queues pages pause and resume a queue, and show which are paused.

mod common;

use axum::http::{header, StatusCode};
use axum::Router;
use common::{body, get, post_form, TestDb};
use ishikari::Postgres;
use ishikari_admin::AppState;

fn admin(db: &TestDb) -> Router {
    let state = AppState::with_schema(db.pool.clone(), &db.schema).with_base_path("/admin");
    Router::new().nest("/admin", ishikari_admin::app(state))
}

fn storage(db: &TestDb) -> Postgres {
    Postgres::new(db.pool.clone()).with_schema(&db.schema)
}

fn location(res: &axum::response::Response) -> String {
    res.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .to_string()
}

#[tokio::test]
async fn a_queue_is_paused_and_resumed_from_its_page() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    db.job("w", "available").await;
    let app = admin(&db);

    let html = body(get(&app, "/admin/queues/default", &[]).await).await;
    assert!(html.contains("/admin/queues/default/pause"));
    assert!(!html.contains(">paused<"));

    let res = post_form(&app, "/admin/queues/default/pause", &[]).await;
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    assert_eq!(location(&res), "/admin/queues/default");
    assert!(storage(&db).is_queue_paused("default").await.unwrap());

    let html = body(get(&app, "/admin/queues/default", &[]).await).await;
    assert!(html.contains(">paused<"), "a badge");
    assert!(html.contains("/admin/queues/default/resume"));
    assert!(!html.contains("/admin/queues/default/pause"));

    let res = post_form(&app, "/admin/queues/default/resume", &[]).await;
    assert_eq!(res.status(), StatusCode::SEE_OTHER);
    assert!(!storage(&db).is_queue_paused("default").await.unwrap());

    db.drop().await;
}

#[tokio::test]
async fn the_list_shows_paused_queues_even_without_jobs_and_goes_back_to_itself() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    db.job("w", "available").await;
    storage(&db).pause_queue("idle mail").await.unwrap();
    let app = admin(&db);

    let html = body(get(&app, "/admin/queues", &[]).await).await;
    assert!(html.contains("idle mail"), "a paused queue with no jobs");
    assert!(html.contains("/admin/queues/idle%20mail/resume"));
    assert!(html.contains("/admin/queues/default/pause"));
    assert_eq!(html.matches(">paused<").count(), 1);

    let res = post_form(&app, "/admin/queues/default/pause", &[("back", "list")]).await;
    assert_eq!(location(&res), "/admin/queues");
    let res = post_form(&app, "/admin/queues/idle%20mail/resume", &[]).await;
    assert_eq!(location(&res), "/admin/queues/idle%20mail");
    assert!(!storage(&db).is_queue_paused("idle mail").await.unwrap());
    assert!(storage(&db).is_queue_paused("default").await.unwrap());

    db.drop().await;
}
