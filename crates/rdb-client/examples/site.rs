//! A minimal site: a separate web service that answers browsers and asks Ryntar for the data.
//!
//!     browser ──HTTP──▶ this site ──rdb-client──▶ Ryntar (any node that takes client requests)
//!
//! Two pages, one per kind of report:
//!     GET /cities/DE      a list of documents
//!     GET /population     totals computed by the server
//!
//! Each handler has the same three steps: build the request, read the response into structs, write the
//! answer. The rows borrow their strings from the Ryntar response and are serialised from there, so a city
//! name is never copied into a `String`.
//!
//! The rules of the site live in one place, as functions registered on the client (`main`): they run on
//! every search of every page. Here: a user sees only the countries allowed to them, no page may ask for
//! more than 100 documents, and every search is logged.
//!
//!     cargo run -p rdb-client --example site -- http://127.0.0.1:9200
//!     curl -H 'x-user: admin' http://127.0.0.1:8080/population      all four countries
//!     curl -H 'x-user: anna'  http://127.0.0.1:8080/population      DE and FR only
//!     curl -H 'x-user: anna'  http://127.0.0.1:8080/cities/IT       an empty list
//!     curl                    http://127.0.0.1:8080/population      403
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use rdb_client::{Buckets, Call, Client, Error, Metric, Page, Response as Found};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::borrow::Cow;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:9200".into());
    // one client for the whole site: it holds the open connections to Ryntar
    let ryntar = Client::new(&url)?
        .before(only_allowed_countries)
        .before(cap_size)
        .after(log_search)
        .on_error(log_failure);
    let app = Router::new()
        .route("/cities/{country}", get(cities))
        .route("/population", get(population))
        .with_state(ryntar);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    println!("site on http://127.0.0.1:8080, Ryntar at {url}");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Who is asking. A real site takes this from its session; the demo trusts a header.
struct User {
    name: String,
    /// `None`: every country.
    countries: Option<&'static [&'static str]>,
}

fn user_of(headers: &HeaderMap) -> Result<User, SiteError> {
    let name = headers.get("x-user").and_then(|v| v.to_str().ok()).unwrap_or("");
    let countries = match name {
        "admin" => None,
        "anna" => Some(&["DE", "FR"][..]),
        _ => {
            return Err(SiteError(
                StatusCode::FORBIDDEN,
                "unknown user: send x-user: admin or anna".into(),
            ))
        }
    };
    Ok(User {
        name: name.into(),
        countries,
    })
}

/// Before every search: the query is wrapped so that it matches only the user's countries. The documents
/// of other countries are never sent, and totals are computed without them.
fn only_allowed_countries(call: &Call<'_>, body: &mut serde_json::Value) -> Result<(), Error> {
    // a search without a user is a mistake in the site: refuse it rather than show everything
    let user = call
        .get::<User>()
        .ok_or_else(|| Error::Rejected("a search without a user".into()))?;
    if let Some(countries) = user.countries {
        // (these look past the query, and so past the filter)
        if let Some(part) = rdb_client::beside_query(body) {
            return Err(Error::Rejected(format!("[{part}] is not open to users")));
        }
        let query = body.get("query").cloned().unwrap_or_else(|| json!({"match_all": {}}));
        body["query"] = json!({"bool": {"must": [query], "filter": [{"terms": {"country": countries}}]}});
    }
    Ok(())
}

/// Before every search: no page asks for more than 100 documents.
fn cap_size(_: &Call<'_>, body: &mut serde_json::Value) -> Result<(), Error> {
    if body.get("size").is_some_and(|s| s.as_u64().is_none_or(|s| s > 100)) {
        body["size"] = 100.into();
    }
    Ok(())
}

/// After every search: one log line. The response is read where it lies, not copied.
fn log_search(call: &Call<'_>, found: &Found) -> Result<(), Error> {
    let who = call.get::<User>().map_or("-", |u| u.name.as_str());
    eprintln!(
        "search index={} user={who} response_bytes={}",
        call.index,
        found.bytes().len()
    );
    Ok(())
}

/// A search that failed is in the log too, with the user.
fn log_failure(call: &Call<'_>, e: &Error) {
    let who = call.get::<User>().map_or("-", |u| u.name.as_str());
    eprintln!("search index={} user={who} error={e}", call.index);
}

/// A row of the list, as stored in `_source` and as sent to the browser.
#[derive(Deserialize, Serialize)]
struct City<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
    population: u64,
}

async fn cities(
    State(ryntar): State<Client>,
    headers: HeaderMap,
    Path(country): Path<String>,
) -> Result<Response, SiteError> {
    // the client of this request: the shared one plus the user, for the rules to read
    let ryntar = ryntar.with(user_of(&headers)?);
    // input from the browser is checked before it goes into a query
    if country.len() != 2 || !country.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(SiteError(
            StatusCode::BAD_REQUEST,
            "country: two capital letters, like DE".into(),
        ));
    }
    // 1. the request: only this country, only the fields the page shows
    let request = json!({
        "query": {"term": {"country": country}},
        "_source": ["name", "population"],
        "sort": [{"population": "desc"}],
        "size": 100,
        // (of all of them, not only of those on the page)
        "aggs": {"people": {"sum": {"field": "population"}}}
    });
    let resp = ryntar.search("demo-cities", &request).await?;
    // 2. the response, read straight into rows
    let page: Page<City> = resp.hits()?;
    #[derive(Deserialize)]
    struct Sums {
        people: Metric,
    }
    let sums: Sums = resp.aggs()?;
    // 3. the answer: business logic goes here (this one adds a total)
    #[derive(Serialize)]
    struct Answer<'a> {
        country: &'a str,
        people: u64,
        cities: Vec<&'a City<'a>>,
    }
    let answer = Answer {
        country: &country,
        people: sums.people.value.unwrap_or(0.0) as u64,
        cities: page.hits.iter().map(|h| &h.source).collect(),
    };
    Ok(json_response(&answer))
}

async fn population(State(ryntar): State<Client>, headers: HeaderMap) -> Result<Response, SiteError> {
    let ryntar = ryntar.with(user_of(&headers)?);
    #[derive(Deserialize)]
    struct Totals<'a> {
        #[serde(borrow)]
        by_country: Buckets<Country<'a>>,
    }
    #[derive(Deserialize)]
    struct Country<'a> {
        #[serde(borrow)]
        key: Cow<'a, str>,
        doc_count: u64,
        people: Metric,
    }
    // the server adds up; the site receives one small row per country
    let request = json!({
        "size": 0,
        "aggs": {"by_country": {
            "terms": {"field": "country", "size": 100, "order": {"people": "desc"}},
            "aggs": {"people": {"sum": {"field": "population"}}}
        }}
    });
    let resp = ryntar.search("demo-cities", &request).await?;
    let totals: Totals = resp.aggs()?;

    #[derive(Serialize)]
    struct Row<'a> {
        country: &'a str,
        cities: u64,
        people: u64,
    }
    let rows: Vec<Row> = totals
        .by_country
        .buckets
        .iter()
        .map(|c| Row {
            country: &c.key,
            cities: c.doc_count,
            people: c.people.value.unwrap_or(0.0) as u64,
        })
        .collect();
    Ok(json_response(&rows))
}

fn json_response(value: &impl Serialize) -> Response {
    match serde_json::to_vec(value) {
        Ok(body) => ([(header::CONTENT_TYPE, "application/json")], body).into_response(),
        Err(e) => SiteError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

/// What a page answers when something fails. The details of a Ryntar error go to the log, not to the browser.
struct SiteError(StatusCode, String);

impl From<rdb_client::Error> for SiteError {
    fn from(e: rdb_client::Error) -> Self {
        eprintln!("ryntar: {e}");
        match e {
            Error::Rejected(_) => SiteError(StatusCode::FORBIDDEN, "not allowed".into()),
            _ => SiteError(StatusCode::BAD_GATEWAY, "the data service failed".into()),
        }
    }
}

impl IntoResponse for SiteError {
    fn into_response(self) -> Response {
        (self.0, self.1).into_response()
    }
}
