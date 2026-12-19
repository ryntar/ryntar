//! Report 2 — totals: the number of cities and the population per country.
//!
//! The server computes the totals (`aggs`) and the request asks for no documents (`size: 0`): the response is
//! a few hundred bytes whatever the size of the index. This is the first thing to reach for in a report —
//! adding up thousands of documents in the site is the expensive way.
//!
//!     cargo run -p ryntar-client --example report_population -- http://127.0.0.1:9200
use ryntar_client::{Buckets, Client, Error, Metric};
use serde::Deserialize;
use serde_json::json;
use std::borrow::Cow;

/// One field per aggregation name of the request.
#[derive(Deserialize)]
struct Totals<'a> {
    #[serde(borrow)]
    by_country: Buckets<Country<'a>>,
    all_people: Metric,
}

#[derive(Deserialize)]
struct Country<'a> {
    #[serde(borrow)]
    key: Cow<'a, str>,
    doc_count: u64,
    people: Metric,
    largest: Metric,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:9200".into());
    let ryntar = Client::new(&url)?;

    let request = json!({
        "size": 0,
        "aggs": {
            "by_country": {
                "terms": {"field": "country", "size": 100, "order": {"people": "desc"}},
                "aggs": {
                    "people": {"sum": {"field": "population"}},
                    "largest": {"max": {"field": "population"}}
                }
            },
            "all_people": {"sum": {"field": "population"}}
        }
    });
    let resp = ryntar.search("demo-cities", &request).await?;
    let totals: Totals = resp.aggs()?;

    println!(
        "{:<8} {:>6} {:>14} {:>14}",
        "country", "cities", "population", "largest city"
    );
    for c in &totals.by_country.buckets {
        println!(
            "{:<8} {:>6} {:>14.0} {:>14.0}",
            c.key,
            c.doc_count,
            c.people.value.unwrap_or(0.0),
            c.largest.value.unwrap_or(0.0)
        );
    }
    println!(
        "{:<8} {:>6} {:>14.0}",
        "total",
        "",
        totals.all_people.value.unwrap_or(0.0)
    );
    println!("(response: {} bytes)", resp.bytes().len());
    Ok(())
}
