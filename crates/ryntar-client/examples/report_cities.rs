//! Report 1 — a list of documents: the cities of a country, largest first.
//!
//! Shows the three things that keep reading a list cheap:
//!   * the request names the fields it needs (`_source`), so the server sends nothing else;
//!   * `_source` is read straight into `City`, strings borrowed from the response body;
//!   * `scan` reads all matches page by page, so memory is one page however long the list is.
//!
//!     cargo run -p ryntar-client --example report_cities -- http://127.0.0.1:9200 DE
use ryntar_client::{Client, Error, Page};
use serde::Deserialize;
use serde_json::json;
use std::borrow::Cow;

/// One row of the report: exactly the fields it shows.
#[derive(Deserialize)]
struct City<'a> {
    #[serde(borrow)]
    name: Cow<'a, str>,
    population: u64,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut args = std::env::args().skip(1);
    let url = args.next().unwrap_or_else(|| "http://127.0.0.1:9200".into());
    let country = args.next().unwrap_or_else(|| "DE".into());
    let ryntar = Client::new(&url)?;

    let request = json!({
        "query": {"term": {"country": country}},
        "_source": ["name", "population"],
        // the last sort field is unique, so pages neither skip nor repeat a document
        "sort": [{"population": "desc"}, {"city_id": "asc"}]
    });

    // Pages of 2 only to show paging on ten documents; a real report would use about 1000.
    let mut pages = ryntar.scan("demo-cities", request, 2)?;
    let (mut rows, mut people) = (0u64, 0u64);
    while let Some(resp) = pages.next().await? {
        let page: Page<City> = resp.hits()?;
        if rows == 0 {
            let more = if page.total_is_exact { "" } else { " or more" };
            println!("Cities of {country}: {}{more} in total", page.total.unwrap_or(0));
        }
        for hit in &page.hits {
            rows += 1;
            people += hit.source.population;
            println!("{rows:>3}. {:<20} {:>12}", hit.source.name, hit.source.population);
        }
    }
    println!("     {:<20} {people:>12}", "all listed");
    Ok(())
}
