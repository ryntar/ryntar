//! Creates the index `demo-cities` the two report examples read, with a few documents.
//!
//!     cargo run -p ryntar-client --example seed_demo -- http://127.0.0.1:9200
use reqwest::Method;
use ryntar_client::{Client, Error};

/// Id, name, country, population (rounded figures, for the demo only).
const CITIES: &[(&str, &str, &str, u64)] = &[
    ("1", "Berlin", "DE", 3_677_000),
    ("2", "Hamburg", "DE", 1_906_000),
    ("3", "München", "DE", 1_488_000),
    ("4", "Paris", "FR", 2_133_000),
    ("5", "Marseille", "FR", 873_000),
    ("6", "Lyon", "FR", 522_000),
    ("7", "Roma", "IT", 2_748_000),
    ("8", "Milano", "IT", 1_371_000),
    ("9", "Madrid", "ES", 3_332_000),
    ("10", "Barcelona", "ES", 1_636_000),
];

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "http://127.0.0.1:9200".into());
    let ryntar = Client::new(&url)?;

    match ryntar.send(Method::DELETE, "/demo-cities", None, "").await {
        Ok(_) | Err(Error::Server { status: 404, .. }) => {}
        Err(e) => return Err(e),
    }
    let mapping = serde_json::json!({"mappings": {"properties": {
        "city_id": {"type": "long"},
        "name": {"type": "text"},
        "country": {"type": "keyword"},
        "population": {"type": "long"},
        "note": {"type": "text"}
    }}});
    ryntar
        .send(
            Method::PUT,
            "/demo-cities",
            Some(serde_json::to_vec(&mapping)?),
            "application/json",
        )
        .await?;

    let mut bulk = Vec::new();
    for (id, name, country, population) in CITIES {
        serde_json::to_writer(&mut bulk, &serde_json::json!({"index": {"_id": id}}))?;
        bulk.push(b'\n');
        let doc = serde_json::json!({
            "city_id": id.parse::<u64>().unwrap_or(0), "name": name, "country": country,
            "population": population,
            "note": "a field the reports do not ask for"
        });
        serde_json::to_writer(&mut bulk, &doc)?;
        bulk.push(b'\n');
    }
    let answer = ryntar
        .send(
            Method::POST,
            "/demo-cities/_bulk?refresh=true",
            Some(bulk),
            "application/x-ndjson",
        )
        .await?;
    // (the status is 200 also when documents were refused)
    let answer: serde_json::Value = serde_json::from_slice(&answer)?;
    if answer["errors"] != false {
        let failed = answer["items"].as_array().into_iter().flatten();
        let first = failed.map(|i| &i["index"]["error"]).find(|e| !e.is_null());
        return Err(Error::Server {
            status: 200,
            kind: "bulk_errors".into(),
            reason: first.unwrap_or(&answer).to_string(),
        });
    }
    println!("demo-cities: {} documents", CITIES.len());
    Ok(())
}
