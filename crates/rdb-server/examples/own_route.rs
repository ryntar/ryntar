//! A program with the database inside and one route of its own: `GET /shop/search?q=...` runs a search and returns
//! only what a page needs, instead of the whole Elasticsearch response.
//!
//! ```bash
//! cargo run --profile fast -p rdb-server --example own_route
//! curl -s 'localhost:9200/shop/search?q=lamp'      # {"total":2,"products":[{"id":"1","name":"Desk lamp",...
//! curl -s 'localhost:9200/products/_search?q=lamp' # the Elasticsearch API is served as well
//! ```
use rdb_server::{Config, Request, Response, Role, Server};
use serde_json::{json, Value};

// (a request that takes more memory than there is ends with an error, not the program: see the crate documentation)
#[global_allocator]
static GLOBAL: rdb_server::Allocator<std::alloc::System> = rdb_server::Allocator(std::alloc::System);

fn search(req: &Request<'_>) -> Response {
    let Some(q) = req.query_param("q") else {
        return Response::error(400, "illegal_argument_exception", "the parameter [q] is missing");
    };
    let body = json!({
        "query": {"match": {"name": q}},
        "_source": ["name", "price"],
        "size": 20,
    });
    // with the permissions of the client: a client that may not search gets the 403 here
    let found = req.database().request("POST", "/products/_search", body.to_string());
    if !found.is_success() {
        return found;
    }
    let Ok(found) = serde_json::from_slice::<Value>(found.body()) else {
        return Response::error(500, "exception", "unreadable search response");
    };
    let products: Vec<Value> = found["hits"]["hits"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|h| json!({"id": h["_id"], "name": h["_source"]["name"], "price": h["_source"]["price"]}))
        .collect();
    let total = &found["hits"]["total"]["value"];
    Response::json(200, json!({"total": total, "products": products}).to_string())
}

fn main() -> Result<(), rdb_server::Error> {
    let server = Server::builder(Config {
        data_dir: "ryntar-example".into(), // (here, not in a folder that is open to other users)
        memory_limit: Some(512 << 20),
        ..Config::default()
    })
    .route("GET", "/shop/search", search)
    .start()?;

    // the program's own work needs no client: it names the role it wants
    let db = server.database(Role::Write);
    let products = "\
{\"index\":{\"_id\":\"1\"}}\n{\"name\":\"Desk lamp\",\"price\":30,\"supplier\":\"internal\"}\n\
{\"index\":{\"_id\":\"2\"}}\n{\"name\":\"Floor lamp\",\"price\":80,\"supplier\":\"internal\"}\n\
{\"index\":{\"_id\":\"3\"}}\n{\"name\":\"Desk\",\"price\":200,\"supplier\":\"internal\"}\n";
    let loaded = db.request("POST", "/products/_bulk?refresh=true", products);
    assert!(loaded.is_success(), "{}", String::from_utf8_lossy(loaded.body()));

    println!("http://{}/shop/search?q=lamp   (Enter ends the program)", server.addr());
    let _ = std::io::stdin().read_line(&mut String::new());
    server.shutdown()
}
