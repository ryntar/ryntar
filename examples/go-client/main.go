// Example: a Go application using the official go-elasticsearch client works with coredb-server without code changes.
// Switching between Elasticsearch and coredb-server only requires changing the address: ES_URL=http://localhost:9201 go run .
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esapi"
	"github.com/elastic/go-elasticsearch/v9/esutil"
)

func must(res *esapi.Response, err error) map[string]any {
	if err != nil {
		log.Fatal(err)
	}
	defer res.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		log.Fatal(err)
	}
	if res.IsError() {
		log.Fatalf("%s: %v", res.Status(), out["error"])
	}
	return out
}

func main() {
	addr := os.Getenv("ES_URL")
	if addr == "" {
		addr = "http://localhost:9200"
	}
	es, err := elasticsearch.NewClient(elasticsearch.Config{Addresses: []string{addr}})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	info := must(es.Info())
	fmt.Println("connected:", info["version"].(map[string]any)["number"])

	const idx = "example_orders"
	es.Indices.Delete([]string{idx}, es.Indices.Delete.WithIgnoreUnavailable(true))
	must(es.Indices.Create(idx, es.Indices.Create.WithBody(strings.NewReader(`{
	  "settings": {"number_of_shards": 2, "number_of_replicas": 0},
	  "mappings": {"properties": {
	    "customer": {"type": "keyword"},
	    "title":    {"type": "text"},
	    "amount":   {"type": "double"},
	    "created":  {"type": "date"}
	  }}}`))))

	// loading via BulkIndexer from the official client
	bi, _ := esutil.NewBulkIndexer(esutil.BulkIndexerConfig{Client: es, Index: idx})
	customers := []string{"acme", "globex", "initech"}
	for i := 0; i < 300; i++ {
		doc := map[string]any{
			"customer": customers[i%3],
			"title":    fmt.Sprintf("order %d for %s blue widgets", i, customers[i%3]),
			"amount":   float64(i%50) + 0.25,
			"created":  time.Date(2025, time.Month(1+i%12), 1+i%28, 0, 0, 0, 0, time.UTC).Format(time.RFC3339),
		}
		b, _ := json.Marshal(doc)
		bi.Add(ctx, esutil.BulkIndexerItem{Action: "index", DocumentID: fmt.Sprint(i), Body: bytes.NewReader(b)})
	}
	if err := bi.Close(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("bulk: indexed=%d failed=%d\n", bi.Stats().NumIndexed, bi.Stats().NumFailed)
	must(es.Indices.Refresh(es.Indices.Refresh.WithIndex(idx)))
	must(es.Indices.UpdateAliases(strings.NewReader(`{"actions":[{"add":{"index":"`+idx+`","alias":"orders"}}]}`)))

	cnt := must(es.Count(es.Count.WithIndex("orders")))
	fmt.Println("count via alias:", cnt["count"])

	res := must(es.Search(es.Search.WithIndex("orders"), es.Search.WithBody(strings.NewReader(`{
	  "size": 3,
	  "query": {"bool": {"must": [{"match": {"title": "blue widgets"}}], "filter": [{"range": {"amount": {"gte": 10}}}]}},
	  "sort": ["_score", {"amount": "desc"}],
	  "aggs": {"by_customer": {"terms": {"field": "customer"}, "aggs": {"total": {"sum": {"field": "amount"}}}},
	           "monthly": {"date_histogram": {"field": "created", "calendar_interval": "month"}}}
	}`))))
	hits := res["hits"].(map[string]any)
	fmt.Println("total:", hits["total"])
	for _, b := range res["aggregations"].(map[string]any)["by_customer"].(map[string]any)["buckets"].([]any) {
		m := b.(map[string]any)
		fmt.Printf("  %s: %v docs, sum=%v\n", m["key"], m["doc_count"], m["total"].(map[string]any)["value"])
	}

	// point in time + search_after
	pit := must(es.OpenPointInTime([]string{idx}, time.Minute))
	page := must(es.Search(es.Search.WithBody(strings.NewReader(fmt.Sprintf(
		`{"size": 2, "pit": {"id": %q}, "sort": [{"amount": "asc"}, {"_shard_doc": "asc"}]}`, pit["id"])))))
	fmt.Println("pit page:", len(page["hits"].(map[string]any)["hits"].([]any)), "hits")
	must(es.ClosePointInTime(strings.NewReader(fmt.Sprintf(`{"id": %q}`, pit["id"]))))

	// scroll
	sc := must(es.Search(es.Search.WithIndex(idx), es.Search.WithScroll(time.Minute), es.Search.WithSize(100)))
	n := len(sc["hits"].(map[string]any)["hits"].([]any))
	for {
		next := must(es.Scroll(es.Scroll.WithScrollID(sc["_scroll_id"].(string)), es.Scroll.WithScroll(time.Minute)))
		k := len(next["hits"].(map[string]any)["hits"].([]any))
		if k == 0 {
			break
		}
		n += k
	}
	fmt.Println("scrolled:", n)

	// msearch
	ms := must(es.Msearch(strings.NewReader(`{"index":"orders"}
{"size":0,"query":{"term":{"customer":"acme"}}}
{"index":"orders"}
{"size":0,"query":{"match":{"title":"globex"}}}
`)))
	for _, r := range ms["responses"].([]any) {
		fmt.Println("msearch total:", r.(map[string]any)["hits"].(map[string]any)["total"])
	}

	// errors arrive in ES format
	r, _ := es.Search(es.Search.WithIndex("no_such_index"))
	fmt.Println("missing index ->", r.StatusCode)
	r.Body.Close()
	must(es.Indices.Delete([]string{idx}))
}
