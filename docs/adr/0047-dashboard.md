# ADR-0047: A dashboard inside the server

**Status.** Accepted, 2026-12-27.

**Context.** To see how a server is doing one had to read `_cat` tables, or set up Prometheus and Grafana, or Kibana.
Whoever runs one small server has none of them.

**Decision.** `GET /_dashboard` is a page of the server itself.

* *Files.* The page is three files, `src/dashboard/{index.html,app.css,app.js}`, compiled into the program. There is no
  build step and no library, and the page loads nothing from elsewhere: it works without the internet, and always is of the
  version of its server. Styles and scripts are files of their own, so that the content security policy can forbid every
  other one.
* *History.* Each node writes down every 5 seconds how it is doing and keeps the last hour in its memory (720 samples,
  about 40 KB, taken once at the start). So the charts are there when the page is opened, which is mostly after something
  has happened. It is lost with a restart. Whoever needs more has `/_prometheus/metrics`.
* *Two questions.* `GET /_dashboard/nodes?since=T` asks every node for its state and its samples after `T`;
  `GET /_dashboard/indices` tells the indices and shards. The page asks both every 5 seconds, and nothing while its tab
  is hidden. They are apart because the second is dearer and waits for the nodes that have the primaries: when one hangs,
  the first still shows which. What the indices are is found out once in 2 seconds, however many pages ask. A long list is
  cut; `find=NAME` looks for a part of a name among all of them, and the sums are always of all.
* *Time.* A sample is kept with a moment of the steady clock and told with the time of the clock as it is now: a clock that
  is set does not tear the charts.
* *A node that does not answer* in 3 seconds is shown with the reason, as is one of an older version.
* *A node that has not joined its cluster* still answers the page and the first question, with that and nothing else: it is
  the moment when one looks. The reason we met ourselves, a cluster secret with a line break in it, is refused at the start.
* *The load of a shard* is two counters that only grow: the searches of the shard (each node counts those it sent there)
  and the writes to its primary. The page makes rates of two answers. A node tells those of the shards that were searched
  most, and says when there are more.
* *Access.* The role `monitor`, for the page too: the browser then asks for the name and the password, and there is no
  form and no session of our own. A browser keeps the name it was given, so a user without the role gets a page that says so,
  with a link to `/_dashboard/sign-in`, which makes the browser ask again. The page shows names of indices and nodes, numbers and running tasks, never documents or
  queries, and it changes nothing.

**Not chosen.** *A separate program or container*: one more thing to install, for the users who want least. *Pushed updates
(server-sent events)*: they hold one of the connections per page to save a request of a few hundred bytes. *A redirect from
`/`*: clients read the version there.

**Consequences.** The program grows by the three files. In a cluster of mixed versions the page of a new node shows the
older ones without numbers.
