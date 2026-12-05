---
section: Added
---

- **SNS topics and Kinesis streams have their own pages** (QV-925). A topic's page at `/topic?name=` shows what
  was published and delivered per minute, each subscription that reported a delivery (a subscribed queue links
  to its own page; a function shows its deliveries, failed attempts and probably dropped deliveries), its publishers, and
  why deliveries didn't finish. A stream's page at `/stream?name=` shows puts and processed records, failed puts
  by error code, each shard's state with any record blocking it, its putters and functions. Both say what
  Trailbeam can't see there, and neither uses a queue's words such as visibility timeout or maxReceiveCount.
  An old `/queue?name=` link to a topic or stream opens its page instead, when exactly one place of another kind
  has that name; with several, the page lists them. Links from the Overview and the sidebar name the topic's
  account and region, so a topic whose subscribers are all queues, or one whose name two accounts share, opens. On the Overview, a selected topic draws
  each subscription as a node, with the failing ones marked, and a queue fed by a topic draws that topic on its
  left; at phone width a topic's or stream's map is one column. A message's breadcrumb names the topic or stream
  it came through and links to its page.
