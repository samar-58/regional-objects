# Local ingress measurements

The [ten-second sample](local-ingress-10s.json) used the actual debug server, local SQLite authority and loopback HTTP on Apple silicon. Other Rust builds were running on this host. Each successful request opened an approval with a 1 KiB payload and issued a separate approval command. The latency histogram covers the first request's committed reply. This workload measures neither pure SQL latency nor S3 service time.

The load generator offered 950 requests from tenant A and 50 from tenant B. Of those, 954 returned success, 5 reached a pending approval and returned HTTP 422, and 41 were skipped by the bounded client. All 954 follow-up approvals returned HTTP 200. After killing and relaunching the server, all 16 sampled receipts matched. The sample demonstrates a recovery path under load; use the full harness output, including skipped arrivals, when sizing a deployment.

```sh
REGIONAL_LIMITS='{"global_slots":64,"tenant_slots":32,"tenant_rps":1000,"tenant_burst":1000}' \
  python3 qualification/run.py --server-bin target/debug/regional-server \
  --duration 10 --rate 95 --peer-rate 5 --concurrency 16 \
  --hot-keys 100 --cold-keys 900 --hot-percent 10
```
