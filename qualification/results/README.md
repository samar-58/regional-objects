# Local ingress measurements

The [ten-second sample](local-ingress-10s.json) used the actual debug server, local SQLite authority and loopback HTTP on Apple silicon. Other Rust builds were running on this host. Each successful request opened an approval with a 1 KiB payload and issued a separate approval command. The latency histogram covers the first request's committed reply. This workload measures neither pure SQL latency nor S3 service time.

The load generator offered 950 requests from tenant A and 50 from tenant B. Of those, 954 returned success, 5 reached a pending approval and returned HTTP 422, and 41 were skipped by the bounded client. All 954 follow-up approvals returned HTTP 200. After killing and relaunching the server, all 16 sampled receipts matched. The sample demonstrates a recovery path under load; use the full harness output, including skipped arrivals, when sizing a deployment.

```sh
REGIONAL_LIMITS='{"global_slots":64,"tenant_slots":32,"tenant_rps":1000,"tenant_burst":1000}' \
  python3 qualification/run.py --server-bin target/debug/regional-server \
  --duration 10 --rate 95 --peer-rate 5 --concurrency 16 \
  --hot-keys 100 --cold-keys 900 --hot-percent 10
```

## One minute at 200 offered requests per second

The [release run](local-ingress-release-60s.json) used loopback HTTP, a local SQLite authority, 1 KiB opening payloads, 100 hot keys, 900 cold keys, and at most 48 outstanding requests. Tenant A offered 190 opening requests per second and tenant B offered 10. Each accepted opening prompted a separate closing command.

| Tenant | Accepted opens | Pending-object conflicts (422) | Client-skipped arrivals | Successful closes | Open p99 upper bound |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 10,520 | 78 | 802 | 10,520 | 471 ms |
| B | 448 | 0 | 152 | 448 | 428 ms |

Together the tenants achieved 182.3 accepted openings/s over 60.153 s. All 32 sampled receipts matched after a forced restart. Both tenants continued to make progress. This run missed the proposed targets of 200 admitted openings/s and a 250 ms committed-reply p99. Closing commands add a second durable write per accepted opening. The load generator records end-to-end reply latency and does not time admission separately.
