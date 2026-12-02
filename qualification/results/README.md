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

After the runtime began serializing writes on one local authority connection and evicting a bounded batch of cached objects, the [one-minute rerun](local-ingress-writer-60s.json) accepted 11,964 openings and all 11,964 closes. It recorded 8 pending-object conflicts and 28 skipped arrivals across 12,000 offered openings. Measured admission was 199.4 successful openings/s. The per-tenant committed-reply p99 upper bounds were 77 ms and 64 ms. All 32 sampled receipts matched after restart. These measurements include other local activity and are not an isolated attribution of the difference to either change.

To reproduce the rerun after building the release server:

```sh
REGIONAL_LIMITS='{"global_slots":64,"tenant_slots":48,"tenant_rps":1000,"tenant_burst":1000}' \
  python3 qualification/run.py --server-bin target/release/regional-server \
  --duration 60 --rate 190 --peer-rate 10 --concurrency 48 \
  --hot-keys 100 --cold-keys 900 --hot-percent 10 --samples 16
```

Offering 220 openings/s for [two minutes](local-ingress-220-offered.json) used the same concurrency and key distribution with `--duration 120 --rate 210 --peer-rate 10`. The runtime accepted 24,834 openings (206.7/s) and all 24,834 closes. The client skipped 1,484 arrivals, and 82 openings received 422 because an approval was pending. Both tenants continued to receive successful replies, and all 32 sampled receipts matched after restart. At this load the per-tenant p99 upper bounds rose to 321.4 ms and 292.2 ms, above the proposed 250 ms target.

In the [five-minute run](local-ingress-205-offered-300s.json) at 205 offered openings/s, the runtime accepted 53,600 openings and 53,600 closing commands in 300.157 s. That is 178.6 successful openings/s. Both tenants' p99 upper bounds reached 569.4 ms. The client skipped 7,561 arrivals, 339 openings encountered a pending approval, and all 32 sampled receipts matched after restart. The one-minute result does not establish sustained capacity as per-key history grows. The trials also shared a machine with other qualification work. The 200-admitted/s and 250-ms p99 targets remain unqualified together on this host.

The [five-minute warm-read rerun](local-ingress-warm-205-offered-300s.json) used the same 205 offered openings/s. It accepted 57,565 openings (191.6/s) and all 57,565 closes. There were 269 pending-approval conflicts and 3,666 client-skipped arrivals. Committed-reply p99 upper bounds were 353.6 ms and 388.9 ms. All 32 sampled receipts matched after restart. The joint throughput and latency target remains open.
