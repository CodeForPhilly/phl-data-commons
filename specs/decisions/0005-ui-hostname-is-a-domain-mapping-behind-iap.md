---
status: accepted
date: 2026-12-17
supersedes: []
superseded_by:
governs: []
---

# 0005: The UI hostname is a Cloud Run domain mapping behind Identity-Aware Proxy

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from the
README (the Deployment and "Where the files are" sections; the UI text was written 2026-12-17)
and PR 2. It holds only the reasoning those sources state; where they state none, it says
"reason not recorded".

## Question

How does the Dagster UI get its own hostname, with only permitted people let in?

## Constraints

- Identity-Aware Proxy on the Cloud Run service lets in the accounts of one Google Workspace
  domain and anyone listed in `iap_members` or `ui_members`. Everyone else gets Google's "You
  don't have access" page, and the request never reaches Dagster.
- The project runs no load balancer. The bucket's own hostname, `data.phl.io`, is served over
  plain HTTP only, because serving it over HTTPS would need a load balancer, "which this project
  does not run" (README, PR 2).

## Options

### A: A Cloud Run domain mapping

- **Buys:** no load balancer and no standing cost.
- **Costs:** Google marks domain mappings as preview.

### B: A load balancer in front of the service

- **Buys:** a generally available product rather than a preview one. Per the README, a load
  balancer is also what serving the bucket's hostname over HTTPS would need.
- **Costs:** a load balancer to run, with a standing cost.

## Choice

A, because it needs no load balancer and has no standing cost.

- B lost on the load balancer and its standing cost.

Consequences accepted: the hostname depends on a preview feature, and the bucket's hostname stays
plain HTTP (readers who need HTTPS use `https://storage.googleapis.com/data.phl.io/`).

## Revisit if

- Google withdraws or changes domain mappings.
- The project takes on a load balancer for another reason, such as serving `data.phl.io` over
  HTTPS.
