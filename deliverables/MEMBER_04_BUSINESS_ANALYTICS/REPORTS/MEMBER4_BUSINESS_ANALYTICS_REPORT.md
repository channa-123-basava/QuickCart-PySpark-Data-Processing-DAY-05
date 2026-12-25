# Member 4 – Business Analytics Report

## Executive Financial Summary (99,154 Accepted Order Lines | 59,820 Unique Orders)
| Metric | Value |
|---|---|
| Total Gross Amount | ₹5,218,118,764.74 |
| Total Discount Amount | ₹574,539,645.67 |
| Total Net Sales | ₹4,643,579,119.07 |
| Net Sales Formula Mismatches | 0 |
| Integration Net Sales Delta | ₹0.00 |

## Channel Performance
| Channel | Net Sales (₹) | Unique Orders | Order Lines |
|---|---|---|---|
| WEB | 2,122,483,648.48 | 27,406 | 45,428 |
| MOBILE | 1,807,864,110.83 | 23,367 | 38,726 |
| MARKETPLACE | 713,231,359.76 | 9,047 | 15,000 |

## Category Performance
| Category | Net Sales (₹) | Orders | Units Sold |
|---|---|---|---|
| Grocery | 614,308,383.54 | 12,440 | 39,433 |
| Sports | 591,029,549.51 | 12,095 | 38,040 |
| Books | 590,499,065.06 | 12,005 | 37,805 |
| Fashion | 574,676,156.37 | 11,677 | 36,812 |
| Beauty | 572,539,062.52 | 11,517 | 36,497 |
| Electronics | 571,260,970.39 | 11,598 | 36,380 |
| Home | 566,091,776.24 | 11,429 | 36,374 |
| Toys | 561,010,084.28 | 11,414 | 35,813 |
| *(Unmatched product_id)* | 2,164,071.16 | 49 | 136 |

## Repeat Customer Summary
| Segment | Customers | Total Revenue (₹) | Avg Orders | Avg Lifetime Spend (₹) |
|---|---|---|---|---|
| Repeat (`order_count > 1`) | 13,629 | 4,559,238,432.62 | 4.31 | 334,524.80 |
| One-Time (`order_count == 1`) | 1,085 | 84,340,686.45 | 1.00 | 77,733.35 |

## Payment Status & Exception Analysis (Order-Level)
| Payment Status | Order Count | Associated Net Sales (₹) |
|---|---|---|
| PAID | 46,408 | 3,596,412,683.98 |
| PENDING | 4,578 | 357,442,873.47 |
| FAILED | 4,126 | 321,866,070.52 |
| MISSING | 3,517 | 272,641,860.64 |
| REFUNDED | 1,807 | 145,317,299.77 |

*Single-payment orders: 54,362 | Split/multi-payment orders (accepted): 1,941 | Missing payment orders: 3,517 (₹272,641,860.64 net sales).*

## Delivery Duration Metrics
- Orders with valid delivery duration (`>= 0` days): **57,175**
- Average delivery days: **5.0** | Median: **5** | Min: **1** | Max: **10**
- Inverted date anomalies (`delivery_date < dispatch_date`): **19** (excluded from valid average)
- Missing/null delivery duration: **2,626**
