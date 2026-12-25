# Member 3 – Data Integration and Transformation

## Responsibility

Member 3 reads only the Member 2 clean datasets. It preserves the order-line
grain, enriches order lines with customer and product attributes, aggregates
payment and delivery events by `order_id`, and creates exception datasets.

## Join strategy

- Orders-to-customers: left join on `customer_id`.
- Orders-to-products: left join on `product_id`.
- Payments: aggregate by `order_id` before joining.
- Deliveries: aggregate by `order_id` before joining.

The left joins preserve unmatched order lines. Unmatched customer and product
records are written separately.

## Payment and delivery grain

`payment_id` and `delivery_id` are the event business keys. Multiple events
for one order are legitimate. The integration creates one summary row per
`order_id` before joining it to order lines.

## T03 row multiplication

The integration summary demonstrates:

- An unaggregated payment join can multiply order lines.
- An unaggregated delivery join can multiply order lines.
- Aggregated payment and delivery summaries preserve the order-line count.
- Net sales totals remain unchanged after the corrected join.

## Reconciliation

The reconciliation report compares source orders, accepted orders, rejected
orders, integrated order lines, exception counts, and net sales totals.

## Outputs

- Integrated orders: `data/integrated/integrated_orders/`
- Exceptions: `data/exceptions/`
- Integration summary: `reports/integration_summary.csv`
- Reconciliation report: `reports/reconciliation_report.csv`
