# Examples

The repository ships worked examples under [`dev/flow/examples/`](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples). They are not part of the Hex package, so they are described here and link to their sources. Each one defines its events, the projections that decide a command, and tests written with the [GWT DSL](testing.md).

- [Course](#course)
- [Unique username](#unique-username)
- [Dynamic product price](#dynamic-product-price)
- [Page responsible](#page-responsible)

## Course

Define a course, change its capacity and subscribe a student to it. A subscription is rejected when the course is full, the student is already subscribed, or the student has reached five subscriptions. The subscription event carries both a course tag and a student tag, so one decision counts per course and per student at once. The current capacity is read with `only_last_event`.

[Source](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/course)

## Unique username

Keep usernames unique across registering, renaming and closing accounts. A name that is given up stays blocked for a retention period of three days, which the projection reads from the event's `created_at` metadata.

[Source](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/unique_username)

## Dynamic product price

Accept an order only if every displayed price is the current one, or one that was set within the last ten minutes. Composites are nested: the order builds a map with one entry per ordered product, and each entry is a composite over that product's prices.

[Source](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/dynamic_product_price)

## Page responsible

Change who is responsible for a page. Only the current responsible or an admin of the page's module may do so. That permission is a composite over the page's responsible and the module's access roles, and each projection is a reusable read model.

[Source](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/page_responsible)
