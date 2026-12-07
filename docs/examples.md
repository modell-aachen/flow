# Examples

The repository ships worked examples under [`dev/flow/examples/`](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples). They are not part of the Hex package, so they are linked here rather than rendered. Each example defines its events, the projections that decide a command, and tests written with `Ariadne.Flow.Test.Gwt`.

| Example | What it shows |
| --- | --- |
| [Course](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/course) | Define a course, change its capacity, subscribe a student. One event carries both a course tag and a student tag, so one subscription decision can count per course and per student at once. Also shows `only_last_event` for the current capacity. |
| [Unique username](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/unique_username) | Enforce a unique username across registration, renaming and closing accounts. A released name stays blocked for a retention period, which the projection reads from the event's `created_at` metadata. |
| [Dynamic product price](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/dynamic_product_price) | Accept an order only if every displayed price is the current one or changed within a grace period. Composites are nested and built from a map with one entry per ordered product. |
| [Page responsible](https://github.com/modell-aachen/flow/tree/main/dev/flow/examples/page_responsible) | Change who is responsible for a page. Permission is a composite of the page's responsible and the module's admin roles, and each projection is exposed as a reusable read model. |
