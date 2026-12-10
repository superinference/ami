# Core test fixture catalog

A small, **frozen** set of model rows that core's tests run against. It is not a mirror of any
published catalog and nothing refreshes it: a change here is a deliberate edit made together
with the test that needs it.

- Rows are real catalog rows, one per line, trimmed to one example per provider/capability
  shape plus the ids tests name.
- Retirement dates that were still in the future when a row was added are set to 2999-01-01, so
  the row still counts as "has a retirement date" but a test cannot start failing because a
  date passed.
- Core tests check how the code reads rows. Facts about the *published* catalog (which models
  exist, their prices, defaults) are tested where that catalog is maintained, not here.

Add a row only when a new test needs a shape that is not covered. A test that can state its
own rows (`replaceInstalledModelFacts` / `catalogFactFromRow`) should do that instead.
