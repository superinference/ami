# Core test catalog mirror

Committed LiteLLM-shaped JSON so **public** `superinference/ami` CI and standalone checkouts run the full core test suite without any parent-repo layout.

Regenerate from the **ui** monorepo (not from ami):

```bash
node scripts/sync-core-test-catalog.mjs
```

Commit the updated files here in the ami submodule after `common/data` changes.