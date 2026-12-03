# Core test catalog mirror

LiteLLM-shaped JSON committed so **public** `superinference/ami` CI can preload the same catalog as the ui monorepo (`common/data`). Not a second source of truth — refresh from ui:

```bash
# from repo root (ui monorepo)
node scripts/update-model-catalog.mjs   # if catalog changed
node core/core/scripts/sync-test-catalog-data.mjs
```

Then commit the updated files under this directory in the ami submodule.