# Local Sonus compatibility fix

`qoder-intl-0.1.2-local.1.patch` preserves the deployed local source changes on top of Agent2Providers commit `15b55a3de01a89a7ad0707e5f53e68707b3a9308`. The plugin recognizes Sonus's timing-only finish frame as successful completion. The patch also preserves the local package version, build option, and parser tests. [Provider source baseline](https://github.com/ProvidersPlugin/Agent2Providers/commit/15b55a3de01a89a7ad0707e5f53e68707b3a9308)

In a clean checkout of that baseline, apply the patch before building the provider. The existing gateway restores the installed package through its data directory and asset backup. [Docker migration runbook](../docs/postgresql-docker.zh-CN.md)

```sh
git apply --check /path/to/agent2api-postgresql/patches/qoder-intl-0.1.2-local.1.patch
git apply /path/to/agent2api-postgresql/patches/qoder-intl-0.1.2-local.1.patch
```
