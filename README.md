<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="misc/logo/banner-dark-theme.svg">
    <img src="misc/logo/banner-light-theme.svg" alt="dbdcx" width="180">
  </picture>
</p>
<p align="center"><strong>Trino</strong></p>

---

A [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension for Trino Gateway.
The table function `trino(sql, gateway_url, …)` runs a query through the gateway and supports query federation.
[Arguments and examples](docs/trino.md).

```sh
bazel build //:trino   # bazel-bin/trino.wasm
bazel test //...
```

`dbdcx.yaml` declares the extension. A tag `v<version>` publishes a signed release through the SDK workflow.
