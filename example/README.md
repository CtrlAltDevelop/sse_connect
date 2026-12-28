# sse_connect example

```bash
dart run example/sse_connect_example.dart
```

Starts a local server that drops every connection after two events, and follows
it across a reconnect. It needs no network.

## The browser version

`web/` is the landing page at
[ctrlaltdev.me/sse_connect](https://ctrlaltdev.me/sse_connect/): the real client
against a server simulated in the page. `.github/workflows/pages.yml` publishes
it on every push to `main`.

Run it locally with:

```bash
mkdir -p site && cp example/web/index.html site/ && dart compile js example/web/main.dart -o site/main.dart.js -O2 && dart pub global run dhttpd --path site
```
