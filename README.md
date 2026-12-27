# RocketMQ Comment Branch

> 500+ days, 5000+ lines of comments. Make RocketMQ Better.
>
> For the next generation, see [Clean-RocketMQ](https://github.com/wolforest/clean-rocketmq) · [wolfmq.com](https://wolfmq.com)

This repository is a study-oriented fork of [Apache RocketMQ](https://github.com/apache/rocketmq).
Its long-running [`comment`](../../tree/comment) branch annotates the upstream source with detailed
English comments on the classes and methods that matter for understanding how the broker works —
**without changing any code logic**.

The annotations are written for readers who want to learn RocketMQ internals from the code itself:
they explain *why* a method exists, who actually calls it, what the parameters and return values
mean in real deployment modes (master/slave HA, DLedger, controller, RocksDB store, Pop/LiteTopic…),
and where the known pitfalls are. Every statement is verified against the current source before it
is committed — call sites, config defaults and edge-case behavior included.

---

## Current status

Measured on the `comment` branch against `develop` (a mirror of `apache/rocketmq develop`), December 2026:

| | |
|---|---|
| Annotation so far | 500+ days, 5,000+ lines of comments |
| Annotation commits | 330+ |
| Java files annotated | 81 |
| Modules covered | `broker` (34 files), `store` (19), `proxy` (14), `common` (8), `remoting` (6) |

Main areas covered so far (non-exhaustive):

- **Storage**: `DefaultMessageStore` (message put/read, HA replication read/write entry points),
  `CommitLog`, `MappedFile` / `MappedFileQueue`, `StoreCheckpoint`, `ConsumeQueue` and the
  RocksDB consume-queue store, `TimerMessageStore`, `TransactionalMessageServiceImpl`
- **Broker**: Pop consumption path (`PopMessageProcessor`, `AckMessageProcessor`,
  `ChangeInvisibleTimeProcessor`, `DefaultReceiptHandleManager`, `QueueLevelConsumerManager`,
  `PopConsumerCache`), LiteTopic / Lite subscription model, `LiteEventDispatcher`,
  topic-queue mapping, transactional message check, `SendMessageProcessor` family
- **Proxy / remoting**: request pipeline and protocol handling entry points
- **Client-side support classes** in `common` and `remoting`

---

## Annotation conventions

- **Comments only.** The diff against upstream consists of Javadoc, inline `//` comments,
  a handful of imports added so `@link` references resolve, and incidental line re-wraps.
  No statement, no behavior ever changes.
- **English**, matching the style of the file being annotated (method-level Javadoc for
  purpose/callers/parameters, short `//` step comments for non-obvious inline logic).
- **Verified, not guessed.** Call sites are checked before being described; misleading or
  stale comments (including upstream ones, e.g. renamed-method log messages) are pointed out
  rather than silently repeated.
- **Fresh.** When code changes are synced from upstream, stale inline comments on unchanged
  code are pruned in follow-up commits.

---

## Branch layout

| Branch | Purpose |
|---|---|
| `comment` | The annotated branch — active, tracks upstream and keeps receiving annotations |
| `develop` | Mirror of `apache/rocketmq` `develop` — the baseline to diff against |
| `comment-YYMMDD` | Dated snapshots of the annotated branch (`comment-251014`, `comment-251116`) |
| `book` | Companion experiments simplifying store classes (`DefaultMessageStore`, `MappedFileQueue`) |

## Keeping in sync with upstream

`develop` is periodically fast-forwarded from `apache/rocketmq develop` and merged into `comment`.
Conflicts are resolved **upstream-first**: the annotated branch never overrides upstream code,
and annotation adjustments land in separate commits. This keeps the diff against upstream
reviewable at any time.

## Reading the annotations

- Whole-branch diff: [compare `develop`…`comment`](../../compare/develop...comment)
- Per file, locally:

  ```shell
  git checkout comment
  git diff develop comment -- store/src/main/java/org/apache/rocketmq/store/DefaultMessageStore.java
  ```

- The original upstream README is preserved in [README-original.md](README-original.md).

## Related

- [Apache RocketMQ](https://github.com/apache/rocketmq) — the upstream project
- [Clean-RocketMQ](https://github.com/wolforest/clean-rocketmq) · [wolfmq.com](https://wolfmq.com)
  — the next-generation rework of this study effort: a minimal, readable message queue built
  from what was learned here

## License

Same as upstream: [Apache License 2.0](LICENSE).
