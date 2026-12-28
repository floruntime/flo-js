# Changelog

All notable changes to the Flo JavaScript SDK will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0-dev.16] - 2026-12-27

Works with flo v0.1.0-dev.25.

- Clients from before this release don't work with flo v0.1.0-dev.25, nor this
  one with an older server: upgrade the server and the SDK together.
- New reasons: `Reason.HistoryQuota` (40), `StartRate` (41), `MemoryShare`
  (42), `ConnectionsPerAddress` (43), `Unsaved` (44), `EarlierWrite` (45),
  `StartsBusy` (46), `NoKey` (47), `BadKey` (48), `KeyNotVisible` (49),
  `KeysBehind` (50) and `RoleTooLow` (51).
- `apiKey` sets the key the client presents when it connects; without it the
  client uses `FLO_API_KEY`. `connect()` waits until the server has judged the
  key: a refused key throws `UnauthorizedError` at once, and one the server
  doesn't know yet is asked about for up to 5 seconds. A key goes only to a loopback address unless
  `trustedNetwork: true` or `FLO_PLAINTEXT_CLIENTS=trusted-network` says the
  network is trusted. New errors: `InvalidApiKeyError`, `KeyOffLoopbackError`,
  and `ForbiddenError` for a role that is too low (`StatusCode.Forbidden`, 16).
- A worker stops, and `start()` rejects with the error, when its polls are
  refused for the key, its role or its namespace. Before, it kept asking.
- The client sends a request refused by the start rate (41), a busy shard (46)
  or a server still reading its keys (50) again for up to 5 seconds, or
  `timeoutMs` if shorter, then throws the refusal. Every other `limit` comes
  straight back.
- A connection the server won't take (`Reason.ConnectionsPerAddress`) throws
  the server's error from the next call. It was lost if no call was waiting.

The server's op table hash is now `0xc84007e59c007f95`, the hash of flo v0.1.0-dev.25; this SDK and older servers refuse each other.

### Changed (breaking)

- `workflow.history(runId, { limit?, cursor?, newestFirst? })` returns one page (`RunHistoryPage`: `events`, `hasMore`, `cursor`, null on the last page) instead of an array of `WorkflowHistoryEvent`, and is sent as the server's table op `workflow.history` (0x345); the old `[limit]` value is refused. An event (`RunHistoryEvent`) is `{ type, detail, extra, timestampMs }`: `detail` is bytes (was a string) and `timestampMs` a bigint (was `timestamp`, a number). `WorkflowHistoryOptions` and `WorkflowHistoryEvent` are gone. Each option omitted is the server's default: 100 events oldest first from the start. `limit` is 1 to 1000; 0 is refused before it is sent.
- `ActionInfo` follows the server's new answer: `pending`, `running`, `completed`, `failed` and `timedOut` are always there and count every run; `latencyCount` is always there, and `latencySampled` says the latencies are of the newest completed runs only. `ready`, `readyCapped` and `tooManyRuns` are gone.
- `Reason.TooManyActions` (33), `TooManyWorkflowDefinitions` (34) and `TooManyWorkflowRuns` (35) are gone; the server no longer counts actions, definitions or runs against fixed caps. A register past the node's memory is refused `LimitError` with `Reason.MemoryBudget` (32). Nothing renumbers.

### Added

- `action.listRuns(name, { limit?, after? })` (`OpCode.ActionListRuns`, 0x304): a page of an action's runs, newest first (`ActionRunListResult`: `runs`, `cursor`, null on the last page), `limit` 1 to 1024 (`MAX_ACTION_LIST_RUNS_LIMIT`). A page can hold none while more follow.
- `action.runDelete(runId)` (0x311) and `workflow.runDelete(runId)` (0x34b): delete an ended run and its history. A run that hasn't ended is refused with `Reason.RunLive` (39), which `isRunLive` reports; one the server doesn't hold throws `NotFoundError`.
- A `workflow.listRuns` page can hold no runs while `hasMore` is set: read on until it isn't.
- `action.history(runId, opts)` (`OpCode.ActionHistory`, 0x310): a page of an action run's history, the same request and `RunHistoryPage` as a workflow's: its invoke, deliveries, failures and result. `extra` is the outcome its worker named on `action_settled`, and `"truncated"` on a delivery, retried failure or hand-back whose `detail` is only its first 256 bytes; empty otherwise.
- `ActionRunStatus.outputTruncated` and `errorTruncated`: `output` and `errorMessage` are now their first 256 bytes, and these say whether more were cut. The whole result is the run's `action_settled` history event.
- `WorkflowStatusResult.output` and `output_truncated`. An ended run's `input` is empty and its `output` its first 256 bytes; the whole output is the run's `workflow_output` history event. `decodeWorkflowStatusAnswer` refuses an answer with bytes left over.
- A history page may hold `history_lost` or `history_missing` events, marking events skipped by a repair, no longer held, or not landed in time. A history read may wait up to 5 s while the run's latest events reach its history.

### Server behaviour this release follows

- A workflow or action name over 256 bytes is refused `BadRequestError` at `workflow.create`, `workflow.start` and `action.register`; a workflow step calling an action by a longer name fails.

## [0.1.0-dev.15] - 2026-11-24

Works with flo v0.1.0-dev.21.

The server's op table hash is now `0xe188239e79bb6bef`, the hash of flo `0f2bd2e2`; this SDK and older servers refuse each other. Run ids may now be up to 42 bytes (`{prefix}{bits}-{shard}-{term}`); treat them as opaque.

### Added

- `stream.alter(stream, { clearRetentionAge?, clearRetentionCount? })` drops a retention bound, sent as the void options `OptionTag.RetentionAgeClear` (0x2d) and `RetentionCountClear` (0x2e). Setting and clearing the same bound in one alter throws before it is sent; the server refuses it too, and refuses a create carrying a clear. A count bound of u64 max is refused `BadRequestError` ("retention bound too large") on a create and an alter.
- `Reason.SkippedByRepair` (38), under conflict: a repair skipped the log entry or message that carried the request, so it never runs on any node.

### Changed

- A delete now drops a key's earlier versions: after put, delete, put, `history` is the new version and the delete's tombstone. The server removes old tombstones in time.
- A workflow signal is taken by one wait: a wait takes the oldest signal of its type the run holds, and a run keeps at most 64 that no wait has taken (one more is refused) until a wait takes them or the run ends.
- Idempotency keys starting with `_` are reserved for the server and refused on a workflow start.
- A processing job's `name` is at most 4096 bytes and a workflow definition's `version` at most 256; the server refuses longer ones at `processing.submit` and `workflow.create` with `BadRequestError`.
- A stream deleted and made again under the same name keeps its ids rising past the old ones while the server still holds the deleted stream's tombstone; once the tombstone is forgotten, they start again.
- A `groupSteal` naming no records is answered at once, after the group and consumer checks: nothing stolen, a lease of zeros, and nothing logged.

## [0.1.0-dev.14] - 2026-11-18

Works with flo v0.1.0-dev.19.

### Changed (breaking)

- Queue dead letters moved to the server's table ops `queue.dlq_list`, `queue.dlq_requeue` and `queue.dlq_delete` (0x185 to 0x187); the old codes 0x176 to 0x178 and their wire format are gone, with `serializeDlqListValue`, `decodeDlqListAnswer` and `MAX_DLQ_PAGE`. `queue.dlqList(queue, { limit?, cursor? })` pages by an opaque `cursor` (null on the last page) instead of `after`/`hasMore`/`lastSeq`/`total`, 20 by default (1 to 100). A `DeadLetter` now carries `failures`, `deadAtMs` (was `movedAtMs`) and its last `error` (first 256 bytes), with `priority`, `deliveries`, `enqueuedAtMs`, `size` and up to 4 KiB of `payload`.
- `StreamInfoResult` carries `retentionAgeS` and `retentionCount`; an info answer that isn't the server's 76 bytes throws `IncompleteResponseError`.

### Added

- `queue.dlqRequeue(queue, seqs, { all?, limit? })` and `queue.dlqDelete(queue, seqs, { all?, limit?, dryRun? })` (`QueueDLQResult`): by seq, or with `all` the oldest dead letters, a batch of up to `limit` (default 100) a call, `more` saying whether others remain. A requeued message is ready at once with its failures at 0. One named that isn't dead is refused `NotDead`; with `dryRun` a delete counts and deletes nothing.
- Consumer group dead letters: `stream.groupDlqList(stream, group, { limit?, cursor? })`, `groupDlqRequeue(stream, group, ids, ...)` and `groupDlqDelete(stream, group, ids, ...)` (0x160 to 0x162), as the queue's, by record id.
- `stream.groupSteal(stream, records, { group, consumer, minIdleMs, leaseMs? })` (0x15f): takes records another consumer has left idle at least `minIdleMs` as a new delivery to `consumer`, which acks, nacks and touches name as a read's. A record whose holder touched it within that time is refused `NotIdle`.
- `QueueRefusal.NotDead` (6) and `NotIdle` (7), in queue reports, group reports and the new ops' answers.
- `ActionRunStatus.held`: why a run past its lease hasn't ended yet, its end waiting for room on the calling workflow's shard.
- `stream.create(stream, { partitions?, retentionAgeS?, retentionCount? })` and `stream.alter(stream, { retentionAgeS?, retentionCount? })`, with `OptionTag.RetentionAge` and `RetentionCount`. An alter of a stream an append made works. After an alter, a create must name the stream's settings, or it is refused `ConflictError` ("the stream exists with other settings"); so is a create whose name's 64-bit hash is another stream's.
- Workers send a complete, fail, ack or nack refused overloaded and not run again, the same request, from 100 ms doubling to 5 s, until it is taken or answered otherwise; after `stop()` or `drain()` for up to 2 s more. A complete or fail ending a run a workflow step called is refused so while the queue to the workflow's shard is full, and the run is held until it gets through; it used to be dropped once the client's retries ran out.

### Server behaviour this release follows

- A workflow step whose action isn't registered waits and retries, up to the server's `missing_action_wait_ms`, rather than failing at once.

## [0.1.0-dev.13] - 2026-11-16

### Added

- `client.ts`, time series. `ts.write(measurement, value, { field?, tags?, timeNs? })` writes a point; `timeNs` is a bigint of Unix nanoseconds, and with none (or 0) the point takes the server's time. The answer (`TSWriteResult`) carries the time it was written at, in ns. The server refuses a negative time, bad request: "ts write: a point's time must not be before 1970".
- `ts.read(measurement, { field?, tags?, fromNs?, toNs?, limit?, order?, cursor? })` reads one page (`TSReadPage`): points (`TSPoint`, `{ timeNs, value }`) of every series whose tags include each `key=value` of `tags`, merged in time order (then write order), or newest first with `TSOrder.NewestFirst`, then the cursor for the next page, null on the last. `limit` is 1 to 4096 (`MAX_TS_READ`), 4096 by default; `fromNs` and `toNs` are inclusive. A page goes on strictly after the cursor it is given, or before it newest first, so paging neither repeats nor skips a point that was there for the whole read; page until the cursor is null, since a short page needn't be the last. A cursor is opaque; one that isn't one a page answered is refused bad request. `ts.readAll(measurement, opts)` is an async generator over every page; a refusal of any page, a not-found included, is thrown from the iteration.
- `ts.floql(query)`: a FloQL query's series (`TSFloQLSeries`), their points' times in Unix ns (`TSPoint.timeNs`). In the query text a bare number in a range is epoch ms, and a duration is relative to now. An answer of more than 4096 raw points is refused bad request with the server's text: aggregate them, narrow the query, or page through them with `ts.read`.
- `ts.query(measurement, { field?, tags?, fromNs?, toNs?, windowNs?, aggregation? })`: points aggregated (`TSAggregation`: avg, sum, min, max, count) in windows aligned to the epoch, as `TSQuerySeries` of `TSBucket` (`startNs`, `value`). `fromNs` and `toNs` are Unix ns, unset or 0 for no bound; `windowNs` is ns, a minute when unset. The server refuses a 0 window, a negative time or window, and a window the matching points span more than 1024 of ("widen the window (it is in nanoseconds) or narrow the range"). An aggregation this SDK doesn't name is refused before a round trip.
- `ts.info(measurement)` (`TSInfo`): a measurement's series, fields, points, and `oldestNs` and `newestNs`, in Unix ns, null without points. A measurement with no series throws `NotFoundError`.
- `nsFromDate` and `dateFromNs`: helpers between ns and a `Date`, which holds only whole ms.
- `ProcessingStatusResult.late_edge_ms` and `late_points`: at least `late_points` of the job's TS source fields' points came in more than `late_edge_ms` behind their field's newest, so its sources never read them. `late_edge_ms` is null when there's no count.
- `closeTimeoutMs` on both workers (30 s by default): how long `close()` waits for the run before closing the client under it.

- `Reason.QueueFull` (36) and `Reason.GroupHeldFull` (37), both under status overloaded, with `isQueueFull` and `isGroupHeldFull`. QueueFull: the queue, or the shard's queues and groups together, are at their caps; it drains as messages are acked, so the client retries it like any refusal not run. GroupHeldFull: a group read took nothing new because the group is at its caps, counting leased, ready and dead records, or the shard's queues and groups together are at theirs; leased records clear as they are acked or nacked, dead ones only when the stream is trimmed past them or the group is deleted, and the shard's cap as its other groups and queues drain. The client doesn't retry it, and a `StreamWorker` backs off from 1 s to 30 s, warning once per reason, as for a limit.
- `groupNack(..., { abandon: true })` (`OptionTag.Abandon`, 0x34): hands records back unstarted, ready at once, the delivery counted but no failure. It takes no `delayMs`, `dead` or `error` (refused client-side, and by the server). An abandoned record is never dead-lettered: abandon only records never started, and nack the ones that failed.
- A refusal whose reason this SDK doesn't know decodes as a `ServerError` keeping the number in `reason` (`reasonName` gives `unknown_reason_<n>`) and the server's message; an unknown `ran` reads as `Ran.Unknown`. It used to be an `IncompleteResponseError`.
- `stream.groupCreate(stream, group, { ackTimeoutMs?, maxDeliver? })`: a group with its lease (5 s to 12 h; 30 s by default) and attempts (1 to 255; 5 by default). The same settings again answer false; others throw `ConflictError` naming the group's own. A group read still creates the group it names at the defaults.
- `stream.groupTouch(stream, delivery, { group })`: keeps a group read's lease; with half of it or less left it runs a full lease from now, up to 12 h from the read.
- `StatusCode.Limit` (15) and `LimitError` (`isLimit`): the server holds as much of something as it is built to keep, with `Reason.MemoryBudget` (32), `TooManyActions` (33), `TooManyWorkflowDefinitions` (34) or `TooManyWorkflowRuns` (35) and the server's message. The limits are build constants, not settings: never run, and never retried by the client, since retrying won't clear it until something is deleted. For the workers, start() fails with the limit error; a limit hit while running is logged and backed off: a registration or group create refused at a limit makes `start()` reject with `LimitError` after that one request, while a refused poll is tried again from 1 s doubling to 30 s, warning once per distinct reason until a poll goes through. A re-registration refused at a limit after a mid-run reconnect is retried the same way and logged at error, since the worker serves nothing until it registers.
- At `start()`, both workers wait out a halted shard or a refusal that wasn't run (overloaded or unavailable) at registration and group create, and reject with any other refusal's typed error after that one request; `ActionWorker` used to throw on an overloaded registration once the client's retries ran out. Today the server returns only `TooManyActions`, past 10,000 actions on a shard.
- `OptionTag.Dead` (0x32) and `OptionTag.Abandon` (0x34), a group nack's.

- `queue.complete`, `queue.fail` and `queue.touch` (0x182 to 0x184): reports on dequeued messages, each naming the dequeue's consumer, its term and index, and each message's seq and deliveries (`QueueDelivery`; a `DequeueResult` is one). Messages a report didn't apply to come back in `refused` with a `QueueRefusal`, inside an ok answer; for a complete, `Gone` means done. `fail` takes `delayMs`, `dead` and `error` (cut to 1024 bytes).
- `queue.purge(queue)`: removes every message, answering how many.
- `EnqueueOptions.delayMs` (`OptionTag.DelayMS`, 0x11): the message is ready after that long, at most a day.
- `StorageTier.Disk` (2): a record read back from the log's segments. A tier code this SDK doesn't know reads as `StorageTier.Unknown`, not an error (`storageTier`).

- `action.info(name)` (`ActionInfo`; `OpCode.ActionInfo`, 0x30f): an action's definition, its runs by status and completed runs' latencies; the counts are absent when `tooManyRuns` is set. An action that isn't registered throws `NotFoundError`.
- `ActionRunStatus.outcome`: the outcome a completed run's worker named; absent for success.
- `queue.peek(queue, limit?)` on the server's new op (0x180): the next ready messages in dequeue order, without taking them, as `{ messages, more }`; each message has its seq, priority, deliveries, enqueue time, whole size and up to 4 KiB of payload. `limit` is 1 to 100, 20 by default.
- `stream.groupList(stream)` and `stream.groupMembers(stream, group)` (0x15d, 0x15e): a stream's consumer groups and a group's members, read on the leader. An unknown group throws `NotFoundError`.
- `processing.remove(jobId)` (0x365): removes a stopped, cancelled or failed job, freeing its slot. A running one is refused, `ConflictError` with `Reason.JobRunning` (31).
- `StaleReportError` (`isStaleReport`), a `ConflictError`: an action complete, fail or touch whose delivery the run has moved on from. Its message says how. A report sent again after it applied answers ok.
- `formatTaskId` and `parseTaskId`: a task's id as the CLI prints it, `run:deliveries:term:index:action`.
- `WorkerAwaitOptions.requestKey`: an await sent again with the same key gets the task the first one took. `ActionWorker` sends each await with a key and, after a lost or refused one, sends the next with the same key, so a task taken by an await whose answer was lost comes back to it instead of staying held until its lease runs out.
- `WorkerFailOptions.abandoned` (hand a task back untried, counting no failure) and `delayMs`. A fail's error past 65535 bytes is cut at a UTF-8 character boundary rather than refused, so the fail still goes out; a refused one left the run held until its lease ran out, on every attempt.
- A handler that runs past `actionTimeoutMs` fails its run with retry, like any error; it used to fail it for good. Only `NonRetryableError` fails a run at once.
- `ActionContext.signal`: aborted, with the `TimeoutError` as its reason, when the handler runs past `actionTimeoutMs`. The worker can't stop a handler; one that ignores the signal runs on while its run is retried, and keeps its concurrency slot until it settles, so the worker never runs more than `concurrency` handlers. `ctx.cancelled` and `checkCancelled()` read the signal.
- `OpCode.TSInfo` (0x1a7) is known.
- The widened list entries: `action.list` entries carry each action's version, owner, lease, attempts and creation time; `processing.list` entries their `batch_size` and `records_processed`; `workflow.listDefinitions` entries `enabled`. `processing.status` carries this node's runtime of the job (`running`, `records_in`, `records_out`, `watermark_ms`, `tick_avg_us`, `tick_max_us`, `uptime_ms`) and the submitted `yaml`.

- `stream.delete(stream, { namespace?, force? })` (`StreamDeleteOptions`; `OpCode.StreamDelete`, 0x140; `OptionTag.Force`, 0x2c): deletes a stream's records and metadata. A non-empty stream is refused with `ConflictError` unless `force` is set; deleting a missing stream succeeds.
- `StatusCode.NoNamespace` (14) and `NoNamespaceError` (`isNoNamespace`): the namespace a request names doesn't exist. It is its own error, not a `NotFoundError` (which means a missing key). Writes create a namespace; a read, list or scan in one that was never created raises it. `Reason.AdminOnly` (30): the op is served only on a node's admin socket. `OpCode.NamespaceEnsure` (0x016, sent only between shards) and `OpCode.ClusterRepairSkip` (0x034, admin socket only) are known; the client sends neither. The table hash moves with the server in the same release.
- `ActionListOptions.cursor`: `action.list` pages; pass the previous page's `cursor` to get the next.
- `MAX_ANSWER_BYTES` and `AnswerTooLargeError`: an answer whose header claims more than 256 KiB, header included, is refused from its header alone; the connection is closed and the requests waiting on it fail, rather than buffering whatever the peer sends.
- `StatusCode.OutcomePending` (13) and `OutcomePendingError` (`isOutcomePending`): a write that committed but hasn't applied because its shard halted (reason `shard_halted`, ran unknown). `Reason.ShardHalted` (29): with `UnavailableError`, a write to a halted shard was refused. The client never retries either on its own requests: an outcome-pending write is committed, so resending would write it twice, and a halted shard takes no writes until an operator repairs it. Workers do wait one out: registering (both workers), a `StreamWorker`'s group join and the poll loops back off on unavailable/`shard_halted` (not run) from 100 ms to 30 s, log each refusal at warn with the server's message, and carry on by themselves once the shard is repaired; `stop()` or `drain()` ends the wait. An `outcome_pending` refusal of one of those calls is not resent: `start()` throws `OutcomePendingError`. Results refused by a halted shard are dropped, not resent.
- `stale` on every KV read result (`GetResult`, `JsonGetResult`, `MGetEntry`, `ScanResult`, `HistoryResult`, `KVExistsResult`) and `RawResponse.stale`: a halted shard answered the read from its state just before the entry it halted at. It is not an error. `RESPONSE_STALE` names the flag; an answer with any other flag bit throws `IncompleteResponseError`. A key a halted shard didn't find makes `get` and `jsonGet` throw `StaleNotFoundError` (a `NotFoundError`, `stale` true) rather than return null. Non-KV reads and the read-only client's `get` don't carry `stale` yet.
- `HistoryOptions.beforeVersion` (exclusive) and `HistoryResult.more`: `kv.history` pages through a key's versions.
- `WorkerListOptions.action`: list only the workers that run that action.
- `worker.info(workerId)`: the worker's row, decoded as `worker.list` decodes it, its registered metadata, and its processes with their kind and counts (`WorkerInfoResult`, `WorkerProcess`). A worker that isn't registered throws `NotFoundError`. A registration the server refuses (more than 1024 processes, a name or machine id too long) throws its `ServerError` with the server's reason and message; the client doesn't check those limits itself.
- `GetResult.expiresAtMs`: when the key's TTL runs out, in ms since the epoch; null with no TTL. `VersionEntry.deleted`: whether a history version is a delete. `kv.jsonGet` returns a `JsonGetResult` (no expiry). An answer with a bad presence or bool byte, or cut short, throws `IncompleteResponseError`.
- `StreamAppendOptions.headers`: headers stored with the record.
- `ActionWorker` `autoTouch` option (off by default): touches each run every sixth of its lease (at least 100 ms apart) while the handler runs. It stops when a touch is refused as conflict (a stale report), not found or bad request, and carries on after any other refusal.
- `Reason.WorkerUnhealthy` (27) and `Reason.WorkerDraining` (28): an action await from a worker that missed its heartbeats, or that the server drained, is refused bad request with one of them. Match on the reason, not the message.
- `ActionRunStatus.workerId`: the worker that holds the run, or last held it; absent until a worker takes it.
- `ActionWorker` and `StreamWorker` register again, with the same options, when a heartbeat answers not found (the server removed the worker after it went silent), and a draining one sends its drain again. They used to keep taking work unregistered. An `ActionWorker` await refused `worker_unhealthy` sends a heartbeat at once, then polls again with the failure backoff; one refused `worker_draining` stops taking work as a Draining heartbeat does, letting running handlers finish.
- `Reason.StaleReport` (26): an action report for a delivery the run has moved on from is refused with it, as `StaleReportError`. The table hash moves with the server.

### Changed

- **Breaking:** the table hash moves to `0x17f3632347cd6dd9` with the server (flo `ad198c29`).
- **Breaking:** every time-series time and window on the wire is ns. `OptionTag.TSTimestamp` is `OptionTag.TSTimestampNS` (0x67), a write's time; `TSFromMS`, `TSToMS` and `TSWindowMS` are `TSFromNS`, `TSToNS` and `TSWindowNS` (0x60 to 0x62), i64 ns. No time-series call takes or answers ms.
- `stream.read` without `blockMs` of a stream that isn't there (never created, or deleted) throws `NotFoundError`, as the server now answers not found; it used to answer no records. A stream that exists with nothing in the window still answers none, and a blocking read of a stream not created yet still waits for its first append. `ts.read` throws `NotFoundError` too whenever no series of the field matches the tag filter, not only when the measurement was never written: a tag filter that matches nothing is not found, not empty (`readAll` throws it from the iteration); a range with no points answers an empty page. A consumer that may start before its stream or series exists catches `NotFoundError` and starts again. A not-found the answer flags stale throws `StaleNotFoundError` (still a `NotFoundError`), as KV get does: the stream or series may exist but the node that answered hasn't seen it yet, so read again rather than treating it as gone. `TSReadPage.stale` says a node that may be behind served the page; `readAll` yields points, so it doesn't carry it. `createReadError` is the helper KV, stream and TS reads share.
- `ActionWorker.close()` waits for the run to end, running handlers' results sent, before closing its client; it used to close it at once, losing them. Both workers' `close()` waits at most `closeTimeoutMs`.
- A `StreamWorker` group read refused not found ends the run, and `start()` rejects with the `NotFoundError`, rather than retrying it: a worker that may start before its stream exists catches it and starts again.
- `Reason.GroupHeldFull` docs: the shard's cap clears as any of its groups and queues drain, this group's own acks included.

- **Breaking:** the table hash moves to `0xc1f93eb0ed86a281` with the server (flo `fd771c1d`).
- **Breaking:** a group nack's error travels in the body, `[error_len:u16][error]` after the records, at most 1024 bytes; longer throws before a round trip instead of being cut to 255. `OptionTag.ErrorText` (0x33) is gone.
- **Breaking:** `PeekedMessage.attempts` and `DeadLetter.attempts` are `deliveries`, as the server names them.
- A group ack, nack or touch to a group that isn't there throws `NotFoundError`; the server used to answer ok with every record gone. A `StreamWorker` logs such a report at error.
- `StreamWorker`'s stop (and `close()`) abandons the records of its last read it hasn't started, rather than nacking them: they are ready again at once and no attempt is spent, so a stop never dead-letters them. A stop aborts each running handler's `StreamContext.signal` (new); a handler that throws once it has aborted has its record abandoned too, while one that throws while the worker runs is still nacked. `close()` now waits for the run to end (running handlers acked, unstarted records handed back) before closing a client the worker created; it used to close it first, losing both.

- **Breaking:** the table hash moves to `0xc688167b51fcc846` with the server (flo `723fd758`).
- **Breaking:** consumer groups lease what a read takes, record by record, until it is acked. `groupRead` returns `{ consumer, term, index, expiresAtMs, records }`, each record with its `deliveries`, and `limit` is 1 to 100. `groupAck(stream, delivery, { group })` and `groupNack(stream, delivery, { group, delayMs?, dead?, error? })` take the read's result (`StreamGroupDelivery`; narrow `records` to report on some), not ids, and answer `{ applied, refused }`: a stale report (the lease ran out, or the record was delivered again) applies nothing and says why per record with a `QueueRefusal` code, inside an ok answer. A record not acked within the lease is delivered again; one nacked or expired `maxDeliver` times is dead. Group names are at most 256 bytes.
- `StreamWorker` keeps the leases of a read's records from its arrival until each is acked or nacked, waiting for a handler slot or running: one touch every sixth of the lease (at least 100 ms apart) names every record still open, the pacing re-read from each touch answer's expiry. A touch refused conflict, not found or bad request stops touching, a record a touch didn't apply to (a stale report) is dropped from it, and any other failure is retried with a backoff from 100 ms, never later than the next tick; `ActionWorker`'s autoTouch retries the same way. The worker acks or nacks each record with its read's delivery, warning of one that applied nothing. Given `ackTimeoutMs` or `maxDeliver` it creates its group with them at start; otherwise its first read creates the group. A stop starts no more records: it abandons the unstarted ones.
- **Breaking:** KV keys route by their own `{tag}` (between the first `{` and the `}` after it), or the whole key without one; `{}` is an empty tag every key with one shares, and a `{` with no `}` after it routes the whole key. `kv.begin(key)` pins the transaction to `key`'s `{tag}`: give every key in it the same one (`{user:1}:balance`). A key that routes elsewhere is refused `BadRequestError` with `Reason.KeysNotColocated` (18, was `WrongRoutingKey`), not run, not retried. `mget` gathers keys from every shard on the server.
- The largest KV value is 257,916 bytes (`MAX_KV_VALUE_SIZE`) and the largest JSON document 256,918 (`MAX_JSON_DOCUMENT`); `MAX_MGET_KEYS_BYTES` is 257,947.

- **Breaking:** the table hash moves to `0x19075df8e1ed5f75` with the server (flo `5213836`).
- **Breaking:** queues are at-least-once. `queue.dequeue(queue, count?, { consumer?, leaseMs?, blockMs?, ack? })` moves to 0x181 and leases what it takes: it returns `{ consumer, term, index, messages, expiresAtMs }`, and each message has `deliveries` (was `deliveryCount`). Complete each within its lease, or it is delivered again; `ack: true` completes them as they're taken. `count` defaults to 1.
- A `StreamWorker` group read refused `unavailable` or `overloaded`, not run (records being read back from disk, or a leader not ready), is read again from 50 ms doubling to 5 s, not counted as a failed poll. Such a read claimed and delivered nothing. The first refusal of a run is logged at warn with the server's message (which says if the shard is damaged or offline), then at most every 30 s while it goes on.
- An enqueue to a full queue, or to a shard whose queues hold as many bytes as they may, is refused overloaded, not run; the client retries it as any such refusal, then throws `OverloadedError`.
- `stale` (KV reads, `StaleNotFoundError`, `RESPONSE_STALE`) is also set by a node whose reads are blocked, not only a halted shard.

- **Breaking:** the table hash moves to `0x7eb599c24442118b` with the server (flo `e63add5`); a server built from an older table refuses this SDK's requests.
- **Breaking:** action runs live in the server's log. `worker.awaitTask`, `complete`, `fail` and `touch` move to the server's new ops (0x30a to 0x30d) with typed bodies. A `TaskAssignment` is one delivery of a run: `runId`, `namespace`, `deliveries`, `term`, `index`, `action` (was `taskType`), `createdAtMs` (was `createdAt`), `attempt`, `leaseMs`, the caller, and `input` (was `payload`). `complete(workerId, task, result, { outcome? })`, `fail(workerId, task, error, { retry?, abandoned?, delayMs? })` and `touch(workerId, task)` take the task and echo its delivery; each goes to the run's namespace, keyed by the run id. `touch` takes no extend length and returns the lease's expiry: the server extends a lease only with half of it or less left. An unset outcome is now "" (success), not "success".
- **Breaking:** an action's `timeoutMs` is its lease, 5000 to 43200000 ms; 0 means 300000. Registering without one now sends 0, so the server's default lease (300 s) applies; it used to send 30000. However often it is touched, a delivery is held at most 12 h from when it was delivered. `ActionWorker`'s `autoTouch` touches every sixth of the lease the task came with (at least 100 ms apart), counted from when the task arrived, and `ActionContext.touch()` takes no argument and returns the expiry. `ActionContext` gains `runId`, `deliveries` and `leaseMs`; `createdAt` is `createdAtMs`.
- **Breaking:** `queue.dlqList(queue, { limit?, after? })` sends `[limit:u32][after_seq:u64]` in the request value (the server never read the options it was sent) and returns a page, `{ messages, total, hasMore, lastSeq }`: up to 100 dead letters, oldest first, each with its whole size and up to 4 KiB of payload, its attempts, priority and when it was moved. Pass `lastSeq` as `after` for the next page.
- **Breaking:** `action.list` returns `{ actions, hasMore, cursor }`, each entry an `ActionListEntry`; `names` is gone.
- A KV `casVersion` or `condition` is decided as the write applies, so a refused one still costs a replicated commit; inside a transaction, a condition, `casVersion` or `incr` conflict is refused at commit, not at the op. A transaction holds at most 64 ops and 256 KiB by default, both operator settings.
- Listing workers in a namespace never created raises `NoNamespaceError`, so a list right after starting a worker there can raise it until the worker has registered (the write that creates the namespace).
- **Breaking:** `workflow.listRuns({ workflowName?, status?, cursor?, search?, limit? })` returns one page, `{ runs, hasMore, cursor }`, newest first; each run is `{ run_id, workflow, status, created_at }`, as before. Pass the page's `cursor` to get the next, and stop when `hasMore` is false: a page can be short while more follow. `status` replaces `statusFilter`; `search` matches a run's id, workflow, current step, input or search tags, ignoring case; `limit` 0 or omitted asks for 100, and the server caps it at 1024. It used to send only the limit and status, which the server refuses, and return a bare array. An answer whose `has_more` and cursor disagree, or with bytes left over, throws `IncompleteResponseError`.
- **Breaking:** `stream.info` of a stream that doesn't exist throws `NotFoundError`; it used to return zeros.
- **Breaking:** a read, list or scan in a namespace that was never created throws `NoNamespaceError`; it used to answer as an empty namespace (`kv.get` returned null; `kv.scan`, `stream.read`, `action.list` and the like returned nothing). Writes still create the namespace.
- **Breaking:** `action.list` pages: pass the page's `cursor` (null on the last page) to get the next. It used to return `{ actions: [] }` whatever the server answered.
- **Breaking:** `workflow.listDefinitions` returns `{ definitions, hasMore, cursor }` and `processing.list` returns `{ jobs, hasMore, cursor }`: one page, and the next page's cursor (null on the last page). They used to return the first page's array and drop the cursor, so on a server with more than 8 shards some items were never listed. A page can be short while `hasMore` is true; stop on `hasMore`, not on the page's size.
- **Breaking:** a `kv.scan` cursor can be up to 4098 bytes (the shard, then a key of up to 4096 bytes), with a u16 length prefix each way; it was at most 64 bytes with a u8 prefix.
- **Breaking:** `OpCode.NamespaceConfigSet` and `OpCode.NamespaceConfigGet` (0x014, 0x015) are removed; the server retired them. The cluster op codes follow the server's: `ClusterPromote` (0x032), `ClusterRemove` (0x033) and `ClusterRepairSkip` (0x034) replace `ClusterJoin`, `ClusterLeave`, `ClusterTransferLeader`, `ClusterAddNode` and `ClusterRemoveNode`, which the server doesn't have.
- **Breaking:** `kv.history` returns `{ versions, more, stale }`, not a bare array. `kv.exists` and a transaction's `exists` return `{ exists, version, stale }`, not a boolean. **An object is always truthy: `if (await kv.exists(k))` is now always true. Read `.exists`.** `parseResponseHeader` also returns the header's flags.
- A worker registration with more than 1024 processes is refused with reason `out_of_range`; a process name over 4096 bytes, processes too long to list together, or a machine id over 255 bytes with `field_too_long`. The client passes them through; it checks none of these itself.
- **Breaking:** frames carry a CRC32C (Castagnoli) checksum, not IEEE CRC32, under protocol version 3; `computeCRC32` is renamed `computeCRC32C`. The table hash moves with the server.
- **Breaking:** `worker.list` is a table op: `list({ limit, cursor })` returns a page of workers in id order and the next page's `cursor` (null on the last page); `limit` is 1 to 1024, default 1024. It used to send a raw limit and return no workers at all. `WorkerInfo` is the server's row: `tasksCompleted`/`tasksFailed` are bigints, `lastHeartbeat` is `lastHeartbeatMs`, and `metadata` is gone.
- **Breaking:** `heartbeatIntervalMs: 0` no longer turns heartbeats off: a worker that never heartbeats is refused work after the server's heartbeat timeout. A value of 0 or less throws at construction.
- **Breaking:** `action.status` returns a new `ActionRunStatus` shape: `status` (pending, running, completed, failed, cancelled, timed_out), `createdAtMs`, `startedAtMs`, `completedAtMs`, `attempt`, and the run's `output` and `errorMessage`, decoded from the op table's answer. It used to return the server's raw answer, which no caller could read. The table hash moves with the server.

### Fixed

- `processing.status` dropped a failed job's reason: it stopped reading after `created_at`. It now returns it as `failure_reason` (null when the server sends none), and refuses an answer whose reason runs past the end, has bytes left after it, or carries an unknown job status (which used to come back as `unknown(N)`).
- `drain()` only sent the notice: the worker kept polling until a heartbeat came back Draining, heartbeats stopped while running handlers finished, a lost notice was never sent again, and a drain started on the server called `stop()`, which cut short the resends of results still to come. A drain, local or from the server, now stops issuing polls (the server answers an `ActionWorker`'s outstanding poll at once, refused `worker_draining`; a `StreamWorker`'s outstanding read, on its one connection, can still wait up to `blockMs`, since the server doesn't wake group reads, and it learns of a drain started on the server at its next heartbeat), keeps heartbeating until the last handler has reported, sends the notice again after any re-registration or loss, and then `start()` returns. A drain also ends a reconnect. `drain()` no longer rejects when the notice fails (it logs and tries again), and it works before `start()`, ending that run.
- A `stop()` or `drain()` during `start()`'s startup was lost: the flags were cleared after connecting. They are now cleared when a run ends, so one before or during startup ends that run.
- A `StreamWorker` couldn't be started again after stopping: it dropped its client. It now keeps it, connecting an owned one again.
- A `StreamWorker` stopped mid-batch left the records it hadn't started pending until the group's ack timeout; it now nacks them, so they are handed out again at once.
- Results sent while a worker drains had no bound on their reconnects; once a worker is stopping or draining, each gets up to 2 s.
- Heartbeat failures are logged as warnings instead of being swallowed.
- `action.invoke` returned the whole answer as the run id: its length prefix, the id and a trailing byte. A status asked with that id was never found. It now returns the id alone.
- `stream.append` sent the bare payload, which the server refuses as a malformed batch: every append failed. It now sends the record as a batch of one, as the server reads it.
- `ActionWorker` handed every handler a payload starting with the task's caller block: the `has_caller` byte, and for an action a workflow invoked, the caller's run id and workflow name. `parseTaskAssignment` now reads that block, and the payload is the input alone. `TaskAssignment` and `ActionContext` carry `callerRunId` and `callerWorkflowName`.
- `ActionWorker` registered every action with the default options (30 s timeout, 3 attempts) each time it started, and registering replaces an action's settings, so a longer timeout registered elsewhere was reset by the next worker start; now that the server enforces timeouts, long handlers were taken back after 30 s. `worker.action(name, handler, options)` registers with exactly those options (the server's defaults when none). Workers registering one action with different options leave the last one's.
- `ActionRegisterOptions` carries `timeoutMs`, `maxRetries` and `owner`, checked to fit a u32 and encoded as the server reads them. **Breaking:** `description` is removed; it went in the owner's place and would have been misread. `serializeActionRegisterValue`'s fourth argument is now `owner`.
- `StorageTier` is `Hot = 0, Warm = 1`, the two tiers the server sends. It was `Hot, Pending, Warm, Cold` with `Warm = 2`, so a record served from the warm store read as `Pending`. `StorageTier.Pending` and `StorageTier.Cold` are removed.
- `StreamReadOptions.start` is documented as exclusive, as the server reads it: pass the last id seen to get what came after it.

- `ActionWorker` and `StreamWorker` send a result whose connection drops or times out, or whose answer fails its checksum or header check, again, the same request, after reconnecting, up to 3 sends, then drop it with an error log naming the task or record. A failed complete used to become `fail(retry=true)` and a failed ack a nack, a transport timeout among them (the worker tested its own `TimeoutError`, not core's). The handler's outcome alone now picks complete or fail, ack or nack; a refusal is logged, not resent. A stopping worker keeps resending for up to 2 s after `stop()`, then drops the result; one whose client its owner closed drops it at once.
- `ActionWorker` and `StreamWorker` reconnect after the connection drops, or after a poll times out on a connection that went quiet, then register again (`ActionWorker`) or rejoin the group and re-register (`StreamWorker`) before polling. They used to retry on the dead connection forever. Redials wait as a failed poll does (jittered, from 100 ms doubling to 5 s) until `stop()`, which ends a wait at once; a server that takes each new connection and drops it is redialed at that pace too, not at once. A worker given a client its owner then closes stops rather than reopening it, and stays stopped even if the owner connects the client again. Workers sharing a client redial a dropped connection once between them. The lost connection and each failed attempt are logged at warn.
- `FloClient.connect()` called again while a dial is in progress waits on that dial instead of opening a second socket. Sockets use TCP keepalive.

### Changed

- A request refused as overloaded or unavailable with `ran === Ran.No` is sent again as a new request, up to 4 tries with a jittered wait doubling from 50 ms to 1 s (`retry` client option; `{ maxAttempts: 1 }` turns it off). Workers back off from 100 ms to 5 s after a failed poll (was a flat 1 s that `stop()` couldn't cut short), and a `StreamWorker` retries a group join refused this way instead of failing `start()`.
- Every refusal's body is `[reason:u16][ran:u8][message]`. `ServerError` gains `.reason` (`Reason`) and `.ran` (`Ran`): whether the request took effect, so retry logic reads a field, not the message. Its message names the reason when the server gave one. A body that isn't a refusal is an `IncompleteResponseError`.
- Requests carry the op table hash (`TABLE_HASH`) under protocol version 2. An answer from a server built from another protocol version or table throws `TableMismatchError`, naming both tables, before its body is read, and the connection is closed. `UnsupportedVersionError` is gone.
- Workers back off (50 ms, doubling to 1 s) when blocking polls keep coming back empty at once.
- `blockMs: 0` now means don't wait, as on the server. An `ActionWorker` or `StreamWorker` given 0 or nothing uses 30000.
- A `blockMs` over 300000 (5 minutes) throws `BlockTooLongError` before anything is sent. A negative or fractional `blockMs` throws `FloError`.
- A blocking call waits `timeoutMs + blockMs` before timing out, so a long poll is not cut off by the plain request timeout. An action await with no `blockMs` counts as 30000, the server's default.
- Replies are routed to their request by request id, so concurrent requests on one connection are safe.
- When the server cannot parse a request, every request in flight on that connection fails with the server's error.
- KV TTLs are in milliseconds, as the server reads them: `PutOptions.ttlSeconds` is now `ttlMs`, `OptionTag.TTLSeconds` is now `OptionTag.TTLMs`, and `kv.touch` and a transaction's `touch` take milliseconds (0 clears the TTL).
- Every KV op sends its schema-coded body (`[namespace][key][body]`, no options) and reads its op's response schema whole. `kv.delete` returns whether the key existed and takes `casVersion` (was `ifMatch`) and `routingKey`; `kv.scan` returns `{ keys, cursor }` (names only, cursor null on the last page, limit 1–1024, default 1024); `VersionEntry.timestamp` is now `atMs`; `kv.mget` refuses keys over 4096 bytes, splits keys across requests that fit the frame, and follows the server's `next` until every key is answered; `kv.incr` returns `{ value, version }`; `kv.jsonDel` returns the new version or null; `history`, `incr`, `exists` and the JSON ops take `routingKey`, and `mget` takes one for the whole batch (every key looked up on its shard, sent on each request of a split mget); `history` of a missing key is empty. `kv.expire(key, ttlMs, { casVersion?, routingKey? })` replaces `touch` and `persist` (0 clears the TTL), and `OpCode.KVTouch` is now `KVExpire`. Inside a transaction, `delete` and `incr` return nothing. New reasons `WrongType` and `TooManyTransactions`; the table hash moves with the server.
- List and scan requests carry their limit and cursor in the value as `[limit:u32][cursor]`; the web client's `kv.scan` sent them as an option and a bare cursor.
- `kv.scan` reads the server's reply layout, `[count][entries][has_more:u8][cursor_len:u16][cursor]`; it parsed a header-first layout the server never sent.

### Removed

- **Breaking:** `stream.groupJoin` and `stream.groupLeave`, and `OpCode.StreamGroupJoin`, `StreamGroupLeave`, `StreamGroupClaim` and `StreamGroupConfigureSweeper`: the server refuses them. A group's members are the consumers holding its records; a read takes expired and nacked records before new ones. `StreamAckOptions` and `StreamNackOptions` give way to `StreamGroupReportOptions` and `StreamGroupNackOptions`.
- **Breaking:** `routingKey` from every KV option type (`GetOptions`, `PutOptions`, `DeleteOptions`, `HistoryOptions`, `KVIncrOptions`, `KVExpireOptions`, `KVExistsOptions`, `KVJsonOptions`, `KVMGetOptions`) and `MAX_ROUTING_KEY`: put a `{tag}` in the keys that belong together.

- `queue.ack` and `queue.nack`, `AckOptions`, `NackOptions`, `parseDequeueResponse`, and the retired queue codes 0x171, 0x172 and 0x174: use `complete` and `fail`.
- **Breaking:** `queue.dlqRequeue`, `DLQRequeueOptions` and `serializeSeqs`: the server refuses a DLQ requeue (not implemented), so the call could never succeed.

- The old action report and await codes 0x306 to 0x309 and their hand-coded values (`serializeWorkerAwaitValue`, `serializeWorkerTouchValue`, `serializeWorkerCompleteValue`, `serializeWorkerFailValue`, `parseTaskAssignment`, `WorkerTouchOptions`), and the old queue peek, 0x17c, which answered nothing. `WorkerCompleteOptions` and `WorkerFailOptions` lose `namespace`: a report goes to its run's.

- `@floruntime/web`, the browser client: the server has no WebSocket endpoint, so it could not connect.

Opcodes and options the server never serves:

- `queue.touch` and `TouchOptions`; `EnqueueOptions.delayMs` and `dedupKey`; `DequeueOptions.visibilityTimeoutMs`; `NackOptions.toDlq`.
- `StreamNackOptions.redeliveryDelayMs`; `WorkerAwaitOptions.timeoutMs`.
- The web client's `authenticate()` and `AuthResult`, `streams.subscribe()` and its types (`StreamSubscribeOptions`, `StreamEventCallback`, `StreamSubscription`, `StreamEventHandler`), and the transport's push handling.
- Every `*Response` opcode (a reply header has no opcode), the unhandled opcodes (`Pong`, `Auth`, `SetDurability`, `OK`, stream subscribe/event, `QueueExtendLease`, `QueueFailAuto`, `QueueDLQStats`, `QueuePromoteDue`, `QueueTouch`, `QueueBatchEnqueue`, `ActionTaskAssignment`), and the option tags the server does not read.
- `serializeActionListValue` and `serializeWorkerListValue`, replaced by `serializeListValue(limit, cursor)`.
- `ActionInvokeOptions.priority` and `idempotencyKey`, which the server ignores; invoke now sends `[has_labels:u8]([labels_len:u16][labels])?[input]` and takes a `labels` option (a JSON object string naming required worker labels). Invoke priority, delay and idempotency are deferred: https://github.com/floruntime/flo/issues/181.
- The deprecated `Worker` and `WorkerConfig` aliases; use `ActionWorker` and `ActionWorkerConfig`.
- `kv.touch`, `kv.persist`, `KVTouchOptions`, `OpCode.KVPersist`, `KVEntry`, `KVBeginResult`, `parseScanResponse`, `parseHistoryResponse`, and the KV option tags (`TTLMs`, `CASVersion`, `IfNotExists`, `IfExists`, `RoutingKey`, `TxnID`).
- `processing.savepoint`, `processing.restore`, `processing.rescale`, their options types and opcodes, and `parallelism` on `ProcessingStatusResult` and `ProcessingListEntry`: the server no longer has savepoints, rescaling or job parallelism, and its status and list answers dropped the field.

## [0.1.0-dev.4] - 2026-05-04

### Changed

- Full feature parity with Go SDK confirmed across all modules: KV, Queue, Stream, Actions, Workers, Workflows, and Processing
- JS SDK reviewed and validated against Go SDK wire protocol and API surface

## [0.1.0] - 2026-01-22

### Added

- Initial release of Flo JavaScript SDK
- **@floruntime/core**: Core wire protocol, types, and transport-agnostic operations
  - Binary protocol serialization/deserialization
  - CRC32 checksum validation
  - StreamID support for stream positioning
  - KV, Queue, Stream, and Action/Worker operation types
- **@floruntime/node**: Node.js client with TCP transport
  - Full KV operations (get, put, delete, scan, history)
  - Full Queue operations (enqueue, dequeue, ack, nack, DLQ)
  - Full Stream operations (append, read, subscribe, consumer groups)
  - Action and Worker support for distributed task execution
- **@floruntime/web**: Browser client with WebSocket transport
  - Stream operations for real-time pub/sub
  - Read-only KV access for config and feature flags
  - Designed for browser-to-server real-time communication

### Notes

- WebSocket authentication (authToken) is defined but server-side support is pending
- Requires Flo server v0.1.0 or later
