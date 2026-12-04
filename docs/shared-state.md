# Shared state: one writer and read-only followers

**Status:** implemented. Shared state is the only state mode. It changes parts of the
[architecture](architecture.md) contract. SlateDB facts are from SlateDB 0.18.1.

## Goals

S3 already replicates each object, so a copy of the state on each member adds cost but little
durability. This design keeps these goals:

1. Store one SST copy for each cluster. Only the leader flushes, compacts, and collects garbage.
2. Keep the Raft contract: a quorum of durable logs commits a write before any S3 upload.
3. Keep follower reads: serializable reads, ReadIndex reads, and Watch on every member.
4. A leader change does not replay or rescan state on any member.
5. Never return wrong data. A missing object can fail a read, but it cannot change a result.

Non-goals: local filesystem storage, cross-bucket members, and conversion of an existing
cluster. Every cluster, also a single member, uses an S3-compatible store.

## Summary

```mermaid
flowchart LR
    Log[Committed Raft entries] --> Apply[Apply on every member]
    Apply --> Overlay[In-memory overlay]
    Overlay --> View[Read view]
    Reader[DbReader on base checkpoint C] --> View
    Overlay -->|leader only| Mat[Materializer]
    Mat --> Db[Writable Db at shared/state]
    Db -->|leader only| Pub[Checkpoint publisher]
    Pub -->|ViewCheckpoint entry| Log
    Db -. S3 objects .-> Reader
```

- Every member applies committed entries. The apply output goes to an in-memory
  **overlay**, not to SlateDB.
- A **view** is a read-only SlateDB checkpoint, the member's **base**, plus the overlay above it.
  All reads and all apply-time evaluation use views.
- Only the leader opens a writable `Db` on the shared path. Its **materializer** copies overlay
  batches into the `Db` in order. Client replies do not wait for this copy.
- The leader's **checkpoint publisher** creates one SlateDB checkpoint after each flush. It then
  proposes a `ViewCheckpoint` Raft entry with the checkpoint ID.
- A member that applies `ViewCheckpoint(C)` opens `C` in the background. When `C` is open, it
  becomes the new base, and the member drops the overlay that `C` covers.
- A new leader opens the writable `Db`, which fences the old leader. It then materializes its own
  overlay. It does not replay or rescan.

## Terms

| Term | Meaning |
| --- | --- |
| `F(C)` | The Raft index that checkpoint `C` covers: its `meta/applied` row |
| Covered index | The applied index through which a member's stored batches are the whole state |
| Coverage | The index through which an announcement certifies that `C` is the whole state |
| Base | The checkpoint under a member's current views |
| Base index | The index through which the base is the member's whole state, `F(C)` or more |
| Overlay | Per-member memory that holds the applied batches above the base |
| View `(C, S)` | Base `C` plus overlay batches in `(F(C), S]`: the state at `S` |
| Materializer | The leader task that writes overlay batches into the shared `Db` |
| Publisher | The leader task that flushes, creates checkpoints, and proposes `ViewCheckpoint` |

## Invariants

The design depends on these rules. Later sections refer to them by number.

1. **Prefix.** The shared `Db` holds the result of entries `1..=last_l0_seq` and nothing else.
   Apply writes one batch at the last index of each group (`state/put_batch.rs`). A batch holds
   final row values, so a batch that spans an index is still correct on top of a state below it.
2. **One state writer.** Only the holder of the current writer epoch can commit L0 changes and
   writer checkpoints. Compaction commits use the compactor epoch. The publisher calls
   `Db::create_checkpoint`, which writes through the fenced manifest of the writer
   (`memtable_flusher/manifest_writer.rs`). The admin checkpoint create, refresh,
   and delete calls and SlateDB GC write the manifest without an epoch check (`admin.rs:538-626`,
   `garbage_collector.rs:427-450`). Retention deletes through the admin, so it must stay safe
   when a deposed leader runs it.
3. **Equal views.** On every member, view `(C, S)` equals the state after entry `S`. Shared mode
   removes the two per-member inputs to apply (see [Determinism](#determinism)).
4. **Overlay cover.** A member keeps every overlay batch above `F(C)` for each checkpoint `C`
   that a live view uses.
5. **Log cover.** A member truncates its log only through its base index. That checkpoint is
   durable in S3.
6. **Monotonic base.** A member's base index never goes down.
7. **Fail closed.** A read that cannot find an object fails. No path substitutes other data.

## Storage layout

```text
<prefix>/<sha256(cluster-id)>/
    shared/owner.json          cluster claim, quota, voters, and store ID, PutMode::Create
    shared/bootstrap.json      written once after the first checkpoint, PutMode::Create
    shared/bootstrap-op.json   the one bootstrap operation: empty, or a snapshot restore
    shared/restore-input.json  the snapshot digest, row count, membership, and writer of a restore
    shared/state/              the one SlateDB: manifest/, compacted/, wal/ fence files
    shared/state/.probe/       scratch objects of the write probe before a promotion
    member-<id>/binding.json   member identity, no state
```

- The quota is stored in the claim at bootstrap. Each member's local binding repeats the root. A
  member with a different root refuses to start.
- Every member requires S3. All members must use the same bucket, endpoint, region, and prefix.
  Members send the store ID of the claim with their peer traffic. A member refuses peer traffic
  with another ID or no ID, so members on different stores form no quorum. A shared member
  serves no snapshot objects to peers. Its local binding records the ID, so a restart refuses a
  replaced store.
- Every voter needs read and write access to `shared/state/`, because any voter can become the
  leader. Per-member write isolation is lost. See [Costs](#costs-and-trade-offs).
- Scope each voter's credentials to its own cluster prefix. A learner can use read-only
  credentials. Promotion checks write access before the learner can lead. See
  [Promotion](#promotion).
- A credential that can delete objects can delete the data of every member. Keep recovery
  copies under separate credentials.

## Promotion

A voter can become the leader and the writer, so a learner proves write access before its
promotion. The leader keeps the in-sync check of the log and adds this check before it proposes
the configuration change.

1. The leader asks the learner for a write probe on the peer route `/raft/write-probe`. The probe
   has a random nonce. The leader binds it to its term, the member, and the member's process,
   and it records the send time.
2. The learner uses the store client of its own writer. It creates
   `shared/state/.probe/<member>-<process>` with `PutMode::Create` and deletes it. The key has no
   nonce. SlateDB 0.18.1 writes each manifest version with `PutMode::Create`
   (`slatedb-txn-obj-0.18.1/src/object_store.rs:383`), so a create and a delete show the access
   of a writer. Any error of that delete fails the probe, also `NotFound`.
3. The leader accepts only the reply to that nonce, from that process, with the store ID of the
   claim, within 15 s of the send. A proof counts for 60 s from the send. A late or repeated reply
   does not extend it. A new learner process drops the proof and the running probe when its
   first frame arrives. A role change drops every proof.
4. Without a valid proof, the promotion fails with the retryable `FailedPrecondition`. The error
   names a missing, failed, or expired proof. The request starts a probe unless one runs. After a
   failed probe the next one waits 1 s, then 2 s, up to 30 s. Call `member promote` again.

A create can time out and reach the store later, also after a later probe. A delete can fail.
Each leaves the one object of the key, so a process leaves at most one scratch object. The next
create then fails with `AlreadyExists`. The learner deletes the object and creates it once more.

`/status` of the leader shows the proofs as `shared_state.writer.write_proofs`, with the age and
the remaining time of each proof. A probe with no reply by its deadline shows as timed out. The
leader drops the record of a member that leaves the configuration. The proofs are diagnostic. A
leader handoff does not use them.

## Bootstrap

1. The first leader creates `shared/state` when it opens the writer.
2. The first leader proposes `SeedMembers` with its membership. Every member stores that row
   when it applies the entry. Until then, each member keeps its bootstrap membership in memory.
3. Before a checkpoint exists, every member uses an empty base. Its overlay starts at index 1,
   and its log holds every entry.
4. The first leader publishes the first checkpoint after its first state batch, the seed. It
   then writes `shared/bootstrap.json`.
5. After `bootstrap.json` exists, a member never starts from an empty base. If it finds no
   checkpoint, it stops with an error. This prevents a replay onto empty state.

## Overlay

The overlay stores the row mutations that apply already builds in `batch::WriteBatch`. It does
not store commands.

- It keeps each apply batch with its sequence: the last index of its group. The materializer
  writes these batches in order.
- For reads, it also keeps ordered maps from `(key, seq)` to `Option<value>`, split into
  **segments**. `None` is a delete. Values are `Bytes`, so the maps share them with the batches.
- A `ViewCheckpoint` entry is not a KV entry, so it ends an apply group. A segment closes at each
  `ViewCheckpoint` entry.
- A base switch releases each segment with its whole range at or below the new base index. A
  group that spans that index stays until a later base covers it. A live view of an older base still
  keeps the released segments that it holds, until the view ends (invariant 4).

**Memory limit.** `--overlay-max-bytes`, default 1 GiB, limits the key and value bytes of the
segments that the overlay holds. The leader checks it only when it admits a new proposal. Over the
limit, new client writes wait before proposal in the write queue. A write that waits 5 s fails with
`ResourceExhausted` "etcdserver: too many requests", and a write that does not fit in the queue
fails with it at once. Membership changes fail at once. `ViewCheckpoint` proposals and lease expiry
are exempt. Apply of committed entries does not wait for this limit. A
wait there could block the very entry that frees the memory. Only the hard limit below pauses
apply.

A member over the limit, leader or follower, frees memory in this order:

1. Switch to the newest checkpoint if it is above the base. This releases the covered segments.
2. If the overlay is still over the hard limit, `2 × --overlay-max-bytes`, pause apply. The
   committed entries stay in the durable log, and Raft continues to persist and acknowledge
   new entries. Reads that wait for apply time out with the existing retryable error.
3. While paused, poll the checkpoint list. Switch out of band to the newest checkpoint above the
   base, including one at or below `applied`, and release the segments it covers. Resume
   apply when the overlay is below `--overlay-max-bytes`. If a checkpoint above `applied` appears,
   [rebase](#rebase) onto it. The poll skips a checkpoint with its row above the delivered
   commit, because the member cannot adopt it yet. A later poll opens it after the commit reaches
   it. A checkpoint name is only a lower bound of its row, so the poll checks the opened row.

Step 2 bounds the overlay during an S3 stall even when the member already has the newest base.
Step 3 does not need the paused `ViewCheckpoint` entries. A paused leader still materializes its
applied batches, so it publishes a checkpoint at or below its own `applied` and then switches to
it. A test stalls S3 on a single voter, recovers S3, and sends no new requests. The voter must
resume. A second run stalls S3 before the first announcement applies, so the out-of-band switch
must release the open segment.

The limit counts only the segments that the overlay holds. The member does not cancel reads or
Watch scans to free memory. Per member, in key and value bytes without map and `Arc` overhead:

- **Held segments:** at most `2 × --overlay-max-bytes`, plus the rows of the apply jobs that
  were queued at the pause check. At most 4 jobs queue. Each has up to 512 KiB of entries, or
  one larger entry.
- **Materializer queue:** it holds the batches of the held segments and shares their `Bytes`.
  It adds only its map entries.
- **Leader `Db` memtable:** it holds the written batches that SlateDB did not flush yet, with
  the same `Bytes`. A flush can free a memtable before a checkpoint publishes it. Before each
  write, SlateDB waits while its estimate of unflushed memory is above `max_unflushed_bytes`,
  1 GiB by default in SlateDB 0.18.1. The materializer then waits, and the overlay grows instead.
- **Released segments that backups keep:** `--overlay-max-bytes` is a cancellation threshold.
  Over it, the oldest backup stream gets a stop signal. Its bytes stay charged until its task
  drops the view. See [Backups](#backups).
- **Released segments that reads keep:** no byte limit and no time limit. A read or a Watch page
  keeps every segment of its view, also the open one. `--view-pin-max` is a storage deadline of
  each read attempt, not of the view. A scan over its row budget keeps the same view while it
  waits to run again, and the next attempt starts a new deadline. These bytes do not pause apply
  or stop proposals.

## Views and reads

A view is `(reader(C), segments, S)`. `reader(C)` is a `DbReader` in
`DbReaderMode::Checkpoint(C)` with `skip_wal_replay = true`. That mode writes no objects and
does not poll (SlateDB `db_reader.rs:53-75`).

- **Point read:** search the segments from newest to oldest for the newest version at or below
  `S`. If none exists, read `reader(C)`.
- **Scan:** merge the segment ranges with the reader scan. An overlay delete hides the reader
  row. The service uses no range deletes, so a key-by-key merge is complete.
- **Pinning:** a view holds `Arc` references to its reader and segments. Apply and base switches
  cannot change it.
  A view exists at each group end of the member, not at every index.
- **Apply reads:** apply evaluates each entry against the view at `applied`. This covers point
  reads, lease revoke scans, Auth scans, and compaction step scans. The group overlay in
  `mvcc.rs` stays on top for writes inside one group.
- **Background planner:** the compaction planner reads a view that `plan_compaction` pins
  when the plan starts. Apply continues meanwhile.
- **Caches:** all readers of a member share one SlateDB `DbCache`, so a base switch keeps cached
  blocks. The writer and all readers of a member also read SSTs through one local disk cache.
  The CLI default is 8 GiB. See [configuration](configuration.md#storage-and-log-memory).

The key index, quota counter, lease table, Auth, alarms, members, and Watch capture keep their
apply-time updates. They do not depend on SlateDB writes.

## Apply

Apply keeps its order, grouping, and replies. Its storage target is the overlay:

1. Evaluate the entry or group against the current view.
2. Add the batch to the overlay and to the materializer queue.
3. Update the derived state and publish the new view.
4. Reply to waiting clients.

The early-reply path (`PublishPuts`) uses the same steps. Replies do not wait for a SlateDB
memtable insert.

`ViewCheckpoint { checkpoint, covers }` is a new entry type. It closes the open segment and
starts a background open of `reader(checkpoint)`. It changes no etcd state and does not advance
the KV revision. The checkpoint covers only entries below this entry, so the member has applied
them.

`covers` is the **coverage**: the leader certifies that the checkpoint is the whole state at each
index from `F` through `covers`. The leader reads `pushed` and the covered index from one
applied state. It sets `covers` to its covered index only when no batch of its own is above
`F`, materialized or not. Otherwise `covers` is `F`. An announcement of the current base only
raises its coverage, so it opens nothing and creates no checkpoint. The coverage belongs to the
checkpoint ID. Another checkpoint at the same `F`, such as a Defragment output, does not get it.

In shared mode an entry that changes no state writes **no batch**. This covers empty entries and
`ViewCheckpoint`. A `meta/applied` write would make the memtable dirty, and the age flush
would then publish a checkpoint for it. Each announcement would cause the next one on an idle
cluster. `applied` still advances in memory, and `F` stays the index of the last state change.

The overlay therefore keeps two positions. `pushed` is the index of the newest batch. The
**covered index** is the applied index through which the stored batches are the whole state.
An entry without a batch advances only the covered index. A view and a base switch use the
covered index. The materializer and the publication targets use `pushed`.

Members group entries in different ways. One member can store a batch at 2 for a Put at 1 and a
failed update at 2. Another member stores a batch at 1 and none at 2. Both states at 2 are
equal, so either member can use a checkpoint of the other.

## Determinism

Two inputs to apply could differ by member. With a shared base, a member's view would change
when its base switches. Shared mode removes both inputs:

- **Quota.** The cluster claim stores the quota, and every member reads it from there.
- **Membership.** Only a `SeedMembers` entry and configuration changes write `etcd/members`.
  The bootstrap membership of each member stays in memory. A restore writes the row once in
  the shared database. The cluster claim compares only the voter IDs.

DST must compare every member's view with one reference state to catch any other input.

## Leader: materializer

The materializer runs only on the leader that holds the writer epoch.

1. Read `last = manifest.last_l0_seq` after the writer opens.
2. Wait until `applied >= last`. The entries up to `last` are committed, so apply reaches `last`.
3. For each overlay batch with `seq > last`, in order, call `db.write_with_options(batch,
   seqnum = seq)`. A batch that spans `last` is written whole. Its values are final, so the
   result is correct (invariant 1).
4. Repeat step 3 as apply adds batches.

The task waits past its own position, the higher of `last` and the last released index, not
past `last_l0_seq`. A released batch is in the base, so the task skips it and sleeps until a
later batch arrives. The physical sequence stays where the writes left it, and publications
take their checkpoint row from it.

The materializer may lag apply. The overlay keeps the lagging batches (invariant 4).
A materializer error closes the writer and starts the recovery in
[Leader change](#leader-change-and-fencing).

## Leader: checkpoint publisher

The publisher makes one checkpoint for each flush. The flush rate therefore sets the checkpoint
rate.

1. Flush when the oldest unflushed batch is older than `--view-max-age` (default 10 s). SlateDB
   also flushes on its own when a memtable reaches `l0_sst_size_bytes` (64 MiB). While a
   checkpoint is being published, later flushes join the next publication.
2. When `last_l0_seq` advances, call `create_checkpoint(Durable)` with the name
   `view-<last_l0_seq>`, zero-padded to 20 digits. `Durable` does not force another flush.
3. When the call returns, read `F` from the checkpoint's own `meta/applied`. Do not use the
   `last_l0_seq` read in step 2. A pending L0 commit can land first and raise the real `F`
   (`manifest_writer.rs:401-468`).
4. Propose `ViewCheckpoint { checkpoint }`.
5. Also publish after each configuration change, so a checkpoint holds each new membership.

The publisher acts only on progress that a state change made. No-op entries write no batch,
so they never start a flush or a checkpoint. A test writes once and then waits several age
intervals. It must see exactly one checkpoint and one announcement.

An idle cluster makes no new checkpoints. Light writes make one each `--view-max-age`. Heavy
writes make one for each 64 MiB memtable. A checkpoint costs one manifest write and one small
Raft entry.

A new writer, and each explicit publication request, announces the newest checkpoint again when
no applied announcement or base covers it. A writer that stopped after a checkpoint and before
its announcement committed leaves such a checkpoint. Raft can also drop an announcement
proposal, for example during a leader transfer. The writer then announces the checkpoint again
after a backoff from 100 ms to 2 s, also on an idle cluster. A failed check of the checkpoint
list is also tried again. After Raft takes a proposal, the writer checks again after 2 s. It
does not announce a checkpoint again when the leader applied its announcement, or when its index
is at or below the leader's base.

`--view-max-age` is the main trade-off. A shorter age reduces overlay memory and log retention.
It also makes smaller L0 SSTs and more compaction.

Each batch also writes `meta/applied-term`, the term of its last entry. A checkpoint is
therefore self-describing. Its `meta/applied`, `meta/applied-term`, and `etcd/members` give the
index, term, and ConfState that a Raft snapshot record needs. Take the ConfState from
`etcd/members` in the checkpoint, not from the member's current configuration. The publisher
refuses to announce a checkpoint without `etcd/members`, and install rejects one.

## Checkpoint retention

Checkpoints have **no lifetime**. Only explicit deletion removes them. An idle cluster and a
cluster with no leader therefore keep their checkpoints.

`--view-retention` selects the deletion. The default, `fenced`, follows the rules below. `off`
deletes no checkpoint, so storage grows until a manual cleanup.

- Every 50 ticks (5 s), each member reports the checkpoints that it pins: each checkpoint under
  a live view, and the checkpoint of its Raft snapshot record. A follower sends the report,
  `ViewAck`, as an HTTP POST to the peer route `/raft/view-ack`. It does not use the Raft stream.
  The leader records its own report in memory. A long read or Watch scan on an old view
  therefore keeps its checkpoint.
- A new report of a member replaces its previous report. The leader keeps only the latest report
  of each member. If a member reports X and then only Y, the next pass can delete X, also within
  10 minutes of the report of X.
- `--view-pin-max` (default 5 minutes) is a storage deadline of each read attempt, not a limit
  of the view. After it, the attempt fails with a retryable error, and a Watch stream resumes
  from its last delivered revision on a new view. A scan over its row budget keeps the same
  view, with its base and segments, while it waits to run again. The next attempt starts a new
  deadline. A native backup has no deadline. See [Backups](#backups).
- After each announcement, the publisher keeps the two newest checkpoints, each checkpoint at or
  above the oldest one that a live view of the leader pins, and each checkpoint in the latest
  report of a member when that report is less than 10 minutes old. It deletes the rest. A new
  writer deletes nothing for 10 s after its open, so each member can report twice.
- A member whose latest report is 10 minutes old loses this protection. It can then hit a missing
  SST and [rebase](#rebase).
- Before each deletion, the publisher reads the manifest and checks that it still holds the
  writer epoch. A deposed leader can still race this check (invariant 2). Its worst result is a
  rebase on a lagging member.
- `list_checkpoints` matches names exactly (`admin.rs:262-290`). The publisher lists all
  checkpoints and filters the `view-` prefix itself. It never deletes the compactor's
  checkpoints.

## Backups

A native backup (`Maintenance.Snapshot`) streams the image of one view. It creates no checkpoint.

1. Apply pins the view at the covered index: the base and the overlay segments. It reads the
   revision and the membership in memory. It then returns the stream at once.
2. A task reads the view twice. The first pass counts the rows and checks that each row has at
   most 64 MiB, before the first message. The second pass sends the rows in 64 KiB messages.
3. The task reads the base through a reader of its own, without the member cache and with the
   bounded retries of the member's database. A missing SST ends the stream with Unavailable.
4. The pinned base keeps its checkpoint in `ViewAck`, so retention keeps it.

The image holds the same bytes as the image of the pinned view in memory, plus its digest. It
leaves out the derived rows and the cluster quota row, and it ends with the padded membership row.

A backup view is exempt from `--view-pin-max`, because a large image streams for longer. Instead,
the stream ends with Unavailable when the client takes no message for 60 s. The first pass does
not count as idle time.

A slow backup keeps the segments that later base switches release. Each member bounds this:

- At most 4 backups stream at one time.
- A segment counts against `--overlay-max-bytes` only after the overlay released it, at a base
  switch or a rebase. The overlay already counts the other segments. So a backup of a full
  overlay, as when the writer is down, can start. A segment that several backups keep counts once.
- A new backup fails with ResourceExhausted at 4 streams or while the count is above the limit.
  Retry it later.
- When released segments raise the count above the limit, the oldest backup ends with
  Unavailable (`backup too slow`). It ends also when its client has unread messages, and the
  client reads the error first. It keeps its place and its count until its task drops the view,
  so later checks end no other backup for the same bytes.
- The member keeps these limits across a base adoption, a rebase, and a snapshot install.
- This budget does not change the write admission of the leader.

The merge of a view searches the segments from the oldest to the newest. A newer segment
replaces an equal key. So a scan skips each key of the open segment above its sequence once.
Scans and backups yield to the runtime every few hundred steps, also in a long run of deletes.

## Base switch

1. Apply `ViewCheckpoint(C)`. Close the segment. Start `DbReader::open(Checkpoint(C))` in the
   background. Apply continues.
2. When the reader is open, read `F(C)`. Then warm the cache for at most 500 ms. See
   [Base cache warm](#base-cache-warm).
3. The switch waits until the covered index reaches `F(C)`. The new base index is
   `min(covers, covered)`. If it is not above the current base index, close the reader and stop
   (invariant 6).
4. Publish later views as `(reader(C), segments above the base index)`. Report `C` in `ViewAck`.
5. When no view uses the old reader, close it and release the segments at or below the base
   index.
6. Write a Raft snapshot record for `C` at the base index, with the Raft term there, and allow
   log truncation through it (invariant 5).

A member can release a batch above `F(C)`. The batch holds only rows that `C` already holds, so
a new leader's materializer can skip it. `last_l0_seq` is at or above `F(C)`, but it can be
below the released batch.

A member opens announced checkpoints one at a time. A started open runs to its end, so the base
advances under a steady stream of announcements. Only the newest announced checkpoint waits for
the next open. A failed open does not change the current base. The member keeps its view and
overlay. It tries again after a backoff from 100 ms to 2 s, also when it is idle, unless a newer
checkpoint waits.

### Base cache warm

The leader caches SST indexes, filters, and `etcd/current/` blocks when it flushes an L0 SST.
SlateDB also caches the index and filters of compaction output. A follower writes no SST, so
every first read of a block in a new base was an S3 GET.

A member therefore loads the same entries with `DbReader::warm_sst` when it adopts an announced
base, before the switch. L0 SSTs get indexes, filters, and `etcd/current/` blocks. Sorted run SSTs
get indexes and filters. The cost is one GET per contiguous range of current-row blocks in each
new L0 SST, on each member. These rules apply:

- The warm stops after 500 ms, and the member then switches. A slow store cannot hold back a
  usable base while the overlay grows.
- An SST counts as warm only after all its entries loaded. A failed or stopped warm leaves the SST
  for the next base.
- The set of warm SSTs keeps only SSTs of live bases, so it does not grow with each flush.
- A publication, a snapshot receipt, a restart, and a manual apply such as DST open a base with no
  warm. They do not wait for SST reads.

On three members with MinIO and 100,000 keys of 256 B, the warm raised linearizable random
reads from 11,300 to 29,400 ops/s. Each follower downloads about the current-row bytes of every
write once. The GET count does not change. A Defragment or another compaction still leaves cold
compaction output.

## Rebase

A member rebases when an apply read finds a missing SST. See [Read faults](#read-faults). A
storage error in apply does not stop the node. A paused member over the overlay limit adopts an
opened base instead of a rebase. See the memory limit in [Overlay](#overlay).

1. Keep the entries that the job applied, with their replies. Publish no view until the rebase
   ends.
2. Open the newest `view-` checkpoint `C` with `F(C)` from the base index to `applied`. Skip a
   checkpoint that is gone.
3. [Install](#install) `C` as a local rebuild, and replay the local log to `applied`.
4. Apply the rest of the job again.

A rebase rescans the live data. It is the cost of losing a base, not of a leader change. The
log can start above the newest checkpoint row. If no newer checkpoint reaches the base index,
the rebase opens the current base again at its base index, with the log term there. If the base
checkpoint is gone, it takes a checkpoint in the same range as a restart does.

The base index never goes down (invariant 6). So a rebase does not use a checkpoint below the
base index, also when the base is gone and only an older checkpoint is left. A rebase does not
adopt a checkpoint above `applied` either. When no checkpoint is in the range, the rebase fails
with a missing object and changes nothing. A missing object or corrupt data in a rebase holds
apply on the next entry, as for an install. A held follower asks its leader for a snapshot, and
the install of that snapshot adopts a base above the held entry. A transient error runs the
rebase again after the backoff.

## Log truncation and Raft snapshots

- A member never flushes. It truncates through `F` of its base after step 5 of the switch.
  The existing `snapshot_every` and `snapshot_min_bytes` rules still choose when. An automatic
  truncation on the leader also waits while a follower is below `F` by at most `snapshot_every`
  entries. That follower then catches up from the log. A snapshot would make it load the whole
  key index from the checkpoint again. The wait ends when `F` is more than two `snapshot_every`
  intervals above the last record, so a follower near `F` can still get a snapshot. A follower
  further behind, a new member with no entry, or a membership checkpoint does not wait.
- The Raft snapshot data becomes descriptor format 6: `{ checkpoint }`. The record metadata holds
  the index, term, and ConfState from the checkpoint. `Storage::snapshot` returns the newest
  checkpoint at once. It builds no image.
- **Receive:** the HTTP handler opens `reader(C)` before it steps `MsgSnapshot` into Raft. A
  failed open fails the request, and Raft retries. The install takes the reader and keeps it
  across its tries. It drops the reader when it succeeds, when Raft accepts a newer snapshot, or
  at a stop. A later receipt does not replace it, also one of a stale snapshot that Raft then
  rejects. The member reports `C` in `ViewAck`.
- The record index can be above `F(C)`. The record keeps the two apart: the checkpoint gives `F`
  and its term, and the record metadata gives the index and the term there. Install loads the
  state at `F`, so the counter and term rows match. It then raises the applied index, the
  covered index, and the term to the record values.
- **Demand:** Raft can ask the leader for a snapshot at a follower's last index. A guarded member
  does this, and on an idle cluster no batch follows the leader's base. A follower's manual
  checkpoint can also need a base above the leader's base index, because the follower grouped
  its entries in another way. At each tick the leader serves the highest such index that no
  durable record reaches:
  1. If its base index reaches the demand, it does nothing. The snapshot record follows the base.
  2. It reads the base, then the position. If an unreleased batch is above the base row, it asks
     for a publication and waits for that checkpoint. A batch that a base released holds no
     change above that base row, so it does not count. While the demand waits, the leader also
     offers each checkpoint that it announces to its own base switch, with the coverage of the
     announcement, before the entry commits. The checkpoint is durable and holds the state
     through its row, so the switch needs no commit, as in step 3. The publisher keeps the base
     of the checkpoint live until the node handles the announcement. An announcement again
     opens the checkpoint. A row above the covered index of the leader needs an adopt, so that
     checkpoint waits for its announcement. This can happen after a leader change, when the old
     writer left batches in the shared `Db` that the new leader did not apply yet.
  3. Otherwise it announces the same checkpoint again with its covered index. This needs no new
     checkpoint. The entry raises the base index of every member. The applied state of the
     leader already shows the coverage, so the leader offers its base with it when it proposes
     the entry, as the apply of the entry does later. The leader then records the base at the
     new index with the Raft term there, before the entry commits. Raft on a follower that waits
     for a snapshot appends no entry. When the entry needs the acknowledgement of that follower
     to commit, as in a bare majority, the record must come first (#156).
  One announcement serves a demand at a time, and the leader sends it again only after 20 ticks
  without an apply. The announcement entry does not raise the demand, so an idle cluster stops
  appending.
- **Stale requests:** raft-rs keeps a follower's pending request across a term change, and the
  follower sends the same index to each leader. That index can name a suffix that the new
  leader replaced. So the leader serves `min(request, last)`, with its last log index, and it
  pins that target for the peer at its first request. Raft repeats the original index at each
  retry, and the pin holds, so the announcement entries do not move the target. Raft accepts a
  snapshot at or above the follower's commit index, which the leader's log holds, and that
  clears the follower's request. The pin ends when the peer gets a snapshot, or at a term
  change. A follower can get a snapshot at its own record index. It then stores nothing,
  because its log ends there.
- **Coverage:** a record above its checkpoint row holds the row after its encoded fields. Each
  member sends a random ID of its process with its peer frames and its `ViewAck`.
  - The leader certifies above a row without a check of the other members.
  - A snapshot above its row goes to its own route, `/raft/covered`, with the process of the
    last peer frame of the receiver. Another process answers 409 before Raft sees the snapshot,
    and Raft sends the snapshot again later.
- **Record checkpoint:** only a live base pins its checkpoint. After the base moves, retention
  can delete the checkpoint that the record names, and a restart or a rebase then uses another
  checkpoint. The log cache does not send a record that names a checkpoint other than the base,
  at any index. A member with an empty base, such as a new member before its install, sends no
  view record. The leader records the base instead, so a peer never gets a checkpoint that it
  cannot open. The log cache knows the base when the node opens, so a request before the first
  tick also follows this rule.
- **Base below the record:** Raft can store a received record at or below the applied index.
  Apply then installs nothing, so the base can stay below the record. Apply offers the received
  checkpoint as the base, as an install that applied past it does. That offer can fail, for
  example when the checkpoint cannot open. While the base is below the record, no checkpoint
  job starts, because no record at the base can replace the record. The leader takes the
  record index as a demand: it certifies its base through it, or publishes first. The next
  image then records the base. This costs one announcement, or one publication when a batch is
  above the row, also when no peer wants a snapshot.
  - A leader with an empty base gets a base from its writer at open, with no client write. The
    writer publishes a first checkpoint when the shared database has writes above the newest
    checkpoint. Otherwise it announces the newest checkpoint, which this member did not open.
  - A member does not campaign or take a leadership transfer from the time Raft accepts a
    snapshot until apply installs it, but it still votes. At a campaign Raft scans the
    unapplied entries from its applied index, which is below the start of the log, and that
    scan stops the process. The window covers the snapshot that Raft holds, the one that the
    log cache staged, and the stored one that waits for apply.
  - This guard has no time limit, because a campaign in the window stops the process. If the
    only live member with a current log is in the window, the cluster has no leader until its
    checkpoint open ends. Before this guard, that member stopped at its first campaign.

## Install

Install sets a member's base to checkpoint `C` and drops its overlay. It has two forms. They
differ in whether the Raft log changes.

**Common steps:**

1. Build the derived state from `reader(C)`, as `StateMachine::open_at` does for a reader. It
   invalidates the Watch capture and clears the compaction plan.
2. Load the quota counters from `meta/logical-size`, which each batch writes with the apply
   marker, so install does not scan every `etcd/` row. A base without a counter row that
   matches its apply marker makes install count the rows once (`state/maintenance.rs`).

**Local rebuild, `F(C) <= applied`.** Rebase and restart use this form. The Raft log does not
change.

- Set the state to `F(C)` and replay the local log from `F(C) + 1` to the old `applied`.
- Hold reads and Watch behind a barrier until the replay reaches the old `applied`. The barrier
  keeps a client from seeing state older than a result it already has.
- Watch capture drops the replayed events at or below the last published revision, so no stream
  gets an event twice.

**Adopt ahead of the log, `F(C) > applied`.** A received Raft snapshot, a paused member, and a
restart with a short log use this form. It follows the Raft snapshot restore rules:

- If the local log holds an entry at `F(C)` with the checkpoint term, keep the entries after it
  and keep the local commit index when it is higher. Then replay through that commit index.
- If the term at `F(C)` differs and `F(C)` is above the local commit index, discard the whole log.
  An entry above a mismatched `F(C)` can come from a deposed term and has lost its prefix.
- If the term differs and `F(C)` is at or below the local commit index, two committed prefixes
  disagree. Stop recovery with an error.
- Persist the snapshot record, its ConfState, the new commit index `max(commit, F(C))`, and the
  log change in one synced raft-engine batch. A crash leaves either the old log or the new
  boundary.
- `F(C)` is committed, because only committed entries reach the shared `Db`.

A test crashes the member right after the adopt batch and then forces an election. The member
must not vote with, or replicate, a discarded entry. A second test adopts checkpoint 100 with
`applied = 90` and commit 110, crashes, and checks that 101–110 are still committed on restart.

`KeyIndex::load` reads current rows with their values. Install time therefore grows with the
live data size. It does not grow with history or SST count.

## Leader change and fencing

**Become leader at term `t`:**

1. Apply continues into the overlay. Reads and replies continue.
2. Open the writable `Db` on `shared/state`, with its clock at the stored floor. The open
   increments the writer epoch, which fences the old writer (SlateDB `manifest/store.rs:36-51`).
3. When the open completes, check that the member is still the leader at term `t`. If not,
   close the `Db`.
4. Raise the writer clock to the floor of the opened manifest: the latest of its
   `last_l0_clock_tick`, the time of its newest L0 SST ID, and the time of the newest compaction
   job ID. See [Clocks](#clocks).
5. Start the materializer and the publisher.

Client writes do not wait for steps 2–4. Proposals commit to the log and apply to the overlay at
once. A slow S3 open grows the overlay until the memory limits apply. The failover test in
[Tests](#tests) must confirm that the first write succeeds after one election.

**What the old leader can still do after the fence:**

- It can insert into its own memtable and upload an L0 SST. The SST is an orphan, because the
  old leader cannot commit a manifest (manifest IDs use CAS). GC removes the orphan later.
- If its manifest write lands before the fence, the new writer inherits that L0. Then
  `last_l0_seq` can be above the new leader's `applied`. Step 2 of the materializer waits for
  that. The entries are committed, so apply reaches them.
- A `ViewCheckpoint` that it proposed can still commit. Its checkpoint is a valid durable state,
  and the base switch ignores it if it is not newer (invariant 6).

**Fenced while still the leader:** two quick elections can fence a current leader. The open for
term `t + 1` can complete after the open for term `t + 2`. A `Fenced` error is then expected,
not a storage failure. If the member is still the leader, it opens the `Db` again and restarts
the materializer from the new `last_l0_seq`. The overlay covers everything above the base, and
`last_l0_seq` is at or above every published checkpoint, so the overlay covers what the
materializer needs. Other writer errors close the writer, and the member stays. An invariant
error also stops the member. See [Writer faults](#writer-faults).

**Step down:** stop the publisher, stop the materializer, and close the `Db` without a flush.
The member already has a view, so it changes nothing else. Leader transfer first flushes and
publishes one checkpoint. This makes the overlays on all members smaller.

The compactor and GC run inside the writer `Db`. The new writer's compactor takes a new
compactor epoch, which fences the old compactor. GC has no epoch. The old process closes its GC
when it closes the `Db`.

## Clocks

Shared state makes SlateDB use clocks from several hosts. SlateDB reads the writer clock in
these places:

- **Write tick:** a writer starts its monotonic clock at the manifest's `last_l0_clock_tick`
  (`db.rs:150-153`). Each batch gets the next tick (`batch_write.rs:204`). If the new leader's
  clock is behind, each write sleeps up to 10 s and then fails with `InvalidClockTick`
  (`clock.rs:53-83`).
- **SST IDs:** SST IDs are ULIDs with a time from the clock: L0 SSTs at a flush
  (`memtable_flusher/tracker.rs:425-437`) and compaction outputs
  (`compactor_executor.rs:797,856`). A new L0 SST whose ID time is below the newest L0 SST ID
  fails the manifest update (`manifest/invariants.rs:51-83`).
- **Compaction jobs:** a job ID is a ULID too. SlateDB refuses a new job below the newest job
  ID, and an output SST below its job ID (`compactions_store/invariants.rs:12-50`). A refused
  job of the embedded compactor fails its task, and that closes the whole writer `Db`
  (`dispatcher.rs`, `TaskMonitor::run`). So a Defragment submits its job with the clock of the
  writer.
- **Background work:** checkpoint times (`manifest/store.rs:160-175`), GC
  (`garbage_collector.rs:418-450`), and the compactor read the time. GC compares SST ID times
  with its own clock. Its guards are the newest L0 and the compaction low watermark
  (`compacted_gc.rs:200-232`). Retries, polls, and tickers sleep on the clock.

So a leader with a fast clock wrote ticks and SST IDs in the future. Each later leader with a
correct clock was behind them, and SlateDB refused its writes.

**Rule.** The writer clock of a leader is `max(last, local clock)`, in `node/shared/clock.rs`.
`last` starts at the floor of the stored state: the latest of `last_l0_clock_tick`, the time of
the newest L0 SST ID, and the time of the newest compaction job ID. The writer reads the floor
before its open and raises `last` to the floor of the opened manifest after it. So the clock
never goes back, and each SlateDB check passes: each one refuses only a time below a stored
one. A leader whose clock is behind writes at once. Its clock stands still at `last` until the
local clock passes it. `/status` shows the lag at the writer open as `clock.behind_ms`.

Three writers can still add a job record after the floor read: the compactor of the old writer,
which only the new compactor fences, the new compactor, and a Defragment that a submission
already started. SlateDB checks no writer epoch at a submission. A Defragment checks the term of
its writer before each submission. When a late job stands above the clock, SlateDB refuses the
next ID and closes the `Db`. The writer recognises that refusal and opens again at once in the
same term, above the job. This costs one reopen and no fault. After three such reopens in a row
without a publication, the next refusal is a clock fault.

**Cost.** Nothing stops a leader with a fast clock from moving the stored time ahead. It stays
ahead until real time passes it. Until then, SlateDB's age limits are short by that amount: the
5-minute grace of old manifests and compaction records, the 15-minute lifetime of compactor
checkpoints that protect input SSTs, and the 10-minute lifetime of reader checkpoints. `view-`
checkpoints have no lifetime, so follower reads keep their data. A manifest read retries when GC
deletes the listed object. The test `node::shared::fault::clock_skew_tests` makes a member one
hour and two minutes fast while a compaction runs. A follower read holds at an SST read. The
fast writer's GC removes a checkpoint that is live in real time, and a member with a correct
clock leads again. No acknowledged write is lost, the read returns the exact rows, and writes
resume. Members need synchronized clocks, for example with NTP.

Each gate belongs to the term of its open. When the member stands down or a new term starts, the
gate stays at `last`, and no batch goes on. So a flush or a compaction that a stopped writer
still runs takes no later time. Sleeps and tickers keep SlateDB's default clock, which follows
the monotonic clock.

**Bootstrap boundary.** A snapshot restore writes its rows before Raft runs
(`state/shared/restore.rs`, `own`). That writer uses SlateDB's default clock. The restore logs
the tick of its checkpoint with the local time. A restore host clock far ahead moves the stored
time ahead as a fast leader does. Check the clock of the restore host before a restore.

All members must run the same binary version. Mixed binary versions are not supported.

## Restart

Restart first selects a checkpoint and then recovers the index.

1. **Newest checkpoint.** Open the newest `view-` checkpoint that holds `etcd/members`. Skip a
   checkpoint that is gone. A joining member with an empty log does not use it. It starts from
   an empty base and waits for Raft: entries from index 1 or a snapshot. Any other member stops
   with an error when no checkpoint exists and `bootstrap.json` exists.
2. **Record checkpoint.** The local Raft snapshot record counts only when its index is above the
   row of that checkpoint. Such a record has certified coverage.
   - If the record names the same checkpoint, the member keeps it.
   - If the record names another checkpoint, the member opens the record checkpoint by its ID,
     because a Defragment can add a newer one at the same row. If retention deleted it, the
     member takes the newest checkpoint whose own row, read from the checkpoint, is between the
     record row and the record index. No entry in that range changed state, so that checkpoint
     holds the same state. A record without a row, or no such checkpoint, stops the start with
     an error that says how to recover.

   Each search skips a checkpoint only when it is gone: deleted, its manifest or an SST missing,
   or deleted now by retention. Any other error stops the start.
3. **Index.** Load the state at the checkpoint row `F`. With a record from step 2, raise the
   base index, the applied index, and the term to the record index and term (`extend_base`).
   This runs before the log check, because the log starts after the record index.
4. [Install](#install) the base. If the local log ends below the base index or its term there
   differs, this is an adopt. Otherwise it is a local rebuild with nothing to replay yet.
5. Replay committed log entries above the base index into the overlay. This is the current
   replay path with the overlay as its target.

## Operations

The [operator guide](shared-state-guide.md#operations) lists the behavior of each operation.

## Failure cases

| Case | Result |
| --- | --- |
| Leader crashes with unflushed batches | The new leader materializes them from its overlay |
| Old leader is partitioned | It cannot commit L0 changes. Its uploads are orphans |
| S3 is slow or down | New writes wait up to 5 s at the soft limit. Apply pauses at the hard limit |
| The leader's own path to S3 fails | Leadership moves once to a healthy voter, which publishes |
| Writes fail for all members | The writer retries with a capped backoff. Reads continue |
| Writes fail for a long time | Writes time out at the soft limit. Apply pauses at the hard limit |
| The writer finds data that it cannot use | The writer halts, and leadership moves once |
| A client read meets a storage error | Only that request fails. See [Read faults](#read-faults) |
| A client read meets a transient error | The request fails with `Unavailable` |
| A client read meets corrupt data | The request fails with `DataLoss`. The counter goes up |
| An apply read meets a transient error | Apply pauses and runs the entry again |
| An apply read meets corrupt data | Apply holds on the entry. Earlier state stays readable |
| All members hold on one corrupt shared row | Restore an earlier backup. Old state stays readable |
| A voter's apply holds | It is never a handoff target. A held leader hands over after 30 s |
| An invariant of the member fails | The member stops |
| A member stops reporting its base | `fenced` retention can delete its base. It rebases |
| A checkpoint open fails | The member keeps its base and tries the next checkpoint |
| No writes for a long time | Checkpoints have no lifetime, so all bases stay valid |
| No leader for a long time | No process deletes anything |
| All members restart | Each member installs its base and replays its log |
| Writer opens in reverse term order | The current leader is fenced, then it opens again |
| New leader's clock is behind | The writer writes at the stored time. `clock.behind_ms` shows it |
| Leader's clock is ahead of the other voters | The stored time moves ahead until real time passes |
| The shared `Db` is lost or corrupted | All members lose state together. Restore from a backup |

### Read faults

A storage error of a client read never stops the member. Range, Watch, HashKV, the local
serializable read, and the diagnostic reads use one rule, which the writer rule below extends.

- **Transient:** SlateDB `Unavailable` or a closed database, an object store error from a call
  outside SlateDB, or a store call past its deadline. The request fails with `Unavailable`, and
  the client retries.
- **Missing:** a `Data` error with a missing object below it, the open of a deleted checkpoint,
  or a read that held its view past `--view-pin-max`. The request fails with `Unavailable`. The
  retry reads a newer view.
- **Corrupt:** any other SlateDB kind, or a stored row that does not decode. The request fails
  with `DataLoss`. The member logs an error and counts it in `slatedb_etcd_read_corrupt_total`.

Apply reads too. A read that fails is no result of an entry, because each member must reach the
same result. A transient error leaves the entry unapplied. Apply keeps the entries that it
applied before the error, with their replies, membership changes, and lease commands. It runs
the rest again after 100 ms, and the wait doubles up to 5 s. A missing object rebases the state
at the applied index first. A shutdown ends the retry at once. A membership change takes effect
only after its batch is stored. Base readers stop after the retries of the member database, so
a read fails instead of waiting forever. Only invariant errors stop the member.

Corrupt stored data holds apply on its entry. The member logs an error, sets
`slatedb_etcd_apply_held`, and reports the entry and the reason in `apply_paused` of `/status`.
It checks the entry again every 30 s. It stays up and serves reads of its earlier state:

- A linearizable read whose read index is above the applied index fails at once with
  `Unavailable` and the reason of the hold.
- A serializable read with no fence serves the last applied view. The local fast path stays
  closed while an acknowledged early Put is ahead of apply, and a forwarded write still waits
  for its revision on this member.

A held follower asks its leader for a snapshot. The leader serves it with a base above the held
entry, as for any snapshot request. When Raft accepts a snapshot that covers a waiting entry, the
waiting job ends with the entries that it applied. Their replies go out once, and queued jobs
below the snapshot are dropped. Raft already took the ConfState of the snapshot, so the
membership changes of those entries do not reach Raft again. The install then skips the held
entry. `slatedb_etcd_apply_held_entries` counts the log entries above the held entry. Above
100,000 the member logs an alarm, because the log cannot shrink. After Raft accepts a snapshot,
apply starts no other job until the snapshot record is stored and the install runs.

A rebase, the adoption of an opened base, and a snapshot install load the new base and check
it first: the Auth store, the leases, the counters, and the members row. Only then does the
member drop its overlay and its materializer queue. A failed read leaves the state as it was,
and apply runs the step again after the same backoff. A row of the new base that does not
decode or contradicts another row is corrupt data. A missing object or corrupt data in the base
of an install holds apply, as corrupt data in an entry does, and a newer snapshot ends the hold.
An adoption instead drops such a base and keeps its current base and overlay. The member logs
the first failure of each checkpoint, counts corrupt data in `slatedb_etcd_read_corrupt_total`,
and reports the checkpoint in `shared_state.writer.rejected_base` of `/status`. The next poll
tries the newest checkpoint with its row at or below the delivered commit again. The report ends
with the pause, after an adoption or an install.

A rebase replay that fails leaves the state below the end of the applied prefix of its job. If a
snapshot then ends the job, the job reports that end and no state. The entries that the node
queued behind it end early and report the same index. The node starts no other job until the
install, so a state read such as Status, HashKV, or a backup waits in its queue until then.

A Checkpoint job reads the base membership for the ConfState of its Raft snapshot record. A
storage error there fails only that checkpoint. The member keeps its record, and the next
checkpoint starts after 1 s. Apply runs other jobs meanwhile.

An early Put reply evaluates its entries before the state write, and they can be uncommitted. A
storage error there does not retry, because a new leader can replace the entries. Early replies
stop until apply passes those entries, and the entries apply on the committed path above.

A Watch page that fails for a transient or missing object runs again on a new view. Each
watcher resumes at its own next revision, so no revision is lost. The first retry runs at once,
and later retries in a row wait from 100 ms up to 5 s. A corrupt page ends the stream with
`DataLoss`. The stream reads one catch-up page at a time between its other work. So a Cancel
or a closed client still ends the work while the store fails. A client that only closes its
request side keeps the watch, and gets its events once the store recovers.

A progress request follows etcd in one case: a watcher of the stream that asked for a start
revision above the current revision drops it, with no reply. A watcher with no start revision
does not. etcd also drops a request while a watcher catches up. This member instead keeps such
a request when the events through its revision exist but a failing store delays them. The reply
then follows those events, so a client need not ask again. Until the reply, the stream takes no
feed batch, so no later event goes before it.

A client applies the reply to each watch that it knows. So the creates and progress requests that
come while a reply waits wait in one queue, and they run in request order after it. A later
progress request thus takes its revision after each earlier create reply. A create gets its
decision when it comes: an empty range, an ID that a live or waiting watch holds, or the watch
limit fails it. That decision stays, also when a later Cancel ends the watch with its ID. A
Cancel takes effect and gets its reply at once, and it can end a waiting create with its own ID.
That create then gets only the Canceled reply. etcd sends Created first, so a client that picks
its own watch IDs must not wait for Created after it cancels a create. The Go client lets the
server pick IDs. A Cancel that ends a waiting create also folds the progress requests on its two
sides. Progress requests next to each other in the queue fold into one.

Each create also waits for an apply barrier, so it observes every Put that the member answered
before it. The stream keeps reading requests during the barrier: creates and progress requests
that come meanwhile queue behind it, and the creates at the front of the queue share the next
barrier. A Cancel of the last create of a barrier ends that barrier. After the client closes its
side, the stream answers the requests that it read and keeps serving its watches, feed events
and storage catch-up alike, as etcd does, until the client stops reading. At most 16,384
creates, or 4 MiB of create requests, wait in a barrier or in the queue. One more ends the
stream with `Unavailable`, and the client resumes its watches on a new stream.

A reader task takes each stream's requests as they arrive, up to 1 MiB ahead of the stream, so
they do not wait in the HTTP/2 buffers. HTTP/2 connections use a 16 MiB window. The h2 library
closes a connection whose unread small DATA frames cost more than half of that window, about
38,000 tiny frames; the reader keeps far fewer unread. A client that floods more small frames
than that while the server cannot read, for example on many streams of one connection at once,
can still lose the connection; etcd has no such limit.

### Writer faults

The leader classifies each writer error. The outer SlateDB error kind decides.

- **Fence or lost manifest race:** the writer opens again at once.
- **Storage fault:** SlateDB `Unavailable`, or an object store error from a call outside SlateDB.
  The writer opens again after 1 s. The wait doubles up to 30 s.
- **Data fault:** any other SlateDB kind, also a `Data` error with a missing object below it. A
  stored object of the shared state that does not decode is a data fault too: an applied row, a
  bootstrap claim, or a bootstrap marker. Each later leader can meet it. The writer halts, and
  the wait starts at 30 s and doubles up to 5 minutes.
- **Invariant error:** an error with no SlateDB or object store cause, about this member's own
  state. The member's applied state is in doubt, so the member stops.

Only a checkpoint that the writer creates and announces starts a new count of faults. It counts
also when Raft drops the announcement, because the checkpoint proves the storage path. An idle
cluster keeps its count until its next write publishes.

A new writer fences the failed one. It starts at `last_l0_seq` and writes the overlay batches
again, as after a leader change. A publication request and a Defragment republish stay until a
checkpoint serves them. A `Db` that SlateDB closes after a failed background flush ends the
writer also on an idle member. Apply, replies, and reads continue during the fault. A retention
error only skips that round of retention.

The task does not wait for the close of a failed writer. A close joins the SST uploads, so it
runs in the background until its I/O ends. At most one such close is pending: a newer one
aborts the older one, whose writer later epochs fenced. A shutdown waits for it at most 5 s. A
backend whose calls hang forever with no error can keep old SlateDB workers, because the fence
cannot end a pending put. See [S3 retry limits](remote-storage.md#credentials-and-retries).

Due storage work that makes no durable progress for 30 s also counts. Each step of the writer
task has its own timer: the read of the bootstrap marker and claim, the open, the first reads
of the publisher, a flush, a checkpoint, and its read back. A step that ends restarts the timer
for the next one. A failure or a restart stops the timer until the next try starts its I/O, so
a long backoff is no stall. A fenced or racing open keeps the timer of the open across its
retries until an open succeeds, because fences are no durable progress. One fence just before
the limit can thus make the next try of that open stall early.

Without a running step, the timer starts when a flush reaches its age limit, or when a manual
checkpoint, a snapshot, or a Defragment requests a publication. A request keeps its wait until a
publication covers it. A pass that covers no request keeps the wait, also one that finds no
new checkpoint. A Defragment republish has its own wait, so a republish does not end the wait
of a request. The check for a stranded checkpoint that could serve the request counts against
it. After a failed check, the request retries at the backoff of the check. Each new writer
starts the wait again, so it has a whole interval to reach the request. A buffered write before
its age limit is not due. A pending snapshot restore is not a fault, because each member meets
it.

The leader hands its lead to another voter after three faults in a row, after one data fault,
or after 30 s without durable progress. The target is the voter with the longest matched log
and no writer fault mark. Its report must come from its current process, arrive after the start
of the incident, and carry the leader's current Raft term. So a voter that stopped, or that led
and failed in a term between, is not a target.

A member sets its mark at each fault and clears it only when its own writer publishes again. It
sends the age of the mark in each `ViewAck`. A mark older than the leader's last publication is a
last resort, because another writer published after it. The leader tries each voter once per
incident, and only its own publication ends the incident. Raft ends a transfer that does not
complete within an election timeout, and the handoff record ends with it. The leader then tries the
next voter. If Raft still holds the handoff's own transfer after two election timeouts, the leader
aborts it, so Raft takes proposals again. A MoveLeader transfer is never aborted.

With no target left the leader keeps the lead. After a stall it drops the stalled step and
opens the writer again, so the writer recovers within 30 s plus the backoff, also when the
stalled I/O never returns. Other faults retry with the backoff.

So a fault on one member's path moves the lead once. A fault of the whole backend moves it at
most once per member. A marked member stays out of automatic handoffs until it leads again and
its writer publishes. MoveLeader can still move the lead to it.

A member whose apply holds on corrupt data sends `apply_held_at` in its `ViewAck`: the held
entry. This is not a writer mark. No publication clears it, also not one of the applied
prefix, and it clears only when apply passes the entry. A held voter is never a target, also
not as a last resort or in a handoff for another cause. A leader whose apply waits on one entry
for more than 30 s hands its lead over, as after a stall. While it holds, its own publications
do not end the incident, so it tries each voter once. As a follower it then asks for a
snapshot above the held entry. See [Read faults](#read-faults).

## Costs and trade-offs

- **Storage and S3 writes:** one copy of each SST, and one member's flush and compaction PUTs.
  Followers do no SlateDB writes, flushes, or compactions.
- **Follower memory:** the overlay holds at most `--view-max-age` of writes or about one 64 MiB
  memtable, plus any upload backlog.
- **Leader memory:** the leader holds the overlay and the `Db` memtable. `Bytes` sharing removes
  most of the value copy. This must be measured before release.
- **Snapshot install:** the snapshot names a checkpoint, not the database. The member reads every
  live row from S3 to rebuild the key index. With the default 8 GiB SST disk cache, those reads
  can fill the cache with most of the state.
- **Follower S3 reads:** each member reads the indexes, filters, and current-row blocks of each
  new L0 SST once, at its base switch. This adds few GET requests but about the current-row
  bytes of all writes.
- **Fault domain:** members hold no independent copies. A writer bug or an object loss
  affects all members. HashKV can still detect divergent apply, but not storage corruption.
- **Isolation:** every voter can write the shared prefix.
- **Clocks:** a host with a fast clock moves the stored writer time ahead. SlateDB GC and
  checkpoint lifetimes are then short until real time passes it.
- **Object store:** every cluster, also a single member, needs an S3-compatible store.

## Alternatives considered

- **Plan A, a shared SST pool:** removes copies only at install. The copies return after
  compaction.
- **`DbReaderMode::ManagedCheckpoint`:** every follower writes the leader manifest on every
  poll. A poll error also closes the reader for good (SlateDB `db_reader.rs:561-625, 774-786`).
- **`DbReaderMode::FollowLatest`:** no GC protection. A follower can read a deleted SST.
- **Followers without state:** forwarded writes wait for local apply
  (`grpc/forwarding.rs:82-127`), and followers serve reads and Watch. Sending all of that to the
  leader moves the read load and Watch fan-out to one member.
- **Leader writes `Db` only, without an overlay:** a fence or a step-down then needs the derived
  state at `last_l0_seq`. That costs a full rescan on each leader change.

## Tests

- **DST:** share one in-memory object store between members. Add leader changes at each
  materializer and publisher step, two writers in reverse term order, and crashes before and
  after each checkpoint. Delete checkpoints under a lagging member. Finish base opens out of
  order. Fill the overlay on the leader and on a follower.
- **Feedback loop:** write once, then wait several `--view-max-age` intervals. Exactly one
  checkpoint and one announcement must appear.
- **Pinned reads:** hold a range read and a Watch catch-up open across several base switches and
  GC runs. The read must succeed or fail with a retryable error. The Watch must resume with no
  gap and no duplicate.
- **S3 stall:** stall S3 under write load with one old view pinned. Measure peak memory, check
  the pause, and check recovery after S3 returns. Not done yet: the pinned view and the memory
  measurement. `stall_and_recover` and `the_overlay_limits_hold_while_the_writer_fails`
  stall or fail S3 on a single voter, with no pinned view. They check the pause and the recovery.
- **Adopt and crash:** adopt a checkpoint above a conflicting log suffix, crash, and force an
  election. Also restart three voters after the first checkpoint with no membership change.
- **Idle and leaderless runs:** stop writes, or stop all voters, for longer than every retention
  window. Then restart members and add a learner.
- **Clocks:** skew host clocks in DST. Check that the writer clock never goes back, and GC.
- **Invariants in DST:** each member's view at `S` equals a reference state at `S`, and HashKV
  agrees on all members. No read returns a value that the reference does not hold.
- **Integration:** three members on RustFS or MinIO. Run the linearizability checks during kill,
  partition, and leader-transfer schedules.
- **Benchmarks:** on `lai7-8c32`, measure S3 bytes, S3 PUTs, follower and leader peak RSS,
  snapshot install time, and read p99.
- **Failover:** measure the time to the first successful write after an election with a nearly
  full overlay. Do not claim one-election failover before this passes.
- **View age:** compare 10 s and 30 s under light writes and bursts. Choose the release default
  from follower peak memory, retained log bytes, S3 requests, compaction bytes, and write p99.
- **Recovery:** restore a cluster after loss of the shared prefix at the target data size. A
  backup and a restore have no image size limit. Measure the restore time and the memory of the
  restoring member.

## Appendix: SlateDB 0.18.1 facts

Paths are under `slatedb-0.18.1/src`.

- `WriteOptions.seqnum` sets the batch sequence. It must be above the last sequence:
  `config.rs:543-552`, `batch_write.rs:211-220`.
- A writer opens at `manifest.last_l0_seq`. With the WAL off, unflushed data is lost:
  `db.rs:141-147`.
- A writer's clock starts at `last_l0_clock_tick`. A lagging clock fails writes:
  `db.rs:150-153`, `clock.rs:53-83`.
- A new L0 SST ID time below the newest L0 SST ID fails the manifest update:
  `manifest/invariants.rs:51-83`.
- `DbReaderMode::Checkpoint` stays fixed and writes nothing. `skip_wal_replay` skips WAL reads:
  `db_reader.rs:53-75, 288-294, 524-526`.
- `DbReader` has no forced refresh and no read at a sequence: `db_reader.rs:345, 1073-1500`.
- A missing SST fails the read with no retry: `slatedb-common retry.rs:46-56`,
  `error.rs:695-701`.
- GC keeps SSTs that the latest manifest or a checkpoint references. Its time guards are the
  newest L0 and the compaction low watermark: `garbage_collector/compacted_gc.rs:200-256`.
- GC removes expired checkpoints: `garbage_collector.rs:427-450`.
- Opening a writer increments the epoch with a manifest CAS. The old writer gets
  `Closed(Fenced)`: `manifest/store.rs:36-51`, `manifest_writer.rs:751-787`.
- Admin checkpoint creation, refresh, and deletion write the manifest with no epoch check:
  `admin.rs:538-626`. `Db::create_checkpoint` goes through the fenced manifest writer:
  `checkpoint.rs:141-147`, `memtable_flusher/manifest_writer.rs:390-461`.
- The L0 uploader has no epoch check, so a fenced writer can leave orphan SSTs:
  `memtable_flusher/uploader.rs:210-230`.
- The compactor has its own epoch: `manifest/store.rs:53-67`.
- With the WAL off there is no time-based flush. A memtable freezes at `l0_sst_size_bytes`:
  `batch_write.rs:317-352`.
- `create_checkpoint` takes a scope, lifetime, and name. `Durable` does not flush:
  `checkpoint.rs:118-147`, `config.rs:668-690`. The checkpoint's sequence is fixed when the
  flusher handles the request: `manifest_writer.rs:401-468`.
- `list_checkpoints` filters by exact name: `admin.rs:262-290`.
