# Design Note: Pack Compaction and the Pack Time Hint

> **Project:** objectfs
> **Status:** proposal, to be edited. Decisions already taken are marked "decided"; everything else is open.

## 1. Problem

Every sync that carries data seals one pack and uploads it. Measured on the nightly torture run of 2026-12-13 (ten minutes, one volume):

- 7,012 syncs with data produced 7,014 packs; a pack held 1.8 blobs and 74 KB on average.
- Each version-2 pack carries a table of 1,024 slots of 48 bytes whatever it holds: 49,184 bytes. That was about 344 MB of the 520 MB uploaded (66%).
- The index refresh at controller start listed and indexed 7,575 packs and 12,834 blobs.

The number of objects, the bytes spent on tables, and the cost of finding a blob all grow with the number of syncs rather than with the amount of data. And a blob is found through an in-memory map from SHA-256 to pack, built by listing `blobs/` and reading every pack's table.

## 2. Decisions so far

- **Compaction is general** (decided): take a set of packs, write a smaller number of packs. We do not want one huge pack as a volume grows.
- **A reference to a blob is never rewritten by compaction** (decided).
- **No separate index of SHA-256 to pack** (decided). A pack's own table is its index.
- **Packs are not laid out by SHA-256** (decided; section 7 records why).
- **A reference carries a hint of when the blob was stored** (decided): the time at which its pack was sealed. Packs cover ranges of time, and compaction merges neighbouring ranges.
- **Ranges may overlap** (decided). Nothing requires them to be disjoint; what is required is that pack keys are unique and that a lookup checks every pack whose range contains the hint.
- **The order of packs does not come from the object store's last-modified time** (decided). It is meaningless for an immutable object, coarse, and lost when a bucket is copied.
- **A controller compacts the packs it wrote** (decided).
- **Garbage collection comes later,** possibly by reachability over clock ranges.

## 3. The pack time

When a controller seals a pack it takes the time from its clock: the **pack time**. Every blob in that pack was stored "at" that time.

- It exists before the pack is uploaded, which matters because a blob is durable before the row that references it is logged.
- It needs no state: nothing to persist, nothing to recover after a restart or a hand-over to another controller.
- It does not need to be unique or monotonic. Two packs with the same time, or a clock that steps backwards, give overlapping ranges, and section 4 handles those. A logical counter would give an exact order and smaller hints, but it has to be recovered after every restart and still cannot rule out two controllers using the same value during a hand-over, so it would have to tolerate overlap anyway.

### 3.1 Where the time is stored

Every reference to a packed blob carries the pack time of the pack the blob was uploaded in:

- the chunk row (`FileChunk`): one more integer field (Unix nanoseconds);
- what the controller hands to node daemons: `GetManifest` returns chunk SHA-256s today (`ReadFile` returns bytes), and `GetBlob` takes only a SHA-256. The time has to travel out with each SHA and come back in the request, as an explicit field;
- any other place that names a packed blob by SHA-256. The inode's digest fields and the `Content` table hold SHA-256s; which of them point at packed blobs still has to be traced (open question 3).

The time says where this reference's copy was stored. It is a hint in one sense only: a reference without one (every row written before this change) is still valid and is resolved the old way.

### 3.2 Pack keys

A pack's key carries the volume, the range of pack times it covers, and the pack's content hash:

`packs/<volume>/<first>-<last>-<hash>.pack` (times zero-padded, so keys sort by range start)

A pack uploaded by a sync covers one instant: first equals last. The hash makes the key unique, so two controllers that seal a pack at the same instant write two objects and neither can overwrite the other. Only the holder of the volume's writer lock can commit rows, so the other pack is unreferenced.

## 4. Lookup

Given a reference with pack time t in volume v:

1. Find every pack of v whose range contains t. The controller holds the list of ranges sorted by start, obtained by listing `packs/<v>/`. Usually there is exactly one; overlap makes it two or three.
2. Search each candidate's table for the SHA-256 (tables are cached on local disk, as today).

The number of candidates does not grow with the number of packs. No map from SHA-256 to location is needed for packed blobs, so memory no longer grows with the number of blobs; the list of ranges grows with the number of packs, which compaction keeps small.

If no candidate holds the blob, the controller re-lists and retries once: compaction may have replaced a pack by one with a wider range.

A reference without a time falls back to today's path (listing `blobs/` and the in-memory tables), for as long as packs written before this change exist.

## 5. Compaction

Take a run of packs of one volume that are neighbours in time (sorted by range start; overlapping ones included), and write one pack covering the union of their ranges, with their blobs in that order and a table sized to its entries.

- **Locality by construction.** Blobs stored close together in time stay together; nothing depends on the object store's timestamps.
- **Bounded packs.** Compaction stops at a target size, so a volume ends up with many packs of bounded size, not one that grows for ever.
- **References stay valid.** A reference's time lies in the new pack's range whenever it lay in one of the inputs' ranges. If the union also covers a pack that was not an input, that is one more overlap and nothing worse.

### 5.1 Write order and crashes

1. Clean up covered packs from earlier passes: find any pack whose range is contained in another pack whose table holds all of its blobs, route in-memory lookups to the covering pack, exclude the covered pack from new compaction runs, and delete it from the object store once a covering pack has reached `DeleteGracePeriod` (measured from the covering pack's last-modified time; 15 minutes by default in `objectfs-controller` via `--compact-delete-grace-period`, or immediate when `0`).
2. Choose a run of adjacent surviving packs.
3. Write the output pack, read its table back from the object store to check that every input blob is present, and route in-memory lookups to the output pack. Its range overlaps its inputs' ranges until they are removed; a lookup may use either.
4. Defer deleting the inputs until a later pass after `DeleteGracePeriod` elapses (or delete immediately when `DeleteGracePeriod` is `0`) so concurrent readers still holding pre-compaction pack keys do not race with deletion (#1488).

A crash after step 3 leaves duplicates and nothing else; a later pass finds any pack whose range contains other packs' ranges and whose table holds their blobs, routes lookups to the covering pack, and deletes the covered packs once the grace period has elapsed. Nothing is deleted until a pack covering the same range is durable and past the grace period.

## 6. Garbage collection (later)

With an index over the pack-time column of the chunk table:

- "which blobs of this pack are still referenced" is one range scan over the pack's range;
- a pack whose range contains no reference is deletable outright (with overlap, the scan may keep a blob one pass longer than necessary; it never drops a referenced one);
- compaction can drop unreferenced blobs as it copies, using the same scan.

Retained snapshots hold references too, and count as live.

## 7. Why not lay packs out by SHA-256 range

SHA-256 values are uniformly random. A pack filled in any order other than by SHA covers nearly the whole space (n blobs span about (n-1)/(n+1) of it), so ranges prune only if compaction sorts blobs into packs by SHA. That scatters a file's chunks across packs, and keeping the number of sorted runs small means rewriting blob data several times over its life. Ranges of time have neither problem: blobs stored together fall in the same range without sorting anything, and merging neighbours never moves a blob away from its neighbours.

## 8. What exists today, and what changes

- `Store.CompactPacks` (merged) copies and verifies blobs correctly and writes right-sized packs. It selects packs under `blobs/` by size and orders them by last-modified time; under this design it selects neighbouring ranges of one volume and orders by pack time.
- Packs under `blobs/` are shared by all volumes and content-addressed. New packs move under `packs/<volume>/`. Large blobs stored as single objects are not affected.
- `#475` (garbage collection rewrites packs with few live members) becomes section 6.

## 9. Open questions

1. **Blobs shared between volumes (decided).** Every volume exclusively owns 100% of its `packs/<volume>/` prefix; packs are never shared across volumes. Two volumes that store the same content each keep a copy under their own prefix, and `CreateVolumeFromSnapshot` / `Volume.InitFromSnapshot` copies every live referenced blob (from `FileChunk` rows and any legacy `ContentSha256`-only `Inode` rows, including any legacy `blobs/` entries) into sealed packfiles under `packs/<newVolumeID>/` and rewrites the cloned index's chunk rows with the new `pack_time_unix_nano` before publishing the clone's initial snapshot. The controller write path always stores volume blobs in per-volume packs rather than standalone `blobs/<sha256>` objects, so clones hold no references outside `packs/<newVolumeID>/`. Per-volume compaction, per-volume GC (`#310`), and volume deletion therefore need no cross-volume refcounts, and deleting a source volume's packs cannot affect any clone. If copy-on-clone proves unacceptable for very large volumes later, shared pack prefixes with metadata refcounting can be revisited as a future optimization.
2. **Deduplication within a volume.** To reuse an earlier copy of a blob, the write path would have to find it by SHA-256, which is the index this design avoids. The note assumes no deduplication: a reference points at the copy uploaded with it.
3. **Every holder of a SHA-256.** Chunk rows, the lists returned to node daemons, the inode's digest fields, the `Content` table, chunked-blob manifests, `objectfsctl blobs get`. Each either carries the pack time or is shown not to need it.
4. **Old data.** Rows without a pack time and packs under `blobs/` stay readable through today's path. Do they stay for ever, or does a one-time pass move them?
5. **Small packs on the way up.** A sealed pack could be uploaded with a table sized to its entries, removing most of the 66% of section 1 at the source, independently of everything above.
6. **When to compact, and the target size.**

## 10. Suggested cut into issues

Each is one pull request; later ones depend on earlier ones. The nightly torture run already performs compactions, so each step is exercised there.

1. New packs are uploaded under `packs/<volume>/<t>-<t>-<hash>.pack`, with t the controller's clock at sealing. Readers find them by listing both prefixes; nothing else changes.
2. The pack time in the chunk row, written for new chunks.
3. The pack time in `GetManifest` responses and in the `GetBlob` request.
4. Lookup by range for references that carry a pack time; fallback for those that do not. `GetBlob` has no volume today and will need one to look under a volume's pack prefix.
5. Compaction of neighbouring ranges of one volume (changing `Store.CompactPacks`' selection and order), with the re-list-and-retry rule.
6. Deleting inputs once the output pack has been read back and checked.
7. Background compaction in the controller.
8. The index over the pack-time column, and garbage collection by range.
