# Design Note: Pack Compaction and the Pack Sequence Hint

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
- **A reference carries a hint of when the blob was stored** (decided in principle, this revision): a logical clock value, not a wall-clock time. Packs cover ranges of that clock, and compaction merges neighbouring ranges.
- **The order of packs does not come from the object store's last-modified time** (decided, this revision). It is meaningless for an immutable object, coarse, and lost when a bucket is copied.
- **A controller compacts the packs it wrote** (decided).
- **Garbage collection comes later,** possibly by reachability over clock ranges.

## 3. The pack sequence number

Each volume has a **pack sequence number**: a counter that the volume's controller increments for every pack it seals. It is the logical clock.

- It must exist before the pack is uploaded, because a blob is durable before the row that references it is logged. A counter the controller owns satisfies that; a position in the stream does not, since the row is appended after the upload.
- It must be durable and never reused across restarts and controller hand-overs. (Today's in-memory pack counter is neither.) How it is recovered is open question 1.
- It is exact, where a timestamp has granularity and can go backwards.

### 3.1 Where the number is stored

Every reference to a packed blob carries the sequence number of the pack the blob was uploaded in:

- the chunk row (`FileChunk`): one more integer field;
- what the controller hands to node daemons: `ReadFile` and `GetManifest` return chunk SHA-256s today, and `GetBlob` takes only a SHA-256. The number has to travel out with each SHA and come back in the request, as an explicit field;
- any other place that names a packed blob by SHA-256. The inode's digest fields and the `Content` table hold SHA-256s; which of them point at packed blobs still has to be traced (open question 4).

The number says where this reference's copy was stored. It is a hint in one sense only: a reference without one (every row written before this change) is still valid and is resolved the old way.

### 3.2 Pack keys

A pack's key carries the volume and the range of sequence numbers it covers:

`packs/<volume>/<first>-<last>.pack` (zero-padded, so keys sort by range)

A pack uploaded by a sync covers one number. Ranges of different packs of one volume never overlap, and compaction keeps it so.

## 4. Lookup

Given a reference with sequence number n in volume v:

1. Find the pack of v whose range contains n. The controller holds the sorted list of ranges, obtained by listing `packs/<v>/`; this is a binary search.
2. Search that pack's table for the SHA-256 (cached on local disk, as tables are today).

One candidate pack per lookup, whatever the number of packs. No map from SHA-256 to location is needed for packed blobs, so memory no longer grows with the number of blobs; the list of ranges grows with the number of packs, which compaction keeps small.

If no pack covers n, or the pack is gone, the controller re-lists and retries once: compaction may have replaced the pack by one with a wider range.

A reference without a number falls back to today's path (listing `blobs/` and the in-memory tables), for as long as packs written before this change exist.

## 5. Compaction

Take a run of packs of one volume whose ranges are adjacent, and write one pack covering the union of their ranges, with their blobs in sequence order and a table sized to its entries.

- **Locality by construction.** Blobs stored close together in time stay together; nothing depends on the object store's timestamps.
- **Bounded packs.** Compaction stops at a target size, so a volume ends up with many packs of bounded size, not one that grows for ever.
- **References stay valid.** A reference's number lies in the new pack's range exactly when it lay in one of the inputs' ranges.

### 5.1 Write order and crashes

1. Choose a run of adjacent packs.
2. Write the output pack. Its range overlaps its inputs' ranges until they are removed; a lookup may use either.
3. Delete the inputs after a grace period (the rule #310 sets for garbage collection), or record them as dead first.

A crash after step 2 leaves duplicates and nothing else; the next pass finds a pack whose range contains other packs' ranges and finishes the job. Nothing is deleted until a pack covering the same range is durable.

## 6. Garbage collection (later)

With an index over the sequence-number column of the chunk table:

- "which blobs of this pack are still referenced" is one range scan over the pack's range;
- a pack whose range contains no reference is deletable outright;
- compaction can drop unreferenced blobs as it copies, using the same scan.

Retained snapshots hold references too, and count as live.

## 7. Why not lay packs out by SHA-256 range

SHA-256 values are uniformly random. A pack filled in any order other than by SHA covers nearly the whole space (n blobs span about (n-1)/(n+1) of it), so ranges prune only if compaction sorts blobs into packs by SHA. That scatters a file's chunks across packs, and keeping the number of sorted runs small means rewriting blob data several times over its life. Ranges of a clock have neither problem: they are disjoint by construction, and merging neighbours preserves that.

## 8. What exists today, and what changes

- `Store.CompactPacks` (merged) copies and verifies blobs correctly and writes right-sized packs. It selects packs under `blobs/` by size and orders them by last-modified time; under this design it selects adjacent ranges of one volume and orders by sequence number.
- Packs under `blobs/` are shared by all volumes and content-addressed. New packs move under `packs/<volume>/`. Large blobs stored as single objects are not affected.
- `#391` (dropping dead chunks from the local open pack before upload) is a different step with the same name. `#475` (garbage collection rewrites packs with few live members) becomes section 6.

## 9. Open questions

1. **Recovering the counter.** After a restart or a hand-over to another controller, the next number must be greater than any already used. Options: the highest number among the volume's pack keys plus one (from the listing); a counter record in the volume's stream; or both, taking the larger.
2. **Blobs shared between volumes.** Today any volume can reference any blob. With per-volume packs, two volumes that store the same content store it twice. Creating a volume from a snapshot (planned, not built) would produce references whose numbers belong to the source volume: either a reference names the volume its number belongs to, or the new volume shares its source's pack prefix.
3. **Deduplication within a volume.** To reuse an earlier copy of a blob, the write path would have to find it by SHA-256, which is the index this design avoids. The note assumes no deduplication: a reference points at the copy uploaded with it.
4. **Every holder of a SHA-256.** Chunk rows, the lists returned to node daemons, the inode's digest fields, the `Content` table, chunked-blob manifests, `objectfsctl blobs get`. Each either carries the number or is shown not to need it.
5. **Old data.** Rows without a number and packs under `blobs/` stay readable through today's path. Do they stay for ever, or does a one-time pass move them?
6. **Small packs on the way up.** A sealed pack could be uploaded with a table sized to its entries, removing most of the 66% of section 1 at the source, independently of everything above.
7. **When to compact, and the target size.**

## 10. Suggested cut into issues

Each is one pull request; later ones depend on earlier ones. The nightly torture run already performs compactions, so each step is exercised there.

1. A durable pack sequence number per volume (open question 1), with new packs uploaded under `packs/<volume>/<n>-<n>.pack`. Readers find them by listing both prefixes; nothing else changes.
2. The number in the chunk row, written for new chunks.
3. The number in `ReadFile` / `GetManifest` responses and in the `GetBlob` request.
4. Lookup by range for references that carry a number; fallback for those that do not.
5. Compaction of adjacent ranges of one volume (changing `Store.CompactPacks`' selection and order), with the re-list-and-retry rule.
6. Deleting inputs after the grace period.
7. Background compaction in the controller.
8. The index over the sequence-number column, and garbage collection by range.
