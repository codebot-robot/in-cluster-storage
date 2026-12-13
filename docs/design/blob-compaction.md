# Design Note: Pack Compaction

> **Project:** objectfs
> **Status:** proposal, to be edited. Decisions already taken are marked "decided"; everything else is open.

## 1. Problem

Every sync that carries data seals one pack and uploads it. Measured on the nightly torture run of 2026-12-13 (ten minutes, one volume):

- 7,012 syncs with data produced 7,014 packs; a pack held 1.8 blobs and 74 KB on average.
- Each version-2 pack carries a table of 1,024 slots of 48 bytes whatever it holds: 49,184 bytes. That was about 344 MB of the 520 MB uploaded (66%).
- The index refresh at controller start listed and indexed 7,575 packs and 12,834 blobs. The local pack-table cache served most tables; one fetched from the object store cost about 1 ms.

The number of objects, the bytes spent on tables, and the cost of finding a blob all grow with the number of syncs rather than with the amount of data.

## 2. Decisions so far

- **Compaction is general** (decided): take a set of packs, write a smaller number of packs.
- **A chunk row keeps only the SHA-256** (decided). Compaction moves blobs between packs; rows are never rewritten.
- **No separate index** (decided). A pack's own table, sorted by SHA-256 with offsets, is the index. There are no index files in the object store.
- **Packs are filled in upload order, not by SHA-256** (decided). See section 3 for why.
- **A controller compacts the packs it wrote** (decided). No cross-volume coordinator or lease for now.
- **Garbage collection comes later**, probably in the same pass, using an index over the hash column of the chunk table to know which blobs are live.

## 3. Why not lay packs out by SHA-256 range

It is tempting to let each pack cover a range of SHA-256 values, allow ranges to overlap, and prune lookups by range, so that no index beyond the pack tables is needed. Two facts decide against it.

- **SHA-256 values are uniformly random.** A pack filled in any order other than by SHA covers nearly the whole space: n blobs span about (n-1)/(n+1) of it, a third for two blobs and effectively all of it for thousands. Ranges prune only if compaction assigns blobs to packs by SHA, which makes each compaction a sorted run of range-disjoint packs, with a lookup checking one pack per run.
- **That layout has two costs.** A file's chunks, written together and today stored together, scatter across every pack of a run. And keeping the number of runs small means merging runs, which rewrites blob data (64 KiB a chunk), several times over a blob's life. Grouping by time first would restore locality but brings back one candidate per time group, which is overlapping packs again.

Filling packs in upload order keeps a file's chunks together and never rewrites data to make lookups faster. The price is that a lookup may have to consult the table of every pack; section 4.3 says why that is acceptable and what to do if it stops being so.

## 4. Proposal

### 4.1 What compaction does

Take a set of small packs, in upload order, and write one large pack containing their blobs in the same order, with a table sized to its entries (the version-2 header already carries the slot count). The output is an ordinary pack under `blobs/`: every existing reader finds it by listing and reads its table exactly as it does today.

Upload order comes from the object listing's last-modified time (`LastModified`), with key order as a tie-breaker. That field is what preserves locality: a file's chunks were uploaded together, so sorting input packs by last-modified time keeps them next to each other in the compacted pack. Anything that rewrites pack objects in place or copies a bucket without preserving last-modified times loses that locality. Ordering is also bounded by the store's timestamp granularity: packs uploaded within one timestamp tick are ordered by key.

### 4.2 Write order and crashes

1. Choose input packs that this controller wrote.
2. Write the output pack. From this moment a blob is present in two packs; both locations are valid, and either may be used.
3. Record the inputs as dead.
4. Delete dead packs after a grace period, the rule #310 already sets for garbage collection.

A crash after step 2 leaves duplicates, which cost space and nothing else; the next pass sees the output pack and finishes. Nothing is deleted until a pack containing the same blobs is durable.

A reader that holds a location in a deleted pack gets "not found" from the object store, refreshes its listing, and retries once. That is the only way a reader learns that blobs moved.

### 4.3 Lookup

Lookup stays what it is: the listing of `blobs/`, and each pack's table cached on local disk. Compaction changes the numbers, not the mechanism. At 1 GiB per compacted pack, 1 TB is about a thousand packs: a small listing and a thousand cached tables of roughly 0.8 MB each.

Two things then remain, both to be measured before anything is built:

- **Memory.** Today every blob has an entry in an in-memory map. Sixteen million blobs (1 TB of 64 KiB chunks) is too many for that. The alternative is to search the cached tables on disk instead of holding a map: one binary search per pack.
- **Search cost.** A thousand binary searches per lookup is perhaps a millisecond or two when the tables are not in memory (an estimate), against an object-store request per chunk that costs at least that. If it shows up, the controller builds one merged, sorted file from its cached tables: local, derived, rebuildable, never shared.

### 4.4 Liveness and garbage collection (later)

Compaction as described copies every blob of its inputs. To drop dead blobs it needs to know which SHA-256s are still referenced. The proposal is a secondary index over the hash column of the chunk table, maintained with the table, so "is this SHA referenced by this volume?" is a point lookup. It would be declared in the proto the way the primary key now is.

Because blobs are shared between volumes, one volume's index is not enough to delete a blob (open question 2).

## 5. What this does not change

- The sync path: a sync still uploads one pack and logs its rows.
- The pack format. A compacted pack is a version-2 pack with as many slots as entries.
- How readers find blobs, apart from the retry in 4.2.
- `#391` (dropping dead chunks from the local open pack before upload) is a different step with the same name.
- `#475` (garbage collection rewrites packs with few live members) becomes a case of this design.

## 6. Open questions

1. **How does a controller know which packs it wrote, after a restart?** Pack keys do not carry the volume today. Options: put the volume in the key of new packs; record uploaded packs in the volume's stream; or let a controller compact any pack older than some age. The first is the simplest to reason about.
2. **Deleting shared blobs.** Two volumes can reference the same SHA-256. If each controller compacts only its own packs, a blob can end up in two compacted packs (harmless, some waste), but it can be deleted only when no volume references it. Does garbage collection stay a bucket-wide operation (as in #310) while compaction is per controller?
3. **When to compact:** a threshold on the number of small packs, on their bytes, or on time; and whether it runs in the controller's background group or from `objectfsctl` first.
4. **Target size of a compacted pack,** and whether compacted packs are ever merged again.
5. **Small packs on the way up.** Separately from compaction, a sealed pack could be uploaded with a table sized to its entries, which would remove most of the 66% measured in section 1 at the source.

## 7. Suggested cut into issues

Each is one pull request; later ones depend on earlier ones.

1. Compaction of N packs into one, as a function with the write order of 4.2 up to step 2, exercised by an `objectfsctl compact` command. The nightly torture run gains a compaction pass, so every later step is exercised there rather than by scenario tests.
2. A reader that finds its pack gone refreshes and retries once.
3. Marking inputs dead and deleting them after the grace period.
4. Background compaction in the controller for the packs it wrote (needs open question 1).
5. Lookup by searching cached tables instead of an in-memory map, when the index-size span says it is needed.
6. Liveness: the hash-column index and dropping unreferenced blobs during compaction (needs open question 2).
