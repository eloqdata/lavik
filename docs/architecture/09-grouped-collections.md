<!--
Copyright (C) 2026 EloqData Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Grouped collections

## Boundary and availability

Grouped storage is a representation inside the storage engine, not a new
Redis keyspace or a separate database. String, Hash, Set, List, Sorted Set and
Stream support compact values and complete, independently addressed group snapshots. Writes
automatically promote compact collections at 8 KiB of encoded size, with an
8 KiB target per group shared by all six types. Indivisible entries and Hash
collisions can exceed that target. A complete update returns to compact storage
when active primary group payloads total less than 4 KiB; deletion and whole
replacement can also end the grouped incarnation. The payload sum bounds the
compact encoding size, so the writer selects that representation before
staging replacement groups. The gap between promotion and demotion avoids
repeated representation changes near the promotion boundary. These thresholds
select write layouts; reads and recovery also accept existing compact values
above the promotion threshold, and later mutations can promote them using the
same durable encodings.
Streaming collection imports and grouped key transfers construct graphs directly.
Intermediate ingest mutations retain grouped roots. Once an import is complete,
active primary group payloads below 4 KiB are compacted to one root in the
ingest transaction.
Stream RDB and native receiving also ingest logical records page by page. Both
ordinary and Debug builds use the same read, mutation, recovery and maintenance
adapters.

Grouped Strings use fixed 8 KiB byte segments. When a String is resident,
range and bit operations take source slices from its contiguous bytes.
Publication applies complete changed pages to an exclusively owned allocation
or prepares a separate version when readers or undo retain the old one.
The directory and durable writes follow the same segment rules in both cases.

Hash/Set use a persisted-seed
prefix directory; List uses an ordered-page directory. Sorted Sets combine
ordered `(score, member)` pages with a prefix directory mapping each member
to its score. Both directories belong to one object and share its physical
index and transaction lifecycle.
A prefix directory alone does not supply rank or score/member ordering.

Streams use ordered binary record keys for messages, logical macro-node
metadata, groups, consumers and individual pending entries. Their externally
visible length is independent of the internal record count. See
[Streams](12-streams.md) for their access and logical-format contracts.

String writes promote at the same 8 KiB encoded-size threshold as collections,
regardless of key length. Parent keys of at most 2 KiB are inline; longer keys
share one immutable KeyRecord through a UUID in each root and auxiliary header.
Segment payloads never contain copies of the parent key. See
[storage formats and lifetime](04-storage-and-recovery.md) for UUID ownership.
Segments have dense, one-based identifiers derived from byte offsets. All but
the tail contain exactly 8 KiB; extension materializes zero-filled gaps.
The resident String directory and physical index use direct positional indexing,
without binary search or hash routing. Physical index pages share unchanged
entries with snapshot/undo versions. Incremental writes preserve segment IDs;
whole replacement or shrinking may create a fresh incarnation or a compact value.
Whole String writes borrow immutable input segments until every changed page
has been encoded into staging. Published directories and queued commit receipts
retain no borrowed input. Whole String reads validate each segment against the
retained graph and assemble it directly into the returned read lease through
the shared group-read windows described below. A whole write appends segments
in order, so one device read covers up to 128 KiB of segments that still lie
next to each other in a block, and each record in it is checked separately.
Segments that range edits or defrag moved apart are read on their own.
The output lease uses ordinary
heap memory, including on SPDK, so its lifetime neither consumes DMA memory nor
exhausts the fixed slots needed for page reads.
Admission covers the output and active page/task scratch.
For grouped Strings, GETRANGE/GETBIT retain an immutable routing view and read
only intersecting segments outside worker store state. The page loader checks
population and physical lifetime across I/O. SETRANGE/SETBIT/APPEND replace
intersecting segments and any changed tail link through the shared grouped
publication boundary. General whole-value callbacks materialize grouped Strings
and reuse unchanged segments in their after-image.
Strings below the promotion threshold use compact whole-value reads and writes.
Dedicated KeyRecords store original key bytes whole regardless of this
user-value promotion threshold.

## Identity and ownership

Overlapping single-submission group/page reads join the physical block owner's
bounded read-flight registry. Identity is the concrete group's immutable record
location, allocation epoch and mutation, with database/replication fences; an
unrelated root publication does not split that physical identity. The key owner
retains its own lock and immutable routing view, checks population and envelope
identity after every delivery, and follows same-mutation relocation through the
existing refresh protocol. Sharing bytes never shares another caller's logical
success. Snapshot consumers include mutation planners, which retain their
existing locks and edit owned decoded or re-encoded outputs; the physical
payload remains immutable. Foreign result destruction returns a
generation-fenced ticket to the buffer owner; only that owner updates reference
state. External/chunked reads
retain their assembly path, and exhausted sharing capacity uses ordinary arena
admission under the existing per-owner read windows. Completed records are not
cached.

The top-level `RecordIndex` still owns each user key, type, expiry and logical
version. A grouped marker directs collection lookups to that
partition/database's sparse `ScanHashMap` object index. Its immutable view holds
a routing directory, the active primary group payload total, one compact
physical index entry per group, and separately owned extent manifests. Retired
markers and the Sorted Set member index do not contribute to the total.
Recovery rebuilds it from selected checked group payload lengths. The view
does not retain field names or values.

A root's incarnation distinguishes deletion/recreation from updates. The
persisted hash seed determines field routing independently of the process's
top-level lookup seed. Hash and Set share prefix routing, with Set members
represented by fields with empty values. Split parents remain indexed as
retirement records until the incarnation disappears; losing this evidence
could revive an older parent during cold recovery.

Ordered roots identify a doubly linked page chain, aggregate item count and
the next unused page identifier. Page identifiers are not reused inside an
incarnation. Rank metadata locates a page without keeping item values resident.
Splits and removals publish changed neighbour links and retained retirement
records together. Sorted Set directories retain per-page minimum and maximum
scores plus bounded prefixes of last members. Stream directories use the same
fixed per-page cache for maximum routing keys and retain a fixed header with
their logical version. Foreground page replacement publishes fresh boundaries;
unchanged logical pages share their caches across pinned views and relocation.
Unknown or ambiguous prefixes fall back to checked page reads. Sorted Set
member prefixes are learned lazily after recovery or checkpoint loading.
These runtime-only caches do not change the durable page format. Recovery checks
the complete chain, rank totals, numeric score boundaries and every present live
extent checksum while retaining only routing metadata. Full-page decoding validates local item
ordering; Sorted Set materialization also checks
score/binary-member ordering across adjacent pages.

Sorted Sets persist each member twice: once in an ordered page and
once as a Hash field whose value is an eight-byte little-endian IEEE-754
score. The member index records scores, not ordered page identifiers, so
ordered splits do not invalidate member routing. Neither directory retains
per-member data in memory; the ordered directory's bounds scale with
pages, not members. Both graphs have the same incarnation and cardinality.
Their revisions need not match: an ordered-only topology change
or compensating root may retain an older, unchanged member graph.

The outer root record retains source command order; its payload separately
persists a local group revision. One native replay envelope may therefore
change the same key repeatedly without treating distinct group versions as
relocation copies. Every group mutation allocates its revision independently
after logical page preparation, including both Sorted Set indexes. Revisions
and transaction/batch decision IDs share one recovery-seeded global allocator,
but use separate allocations. Promotion uses the fresh revision as the new
incarnation. Changed auxiliaries and their new root share that revision;
unchanged groups retain their earlier revisions. Auxiliary mutation sequences
name these local revisions, while transaction and batch tags alone identify
the required commit decisions. Streaming ingest retains one command batch
across its independently versioned intermediate roots.
Recovery bounds candidates by the winning root revision, preserves strict
same-revision consistency, and advances the identifier allocator from root
and auxiliary metadata even after transaction cleaning removed their tags.

Expiration-only updates append a new root without reading or rewriting group
payloads. The incarnation and value revision remain unchanged; the new root
advances command order and changes expiry while sharing the exact routing
directory and physical index pages. An object's current command sequence comes
from its root version, so a shared directory can retain an earlier command
sequence. Such a root retains a dependency on the preceding decision before an
independent transaction can commit it, and snapshot/undo views retain their
own historical root expiry. Immediate expiration uses the ordinary
tombstone/graph retirement path.

Views share unchanged physical index pages across mutations. Small updates to existing inline records retain a bounded immutable
coordinate overlay before folding into the physical index. Empty physical
states allocate no overlay; live overrides occupy a shared, bounded block
containing only the selected records. Lookup and graph
lifecycle traversal resolve these overrides, including retirement state; they
retain no payload data. Topology changes and external records fold pending
overrides into the index, while positional String indexing retains its
direct page path. The physical
identity trie skips common prefix bits and retains complete identities in its
leaves; inserting outside a skipped prefix adds a branch without changing
pinned older views. Hash routing nodes are persistent. Large routing directories
buffer replacements of existing prefixes in a bounded immutable metadata
overlay; lookup and iteration resolve it, and overflow folds pending replacements
into the tree in one batch. It retains no payload or physical pins, and each
snapshot owns its matching routing version. Ordered directories share
owner-local metadata chunks across immutable views. Small arrays retain a
single block directly, with exact capacity at construction; larger arrays add a
persistent pointer tree, and appends can reserve bounded tail capacity. Small
Lists also recover without spare ring slots; larger rings retain geometric
slack for end edits. Recovery candidates keep
transaction tags through adjudication, while resident ordered-page entries omit
those tags. Pending foreground decisions and undo remain owned by the existing
publication machinery. Each allocation admits and
accounts its own lifetime, independently of the number of views retaining it.
Local page replacements detach changed chunks. Lists, Sorted Sets and Streams
share a persistent Fenwick rank index, updating logarithmic cells per changed
page count. Rank lookup and prefix counting use the same index; count-neutral
replacements share it. List directories store pages in a persistent ring and
count physical slots, translating logical ranks across its wrap boundary.
An identity map names active slots or append-only retirement entries. End
splits and removals within capacity preserve untouched slots and validate only
the replaced chain interval and its boundary links. Capacity grows geometrically;
growth and length-changing middle splices may rebuild the slot layout. Pops do
not shrink capacity. These are runtime representations: durable page IDs,
links and recovery validation remain unchanged.
Strings use fixed-segment arithmetic. Unchanged identities and retirement
records remain shared. Stream suffix insertions preserve a validated predecessor
prefix and check the remaining chain and aggregate counts; other non-List
topology changes validate the complete resulting chain. Only recovery selects
among competing physical candidates. Retired identities remain available to GC. Routing and physical-index node references,
including final destruction, remain on
the key owner. Cross-worker readers exchange physical identities or stream
handles that route metadata access and cleanup back to that owner. Retained
directories, index pages, manifests, publication reservations, retirement
receipts and snapshot pin lists participate in memory admission and accounting.
Admission failures before root publication preserve the previous logical view.
A handle retains metadata only: physical coordinates and allocation epochs are
captured before suspension. Whole-object snapshot readers pin the complete
captured graph; Stream range readers pin the root and their selected page
interval before emitting a reply.

View population generations are scoped to one partition and logical database.
Detaching that population advances its generation; resetting another partition
or promoting an already-built candidate does not invalidate its retained
views. The broader worker index generation remains an independent guard for
ordinary suspended storage operations.

Owner-local standalone predecessors enter the commit queue before releasing
key locks. Successors may stage changed pages and publish readable in-memory
roots while those decisions are pending. Receipts retain the predecessor
decisions, so the background commit preserves their recovery order. A shared
commit batch appends dependent decisions in order within one physical block
and flushes them together; it completes the predecessor frontier before a
dependent append can switch blocks. Failed ancestors prevent descendant commits;
recovery cannot accept a root inheriting pages from an uncommitted ancestor.
Borrowed EXEC/Lua predecessors whose coordinator is not known to be the local
queue retain the foreground dependency wait. Standalone compact demotion also
retains that boundary because it appends an untagged complete value without a
queued receipt. Ordinary compact SET/GET and
pending-buffer reads do not acquire grouped predecessor dependencies.

## Sub-key arbitration

`GroupedLockTable` provides owner-local shared/exclusive group locks scoped by
logical database, parent-key fingerprint, incarnation, graph and group identity.
Callers retain parent-key protection and database admission for the entire
lock-set lifetime, including group waits and IO. Each set acquires member groups
before ordered groups and uses the total order of `GroupedRecordId` within each
graph. Earlier holds remain owned while the next group waits. Descending
acquisitions, shared-to-exclusive upgrades and simultaneous acquisitions on one
set violate the caller's lock-order contract. Callers revalidate routing after
waiting and release the set before replanning or acquiring a stronger key lock.

Each group has its own FIFO. These queues are independent of the transaction
shard's key queue, so a waiting operation cannot block an unrelated group needed
by its predecessor. Ownership transfers before deferred resumption; compatible
readers at the head are granted together, while queued writers fence later
readers. Cancelling an ungranted waiter unlinks it and rechecks its successors.
Once a coroutine has entered the worker's ready queue, it must resume before
its frame can be destroyed. Group lock state has no durable representation and
does not allocate transaction IDs or revisions.

Standalone grouped Hash/Set point reads and writes use IS/IX with shared/exclusive
holds on their requested prefix leaves. HSCAN/SSCAN protect their cursor leaf;
HLEN/SCARD read the atomically published cardinality under IS without payload holds.
Multi-field commands acquire all leaves in identity order before capturing one
logical view. Holds span IO, private preparation and publication. Physical
loads validate protected leaf revisions while allowing disjoint root updates.
Bounded topology-preserving writes merge changed leaves and their count delta
into the latest root after append resource waits, then allocate a revision and
stage the complete batch without yielding. The current predecessor decision
remains a recovery dependency. Splits, demotion, final-field deletion and plans
exceeding one append range release their groups and IX before one key-X retry.
Bounded HRANDFIELD/SRANDMEMBER acquire shared holds on sampled leaves; sparse SPOP
uses exclusive holds and the same count-delta publication. Sampling validates
its cardinality view after lock waits, falling back once to the whole-key path
if another publication invalidated the selected ranks. Compact values, full
projections and externally locked commands retain their whole-key paths.

Standalone ZADD, ZREM and ZINCRBY inspect owner-local key state
without suspension to choose IX for an existing grouped Sorted Set, then
recheck its representation after acquisition. The worker lazily owns one group
lock table. Writers acquire all requested member leaves exclusively, resolve source and
destination ordered pages, and acquire those pages exclusively and their
immediate routing neighbours shared, in identity order. When a score move may
overflow its destination, the lock plan can include one adjacent page exclusively
and its outer boundary shared. Redistribution under those holds preserves both
page identities and links; a move without a feasible cut retries under key X.
Routes are rechecked
after waits. Cross-page point edits can prefetch the source and destination concurrently
when both may require storage reads. Pages in the local staging buffer can
be consumed under the final hold.
Each read takes one temporary shared hold and returns an owned, memory-admitted
snapshot. Both reads finish before acquisition of the complete ordered set.
Each snapshot must still match the routed page identity and logical revision
under its exclusive hold. Missing or stale snapshots are read under that hold.
Population, routing and commit-decision checks remain required. Final group
holds span remaining page IO, private preparation and publication; unrelated
groups can perform IO concurrently. Page reads refresh physical
coordinates and validate the protected group's revision instead of rejecting
an unrelated root publication.

EXEC/Lua, structural changes and ambiguous resident routing
use whole-key X. An ineligible mutation plan releases every group hold and IX
before one X acquisition and replans from current state. It never upgrades
while retaining groups or repeatedly retries IX. Whole-key S readers and X
writers wait for active IX holders; the key queue fences later IX arrivals.

Standalone member-score projections (ZSCORE, ZMSCORE and the GEO member
queries using that projection) acquire IS for grouped values and S only on
the requested member leaves. Multi-member queries acquire all leaf holds in
identity order before capturing their common logical view. The holds span
page IO and score decoding, while unrelated leaves may change. Representation
or population changes trigger one whole-key S fallback after releasing every
group hold. Compact and externally locked transaction paths retain their
existing key protection. ZCARD uses IS and reads the atomically published
resident cardinality without acquiring payload-group locks.

Standalone range, rank and count projections use IS and acquire the required
ordered-page S holds in identity order. Rank first protects its member leaf.
After all holds are acquired, routing is checked again and a common immutable
root supplies aggregate counts and bounds; selected payloads remain protected
through reply construction. Unrelated groups may publish newer roots during
IO. Complete score-page counts need no payload holds; lexical queries spanning
mixed scores protect all ordered pages because there is no lexical directory.
Ambiguous member boundaries or newly required pages use one whole-key S fallback.

ZRANDMEMBER samples ranks before locking only the selected ordered pages, then
revalidates the population and routing before projection. ZSCAN locks the member
leaves covering its cursor/count window; MATCH does not narrow the examination
window. When the persisted member seed differs from the public cursor seed,
the compatibility scan protects all ordered pages. Both retain their selected
S holds through the complete reply and allow unrelated groups to publish.

Standalone ZPOPMIN/ZPOPMAX and ZREMRANGE variants select with temporary S
groups, release those holds, then acquire member X and merged ordered X/S
requirements in the global order. Before preparation they validate the
selection's relevant ordered revisions. Predicate holds remain through
publication: score ranges and endpoint pops protect their candidate interval
and neighbours; rank and mixed-score lexical removal protect the whole ordered
graph because changes elsewhere can change the selected set. Stale selections
fall back once to key X. Multi-key aggregation, STORE, blocking/multi-key pops,
and externally locked transactions retain their existing key locks.

## Durable graph and publication

A small keyed root and auxiliary keyed group records preserve the user-visible
collection type. Auxiliary identity in the checked outer header includes
incarnation, group identity, field count, retirement state and a nested batch
decision when present. Auxiliary records never enter the user-key winner merge
or Redis key/expiry counts.

The version-1 ordered-root payload has type-checked shapes: 72 bytes describe
the List or String ordered graph; 136 bytes append the 64-byte Hash root
required for a Sorted Set; an 80-byte Stream root appends its user-visible
length. A member-index presence flag must agree with the payload
length and collection kind. Every Sorted Set root binds both graphs.

The durable ordered kinds are List=1, Sorted Set=2, Stream=3 and String=4.
String root and page counts measure bytes. Its page payload is a checked
64-byte envelope followed by at most 8 KiB of
raw bytes, without per-item framing. Recovery checks dense IDs, fixed segment
lengths, links, and aggregate byte length. String value segments fit ordinary
records even when the parent key is large, because its UUID has fixed size.
Ordered auxiliary identifiers have zero prefix bits and a nonzero opaque page
number. Member auxiliaries use canonical Hash prefixes (including the unsplit
`{0, 0}` root), a disjoint
identity space under the same Sorted Set type and incarnation. Recovery
bounds each graph by its own root revision.

New keys, compact promotions and streaming imports build both Sorted Set
graphs before publication. List and Sorted Set physical payloads accept v1 and
v2 independently of the outer record/root version. Typed compact writers
use `LVL2`/`LZS2`; newly built live ordered pages use envelope version 2.
String/Stream pages and retired pages retain version 1. Existing v1 data
remains readable. Typed List/Sorted Set mutations encode changed compact
values and rewritten live pages as v2, including pages whose checked input
body is v1.
Unchanged pages and commands that perform no write retain their stored format;
physical relocation preserves payload bytes. Older binaries cannot read v2
physical images.

The indexed body concatenates item bytes, followed by a little-endian double
score array for Sorted Sets and a little-endian u32 offset array with an end
sentinel. Lists omit scores. Compact and grouped envelopes share this body;
offsets address only the body data and permit empty items. Grouped full-image
materialization and bounded collection streams emit v1 independently of the
physical format. Completed collection imports, including RESTORE, directly
encode v2 when shrinking a List/Sorted Set graph to a compact value. Legacy
whole-image callbacks and native after-images can still carry either version.
RDB export accepts both physical versions. The root/member Hash graph format is
unchanged.

Page score bounds are derived runtime metadata. Writers validate complete
replacement pages before publication. Grouped recovery streams every offset
and numeric score, skipping member data in bounded space; full decoders also
check member uniqueness and binary ordering within score ties. Ordinary v2
point/range reads trust published ordering, retain physical identity and the
record's CRC policy, and validate the array envelope and accessed intervals.
They do not repeat a full-page decode. Physical relocation preserves bounds,
and retained snapshots keep their matching immutable directory/root view.

Each group contains a complete snapshot, not a mutation log requiring read-time
replay or compaction. An indivisible large field, list item or sorted-set
member occupies an oversized group;
its bounded-state encoder fills ordinary payload extents without constructing
another full-size serialized value. The record payload envelope and the
individual Redis field/value limits remain independently checked.
The logical Hash, Set, List and Sorted Set codecs also represent complete
multi-group values and do not impose a String or physical-record limit on
their aggregate bytes. Each physical group validates its own envelope before
decoding; full-image
consumers remain subject to memory admission and their destination-buffer or
transport limits. Client query-buffer limits apply to assembling requests,
independently of the size accumulated under a collection key.

Changed groups and their root have one logical publication boundary. After all
storage waits, root preparation refreshes current GC coordinates and admits
metadata before staging root bytes. Root index replacement and side-view
publication then occur without suspension. Physical auxiliary writes alone
make no user-visible mutation.

Existing Hash/Set point writers, String segment writers and typed List,
Sorted Set and Stream writers retain key intent and database admission while
releasing worker store state for page reads and private mutation planning.
This includes both Sorted Set graphs and retained EXEC/Lua key holds, but not
native candidate ingestion. Plans retain their page admission through commit.
Reacquisition checks population and the protected logical state even for
no-ops and last-element deletion; physical relocation alone is allowed.
Whole-key writers validate root identity, while concurrent Hash/Set and Sorted Set
writers validate their locked groups. The writer refreshes GC coordinates
under store state.

Standalone equal-length replacements in a non-expiring grouped List take key
IX and an exclusive ordered-page hold. Rank-changing writes take key X, so
the selected slot stays stable while disjoint pages are prepared. A final
per-incarnation publication hold orders List root updates across append waits;
the writer refreshes the changed page against the current root before commit.
Possible demotion and length-changing replacements fall back to key X.

Existing standalone Hash/Set and Sorted Set updates that preserve page topology and fit
all changed inline groups plus their root in one append range use a prepared
batch. Page preparation and append capacity, index-reader and retirement-pin
waits finish before publication order is assigned. The caller refreshes its
base after locking and protects affected prefix leaves and, for Sorted Sets,
ordered pages and their routing neighbours through publication, keeping their
logical versions stable.
At the final owner-local boundary, the writer merges count changes into the
current root and retains the current predecessor decision. It then assigns
revision and command sequence and stages changed pages and their root without
yielding. Physical GC moves are allowed. A failed merge or encoding leaves the
append boundary and logical graph unchanged. Replication and full-sync effects
carry the sequence and cardinality of that final publication.

Structural changes, demotion, external/oversized batches, replay and EXEC/Lua
retain the multi-append path, with X ordering revisions across its resource
and extent waits. Hash/Set and Sorted Set IX point writers require bounded prepared publication;
ineligible plans fall back before staging any records. Sorted Set writers bound
the minimum remaining primary payload using locked page contents and the
headers of untouched pages, whose retirement requires key X. Hash/Set batches
recheck their merged byte total after resource waits and request key X if
disjoint removals make demotion or final-field deletion necessary.
Full-image and promotion adapters retain their separate preparation paths
and share the same publication boundary.

Ordinary single-key creation prepares initial pages without worker store state,
including the Sorted Set member graph. Private plans own their scratch admission
and contain placeholder incarnations, never published identities. The command
keeps missing-key intent and database admission; before commit it validates
population and command-time logical absence, allowing expired/tombstone
predecessors to be reclaimed. Publication revision allocation assigns one fresh
incarnation to the root and every initial page in both graphs. Transactional
creation and promotion of an existing compact value retain their separate
preparation contracts.

Sorted Set full-image mutation planning derives member-index changes from complete
ordered before/after pages, including full-image callback and import paths.
Typed updates verify requested old members against both indexes, then generate
both private plans from those exact changes. The member plan owns its page
strings before pop/range selections are released; no borrowed command member
escapes preparation. Its cardinality and predecessor membership/score checks
still precede any staging. Changed ordered pages, prefix snapshots and split retirements share the same
command-local decision and publish through one root. Failure cannot expose
only one half of the update.

A standalone grouped command uses one transaction decision. A command inside
EXEC/Lua additionally tags its auxiliaries with a command-local batch decision;
recovery requires both decisions. Failure before root publication leaves that
batch uncommitted, even if later commands commit the outer transaction. A
successful command hands its batch to the owner's commit queue and returns
without waiting for the disk. Each batch of a transaction depends on the owner's
previous one, and the outer decision depends on the newest batch of every
participant, so an outer decision that recovery finds implies all of them. A
queue takes a receipt only when its predecessors are durable or in the same
batch and lets later ones pass, so a queue never waits for one of another owner.
Failure after root staging fail-stops the writer and poisons the
shared outer decision, including when its coordinator runs on another worker.
That protection extends through post-root fence construction and commit-queue
handoff, not just record staging. A rejected queue handoff does not create a
pending-commit count without an owned receipt. Physical allocation failure
terminates the process; recoverable handoff failures use explicit statuses.
A queue-owned decision remains pending when foreground capacity prevents its
commit record from being appended. The coordinator retains its receipts and
leases until retry succeeds or shutdown abandons it; this does not replay the
mutation. Terminal background commit failure fail-stops storage and wakes
decision dependents.
An explicitly failed decision also makes its published graph unreadable,
including collection length and checked Redis key metadata. An uncommitted
expiry cannot disguise that failure as an absent key. Internal compensation
alone may inspect the failed physical view to restore or retire it; snapshot
page readers independently recheck the decision after storage waits.

An incremental successor retains owner-local predecessor decisions while
inheriting untouched groups. The commit coordinator preserves their recovery
order, allowing dependent decisions in one physical block to share a flush;
cross-coordinator predecessors still require a durable decision before reuse.
Same-transaction commands can reuse their view. This causal dependency is
separate from the physical pins that keep prior transaction blocks allocated
until retirement. See [durable commit handoff](03-transaction-coordination.md#durable-commit-handoff).

Before acquiring a standalone transaction's append lease, grouped writes
request transaction-block cleaning when enabled.
They do not wait for live transaction blocks while holding key intents;
writer leases and dependency pins protect pending graphs from reclamation.
This pressure signal bypasses the periodic cooldown, not explicit cleaner
disabling or the allocator's authoritative capacity checks.

## Command access paths

Compact Hash/Set point edits, List end edits, single-member Sorted Set writes
and bounded String range edits can prepare borrowed after-images. Checked
source values detach from the read arena into ordinary memory before retaining
views across lock or append waits; already-owned values reuse that storage.
Source images and command operands remain immutable through append allocation
waits. The append
funnel consumes each encoder after its final suspension, then publishes the
same complete checked record format. Published records and commit receipts
retain no borrowed payload. Detached ownership keeps queued writers from
retaining the read arena needed by an earlier state-lock owner.
Compact Sorted Sets resolve a requested member and its slot during source
validation because their physical format has no member-to-score index. V2
point edits reuse that slot for deletion and binary-search the final score/member
position; both compact and grouped point encoders borrow the surviving source
intervals into the final after-image without an intermediate payload buffer.
Ordinary existing compact String writes retain key intent and database
admission while releasing worker store state for the old-value read and private
preparation; reacquisition validates logical identity and population, allowing
physical GC relocation. Transactional and external-value preparation retain
their existing locked paths. Promotion uses the owned collection builders.

Whole-Hash replacement (`LAVIK.HREPLACE`) checks existing key/type/expiry and
the preceding grouped decision, but does not load old field payloads. Its
after-image comes entirely from admitted request data. A large replacement
publishes a fresh incarnation through the grouped command decision; a small
replacement may demote to a compact record. The append funnel retires the old
graph after publication while preserving transaction/snapshot ownership. This
does not change the durable format or the incremental HSET/HMSET path.

Whole String reads, full Hash/Set read-only commands, multi-page List and
Sorted Set rank/score ranges, and continuous Stream reply ranges share bounded
read windows for each physical owner of group records. The key owner retains
the routing view, child tasks and output admission; only physical
reads hop to another worker. Each request limits its reads against their
refreshed record owner, including after GC rerouting. A read covers one group,
or a run of adjacent String segments, which the window also limits by bytes.
A run is derived from the current view and never waits for buffer space; if it
cannot be read as planned, its child reads the segments one at a time.
Children consume each page into
admitted output, then release its read lease before making that owner's
capacity available. `HGETALL`, `HKEYS`, `HVALS` and `SMEMBERS` project encoded
entries into an admitted immutable snapshot of packed bytes and offsets,
without an intermediate logical collection or a string allocation per entry.
The result owns the snapshot across worker hops; reply construction borrows
its selected field/value views only while that ownership remains alive.
The parent joins every launched read before returning, including on error,
and rechecks the population and view status after each join. Optional window
admission covers scheduling metadata and task scratch; insufficient headroom
falls back to serial reads without weakening output admission.
Oversized groups retain sequential reads of their payload extents, each routed
to its own owner; the group window does not impose a separate extent-owner limit.
External group assembly also keeps its output in ordinary heap memory so
waiting for extent buffers cannot exhaust the fixed pool.

For [direct compact reads](04-storage-and-recovery.md#reads-and-pins), the
connection worker builds replies synchronously. `SCARD` needs only the index
count. While holding a physical read lease, `HGET` borrows the matched value
and `SISMEMBER` and `SMISMEMBER` use field presence, preserving operand order
and duplicates. Bounded full Hash and Set projections borrow entry views,
while larger projections retain the admitted packed snapshot. No borrowed
payload survives reply encoding. Owner-side fallback reads use owned results.

Hash/Set point operations load each affected prefix group once. Point reads
scan encoded entries and retain only requested values. Multi-field reads group
request positions by routing leaf, fill result slots in command order, and
release each page before loading the next; repeated operands retain repeated results.
Point reads trust published field uniqueness, validate the bounds of traversed
entries, and stop once all requested fields are found. Unused trailing entries
are not scanned. Storage checks payload checksums on records whose persisted
flags enable CRC. Full replies and read-only random selection consume published
leaves without rebuilding field digests or a uniqueness set; the physical loader
still validates record identity, framing and counts. Compact reads use the same
borrowed-entry projections. Writers and strict
materialization/recovery decoders validate every field's uniqueness and route.
Hash/Set field updates and removals validate complete affected
leaves using borrowed entry views, then own only changed replacement pages.
Small replacements retain checked encoded bytes until publication; splits and
oversized entries use owned fields and the bounded-state encoder. Other point
writes decode affected groups. All paths replace only changed groups and any
split-parent retirement records, without retaining user payloads in the index.
HSCAN/SSCAN consume one routing leaf per call and use field digests under the
persisted seed as cursors. Their temporary index borrows fields and values from
the retained payload; only returned entries become owned strings.
COUNT is a hint; equal-digest fields remain in one
response, and empty routing leaves still advance the cursor. Deleting earlier
fields does not shift later fields behind a rank-based cursor. A compact value
has no persisted seed: HSCAN/SSCAN return it whole and end the scan, so a cursor
taken before demotion cannot skip fields. Random field
and member reads sample global ranks using directory counts and load only
selected leaves, retaining draw order and duplicate draws. Only selected entries
are copied. Large negative-count random replies release key intent before
streaming and retain an admitted immutable snapshot of the requested projection
as packed bytes and offsets. Random Set pops
retain and replace only selected complete pages and replicate the chosen
members as deterministic removals. Internal whole-value callbacks still assemble
a logical value and admit its aggregate temporary peak.

Foreground adapters reserve selected-page scratch before decoding. Scanning
List operations and explicit full-image integrations admit their aggregate
temporary peak before retaining pages or creating a serialized copy; metadata
length reads do not require value-sized admission. These temporary reservations
are distinct from persistent side-index charges and from physical read-buffer
ownership. A streamed page result retains its own output capacity charge across
owner hops and reply construction.

Set multi-key aggregation holds all source keys and one command-time expiration
clock. Intersection and difference validate all input types and lengths before
an empty-result decision. Intersection scans the smallest source and probes
membership in the others; difference scans its first source.
Internal page projections traverse immutable routing prefixes in stored order,
without rebuilding public SCAN digest order. Only the current page, membership replies and surviving output remain owned
across coordinator hops. Union validates types while consuming each distinct
source and retains unique output members. SINTERCARD retains
only its count and stops at LIMIT after validating all input types. SORT retains
its source and comparison values, borrows them during selection, and owns only
the requested output projection.
Sorted Set multi-key aggregation still materializes admitted logical inputs and
the aggregate result across coordinator hops. Both aggregation adapters can
reject their admitted working set with OOM. STORE
prepares operation vectors, encoding headroom and canonical replication effects
before deleting its destination. Failure paths release no-longer-needed
working state before compensation and propagate compensation failure rather
than disguising it as an ordinary admission rejection.

List length uses root metadata. V2 index/range reads use page-local offsets
and copy only requested values into owned replies; v1 reads retain sequential
framing validation. Compact Lists use the same indexed body and read contract.
LRANGE opts into immutable byte blocks and element offsets: each selected
page interval is copied once, and multi-page results keep rank order after
out-of-order owner completion. Compact LRANGE uses the same result contract.
The result owns its bytes after source leases and key holds end. Internal
consumers that move individual strings keep the default owned-string output.
Admission covers one owned payload plus reply/page headers and the bounded
task window, independently of read-buffer accounting. Indexed reads retain
their direct single-page path.
Read-only operations retain shared
key intent and an immutable routing view, release worker store state before
page I/O, and validate population and physical record lifetime in the page
loader. Push, pop and indexed replacement load the affected interval, with
neighbour payloads when their links may change. Tail pushes, insertions that fit
one page, pops that leave their single affected page nonempty, and indexed
replacements that retain one page need only their target page. Position searches
consume one page at a time and retain only the result. Pivot searches retain the
matched page and its admission for insertion preparation. Full-range trims use
resident cardinality to return without reading payloads. Other trims, value
removals and within-list moves retain the needed logical contents before forming
a replacement interval. Only changed snapshots enter
the writer, and admitted reply buffers retain their charge across owner hops.

Sorted Set operations use a typed storage interface. Cardinality reads root
metadata. Score lookups project requested scores from selected member-prefix
pages directly into reply positions, preserving duplicate operands and misses.
They retain one checked page at a time and copy scalar scores before releasing
its lease; no member payload or mutation state survives the read. Member
ranks resolve the score through the member index, binary-search page maxima within
the score-bounded interval, and combine the exact member's page offset with the
directory's Fenwick prefix count. Rank ranges start at the directory's selected pages;
score ranges and score counts first seek their candidate interval using
resident score bounds. Read-only rank/score ranges overlap contiguous page
windows under the shared physical-owner limits, then consume decoded results
in requested order. Boundary pages and LIMIT bound speculative reads; optional
window admission falls back to the single-page path. Window children release
physical read leases before joining, while admitted decoded pages and reply
ownership survive until consumption. Other range modes, rank, count, scan and
random selection borrow member bytes from one owned read lease. V2 single-page
ranges and serial fallbacks seek directly by rank or binary-search score bounds.
Score counts use directory totals for fully covered pages and read only partial
boundary pages, where indexed bound positions determine the count. Random
selection accesses selected slots directly, and member ranks binary-search
`(score, member)` within pages selected by the member graph and score directory. Full scans and mutation
preparation retain complete validation; ordinary indexed reads check only the
accessed intervals after the common identity and CRC policy checks.
Ordinary read-only scans trust the writer's member uniqueness without building
a temporary hash set; write preparation and strict decoders retain that check.
Public range replies opt into packed member bytes with separate scores and
offset-based views; they do not require one owned string per returned member.
Rank/score page readers copy borrowed members into page blocks before releasing
the read lease. Indexed serial reads copy the selected contiguous interval
directly into a result block; page windows transfer selected slices and blocks
from their admitted page results.
Reverse order, bounds and LIMIT select the same logical members in either
output representation. Replies retain their admitted buffers through encoding,
including EXEC and Lua. Single-member mutation probes and after-images may
retain validated encoded pages, owning their bytes after the physical read
lease ends. Plans that change page topology materialize mutable entries;
batch and pop planning use owned-member snapshots. Command-local probes retain
admitted source pages containing requested members within a fixed scratch bound
and reuse them in planning. Unrelated or excess search pages are released immediately;
large members retain the ordinary read fallback. Pop selection passes its owned pages
into deletion under the same exclusive key intent. Reuse checks the logical
population and preserves member-index/ordered-index agreement; physical GC
relocation does not invalidate owned payload bytes.
Mixed-score BYLEX preserves global member ordering without a resident member
index by repeatedly selecting
the next member: its work can scale with the collection size times the offset
and result count. Read-only scans retain shared key intent and revalidate their
population without retaining the store mutex. Read-only scans rely on storage
waits and queued window tasks for scheduling, without explicit page-work
checkpoints. Add, increment,
remove and GEOADD use the member index to resolve old scores
before locating ordered source pages and routing final scores against old page
boundaries. Resident score bounds skip unrelated pages; sparse requests
binary-search equal-score pages using their last-member prefixes. Unknown or
ambiguous prefixes require a midpoint page read and exact member comparison,
preserving logarithmic page probes even for long common prefixes.
Within checked pages, sparse member requests
binary-search `(score, member)` while dense batches retain a single scan.
V2 point editors binary-search old and new positions; insertion absence follows
the member graph and resolved source page under the same logical root. Standalone
codec callers without that evidence retain the explicit absence check.
Dense batches coalesce source intervals and share destination boundary reads
against the old logical view, avoiding a separate binary search for every input.
Only changed pages and structural link neighbours remain decoded during
publication; a score
moving across the set does not retain or rewrite its intervening values.
There is no resident per-member index. Scratch scales with requested members,
selected pages and routing metadata; binary-search probes retain at most one
additional page at a time.
Repeated input members and conditional updates are evaluated in request order
before any physical write. Endpoint pops share the typed sparse mutation path across
single-key, multi-key and blocking commands. ZSCAN follows member-prefix routes
when their persisted seed matches the process cursor seed. It retains one
checked leaf, a bounded digest-prefix selection heap and owned output, including
whole collision buckets. After recovery with a different seed it uses two
score-page passes with the same bounded selection, preserving cursor ordering
across compact and grouped representations. GEO point reads (`GEOPOS`,
`GEOHASH`, `GEODIST`) share the member-score lookup; all requested scores are
read under one key intent, including both endpoints of a distance query.
Range removal selects members pagewise under an exclusive key intent and
publishes one sparse mutation after selection and admission complete. Scratch
includes the selected members and affected pages; an oversized removal may
still be rejected before any logical change. Ordinary random reads draw ranks
before loading selected ordered pages and preserve duplicate draw order.
Large negative-count streamed random replies retain their admitted snapshot.
GEO area searches retain the full-logical-value callback with aggregate memory
admission and destination-buffer limits. Their physical rewrite planner still
restricts writes to changed pages and structural neighbours.

## Recovery, reclamation and snapshots

Cold recovery reconstructs grouped objects in ranges of the full key digest.
A shared histogram sizes ranges by physical record count. A digest bucket
stays together even when its history or a single graph exceeds the target.
Scanners mark blocks containing grouped roots or children and revisit them
for each range. Workers finish root selection before routing children, then
finish graph publication before the next range. The key owner keeps at most
one candidate per distinct group of a winning root in the current range.

Children match roots by database and either inline key bytes or a verified
long-key UUID identity. Both the outer transaction and any
command-local batch must have committed. Within the winning incarnation,
the highest revision allowed by the root wins for each complete prefix or
ordered page ID. A Sorted Set's member index has its own revision ceiling,
which can lag its ordered pages. Physical LSN only breaks relocation ties.

After each range drains, recovery reads the original long key for each
winning grouped root. The owner releases the selection tree before building
the directory. Stable ordinals connect the selected pages to their physical
locations and transaction tags through publication and live accounting.
Recovery checks routing coverage and aggregate counts, including retained
parent markers. Under the
[full-device expiration policy](04-storage-and-recovery.md#expiry-and-tombstones),
a graph reconstruction data-loss result may discard only an expired,
unshielded winner, and only with startup expiration authority. Recovery never
falls back to an older root. After allocator recovery, it appends a tombstone
and waits for durable deletion before serving. Only confirmed foreground disk
exhaustion permits skipping that detached-root repair; admission and I/O
failures remain fatal. All other reconstruction errors remain fatal; complete
expired graphs retain ordinary accounting and deletion.

Only reachable external group payloads are validated: an obsolete inline-key
group's value extents may already have been reclaimed while its records block
is still scannable. UUID references remain source-block dependencies so
classification can still resolve the original key. Every live group, root and
extent joins physical-owner accounting before orphan reclamation.

For Sorted Sets, reconstruction requires both complete directories
and validates reachable member snapshots and present extent checksums as well as the
ordered graph. GC, deletion and snapshot pins cover both identity spaces.
Logical collection streams traverse only ordered pages, emitting each member
once; ingestion reconstructs the destination's member index from those pages.

Native full-sync records and their side views use the candidate partition's
locally mapped database epoch before that epoch becomes globally served.
Source command sequence and local group revision remain separate during
this interval and during subsequent physical relocation.

Native sources pin a complete immutable graph and traverse it twice: first
to measure the compact wire image, then to emit bounded transfer chunks.
This avoids storing another aggregate value or changing the durable root to
carry transport-specific size metadata, at the cost of an additional snapshot
read pass. Source handles retain at most one admitted decoded page, and
cancellation waits for active page reads before releasing exact graph pins.
Pre-publication scans remain registered with shutdown through the handoff to
capture ownership or asynchronous release. Every chunk revalidates its session
and population, including chunks borrowed from an already decoded large page.

Framed native collection ingestion decodes the compact wire format into
admitted pages under one outer transaction. Intermediate roots have distinct
local revisions but the same source command sequence. Its undo retains the
original predecessor and current view, plus physical retirement and pin
receipts, without retaining every intermediate routing directory. The final
frame validates the complete byte/count contract before durable commit;
failure or cancellation rolls back the uncommitted graph and prevents
candidate promotion. Aggregate encoded bytes do not require a contiguous
buffer, but metadata, indivisible items and retained receipts still require
memory admission.

GC compares auxiliary identity and exact physical location against the current
side view. Root relocation publishes its matching view synchronously. Source
retirement waits for destination durability and pins, including transaction
cleaning; clearing transaction tags also removes the nested decision tag.

Replacement, deletion, undo, database detachment and replica partition reset
carry the graph's physical retirements with their existing root/epoch decision.
Unchanged groups are not retired. RDB capture retains the historical view and
one admitted, deduplicated list of exact block pins; release uses that same
list without allocating. Each worker exposes at most one opaque collection
stream token, returning one decoded group at a time with a sequential cursor.
The immutable view and pins remain owned until explicit stream completion or
session cancellation; cancellation waits for admitted page reads before
destroying their metadata. Empty prefix-routing pages still advance the
cursor. The RDB encoder borrows page strings and emits bounded file fragments
under a complete-key output lease, preventing interleaving between workers
without materializing a second full collection or serialized page.
Decoded transfer pages reserve retention before I/O from physical payload
length and checked entry counts. A move-only page owns its resulting capacity
charge through output backpressure, independently of token cancellation;
buffers are destroyed before their allowance is returned. Admission failure
cancels the snapshot and cannot replace a previous successful dump.
Shutdown checkpoints persist grouped root and directory metadata, including
active and retired groups, extent manifests, routing links, local revisions,
and both Sorted Set graphs. Startup restores immutable views without reading
group payloads; ordinary reads validate those payloads lazily. Invalid or
incomplete checkpoints discard restored views and reconstruct the graph from
authoritative ordinary records. See [shutdown checkpoints](06-shutdown-index-checkpoints.md).

RDB collection export and import do not require a single aggregate compact
value. File import, Redis-PSYNC RDB population and RESTORE consume admitted
logical pages through the same atomic collection-ingest contract. Ordinary
collection encodings yield bounded pages; quicklists consume one encoded node
at a time. Packed-node decoding first validates and measures its entries
without allocating their vectors, then admits the decoded node and validation
scratch. Individual strings, including packed nodes, retain their size bound.

Startup RDB import waits for queued grouped transaction commits to finish
before marking the imported dataset as saved or admitting clients. This keeps
asynchronous grouped String restores within the imported persistence baseline.

File import owns an open descriptor and bounded read scratch for checksum
validation and object decoding. Saved input positions can be reread without
retaining prior file buffers. The source file remains immutable until import
finishes; RESTORE borrows its retained request payload instead.

The complete validation pass precedes destructive file replacement or changing
a RESTORE destination. Duplicate Hash fields and Set/Sorted Set members are
checked across pages using admitted digest-to-input-position metadata; digest
collisions compare the original decoded identity rather than equating hashes.
The application pass rewinds the immutable input and feeds pages on the key
owner, preserving page charges until consumption. EOF and optional declared
cardinality are part of the atomic commit contract; quicklist node counts are
not mistaken for element counts. RESTORE retains the ordinary RESP request
size limits. Stream RDB ordering and PEL-owner joins use bounded temporary-file
reordering; see [Streams](12-streams.md). Integrations explicitly requesting a
whole compact image retain their materialization limits.

COPY and RENAME retain key intents and transfer an immutable, exactly pinned
grouped source through a single-pass page reader, rather than a whole-value
buffer. The source owner releases both its physical pins and metadata; that
lifetime remains registered with shutdown even while another worker owns the
reader. Population changes invalidate the reader, while deleting the locked
source does not invalidate its captured graph.

Ordinary collection ingestion uses one command-local auxiliary decision across
all input pages, with a separate revision for each intermediate root. Inside
EXEC/Lua it preserves the preceding command journal and waits for the shared
batch decision to become durable only after complete input validation. Failure
leaves that batch uncommitted. Compensating a grouped predecessor publishes a
newer root revision pointing to its original incarnation and pages; restoring
the old revision could lose recovery winner selection. Retirement settlement
preserves the restored pages and earlier commands' receipts, so a later outer
commit cannot resurrect failed input or reclaim the restored graph.

## Source map

Grouped storage remains part of the storage engine, with implementation units
under `src/storage/engine/grouped/` and internal model/codec headers under
`include/lavik/storage/detail/grouped/`. It shares the engine's `Impl`, append
and recovery services; the directory is not an independent public engine API.
The generic `lavik::CowMap`, `FenwickTree` and `CowArray` containers live
under `include/lavik/containers/`; grouped routing directories compose them
with collection invariants. `GroupedObjectIndex` is the storage-level user-key
side table whose views own those directories and physical metadata.
Grouped unit, command, recovery and fault tests live under `tests/grouped/`;
the reusable containers have independent tests under `tests/containers/`.

| Responsibility | Source |
|---|---|
| Compact Hash and Set reply dispatch, borrowed views and physical lease lifetime | `src/redis/command.cpp`, `src/redis/hash_command.cpp`, `src/redis/set_command.cpp`, `src/storage/engine/read.cpp`, `tests/compact_hash_reply_test.cpp` |
| Prefix snapshots, mutation planning and persistent routing | `include/lavik/storage/detail/grouped/hash.h`, `src/storage/engine/grouped/hash.cpp` |
| Owner-local group arbitration, ordered lock sets and waiter lifetime | `include/lavik/storage/detail/grouped/lock.h`, `src/storage/engine/grouped/lock.cpp`, `tests/grouped/lock_test.cpp` |
| Logical collection encodings, shared indexed v2 bodies and per-element validation | `include/lavik/storage/detail/hash_codec.h`, `ordered_compact_codec.h`, `ordered_index.h`; `src/storage/engine/hash_codec.cpp`, `ordered_compact_codec.cpp`, `list_tree.cpp`, `src/redis/zset_command.cpp` |
| Bounded Hash/Set random reads and deterministic sparse Set pops | `src/storage/engine/grouped/hash_random.cpp`, `hash_tree.cpp` |
| Reusable metadata maps, ordinal counts and shared array storage | `include/lavik/containers/cow_map.h`, `include/lavik/containers/fenwick_tree.h`, `include/lavik/containers/cow_array.h` |
| Sparse object index, group locations and immutable metadata ownership | `include/lavik/storage/detail/grouped/object_index.h`, `src/storage/engine/grouped/object_index.cpp` |
| Physical reads, incremental publication, extent streaming and commit dependencies | `src/storage/engine/grouped/read.cpp`, `src/storage/engine/grouped/write.cpp`, `src/storage/engine/grouped/mutation.cpp`, `write.cpp`; `include/lavik/storage/detail/record_payload_cursor.h`, `include/lavik/storage/detail/grouped/commit.h` |
| Shared group-read windows, owner limits and joined result ownership | `src/storage/engine/grouped/read_window.h`, `src/storage/engine/grouped/read.cpp`, `src/storage/engine/grouped/ordered_io.cpp`, `src/storage/engine/grouped/list.cpp`, `src/storage/engine/grouped/zset.cpp`, `src/storage/engine/transfer_api.cpp` |
| Root-only expiration/persistence publication | `src/storage/engine/grouped/metadata.cpp`, `src/storage/engine/grouped/object_index.cpp`, `write.cpp` |
| Fixed String segments and direct byte-range operations | `src/storage/engine/grouped/string.cpp`, `src/redis/string_command.cpp` |
| Foreground scratch admission and pinned key transfers | `include/lavik/storage/detail/grouped/scratch.h`, `src/storage/engine/transfer_api.cpp`, `src/storage/engine/grouped/restore.cpp` |
| Atomic ordinary collection ingestion and command-local compensation | `src/storage/engine/collection_ingest.cpp`, `src/storage/engine/grouped/restore.cpp`, `write.cpp`; `include/lavik/storage/detail/replica_collection_stage.h` |
| Admitted snapshot tokens, sequential page reads and whole-key RDB output ownership | `include/lavik/storage/collection_page.h`, `src/storage/engine/backup.cpp`, `include/lavik/rdb_collection.h`, `src/redis/rdb_collection.cpp`, `src/redis/backup.cpp` |
| Incremental RDB collection parsing, preflight validation and import consumers | `include/lavik/rdb.h`, `src/redis/rdb.cpp`, `src/redis/rdb_import.cpp`, `src/redis/server.cpp`, `src/redis/data_worker_startup.cpp`, `src/redis/command.cpp`, `src/replication/replication.cpp` |
| Native compact wire streaming and transactional grouped ingestion | `include/lavik/storage/detail/collection_compact_stream.h`, `replica_collection_stage.h`; `src/storage/engine/collection_compact_stream.cpp`, `src/storage/engine/grouped/replication_source.cpp`, `replica_collection.cpp`, `replication.cpp` |
| Ordered pages, rank routing and collection command adapters | `include/lavik/storage/sorted_set.h`; `include/lavik/storage/detail/grouped/collection.h`, `include/lavik/storage/detail/grouped/sorted_rewrite.h`; `src/storage/engine/grouped/collection.cpp`, `src/storage/engine/grouped/sorted_rewrite.cpp`, `src/storage/engine/grouped/ordered_io.cpp`, `src/storage/engine/grouped/ordered_mutation.cpp`, `src/storage/engine/grouped/list.cpp`, `src/storage/engine/grouped/zset.cpp`, `sorted_set_api.cpp`, `list_tree.cpp`, `compact_api.cpp` |
| Sorted Set member-prefix reads and atomic dual-index planning | `src/storage/engine/grouped/zset.cpp`, `src/storage/engine/grouped/zset_members.cpp`, `src/storage/engine/grouped/ordered_mutation.cpp` |
| Retirement, undo and database detach | `src/storage/engine/grouped/lifecycle.cpp`, `write.cpp`, `flush_db.cpp`, `replication.cpp` |
| Recovery, GC and historical snapshots | `src/storage/engine/recovery/grouped.cpp`, `recovery/startup.cpp`, `defrag.cpp`, `backup.cpp` |
