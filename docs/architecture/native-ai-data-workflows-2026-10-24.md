<!-- SPDX-License-Identifier: Apache-2.0 -->

# AI data preparation, delivery and retrieval

Status: accepted October 24 maintainer addition at the back of the active queue.
The October 25 ordering decision places
[Foundry integration](native-foundry-integration-2026-10-25.md) after
[everyday analytical completion](phased-execution-plan.md#everyday-analytical-completion)
and immediately before this package. The optional breadth backlog remains
afterward. This is implementation work within the
same SQL/DataFrame, storage, resource and execution model. It does not change
the preceding queue or establish a separate AI engine, released capability,
performance claim or completion of CG-1 through CG-23.

The product workflow is read → filter/join/prepare features → select necessary
vectors, text or media → deliver typed model batches or retrieve matches → keep
results as ordinary ShardLoom data. Model execution remains a separately
declared boundary. Compressed processing before that boundary does not imply
that arbitrary models can consume every Vortex encoding.

## Reuse and provider intake

The [rich-data package](native-rich-data-lifecycle-2026-10-24.md) owns vector and
tensor fidelity, opaque payload ownership, lower precision and exact scalar
vector expressions. This package connects those foundations to model consumers
and relational retrieval; it must not create parallel types or kernels. The
[connected programming model](native-connected-programming-model-2026-10-24.md)
owns plan composition, functions and explicit application batch functions;
[universal I/O](native-universal-io-performance-coverage-2026-10-24.md) owns source,
publication and transport boundaries. Warm source reuse supplies bounded,
generation-checked retained state, not cached query answers.

The current workspace pins Vortex 0.93.0. See the shared
[vector](../../shardloom-vortex/src/native_vector_arrow.rs) and
[tensor](../../shardloom-vortex/src/native_tensor_arrow.rs) boundaries for
the admitted Float16, fixed-shape and variable-shape payloads. Admission is
per type, operation and layout. Model delivery uses the same lazy plan,
[native Arrow stream](../../shardloom-python/src/capsules.rs) and result
ownership as the other Python clients.

### CPU consumer handoff

- [Typed batches](../../python/src/shardloom/_model_batches.py) project the
  declared features, IDs and labels before opening a native frame. Iteration
  requests columnar batches from the existing producer. Plain `iter_batches()`
  keeps its ordinary report delivery. Already collected data and Arrow streams
  enter at the batch boundary. Casts and shape changes need explicit permission.
  Request `writable=True` for an independent copy before mutation.
- [StreamingDataset](../../python/src/shardloom/_model_datasets.py) starts its
  factory on first demand. It applies null policy before worker striding,
  shuffles within bounded consecutive windows, then batches across physical
  chunk boundaries. The same input order, seed, epoch and worker configuration
  reproduce the same sample order. Only the final short batch is eligible for
  `drop_last`. Close the dataset on early exit. For tracked epochs supply a
  `SourceGenerationToken`. With a native file plan, the token must cover
  every selected input, including both sides of a join. The loader checks
  the declaration before reading and the file generations between batches.
  A frame token uses the active context for these checks. Create one in the
  worker when using a spawned process. Metadata checks cannot lock a source.
- `IndexedDataset` retains the projected logical result. Use
  `max_retained_bytes` to cap its referenced Arrow buffers, counting a shared
  buffer once. The cap covers neither temporary allocations nor client memory.
  An overrun fails explicitly. The adapter reads sorted unique positions and
  restores request order and multiplicity, including repeated indices.
  Without a token the retained snapshot is independent of its original files.
  A token opts into source checks on access. Keep the native context open
  when revalidating a frame token.
- Use `DataLoader(..., batch_size=None)` with either
  [PyTorch adapter](../../python/src/shardloom/_torch_datasets.py). Spawn
  requires a serializable plan factory. Only worker zero opens a given stream
  so opaque factories run once. The map adapter supports grouped sampler
  indices and multiple workers. For Hugging Face use
  `as_hf_iterable_dataset(stream).iter(batch_size=...)`. The adapter requires
  the optional `datasets` ArrowExamplesIterable provider and passes Arrow tables
  without fingerprinting a live plan.
- In an environment containing an installed candidate wheel, PyArrow, torch
  and datasets, run `python -IB python/tests/ai_consumer_handoff.py` from the
  checkout. Seven local CPU tests passed on macOS arm64, Python 3.13.13,
  PyArrow 26.0.1, torch 2.16.0 and datasets 5.2.0. They cover duplicate
  identities, labels, empty results, sliced values, isolated writes, spawned
  workers, cancellation and error propagation. The clients stay optional.
  Model execution, accelerator transfer and throughput are outside this proof.

### Single-read splits and historical feature eligibility

On current source, `assign_deterministic_splits` declares native expressions.
It never opens the producer at declaration, extracts a table of distinct values
or joins a mapping back to the input. The first projection computes one
`stable_bucket(group, 10000, seed)` and the next replaces that column with
its label. Both projections belong to the same logical request. The cutoffs
are the floors of 10,000 times the training and cumulative validation fractions.
All missing group keys share one bucket. Timestamp splits use two inclusive
upper bounds and send missing times to test. Neither split overwrites the ID
or key. Group proportions are targets, and skewed groups can change row shares.

The bucket expression is available independently from SQL and the typed
expression API. Version 1 streams `shardloom.bucket.v1` followed by a zero
byte, UTF-8 seed bytes, a single `0xff` byte and the flat relational key
encoding into the shared 64-bit FNV-1a state. It uses the deterministic
sampler's SplitMix64 mixing step and takes the remainder modulo the positive
Int64 count. For example, the UTF-8 group `猫` contributes `s3:猫` and
maps to 1308 with seed `train` and count 10000. Null contributes `n;` and
maps to 1683. Equal signed zeros are one group. A dictionary slot's physical
index never enters the hash. A bucket collision is permitted and conveys no
proof of key identity. Keep the logical key type, seed, algorithm version and
count fixed for reproducible assignment.

**Migration from 1.4.0**. The previous helper used Python representations and
different hashing. Regenerate the entire population's assignments before
combining splits generated on current source with old training data. Persist
the original labels to reproduce an earlier experiment exactly.

`point_in_time_feature_join` uses the [native backward as-of join](native-time-series-completion-2026-10-29.md#optional-validity-start-for-a-backward-lookup).
Publication time ranks the candidates. A supplied effective time must also be
present and no later than the observation. A future or absent start cannot
mask an older eligible record. Test data includes unsorted, equal and missing
times, strict and inclusive comparisons, different tolerances, a one-shot
input with null keys, row group boundaries and actual spill-file readback.

### Fit once and apply the same feature state

`FeaturePipelineSpec` declares unique numeric and categorical columns on one
training population. Split that population before fitting. `fit` declares
one projection and one ungrouped reduction over the requested features. The
query returns one row containing only the required statistics and vocabularies.
A one-shot source is consumed once. A projected Parquet scan verifies the
physical leaf count separately. Callers own the saved model, including the
complete vocabulary of each categorical feature. Exact medians and large
vocabularies have a real state cost. A single result row can still be large.

Numeric features accept primitive numbers and Decimal128. Decimal features
enter the model as Float64. The shared `avg_exact` reducer uses the same
coefficient and final rounding as moving window averages. This preserves
integer units and small terms across cancellation. Ordinary `avg` keeps its
existing summation contract. Centered moments determine the population
deviation. Missing rows contribute a second population of identical values
when scaling. An empty training column uses the declared constant. An empty
or constant scaled population uses a unit denominator. Training rejects
nonfinite values even under an extended floating-point session.

The shared `collect_set` reducer reuses the DISTINCT directory or the ordered
spill records. It returns ascending non-null values under the native key
order. Each fitted vocabulary assigns consecutive IDs from one. Unknown and
null IDs are separate and cannot overlap learned values. Applying a nonempty
vocabulary declares one typed many-to-one left join. Empty vocabularies use
the null and unknown IDs directly. A final projection replaces numeric
features and preserves the other columns and their order. No model parameters
are learned from inference rows.

**Migration from 1.4.0**. Refit from the same training population before
using `shardloom.ai_fitted_feature_pipeline.v2`. Numeric categories follow
numeric order, binary keys have a lossless representation, and signed zeros
share one identity. Keep the new mapping with any downstream model that
uses it. The reader rejects older files, duplicate JSON fields, invalid
parameter shapes, nonfinite or nonpositive scales and category keys that
would change under the saved type. Inference may include additional columns
but must provide all trained features with their original types.

```python
from shardloom.ai import FeaturePipelineSpec, FittedFeaturePipeline

spec = FeaturePipelineSpec(
    numeric_columns=("amount",),
    categorical_columns=("region",),
    impute_strategy="median",
)
fitted = FittedFeaturePipeline.fit(ctx, training, spec)
fitted.save("features.json")
features = FittedFeaturePipeline.load("features.json").transform(ctx, scoring)
```

### Retrieval over one eligible population

Current source uses the existing scalar expressions, observations, windows,
joins and bounded ordering in [one plan](../../python/src/shardloom/_retrieval.py).
Eligibility runs before scoring. A query supplies finite coordinates in a
plain floating list. A typed embedding first needs an explicit
[`VECTOR_VALUES` decision](../reference/vector-expressions.md#filtered-retrieval-and-embedding-identity).
Matching space labels alone cannot strip model identity. The vector kernels
own width, null, zero-norm and rounding semantics. Retrieval rejects
nonfinite eligible scores under either floating-point policy. Exact retrieval
excludes null scores. It sorts L2 distance ascending and dot product or cosine
descending. Equal scores use ascending ID with nulls last, then input order.
Equal or absent IDs do not multiply rows because no payload join is needed.

```python
from shardloom.ai import VectorRetrievalSpec, exact_vector_search

spec = VectorRetrievalSpec(
    "id", "v", [3.0, 4.0], k=10, eligibility_predicate="eligible",
    payload_columns=("title",),
)
rows, proof = exact_vector_search(context, documents, spec)
```

A [source ranking](native-shared-performance-2026-10-29.md#computed-ordering-and-direct-payloads)
can keep ordering keys and absolute source positions before reading payloads.
`proof["late_payload_fetch"]` requires payloads and evidence from this ordering.
An inner sort alone cannot set the flag. In-memory sources and plans with
stateful stages can preserve output identity without a deferred file read.

**Hybrid retrieval.** Eligible IDs must be unique non-null integers or
strings with the index's key type. An observation compares the full row
count with the distinct ID count in the same execution. A left join adds BM25
matches. A missing score contributes zero. A row must have at least one
present signal with positive weight. Null scores never take ranks from
other rows. The default reciprocal rank fusion sums `weight / (rrf_k + rank)`
with one-based ranks and ascending ID ties. Weighted fusion divides each
present signal by its largest absolute eligible value, using one for a
zero denominator. L2 instead contributes `weight / (1 + distance)`. Final
scores sort descending with ascending ID ties. Weights are finite,
nonnegative and have positive finite sum. Hit counts include signals
with zero weight. The tests check the actual scores and payloads, including
text-only matches and an ineligible best vector.

### Native lexical integration contract

`LexicalIndex` retains native posting lists in an open context. Building,
loading and querying them use ordinary ShardLoom requests and the same
memory budget as other queries. The pinned Vortex provider supplies lists,
variable-width arrays and file I/O. It has no admitted BM25 or document
tokenizer. The [index plan](../../python/src/shardloom/_lexical_queries.py)
uses the shared expression registry, list expansion, grouping, joins and
bounded ordering. Only scalar metadata and the requested hits need to
cross the Python result boundary.

```python
import shardloom as sl
from shardloom.ai import LexicalIndex, SourceGenerationToken

with sl.context(transport="native") as ctx:
    docs = ctx.read_parquet("corpus/*.parquet")
    index = LexicalIndex.build(ctx, docs, id_column="id", text_column="body")
    index.save("indexes/terms.vortex")
    hits = index.search("order status", k=10)

with sl.context(transport="native") as ctx:
    current = SourceGenerationToken.from_frame(ctx.read_parquet("corpus/*.parquet"))
    index = LexicalIndex.load(ctx, "indexes/terms.vortex", source_generation=current)
    same_hits = index.search("order status", k=10)
```

Corpus statistics include every document, including those with null or
empty text. Each distinct query term contributes once. Restrict the corpus
itself to documents authorized for the same audience. Filtering hits by
`eligible_ids` does not conceal corpus statistics.

Local Vortex, Parquet, Arrow IPC and ORC inputs are tracked automatically.
Use the active frame to capture the same generation when reopening.
`from_paths` can explicitly cover individual files. Use `from_frame` for
directories, globs and manifests. In-memory inputs require the caller to
manage versioning. Source checks compare file metadata and selected paths.
The caller must also track changes to filters, transforms and in-memory data.
Rebuild older indexes for `shardloom.ai_lexical_index.v3`. Save the new
file outside the input collection. A failed validation preserves the prior
file. A memory refusal reports `SL_RESOURCE_BUDGET_EXCEEDED`.

- `ALNUM_TOKENS` emits maximal nonempty ASCII letter or digit runs, preserving
  order, repetitions and case. Null text gives a null list. Empty or
  punctuation-only text gives an empty list. Case normalization, when
  requested, uses the same native `LOWER` expression on documents and queries.
  `LOG1P` computes the Float64 natural logarithm of one plus its input under
  the session float policy. `SUM_EXACT` shares `AVG_EXACT`'s native total
  for the same input and filter. It uses a unit divisor to round the sum
  once. Query order and partial reduction order cannot break score ties.
  `LIST_LENGTH` uses the pinned Vortex list-length expression directly.
  It reads offsets, sizes or the fixed width and preserves parent validity.
  No vector metadata or component interpretation is implied.
- The plan counts documents and distinct IDs before expansion. Missing or
  duplicate IDs fail even for documents without terms. A second observation
  counts real tokens before grouping. Each term has one row with aligned
  lists of IDs, frequencies and lengths in ID order. A semi join selects
  posting lists before expansion. Eligibility restricts the winners. Both
  search surfaces use the same BM25 expression and global corpus statistics.
- The context owns the index and its memory limit. Saving publishes a single
  native Vortex file after independent readback. Reopening uses an explicit
  context. Validate the version, tokenizer, schema, generation, frequencies,
  unique postings and corpus totals before use. Saved metadata gives no
  authority to read source paths. Reject stale generations through completion.
  Readers must never observe partial state.
- Use the bound plan's active local sources. Source checks must not run a
  batch producer or retain its input. Track the generation of each selected
  file and its path, the order and membership of collections, and manifest
  files themselves. Resolve membership through the same native Vortex and
  compatibility file inventories that execution uses. Keep the recipe with
  the caller and store only its comparison value in the index. A supplied
  token for a manifest file alone cannot prove its members. Check that a
  publication cannot change an input file or its membership. Source checks
  are metadata comparisons and provide neither locking nor authentication.
- Verify ordered hits and scores against hand calculations including empty
  documents, repeated terms, non-ASCII separators, nulls, ties and restricted
  populations. Check single-use inputs, bounded output, resource refusal,
  corrupt files, atomic failure and reloading into a fresh context. Avoid any
  per-document Python conversion of the corpus or posting lists.

### Explicit affine comparison contract

Item 22 uses the existing quantized vector type and the same Rust expression
registry as ordinary SQL. The pinned Vortex 0.93.0 dependencies supply the
extension, struct, list and buffer providers. The workspace has no admitted
TurboQuant kernel for the per-vector affine contract. Keep dense vectors
unchanged unless a caller explicitly asks for derived codes.

The evaluator compares **one** eligible population. Each present dense
Float16/32/64 vector uses its actual component width for raw payload size.
Int8 uses one byte per component plus a four-byte Float32 scale and a one-byte
zero point. Count every encoded vector, including zero norms. Exclude storage
headers, list offsets, validity and allocator overhead from both sizes. Require
exact values for sizes, all returned IDs, ties and recall on small independent
fixtures. All-constant vectors, mixed signs, parent and component nulls, empty
inputs, extreme scale rejection and a deliberately omitted exact winner are
mandatory controls. Reject duplicate or missing eligible IDs. Raw and derived
scores use the same native metric and eligibility. Rescoring can reorder only
the selected candidates.

Admit one source traversal per evaluation, with the usual memory grants,
cancellation and no fallback. Ranking may retain scalar scores, native ordering
state and IDs. Only bounded result IDs and totals may cross into Python.
Measured runtime and file compression remain separate acceptance questions.
The evaluator makes no automatic representation choice or ANN guarantee.

For a present nonzero vector include zero in the observed range, round
`(high - low) / 255` to the stored positive Float32 scale, and compute the
signed zero point from `-128 - low / scale`. Each code is derived from
`value / scale + zero_point`. Round both integer conversions to nearest
with ties to even and clamp to the Int8 range. A vector of zeros or an empty
vector uses unit scale and zero point 0. A parent null or any null component
yields a null encoding. A present dense list still contributes its physical
width to the raw byte count. The denominator of recall is the number of
exact hits up to K. With no exact hits the reported recall is zero.

```python
from shardloom.ai import evaluate_scalar_quantized_retrieval

quality = evaluate_scalar_quantized_retrieval(
    context, documents, spec=spec, rescore_candidates=30,
)
```

The v2 evaluator ranks the reference and reconstruction from one input and
returns up to K IDs for each reported ranking. Optional rescoring uses the
exact order within at least K shortlisted candidates. The evaluation computes
all reference scores, even if rescoring is disabled. A dot-product test uses
`[0, 1]` against `[255, 0.49]` and `[1, 0.48]`. The first document wins
exactly. Its small coordinate rounds to zero, so a shortlist of one drops
it. A shortlist of two recovers it. The [conversion tests](../../python/tests/test_native_vector_affine_binding.py)
also reopen Vortex, Parquet and Arrow IPC outputs and check the codes,
metadata, parameters and reconstructed values. These are local correctness
checks on the explicit representation. They establish no throughput gain.

### Earlier provider reviews

Historical 0.85 source review: the supplied upstream review identifies
concrete Vector/FixedShapeTensor types, vector scalar functions and a brute-force
similarity-expression helper. Verify their exact crate/version, features,
registration, null/shape/precision behavior and callable path before choosing
reuse. Upstream development source, a published 0.74.0 TurboQuant package and
current Python documentation are distinct evidence; none certifies a ShardLoom
interface. The installed 0.85.0 preview edition lists tensor/vector type and
function IDs, but those edition declarations alone are not callable
implementation proof. In 0.90 the preview declaration is empty; that does not
establish the availability or absence of separate optional provider APIs. The 0.90 scan `StrictSortedBuffer` requires strictly increasing
indices, reinforcing the indexed adapter's reorder/duplicate-restoration contract.
A cosine-threshold full-scan helper is not a top-K operator
or ANN index. Keep upstream providers inside approved `shardloom-vortex`
boundaries with dependency/license review and native certificates.

The [controlled 0.90 refresh](native-vortex-provider-refresh-2026-10-24.md)
records the baseline at that time. Verify each type against its own admission
evidence on the pinned release. Retain this package's logical result identity,
arbitrary sample-order/duplicate restoration, epoch and ownership contracts;
upgrading the scanner does not implement those consumer semantics by itself.

## Ordered implementation and acceptance

1. **Model-ready typed batches.** Connect ordinary query results to declared
   feature columns, labels, shapes, element types and null policy. Preserve
   feature order, row identity and tensor metadata; specify casting, ragged
   values and invalid-shape failures. Consume native batches without a Python
   row reconstruction step. Keep conversions explicit for compressed, nullable
   or incompatible layouts. Use CPU execution first while representing device
   ownership and transfers. A writable consumer must receive exclusive ownership
   or an admitted copy; it must not mutate immutable shared ShardLoom owners.
   Test consumer mutation, slices, source/result drop and last-owner release.
   Do not make an unconditional zero-copy or GPU claim.
2. **Streaming, then indexed dataset adapters.** Start with a streaming dataset
   over the result-batch contract. Add optional PyTorch and Hugging Face adapters
   that consume the executed ShardLoom plan, including its joins and filters;
   reopening the original source through another library cannot replace it.
   Then add indexed batches with requested order and duplicate multiplicity:
   map logical result identities to source/retained-result regions, read sorted
   unique indices as required by the admitted provider, and scatter back to the
   requested sequence. Source row numbers are not post-join result identities.
   When an arbitrary plan needs an indexable retained result, create it explicitly
   under existing ownership, memory and spill contracts. Hold a stable generation
   for an epoch; define changed-source failure, restart, worker partitioning,
   seeds, sample count and final-batch behavior. Full shuffle and bounded-buffer
   shuffle are different contracts. Verify no worker-induced duplicates or losses,
   exact requested duplicates, reproducibility and cancellation/early close.
3. **Feature preparation with persisted fitted state.** Add stable feature
   assembly, imputation, scaling, category mapping and reproducible train/
   validation/test splits through shared expressions and reducers. Fit only the
   declared training population; persist parameter values, algorithm/version,
   schema, feature order, category identity and null/unknown-category behavior.
   Reapply that state after reopening, without refitting each batch or inference
   input. Physical per-chunk dictionary codes are not semantic model category IDs.
   Cover deterministic group/time splits and prevent leakage across memberships.
   Build point-in-time joins on the temporal package, testing both economic
   effective time and application availability time. Late-arriving information
   must not become a historical feature merely because its effective date is old.
4. **Exact retrieval in ordinary plans.** Compose admitted vector expressions
   with eligibility/authorization filters, ranking/top-K and late payload fetch.
   Define metric, dimensions, embedding-space compatibility, accumulation type,
   null/non-finite/zero-norm behavior and ties through the shared expression
   contract. Ordinary numeric vectors need no invented model identity. Exact
   search works without an index. Eligibility must define the searched population;
   global top-K followed by discarding ineligible rows is not equivalent.
   Verify complete scores and identities against an independent exact reference,
   including selective filters, duplicates, ties and fewer than K eligible rows.
5. **Lexical/hybrid retrieval and optional compact representations.** Add a
   distinct full-text path with declared tokenization, normalization, ranking
   and index-generation/refresh semantics, then an explicit hybrid ranking rule.
   Substring matching alone is not full-text retrieval. Bind indexes to source
   generations, authorization and publication/cleanup contracts. Investigate
   TurboQuant after exact vectors and batch delivery: preserve the original
   logical vector by default and make lossy codes an explicitly selected derived
   column or index representation with scheme/version metadata. Freeze finite
   storage, encoding/decoding, query-cost and quality gates before the experiment.
   Record recall/ranking quality against the exact eligible population, including
   any candidate rescoring. Rescoring cannot recover omitted candidates and does
   not make approximate retrieval globally exact. Retain a justified optional
   representation or record an evidenced rejection; a permanent report-only
   feature flag does not complete the investigation.

Alongside these groups, expose dataset/schema discovery, plan validation,
resource/permission-bound execution, bounded preview and retained/exportable
result handles through existing query and diagnostic APIs. The
[`agent contract pack`](agent-contract-pack.md) is report-only; reuse its
contracts instead of adding another overlapping report catalog. An optional
tool-protocol adapter must call the same operations. Large results stay behind
handles, with authorization, lifetime and cancellation enforced. Documents and
data are untrusted inputs, not authority to execute actions. Planning must not
silently invoke a model or a natural-language executor.

Batch inference follows usable delivery as an explicit extension of the queued
application-function boundary. Define model initialization, schemas, stable
record alignment, batch size, cancellation, errors and retry/idempotency behavior.
Remote models additionally require declared credentials, egress and cost limits.
ShardLoom owns the surrounding data computation; the supplied model owns
prediction. Model training frameworks, a feature-store service, automatic model
selection, OCR/media interpretation and GPU implementation are not prerequisites.
No model call, credential setup or external effect is authorized by this document.

## Evidence and completion

Use a mixed dataset with record IDs, labels, quality fields, text, vectors,
opaque media bytes and nested model-output records. Ordinary selection must
avoid unneeded vector/media work; selected values must survive retained results,
streaming/spill, writing and separate-process reopening. Coordinate flexible
nested output with the rich-data type contract. A Variant roadmap entry does not
establish an admitted provider or justify silently discarding unknown fields.

Extend existing conformance tooling with five connected workloads: typed batch
delivery from a joined/filtered query; repeated streaming and indexed epochs;
fit → persist → reopen → apply with group/time splits and availability-aware
features; exact filtered retrieval with late payloads; and lexical/hybrid search
with an independently assessed compact-representation experiment. Use real
optional consumer clients for handoff checks. Verify full values, identity,
shape, nulls and order, including empty inputs, repeated indices, source changes,
consumer mutation, worker failures, memory pressure, spill and partial publication.

Measure training-batch throughput, repeated-epoch cost, bytes read/decoded/copied,
peak memory, retrieval engine time and quality, and round-trip fidelity. Freeze
scale, consumer version, resource limits, reference semantics and finite
acceptance gates before comparison. PulseWeave/capillary work shaping and dynamic
admission apply through shared scan, state and delivery components where measured
work warrants them; metadata pruning and late payload access come first.
Full43 remains the isolated engine-time regression check and cannot establish
AI-workload value. Run focused provider/public-consumer tests followed by the
required formatting, workspace lint/tests and native-feature gates for changed
code. Capability and documentation updates follow proved behavior; move completed
checklists to the existing ledger with source-bound evidence. No external engine
fallback, package publication or superiority claim follows from queue intake.

## Primary references

- [Vortex scan I/O](https://docs.vortex.dev/api/python/io) documents sorted,
  non-null row indices and strictly increasing indices for its Arrow scan.
  The implementation must verify the selected pinned Rust/provider contract.
- [Vortex Hugging Face Datasets](https://docs.vortex.dev/api/python/datasets)
  documents streaming integration and scan selection; it is an integration
  reference, not permission to bypass the ShardLoom plan.
- [PyTorch data loading](https://docs.pytorch.org/docs/2.14/data.html) describes
  indexed/iterable datasets and multi-worker loading.
  [PyTorch DLPack](https://docs.pytorch.org/docs/2.14/dlpack.html) documents shared
  memory and mutation effects, which require deliberate ownership at handoff.
- [Polars `to_torch`](https://docs.pola.rs/api/python/stable/reference/dataframe/api/polars.DataFrame.to_torch.html)
  supports tensor/dataset handoff and labels the interface unstable. It provides
  a consumer-facing comparison target, not a ShardLoom dependency.
- [Published Vortex TurboQuant documentation](https://docs.rs/vortex-turboquant/latest/vortex_turboquant/)
  identifies version 0.74.0 and an MSE-focused lossy representation without QJL
  residual correction. Recheck exact version compatibility before integration.

RFCs 0011/0013/0014/0021/0023 and 0033–0035 govern extensions, ownership,
resource/effect policy and user/remote interfaces. Settle missing persistent
fitted-state, indexed-result and search-index contracts before their respective
implementation groups; avoid creating a parallel execution or resource system.
