### Previous versions:
- [v2026-08](https://github.com/marcin-krystianc/ParquetFooterPlayground/tree/v2026-08)

# Parquet footer benchmarks (2026)

Parquet ([file format docs](https://parquet.apache.org/docs/file-format/)) stores its metadata
footer as a nested array of Thrift structs, which forces a reader to decode the whole footer even
when it only wants the byte offsets of a few columns. This benchmark measures the read cost of
alternative footer layouts and encodings, as input to designing a new footer format. Read cost is
the time to obtain `data_page_offset` and `total_compressed_size` for a projected subset of
columns.

Two sweeps compare footer encodings: `current`, `soa`, and three FlatBuffers SoA
variants (`soa_fb`, `soa_fb_lz4`, `soa_fb_lz4_verified`). One sweep varies the number of columns,
the other the number of row groups. Both also measure a second category, FileMetaData producers,
over a real Parquet file: `pyarrow`, which parses the whole footer with no projection, and
G-Research PalletJack, which reads only the projected row groups and columns through an index.

The FlatBuffers SoA footer is read by a native C++ reader (`native_build/shim.cpp`) via three
angles: soa_fb (uncompressed, unverified), soa_fb_lz4 (LZ4_FRAME-compressed via the pyarrow
codec, decompressed in C++ with liblz4), and soa_fb_lz4_verified (adds the generated
FlatBuffers verifier before the scan). soa_fb_lz4 vs soa_fb isolates the compression cost;
soa_fb_lz4_verified vs soa_fb_lz4 isolates the verification cost. The Python flatbuffers
package + flatc `--python` accessors (`flatbuffers_gen/`) are used only to BUILD the footer;
flatc `--cpp` generates the reader's header at build time.

## Setup
Build the native extension once before running:

```bash
python setup.py build_ext --inplace
```

That requires the thrift compiler, libthrift, a C++ compiler, Cython, and (for flatbuffers)
flatc + libflatbuffers-dev + liblz4-dev, plus the flatbuffers package.

Every run recomputes all timings from scratch. Run as a script to render the plots and tables:

```bash
python parquet_footer_benchmarks_2026.py
```

PS (Ubuntu + uv):

```bash
apt-get install libflatbuffers-dev liblz4-dev thrift-compiler libthrift-dev g++
uv sync
uv run --with setuptools --with wheel --with cython python setup.py build_ext --inplace
uv run python parquet_footer_benchmarks_2026.py
```

## Formats explained

A Parquet footer stores, per column chunk, where that chunk's data lives (data_page_offset)
and how big it is (total_compressed_size), plus type/encoding/row-count bookkeeping. A
"projected" read wants those fields for only a subset of columns. The formats below differ in
how the footer is laid out and therefore in how cheaply a projected read can reach just the
wanted chunks.

- current — the layout Parquet uses today. Nested array-of-structs: FileMetaData -> row groups ->
  columns -> one `ColumnMetaData` struct per chunk, serialized with Thrift's compact protocol.
  The protocol is linear, so to read any column you must decode every field of every chunk from
  the front. Cost grows with the whole footer, not with how many columns you asked for.

- soa (struct-of-arrays) — instead of one struct per chunk, store one parallel array per field
  across all chunks: all data_page_offsets together, all total_compressed_sizes together, and so
  on. Still Thrift compact and still decoded whole, but dropping the repeated per-chunk field
  tags makes it markedly smaller and faster to decode than "current".

- soa_fb — the same struct-of-arrays layout encoded with FlatBuffers instead of Thrift.
  FlatBuffers stores fixed-width vectors that are addressable in place: there is no decode pass,
  the reader points at the buffer and indexes the two vectors it needs at the selected chunk
  positions. This variant is uncompressed and trusted (the buffer is read without validation).

- soa_fb_lz4 — the soa_fb footer compressed with LZ4_FRAME. Smaller on disk, but LZ4_FRAME is not
  random-access, so the reader must decompress the whole footer into memory before the in-place
  scan. Isolates the size/speed cost of compression versus soa_fb.

- soa_fb_lz4_verified — soa_fb_lz4 plus a run of the generated FlatBuffers verifier
  (bounds/offset checks over the buffer) before reading. This is the safe way to read a buffer
  from an untrusted source; the gap to soa_fb_lz4 is what that safety costs.

- pyarrow — the un-accelerated baseline. Parse the entire real Parquet footer with Arrow and
  build a full FileMetaData object graph on every call, with no projection. This is what reading
  metadata costs today without any acceleration.

- palletjack — G-Research PalletJack. A one-time sidecar index built over a real Parquet file's
  metadata. Read fetches only the selected row groups/columns through the index instead of
  parsing the whole footer, so it accelerates the pyarrow baseline and converges to it as the
  projection approaches 100%.

### current vs soa layout

Note, that these diagrams show only the placement-info fields this benchmark reads.
See `footer-core-current.thrift` and `footer-core-soa.thrift` for the full
field lists.

- `current` is array-of-structs: one `ColumnMetaData` struct per chunk, each carrying its own
copy of every field.

```text
FileMetaData
|
+-- row_groups[0]
|     +-- columns[0].meta_data -> ColumnMetaData { type, codec, num_values,
|     |                             total_uncompressed_size, total_compressed_size,
|     |                             data_page_offset, ... }
|     +-- columns[1].meta_data -> ColumnMetaData { same fields, own copy }
|     +-- columns[N].meta_data -> ColumnMetaData { same fields, own copy }
|
+-- row_groups[1]
|     +-- columns[0].meta_data -> ColumnMetaData { ... }
|     +-- columns[1].meta_data -> ColumnMetaData { ... }
|     +-- columns[N].meta_data -> ColumnMetaData { ... }
|
+-- row_groups[G] ...
```

- `soa` is struct-of-arrays: one parallel array per field, shared across all chunks. Chunks are
column-major, index `c * num_row_groups + g` (`ColumnChunkMatrix`, `footer-core-soa.thrift`).

```text
FileMetaData
|
+-- row_groups: RowGroupMatrix
|     num_rows            [ g0, g1, g2, ... gG ]            one i64 per row group
|
+-- chunks: ColumnChunkMatrix        index = c * num_row_groups + g
      data_page_offsets         [ chunk0, chunk1, chunk2, ... chunkN ]
      dictionary_page_offsets   [ chunk0, chunk1, chunk2, ... chunkN ]
      total_compressed_sizes    [ chunk0, chunk1, chunk2, ... chunkN ]
      total_uncompressed_sizes  [ chunk0, chunk1, chunk2, ... chunkN ]
      num_values                [ chunk0, chunk1, chunk2, ... chunkN ]
      codecs                    [ chunk0, chunk1, chunk2, ... chunkN ]
```

## Reading these tables

Values are `read_ms`: fastest wall-clock milliseconds over REPEATS runs. Note that the two categories
are NOT directly comparable to each other:

A) **Offset/size scanners** - decode the footer and SUM `data_page_offset` +
   `total_compressed_size` over the projected columns (return three integers):
- current — native Thrift C++ — decodes the WHOLE footer (compact protocol is linear)
- soa — native Thrift C++ — decodes the whole struct-of-arrays footer
- soa_fb — native FlatBuffers C++ — reads the uncompressed SoA footer directly and sums the
             two chunk vectors over the selected columns. Buffer is trusted (no verification).
- soa_fb_lz4 — same, but the footer is LZ4_FRAME-compressed; the reader decompresses the whole
             footer (C++ liblz4) before the scan.
- soa_fb_lz4_verified — same as soa_fb_lz4, but runs the generated FlatBuffers verifier
             (`VerifyFileMetaDataBuffer`) before the scan.

B) **FileMetaData producers** - return a full pyarrow `FileMetaData` object graph (one
   ColumnChunkMetaData per selected chunk); much heavier per chunk than a sum:
- pyarrow — baseline — parses the WHOLE real Parquet footer every call (no projection),
             so `read_ms` is flat across projection_pct. This is the un-accelerated cost.
- palletjack — reads metadata for ONLY the selected row groups +
             columns via its index, so it accelerates the pyarrow baseline and converges
             to it as projection -> 100%. (columns / row-groups sweeps only.)

Each sweep prints two tables: `read_ms` (by projection) and `footer_bytes`, plus a chart for
each. The `footer_bytes` is the serialized footer size each producer emits (independent of
projection). It is a size-on-disk metric, not necessarily the bytes touched by a projected read.


## COLUMNS sweep — 100 row groups fixed

![COLUMNS sweep — 100 row groups fixed](columns_sweep.png)

**read_ms**

```text
format                           current    soa  soa_fb  soa_fb_lz4  soa_fb_lz4_verified  pyarrow  palletjack
projection_pct n_columns chunks                                                                              
10             4         400       0.050  0.014   0.000       0.006                0.006    0.187       0.058
               8         800       0.091  0.025   0.000       0.011                0.011    0.363       0.056
               16        1600      0.190  0.051   0.000       0.021                0.022    0.715       0.101
               32        3200      0.352  0.097   0.000       0.044                0.042    1.480       0.150
               64        6400      0.671  0.188   0.001       0.060                0.063    2.693       0.266
               128       12800     1.390  0.377   0.001       0.100                0.100    5.318       0.612
               256       25600     2.898  0.761   0.001       0.194                0.195   10.568       1.177
               512       51200     5.809  1.577   0.003       0.412                0.412   21.985       2.240
               1024      102400   11.116  2.986   0.005       0.805                0.800   43.629       4.255
90             4         400       0.050  0.014   0.000       0.006                0.006    0.187       0.185
               8         800       0.096  0.027   0.001       0.011                0.011    0.363       0.310
               16        1600      0.179  0.049   0.001       0.021                0.022    0.748       0.606
               32        3200      0.344  0.097   0.002       0.040                0.040    1.454       1.258
               64        6400      0.699  0.189   0.003       0.062                0.062    2.721       2.419
               128       12800     1.388  0.375   0.005       0.102                0.102    5.384       4.853
               256       25600     2.804  0.752   0.010       0.202                0.203   10.902       9.536
               512       51200     5.720  1.538   0.019       0.414                0.417   21.913      19.680
               1024      102400   11.323  3.071   0.039       0.825                0.832   43.969      39.391
```

**footer_bytes**

![COLUMNS sweep — 100 row groups fixed — footer size](columns_sweep_bytes.png)

```text
format             current       soa    soa_fb soa_fb_lz4 soa_fb_lz4_verified   pyarrow palletjack
n_columns chunks                                                                                  
4         400      10.9 kB    6.7 kB   19.0 kB     7.1 kB              7.1 kB   43.8 kB    47.1 kB
8         800      21.6 kB   13.4 kB   36.8 kB    14.1 kB             14.1 kB   86.1 kB    91.1 kB
16        1600     42.9 kB   27.0 kB   72.5 kB    27.5 kB             27.5 kB  171.4 kB   179.8 kB
32        3200     86.8 kB   55.3 kB  143.9 kB    55.4 kB             55.4 kB  342.3 kB   357.4 kB
64        6400    173.5 kB  111.0 kB  286.6 kB   110.0 kB            110.0 kB  683.9 kB   712.5 kB
128       12800   348.2 kB  223.4 kB  572.0 kB   220.7 kB            220.7 kB    1.4 MB     1.4 MB
256       25600   696.2 kB  447.4 kB    1.1 MB   439.8 kB            439.8 kB    2.8 MB     2.9 MB
512       51200     1.4 MB  896.1 kB    2.3 MB   881.0 kB            881.0 kB    5.6 MB     5.8 MB
1024      102400    2.8 MB    1.8 MB    4.6 MB     1.8 MB              1.8 MB   11.2 MB    11.7 MB
```

## ROW-GROUPS sweep — 100 columns fixed

![ROW-GROUPS sweep — 100 columns fixed](row_groups_sweep.png)

**read_ms**

```text
format                              current    soa  soa_fb  soa_fb_lz4  soa_fb_lz4_verified  pyarrow  palletjack
projection_pct n_row_groups chunks                                                                              
10             4            400       0.058  0.024   0.000       0.007                0.007    0.345       0.028
               8            800       0.097  0.034   0.000       0.010                0.011    0.499       0.048
               16           1600      0.193  0.067   0.000       0.017                0.018    0.848       0.092
               32           3200      0.362  0.129   0.000       0.034                0.032    1.517       0.147
               64           6400      0.686  0.195   0.001       0.049                0.049    2.847       0.285
               128          12800     1.384  0.376   0.001       0.096                0.097    5.308       0.571
               256          25600     2.861  0.745   0.001       0.197                0.198   10.429       1.161
               512          51200     5.643  1.459   0.002       0.394                0.394   21.489       2.166
               1024         102400   11.342  2.943   0.004       0.815                0.810   43.231       4.553
90             4            400       0.056  0.023   0.001       0.006                0.007    0.325       0.219
               8            800       0.098  0.034   0.001       0.010                0.011    0.488       0.362
               16           1600      0.236  0.086   0.002       0.023                0.024    0.850       0.696
               32           3200      0.360  0.104   0.001       0.029                0.030    1.574       1.292
               64           6400      0.704  0.197   0.002       0.050                0.054    2.830       2.425
               128          12800     1.378  0.371   0.005       0.098                0.099    5.242       4.723
               256          25600     2.824  0.733   0.009       0.199                0.201   10.549       9.502
               512          51200     5.640  1.472   0.017       0.406                0.409   21.830      19.509
               1024         102400   11.434  2.975   0.033       0.838                0.840   43.279      39.553
```

**footer_bytes**

![ROW-GROUPS sweep — 100 columns fixed — footer size](row_groups_sweep_bytes.png)

```text
format                current       soa    soa_fb soa_fb_lz4 soa_fb_lz4_verified   pyarrow palletjack
n_row_groups chunks                                                                                  
4            400      12.4 kB    8.2 kB   24.0 kB     9.6 kB              9.6 kB   50.1 kB    53.9 kB
8            800      22.7 kB   14.7 kB   41.6 kB    16.0 kB             16.0 kB   92.6 kB    98.0 kB
16           1600     44.2 kB   28.4 kB   76.9 kB    29.6 kB             29.6 kB  177.4 kB   186.1 kB
32           3200     87.5 kB   56.1 kB  147.4 kB    56.7 kB             56.7 kB  347.2 kB   362.5 kB
64           6400    174.1 kB  111.7 kB  288.4 kB   110.8 kB            110.8 kB  686.6 kB   715.3 kB
128          12800   347.3 kB  222.7 kB  570.6 kB   219.6 kB            219.6 kB    1.4 MB     1.4 MB
256          25600   693.6 kB  444.8 kB    1.1 MB   438.7 kB            438.7 kB    2.8 MB     2.9 MB
512          51200     1.4 MB  888.9 kB    2.3 MB   890.6 kB            890.6 kB    5.5 MB     5.7 MB
1024         102400    2.8 MB    1.8 MB    4.5 MB     1.8 MB              1.8 MB   11.1 MB    11.5 MB
```


## Conclusions

Read speed:
- soa is faster than "current". The struct-of-arrays layout drops the nested
  `ColumnChunk`/`ColumnMetaData` framing and the per-chunk field tags that "current" repeats for
  every chunk. The Thrift compact decoder therefore parses far fewer fields for the same
  information.
- soa_fb is faster than soa. FlatBuffers needs no decode pass at all: "soa" runs the Thrift
  compact decoder over the entire footer (varint parsing + building vectors), while "soa_fb"
  casts the buffer and reads the two chunk vectors it needs directly. Its cost is O(selected
  chunks) rather than O(whole footer).
- soa_fb_lz4 is slower than soa_fb. The reader must decompress the entire footer before the 
  in-place scan. The gap (soa_fb_lz4 minus soa_fb) is the whole-footer decompression cost,
  and the read no longer scales with only the selected chunks. LZ4 decompression is
  about 4x faster than the Thrift compact decoder, so decompressing the whole footer here is
  still far cheaper than the full Thrift decode that "current" and "soa" pay.
- soa_fb_lz4_verified is about the same as soa_fb_lz4. The FlatBuffers verifier is a single
  bounds/offset-checking pass over the buffer (cheap integer comparisons) and is dwarfed by the
  decompress + scan already paid. Validating an untrusted buffer is nearly free here.

Footer size (`footer_bytes`):
- current is larger than soa. "current" keeps the nested framing plus duplicate/deprecated
  fields; "soa" stores the same information as parallel arrays with no per-chunk tags.
- soa_fb (uncompressed) is larger than soa (Thrift). FlatBuffers stores fixed-width 8-byte
  integers, whereas Thrift compact varint-encodes them, so the raw FlatBuffers footer is bigger.
- soa_fb_lz4 is close to soa (Thrift). LZ4-compressing the fixed-width FlatBuffers footer
  recovers most of what varint bought Thrift: per-value varint and block compression are two
  routes to the same compactness, so they land in the same neighborhood.
- current is much smaller than pyarrow as it is a reduced
  footer that omits statistics, key/value metadata, created_by, column_orders and page-index
  offsets, while pyarrow measures a real, full footer that carries all of them.

Decoder caveat:
- The current and soa readers use the generic Thrift compact decoder emitted by the
  Thrift compiler, which is not necessarily the most optimal Thrift parser; a hand-written decoder
  could do less per-field work. The current layout has the most headroom, since much of its cost is
  per-field dispatch across the nested per-chunk structs. For the soa layout the generic decoder is
  close to optimal: the struct-of-arrays collapses the footer into a few primitive arrays, so the
  decode is already little more than a varint scan with little per-field work left to remove.


## Thrift skipping benchmark

`bench/` is a standalone C++ benchmark of walking a Thrift compact footer without decoding it
("skipping"), following the dev@parquet thread
[Thrift experiment with lazy ColumnChunk parsing](https://lists.apache.org/thread/klzxmhj45kwcsjrs111qz5jdx5k5vvvp).
It reads the `current` and `soa` footers from the sweeps plus real pyarrow footers.

- T1 - generated `FileMetaData::read`, full decode.
- T0 - libthrift's generic `skip()`, which the generated code calls for unknown fields.
- S1 - hand-written skipper: explicit stack, byte-at-a-time varints.
- C - S1 that also counts integer and double values.
- W1 - two-stage skipper: an AVX2 pass splits the buffer into varint tokens, then int fields and
  int lists are skipped by token count.

The output also has scalar variants S2/S3 and X variants that record ColumnChunk offsets.
Timings: i7-12700 under WSL2, `g++ -O3 -march=native`, fastest of 15 runs, footer in memory.

```text
real pyarrow footer, 1024 columns x 100 row groups
11.2 MB, 102,400 chunks, 2,050,452 integers, 0 doubles

variant   read_ms   range over 5 builds
C             7.8       6.3 - 9.2
T0           26.9      24.4 - 35.8
T1           50.6      43.8 - 56.2
```

Same shape for all three footers. An item is one field, stop byte or list element.

```text
ns per item    current     soa    real
T1                6.83    3.09   11.20
T0                5.09    3.59    5.95
S1                1.40    1.55    1.71
W1                1.45    1.07    2.61
```

Findings:
- Skipping by hand is 3-4x faster than Thrift's skip and 5-7x faster than the full decode, in
  every build tested (g++ -O2/-O3/-flto/aligned, clang++ -O3). Absolute times move by up to 40%
  between builds.
- The limit is per field, not per byte: each field's start depends on the previous varint's
  length. The skippers run 30-60x slower than a plain AVX2 scan of the same bytes.
- W1 wins on soa, where int lists are skipped by count, but loses on the real footer, where
  binaries and other non-int values fall back to byte-by-byte skipping.
- Thrift's skip is slow mainly because of its protocol and transport layers (out-of-line calls,
  per-read bookkeeping), not recursion or string copies. A faster skip belongs in libthrift, not
  the Thrift compiler.

Requires g++, thrift-compiler and libthrift-dev of the same version:

```bash
cd bench
make data   # writes the footers to bench/data (uses the repo .venv)
make run    # release build, checks, then timings pinned to CPU 2
make fuzz   # optional: ASan/UBSan mutation fuzz
```
