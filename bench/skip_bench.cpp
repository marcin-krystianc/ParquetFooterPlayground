// Thrift compact-protocol skipping benchmark: how fast can a footer be walked without
// materializing it? Every skipper returns a pointer just past the top-level struct (or nullptr
// on malformed input). The *_rec variants also record the start offset of every
// row_groups[g].columns[c] ColumnChunk, which is what lazy ColumnChunk parsing needs.
//
//   B0      memcpy of the footer                                  bandwidth ceiling
//   B1      AVX2 count of MSB-clear bytes                         structure-blind ceiling
//   T0      apache::thrift::protocol::skip(proto, T_STRUCT)       generic Thrift skip
//   T1      generated FileMetaData::read                          full decode (repo baseline)
//   S1      scalar, explicit stack, byte-at-a-time varint, per-byte bounds checks
//   S2      S1 on a zero-padded buffer, varint length from one 8-byte load + tzcnt
//   C       S1 that also counts integer (i8/i16/i32/i64) and double values
//   S3      S2 plus a tight loop over runs of int/bool fields inside a struct
//   W1      two-stage token walker: AVX2 tokenization, then skips ints by token count
//
// Build/run: see bench/Makefile. Input files come from bench/dump_footers.py.

#include "footer_core_current_types.h"
#include "footer_core_soa_types.h"
#include "parquet_types.h"

#include <thrift/protocol/TCompactProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <immintrin.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <functional>
#include <memory>
#include <random>
#include <string>
#include <vector>

using apache::thrift::transport::TMemoryBuffer;
using Proto = apache::thrift::protocol::TCompactProtocolT<TMemoryBuffer>;

// ---------------------------------------------------------------------------
// Compact protocol
// ---------------------------------------------------------------------------

enum : uint8_t {
    CT_STOP = 0, CT_TRUE = 1, CT_FALSE = 2, CT_BYTE = 3, CT_I16 = 4, CT_I32 = 5, CT_I64 = 6,
    CT_DOUBLE = 7, CT_BINARY = 8, CT_LIST = 9, CT_SET = 10, CT_MAP = 11, CT_STRUCT = 12, CT_UUID = 13,
};

constexpr size_t PAD = 64;  // zero bytes after the footer; padded readers may read this far past `end`
constexpr int MAX_DEPTH = 64;

static inline uint64_t load64(const uint8_t* p) { uint64_t w; std::memcpy(&w, p, 8); return w; }
static inline unsigned tz(uint64_t x) { return static_cast<unsigned>(_tzcnt_u64(x)); }

// Skip one varint. Padded: one unaligned load finds the terminator for lengths <= 8.
template <bool Padded>
static inline bool skip_varint(const uint8_t*& p, const uint8_t* end) {
    if (Padded) {
        const uint64_t m = ~load64(p) & 0x8080808080808080ULL;
        if (m) { p += (tz(m) >> 3) + 1; return true; }
        if (!(p[8] & 0x80)) { p += 9; return true; }
        if (!(p[9] & 0x80)) { p += 10; return true; }
        return false;
    }
    for (int i = 0; i < 10; ++i) {
        if (p >= end) return false;
        if (!(*p++ & 0x80)) return true;
    }
    return false;
}

template <bool Padded>
static inline bool read_varint(const uint8_t*& p, const uint8_t* end, uint64_t& v) {
#ifdef __BMI2__
    if (Padded) {
        const uint64_t w = load64(p);
        const uint64_t m = ~w & 0x8080808080808080ULL;
        if (m) {
            const unsigned n = (tz(m) >> 3) + 1;
            v = _pext_u64(w, 0x7f7f7f7f7f7f7f7fULL) & ((1ULL << (7 * n)) - 1);
            p += n;
            return true;
        }
    }
#endif
    v = 0;
    for (int i = 0; i < 10; ++i) {
        if (!Padded && p >= end) return false;
        const uint8_t c = *p++;
        v |= uint64_t(c & 0x7f) << (7 * i);
        if (!(c & 0x80)) return true;
    }
    return false;
}

// ---------------------------------------------------------------------------
// Explicit-stack state machine shared by S1/S2/S3 and W1's byte mode
// ---------------------------------------------------------------------------

enum : uint8_t { K_STRUCT, K_LIST, K_MAP };
// Path tags, used only when recording ColumnChunk offsets.
enum : uint8_t { TAG_NONE, TAG_TOP, TAG_ROWGROUPS, TAG_RG, TAG_COLUMNS };

struct Frame {
    uint32_t remaining;  // list/map: elements left (a map counts keys and values separately)
    uint8_t kind, t1, t2, tag;
    int32_t fid;         // struct: last field id (tracked only when recording)
};

struct Stack {
    Frame f[MAX_DEPTH];
    int depth = 0;
    Frame& top() { return f[depth - 1]; }
    bool push(const Frame& fr) {
        if (depth == MAX_DEPTH) return false;
        f[depth++] = fr;
        return true;
    }
};

struct Rec {
    std::vector<uint32_t> offs;
    uint64_t ints = 0, doubles = 0;  // values of type i8/i16/i32/i64 and double (fields and elements)
};

// FileMetaData.row_groups (field 4) and RowGroup.columns (field 1) in both footer-core-current.thrift
// and parquet.thrift.
template <bool Record>
static inline uint8_t list_tag(const Frame& parent) {
    if (!Record || parent.kind != K_STRUCT) return TAG_NONE;
    if (parent.tag == TAG_TOP && parent.fid == 4) return TAG_ROWGROUPS;
    if (parent.tag == TAG_RG && parent.fid == 1) return TAG_COLUMNS;
    return TAG_NONE;
}

template <bool Record>
static inline uint8_t struct_tag(const Frame& parent, uint32_t pos, Rec* rec) {
    if (!Record || parent.kind != K_LIST) return TAG_NONE;
    if (parent.tag == TAG_ROWGROUPS) return TAG_RG;
    if (parent.tag == TAG_COLUMNS) rec->offs.push_back(pos);
    return TAG_NONE;
}

// Skip one value of compact type t at p, or push a frame for a container/struct.
// `parent` is the frame the value belongs to (still the top of the stack).
template <bool Padded, bool Record, bool Count = false>
static inline bool value(Stack& s, const uint8_t*& p, const uint8_t* end, const uint8_t* base, Rec* rec, uint8_t t) {
    Frame& parent = s.top();
    switch (t) {
    case CT_BYTE:
        if (Count) rec->ints++;
        if (p >= end) return false;
        ++p;
        return true;
    case CT_I16: case CT_I32: case CT_I64:
        if (Count) rec->ints++;
        return skip_varint<Padded>(p, end);
    case CT_DOUBLE:
        if (Count) rec->doubles++;
        if (end - p < 8) return false;
        p += 8;
        return true;
    case CT_UUID:
        if (end - p < 16) return false;
        p += 16;
        return true;
    case CT_BINARY: {
        uint64_t n;
        if (!read_varint<Padded>(p, end, n) || n > uint64_t(end - p)) return false;
        p += n;
        return true;
    }
    case CT_LIST: case CT_SET: {
        if (p >= end) return false;
        const uint8_t h = *p++;
        uint64_t n = h >> 4;
        if (n == 15 && !read_varint<Padded>(p, end, n)) return false;
        if (n > uint64_t(end - p)) return false;  // every element takes at least one byte
        return s.push(Frame{uint32_t(n), K_LIST, uint8_t(h & 15), 0, list_tag<Record>(parent), 0});
    }
    case CT_MAP: {
        uint64_t n;
        if (!read_varint<Padded>(p, end, n)) return false;
        if (n == 0) return true;
        if (p >= end || n > uint64_t(end - p)) return false;
        const uint8_t kv = *p++;
        return s.push(Frame{uint32_t(2 * n), K_MAP, uint8_t(kv >> 4), uint8_t(kv & 15), TAG_NONE, 0});
    }
    case CT_STRUCT:
        return s.push(Frame{0, K_STRUCT, 0, 0, struct_tag<Record>(parent, uint32_t(p - base), rec), 0});
    default:
        return false;
    }
}

// Process one item of the top frame: a struct field or stop, or one container element or the
// container's end. Flat: first run a tight loop over consecutive int/bool fields.
template <bool Padded, bool Flat, bool Record, bool Count = false>
static inline bool step(Stack& s, const uint8_t*& p, const uint8_t* end, const uint8_t* base, Rec* rec) {
    static_assert(!(Flat && Count), "the flat-struct loop does not count");
    Frame& f = s.top();
    uint8_t t;
    if (f.kind == K_STRUCT) {
        if (Flat) {
            for (;;) {
                if (p >= end) return false;
                const uint64_t w = load64(p);
                const unsigned b = uint8_t(w), d = b >> 4, ty = b & 15;
                // Leave on stop, long-form header, or any type other than bool/i16/i32/i64.
                if (d == 0 || ty == CT_STOP || ty == CT_BYTE || ty > CT_I64) break;
                if (Record) f.fid += int32_t(d);
                if (ty <= CT_FALSE) { p += 1; continue; }
                const uint64_t m = ~(w >> 8) & 0x0080808080808080ULL;  // terminator within 7 bytes
                if (!m) break;
                p += (tz(m) >> 3) + 2;
            }
        }
        if (p >= end) return false;
        const uint8_t b = *p++;
        if (b == CT_STOP) { --s.depth; return true; }
        t = b & 15;
        if (b >> 4) {
            if (Record) f.fid += b >> 4;
        } else if (Record) {
            uint64_t v;
            if (!read_varint<Padded>(p, end, v)) return false;
            f.fid = int32_t((v >> 1) ^ (~(v & 1) + 1));
        } else if (!skip_varint<Padded>(p, end)) {
            return false;
        }
        if (t == CT_TRUE || t == CT_FALSE) return true;  // a bool field's value is in its header
    } else {
        if (f.remaining == 0) { --s.depth; return true; }
        if (p >= end) return false;
        t = (f.kind == K_MAP && (f.remaining & 1)) ? f.t2 : f.t1;
        --f.remaining;
        if (t == CT_TRUE || t == CT_FALSE) { ++p; return true; }  // container bools are one byte
    }
    return value<Padded, Record, Count>(s, p, end, base, rec, t);
}

static inline Frame top_frame() { return Frame{0, K_STRUCT, 0, 0, TAG_TOP, 0}; }

// S1 = <false,false>, S2 = <true,false>, S3 = <true,true>.
// Padded requires PAD readable zero bytes after base + len.
template <bool Padded, bool Flat, bool Record, bool Count = false>
static const uint8_t* skip_scalar(const uint8_t* base, size_t len, Rec* rec) {
    const uint8_t* p = base;
    const uint8_t* end = base + len;
    Stack s;
    s.push(top_frame());
    while (s.depth)
        if (!step<Padded, Flat, Record, Count>(s, p, end, base, rec)) return nullptr;
    return p;
}

// Number of fields, stops and container elements (untimed; used for ns/item).
static uint64_t count_items(const uint8_t* base, size_t len) {
    const uint8_t* p = base;
    Stack s;
    s.push(top_frame());
    uint64_t n = 0;
    while (s.depth) {
        const Frame& f = s.top();
        n += !(f.kind != K_STRUCT && f.remaining == 0);
        if (!step<false, false, false>(s, p, base + len, base, nullptr)) return 0;
    }
    return n;
}

// ---------------------------------------------------------------------------
// W1: two-stage token walker
// ---------------------------------------------------------------------------
// Stage 1 marks every byte with the MSB clear. Each varint ends on such a byte, and so does a
// short-form field header with id delta 1..7. A token is the run of bytes up to and including
// the next such byte; starts[k] is token k's first byte. Stage 2 walks tokens: an int field with
// a delta 1..7 header is exactly two tokens and a list of n ints is n tokens, so their varint
// lengths never enter the dependency chain. Everything else (binary, double, i8, maps, long-form
// or delta >= 8 headers) takes one byte-mode step, then rank() maps the byte position back to a
// token index if it is a token start.

struct Work {
    std::vector<uint64_t> term;   // per 64-byte block: bit i set if byte i has its MSB clear
    std::vector<uint32_t> rank;   // terminators before each block
    std::vector<uint32_t> starts; // token start offsets
    void ensure(size_t padded) {
        const size_t nblk = padded / 64;
        if (term.size() < nblk) { term.resize(nblk); rank.resize(nblk); starts.resize(padded + 72); }
    }
};

static inline size_t padded_len(size_t len) { return (len + PAD + 63) / 64 * 64; }

// Returns the token count. Needs padded_len(len) readable bytes.
static uint32_t tokenize(const uint8_t* base, size_t padded, Work& w) {
    const size_t nblk = padded / 64;
    uint32_t* st = w.starts.data();
    st[0] = 0;
    uint32_t c = 0;  // terminators so far; token c + 1 starts after the c-th terminator
    for (size_t blk = 0; blk < nblk; ++blk) {
        const __m256i lo = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(base + blk * 64));
        const __m256i hi = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(base + blk * 64 + 32));
        uint64_t m = ~(uint64_t(uint32_t(_mm256_movemask_epi8(lo))) | (uint64_t(uint32_t(_mm256_movemask_epi8(hi))) << 32));
        w.term[blk] = m;
        w.rank[blk] = c;
        uint32_t* out = st + c + 1;
        const uint32_t b1 = uint32_t(blk * 64 + 1);
        c += uint32_t(_mm_popcnt_u64(m));
        while (m) {  // may write up to 3 entries past the count; `starts` has slack for that
            out[0] = b1 + tz(m); m = _blsr_u64(m);
            out[1] = b1 + tz(m); m = _blsr_u64(m);
            out[2] = b1 + tz(m); m = _blsr_u64(m);
            out[3] = b1 + tz(m); m = _blsr_u64(m);
            out += 4;
        }
    }
    return c + 1;
}

static inline uint32_t rank_of(const Work& w, size_t pos) {
    const size_t blk = pos >> 6;
    return w.rank[blk] + uint32_t(_mm_popcnt_u64(w.term[blk] & ((1ULL << (pos & 63)) - 1)));
}

template <bool Record>
static const uint8_t* skip_w1(const uint8_t* base, size_t len, Work& w, Rec* rec) {
    const size_t padded = padded_len(len);
    w.ensure(padded);
    const uint32_t ntok = tokenize(base, padded, w);
    const uint32_t* st = w.starts.data();
    const uint8_t* end = base + len;
    const uint8_t* p = base;
    uint32_t idx = 0;
    bool tok = true;  // true: position is st[idx]; false: position is p (byte mode)
    Stack s;
    s.push(top_frame());

    while (s.depth) {
        if (tok) {
            Frame& f = s.top();
            if (idx + 1 >= ntok) return nullptr;
            const uint32_t pos = st[idx];
            if (pos >= len) return nullptr;
            if (f.kind == K_STRUCT) {
                const uint8_t b = base[pos];
                if (b == CT_STOP) { ++idx; --s.depth; continue; }
                const unsigned d = b >> 4, t = b & 15;
                if (d && d < 8) {
                    if (t == CT_TRUE || t == CT_FALSE) { if (Record) f.fid += d; idx += 1; continue; }
                    if (t >= CT_I16 && t <= CT_I64) { if (Record) f.fid += d; idx += 2; continue; }
                    if (t == CT_STRUCT) {
                        if (Record) f.fid += d;
                        ++idx;
                        if (!s.push(Frame{0, K_STRUCT, 0, 0, TAG_NONE, 0})) return nullptr;
                        continue;
                    }
                    if (t == CT_LIST || t == CT_SET) {
                        const uint8_t h = base[st[idx + 1]];  // b is a terminator, so st[idx+1] == pos+1
                        if (!(h & 0x80)) {                     // size 0..7 in the header
                            if (Record) f.fid += d;
                            idx += 2;
                            if (!s.push(Frame{uint32_t(h >> 4), K_LIST, uint8_t(h & 15), 0, list_tag<Record>(f), 0}))
                                return nullptr;
                            continue;
                        }
                    }
                }
            } else {
                if (f.remaining == 0) { --s.depth; continue; }
                if (f.kind == K_LIST) {
                    const uint8_t et = f.t1;
                    if (et == CT_TRUE || et == CT_FALSE || (et >= CT_I16 && et <= CT_I64)) {
                        if (uint64_t(idx) + f.remaining + 1 >= ntok) return nullptr;
                        idx += f.remaining;  // one token per varint or container bool
                        --s.depth;
                        continue;
                    }
                    if (et == CT_STRUCT) {
                        --f.remaining;
                        if (!s.push(Frame{0, K_STRUCT, 0, 0, struct_tag<Record>(f, pos, rec), 0})) return nullptr;
                        continue;
                    }
                }
            }
            p = base + pos;
            tok = false;
        }
        if (!step<true, false, Record>(s, p, end, base, rec)) return nullptr;
        if (p <= end && p[-1] < 0x80) { idx = rank_of(w, size_t(p - base)); tok = true; }
    }
    const size_t pos = tok ? st[idx] : size_t(p - base);
    return pos <= len ? base + pos : nullptr;
}

// ---------------------------------------------------------------------------
// Baselines
// ---------------------------------------------------------------------------

static std::shared_ptr<TMemoryBuffer> observe(const uint8_t* d, size_t n) {
    return std::make_shared<TMemoryBuffer>(const_cast<uint8_t*>(d), uint32_t(n), TMemoryBuffer::OBSERVE);
}

template <class T>
static size_t decode(T& obj, const uint8_t* d, size_t n) {
    auto buf = observe(d, n);
    Proto proto(buf);
    obj.read(&proto);
    return n - buf->available_read();
}

static size_t thrift_skip(const uint8_t* d, size_t n) {
    auto buf = observe(d, n);
    Proto proto(buf);
    apache::thrift::protocol::skip(proto, apache::thrift::protocol::T_STRUCT);
    return n - buf->available_read();
}

static size_t count_msb_clear(const uint8_t* d, size_t n) {
    size_t c = 0, i = 0;
    for (; i + 64 <= n; i += 64) {
        const __m256i lo = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(d + i));
        const __m256i hi = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(d + i + 32));
        c += 64 - _mm_popcnt_u64(uint64_t(uint32_t(_mm256_movemask_epi8(lo))) |
                                 (uint64_t(uint32_t(_mm256_movemask_epi8(hi))) << 32));
    }
    for (; i < n; ++i) c += !(d[i] & 0x80);
    return c;
}

// ---------------------------------------------------------------------------
// Inputs and checks
// ---------------------------------------------------------------------------

enum Kind { CURRENT, SOA, REAL };

struct Footer {
    std::string name;
    Kind kind;
    std::vector<uint8_t> buf;  // footer + zero padding up to padded_len(len)
    size_t len;
};

static std::vector<uint8_t> padded_copy(const uint8_t* d, size_t n) {
    std::vector<uint8_t> v(padded_len(n), 0);
    std::memcpy(v.data(), d, n);
    return v;
}

static bool load(const std::string& path, Footer& f) {
    std::ifstream in(path, std::ios::binary);
    if (!in) return false;
    std::vector<uint8_t> raw((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    f.name = path.substr(path.find_last_of('/') + 1);
    f.kind = f.name.rfind("current_", 0) == 0 ? CURRENT : f.name.rfind("soa_", 0) == 0 ? SOA : REAL;
    f.len = raw.size();
    f.buf = padded_copy(raw.data(), raw.size());
    return true;
}

struct Sums { uint64_t count = 0, offset = 0, size = 0; bool operator==(const Sums& o) const { return count == o.count && offset == o.offset && size == o.size; } };

template <class CC>
static void add(Sums& s, const CC& cc) {
    s.count++;
    s.offset += uint64_t(cc.meta_data.data_page_offset);
    s.size += uint64_t(cc.meta_data.total_compressed_size);
}

// Full decode vs decoding each recorded ColumnChunk on its own.
template <class FMD, class CC>
static bool check_offsets(const Footer& f, const std::vector<uint32_t>& offs) {
    FMD md;
    decode(md, f.buf.data(), f.len);
    Sums full, lazy;
    for (const auto& rg : md.row_groups)
        for (const auto& cc : rg.columns) add(full, cc);
    for (uint32_t off : offs) {
        CC cc;
        decode(cc, f.buf.data() + off, f.len - off);
        add(lazy, cc);
    }
    return full == lazy;
}

static size_t chunk_count(const Footer& f) {
    size_t n = 0;
    if (f.kind == CURRENT) { footer::core::current::FileMetaData md; decode(md, f.buf.data(), f.len); for (auto& rg : md.row_groups) n += rg.columns.size(); }
    if (f.kind == REAL) { parquet::FileMetaData md; decode(md, f.buf.data(), f.len); for (auto& rg : md.row_groups) n += rg.columns.size(); }
    if (f.kind == SOA) { footer::core::soa::FileMetaData md; decode(md, f.buf.data(), f.len); n = md.chunks.data_page_offsets.size(); }
    return n;
}

struct Results { const uint8_t* s1; const uint8_t* s2; const uint8_t* s3; const uint8_t* w1; std::vector<uint32_t> o1, o2, o3, ow; bool rec_ok; };

static Results run_all(const uint8_t* d, size_t n, Work& w) {
    Results r;
    r.s1 = skip_scalar<false, false, false>(d, n, nullptr);
    r.s2 = skip_scalar<true, false, false>(d, n, nullptr);
    r.s3 = skip_scalar<true, true, false>(d, n, nullptr);
    r.w1 = skip_w1<false>(d, n, w, nullptr);
    Rec a, b, c, e;
    const uint8_t* x1 = skip_scalar<false, false, true>(d, n, &a);
    const uint8_t* x2 = skip_scalar<true, false, true>(d, n, &b);
    const uint8_t* x3 = skip_scalar<true, true, true>(d, n, &c);
    const uint8_t* xw = skip_w1<true>(d, n, w, &e);
    r.rec_ok = x1 == r.s1 && x2 == r.s2 && x3 == r.s3 && xw == r.w1;
    r.o1 = a.offs; r.o2 = b.offs; r.o3 = c.offs; r.ow = e.offs;
    return r;
}

static bool check(const Footer& f, Work& w) {
    const uint8_t* d = f.buf.data();
    const uint8_t* end = d + f.len;
    Results r = run_all(d, f.len, w);
    bool ok = r.s1 == end && r.s2 == end && r.s3 == end && r.w1 == end && r.rec_ok;
    ok = ok && thrift_skip(d, f.len) == f.len;
    ok = ok && r.o1 == r.o2 && r.o1 == r.o3 && r.o1 == r.ow;
    if (f.kind == CURRENT) ok = ok && r.o1.size() == chunk_count(f) && check_offsets<footer::core::current::FileMetaData, footer::core::current::ColumnChunk>(f, r.o1);
    if (f.kind == REAL) ok = ok && r.o1.size() == chunk_count(f) && check_offsets<parquet::FileMetaData, parquet::ColumnChunk>(f, r.o1);
    std::printf("check %-26s %s (%zu ColumnChunk offsets)\n", f.name.c_str(), ok ? "ok" : "FAIL", r.o1.size());
    return ok;
}

// Mutate and truncate, then require: no out-of-bounds access (run under ASan), S2/S3 agree with S1
// exactly, and W1 agrees whenever S1 accepts. W1 may accept some inputs S1 rejects (it does not
// enforce the 10-byte varint limit inside skipped int fields), but must stay within the buffer.
static bool fuzz(const Footer& f, Work& w, int iters) {
    std::mt19937_64 rng(20261203);
    for (int i = 0; i < iters; ++i) {
        size_t n = f.len;
        if (rng() % 3 == 0) n = f.len / 2 + rng() % (f.len - f.len / 2);
        std::vector<uint8_t> v = padded_copy(f.buf.data(), n);
        for (int k = 1 + rng() % 4; k > 0; --k) v[rng() % n] = uint8_t(rng());
        const uint8_t* d = v.data();
        Results r = run_all(d, n, w);
        bool ok = r.rec_ok && r.s2 == r.s1 && r.s3 == r.s1 && (r.w1 == nullptr || r.w1 <= d + n);
        if (r.s1) ok = ok && r.w1 == r.s1 && r.o1 == r.o2 && r.o1 == r.o3 && r.o1 == r.ow;
        if (!ok) { std::printf("fuzz %s FAIL at iteration %d\n", f.name.c_str(), i); return false; }
    }
    std::printf("fuzz  %-26s ok (%d iterations)\n", f.name.c_str(), iters);
    return true;
}

// ---------------------------------------------------------------------------
// Timing
// ---------------------------------------------------------------------------

static volatile uint64_t g_sink;

// Fastest per-call time over REPEATS runs; each run loops enough calls to last >= 2 ms.
static double best_ns(const std::function<uint64_t()>& fn) {
    using clk = std::chrono::steady_clock;
    constexpr int REPEATS = 15;
    uint64_t sink = fn();
    auto t0 = clk::now();
    sink += fn();
    const double one = std::chrono::duration<double, std::nano>(clk::now() - t0).count();
    const long iters = std::max(1L, long(2e6 / std::max(one, 1.0)));
    double best = 1e300;
    for (int r = 0; r < REPEATS; ++r) {
        t0 = clk::now();
        for (long i = 0; i < iters; ++i) sink += fn();
        best = std::min(best, std::chrono::duration<double, std::nano>(clk::now() - t0).count() / double(iters));
    }
    g_sink = sink;
    return best;
}

static void bench(const Footer& f, Work& w) {
    const uint8_t* d = f.buf.data();
    const size_t n = f.len;
    const size_t chunks = chunk_count(f);
    const uint64_t items = count_items(d, n);
    std::vector<uint8_t> dst(n);
    Rec rec, cnt;
    rec.offs.reserve(chunks + 16);
    auto ptr = [](const uint8_t* p) { return uint64_t(reinterpret_cast<uintptr_t>(p)); };

    struct V { const char* name; std::function<uint64_t()> fn; };
    std::vector<V> vs = {
        {"B0 memcpy", [&] { std::memcpy(dst.data(), d, n); return uint64_t(dst[n / 2]); }},
        {"B1 avx2 msb count", [&] { return uint64_t(count_msb_clear(d, n)); }},
        {"T0 thrift skip", [&] { return uint64_t(thrift_skip(d, n)); }},
        {"T1 thrift decode", [&]() -> uint64_t {
            if (f.kind == CURRENT) { footer::core::current::FileMetaData md; return decode(md, d, n); }
            if (f.kind == SOA) { footer::core::soa::FileMetaData md; return decode(md, d, n); }
            parquet::FileMetaData md; return decode(md, d, n); }},
        {"S1 scalar checked", [&] { return ptr(skip_scalar<false, false, false>(d, n, nullptr)); }},
        {"S2 scalar padded", [&] { return ptr(skip_scalar<true, false, false>(d, n, nullptr)); }},
        {"C S1 + count int/dbl", [&] { cnt.ints = cnt.doubles = 0; return ptr(skip_scalar<false, false, false, true>(d, n, &cnt)); }},
        {"S3 S2 + flat struct", [&] { return ptr(skip_scalar<true, true, false>(d, n, nullptr)); }},
        {"W1 token walker", [&] { return ptr(skip_w1<false>(d, n, w, nullptr)); }},
        {"W1 stage 1 only", [&] { return uint64_t(tokenize(d, padded_len(n), w)); }},
        {"X S2 + record", [&] { rec.offs.clear(); return ptr(skip_scalar<true, false, true>(d, n, &rec)); }},
        {"X S3 + record", [&] { rec.offs.clear(); return ptr(skip_scalar<true, true, true>(d, n, &rec)); }},
        {"X W1 + record", [&] { rec.offs.clear(); return ptr(skip_w1<true>(d, n, w, &rec)); }},
    };

    skip_scalar<false, false, false, true>(d, n, &cnt);
    std::printf("\n%s: %zu bytes, %zu chunks, %llu items (%.2f bytes/item), %llu integers, %llu doubles\n",
                f.name.c_str(), n, chunks, (unsigned long long)items, double(n) / double(items),
                (unsigned long long)cnt.ints, (unsigned long long)cnt.doubles);
    std::printf("  %-22s %10s %8s %10s %9s\n", "variant", "us/call", "GB/s", "ns/chunk", "ns/item");
    for (const V& v : vs) {
        const double ns = best_ns(v.fn);
        std::printf("  %-22s %10.1f %8.2f %10.2f %9.2f\n", v.name, ns / 1e3, double(n) / ns,
                    chunks ? ns / double(chunks) : 0.0, ns / double(items));
    }
}

int main(int argc, char** argv) {
    int first = 1, fuzz_iters = 0;
    if (argc > 2 && std::strcmp(argv[1], "--fuzz") == 0) { fuzz_iters = std::atoi(argv[2]); first = 3; }
    if (first >= argc) {
        std::fprintf(stderr, "usage: %s [--fuzz ITERATIONS] FOOTER.bin...\n", argv[0]);
        return 2;
    }
    std::vector<Footer> footers;
    for (int i = first; i < argc; ++i) {
        Footer f;
        if (!load(argv[i], f)) { std::fprintf(stderr, "cannot read %s\n", argv[i]); return 2; }
        footers.push_back(std::move(f));
    }
    Work w;
    bool ok = true;
    for (const Footer& f : footers) ok = check(f, w) && ok;
    if (!ok) return 1;
    if (fuzz_iters) {
        for (const Footer& f : footers) ok = fuzz(f, w, fuzz_iters) && ok;
        return ok ? 0 : 1;
    }
    for (const Footer& f : footers) bench(f, w);
    return 0;
}
