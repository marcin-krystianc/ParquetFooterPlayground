"""Write the footers skip_bench.cpp reads into bench/data/.

current_c{C}_rg{R}.bin  synthetic core footer (footer-core-current.thrift), same builder as the sweeps
soa_c{C}_rg{R}.bin      synthetic struct-of-arrays footer (footer-core-soa.thrift)
real_c{C}_rg{R}.bin     full Thrift footer cut from palletjack_cache/c{C}_rg{R}.parquet (parquet.thrift)
"""
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import parquet_footer_benchmarks_2026 as b

SHAPES = [(16, 100), (128, 100), (1024, 100), (100, 1024)]
OUT = ROOT / "bench" / "data"


def real_footer(path):
    data = path.read_bytes()
    assert data[-4:] == b"PAR1", path
    (n,) = struct.unpack("<I", data[-8:-4])
    return data[-8 - n:-8]


def main():
    OUT.mkdir(exist_ok=True)
    for c, rg in SHAPES:
        meta = b.make_metadata_flat(c, rg)
        (OUT / f"current_c{c}_rg{rg}.bin").write_bytes(b.build_current(meta)["buf"])
        (OUT / f"soa_c{c}_rg{rg}.bin").write_bytes(b.build_soa(meta)["buf"])
        (OUT / f"real_c{c}_rg{rg}.bin").write_bytes(real_footer(b.real_parquet_path(c, rg)))
    print(f"wrote {len(SHAPES) * 3} footers to {OUT}")


if __name__ == "__main__":
    main()
