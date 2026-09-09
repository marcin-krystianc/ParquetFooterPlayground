// Core footer, Option 1 of 2: the CURRENT footer (nested array-of-structs).
//
// This is the baseline. It restricts the standard Parquet footer to the core
// placement-info domain: only fields that have a populated counterpart in
// footer-core-soa.thrift's parallel arrays are kept, so the current-vs-soa comparison
// isolates the array-of-structs vs struct-of-arrays layout, not a difference in field
// content. Every other field the standard footer carries is omitted, whether that's
// different information entirely (key/value metadata, created_by, column_orders,
// encryption, sorting_columns, statistics, size/geospatial statistics, bloom filter,
// page-index offsets, crypto) or a value duplicate/derivable from a field already kept
// (converted_type/scale/precision vs logicalType, ColumnChunk.file_offset, the
// RowGroup/FileMetaData sum fields). Field ids and optional/required match the
// standard Parquet parquet.thrift exactly for every field present; gaps in field ids
// are exactly those omitted fields.

include "parquet.thrift"

namespace cpp footer.core.current

struct SchemaElement {
  1: optional parquet.Type type;
  2: optional i32 type_length;
  3: optional parquet.FieldRepetitionType repetition_type;
  4: required string name;
  5: optional i32 num_children;
  9: optional i32 field_id;
  10: optional parquet.LogicalType logicalType;
}

struct ColumnMetaData {
  1: required parquet.Type type;                  // DUP: also carried in SchemaElement.type
  4: required parquet.CompressionCodec codec;
  5: required i64 num_values;
  6: required i64 total_uncompressed_size;
  7: required i64 total_compressed_size;
  9: required i64 data_page_offset;
  11: optional i64 dictionary_page_offset;
}

struct ColumnChunk {
  3: optional ColumnMetaData meta_data;           // optional in spec, required in practice
}

struct RowGroup {
  1: required list<ColumnChunk> columns;
  3: required i64 num_rows;
}

struct FileMetaData {
  1: required i32 version;
  2: required list<SchemaElement> schema;
  4: required list<RowGroup> row_groups;
}
