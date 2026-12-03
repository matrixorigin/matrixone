# ENUM column identity and durable member boundaries

An ENUM row stores a 16-bit ordinal. Ordinal zero is the error member. A declared empty string has its own positive ordinal. A column definition determines the bytes each ordinal displays and the collation used to assign a label.

## Column definitions

Catalog and plan definitions carry the member payload, encoding and effective collation together. Encoding 0 reads the released comma-separated bytes, including empty and padded members. Encoding 1 stores the member count followed by each member’s byte length and bytes. For example, the labels `a,b` and `c` encode as `2#3:a,b1:c`. New declarations always use encoding 1. Readers validate the tag, count, lengths and complete payload. A string resembling a framed definition remains ordinary data under tag 0.

The native 16-byte type stores the ENUM collation at byte 1 and the encoding at byte 3. The 20-byte checkpoint type stores these at byte 3 and the big-endian field at bytes 6–7. In serialized plans, field 8 carries the encoding for ENUM and field 15 carries its collation. Character columns keep their own charset and collation revision. Two released expression overloads collided with main function IDs. Plan decoding distinguishes their saved function names and argument counts.

## Assignment and reading

DDL resolves column or table collation before trimming trailing ASCII spaces and checking for equivalent labels. A bare table CHARACTER SET inherits the same resolved default as text columns, including MatrixOne’s utf8 alias for utf8mb4. An explicitly named unsupported ENUM collation fails before creating the column. A metadata copy of an existing column keeps its original domain. Ordinary assignment between domains interprets the ordinal in the source and resolves that label under the destination collation. SQL NULL and ordinal zero survive a typed transfer. The same conversion owns strict and IGNORE warnings, including numeric input. Vector execution decodes constant definitions once per batch.

Display, sorting and numeric coercion have different contracts. SQL returns the declared label. Numeric expressions and definition-order sorts use the ordinal. An exact inverse of display can recover an ordinal only when the domain permits it. GROUP BY stores a raw companion key where distinct ordinals can display identically. A DATA BRANCH PICK key that exposes ambiguous labels requires an explicit ordinal.

## Physical keys and restore

Index maintenance transports stored values and includes the complete primary key when checking ownership of a prefix entry. The SQL SERIAL function retains its user-visible behavior. IVF replay transports a tuple with its catalog type and lowers the extraction to the ordinary SERIAL_EXTRACT operator. Shutdown upgrade opens each released definition using its persisted tag. Reconstructing from CREATE SQL would change already stored ordinals when v4.2.8 had split a comma-bearing label.

The regression cases include old and framed domains, prepared and bulk assignment, index backfill followed by DML, result metadata, SQL-mode diagnostics, and schema checks on table dump restore.
