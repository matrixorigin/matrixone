# Reject zero offsets in both fast and slow copies, before reading the match.
/^[[:space:]]*match = op - offset;$/ {
    print "if (unlikely(offset == 0)) goto _output_error;"
    offsets++
}

# The last sequence consists only of literals. Upstream ignores the match
# length nibble, but the Go reader rejects a nonzero value.
index($0, "if ((ip+length != iend) || (cpy > oend))") {
    print "if (unlikely(token & ML_MASK)) goto _output_error;"
    endings++
}

{ print }

END {
    if (offsets != 3 || endings != 1) exit 1
}
