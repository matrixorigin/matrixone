# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.

def pagination(value):
    if type(value) is not int or value < 0:
        raise ValueError("Expected a non-negative integer")
    return value


def sort_direction(value):
    if not isinstance(value, str) or value.upper() not in ("ASC", "DESC"):
        raise ValueError("Expected ASC or DESC")
    return value.upper()
