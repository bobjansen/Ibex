#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Bob Jansen
"""Write src/runtime/unicode_case_table.inc, the tables of to_upper() and to_lower().

They come from the Unicode data of the Python that runs this script:

    python3 scripts/gen_unicode_case.py > src/runtime/unicode_case_table.inc
"""

import unicodedata

CODES = [c for c in range(0x80, 0x110000) if not 0xD800 <= c < 0xE000]


def simple(code, lower):
    """The one-to-one mapping. Python has the full ones and simple title case."""
    char = chr(code)
    full = char.lower() if lower else char.upper()
    if len(full) == 1:
        return ord(full)
    if lower:
        return ord(full[0])  # only U+0130, whose simple mapping is i
    title = char.title()
    return ord(title) if len(title) == 1 else code


def mapping_ranges(lower):
    """Runs of codes at a fixed distance from each other that move equally far."""
    ranges = []
    for code in CODES:
        delta = simple(code, lower) - code
        if delta == 0:
            continue
        if ranges:
            last = ranges[-1]
            step = code - last[1]
            if last[3] == delta and (step == last[2] or (last[0] == last[1] and step <= 2)):
                last[1], last[2] = code, step
                continue
        ranges.append([code, code, 1, delta])
    return ranges


def property_ranges(holds):
    ranges = []
    for code in range(0x110000):
        if 0xD800 <= code < 0xE000 or not holds(chr(code)):
            continue
        if ranges and ranges[-1][1] == code - 1:
            ranges[-1][1] = code
        else:
            ranges.append([code, code])
    return ranges


# Python lowers a sigma to the form at the end of a word by the rule of Unicode,
# which shows which characters are cased and which are ignored in looking for one.
def ends_word(text):
    return (text + "\u03a3").lower().endswith("\u03c2")


def is_ignorable(char):
    return ends_word("a" + char) and not ends_word("1" + char)


def is_cased(char):
    return ends_word("1" + char)


def text_literal(text):
    return '"' + "".join(f"\\x{byte:02x}" for byte in text.encode()) + '"'


print("// SPDX-License-Identifier: Apache-2.0")
print("// Copyright (C) 2026 Bob Jansen")
print(f"// Written by scripts/gen_unicode_case.py from Unicode {unicodedata.unidata_version}.")
print("// clang-format off")
print("// NOLINTBEGIN(modernize-use-designated-initializers)")
for name, lower in (("kToUpper", False), ("kToLower", True)):
    print(f"constexpr CaseRange {name}[] = {{")
    for first, last, step, delta in mapping_ranges(lower):
        print(f"    {{0x{first:x}, 0x{last:x}, {step}, {delta}}},")
    print("};")
print("constexpr LongUpper kLongUpper[] = {")
for code in CODES:
    full = chr(code).upper()
    if len(full) > 1:
        print(f"    {{0x{code:x}, {text_literal(full)}}},")
print("};")
for name, holds in (("kCased", is_cased), ("kCaseIgnorable", is_ignorable)):
    print(f"constexpr CodeRange {name}[] = {{")
    for first, last in property_ranges(holds):
        print(f"    {{0x{first:x}, 0x{last:x}}},")
    print("};")
print("// NOLINTEND(modernize-use-designated-initializers)")
print("// clang-format on")
