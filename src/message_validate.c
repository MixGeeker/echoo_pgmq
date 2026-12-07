/* Wire-level AMQP 1.0 message validation. Single-pass zero-copy streaming
 * scanner with no PostgreSQL or Proton decoder dependencies, so the same code
 * is linked into the extension and the standalone fuzz target. */
#include "echoo_message_valid.h"
#include <stdint.h>
#include <string.h>

/* Bound nesting so deeply nested inputs cannot exhaust the C stack or cause
 * downstream decoders to overflow. Matches the historical depth limit of 64
 * (described values, lists, maps and arrays each add a level). */
#define ECHOO_MAX_AMQP_NESTING 64

/* Match Qpid Proton's per-section pn_data_t node capacity (uint16_t max).
 * This also blocks small wire encodings such as an array32 of zero-width
 * values (e.g. null) from claiming billions of elements in 13 bytes. */
#define ECHOO_MAX_SECTION_NODES 65535u

enum amqp_code_kind_e
{
    AMQP_KIND_INVALID   = 0,
    AMQP_KIND_DESCRIBED = 1,
    AMQP_KIND_FIXED_0   = 2,
    AMQP_KIND_FIXED_1   = 3,
    AMQP_KIND_FIXED_2   = 4,
    AMQP_KIND_FIXED_4   = 5,
    AMQP_KIND_FIXED_8   = 6,
    AMQP_KIND_FIXED_16  = 7,
    AMQP_KIND_VAR_1     = 8,
    AMQP_KIND_VAR_4     = 9,
    AMQP_KIND_COMP_1    = 10,
    AMQP_KIND_COMP_4    = 11,
    AMQP_KIND_ARR_1     = 12,
    AMQP_KIND_ARR_4     = 13
};

static const unsigned char amqp_fixed_size[6] = { 0, 1, 2, 4, 8, 16 };

/* Complete AMQP 1.0 format code classification table (standard C11). */
static const unsigned char amqp_code_kind[256] = {
    [0x00] = AMQP_KIND_DESCRIBED,

    /* Fixed 0-byte values: null, true, false, uint0, ulong0, list0 */
    [0x40] = AMQP_KIND_FIXED_0,
    [0x41] = AMQP_KIND_FIXED_0,
    [0x42] = AMQP_KIND_FIXED_0,
    [0x43] = AMQP_KIND_FIXED_0,
    [0x44] = AMQP_KIND_FIXED_0,
    [0x45] = AMQP_KIND_FIXED_0,

    /* Fixed 1-byte values: ubyte, byte, smalluint, smallulong, smallint, smalllong, boolean */
    [0x50] = AMQP_KIND_FIXED_1,
    [0x51] = AMQP_KIND_FIXED_1,
    [0x52] = AMQP_KIND_FIXED_1,
    [0x53] = AMQP_KIND_FIXED_1,
    [0x54] = AMQP_KIND_FIXED_1,
    [0x55] = AMQP_KIND_FIXED_1,
    [0x56] = AMQP_KIND_FIXED_1,

    /* Fixed 2-byte values: ushort, short */
    [0x60] = AMQP_KIND_FIXED_2,
    [0x61] = AMQP_KIND_FIXED_2,

    /* Fixed 4-byte values: uint, int, float, char, decimal32 */
    [0x70] = AMQP_KIND_FIXED_4,
    [0x71] = AMQP_KIND_FIXED_4,
    [0x72] = AMQP_KIND_FIXED_4,
    [0x73] = AMQP_KIND_FIXED_4,
    [0x74] = AMQP_KIND_FIXED_4,

    /* Fixed 8-byte values: ulong, long, double, timestamp, decimal64 */
    [0x80] = AMQP_KIND_FIXED_8,
    [0x81] = AMQP_KIND_FIXED_8,
    [0x82] = AMQP_KIND_FIXED_8,
    [0x83] = AMQP_KIND_FIXED_8,
    [0x84] = AMQP_KIND_FIXED_8,

    /* Fixed 16-byte values: decimal128, uuid */
    [0x94] = AMQP_KIND_FIXED_16,
    [0x98] = AMQP_KIND_FIXED_16,

    /* Variable 1-byte length: vbin8, str8-utf8, sym8 */
    [0xa0] = AMQP_KIND_VAR_1,
    [0xa1] = AMQP_KIND_VAR_1,
    [0xa3] = AMQP_KIND_VAR_1,

    /* Variable 4-byte length: vbin32, str32-utf8, sym32 */
    [0xb0] = AMQP_KIND_VAR_4,
    [0xb1] = AMQP_KIND_VAR_4,
    [0xb3] = AMQP_KIND_VAR_4,

    /* Compound 1-byte size/count: list8, map8 */
    [0xc0] = AMQP_KIND_COMP_1,
    [0xc1] = AMQP_KIND_COMP_1,

    /* Compound 4-byte size/count: list32, map32 */
    [0xd0] = AMQP_KIND_COMP_4,
    [0xd1] = AMQP_KIND_COMP_4,

    /* Array 1-byte and 4-byte size/count: array8, array32 */
    [0xe0] = AMQP_KIND_ARR_1,
    [0xf0] = AMQP_KIND_ARR_4
};

struct amqp_section_symbol
{
    const char *name;
    size_t length;
};

static const struct amqp_section_symbol amqp_section_symbols[9] = {
    { "amqp:header:list",                16 },
    { "amqp:delivery-annotations:map",   29 },
    { "amqp:message-annotations:map",    28 },
    { "amqp:properties:list",            20 },
    { "amqp:application-properties:map", 31 },
    { "amqp:data:binary",                16 },
    { "amqp:amqp-sequence:list",         23 },
    { "amqp:amqp-value:*",               17 },
    { "amqp:footer:map",                 15 }
};

static inline bool
amqp_read_u8(const unsigned char *bytes, size_t size, size_t *offset, uint32_t *out)
{
    if (*offset >= size)
        return false;
    *out = (uint32_t) bytes[(*offset)++];
    return true;
}

static inline bool
amqp_read_u32(const unsigned char *bytes, size_t size, size_t *offset, uint32_t *out)
{
    const unsigned char *p;
    if (size - *offset < 4)
        return false;
    p = bytes + *offset;
    *offset += 4;
    *out = ((uint32_t) p[0] << 24) |
           ((uint32_t) p[1] << 16) |
           ((uint32_t) p[2] << 8)  |
           (uint32_t) p[3];
    return true;
}

static inline bool
amqp_read_u64(const unsigned char *bytes, size_t size, size_t *offset, uint64_t *out)
{
    const unsigned char *p;
    if (size - *offset < 8)
        return false;
    p = bytes + *offset;
    *offset += 8;
    *out = ((uint64_t) p[0] << 56) |
           ((uint64_t) p[1] << 48) |
           ((uint64_t) p[2] << 40) |
           ((uint64_t) p[3] << 32) |
           ((uint64_t) p[4] << 24) |
           ((uint64_t) p[5] << 16) |
           ((uint64_t) p[6] << 8)  |
           (uint64_t) p[7];
    return true;
}

/* Proton's decoder accepts fixed-width (including list0) and variable-width
 * primitives as descriptors, and rejects nested described/compound/array
 * descriptors. */
static bool
amqp_skip_descriptor(const unsigned char *bytes, size_t size, size_t *offset,
                     int depth, uint32_t *nodes)
{
    unsigned char code;
    unsigned char kind;
    uint32_t length;

    if (depth > ECHOO_MAX_AMQP_NESTING || *offset >= size)
        return false;
    if (*nodes >= ECHOO_MAX_SECTION_NODES)
        return false;
    (*nodes)++;

    code = bytes[(*offset)++];
    kind = amqp_code_kind[code];
    if (kind >= AMQP_KIND_FIXED_0 && kind <= AMQP_KIND_FIXED_16)
    {
        size_t fsize = amqp_fixed_size[kind - AMQP_KIND_FIXED_0];
        if (size - *offset < fsize)
            return false;
        *offset += fsize;
        return true;
    }
    if (kind == AMQP_KIND_VAR_1)
    {
        if (!amqp_read_u8(bytes, size, offset, &length) || length > size - *offset)
            return false;
        *offset += length;
        return true;
    }
    if (kind == AMQP_KIND_VAR_4)
    {
        if (!amqp_read_u32(bytes, size, offset, &length) || length > size - *offset)
            return false;
        *offset += length;
        return true;
    }
    return false;
}

static bool amqp_scan_value(const unsigned char *bytes, size_t size,
                            size_t *offset, int depth, uint32_t *nodes);

/* Validates and skips the body of an AMQP 1.0 value whose constructor format
 * code has already been consumed. */
static bool
amqp_scan_body(const unsigned char *bytes, size_t size, size_t *offset,
               int depth, unsigned char code, uint32_t *nodes)
{
    unsigned char kind;
    uint32_t length;
    uint32_t count;
    size_t end;

    if (depth > ECHOO_MAX_AMQP_NESTING)
        return false;

    kind = amqp_code_kind[code];
    if (kind == AMQP_KIND_INVALID || kind == AMQP_KIND_DESCRIBED)
        return false;

    if (*nodes >= ECHOO_MAX_SECTION_NODES)
        return false;
    (*nodes)++;

    if (kind <= AMQP_KIND_FIXED_16)
    {
        size_t fsize = amqp_fixed_size[kind - AMQP_KIND_FIXED_0];
        if (size - *offset < fsize)
            return false;
        *offset += fsize;
        return true;
    }

    if (kind == AMQP_KIND_VAR_1)
    {
        if (!amqp_read_u8(bytes, size, offset, &length) || length > size - *offset)
            return false;
        *offset += length;
        return true;
    }

    if (kind == AMQP_KIND_VAR_4)
    {
        if (!amqp_read_u32(bytes, size, offset, &length) || length > size - *offset)
            return false;
        *offset += length;
        return true;
    }

    if (kind == AMQP_KIND_COMP_1 || kind == AMQP_KIND_COMP_4)
    {
        bool ok_len = (kind == AMQP_KIND_COMP_1)
            ? amqp_read_u8(bytes, size, offset, &length)
            : amqp_read_u32(bytes, size, offset, &length);
        bool ok_cnt;

        if (!ok_len || length > size - *offset)
            return false;
        end = *offset + (size_t) length;
        ok_cnt = (kind == AMQP_KIND_COMP_1)
            ? amqp_read_u8(bytes, end, offset, &count)
            : amqp_read_u32(bytes, end, offset, &count);
        if (!ok_cnt)
            return false;
        if (count > 0 && depth >= ECHOO_MAX_AMQP_NESTING)
            return false;

        for (; count > 0; --count)
        {
            unsigned char ecode;
            unsigned char ekind;
            if (*offset >= end)
                return false;
            ecode = bytes[*offset];
            ekind = amqp_code_kind[ecode];
            if (ekind >= AMQP_KIND_FIXED_0 && ekind <= AMQP_KIND_FIXED_16)
            {
                size_t fsize = amqp_fixed_size[ekind - AMQP_KIND_FIXED_0];
                if (*nodes >= ECHOO_MAX_SECTION_NODES || end - (*offset + 1) < fsize)
                    return false;
                (*nodes)++;
                *offset += 1 + fsize;
            }
            else if (ekind == AMQP_KIND_VAR_1)
            {
                uint32_t vlen;
                if (*nodes >= ECHOO_MAX_SECTION_NODES || end - *offset < 2)
                    return false;
                vlen = (uint32_t) bytes[*offset + 1];
                if (vlen > end - (*offset + 2))
                    return false;
                (*nodes)++;
                *offset += 2 + (size_t) vlen;
            }
            else if (ekind == AMQP_KIND_VAR_4)
            {
                uint32_t vlen;
                const unsigned char *p;
                if (*nodes >= ECHOO_MAX_SECTION_NODES || end - *offset < 5)
                    return false;
                p = bytes + *offset + 1;
                vlen = ((uint32_t) p[0] << 24) | ((uint32_t) p[1] << 16) |
                       ((uint32_t) p[2] << 8)  | (uint32_t) p[3];
                if (vlen > end - (*offset + 5))
                    return false;
                (*nodes)++;
                *offset += 5 + (size_t) vlen;
            }
            else if (!amqp_scan_value(bytes, end, offset, depth + 1, nodes))
            {
                return false;
            }
        }
        return *offset == end;
    }

    /* Array: AMQP_KIND_ARR_1 or AMQP_KIND_ARR_4 */
    {
        bool is_arr1 = (kind == AMQP_KIND_ARR_1);
        bool ok_len = is_arr1
            ? amqp_read_u8(bytes, size, offset, &length)
            : amqp_read_u32(bytes, size, offset, &length);
        bool ok_cnt;
        unsigned char element;
        unsigned char ekind;

        if (!ok_len || length > size - *offset)
            return false;
        end = *offset + (size_t) length;
        ok_cnt = is_arr1
            ? amqp_read_u8(bytes, end, offset, &count)
            : amqp_read_u32(bytes, end, offset, &count);
        if (!ok_cnt || *offset >= end)
            return false;

        element = bytes[(*offset)++];
        if (element == 0x00)
        {
            if (!amqp_skip_descriptor(bytes, end, offset, depth + 1, nodes) ||
                *offset >= end)
                return false;
            element = bytes[(*offset)++];
        }

        ekind = amqp_code_kind[element];
        if (ekind == AMQP_KIND_INVALID || ekind == AMQP_KIND_DESCRIBED)
            return false;

        if (ekind <= AMQP_KIND_FIXED_16)
        {
            size_t esize = amqp_fixed_size[ekind - AMQP_KIND_FIXED_0];
            size_t rem = end - *offset;
            if (count > ECHOO_MAX_SECTION_NODES - *nodes)
                return false;
            *nodes += count;
            if (esize == 0)
                return rem == 0;
            if ((size_t) count > rem / esize || (size_t) count * esize != rem)
                return false;
            *offset = end;
            return true;
        }

        for (; count > 0; --count)
        {
            if (!amqp_scan_body(bytes, end, offset, depth + 1, element, nodes))
                return false;
        }
        return *offset == end;
    }
}

static bool
amqp_scan_value(const unsigned char *bytes, size_t size, size_t *offset,
                int depth, uint32_t *nodes)
{
    unsigned char code;

    if (depth > ECHOO_MAX_AMQP_NESTING || *offset >= size)
        return false;

    code = bytes[(*offset)++];
    if (code == 0x00)
    {
        if (*nodes >= ECHOO_MAX_SECTION_NODES)
            return false;
        (*nodes)++;
        return amqp_skip_descriptor(bytes, size, offset, depth + 1, nodes) &&
               amqp_scan_value(bytes, size, offset, depth + 1, nodes);
    }
    return amqp_scan_body(bytes, size, offset, depth, code, nodes);
}

/* Parse a top-level AMQP 1.0 message section descriptor (ulong 0x70..0x78 or
 * one of the 9 standard section symbols). Returns 0..8, or -1 if invalid. */
static inline int
amqp_parse_section_descriptor(const unsigned char *bytes, size_t size, size_t *offset)
{
    unsigned char desc_code;

    if (*offset >= size)
        return -1;
    desc_code = bytes[(*offset)++];

    if (desc_code == 0x53)
    {
        unsigned char code;
        if (*offset >= size)
            return -1;
        code = bytes[(*offset)++];
        if (code >= 0x70 && code <= 0x78)
            return (int) (code - 0x70);
        return -1;
    }

    if (desc_code == 0x80)
    {
        uint64_t code;
        if (!amqp_read_u64(bytes, size, offset, &code))
            return -1;
        if (code >= 0x70 && code <= 0x78)
            return (int) (code - 0x70);
        return -1;
    }

    if (desc_code == 0xa3 || desc_code == 0xb3)
    {
        uint32_t slen;
        const unsigned char *sym;
        int i;

        if (desc_code == 0xa3)
        {
            if (!amqp_read_u8(bytes, size, offset, &slen))
                return -1;
        }
        else
        {
            if (!amqp_read_u32(bytes, size, offset, &slen))
                return -1;
        }
        if (slen > size - *offset)
            return -1;
        sym = bytes + *offset;
        *offset += slen;

        for (i = 0; i < 9; ++i)
        {
            if (amqp_section_symbols[i].length == (size_t) slen &&
                memcmp(amqp_section_symbols[i].name, sym, slen) == 0)
                return i;
        }
        return -1;
    }

    return -1;
}

/* Validate a complete, ordered sequence of recognized AMQP 1.0 message
 * sections in a single zero-copy streaming pass without heap allocation. */
bool
echoo_message_valid(const unsigned char *bytes, size_t size)
{
    size_t offset = 0;
    int previous = -1;
    int body_kind = -1;

    if (!bytes || size == 0)
        return false;

    while (offset < size)
    {
        int section;
        unsigned char val_code;
        uint32_t nodes;

        if (bytes[offset] != 0x00)
            return false;
        offset++;

        section = amqp_parse_section_descriptor(bytes, size, &offset);
        if (section < 0)
            return false;

        /* Sections are ordered. Only data (5) and amqp-sequence (6) may
         * repeat, and the three body encodings (5, 6, 7) may never be mixed. */
        if (section < previous || (section == previous && section != 5 && section != 6))
            return false;
        if (section >= 5 && section <= 7)
        {
            if (body_kind != -1 && body_kind != section)
                return false;
            body_kind = section;
        }
        previous = section;

        if (offset >= size)
            return false;
        val_code = bytes[offset];

        /* O(1) fast path for data sections (0x75 / amqp:data:binary). */
        if (section == 5)
        {
            uint32_t blen;
            if (val_code == 0xa0)
            {
                offset++;
                if (!amqp_read_u8(bytes, size, &offset, &blen) || blen > size - offset)
                    return false;
                offset += blen;
                continue;
            }
            if (val_code == 0xb0)
            {
                offset++;
                if (!amqp_read_u32(bytes, size, &offset, &blen) || blen > size - offset)
                    return false;
                offset += blen;
                continue;
            }
            return false;
        }

        /* Enforce expected AMQP 1.0 value type for each section. */
        if (section == 0 || section == 3 || section == 6)
        {
            if (val_code == 0x45)
            {
                offset++;
                continue;
            }
            if (val_code != 0xc0 && val_code != 0xd0)
                return false;
        }
        else if (section == 1 || section == 2 || section == 4 || section == 8)
        {
            if (val_code != 0xc1 && val_code != 0xd1)
                return false;
        }

        nodes = 2; /* described wrapper + section descriptor */
        if (!amqp_scan_value(bytes, size, &offset, 1, &nodes))
            return false;
    }

    return true;
}
