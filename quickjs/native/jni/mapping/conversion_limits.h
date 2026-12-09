#ifndef QJS_KT_CONVERSION_LIMITS_H
#define QJS_KT_CONVERSION_LIMITS_H

/** How deep converted values may be nested: every level takes stack of the thread. */
#define MAX_CONVERSION_DEPTH 128

/** The most elements of an array that are converted: an empty array can claim any length. */
#define MAX_CONVERTED_ARRAY_LENGTH 16777216

#endif //QJS_KT_CONVERSION_LIMITS_H
