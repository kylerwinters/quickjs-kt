package com.dokar.quickjs.bridge

/** How deep converted values may be nested: every level takes stack of the thread. */
internal const val MAX_CONVERSION_DEPTH = 128

/** The most elements of an array that are converted: an empty array can claim any length. */
internal const val MAX_CONVERTED_ARRAY_LENGTH = 16_777_216L
