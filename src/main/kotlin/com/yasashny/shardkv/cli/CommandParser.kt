package com.yasashny.shardkv.cli

object CommandParser {
    fun parse(line: String): List<String> {
        val parts = ArrayList<String>()
        val current = StringBuilder()
        var inQuotes = false
        var quoteChar = ' '
        var i = 0
        while (i < line.length) {
            val c = line[i]
            when {
                inQuotes -> {
                    if (c == quoteChar) {
                        inQuotes = false
                    } else {
                        current.append(c)
                    }
                }
                c == '"' || c == '\'' -> {
                    inQuotes = true
                    quoteChar = c
                }
                c.isWhitespace() -> {
                    if (current.isNotEmpty()) {
                        parts.add(current.toString())
                        current.setLength(0)
                    }
                }
                else -> current.append(c)
            }
            i++
        }
        if (current.isNotEmpty()) parts.add(current.toString())
        return parts
    }
}
