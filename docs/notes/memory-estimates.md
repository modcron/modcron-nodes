# Memory estimates: the measurements behind them

Several nodes reserve working memory before they build something large. They count what it will take from the input. These are the measurements the counts rest on, with the conditions that are known for each. The figures were carried over from comments in the code by the commit that added this note, so they are no newer than that commit. A different JDK, collector or heap layout can give other figures: measure again before you change a constant.

"Compressed pointers" means compressed object pointers, which a Java process uses with heaps under 32 GB.

## XML and YAML documents

Used by `DocumentCount`, which counts what reading a document holds at its peak: the value, and the copy the engine makes of the result.

Method: the heap that the value and its copy keep after a full collection, on documents of 2.1 MB of one shape each, with compressed pointers. The costs per element, attribute, map, list, key and value were fitted to these.

Bytes per character of text:

| Format | Shape | Measured | Counted |
|---|---|---|---|
| XML | `<i a="1">x</i>` | 44.1 | 46.8 |
| XML | `<i a="1"/>` | 49.5 | 50.4 |
| XML | nested elements | 38.3 | 40.6 |
| XML | records of a few fields | 5.9 to 15.9 | 6.9 to 17.1 |
| YAML | `- {i: 1, v: ab}` | 37.5 | 41.0 |
| YAML | `[{a: 1}, …]` | 54.9 | 57.0 |
| YAML | `- {a: {b: {c: 1}}}` | 69.4 | 70.1 |
| YAML | records | 10.0 to 17.2 | 11.5 to 18.8 |

The count is 1.0 to 1.3 times what is held for every shape tried, except three:

- lists of nothing but nulls or digits: 2 bytes a character held, 5 counted;
- lists of small lists: 1.2 to 1.5 times;
- elements of thousands of distinct names: 0.82 times. The count kept while the value is read covers this.

## Large texts

Used by `LargeText`. Java holds a text as one byte a character while every character is Latin-1, else two. The JDK's shortcuts make copies that a node does not see. Approximate bytes per character at the peak:

| Call | Bytes a character |
|---|---|
| `getBytes(UTF_8)` of a text with a character beyond Latin-1 (an array of three bytes a character, then trimmed) | 4 |
| a decoder's `decode(...).toString()`, per character of the result | 5 |
| `new String(bytes, UTF_8)` | 5 |

For `new String(bytes, UTF_8)` that is the array it works in beside the bytes: a copy of the bytes, then two bytes for each byte, then the same trimmed to the characters. A text that is ASCII but for one character is the worst case, with one byte a character: 5 times the bytes, and the bytes themselves.

So a text is encoded a piece at a time, and built in two passes.

## Parsing long text values

Used by `Json.parseTransient`: what the parser holds beyond the value while it reads a long text value.

Method: a heap dump at the end of reading a text of 80 MB (JDK 27, compressed pointers). It held the parser's pieces (160 MB), the builder they are joined in (80 MB) and the finished string (80 MB).

## CSV rows

Used by `Csv.listRowBytes`: what one row of the all-rows list takes at the peak.

Method: a class histogram (JDK 27, compressed pointers). A row of 10 fields of four letters holds 472 bytes of objects and 600 bytes of texts.

## Markdown conversion

Used by `Markdown.estimate`: the parsed document, the HTML being built and the HTML text.

Method: measured after a collection (Serial collector, compressed pointers).

| Text | Bytes a character, all in |
|---|---|
| plain prose | about 3.5 |
| nothing but short parts (`*a*` repeated; tables; nested lists; links, code, strong and strikethrough mixed) | 24 to 63 |

All of these stay under the count: a fixed amount per character plus an amount per mark.

## HTML parsing

Used by `HtmlExtract`: what jsoup's tree takes.

Method: pages of 8.4 MB, measuring the tree alone, in the same Java process as the page's text.

| Page | Tree | Times the page |
|---|---|---|
| the smallest elements (`<i>x</i>` over and over) | 123 MB | 14.7 |
| a list of items with links | 65 MB | 7.7 |
| prose in paragraphs | 18 MB | 2.2 |

The tree follows the number of tags far more than the size of the page.

## Returned records

Used by JS Function: what it asks for the message a script returns. A list of 51,600 records of two texts (4.2 MB) took 49.8 MB with its text and the engine's two copies (Serial collector, compressed pointers). Counted as tiny records, the same list would ask for 92 MB, which a single JS Function worker on a 128 MB heap could never be given. `JsFunctionMemoryTest` checks this.

## The JSON count against the value

`JsonEstimateOdditiesTest` compares the count for a parsed JSON value with what the value holds, for each shape its fuzz draws from, with other content around it (JDK 27). The count is 0.67 times the measured size for one long text, where the parser's buffer is measured with it. It is 1.2 to 4.5 times for the other shapes, because it includes the engine's copies of lists and objects.
