# JS Function memory: the measurements behind the constants

These figures were carried over from comments in `JsFunction.java` by the commit that added this note, so they are no newer than that commit. A different JDK, collector or heap layout can give other figures: measure again before you change a constant.

## Copies of the message's text (`TEXT_COPIES`)

Method: the smallest heap (Serial collector) that a script adding one number to a message and returning it needs beyond an empty message, less the message itself.

| Text | Copies |
|---|---|
| 2 MB, characters outside Latin-1 | 2.5 |
| 4 MB, characters outside Latin-1 | 3.5 |
| 8 MB, plain ASCII | 2.9 |

Before the text was built from pieces and large texts were returned apart from the JSON, the figures were 4.4 and 4.1.

## Bytes per value (`VALUE_BYTES`)

Measured the same way with lists of small records (`{"i":1,"v":"ab"}`): 275 bytes a value at 0.25 MB and 370 at 0.5 MB.

## The memory watch's bound (`memoryBound`)

Measured on a small heap with the Serial collector:

- a Split of 40,000 parts holds up to 85% beside a fair script (stopped at a bound of 85%, never at 87%);
- eight scripts growing at once go from about 87% to running out within one full collection (missed at 90%, caught at 87%).

So the bound is 87%. G1 gives a growing array its space in whole regions at once and needs more room left, so its bound is 85%.

## The growth a script must show (`memoryGrowth`)

Measured on a small heap on 2 cores, quiet and loaded:

- a fair script beside a Split of 40,000 parts had grown the heap by 9 to 13% of its size when the heap passed the bound;
- scripts growing without bound had grown it by 27% or more (one that began while the ones ended before it were still being let go of), and mostly by 70% or more.

So the growth it must show is a fifth of the heap (20%), between the two.

## How long a stopped script may take to be let go of (`memoryPendingNanos`)

Seen: a script ended on a heap in back-to-back full collections took 2.7 s to leave, while six others each grew the heap by most of its size and ran it out. A let-go takes a few milliseconds on a quiet server.
